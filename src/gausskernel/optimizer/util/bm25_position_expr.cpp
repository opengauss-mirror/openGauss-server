/*
 * openGauss is licensed under Mulan PSL v2.
 * See http://license.coscl.org.cn/MulanPSL2.
 */

#include "postgres.h"
#include "access/datavec/bm25_position_expr.h"
#include "catalog/pg_class.h"
#include "catalog/pg_inherits_fn.h"
#include "catalog/pg_type.h"
#include "fmgr.h"
#include "knl/knl_thread.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "parser/parsetree.h"
#include "utils/acl.h"
#include "utils/lsyscache.h"
#include "miscadmin.h"

static bool Bm25IsLiteralOrParameter(const Expr* expression)
{
    return IsA(expression, Const) || (IsA(expression, Param) && ((const Param*)expression)->paramkind == PARAM_EXTERN);
}

static void Bm25CheckMatchVersion(Oid funcid)
{
    if ((funcid == BM25_MATCH_PROC_OID || funcid == BM25_MATCH_MODE_PROC_OID) &&
        t_thrd.proc->workingVersionNum < BM25_MATCH_VERSION_NUM) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("bm25_match is not available before the system catalog upgrade completes")));
    }
}

static Node* Bm25BindPositionExprMutator(Node* node, void* context)
{
    if (node == NULL || IsA(node, Query)) {
        return node;
    }
    if (!IsA(node, FuncExpr) || !IsBm25PositionFunction(((FuncExpr*)node)->funcid)) {
        return expression_tree_mutator(node, Bm25BindPositionExprMutator, context);
    }

    Query* query = (Query*)context;
    FuncExpr* func = (FuncExpr*)node;
    Bm25CheckMatchVersion(func->funcid);
    const bool hasMode = func->funcid == BM25_MATCH_MODE_PROC_OID;
    if (list_length(func->args) != (hasMode ? 3 : 2) || !IsA(linitial(func->args), Var)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("the first argument of a positional BM25 call must be a direct text column")));
    }
    Var* document = (Var*)linitial(func->args);
    Expr* textQuery = (Expr*)lsecond(func->args);
    Expr* matchMode = hasMode ? (Expr*)lthird(func->args) : NULL;
    for (;;) {
        if (document->varlevelsup != 0 || document->varno == 0 ||
            document->varno > (Index)list_length(query->rtable) || document->varattno <= 0 ||
            document->vartype != TEXTOID) {
            break;
        }
        RangeTblEntry* source = rt_fetch(document->varno, query->rtable);
        if (source->rtekind == RTE_RELATION) {
            break;
        }
        if (source->rtekind != RTE_JOIN || document->varattno > list_length(source->joinaliasvars)) {
            break;
        }
        Node* alias = (Node*)list_nth(source->joinaliasvars, document->varattno - 1);
        if (alias == NULL || !IsA(alias, Var)) {
            break;
        }
        document = (Var*)alias;
    }
    if (!Bm25IsLiteralOrParameter(textQuery)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("the second argument of a positional BM25 call must be a text literal or external parameter")));
    }
    if (hasMode && !Bm25IsLiteralOrParameter(matchMode)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("the third argument of bm25_match must be a text literal or external parameter")));
    }

    if (document->varlevelsup != 0 || document->varno == 0 || document->varno > (Index)list_length(query->rtable) ||
        document->varattno <= 0 || document->vartype != TEXTOID ||
        rt_fetch(document->varno, query->rtable)->rtekind != RTE_RELATION) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("the first argument of a positional BM25 call must resolve to a local base-table text column")));
    }
    RangeTblEntry* rte = rt_fetch(document->varno, query->rtable);
    if ((rte->relkind != RELKIND_RELATION) || rte->tablesample != NULL || rte->timecapsule != NULL ||
        (rte->inh && has_subclass(rte->relid))) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("positional BM25 requires a direct relation without sampled, inherited or time-travel rows")));
    }
    // The matcher depends only on the executor's row. As a non-leakproof
    // expression it stays behind RLS quals; scoring needs a separate corpus.
    if (rte->security_barrier || OidIsValid(rte->checkAsUser) ||
        (rte->securityQuals != NIL && func->funcid == BM25_POSITION_SCORE_PROC_OID)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("positional BM25 cannot prove an equivalent authorized corpus for this source")));
    }
    Bm25PositionExpr* bound = makeNode(Bm25PositionExpr);
    bound->funcid = func->funcid;
    bound->relationOid = rte->relid;
    bound->attno = document->varattno;
    bound->rteIndex = document->varno;
    bound->checkAsUser = rte->checkAsUser;
    /* Keep the ordinary executor's join alias and null-extension semantics. */
    bound->document = (Expr*)copyObject(linitial(func->args));
    bound->query = (Expr*)copyObject(textQuery);
    bound->matchMode = (Expr*)copyObject(matchMode);
    bound->location = func->location;
    return (Node*)bound;
}

Node* Bm25BindPositionExprs(Node* expression, Query* query)
{
    return Bm25BindPositionExprMutator(expression, query);
}

static bool Bm25ContainsPositionCall(Node* node, void* context)
{
    if (node == NULL || IsA(node, Query)) {
        return false;
    }
    if (IsA(node, FuncExpr) && IsBm25PositionFunction(((FuncExpr*)node)->funcid)) {
        return true;
    }
    return expression_tree_walker(node, (bool (*)())Bm25ContainsPositionCall, context);
}

bool Bm25BindPositionQuery(Query* query)
{
    if (!query_tree_walker(query, (bool (*)())Bm25ContainsPositionCall, NULL,
        QTW_IGNORE_RC_SUBQUERIES | QTW_IGNORE_JOINALIASES)) {
        return false;
    }

    if (query->commandType != CMD_SELECT || query->jointree == NULL) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("positional BM25 requires a SELECT query with a base-table source")));
    }

    query->targetList = (List*)Bm25BindPositionExprs((Node*)query->targetList, query);
    query->jointree = (FromExpr*)Bm25BindPositionExprs((Node*)query->jointree, query);
    query->havingQual = Bm25BindPositionExprs(query->havingQual, query);
    if (query_tree_walker(query, (bool (*)())Bm25ContainsPositionCall, NULL,
        QTW_IGNORE_RC_SUBQUERIES | QTW_IGNORE_JOINALIASES)) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("positional BM25 calls must appear in a SELECT target or qualification")));
    }
    return true;
}

void Bm25CheckPositionExprExecute(Oid funcid)
{
    Bm25CheckMatchVersion(funcid);
    AclResult result = pg_proc_aclcheck(funcid, GetUserId(), ACL_EXECUTE);
    if (result != ACLCHECK_OK) {
        aclcheck_error(result, ACL_KIND_PROC, get_func_name(funcid));
    }
}

bool Bm25ParseMatchMode(Datum mode, bool* usesAnd)
{
    text* value = DatumGetTextPP(mode);
    const auto length = VARSIZE_ANY_EXHDR(value);
    const char* data = VARDATA_ANY(value);
    const bool isAnd = length == 3 && (data[0] == 'a' || data[0] == 'A') &&
        (data[1] == 'n' || data[1] == 'N') && (data[2] == 'd' || data[2] == 'D');
    const bool isOr = length == 2 && (data[0] == 'o' || data[0] == 'O') && (data[1] == 'r' || data[1] == 'R');
    if (reinterpret_cast<const char*>(value) != DatumGetPointer(mode)) {
        pfree(value);
    }
    *usesAnd = isAnd;
    return isAnd || isOr;
}

/* The builtin entries are resolved normally, then consumed by the planner. */
PGDLLEXPORT PG_FUNCTION_INFO_V1(bm25_match_phrase);
Datum bm25_match_phrase(PG_FUNCTION_ARGS)
{
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
        errmsg("bm25_match_phrase requires a column bound to a positional BM25 query")));
    PG_RETURN_NULL();
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(bm25_match);
Datum bm25_match(PG_FUNCTION_ARGS)
{
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
        errmsg("bm25_match requires a column bound to a positional BM25 query")));
    PG_RETURN_NULL();
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(bm25_score);
Datum bm25_score(PG_FUNCTION_ARGS)
{
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
        errmsg("bm25_score requires a column bound to a positional BM25 query")));
    PG_RETURN_NULL();
}

