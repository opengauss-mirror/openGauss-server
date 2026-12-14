/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss-server is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 * Portions Copyright (c) 2021, openGauss Contributors
 *
 * ---------------------------------------------------------------------------------------
 *
 * auto_parameterization.cpp
 * A module that turns a "simple query" into a parameterized query
 *
 * IDENTIFICATION
 * src/gausskernel/optimizer/commands/auto_parameterization.cpp
 *
 * ---------------------------------------------------------------------------------------
 */

#include "postgres.h"
#include "knl/knl_variable.h"
#include "securec.h"
#include "nodes/nodes.h"
#include "nodes/nodeFuncs.h"
#include "nodes/execnodes.h"
#include "nodes/parsenodes_common.h"
#include "nodes/params.h"
#include "nodes/makefuncs.h"
#include "nodes/primnodes.h"
#include "parser/scanner.h"
#include "utils/int8.h"
#include "utils/plancache.h"
#include "utils/builtins.h"
#include "utils/memutils.h"
#include "utils/resowner.h"
#include "utils/portal.h"
#include "utils/snapmgr.h"
#include "utils/varbit.h"
#include "tcop/utility.h"
#include "tcop/dest.h"
#include "parser/analyze.h"
#include "parser/parse_expr.h"
#include "parser/parse_coerce.h"
#include "parser/parse_collate.h"
#include "parser/parse_node.h"
#include "rewrite/rewriteHandler.h"
#include "replication/libpqsw.h"
#include "executor/executor.h"
#include "opfusion/opfusion.h"
#include "opfusion/opfusion_util.h"
#include "opfusion/opfusion_insert.h"
#include "optimizer/bucketpruning.h"
#include "access/printtup.h"
#include "commands/auto_parameterization.h"

static void InitParameterHashTable(void);
static void insertIntoParameterizedHashTable(ParamCachedKey* key, CachedPlanSource* psrc, bool* found);
static void storeParamCachedPlan(ParamCachedKey* key, CachedPlanSource* psrc);
static ParamCachedPlan* fetchCachedPlan(ParamCachedKey* key);
static bool execParameterization(Node* parsetree, ParameterizationInfo* paramInfo, ParamCachedKey* key);
static int fillInConstantLengths(ParamState* pstate, const char* query);
static bool isNodeSkipParam(Node* node);
static inline int compLocation(const void* a, const void* b);
static void canTurnParam(Node* node, Node* a_const, ParameterizationInfo* param);
static bool generateNormalizedQuery(ParameterizationInfo* paramInfo, ParamCachedKey* key);
static void dropFromQueryHashTable(const ParamCachedKey* key);
static void dropParamCachedPlan(CachedPlanSource* plansource);
extern uint32 cachedPlanKeyHashFunc(const void* key, Size keysize);
extern int cachedPlanKeyHashMatch(const void* key1, const void* key2, Size keysize);
static void composeParamInfo(ParameterizationInfo* paramInfo, ParamCachedKey* key);
static void tryTurnConstToParam(Node** node, Node* a_const, ParameterizationInfo* paramInfo,
                                ListCell* lc = NULL);
static bool executeParamQuery(CachedPlanSource* psrc, ParamListInfo paramListInfo, DestReceiver* dest,
                              char* completionTag, CommandDest cmdDest);
static bool tryBypass(CachedPlanSource* psrc, DestReceiver* dest, ParamListInfo paramListInfo,
                      char* completionTag, bool paramListOwned);
static CachedPlanSource* buildParamCachedPlan(Node* parsetree, const char* queryString,
                                              ParamCachedKey* paramCachedKey, ParameterizationInfo* paramInfo,
                                              ParamListInfo* paramListInfo, bool* paramListOwned);
void saveParamCachedPlan(CachedPlanSource* plansource);
static void parsetreeRollBack(const ParameterizationInfo* paramInfo, int replacedCount);
static bool isTypeValid(Oid argType);
static bool validateCachedParams(const ParamCachedPlan* entry, const ParameterizationInfo* paramInfo);
static bool validateType(ParamLocationLen clocations[], Oid* argTypes, int nargs);
static bool IsStringLengthValid(const char* queryString);
static bool IsQualifiedParsetree(Node* parsetree, RangeVar** rel);
static bool IsQualifiedTbl(RangeVar* rel);
static bool isDataValid(Oid paramType, Node* node);
static void refreshEstateFirstAutoInc (OpFusion* opfusionObj);

#define NODENAMELEN 64

bool isQualifiedIuds(Node* parsetree, const char* queryString)
{
    if (!IsStringLengthValid(queryString)) {
        return false;
    }
    RangeVar* rel = NULL;
    bool res = IsQualifiedParsetree(parsetree, &rel);
    if (res == false || rel == NULL || rel->relname == NULL) {
        return false;
    }

    if (!IsQualifiedTbl(rel)) {
        return false;
    }
    return true;
}

static bool IsStringLengthValid(const char* queryString)
{
    return (strlen(queryString) <= MAX_PARAM_QUERY_LEN);
}

static bool IsQualifiedParsetree(Node* parsetree, RangeVar** rel)
{
    bool res = true;
    switch (nodeTag(parsetree)) {
        case T_InsertStmt: {
            InsertStmt* stmt = (InsertStmt*)parsetree;
            if (stmt->relation == NULL || stmt->returningList != NIL || stmt->withClause != NULL ||
                stmt->upsertClause != NULL || stmt->hintState != NULL || stmt->selectStmt == NULL || stmt->hasIgnore ||
                ((SelectStmt*)stmt->selectStmt)->valuesLists == NULL) {
                res = false;
            }
            if (stmt->relation != NULL) {
                *rel = (RangeVar*)stmt->relation;
            }
            break;
        }
        case T_DeleteStmt: {
            DeleteStmt* stmt = (DeleteStmt*)parsetree;
            if (stmt->whereClause == NULL || stmt->usingClause != NULL || stmt->returningList != NIL ||
                stmt->withClause != NULL || stmt->hintState != NULL || stmt->sortClause != NULL ||
                stmt->limitClause != NULL || stmt->relations == NIL || list_length(stmt->relations) != 1) {
                res = false;
            }
            if (list_length(stmt->relations) == 1) {
                *rel = (RangeVar*)linitial(stmt->relations);
            }
            break;
        }
        case T_UpdateStmt: {
            UpdateStmt* stmt = (UpdateStmt*)parsetree;
            if (stmt->returningList != NULL || stmt->withClause != NULL || stmt->hintState != NULL ||
                stmt->sortClause != NULL || stmt->limitClause != NULL || stmt->hasIgnore ||
                stmt->relationClause == NIL || list_length(stmt->relationClause) != 1) {
                res = false;
            }
            if (list_length(stmt->relationClause) == 1) {
                *rel = (RangeVar*)linitial(stmt->relationClause);
                if ((*rel)->partitionname != NULL) {
                    res = false;
                }
            }
            break;
        }
        case T_SelectStmt: {
            SelectStmt *stmt = (SelectStmt*)parsetree;
            if (stmt->op != SETOP_NONE || stmt->distinctClause != NULL || stmt->startWithClause != NULL ||
                stmt->groupClause != NULL || stmt->intoClause != NULL || stmt->withClause != NULL ||
                stmt->lockingClause != NULL || stmt->limitOffset != NULL || stmt->limitCount != NULL ||
                stmt->hintState != NULL || stmt->sortClause != NULL || stmt->whereClause == NULL) {
                res = false;
            }
            if (stmt->fromClause == NULL || stmt->fromClause->length > 1 ||
                !IsA(linitial(stmt->fromClause), RangeVar)) {
                *rel = NULL;
            } else {
                *rel = (RangeVar *)linitial(stmt->fromClause);
            }
            break;
        }
        default:
            res = false;
    }
    return res;
}

static bool IsQualifiedTbl(RangeVar* rel)
{
    Oid relOid = RelnameGetRelid(rel->relname);
    if (!OidIsValid(relOid)) {
        return false;
    }
    Relation relation = heap_open(relOid, NoLock);
    if (IsSystemRelation(relation) || RelationIsPartitioned(relation) || RELATION_IS_TEMP(relation)
        || RelationGetRelPersistence(relation) == RELPERSISTENCE_UNLOGGED || RelationIsView(relation)
        || IS_COMPRESSED_RNODE(relation->rd_node, MAIN_FORKNUM) || isAnyTempNamespace(RelationGetNamespace(relation))) {
        heap_close(relation, NoLock);
        return false;
    }
    heap_close(relation, NoLock);
    return true;
}

static bool isBCompOp(Node* node)
{
    bool res = false;
    A_Expr* aexpr = (A_Expr*)node;
    if (aexpr->kind != AEXPR_OP || (list_length(aexpr->name) != 1) || (aexpr->lexpr == NULL || aexpr->rexpr == NULL)) {
        return res;
    }
    char* op = strVal(linitial(aexpr->name));
    if (op[0] == '+' || op[0] == '-' || op[0] == '*' || op[0] == '/') {
        res = true;
    }
    return res;
}

static bool isNodeSkipParam(Node* node)
{
    bool res = false;
    switch (nodeTag(node)) {
        case T_A_Expr:
            if (DB_IS_CMPT(B_FORMAT)) {
                res = isBCompOp(node);
            }
            break;
        case T_FuncCall:
            res = true;
            break;
        case T_SortGroupClause:
            res = true;
            break;
        case T_CollateClause:
            res = true;
            break;
        case T_CollateExpr:
            res = true;
            break;
        case T_TypeName:
            res = true;
            break;
        case T_TypeCast:
            res = true;
            break;
        case T_SortBy:
            res = true;
            break;
        case T_HintState:
        case T_OuterInnerRels:
        case T_JoinMethodHint:
        case T_LeadingHint:
        case T_RowsHint:
        case T_StreamHint:
        case T_BlockNameHint:
        case T_ScanMethodHint:
        case T_MultiNodeHint:
        case T_PredpushHint:
        case T_PredpushSameLevelHint:
        case T_SkewHint:
        case T_RewriteHint:
        case T_GatherHint:
        case T_SetHint:
        case T_PlanCacheHint:
        case T_NoExpandHint:
        case T_SqlIgnoreHint:
        case T_NoGPCHint:
        case T_NullTest:
        case T_SubLink:
        case T_CaseExpr:
        case T_PredictByFunction:
        case T_A_ArrayExpr:
            res = true;
            break;
        default:
            break;
    }
    return res;
}

static void revalidateFusionCachedPlan(CachedPlanSource* psrc)
{
    OpFusion::clearForCplan((OpFusion*)psrc->opFusionObj, psrc);
    if (psrc->opFusionObj != NULL) {
        Assert(psrc->cplan == NULL);
        (void)RevalidateCachedQuery(psrc);
    }
}

static ParamListInfo prepareParamList(ParamListInfo paramListInfo, int numParams)
{
    if (paramListInfo == NULL) {
        Size paramListSize = offsetof(ParamListInfoData, params) + numParams * sizeof(ParamExternData);
        paramListInfo = (ParamListInfo)palloc(paramListSize);
    }
    paramListInfo->paramFetch = NULL;
    paramListInfo->paramFetchArg = NULL;
    paramListInfo->parserSetup = NULL;
    paramListInfo->parserSetupArg = NULL;
    paramListInfo->params_need_process = false;
    paramListInfo->numParams = numParams;
    paramListInfo->uParamInfo = DEFUALT_INFO;
    paramListInfo->params_lazy_bind = false;
    return paramListInfo;
}

/* Only constant INSERTs can fill the revalidated Fusion buffer without running expressions. */
static ParamListInfo syncParamsInsert(const Oid* paramTypes, const ParameterizationInfo* paramInfo,
                                      CachedPlanSource* psrc, bool* paramListOwned)
{
    const int numParams = paramInfo->param_count;
    ParamListInfo paramListInfo = NULL;
    /* A new plan has no Fusion object. Revalidation may discard an existing one. */
    revalidateFusionCachedPlan(psrc);
    OpFusion* fusion = (OpFusion*)psrc->opFusionObj;
    if (fusion != NULL && !fusion->IsGlobal() && fusion->m_local.m_optype == INSERT_FUSION) {
        /* The plan fixes the slot types. Fresh Fusion slots have no ptype until first use. */
        ParamListInfo paramsToBorrow = fusion->m_local.m_params;
        if (paramsToBorrow != NULL && paramsToBorrow->numParams == numParams) {
            Assert(psrc->param_types == paramTypes);
            paramListInfo = paramsToBorrow;
        }
    }
    *paramListOwned = (paramListInfo == NULL);
    paramListInfo = prepareParamList(paramListInfo, numParams);
    for (int i = 0; i < numParams; ++i) {
        const Const* constant = (const Const*)paramInfo->param_state.params[i];
        ParamExternData* param = &paramListInfo->params[i];
        Assert(*paramListOwned || !OidIsValid(param->ptype) || param->ptype == paramTypes[i]);
        param->ptype = paramTypes[i];
        param->pflags = PARAM_FLAG_CONST;
        param->value = constant->constvalue;
        param->isnull = constant->constisnull;
        param->tabInfo = NULL;
    }
    return paramListInfo;
}

static ParamListInfo evaluateParamExpressions(const Oid* paramTypes, const ParameterizationInfo* paramInfo)
{
    const int numParams = paramInfo->param_count;
    ParamListInfo paramListInfo = prepareParamList(NULL, numParams);
    /* Evaluated pass-by-reference Datums must stay alive until execution. */
    EState* estate = CreateExecutorState();
    List* expressions = NIL;
    for (int i = 0; i < numParams; ++i) {
        expressions = lappend(expressions, paramInfo->param_state.params[i]);
    }
    List* exprstates = ExecPrepareExprList(expressions, estate);
    int i = 0;
    ListCell* lc = NULL;
    foreach (lc, exprstates) {
        ExprState* expr = (ExprState*)lfirst(lc);
        ParamExternData* param = &paramListInfo->params[i];
        param->ptype = paramTypes[i];
        param->pflags = PARAM_FLAG_CONST;
        param->value = ExecEvalExprSwitchContext(expr, GetPerTupleExprContext(estate), &param->isnull);
        param->tabInfo = NULL;
        ++i;
    }
    return paramListInfo;
}

/* A variant of function EvaluateParams() */
static ParamListInfo syncParams(const Oid* paramTypes, ParameterizationInfo* paramInfo,
                                CachedPlanSource* psrc, bool* paramListOwned)
{
    const int numParams = paramInfo->param_count;
    Node** params = paramInfo->param_state.params;
    ParseState* pstate = make_parsestate(NULL);
    pstate->p_sourcetext = paramInfo->query_string;
    Oid paramCollation = GetCollationConnection();
    int paramCharset = OidIsValid(paramCollation) ? GetCharsetConnection() : 0;
    bool insertConsts = IsA(psrc->raw_parse_tree, InsertStmt);
    for (int i = 0; i < numParams; ++i) {
        transformExprFunc transform = (transformExprFunc)u_sess->hook_cxt.transformExprHook;
        Node* expr = params[i];
        Oid targetType = paramTypes[i];
        Assert(IsA(expr, Const));
        Oid givenType = ((Const*)expr)->consttype;
        /* At typmod -1 a matching literal is ready to bind. String literals start as UNKNOWNOID. */
        if (transform == NULL && givenType == targetType) {
            continue;
        }
        if (transform != NULL) {
            /* Plugins must see the original A_Const and perform their own coercion. */
            Node* raw = paramInfo->param_state.clocations[i].node;
            expr = transform(pstate, raw, EXPR_KIND_EXECUTE_PARAMETER);
            if (pstate->p_hasSubLinks || pstate->p_hasAggs || pstate->p_hasWindowFuncs) {
                ereport(LOG, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                              errmsg("can't use sublinks/agg/window in parameterization")));
                pfree_ext(pstate);
                return NULL;
            }
            if (expr == NULL || u_sess->hook_cxt.coerceTypeHook == NULL) {
                pfree_ext(pstate);
                return NULL;
            }
            givenType = exprType(expr);
            expr = ((coerceTypeFunc)(u_sess->hook_cxt.coerceTypeHook))(
                pstate, expr, givenType, targetType, -1, COERCION_ASSIGNMENT, COERCE_IMPLICIT_CAST, NULL, NULL, -1);
        } else {
            expr = coerce_to_target_type(pstate, expr, givenType, targetType, -1, COERCION_ASSIGNMENT,
                                         COERCE_IMPLICIT_CAST, NULL, NULL, -1);
        }
        if (expr == NULL) {
            ereport(LOG, (errcode(ERRCODE_DATATYPE_MISMATCH),
                          errmsg("parameter $%d of type %s cannot be coerced to the expected type %s", i + 1,
                                 format_type_be(givenType), format_type_be(targetType))));
            pfree_ext(pstate);
            return NULL;
        }
        if (transform != NULL || !IsA(expr, Const)) {
            assign_expr_collations(pstate, expr);
        }
        if (OidIsValid(paramCollation) && IsSupportCharsetType(targetType)) {
            expr = coerce_to_target_charset(expr, paramCharset, targetType, -1, paramCollation, false);
        }
        insertConsts = insertConsts && IsA(expr, Const);
        params[i] = expr;
    }
    pfree_ext(pstate);

    if (insertConsts) {
        return syncParamsInsert(paramTypes, paramInfo, psrc, paramListOwned);
    }

    *paramListOwned = true;
    ParamListInfo paramListInfo = evaluateParamExpressions(paramTypes, paramInfo);
    /* Expression evaluation may have invalidated the plan. Check once, just before bypass. */
    revalidateFusionCachedPlan(psrc);
    return paramListInfo;
}

bool execQueryParameterization(Node* parsetree, const char* queryString, CommandDest cmdDest, char* completionTag)
{
    ParameterizationInfo paramInfo = {};
    ParamCachedKey paramCachedKey = {};
    ParamListInfo paramListInfo = NULL;
    DestReceiver* dest = NULL;
    CachedPlanSource* psrc = NULL;
    bool ret = false;
    bool paramListOwned = true;
    paramInfo.query_string = queryString;
    if (!execParameterization(parsetree, &paramInfo, &paramCachedKey)) {
        return false;
    }

    composeParamInfo(&paramInfo, &paramCachedKey);
    u_sess->param_cxt.use_parame = true;
    dest = CreateDestReceiver(cmdDest);
    ParamCachedPlan* paramCachedPlan = fetchCachedPlan(&paramCachedKey);

    if (paramCachedPlan != NULL) {
        if (ENABLE_CN_GPC) {
            bool hasGetLock = false;
            if (g_instance.plan_cache->CheckRecreateCachePlan(paramCachedPlan->psrc, &hasGetLock)) {
                g_instance.plan_cache->RecreateCachePlan(paramCachedPlan->psrc,
                    paramCachedPlan->psrc->stmt_name, NULL, NULL, NULL, hasGetLock, (void*)paramCachedPlan);
            }
        }
        psrc = paramCachedPlan->psrc;
        t_thrd.postgres_cxt.cur_command_tag = transform_node_tag(psrc->raw_parse_tree);

        if (!validateCachedParams(paramCachedPlan, &paramInfo)) {
            goto ParaRet;
        }
        paramListInfo = syncParams(psrc->param_types, &paramInfo, psrc, &paramListOwned);
        if (paramListInfo == NULL) {
            goto ParaRet;
        }
        if (tryBypass(psrc, dest, paramListInfo, completionTag, paramListOwned)) {
            ret = true;
            goto ParaRet;
        }
    } else {
        psrc = buildParamCachedPlan(parsetree, queryString, &paramCachedKey, &paramInfo,
                                    &paramListInfo, &paramListOwned);
        if (psrc == NULL) {
            goto ParaRet;
        }
    }
    ret = executeParamQuery(psrc, paramListInfo, dest, completionTag, cmdDest);
ParaRet:
    if (paramListOwned) {
        pfree_ext(paramListInfo);
    }
    return ret;
}

static void InitParameterHashTable(void)
{
    HASHCTL hash_ctl;
    errno_t rc = EOK;
    rc = memset_s(&hash_ctl, sizeof(hash_ctl), 0, sizeof(hash_ctl));
    securec_check(rc, "\0", "\0");
    hash_ctl.keysize = sizeof(ParamCachedKey);
    hash_ctl.entrysize = sizeof(ParamCachedPlan);
    hash_ctl.hash = (HashValueFunc)cachedPlanKeyHashFunc;
    hash_ctl.match = (HashCompareFunc)cachedPlanKeyHashMatch;
    hash_ctl.hcxt = u_sess->cache_mem_cxt;
    u_sess->param_cxt.parameterized_queries = hash_create("Parameterized Queries", PARAM_QUERIES_BUCKET, &hash_ctl,
                                                             HASH_ELEM | HASH_FUNCTION | HASH_COMPARE | HASH_CONTEXT);
}

static void storeParamCachedPlan(ParamCachedKey* key, CachedPlanSource* psrc)
{
    bool found = false;

    if (unlikely(!u_sess->param_cxt.parameterized_queries)) {
        InitParameterHashTable();
    }

    insertIntoParameterizedHashTable(key, psrc, &found);

    if (found) {
        ereport(ERROR, (errcode(ERRCODE_DUPLICATE_PSTATEMENT),
                        errmsg("parameterized query \"%s\" already exists", key->parameterized_query)));
    }

    saveParamCachedPlan(psrc);
    return;
}

static void insertIntoParameterizedHashTable(ParamCachedKey* key, CachedPlanSource* psrc, bool* found)
{
    ParamCachedPlan* entry = NULL;
    entry = (ParamCachedPlan*)hash_search(u_sess->param_cxt.parameterized_queries, key, HASH_ENTER, found);
    if (!(*found)) {
        GPCreplacePlan(entry, psrc);
    }
    psrc->is_param = true;
    psrc->entry = entry;
    return;
}

static ParamCachedPlan* fetchCachedPlan(ParamCachedKey* key)
{
    if (u_sess->param_cxt.parameterized_queries == NULL) {
        return NULL;
    }

    ParamCachedPlan* entry = NULL;
    entry = (ParamCachedPlan*)hash_search(u_sess->param_cxt.parameterized_queries, key, HASH_FIND, NULL);
    if (entry == NULL) {
        ereport(LOG, (errcode(ERRCODE_UNDEFINED_PSTATEMENT),
                      errmsg("ParamCachedPlan %s not found\n", key->parameterized_query)));
    }
    return entry;
}

static bool parameterizeParsetree(Node* node, ParameterizationInfo* paramInfo)
{
    if (node == NULL) {
        return false;
    }
    if (paramInfo->is_skip || IsA(node, ParamRef) || isNodeSkipParam(node)) {
        paramInfo->is_skip = true;
        return true;
    }
    if (IsA(node, A_Const)) {
        canTurnParam(paramInfo->parent_node, node, paramInfo);
        return paramInfo->is_skip;
    }

    Node* saveParentNode = paramInfo->parent_node;
    paramInfo->parent_node = node;
    if (IsA(node, List)) {
        /* Keep the real cell while visiting it, so each literal needs no parent list scan. */
        check_stack_depth();
        ListCell* cell = NULL;
        foreach (cell, (List*)node) {
            Node* child = (Node*)lfirst(cell);
            if (child != NULL && IsA(child, A_Const)) {
                tryTurnConstToParam(NULL, child, paramInfo, cell);
            } else {
                parameterizeParsetree(child, paramInfo);
            }
            if (paramInfo->is_skip) {
                break;
            }
        }
    } else {
        raw_expression_tree_walker(node, (bool (*)())parameterizeParsetree, paramInfo);
    }
    paramInfo->parent_node = saveParentNode;
    return paramInfo->is_skip;
}

static bool execParameterization(Node* parsetree, ParameterizationInfo* paramInfo, ParamCachedKey* key)
{
    paramInfo->parent_node = parsetree;
    paramInfo->param_count = 0;

    if (parameterizeParsetree(parsetree, paramInfo) || paramInfo->param_count == 0) {
        return false;
    }
    paramInfo->param_state.clocations_count = paramInfo->param_count;
    return generateNormalizedQuery(paramInfo, key);
}

static void tryTurnConstToParam(Node** node, Node* a_const, ParameterizationInfo* paramInfo,
                                ListCell* lc)
{
    if (lc != NULL || *node == a_const) {
        if (paramInfo->param_count == MAX_PARAM_NODES) {
            paramInfo->is_skip = true;
            return;
        }
        ParamLocationLen* loc = &paramInfo->param_state.clocations[paramInfo->param_count++];
        loc->location = ((A_Const*)a_const)->location;
        loc->node = a_const;
        loc->node_addr = node;
        loc->lc = lc;
    }
}

static void canTurnParam(Node* node, Node* a_const, ParameterizationInfo* param)
{
    if (node == NULL) {
        return;
    }
    switch (nodeTag(node)) {
        case T_Alias:
        case T_RangeVar:
        case T_Expr:
        case T_Var:
        case T_Const:
        case T_Param:
        case T_Aggref:
        case T_GroupingFunc:
        case T_WindowFunc:
        case T_ArrayRef:
        case T_FuncExpr:
        case T_NamedArgExpr:
        case T_OpExpr:
        case T_DistinctExpr:
        case T_NullIfExpr:
        case T_ScalarArrayOpExpr:
        case T_BoolExpr:
        case T_AlternativeSubPlan:
        case T_FieldSelect:
        case T_FieldStore:
        case T_RelabelType:
        case T_CoerceViaIO:
        case T_CaseTestExpr:
        case T_ArrayExpr:
        case T_RowExpr:
        case T_RowCompareExpr:
        case T_CoalesceExpr:
        case T_MinMaxExpr:
        case T_XmlExpr:
        case T_CoerceToDomainValue:
        case T_SetToDefault:
        case T_CurrentOfExpr:
        case T_ParamRef:
        case T_A_Star:
        case T_TypeName:
        case T_GroupingSet:
        case T_FuncWithArgs:
        case T_LockingClause:
        case T_WithClause:
        case T_StartWithInfo:
        case T_SqlLoadColPosInfo:
        case T_SqlLoadSequInfo:
        case T_SqlLoadFillerInfo:
        case T_SqlLoadConsInfo:
        case T_RenameCell:
        case T_FunctionPartitionInfo:
        case T_SortBy:
        case T_CaseExpr:
            break;
        case T_A_Indices: {
            A_Indices *aIndices = (A_Indices *) node;
            tryTurnConstToParam(&aIndices->lidx, a_const, param);
            tryTurnConstToParam(&aIndices->uidx, a_const, param);
            break;
        }
        case T_ResTarget: {
            ResTarget *resTarget = (ResTarget *) node;
            tryTurnConstToParam(&resTarget->val, a_const, param);
            break;
        }
        case T_A_Indirection: {
            A_Indirection *aIndirection = (A_Indirection *) node;
            tryTurnConstToParam(&aIndirection->arg, a_const, param);
            break;
        }
        case T_WindowDef: {
            WindowDef *windowDef = (WindowDef *) node;
            tryTurnConstToParam(&windowDef->startOffset, a_const, param);
            tryTurnConstToParam(&windowDef->endOffset, a_const, param);
            break;
        }
        case T_RangeTableSample: {
            RangeTableSample *rangeTableSample = (RangeTableSample *) node;
            tryTurnConstToParam(&rangeTableSample->relation, a_const, param);
            tryTurnConstToParam(&rangeTableSample->repeatable, a_const, param);
            break;
        }
        case T_ColumnDef: {
            ColumnDef *columnDef = (ColumnDef *) node;
            tryTurnConstToParam(&columnDef->raw_default, a_const, param);
            tryTurnConstToParam(&columnDef->cooked_default, a_const, param);
            tryTurnConstToParam(&columnDef->update_default, a_const, param);
            break;
        }
        case T_Constraint: {
            Constraint *constraint = (Constraint *) node;
            tryTurnConstToParam(&constraint->raw_expr, a_const, param);
            tryTurnConstToParam(&constraint->where_clause, a_const, param);
            tryTurnConstToParam(&constraint->update_expr, a_const, param);
            break;
        }
        case T_DefElem: {
            DefElem *defElem = (DefElem *) node;
            tryTurnConstToParam(&defElem->arg, a_const, param);
            break;
        }
        case T_TimeCapsuleClause: {
            TimeCapsuleClause *timeCapsuleClause = (TimeCapsuleClause *) node;
            tryTurnConstToParam(&timeCapsuleClause->tvver, a_const, param);
            break;
        }
        case T_XmlSerialize: {
            XmlSerialize *xmlSerialize = (XmlSerialize *) node;
            tryTurnConstToParam(&xmlSerialize->expr, a_const, param);
            break;
        }
        case T_SqlLoadScalarSpec: {
            SqlLoadScalarSpec *sqlLoadScalarSpec = (SqlLoadScalarSpec *) node;
            tryTurnConstToParam(&sqlLoadScalarSpec->position_info, a_const, param);
            tryTurnConstToParam(&sqlLoadScalarSpec->sqlstr, a_const, param);
            break;
        }
        case T_SqlLoadColExpr: {
            SqlLoadColExpr *sqlLoadColExpr = (SqlLoadColExpr *) node;
            tryTurnConstToParam(&sqlLoadColExpr->const_info, a_const, param);
            tryTurnConstToParam(&sqlLoadColExpr->scalar_spec, a_const, param);
            tryTurnConstToParam(&sqlLoadColExpr->sequence_info, a_const, param);
            break;
        }
        case T_FunctionParameter: {
            FunctionParameter *functionParameter = (FunctionParameter *) node;
            tryTurnConstToParam(&functionParameter->defexpr, a_const, param);
            break;
        }
        case T_SubLink: {
            SubLink *subLink = (SubLink *) node;
            tryTurnConstToParam(&subLink->subselect, a_const, param);
            break;
        }
        case T_EstSPNode: {
            EstSPNode *estSpNode = (EstSPNode *) node;
            tryTurnConstToParam(&estSpNode->expr, a_const, param);
            break;
        }
        case T_InsertStmt: {
            InsertStmt *insertStmt = (InsertStmt *) node;
            tryTurnConstToParam(&insertStmt->selectStmt, a_const, param);
            break;
        }
        case T_A_Expr: {
            A_Expr *aExpr = (A_Expr *) node;
            tryTurnConstToParam(&aExpr->lexpr, a_const, param);
            tryTurnConstToParam(&aExpr->rexpr, a_const, param);
            break;
        }
        case T_SelectStmt: {
            SelectStmt *selectStmt = (SelectStmt *) node;
            tryTurnConstToParam(&selectStmt->limitOffset, a_const, param);
            tryTurnConstToParam(&selectStmt->limitCount, a_const, param);
            tryTurnConstToParam(&selectStmt->startWithClause, a_const, param);
            tryTurnConstToParam(&selectStmt->whereClause, a_const, param);
            tryTurnConstToParam(&selectStmt->havingClause, a_const, param);
            break;
        }
        case T_DeleteStmt: {
            DeleteStmt *deleteStmt = (DeleteStmt *) node;
            tryTurnConstToParam(&deleteStmt->whereClause, a_const, param);
            tryTurnConstToParam(&deleteStmt->limitClause, a_const, param);
            break;
        }
        case T_UpdateStmt: {
            UpdateStmt *updateStmt = (UpdateStmt *) node;
            tryTurnConstToParam(&updateStmt->whereClause, a_const, param);
            tryTurnConstToParam(&updateStmt->limitClause, a_const, param);
            break;
        }
        default:
            ereport(ERROR,
                    (errcode(ERRCODE_UNRECOGNIZED_NODE_TYPE), errmsg("Node type unrecognized: %d\n", nodeTag(node))));
    }
}

static bool generateNormalizedQuery(ParameterizationInfo* paramInfo, ParamCachedKey* key)
{
    const char* query = paramInfo->query_string;
    const int queryLength = fillInConstantLengths(&paramInfo->param_state, query);

    /* Reserve the terminator and never truncate SQL to the activity display limit. */
    char* normalized = key->parameterized_query;
    const int capacity = MAX_PARAM_QUERY_LEN;
    const ParamState& paramState = paramInfo->param_state;
    int queryOffset = 0;
    int outputOffset = 0;
    for (int i = 0; i < paramState.clocations_count; ++i) {
        const ParamLocationLen& literal = paramState.clocations[i];
        if (literal.length < 0) {
            continue; /* Duplicate source location. */
        }
        /* A rewrite can leave locations outside the original SQL text. */
        if (literal.length == 0 || literal.location < queryOffset || literal.location > queryLength - literal.length) {
            return false;
        }

        int copyLength = literal.location - queryOffset;
        if (copyLength >= capacity - outputOffset) {
            return false; /* The literal still needs one byte for '?'. */
        }
        if (copyLength > 0) {
            errno_t rc = memcpy_s(normalized + outputOffset, capacity - outputOffset, query + queryOffset, copyLength);
            securec_check(rc, "\0", "\0");
            outputOffset += copyLength;
        }
        normalized[outputOffset++] = '?';
        queryOffset = literal.location + literal.length;
    }

    int tailLength = queryLength - queryOffset;
    if (tailLength > capacity - outputOffset) {
        return false;
    }
    if (tailLength > 0) {
        errno_t rc = memcpy_s(normalized + outputOffset, capacity - outputOffset, query + queryOffset, tailLength);
        securec_check(rc, "\0", "\0");
        outputOffset += tailLength;
    }
    normalized[outputOffset] = '\0';
    key->query_len = outputOffset;
    key->num_param = paramInfo->param_count;
    key->database_id = u_sess->proc_cxt.MyDatabaseId;
    return true;
}

static int fillInConstantLengths(ParamState* pstate, const char* query)
{
    ParamLocationLen* locs = NULL;
    core_yyscan_t yyscanner;
    core_yy_extra_type yyextra;
    core_YYSTYPE yylval;
    YYLTYPE yylloc;
    int lastLoc = -1;
    int i;

    /*
     * Sort the records by location so that we can process them in order while
     * scanning the query text.
     */
    if (pstate->clocations_count > 1) {
        qsort(pstate->clocations, pstate->clocations_count, sizeof(ParamLocationLen), compLocation);
    }
    locs = pstate->clocations;

    /* initialize the flex scanner --- should match raw_parser() */
    yyscanner = scanner_init(query, &yyextra, &ScanKeywords, ScanKeywordTokens);
    /* Reuse the byte length of the original SQL captured by scanner_init. */
    const int queryLength = static_cast<int>(yyextra.scanbuflen);

    void* coreYYlex = u_sess->hook_cxt.coreYYlexHook ? u_sess->hook_cxt.coreYYlexHook : (void*)core_yylex;
    /* Search for each constant, in sequence */
    for (i = 0; i < pstate->clocations_count; i++) {
        int loc = locs[i].location;
        int tok;

        if (loc < 0 || loc >= queryLength) {
            break; /* Leave this span unresolved so normalization falls back. */
        }

        if (loc <= lastLoc) {
            locs[i].length = -1;
            continue; /* Duplicate constant, ignore */
        }
        /* Lex tokens until we find the desired constant */
        for (;;) {
            tok = ((coreYYlexFunc)coreYYlex)(&yylval, &yylloc, yyscanner);
            /* We should not hit end-of-string, but if we do, behave sanely */
            if (tok == 0) {
                break; /* out of inner for-loop */
            }
            /*
             * We should find the token position exactly, but if we somehow
             * run past it, work with that.
             */
            if (yylloc >= loc) {
                if (query[loc] == '-') {
                    tok = ((coreYYlexFunc)coreYYlex)(&yylval, &yylloc, yyscanner);
                    if (tok == 0) {
                        break; /* out of inner for-loop */
                    }
                }

                /*
                 * We now rely on the assumption that flex has placed a zero
                 * byte after the text of the current token in scanbuf.
                 */
                locs[i].length = strlen(yyextra.scanbuf + loc);
                break; /* out of inner for-loop */
            }
        }

        /* If we hit end-of-string, give up, leaving remaining spans unresolved. */
        if (tok == 0) {
            break;
        }

        lastLoc = loc;
    }

    scanner_finish(yyscanner);
    return queryLength;
}

static inline int compLocation(const void* a, const void* b)
{
    int l = ((const ParamLocationLen*)a)->location;
    int r = ((const ParamLocationLen*)b)->location;

    if (l < r) {
        return -1;
    } else if (l > r) {
        return +1;
    } else {
        return 0;
    }
}

void dropAllParameterizedQueries(void)
{
    HASH_SEQ_STATUS seq;
    ParamCachedPlan* entry = NULL;
    ResourceOwner originalOwner = t_thrd.utils_cxt.CurrentResourceOwner;

    /* nothing cached */
    if (!u_sess->param_cxt.parameterized_queries) {
        return;
    }

#define ReleaseTempResourceOwner()                                                                               \
    do {                                                                                                         \
        ResourceOwnerRelease(t_thrd.utils_cxt.CurrentResourceOwner, RESOURCE_RELEASE_BEFORE_LOCKS, false, true); \
        ResourceOwnerRelease(t_thrd.utils_cxt.CurrentResourceOwner, RESOURCE_RELEASE_LOCKS, false, true);        \
        ResourceOwnerRelease(t_thrd.utils_cxt.CurrentResourceOwner, RESOURCE_RELEASE_AFTER_LOCKS, false, true);  \
        if (NULL == originalOwner && t_thrd.utils_cxt.CurrentResourceOwner) {                                    \
            ResourceOwner tempOwner = t_thrd.utils_cxt.CurrentResourceOwner;                                     \
            t_thrd.utils_cxt.CurrentResourceOwner = originalOwner;                                               \
            ResourceOwnerDelete(tempOwner);                                                                      \
        }                                                                                                        \
    } while (0);

    if (NULL == originalOwner) {
        /*
         * make sure ResourceOwner is not null, since it may acess catalog
         * when the pooler tries to create new connections
         */
        t_thrd.utils_cxt.CurrentResourceOwner = ResourceOwnerCreate(NULL, "dropAllParameterizedQueries",
                                                                    THREAD_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_OPTIMIZER));
    }

    bool failFlagDropCachedPlan = false;
    ErrorData* edata = NULL;
    MemoryContext oldContext = CurrentMemoryContext;
    bool isSharedPlan = false;

    /* walk over cache */
    hash_seq_init(&seq, u_sess->param_cxt.parameterized_queries);
    while ((entry = (ParamCachedPlan*)hash_seq_search(&seq)) != NULL) {
        PG_TRY();
        {
            /* Release the plancache entry */
            Assert(entry->psrc->magic == CACHEDPLANSOURCE_MAGIC);
            isSharedPlan = entry->psrc->gpc.status.InShareTable();
            if (!isSharedPlan) {
                CN_GPC_LOG("prepare remove private", entry->psrc, entry->paramCachedKey.parameterized_query);
                dropParamCachedPlan(entry->psrc);
                CN_GPC_LOG("prepare remove private succ", 0, entry->paramCachedKey.parameterized_query);
            }
        }
        PG_CATCH();
        {
            failFlagDropCachedPlan = true;

            /* Must reset elog.c's state */
            MemoryContextSwitchTo(oldContext);
            edata = CopyErrorData();
            FlushErrorState();
            ereport(LOG, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_INTERNAL_ERROR),
                          errmsg("failed to drop cached plan when drop all prepared statements: %s", edata->message)));
            FreeErrorData(edata);
        }
        PG_END_TRY();
        if (isSharedPlan) {
            CN_GPC_LOG("prepare remove ", entry->psrc, entry->paramCachedKey.parameterized_query);
            /* sub refcount savely */
            entry->psrc->gpc.status.SubRefCount();
        }

        /* Now we can remove the hash table entry */
        dropFromQueryHashTable(&entry->paramCachedKey);
    }
    ReleaseTempResourceOwner();
    CN_GPC_LOG("remove prepare statment all", 0, 0);

    if (failFlagDropCachedPlan) {
        /* destory connections to other node to cleanup all cached statements */
        destroy_handles();
        ereport(ERROR,
                (errmodule(MOD_EXECUTOR), errcode(ERRCODE_INTERNAL_ERROR), errmsg("failed to drop cached plan")));
    }
}

static void dropFromQueryHashTable(const ParamCachedKey* key)
{
    hash_search(u_sess->param_cxt.parameterized_queries, key, HASH_REMOVE, NULL);
}

/*
 * dropParamCachedPlan: destroy a cached plan.
 *
 * Actually this only destroys the CachedPlanSource: any referenced CachedPlan
 * is released, but not destroyed until its refcount goes to zero.	That
 * handles the situation where DropCachedPlan is called while the plan is
 * still in use.
 */
static void dropParamCachedPlan(CachedPlanSource* plansource)
{
    Assert(plansource->magic == CACHEDPLANSOURCE_MAGIC);
    /* If it's been saved, remove it from the list */
    if (plansource->is_saved) {
        if (u_sess->param_cxt.first_saved_plan == plansource) {
            u_sess->param_cxt.first_saved_plan = plansource->next_saved;
        } else {
            CachedPlanSource* psrc = NULL;

            for (psrc = u_sess->param_cxt.first_saved_plan; psrc; psrc = psrc->next_saved) {
                if (psrc->next_saved == plansource) {
                    psrc->next_saved = plansource->next_saved;
                    break;
                }
            }
        }
        if (ENABLE_CN_GPC) {
            if (u_sess->param_cxt.ungpc_saved_plan == plansource) {
                u_sess->param_cxt.ungpc_saved_plan = plansource->next_saved;
            } else {
                CachedPlanSource* psrc = NULL;
                for (psrc = u_sess->param_cxt.ungpc_saved_plan; psrc; psrc = psrc->next_saved) {
                    if (psrc->next_saved == plansource) {
                        psrc->next_saved = plansource->next_saved;
                        break;
                    }
                }
            }
        }
        if (ENABLE_GPC)
            GPC_LOG("BEFORE DROP CACHE PLAN", plansource, plansource->stmt_name);
        plansource->is_saved = false;
    }
    plansource->next_saved = NULL;
    DropCachedPlanInternal(plansource);

    /* Mark it no longer valid */
    plansource->magic = 0;

    if (ENABLE_DN_GPC)
        GPC_LOG("DROP CACHE PLAN", plansource, 0);
    if (ENABLE_CN_GPC)
        CN_GPC_LOG("DROP CACHE PLAN", plansource, 0);

    /*
     * Remove the CachedPlanSource and all subsidiary data (including the
     * query_context if any).  But if it's a one-shot we can't free anything.
     */
    if (!plansource->is_oneshot)
        MemoryContextDelete(plansource->context);
}

extern uint32 cachedPlanKeyHashFunc(const void* key, Size keysize)
{
    const ParamCachedKey* paramCachedKey = (const ParamCachedKey*)key;
    uint32 hashValue1 =
        DatumGetUInt32(hash_any((const unsigned char*)paramCachedKey->parameterized_query, paramCachedKey->query_len));
    uint32 hashValue2 = DatumGetUInt32(
        hash_any((const unsigned char*)paramCachedKey->param_types, paramCachedKey->num_param * sizeof(Oid)));
    hashValue1 ^= hashValue2;
    return hashValue1;
}

extern int cachedPlanKeyHashMatch(const void* key1, const void* key2, Size keysize)
{
    ParamCachedKey* leftKey = (ParamCachedKey*)key1;
    ParamCachedKey* rightKey = (ParamCachedKey*)key2;
    Assert(leftKey != NULL);
    Assert(rightKey != NULL);

    if (memcmp(key1, key2, keysize)) {
        return 1;
    }

    return 0;
}

static void setParameterNode(const ParamLocationLen& location, Node* node)
{
    if (location.lc == NULL) {
        *location.node_addr = node;
    } else {
        lfirst(location.lc) = node;
    }
}

static void replaceWithParamRef(const ParamLocationLen& location, int number)
{
    ParamRef* paramRef = makeNode(ParamRef);
    paramRef->location = location.location;
    paramRef->number = number;
    setParameterNode(location, (Node*)paramRef);
}

static void composeParamInfo(ParameterizationInfo* paramInfo, ParamCachedKey* key)
{
    for (int i = 0; i < paramInfo->param_count; ++i) {
        A_Const* literal = (A_Const*)paramInfo->param_state.clocations[i].node;
        Const* constant = make_const(NULL, &literal->val, literal->location);
        key->param_types[i] = constant->consttype;
        paramInfo->param_state.params[i] = (Node*)constant;
    }
}

static CachedPlanSource* buildParamCachedPlan(Node* parsetree, const char* queryString,
                                              ParamCachedKey* paramCachedKey, ParameterizationInfo* paramInfo,
                                              ParamListInfo* paramListInfo, bool* paramListOwned)
{
    /* Only a cache miss needs ParamRefs in the raw parse tree. */
    for (int i = 0; i < paramInfo->param_count; ++i) {
        const ParamLocationLen& location = paramInfo->param_state.clocations[i];
        Node* current = location.lc == NULL ? *location.node_addr : (Node*)lfirst(location.lc);
        if (current != location.node) {
            /* A shared subtree may have exposed the same slot more than once. */
            parsetreeRollBack(paramInfo, i);
            return NULL;
        }
        replaceWithParamRef(location, i + 1);
    }
    /* Analysis can rewrite subtrees, so restore the caller's tree before analyzing the copy. */
    parsetree = (Node*)copyObject(parsetree);
    parsetreeRollBack(paramInfo, paramInfo->param_count);

    MemoryContext oldContext = MemoryContextSwitchTo(u_sess->top_portal_cxt);
    char cachedPlanName[NODENAMELEN];
    int rc = snprintf_s(cachedPlanName, NODENAMELEN, NODENAMELEN - 1, "anonymous_%lu_%d", t_thrd.proc_cxt.MyProcPid,
                        u_sess->param_cxt.param_cached_plan_count);
    securec_check_ss(rc, "", "");
    CachedPlanSource* psrc =
        CreateCachedPlan(parsetree, paramCachedKey->parameterized_query, cachedPlanName, CreateCommandTag(parsetree));
    MemoryContextSwitchTo(oldContext);
    /* Variable parameter analysis allocates and infers the target types independently of the key. */
    Oid* paramTypes = NULL;
    int nargs = 0;
    Query* query = parse_analyze_varparams(parsetree, queryString, &paramTypes, &nargs);
    if (paramInfo->param_count != nargs) {
        return NULL;
    }
    /* check all parameter types that were determined */
    if (!validateType(paramInfo->param_state.clocations, paramTypes, nargs)) {
        pfree_ext(psrc);
        return NULL;
    }
    List* queryList = QueryRewrite(query);

    *paramListInfo = syncParams(paramTypes, paramInfo, psrc, paramListOwned);
    if (*paramListInfo == NULL) {
        return NULL;
    }
    CompleteCachedPlan(psrc,
                       queryList,
                       NULL,
                       paramTypes,
                       NULL,
                       paramInfo->param_count,
                       NULL,
                       NULL,
                       0,
                       false,
                       cachedPlanName);

    storeParamCachedPlan(paramCachedKey, psrc);
    u_sess->param_cxt.param_cached_plan_count++;
    return psrc;
}

static bool tryBypass(CachedPlanSource* psrc, DestReceiver* dest, ParamListInfo paramListInfo,
                      char* completionTag, bool paramListOwned)
{
    OpFusion* opFusionObj = (OpFusion*)psrc->opFusionObj;
    /* Borrowed parameters already belong to a revalidated local InsertFusion. */
    Assert(paramListOwned || (opFusionObj != NULL && !opFusionObj->IsGlobal() &&
                             opFusionObj->m_local.m_optype == INSERT_FUSION &&
                             opFusionObj->m_local.m_outParams == NULL && opFusionObj->m_local.m_params == paramListInfo));
    if (opFusionObj != NULL) {
        if (paramListOwned && opFusionObj->IsGlobal()) {
            opFusionObj = (OpFusion *)OpFusion::FusionFactory(opFusionObj->m_global->m_type,
                                                              u_sess->cache_mem_cxt, psrc, NULL, paramListInfo);
            Assert(opFusionObj != NULL);
        }
        opFusionObj->setPreparedDestReceiver(dest);
        if (paramListOwned) {
            opFusionObj->useOuterParameter(paramListInfo);
        }
        opFusionObj->setCurrentOpFusionObj(opFusionObj);
        opFusionObj->m_local.m_isFirst = true; // for check ExecCheckRTPerms
        refreshEstateFirstAutoInc(opFusionObj);
        if (OpFusion::process(FUSION_EXECUTE, NULL, 0, completionTag, false, NULL)) {
            return true;
        }
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("Bypass process Failed")));
    }
    return false;
}

static void CopyPlanForGPCIfNecessary(CachedPlanSource* psrc, Portal portal)
{
    MemoryContext tmpCxt = NULL;
    bool needCopy = ENABLE_GPC && psrc->gplan;
    if (needCopy) {
        portal->stmts = CopyLocalStmt(portal->cplan->stmt_list, u_sess->temp_mem_cxt, &tmpCxt);
    }
}
static void refreshEstateFirstAutoInc(OpFusion* opfusionObj)
{
    if (opfusionObj->m_local.m_optype == INSERT_FUSION) {
        InsertFusion* insertFusion = (InsertFusion*)opfusionObj;
        insertFusion->ResetEstateAutoInc();
    }
    return;
}

static bool executeParamQuery(CachedPlanSource* psrc, ParamListInfo paramListInfo, DestReceiver* dest,
                              char* completionTag, CommandDest cmdDest)
{
    CachedPlan* cplan = NULL;
    List* plan_list = NIL;
    Portal portal = NULL;
    long count = FETCH_ALL;
    int eflags = 0;
    portal = CreateNewPortal();
    portal->visible = false;
    if (cmdDest == DestRemote) {
        SetRemoteDestReceiverParams(dest, portal);
    }

    if (ENABLE_CACHEDPLAN_MGR) {
        cplan = GetWiseCachedPlan(psrc, paramListInfo, false);
    } else {
        cplan = GetCachedPlan(psrc, paramListInfo, false);
    }
    plan_list = cplan->stmt_list;

    PortalDefineQuery(portal, NULL, psrc->query_string, psrc->commandTag, plan_list, cplan);
    portal->nextval_default_expr_type = psrc->nextval_default_expr_type;
    CopyPlanForGPCIfNecessary(psrc, portal);

    if (OpFusion::IsSqlBypass(psrc, plan_list)) {
        psrc->opFusionObj = OpFusion::FusionFactory(OpFusion::getFusionType(cplan, paramListInfo, NULL),
                                                    u_sess->cache_mem_cxt, psrc, NULL, paramListInfo);
        psrc->is_checked_opfusion = true;
        if (psrc->opFusionObj != NULL) {
            ((OpFusion*)psrc->opFusionObj)->setPreparedDestReceiver(dest);
            ((OpFusion*)psrc->opFusionObj)->useOuterParameter(paramListInfo);
            ((OpFusion*)psrc->opFusionObj)->setCurrentOpFusionObj((OpFusion*)psrc->opFusionObj);

            if (OpFusion::process(FUSION_EXECUTE, NULL, 0, completionTag, false, NULL)) {
                return true;
            }
            Assert(0);
            ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("Bypass process Failed")));
        }
    }

    /*
     * Run the portal as appropriate.
     */
    PortalStart(portal, paramListInfo, eflags, GetActiveSnapshot());

    (void)PortalRun(portal, count, false, dest, dest, completionTag);

    PortalDrop(portal, false);

    return true;
}

/* A variant of SaveCachedPlan */
void saveParamCachedPlan(CachedPlanSource* plansource)
{
    /* Assert caller is doing things in a sane order */
    Assert(plansource->magic == CACHEDPLANSOURCE_MAGIC);
    Assert(plansource->is_complete);
    Assert(!plansource->is_saved);
    Assert(plansource->gpc.status.InShareTable() == false);
    /* This seems worth a real test, though */
    if (plansource->is_oneshot)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("cannot save one-shot cached plan")));

    /*
     * In typical use, this function would be called before generating any
     * plans from the CachedPlanSource.  If there is a generic plan, moving it
     * into u_sess->cache_mem_cxt would be pretty risky since it's unclear
     * whether the caller has taken suitable care with making references
     * long-lived.	Best thing to do seems to be to discard the plan.
     */

    ReleaseGenericPlan(plansource);
    if (plansource->gpc.status.IsPrivatePlan()) {
        MemoryContextSetParent(plansource->context, u_sess->cache_mem_cxt);
    }

    START_CRIT_SECTION();
    ResourceOwnerForgetGMemContext(t_thrd.utils_cxt.TopTransactionResourceOwner, plansource->context);
    /*
     * Add the entry to the session's global list of cached plans.
     */
    if (ENABLE_CN_GPC) {
        plansource->gpc.status.SetLoc(GPC_SHARE_IN_LOCAL_SAVE_PLAN_LIST);
    }
    plansource->next_saved = u_sess->param_cxt.first_saved_plan;
    u_sess->param_cxt.first_saved_plan = plansource;
    plansource->is_saved = true;
    END_CRIT_SECTION();
}

static void parsetreeRollBack(const ParameterizationInfo* paramInfo, int replacedCount)
{
    for (int i = 0; i < replacedCount; ++i) {
        const ParamLocationLen& location = paramInfo->param_state.clocations[i];
        setParameterNode(location, location.node);
    }
}

static bool isDataValid(Oid paramType, Node* node)
{
    A_Const* aconst = (A_Const*)node;
    Value value = aconst->val;
    switch (paramType) {
        case INT1OID: {
            long num = value.val.ival;
            if (num < SCHAR_MIN || num > SCHAR_MAX) {
                return false;
            }
            break;
        }
        case INT2OID: {
            long num = value.val.ival;
            if (num < SHRT_MIN || num > SHRT_MAX) {
                return false;
            }
            break;
        }
        case INT4OID: {
            long num = value.val.ival;
            if (num < INT_MIN || num > INT_MAX) {
                return false;
            }
            break;
        }
        case INT8OID: {
            int64 num = 0L;
            if (nodeTag(&value) == T_Float) {
                if (!scanint8(strVal(&value), true, &num)) {
                    return false;
                }
                if (num < LONG_MIN || num > LONG_MAX) {
                    return false;
                }
            }
            break;
        }

        default:
            break;
    }
    return true;
}

static bool isTypeValid(Oid argType)
{
    /* INT16 is only available when enable_beta_features = on, and it will cause some problem,
    so we do not want handle it at least now */
    if (argType == InvalidOid || argType == UNKNOWNOID || argType == INT16OID) {
        return false;
    }
    return true;
}

static bool validateType(ParamLocationLen clocations[], Oid* argTypes, int nargs)
{
    Node* node = NULL;
    Oid argType = InvalidOid;
    for (int i = 0; i < nargs; i++) {
        node = clocations[i].node;
        argType = argTypes[i];
        if (!isTypeValid(argType) || !isDataValid(argType, node)) {
            return false;
        }
    }
    return true;
}

static void initCachedParamValidation(ParamCachedPlan* entry)
{
    CachedPlanSource* psrc = entry->psrc;
    int nargs = psrc->num_params;
    Assert(nargs >= 0 && nargs <= MAX_PARAM_NODES);
    Assert(nargs == entry->paramCachedKey.num_param);
    Assert(nargs == 0 || psrc->param_types != NULL);

    /* validateType() checked the fixed parameter types before the plan entered the cache. */
    entry->valueCheckCount = 0;
    for (int i = 0; i < nargs; ++i) {
        Oid type = psrc->param_types[i];
        if (type == INT1OID || type == INT2OID || type == INT4OID || type == INT8OID) {
            entry->valueCheckIndexes[entry->valueCheckCount++] = (uint8)i;
        }
    }
}

static bool validateCachedParams(const ParamCachedPlan* entry, const ParameterizationInfo* paramInfo)
{
    for (int i = 0; i < entry->valueCheckCount; ++i) {
        int index = entry->valueCheckIndexes[i];
        if (!isDataValid(entry->psrc->param_types[index], paramInfo->param_state.clocations[index].node)) {
            return false;
        }
    }
    return true;
}

void GPCreplacePlan(ParamCachedPlan* entry, CachedPlanSource* psrc)
{
    entry->psrc = psrc;
    initCachedParamValidation(entry);
}
