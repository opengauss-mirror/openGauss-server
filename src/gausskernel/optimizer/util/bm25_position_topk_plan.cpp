/*
 * Copyright (c) Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#include "postgres.h"

#include <cmath>

#include "access/datavec/bm25.h"
#include "access/datavec/bm25_position_catalog.h"
#include "access/datavec/bm25_position_expr.h"
#include "access/datavec/bm25_position_scan.h"
#include "access/datavec/bm25_position_topk.h"
#include "access/heapam.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_type.h"
#include "knl/knl_session.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/tlist.h"
#include "parser/parsetree.h"
#include "pgxc/pgxc.h"
#include "utils/snapmgr.h"
#include "utils/spccache.h"

namespace {
constexpr int MAX_EXPRESSIONS = 32;
constexpr Oid PLAIN_BM25_SCORE_OPERATOR = 6208;

bool IsSimpleInput(const Expr* value)
{
    return IsA(value, Const) || (IsA(value, Param) && ((const Param*)value)->paramkind == PARAM_EXTERN);
}

bool IsColumn(const Node* value, Index rti, Oid type)
{
    if (!IsA(value, Var)) {
        return false;
    }
    const Var* var = (const Var*)value;
    return var->varno == rti && var->varlevelsup == 0 && var->varattno > 0 && var->vartype == type;
}

Oid SecondaryType(Oid order)
{
    switch (order) {
        case INT2LTOID: case INT2GTOID: return INT2OID;
        case INT4LTOID: case INT4GTOID: return INT4OID;
        case INT8LTOID: case INT8GTOID: return INT8OID;
        default: return InvalidOid;
    }
}

bool IsLeaf(const Node* expr, Oid function, Index rti, Oid rel)
{
    if (!IsA(expr, Bm25PositionExpr)) {
        return false;
    }
    const auto* leaf = (const Bm25PositionExpr*)expr;
    return leaf->funcid == function && leaf->rteIndex == rti && leaf->relationOid == rel &&
        !OidIsValid(leaf->checkAsUser) && IsColumn((const Node*)leaf->document, rti, TEXTOID) &&
        ((const Var*)leaf->document)->varattno == leaf->attno && IsSimpleInput(leaf->query);
}

bool IsMatchLeaf(const Node* expr, Index rti, Oid rel)
{
    if (!IsA(expr, Bm25PositionExpr)) {
        return false;
    }
    const auto* leaf = (const Bm25PositionExpr*)expr;
    if (!IsBm25MatchFunction(leaf->funcid) || !IsLeaf(expr, leaf->funcid, rti, rel)) {
        return false;
    }
    return leaf->funcid == BM25_MATCH_MODE_PROC_OID ?
        leaf->matchMode != NULL && IsSimpleInput(leaf->matchMode) : leaf->matchMode == NULL;
}

bool IsResidual(Node* expr, Index rti)
{
    if (!IsA(expr, OpExpr)) {
        return false;
    }
    auto* op = (OpExpr*)expr;
    return (op->opno == TEXTEQOID || op->opno == OID_TEXT_LIKE_OP) && list_length(op->args) == 2 &&
        IsColumn((Node*)linitial(op->args), rti, TEXTOID) && IsSimpleInput((Expr*)lsecond(op->args));
}

// Strip safe residuals from conjunctions. Every arm of a disjunction
// must still have an indexable candidate before it can be pushed down.
bool ExtractPhraseCandidate(Node* expr, Index rti, Oid rel, List** leaves, int depth, int* count,
    bool* needsRecheck, Node** candidate)
{
    if (depth >= MAX_EXPRESSIONS || ++*count > MAX_EXPRESSIONS) {
        return false;
    }
    if (IsMatchLeaf(expr, rti, rel)) {
        *leaves = lappend(*leaves, expr);
        *candidate = expr;
        return true;
    }
    if (IsResidual(expr, rti)) {
        *needsRecheck = true;
        *candidate = NULL;
        return true;
    }
    if (!IsA(expr, BoolExpr)) {
        return false;
    }
    auto* boolean = (BoolExpr*)expr;
    if (boolean->args == NIL || (boolean->boolop != AND_EXPR && boolean->boolop != OR_EXPR)) {
        return false;
    }
    List* children = NIL;
    ListCell* lc = NULL;
    foreach (lc, boolean->args) {
        Node* child = NULL;
        if (!ExtractPhraseCandidate((Node*)lfirst(lc), rti, rel, leaves, depth + 1, count,
            needsRecheck, &child)) {
            return false;
        }
        if (child != NULL) {
            children = lappend(children, child);
        } else if (boolean->boolop == OR_EXPR) {
            return false;
        }
    }
    if (children == NIL) {
        *candidate = NULL;
    } else if (list_length(children) == 1) {
        *candidate = (Node*)linitial(children);
    } else {
        *candidate = (Node*)makeBoolExpr(boolean->boolop, children, boolean->location);
    }
    return true;
}

bool GetScores(Node* expr, Index rti, Oid rel, List** scores, std::size_t depth)
{
    if (depth >= bm25_position::MAX_SCORE_GROUPS ||
        static_cast<std::size_t>(list_length(*scores)) >= bm25_position::MAX_SCORE_GROUPS) {
        return false;
    }
    if (IsLeaf(expr, BM25_POSITION_SCORE_PROC_OID, rti, rel)) {
        *scores = lappend(*scores, expr);
        return true;
    }
    if (!IsA(expr, OpExpr)) {
        return false;
    }
    auto* plus = (OpExpr*)expr;
    if (plus->opno != BM25_POSITION_FLOAT8_ADD_OP || list_length(plus->args) != 2) {
        return false;
    }
    return GetScores((Node*)linitial(plus->args), rti, rel, scores, depth + 1) &&
        GetScores((Node*)lsecond(plus->args), rti, rel, scores, depth + 1);
}

bool IsPlainScore(Node* expr, Index rti)
{
    if (!IsA(expr, OpExpr)) {
        return false;
    }
    const auto* score = (const OpExpr*)expr;
    return score->opno == PLAIN_BM25_SCORE_OPERATOR && list_length(score->args) == 2 &&
        IsColumn((Node*)linitial(score->args), rti, TEXTOID) && IsSimpleInput((Expr*)lsecond(score->args));
}

bool FindPlainIndex(Node* score, const RelOptInfo* base, Oid preferred, List** indexOids)
{
    const auto* column = (const Var*)linitial(((OpExpr*)score)->args);
    const IndexOptInfo* best = NULL;
    int matches = 0;
    ListCell* lc = NULL;
    foreach (lc, base->indexlist) {
        const auto* index = (const IndexOptInfo*)lfirst(lc);
        if (index->relam == BM25_AM_OID && !index->bm25Positions &&
            index->nkeycolumns == 1 && index->ncolumns == 1 && index->indexkeys[0] == column->varattno &&
            index->indpred == NIL && index->indexprs == NIL && !index->ispartitionedindex &&
            !index->crossbucket && !index->isGlobal && !index->hypothetical &&
            (!OidIsValid(preferred) || index->indexoid == preferred)) {
            ++matches;
            best = index;
        }
    }
    // The legacy operator's score is tied to the scan's dictionary. Preserve
    // its chosen index, and decline an ambiguous sequential-scan source.
    if (best == NULL || matches != 1) {
        return false;
    }
    *indexOids = lappend_oid(*indexOids, best->indexoid);
    return true;
}

bool FindEligibleIndexes(List* expressions, const RelOptInfo* base, Relation heap, Snapshot snapshot,
    List** indexOids, List** coveredAttributes)
{
    ListCell* lc = NULL;
    foreach (lc, expressions) {
        const auto* expr = (const Bm25PositionExpr*)lfirst(lc);
        if (list_member_int(*coveredAttributes, expr->attno)) {
            continue;
        }
        std::int64_t binding = 0;
        if (!bm25_position::ResolveColumnAnalyzer(heap, expr->attno, snapshot, &binding)) {
            return false;
        }
        const IndexOptInfo* best = NULL;
        ListCell* ic = NULL;
        foreach (ic, base->indexlist) {
            const auto* index = (const IndexOptInfo*)lfirst(ic);
            if (index->bm25Positions && index->nkeycolumns == 1 && index->ncolumns == 1 &&
                index->indexkeys[0] == expr->attno && index->indpred == NIL && index->indexprs == NIL &&
                !index->ispartitionedindex && !index->crossbucket && !index->isGlobal && !index->hypothetical) {
                Relation candidate = relation_open(index->indexoid, NoLock);
                std::int64_t analyzer = 0;
                const bool matches = bm25_position::ResolveIndexAnalyzer(candidate, snapshot, &analyzer) &&
                    binding == analyzer;
                relation_close(candidate, NoLock);
                if (matches && (best == NULL || index->pages < best->pages ||
                    (index->pages == best->pages && index->indexoid < best->indexoid))) {
                    best = index;
                }
            }
        }
        if (best == NULL) {
            return false;
        }
        *indexOids = lappend_oid(*indexOids, best->indexoid);
        *coveredAttributes = lappend_int(*coveredAttributes, expr->attno);
    }
    return true;
}
} // namespace

Plan* Bm25PositionTopKPlan(PlannerInfo* root, Plan* fallback, double estimatedBound)
{
    Query* query = root->parse;
    Plan* input = fallback == NULL ? NULL : outerPlan(fallback);
    if (!IS_SINGLE_NODE || root->query_level != 1 || fallback == NULL || !IsA(fallback, Sort) ||
        input == NULL || (!IsA(input, SeqScan) && !IsA(input, BitmapHeapScan) && !IsA(input, IndexScan)) ||
        fallback->dop > 1 || input->dop > 1 ||
        query->commandType != CMD_SELECT || query->limitCount == NULL || query->limitIsPercent ||
        query->limitWithTies || query->hasTargetSRFs || query->rowMarks != NIL || query->hasRowSecurity ||
        query->hasAggs || query->hasWindowFuncs || query->distinctClause != NIL || query->setOperations != NULL) {
        return fallback;
    }
    auto* sort = (Sort*)fallback;
    auto* scan = (Scan*)input;
    Index rti = scan->scanrelid;
    RangeTblEntry* rte = rt_fetch(rti, query->rtable);
    if (sort->numCols != 2 || sort->sortOperators[0] != FLOAT8GTOID ||
        rte->security_barrier || rte->securityQuals != NIL || !equal(fallback->targetlist, input->targetlist)) {
        return fallback;
    }
    const Oid secondaryType = SecondaryType(sort->sortOperators[1]);
    TargetEntry* orderScore = get_tle_by_resno(input->targetlist, sort->sortColIdx[0]);
    TargetEntry* orderKey = get_tle_by_resno(input->targetlist, sort->sortColIdx[1]);
    List* scores = NIL;
    const bool plainScore = orderScore != NULL && IsPlainScore((Node*)orderScore->expr, rti);
    if (orderScore == NULL || orderKey == NULL || !OidIsValid(secondaryType) ||
        !IsColumn((Node*)orderKey->expr, rti, secondaryType) ||
        (!plainScore && !GetScores((Node*)orderScore->expr, rti, rte->relid, &scores, 0)) ||
        (!plainScore && IsA(input, IndexScan))) {
        return fallback;
    }
    ListCell* lc = NULL;
    int output = 1;
    foreach (lc, input->targetlist) {
        auto* tle = (TargetEntry*)lfirst(lc);
        if (tle->resno != output++ || (!equal(tle->expr, orderScore->expr) &&
            (!IsA(tle->expr, Var) || ((Var*)tle->expr)->varattno <= 0 ||
                ((Var*)tle->expr)->varno != rti || ((Var*)tle->expr)->varlevelsup != 0))) {
            return fallback;
        }
    }
    List* phraseParts = NIL;
    List* leaves = NIL;
    List* residual = NIL;
    bool needsRecheck = false;
    bool hasLike = false;
    int predicateNodes = 0;
    // The BitmapHeapScan may enforce some restrictions through its bitmap
    // alone. Recheck the original base-table quals when bypassing that bitmap.
    List* quals = (IsA(input, BitmapHeapScan) || IsA(input, IndexScan)) ?
        (List*)query->jointree->quals : input->qual;
    foreach (lc, quals) {
        Node* expr = (Node*)lfirst(lc);
        if (IsResidual(expr, rti)) {
            residual = lappend(residual, expr);
            hasLike = hasLike || ((OpExpr*)expr)->opno == OID_TEXT_LIKE_OP;
        } else {
            Node* candidate = NULL;
            if (!ExtractPhraseCandidate(expr, rti, rte->relid, &leaves, 0, &predicateNodes,
                &needsRecheck, &candidate)) {
                return fallback;
            }
            if (candidate != NULL) {
                phraseParts = lappend(phraseParts, candidate);
            }
        }
    }
    List* indexOids = NIL;
    List* covered = NIL;
    // LIKE is a raw-text predicate: a matching substring can lie inside a
    // token, and therefore have no matching BM25 posting or have score zero.
    // Plain-score execution filters before ranking and completes zero-score
    // matches from every heap root whenever positive matches cannot fill K.
    const bool heapCandidates = plainScore && phraseParts == NIL && hasLike && !needsRecheck;
    if ((plainScore && !heapCandidates) || (!plainScore && phraseParts == NIL) ||
        !ActiveSnapshotSet() || !IsMVCCSnapshot(GetActiveSnapshot())) {
        return fallback;
    }
    const auto* base = root->simple_rel_array[rti];
    Snapshot snapshot = GetActiveSnapshot();
    Relation heap = heap_open(rte->relid, NoLock);
    const Oid preferredPlainIndex = IsA(input, IndexScan) ? ((IndexScan*)input)->indexid : InvalidOid;
    const bool hasIndexes = plainScore ? FindPlainIndex((Node*)orderScore->expr, base, preferredPlainIndex, &indexOids) :
        (FindEligibleIndexes(leaves, base, heap, snapshot, &indexOids, &covered) &&
        FindEligibleIndexes(scores, base, heap, snapshot, &indexOids, &covered));
    heap_close(heap, NoLock);
    list_free(covered);
    if (!hasIndexes) {
        return fallback;
    }
    foreach (lc, indexOids) {
        root->glob->relationOids = list_append_unique_oid(root->glob->relationOids, lfirst_oid(lc));
    }
    auto* topk = makeNode(ExtensiblePlan);
    topk->scan.plan = *fallback;
    // Estimate conservatively without analyzing terms or loading corpus statistics during planning.
    double seqPageCost = 0.0;
    double randomPageCost = 0.0;
    get_tablespace_page_costs(base->reltablespace, &randomPageCost, &seqPageCost);
    const double cpuOp = u_sess->attr.attr_sql.cpu_operator_cost;
    const double cpuTuple = u_sess->attr.attr_sql.cpu_tuple_cost;
    const double phrases = list_length(leaves);
    const double scoreCount = plainScore ? 1 : list_length(scores);
    const double k = estimatedBound > 0 ? Min(estimatedBound, fallback->plan_rows) : fallback->plan_rows;
    const double logK = std::log2(Max(2.0, k));
    const double candidates = Min(Max(fallback->plan_rows * 4.0, base->tuples * 0.10), base->tuples);
    const double heapPages = Min(static_cast<double>(base->pages), candidates);
    const double scanCost = list_length(indexOids) * randomPageCost * 4.0 +
        heapPages * (0.75 * seqPageCost + 0.25 * randomPageCost) +
        candidates * (cpuTuple + cpuOp * (4.0 * phrases + 3.0 * scoreCount + logK));
    const double ordinaryCost = fallback->total_cost +
        Max(fallback->plan_rows, base->tuples * 0.1) * cpuOp * (8.0 * phrases + 8.0 * scoreCount);
    const double totalScanCost = scanCost + k * cpuTuple;
    if (std::isfinite(totalScanCost) && totalScanCost < ordinaryCost) {
        topk->scan.plan.startup_cost = scanCost;
        topk->scan.plan.total_cost = totalScanCost;
    }
    NodeSetTag(&topk->scan.plan, T_ExtensiblePlan);
    topk->scan.plan.lefttree = NULL;
    topk->scan.plan.righttree = NULL;
    topk->scan.plan.qual = needsRecheck ? quals : residual;
    topk->scan.scanrelid = rti;
    topk->extensible_plans = list_make1(fallback);
    topk->extensible_exprs = list_make2(make_ands_explicit(phraseParts), orderScore->expr);
    topk->extensible_private = lappend(list_make4(indexOids, makeInteger(((Var*)orderKey->expr)->varattno),
        makeInteger(sort->nullsFirst[0]), makeInteger(sort->nullsFirst[1])), makeInteger(orderScore->resno));
    topk->extensible_private = lappend(topk->extensible_private, makeInteger(needsRecheck));
    topk->extensible_private = lappend(topk->extensible_private, makeInteger(secondaryType));
    topk->extensible_private = lappend(topk->extensible_private, makeInteger(heapCandidates));
    topk->extensible_private = lappend(topk->extensible_private, makeInteger(plainScore));
    topk->extensible_relids = bms_make_singleton(rti);
    topk->methods = &Bm25PositionTopKPlanMethods;
    return &topk->scan.plan;
}
