/*
 * openGauss is licensed under Mulan PSL v2.
 * See http://license.coscl.org.cn/MulanPSL2.
 */
#ifndef BM25_POSITION_EXPR_H
#define BM25_POSITION_EXPR_H

#include "postgres.h"
#include "nodes/execnodes.h"
#include "nodes/parsenodes.h"

#define BM25_MATCH_PHRASE_PROC_OID 9796
#define BM25_POSITION_SCORE_PROC_OID 9797
#define BM25_MATCH_PROC_OID 9802
#define BM25_MATCH_MODE_PROC_OID 9803

inline bool IsBm25MatchFunction(Oid funcid)
{
    return funcid == BM25_MATCH_PHRASE_PROC_OID || funcid == BM25_MATCH_PROC_OID ||
        funcid == BM25_MATCH_MODE_PROC_OID;
}

inline bool IsBm25PositionFunction(Oid funcid)
{
    return IsBm25MatchFunction(funcid) || funcid == BM25_POSITION_SCORE_PROC_OID;
}

/* Bind one expression tree in the current Query level, after pull-up. */
extern Node* Bm25BindPositionExprs(Node* expression, Query* query);
extern bool Bm25BindPositionQuery(Query* query);
extern void Bm25CheckPositionExprExecute(Oid funcid);
extern bool Bm25ParseMatchMode(Datum mode, bool* usesAnd);

extern Datum Bm25EvaluatePositionExpr(ExprContext* econtext, const Bm25PositionExpr* expr, Datum document,
    bool documentNull, Datum query, bool queryNull, Datum mode, bool modeNull, bool* resultNull);

#endif
