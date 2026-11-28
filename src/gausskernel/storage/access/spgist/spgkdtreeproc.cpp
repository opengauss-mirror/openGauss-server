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
 */
/* -------------------------------------------------------------------------
 *
 * spgkdtreeproc.cpp
 *	  implementation of k-d tree over points for SP-GiST
 *
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *			src/gausskernel/storage/access/spgist/spgkdtreeproc.cpp
 *
 * -------------------------------------------------------------------------
 */
#include <math.h>

#include "postgres.h"
#include "knl/knl_variable.h"

#include "access/gist.h" /* for RTree strategy numbers */
#include "access/spgist.h"
#include "catalog/pg_type.h"
#include "utils/builtins.h"
#include "utils/geo_decls.h"

Datum spg_kd_config(PG_FUNCTION_ARGS)
{
    spgConfigOut *cfg = (spgConfigOut *)PG_GETARG_POINTER(1);

    cfg->prefixType = FLOAT8OID;
    cfg->labelType = VOIDOID; /* we don't need node labels */
    cfg->canReturnData = true;
    cfg->longValuesOK = false;
    PG_RETURN_VOID();
}

static int getSide(double coord, bool isX, Point *tst)
{
    double tstcoord = (isX) ? tst->x : tst->y;

    if (coord > tstcoord) {
        return 1;
    } else if (coord < tstcoord) {
        return -1;
    } else {
        return 0;
    }
}

Datum spg_kd_choose(PG_FUNCTION_ARGS)
{
    spgChooseIn *in = (spgChooseIn *)PG_GETARG_POINTER(0);
    spgChooseOut *out = (spgChooseOut *)PG_GETARG_POINTER(1);
    Point *inPoint = DatumGetPointP(in->datum);
    double coord;

    if (in->allTheSame) {
        ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION),
                        errmsg("allTheSame should not occur for k-d trees")));
    }

    Assert(in->hasPrefix);
    coord = DatumGetFloat8(in->prefixDatum);

    Assert(in->nNodes == 2);

    out->resultType = spgMatchNode;
    out->result.matchNode.nodeN = (getSide(coord, in->level % 2, inPoint) > 0) ? 0 : 1;
    out->result.matchNode.levelAdd = 1;
    out->result.matchNode.restDatum = PointPGetDatum(inPoint);

    PG_RETURN_VOID();
}

typedef struct SortedPoint {
    Point *p;
    int i;
} SortedPoint;

static int x_cmp(const void *a, const void *b)
{
    SortedPoint *pa = (SortedPoint *)a;
    SortedPoint *pb = (SortedPoint *)b;

    if (pa->p->x == pb->p->x) {
        return 0;
    }
    return (pa->p->x > pb->p->x) ? 1 : -1;
}

static int y_cmp(const void *a, const void *b)
{
    SortedPoint *pa = (SortedPoint *)a;
    SortedPoint *pb = (SortedPoint *)b;

    if (pa->p->y == pb->p->y) {
        return 0;
    }
    return (pa->p->y > pb->p->y) ? 1 : -1;
}

Datum spg_kd_picksplit(PG_FUNCTION_ARGS)
{
    spgPickSplitIn *in = (spgPickSplitIn *)PG_GETARG_POINTER(0);
    spgPickSplitOut *out = (spgPickSplitOut *)PG_GETARG_POINTER(1);
    int i;
    int middle;
    SortedPoint *sorted = NULL;
    double coord;

    sorted = (SortedPoint *)palloc(sizeof(*sorted) * in->nTuples);
    for (i = 0; i < in->nTuples; i++) {
        sorted[i].p = DatumGetPointP(in->datums[i]);
        sorted[i].i = i;
    }

    qsort(sorted, in->nTuples, sizeof(*sorted), (in->level % 2) ? x_cmp : y_cmp);
    middle = in->nTuples / 2;
    coord = (in->level % 2) ? sorted[middle].p->x : sorted[middle].p->y;

    out->hasPrefix = true;
    out->prefixDatum = Float8GetDatum(coord);

    out->nNodes = 2;
    out->nodeLabels = NULL; /* we don't need node labels */

    out->mapTuplesToNodes = (int *)palloc(sizeof(int) * in->nTuples);
    out->leafTupleDatums = (Datum *)palloc(sizeof(Datum) * in->nTuples);

    /*
     * Note: points that have coordinates exactly equal to coord may get
     * classified into either node, depending on where they happen to fall in
     * the sorted list.  This is okay as long as the inner_consistent function
     * descends into both sides for such cases.  This is better than the
     * alternative of trying to have an exact boundary, because it keeps the
     * tree balanced even when we have many instances of the same point value.
     * So we should never trigger the allTheSame logic.
     */
    for (i = 0; i < in->nTuples; i++) {
        Point *p = sorted[i].p;
        int n = sorted[i].i;

        out->mapTuplesToNodes[n] = (i < middle) ? 0 : 1;
        out->leafTupleDatums[n] = PointPGetDatum(p);
    }

    PG_RETURN_VOID();
}

Datum spg_kd_inner_consistent(PG_FUNCTION_ARGS)
{
    spgInnerConsistentIn *in = (spgInnerConsistentIn *)PG_GETARG_POINTER(0);
    spgInnerConsistentOut *out = (spgInnerConsistentOut *)PG_GETARG_POINTER(1);
    double coord;
    uint32 which;
    int i;

    Assert(in->hasPrefix);
    coord = DatumGetFloat8(in->prefixDatum);

    if (in->allTheSame) {
        ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION),
                        errmsg("allTheSame should not occur for k-d trees")));
    }

    Assert(in->nNodes == 2);

    /* "which" is a bitmask of children that satisfy all constraints */
    which = (1 << 1) | (1 << 2);

    for (i = 0; i < in->nkeys; i++) {
        Point *query = DatumGetPointP(in->scankeys[i].sk_argument);
        BOX *boxQuery = NULL;

        switch (in->scankeys[i].sk_strategy) {
            case RTLeftStrategyNumber:
                if ((in->level % 2) != 0 && FPlt(query->x, coord)) {
                    which &= (1 << 1);
                }
                break;
            case RTRightStrategyNumber:
                if ((in->level % 2) != 0 && FPgt(query->x, coord)) {
                    which &= (1 << 2);
                }
                break;
            case RTSameStrategyNumber:
                if ((in->level % 2) != 0) {
                    if (FPlt(query->x, coord)) {
                        which &= (1 << 1);
                    } else if (FPgt(query->x, coord)) {
                        which &= (1 << 2);
                    }
                } else {
                    if (FPlt(query->y, coord)) {
                        which &= (1 << 1);
                    } else if (FPgt(query->y, coord)) {
                        which &= (1 << 2);
                    }
                }
                break;
            case RTBelowStrategyNumber:
                if ((in->level % 2) == 0 && FPlt(query->y, coord)) {
                    which &= (1 << 1);
                }
                break;
            case RTAboveStrategyNumber:
                if ((in->level % 2) == 0 && FPgt(query->y, coord)) {
                    which &= (1 << 2);
                }
                break;
            case RTContainedByStrategyNumber:

                /*
                 * For this operator, the query is a box not a point.  We
                 * cheat to the extent of assuming that DatumGetPointP won't
                 * do anything that would be bad for a pointer-to-box.
                 */
                boxQuery = DatumGetBoxP(in->scankeys[i].sk_argument);

                if ((in->level % 2) != 0) {
                    if (FPlt(boxQuery->high.x, coord)) {
                        which &= (1 << 1);
                    } else if (FPgt(boxQuery->low.x, coord)) {
                        which &= (1 << 2);
                    }
                } else {
                    if (FPlt(boxQuery->high.y, coord)) {
                        which &= (1 << 1);
                    } else if (FPgt(boxQuery->low.y, coord)) {
                        which &= (1 << 2);
                    }
                }
                break;
            default:
                ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                                errmsg("unrecognized strategy number: %d", in->scankeys[i].sk_strategy)));
                break;
        }

        if (which == 0) {
            break; /* no need to consider remaining conditions */
        }
    }

    /* We must descend into the children identified by which */
    out->nodeNumbers = (int *)palloc(sizeof(int) * 2);
    out->nNodes = 0;
    for (i = 1; i <= 2; i++) {
        if (which & (1U << (uint32)i)) {
            out->nodeNumbers[out->nNodes++] = i - 1;
        }
    }

    /* Set up level increments, too */
    out->levelAdds = (int *)palloc(sizeof(int) * 2);
    out->levelAdds[0] = 1;
    out->levelAdds[1] = 1;

    PG_RETURN_VOID();
}
