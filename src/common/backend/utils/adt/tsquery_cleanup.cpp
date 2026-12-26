/* -------------------------------------------------------------------------
 *
 * tsquery_cleanup.c
 *	 Cleanup query from NOT values and/or stopword
 *	 Utility functions to correct work.
 *
 * Portions Copyright (c) 1996-2025, PostgreSQL Global Development Group
 *
 *
 * IDENTIFICATION
 *	  src/backend/utils/adt/tsquery_cleanup.c
 *
 * -------------------------------------------------------------------------
 */

#include "postgres.h"
#include "knl/knl_variable.h"

#include "tsearch/ts_utils.h"
#include "miscadmin.h"

typedef struct NODE {
    struct NODE* left;
    struct NODE* right;
    QueryItem* valnode;
} NODE;

/*
 * make query tree from plain view of query
 */
static NODE* maketree(QueryItem* in)
{
    NODE* node = (NODE*)palloc(sizeof(NODE));

    check_stack_depth();
    node->valnode = in;
    node->right = node->left = NULL;
    if (in->type == QI_OPR) {
        node->right = maketree(in + 1);
        if (in->qoperator.oper != OP_NOT)
            node->left = maketree(in + in->qoperator.left);
    }
    return node;
}

/*
 * Internal state for plaintree and plainnode
 */
typedef struct {
    QueryItem* ptr;
    int len; /* allocated size of ptr */
    int cur; /* number of elements in ptr */
} PLAINTREE;

static void plainnode(PLAINTREE* state, NODE* node)
{
    errno_t rc;
    /* since this function recurses, it could be driven to stack overflow. */
    check_stack_depth();

    if (state->cur == state->len) {
        state->len *= 2;
        state->ptr = (QueryItem*)repalloc((void*)state->ptr, state->len * sizeof(QueryItem));
    }
    rc = memcpy_s((void*)&(state->ptr[state->cur]), sizeof(QueryItem), (void*)node->valnode, sizeof(QueryItem));
    securec_check(rc, "\0", "\0");
    if (node->valnode->type == QI_VAL)
        state->cur++;
    else if (node->valnode->qoperator.oper == OP_NOT) {
        state->ptr[state->cur].qoperator.left = 1;
        state->cur++;
        plainnode(state, node->right);
    } else {
        int cur = state->cur;

        state->cur++;
        plainnode(state, node->right);
        state->ptr[cur].qoperator.left = state->cur - cur;
        plainnode(state, node->left);
    }
    pfree_ext(node);
}

/*
 * make plain view of tree from a NODE-tree representation
 */
static QueryItem* plaintree(NODE* root, int* len)
{
    PLAINTREE pl;

    pl.cur = 0;
    pl.len = 16;
    if (root && (root->valnode->type == QI_VAL || root->valnode->type == QI_OPR)) {
        pl.ptr = (QueryItem*)palloc(pl.len * sizeof(QueryItem));
        plainnode(&pl, root);
    } else
        pl.ptr = NULL;
    *len = pl.cur;
    return pl.ptr;
}

static void freetree(NODE* node)
{
    /* since this function recurses, it could be driven to stack overflow. */
    check_stack_depth();

    if (node == NULL)
        return;
    if (node->left != NULL)
        freetree(node->left);
    if (node->right != NULL)
        freetree(node->right);
    pfree_ext(node);
}

/*
 * clean tree for ! operator.
 * It's useful for debug, but in
 * other case, such view is used with search in index.
 * Operator ! always return TRUE
 */
static NODE* clean_NOT_intree(NODE* node)
{
    /* since this function recurses, it could be driven to stack overflow. */
    check_stack_depth();

    if (node->valnode->type == QI_VAL)
        return node;

    if (node->valnode->qoperator.oper == OP_NOT) {
        freetree(node);
        return NULL;
    }

    /* operator & or | */
    if (node->valnode->qoperator.oper == OP_OR) {
        if ((node->left = clean_NOT_intree(node->left)) == NULL ||
            (node->right = clean_NOT_intree(node->right)) == NULL) {
            freetree(node);
            return NULL;
        }
    } else {
        NODE* res = node;

        Assert(node->valnode->qoperator.oper == OP_AND || node->valnode->qoperator.oper == OP_PHRASE);

        node->left = clean_NOT_intree(node->left);
        node->right = clean_NOT_intree(node->right);
        if (node->left == NULL && node->right == NULL) {
            pfree_ext(node);
            res = NULL;
        } else if (node->left == NULL) {
            res = node->right;
            pfree_ext(node);
        } else if (node->right == NULL) {
            res = node->left;
            pfree_ext(node);
        }
        return res;
    }
    return node;
}

QueryItem* clean_NOT(QueryItem* ptr, int* len)
{
    NODE* root = maketree(ptr);

    return plaintree(clean_NOT_intree(root), len);
}

/*
 * PostgreSQL 18 stopword cleanup: removing a phrase operand must preserve
 * its width at adjacent phrase operators.  For example, (b <-> a) <-> c,
 * with stopword a, becomes b <2> c.  Separate left/right corrections also
 * handle nested phrases with different distances.
 */
static NODE* clean_stopword_intree(NODE* node, int* ladd, int* radd)
{
    check_stack_depth();
    *ladd = *radd = 0;

    if (node->valnode->type == QI_VAL)
        return node;
    if (node->valnode->type == QI_VALSTOP) {
        pfree_ext(node);
        return NULL;
    }

    Assert(node->valnode->type == QI_OPR);
    if (node->valnode->qoperator.oper == OP_NOT) {
        node->right = clean_stopword_intree(node->right, ladd, radd);
        if (node->right == NULL) {
            freetree(node);
            return NULL;
        }
        return node;
    }

    NODE* res = node;
    int lladd, lradd, rladd, rradd;
    node->left = clean_stopword_intree(node->left, &lladd, &lradd);
    node->right = clean_stopword_intree(node->right, &rladd, &rradd);
    bool isphrase = node->valnode->qoperator.oper == OP_PHRASE;
    int distance = isphrase ? node->valnode->qoperator.distance : 0;

    if (node->left == NULL && node->right == NULL) {
        *ladd = *radd = isphrase ? Min(MAXENTRYPOS, lladd + distance + rladd) : Max(lladd, rladd);
        freetree(node);
        return NULL;
    } else if (node->left == NULL) {
        *ladd = isphrase ? Min(MAXENTRYPOS, lladd + distance + rladd) : rladd;
        *radd = rradd;
        res = node->right;
        pfree_ext(node);
    } else if (node->right == NULL) {
        *ladd = lladd;
        *radd = isphrase ? Min(MAXENTRYPOS, lradd + distance + rradd) : lradd;
        res = node->left;
        pfree_ext(node);
    } else if (isphrase) {
        /* MAXENTRYPOS is beyond any representable position difference. */
        node->valnode->qoperator.distance = Min(MAXENTRYPOS, distance + lradd + rladd);
        *ladd = lladd;
        *radd = rradd;
    }
    return res;
}

QueryItem* clean_fakeval(QueryItem* ptr, int* len)
{
    int ladd, radd;
    NODE* root = clean_stopword_intree(maketree(ptr), &ladd, &radd);
    if (root == NULL) {
        ereport(NOTICE, (errmsg("text-search query contains only stop words or doesn't contain lexemes, ignored")));
        *len = 0;
        return NULL;
    }
    return plaintree(root, len);
}
