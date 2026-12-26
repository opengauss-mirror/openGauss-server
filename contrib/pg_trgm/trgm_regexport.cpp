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

/* Native openGauss regex NFA accessors, kept plugin-local because some
 * kernel builds do not export these symbols. No regex-engine changes. */
/* -------------------------------------------------------------------------
 *
 * regexport.c
 *	  Functions for exporting info about a regex's NFA
 *
 * In this implementation, the NFA defines a necessary but not sufficient
 * condition for a string to match the regex: that is, there can be strings
 * that match the NFA but don't match the full regex, but not vice versa.
 * Thus, for example, it is okay for the functions below to ignore lookaround
 * constraints, which merely constrain the string some more.
 *
 * Notice that these functions return info into caller-provided arrays
 * rather than doing their own malloc's.  This simplifies the APIs by
 * eliminating a class of error conditions, and in the case of colors
 * allows the caller to decide how big is too big to bother with.
 *
 *
 * Portions Copyright (c) 2013-2016, PostgreSQL Global Development Group
 * Portions Copyright (c) 1998, 1999 Henry Spencer
 *
 * IDENTIFICATION
 *	  src/backend/regex/regexport.c
 *
 *-------------------------------------------------------------------------
 */

#include "regex/regguts.h"

#include "trgm_regexport.h"

/*
 * Get total number of NFA states.
 */
int trgm_reg_getnumstates(const regex_t* regex)
{
    struct cnfa* cnfa;

    Assert(regex != NULL && regex->re_magic == REMAGIC);
    cnfa = &((struct guts*)regex->re_guts)->search;

    return cnfa->nstates;
}

/*
 * Get initial state of NFA.
 */
int trgm_reg_getinitialstate(const regex_t* regex)
{
    struct cnfa* cnfa;

    Assert(regex != NULL && regex->re_magic == REMAGIC);
    cnfa = &((struct guts*)regex->re_guts)->search;

    return cnfa->pre;
}

/*
 * Get final state of NFA.
 */
int trgm_reg_getfinalstate(const regex_t* regex)
{
    struct cnfa* cnfa;

    Assert(regex != NULL && regex->re_magic == REMAGIC);
    cnfa = &((struct guts*)regex->re_guts)->search;

    return cnfa->post;
}

/*
 * Get number of outgoing NFA arcs of state number "st".
 *
 * Note: LACON arcs are ignored, both here and in trgm_reg_getoutarcs().
 */
int trgm_reg_getnumoutarcs(const regex_t* regex, int st)
{
    struct cnfa* cnfa;
    struct carc* ca;
    int count;

    Assert(regex != NULL && regex->re_magic == REMAGIC);
    cnfa = &((struct guts*)regex->re_guts)->search;
    if (st < 0 || st >= cnfa->nstates) {
        return 0;
    }
    count = 0;
    for (ca = cnfa->states[st]; ca->co != COLORLESS; ca++) {
        if (ca->co < cnfa->ncolors) {
            count++;
        }
    }
    return count;
}

/*
 * Write array of outgoing NFA arcs of state number "st" into arcs[],
 * whose length arcs_len must be at least as long as indicated by
 * trgm_reg_getnumoutarcs(), else not all arcs will be returned.
 */
void trgm_reg_getoutarcs(const regex_t* regex, int st, RegexArcT* arcs, int arcsLen)
{
    struct cnfa* cnfa;
    struct carc* ca;

    Assert(regex != NULL && regex->re_magic == REMAGIC);
    cnfa = &((struct guts*)regex->re_guts)->search;
    if (st < 0 || st >= cnfa->nstates || arcsLen <= 0) {
        return;
    }
    for (ca = cnfa->states[st]; ca->co != COLORLESS; ca++) {
        if (ca->co < cnfa->ncolors) {
            arcs->co = ca->co;
            arcs->to = ca->to;
            arcs++;
            if (--arcsLen == 0) {
                break;
            }
        }
    }
}

/*
 * Get total number of colors.
 */
int trgm_reg_getnumcolors(const regex_t* regex)
{
    struct colormap* cm;

    Assert(regex != NULL && regex->re_magic == REMAGIC);
    cm = &((struct guts*)regex->re_guts)->cmap;

    return cm->max + 1;
}

/*
 * Check if color is beginning of line/string.
 *
 * (We might at some point need to offer more refined handling of pseudocolors,
 * but this will do for now.)
 */
int trgm_reg_colorisbegin(const regex_t* regex, int co)
{
    struct cnfa* cnfa;

    Assert(regex != NULL && regex->re_magic == REMAGIC);
    cnfa = &((struct guts*)regex->re_guts)->search;
    if (co == cnfa->bos[0] || co == cnfa->bos[1]) {
        return true;
    } else {
        return false;
    }
}

/*
 * Check if color is end of line/string.
 */
int trgm_reg_colorisend(const regex_t* regex, int co)
{
    struct cnfa* cnfa;

    Assert(regex != NULL && regex->re_magic == REMAGIC);
    cnfa = &((struct guts*)regex->re_guts)->search;
    if (co == cnfa->eos[0] || co == cnfa->eos[1]) {
        return true;
    } else {
        return false;
    }
}

/*
 * Get number of member chrs of color number "co".
 *
 * Note: we return -1 if the color number is invalid, or if it is a special
 * color (WHITE or a pseudocolor), or if the number of members is uncertain.
 * Callers should not try to extract the members if -1 is returned.
 */
int trgm_reg_getnumcharacters(const regex_t* regex, int co)
{
    struct colormap* cm;

    Assert(regex != NULL && regex->re_magic == REMAGIC);
    cm = &((struct guts*)regex->re_guts)->cmap;
    /* we reject 0 which is WHITE */
    if (co <= 0 || co > cm->max) {
        return -1;
    }
    /* also pseudocolors (BOS etc) */
    if (cm->cd[co].flags & PSEUDO) {
        return -1;
    }

    /*
     * If the color appears anywhere in the high colormap, treat its number of
     * members as uncertain.  In principle we could determine all the specific
     * chrs corresponding to each such entry, but it would be expensive
     * (particularly if character class tests are required) and it doesn't
     * seem worth it.
     */
    if (cm->cd[co].nuchrs != 0) {
        return -1;
    }

    /* OK, return the known number of member chrs */
    return cm->cd[co].nschrs;
}

/*
 * Write array of member chrs of color number "co" into chars[],
 * whose length chars_len must be at least as long as indicated by
 * trgm_reg_getnumcharacters(), else not all chars will be returned.
 *
 * Fetching the members of WHITE or a pseudocolor is not supported.
 *
 * Caution: this is a relatively expensive operation.
 */
void trgm_reg_getcharacters(const regex_t* regex, int co, pg_wchar* chars, int charsLen)
{
    struct colormap* cm;
    chr c;

    Assert(regex != NULL && regex->re_magic == REMAGIC);
    cm = &((struct guts*)regex->re_guts)->cmap;
    if (co <= 0 || co > cm->max || charsLen <= 0) {
        return;
    }
    if (cm->cd[co].flags & PSEUDO) {
        return;
    }

    /*
     * We need only examine the low character map; there should not be any
     * matching entries in the high map.
     */
    for (c = CHR_MIN; c <= MAX_SIMPLE_CHR; c++) {
        if (cm->locolormap[c - CHR_MIN] == co) {
            *chars++ = c;
            if (--charsLen == 0) {
                break;
            }
        }
    }
}
