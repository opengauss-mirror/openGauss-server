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
 * regexport.h
 *	  Declarations for exporting info about a regex's NFA (nondeterministic
 *	  finite automaton)
 *
 * The functions declared here provide accessors to extract the NFA state
 * graph and color character sets of a successfully-compiled regex.
 *
 * An NFA contains one or more states, numbered 0..N-1.  There is an initial
 * state, as well as a final state --- reaching the final state denotes
 * successful matching of an input string.  Each state except the final one
 * has some out-arcs that lead to successor states, each arc being labeled
 * with a color that represents one or more concrete character codes.
 * (The colors of a state's out-arcs need not be distinct, since this is an
 * NFA not a DFA.)	There are also "pseudocolors" representing start/end of
 * line and start/end of string.  Colors are numbered 0..C-1, but note that
 * color 0 is "white" (all unused characters) and can generally be ignored.
 *
 * Portions Copyright (c) 2013-2016, PostgreSQL Global Development Group
 * Portions Copyright (c) 1998, 1999 Henry Spencer
 *
 * IDENTIFICATION
 *	  src/include/regex/regexport.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef TRGM_REGEXPORT_H_
#define TRGM_REGEXPORT_H_

#include "regex/regex.h"

/* information about one arc of a regex's NFA */
typedef struct {
    int co; /* label (character-set color) of arc */
    int to; /* next state number */
} RegexArcT;

/* Functions for gathering information about NFA states and arcs */
extern int trgm_reg_getnumstates(const regex_t* regex);
extern int trgm_reg_getinitialstate(const regex_t* regex);
extern int trgm_reg_getfinalstate(const regex_t* regex);
extern int trgm_reg_getnumoutarcs(const regex_t* regex, int st);
extern void trgm_reg_getoutarcs(const regex_t* regex, int st, RegexArcT* arcs, int arcsLen);

/* Functions for gathering information about colors */
extern int trgm_reg_getnumcolors(const regex_t* regex);
extern int trgm_reg_colorisbegin(const regex_t* regex, int co);
extern int trgm_reg_colorisend(const regex_t* regex, int co);
extern int trgm_reg_getnumcharacters(const regex_t* regex, int co);
extern void trgm_reg_getcharacters(const regex_t* regex, int co, pg_wchar* chars, int charsLen);

#endif /* _TRGM_REGEXPORT_H_ */
