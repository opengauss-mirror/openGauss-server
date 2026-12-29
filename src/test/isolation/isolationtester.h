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
 * isolationtester.h
 *	  include file for isolation tests
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *		src/test/isolation/isolationtester.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef ISOLATIONTESTER_H
#define ISOLATIONTESTER_H

typedef struct Session Session;
typedef struct Step Step;

struct Session {
    char* name;
    char** setupsql;
    int nsetupsql;
    char** teardownsql;
    int nteardownsql;
    Step** steps;
    int nsteps;
};

struct Step {
    int session;
    char* name;
    char* sql;
    char* errormsg;
};

typedef struct {
    int nsteps;
    char** stepnames;
} Permutation;

typedef struct {
    char** setupsqls;
    int nsetupsqls;
    char** teardownsqls;
    int nteardownsqls;
    Session** sessions;
    int nsessions;
    Permutation** permutations;
    int npermutations;
} TestSpec;

extern TestSpec parseresult;

extern int spec_yyparse(void);

extern int spec_yylex(void);
extern void spec_yyerror(const char* str);

#endif /* ISOLATIONTESTER_H */
