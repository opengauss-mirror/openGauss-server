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

#ifndef POSTGRES_SQLCA_H
#define POSTGRES_SQLCA_H

#ifndef PGDLLIMPORT
#if defined(WIN32) || defined(__CYGWIN__)
#define PGDLLIMPORT __declspec(dllimport)
#else
#define PGDLLIMPORT
#endif /* __CYGWIN__ */
#endif /* PGDLLIMPORT */

#define SQLERRMC_LEN 150

#ifdef __cplusplus
extern "C" {
#endif

struct sqlca_t {
    char sqlcaid[8];
    long sqlabc;
    long sqlcode;
    struct {
        int sqlerrml;
        char sqlerrmc[SQLERRMC_LEN];
    } sqlerrm;
    char sqlerrp[8];
    long sqlerrd[6];
    /* Element 0: empty						*/
    /* 1: OID of processed tuple if applicable			*/
    /* 2: number of rows processed				*/
    /* after an INSERT, UPDATE or				*/
    /* DELETE statement					*/
    /* 3: empty						*/
    /* 4: empty						*/
    /* 5: empty						*/
    char sqlwarn[8];
    /* Element 0: set to 'W' if at least one other is 'W'	*/
    /* 1: if 'W' at least one character string		*/
    /* value was truncated when it was			*/
    /* stored into a host variable.				*/

    /*
     * 2: if 'W' a (hopefully) non-fatal notice occurred
     */	/* 3: empty */
    /* 4: empty						*/
    /* 5: empty						*/
    /* 6: empty						*/
    /* 7: empty						*/

    char sqlstate[6];
};

struct sqlca_t* ECPGget_sqlca(void);

#ifndef POSTGRES_ECPG_INTERNAL
#define sqlca (*ECPGget_sqlca())
#endif

#ifdef __cplusplus
}
#endif

#endif
