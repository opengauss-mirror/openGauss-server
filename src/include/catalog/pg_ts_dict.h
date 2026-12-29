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
 * pg_ts_dict.h
 *    definition of dictionaries for tsearch
 *
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/catalog/pg_ts_dict.h
 *
 * NOTES
 *        the genbki.pl script reads this file and generates .bki
 *        information from the DATA() statements.
 *
 *        XXX do NOT break up DATA() statements into multiple lines!
 *            the scripts are not as smart as you might think...
 *
 * -------------------------------------------------------------------------
 */
#ifndef PG_TS_DICT_H
#define PG_TS_DICT_H

#include "catalog/genbki.h"

/* ----------------
 *        pg_ts_dict definition.    cpp turns this into
 *        typedef struct FormData_pg_ts_dict
 * ----------------
 */
#define TSDictionaryRelationId    3600
#define TSDictionaryRelation_Rowtype_Id 11639

CATALOG(pg_ts_dict,3600) BKI_SCHEMA_MACRO
{
    NameData       dictname;         /* dictionary name */
    Oid            dictnamespace;    /* name space */
    Oid            dictowner;        /* owner */
    Oid            dicttemplate;     /* dictionary's template */

#ifdef CATALOG_VARLEN                /* variable-length fields start here */
    text        dictinitoption;      /* options passed to dict_init() */
#endif
} FormData_pg_ts_dict;

typedef FormData_pg_ts_dict *Form_pg_ts_dict;

/* ----------------
 *        compiler constants for pg_ts_dict
 * ----------------
 */
#define Natts_pg_ts_dict                 5
#define Anum_pg_ts_dict_dictname         1
#define Anum_pg_ts_dict_dictnamespace    2
#define Anum_pg_ts_dict_dictowner        3
#define Anum_pg_ts_dict_dicttemplate     4
#define Anum_pg_ts_dict_dictinitoption   5

/* ----------------
 *        initial contents of pg_ts_dict
 * ----------------
 */

DATA(insert OID = 3765 ( "simple" PGNSP PGUID 3727 _null_));
DESCR("simple dictionary: just lower case and check for stopword");

#endif   /* PG_TS_DICT_H */


