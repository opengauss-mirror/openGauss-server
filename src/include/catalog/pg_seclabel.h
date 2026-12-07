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
 * pg_seclabel.h
 *      definition of the system "security label" relation (pg_seclabel)
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * -------------------------------------------------------------------------
 */
#ifndef PG_SECLABEL_H
#define PG_SECLABEL_H

#include "catalog/genbki.h"

/* ----------------
 *        pg_seclabel definition.  cpp turns this into
 *        typedef struct FormData_pg_seclabel
 * ----------------
 */
#define SecLabelRelationId        3596
#define SecLabelRelation_Rowtype_Id 33654

CATALOG(pg_seclabel,3596) BKI_WITHOUT_OIDS BKI_SCHEMA_MACRO
{
    Oid         objoid;          /* OID of the object itself */
    Oid         classoid;        /* OID of table containing the object */
    int4        objsubid;        /* column number, or 0 if not used */

#ifdef CATALOG_VARLEN            /* variable-length fields start here */
    text        provider;        /* name of label provider */
    text        label;           /* security label of the object */
#endif
} FormData_pg_seclabel;

/* ----------------
 *        compiler constants for pg_seclabel
 * ----------------
 */
#define Natts_pg_seclabel            5
#define Anum_pg_seclabel_objoid      1
#define Anum_pg_seclabel_classoid    2
#define Anum_pg_seclabel_objsubid    3
#define Anum_pg_seclabel_provider    4
#define Anum_pg_seclabel_label       5

#endif   /* PG_SECLABEL_H */

