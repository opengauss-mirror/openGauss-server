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
 * pg_shdescription.h
 *      definition of the system "shared description" relation
 *      (pg_shdescription)
 *
 * NOTE: an object is identified by the OID of the row that primarily
 * defines the object, plus the OID of the table that that row appears in.
 * For example, a database is identified by the OID of its pg_database row
 * plus the pg_class OID of table pg_database.    This allows unique
 * identification of objects without assuming that OIDs are unique
 * across tables.
 *
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/catalog/pg_shdescription.h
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
#ifndef PG_SHDESCRIPTION_H
#define PG_SHDESCRIPTION_H

#include "catalog/genbki.h"

/* ----------------
 *        pg_shdescription definition. cpp turns this into
 *        typedef struct FormData_pg_shdescription
 * ----------------
 */
#define SharedDescriptionRelationId  2396
#define SharedDescriptionRelation_Rowtype_Id 11636

CATALOG(pg_shdescription,2396) BKI_SHARED_RELATION BKI_WITHOUT_OIDS BKI_SCHEMA_MACRO
{
    Oid         objoid;          /* OID of object itself */
    Oid         classoid;        /* OID of table containing object */

#ifdef CATALOG_VARLEN            /* variable-length fields start here */
    text        description;     /* description of object */
#endif
} FormData_pg_shdescription;

/* ----------------
 *        Form_pg_shdescription corresponds to a pointer to a tuple with
 *        the format of pg_shdescription relation.
 * ----------------
 */
typedef FormData_pg_shdescription *Form_pg_shdescription;

/* ----------------
 *        compiler constants for pg_shdescription
 * ----------------
 */
#define Natts_pg_shdescription            3
#define Anum_pg_shdescription_objoid      1
#define Anum_pg_shdescription_classoid    2
#define Anum_pg_shdescription_description 3

/* ----------------
 *        initial contents of pg_shdescription
 * ----------------
 */

/*
 *    Because the contents of this table are taken from the other *.h files,
 *    there is no initialization here.  The initial contents are extracted
 *    by genbki.pl and loaded during initdb.
 */

#endif   /* PG_SHDESCRIPTION_H */

