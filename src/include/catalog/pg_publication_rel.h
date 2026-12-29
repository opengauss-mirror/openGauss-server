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

/*-------------------------------------------------------------------------
 *
 * pg_publication_rel.h
 *	  definition of the publication to relation map (pg_publication_rel)
  *
 * Portions Copyright (c) 1996-2016, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/catalog/pg_publication_rel.h
 *
 * NOTES
 *	  the genbki.pl script reads this file and generates .bki
 *	  information from the DATA() statements.
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_PUBLICATION_REL_H
#define PG_PUBLICATION_REL_H

#include "catalog/genbki.h"

/* ----------------
 *		pg_publication_rel definition.  cpp turns this into
 *		typedef struct FormData_pg_publication_rel
 *
 * ----------------
 */
#define PublicationRelRelationId 6132
#define PublicationRelRelationId_Rowtype_Id 6142
CATALOG(pg_publication_rel,6132) BKI_ROWTYPE_OID(6142) BKI_SCHEMA_MACRO
{
    Oid prpubid; /* Oid of the publication */
    Oid prrelid; /* Oid of the relation */
}
FormData_pg_publication_rel;

/* ----------------
 * 		Form_pg_publication_rel corresponds to a pointer to a tuple with
 * 		the format of pg_publication_rel relation.
 * ----------------
 */
typedef FormData_pg_publication_rel *Form_pg_publication_rel;

/* ----------------
 * 		compiler constants for pg_publication_rel
 * ----------------
 */

#define Natts_pg_publication_rel 2
#define Anum_pg_publication_rel_prpubid 1
#define Anum_pg_publication_rel_prrelid 2

#endif   /* PG_PUBLICATION_REL_H */
