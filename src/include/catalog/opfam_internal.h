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
  * opfam_internal.h
  *
  * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
  * Portions Copyright (c) 1994, Regents of the University of California
  *
  * src/include/catalog/opfam_internal.h
  *
  *-------------------------------------------------------------------------
  */
#ifndef OPFAM_INTERNAL_H
#define OPFAM_INTERNAL_H
 
 /*
  * We use lists of this struct type to keep track of both operators and
  * procedures while building or adding to an opfamily.
  */
typedef struct {
    Oid         object;         /* operator or support proc's OID */
    int         number;         /* strategy or support proc number */
    Oid         lefttype;       /* lefttype */
    Oid         righttype;      /* righttype */
    Oid         sortfamily;     /* ordering operator's sort opfamily, or 0 */
} OpFamilyMember;                                                                                                                                                                            
 
#endif     /* OPFAM_INTERNAL_H */
