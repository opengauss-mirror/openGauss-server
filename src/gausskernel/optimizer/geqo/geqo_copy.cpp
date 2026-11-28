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
/* ------------------------------------------------------------------------
 *
 * geqo_copy.cpp
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/gausskernel/optimizer/geqo/geqo_copy.cpp
 *
 * -------------------------------------------------------------------------
 */
/* contributed by:
   =*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=
   *  Martin Utesch				 * Institute of Automatic Control	   *
   =							 = University of Mining and Technology =
   *  utesch@aut.tu-freiberg.de  * Freiberg, Germany				   *
   =*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=*=
 */
/* this is adopted from D. Whitley's Genitor algorithm */
/*************************************************************/
/* 															 */
/* 	Copyright (c) 1990										 */
/* 	Darrell L. Whitley										 */
/* 	Computer Science Department								 */
/* 	Colorado State University								 */
/* 															 */
/* 	Permission is hereby granted to copy all or any part of  */
/* 	this program for free distribution.   The author's name  */
/* 	and this copyright notice must be included in any copy.  */
/* 															 */
/*************************************************************/

#include "postgres.h"
#include "knl/knl_variable.h"
#include "optimizer/geqo_copy.h"

/* geqo_copy
 *
 *	 copies one gene to another
 *
 */
void geqo_copy(PlannerInfo* root, Chromosome* chromo1, Chromosome* chromo2, int string_length)
{
    int i;

    for (i = 0; i < string_length; i++)
        chromo1->string[i] = chromo2->string[i];

    chromo1->worth = chromo2->worth;
}
