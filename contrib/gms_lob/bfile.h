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

/*---------------------------------------------------------------------------------------
 * bfile.h
 *
 *  Definition about bfile type.
 *
 * IDENTIFICATION
 *        contrib/gms_lob/bfile.h
 *
 * ---------------------------------------------------------------------------------------
 */
#ifndef GMS_LOB_BFILE_H
#define GMS_LOB_BFILE_H
/* from bfile.c */
extern "C" Datum bfileopen(PG_FUNCTION_ARGS);
extern "C" Datum bfileclose(PG_FUNCTION_ARGS);
extern "C" Datum bfileread(PG_FUNCTION_ARGS);
extern "C" Datum getlength(PG_FUNCTION_ARGS);
#endif