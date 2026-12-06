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

/*---------------------------------------------------------------------------------------*
 * gms_match.h
 *
 *  Definition about gms_match package.
 *
 * IDENTIFICATION
 *        contrib/gms_match/gms_match.h
 *
 * ---------------------------------------------------------------------------------------
 */
#ifndef GMS_MATCH_H
#define GMS_MATCH_H

extern "C" Datum edit_distance(PG_FUNCTION_ARGS);
extern "C" Datum edit_distance_similarity(PG_FUNCTION_ARGS);

#endif
