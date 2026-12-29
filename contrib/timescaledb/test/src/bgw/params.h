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

/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */
#ifndef TEST_BGW_PARAMS_H
#define TEST_BGW_PARAMS_H
#include <postgres.h>
#include <storage/latch.h>

typedef enum MockWaitType
{
	WAIT_ON_JOB = 0,
	IMMEDIATELY_SET_UNTIL,
	WAIT_FOR_OTHER_TO_ADVANCE,
	WAIT_FOR_STANDARD_WAITLATCH,
	_MAX_MOCK_WAIT_TYPE
} MockWaitType;

typedef struct TestParams
{
	Latch timer_latch;
	int64 current_time;
	MockWaitType mock_wait_type;
} TestParams;

extern TestParams *ts_params_get(void);
extern void ts_params_set_time(int64 new_val, bool set_latch);
extern void ts_initialize_timer_latch(void);
extern void ts_reset_and_wait_timer_latch(void);

#endif /* TEST_BGW_PARAMS_H */
