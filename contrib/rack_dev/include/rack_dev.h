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
#ifndef RACK_DEV_H
#define RACK_DEV_H

#include "fmgr.h"
#include "knl/knl_instance.h"

extern "C" Datum smb_total_buffer_info(PG_FUNCTION_ARGS);
extern "C" Datum smb_buf_manager_info(PG_FUNCTION_ARGS);
extern "C" Datum smb_dirty_page_queue_info(PG_FUNCTION_ARGS);
extern "C" Datum smb_status_info(PG_FUNCTION_ARGS);

#endif /* RACK_DEV_H */