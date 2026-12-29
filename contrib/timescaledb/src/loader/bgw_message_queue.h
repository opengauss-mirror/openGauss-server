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
#ifndef TIMESCALEDB_BGW_MESSAGE_QUEUE_H
#define TIMESCALEDB_BGW_MESSAGE_QUEUE_H

#include <postgres.h>

typedef enum BgwMessageType
{
	STOP = 0,
	START,
	RESTART
} BgwMessageType;

typedef struct BgwMessage
{
	BgwMessageType message_type;

	pid_t sender_pid;
	Oid db_oid;
	dsm_handle ack_dsm_handle;

} BgwMessage;

extern bool ts_bgw_message_send_and_wait(BgwMessageType message, Oid db_oid);

/* called only by the launcher*/
extern void ts_bgw_message_queue_set_reader(void);
extern BgwMessage *ts_bgw_message_receive(void);
extern void ts_bgw_message_send_ack(BgwMessage *message, bool success);

/*called at server startup*/
extern void ts_bgw_message_queue_alloc(void);

/*called in every backend during shmem startup hook*/
extern void ts_bgw_message_queue_shmem_startup(void);
extern void ts_bgw_message_queue_shmem_cleanup(void);

#endif /* TIMESCALEDB_BGW_MESSAGE_QUEUE_H */
