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
 * gtm_conn.h
 *
 *
 * Portions Copyright (c) 1996-2009, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2010-2012 Postgres-XC Development Group
 *
 * $PostgreSQL$
 *
 * -------------------------------------------------------------------------
 */
#ifndef GTM_CONN_H
#define GTM_CONN_H

#include "gtm/utils/libpq-be.h"
#include "gtm/utils/libpq-fe.h"
#include "gtm/utils/libpq-int.h"

struct GTM_ThreadInfo;

typedef struct GTM_ConnectionInfo {
    /* Port contains all the vital information about this connection */
    Port* con_port;
    struct GTM_ThreadInfo* con_thrinfo;
    bool con_authenticated;

    /* a connection object to the standby */
    GTM_Conn* standby;

    /* times of receiving illegal message */
    int illegal_message_count;
} GTM_ConnectionInfo;

typedef struct GTM_Connections {
    uint32 gc_conn_count;
    uint32 gc_array_size;
    GTM_ConnectionInfo* gc_connections;
    GTM_RWLock gc_lock;
} GTM_Connections;

#endif
