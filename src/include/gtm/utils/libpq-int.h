/* -------------------------------------------------------------------------
 *
 * libpq-int.h
 *	  This file contains internal definitions meant to be used only by
 *	  the frontend libpq library, not by applications that call it.
 *
 *	  An application can include this file if it wants to bypass the
 *	  official API defined by libpq-fe.h, but code that does so is much
 *	  more likely to break across PostgreSQL releases than code that uses
 *	  only the official API.
 *
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss-server is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 * Portions Copyright (c) 1996-2009, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2010-2012 Postgres-XC Development Group
 *
 * $PostgreSQL: pgsql/src/interfaces/libpq/libpq-int.h,v 1.139 2009/01/01 17:24:03 momjian Exp $
 *
 * -------------------------------------------------------------------------
 */

#ifndef LIBPQ_INT_H
#define LIBPQ_INT_H

#include <time.h>
#include <sys/types.h>
#include <sys/time.h>
#include "gtm/utils/pqcomm.h"
#include "gtm/utils/pqexpbuffer.h"
#include "gtm/gtm_client.h"
#include "gtm/gtm_c.h"
#if defined(HAVE_GSSAPI_H)
#include <gssapi.h>
#else
#include <gssapi/gssapi.h>
#endif

#ifdef __cplusplus
extern "C" {
#endif
/*
 * GTM_Conn stores all the state data associated with a single connection
 * to a backend.
 */
struct gtm_conn {
    /* Saved values of connection options */
    char* pghost;            /* the machine on which the server is running */
    char* pghostaddr;        /* the IPv4 address of the machine on which
                              * the server is running, in IPv4
                              * numbers-and-dots notation. Takes precedence
                              * over above. */
    char* gtmlocalhost;      /* for gtm HA to connect to standby */
    char* gtmlocalport;      /* for gtm HA to connect to standby */
    char* pgport;            /* the server's communication port */
    char* connect_timeout;   /* connection timeout (numeric string) */
    char* gc_node_name;      /* PGXC Node Name */
    int remote_type;         /* is this a connection to/from a proxy ? */
    int is_postmaster;       /* is this connection to/from a postmaster instance */
    pthread_t remote_thdpid; /* remote node thread pid */

    /* Optional file to write trace info to */
    FILE* Pfdebug;

    /* Status indicators */
    GTMConnStatusType status;

    /* Connection data */
    int sock;       /* Unix FD for socket, -1 if not connected */
    SockAddr laddr; /* Local address */
    SockAddr raddr; /* Remote address */

    /* Error info for GTM communication */
    GTM_PortLastCall last_call; /* Last syscall to this sock. */
    int last_errno;             /* Last errno.  zero if the last call succeeds. */

    /* Transient state needed while establishing connection */
    struct addrinfo* addrlist; /* list of possible backend addresses */
    struct addrinfo* addr_cur; /* the one currently being tried */
    int addrlist_family;       /* needed to know how to free addrlist */

    /* Buffer for data received from backend and not yet processed */
    char* inBuffer; /* currently allocated buffer */
    int inBufSize;  /* allocated size of buffer */
    int inStart;    /* offset to first unconsumed data in buffer */
    int inCursor;   /* next byte to tentatively consume */
    int inEnd;      /* offset to first position after avail data */

    /* Buffer for data not yet sent to backend */
    char* outBuffer; /* currently allocated buffer */
    int outBufSize;  /* allocated size of buffer */
    int outCount;    /* number of chars waiting in buffer */

    /* State for constructing messages in outBuffer */
    int outMsgStart; /* offset to msg start (length word); if -1,
                      * msg has no length word */
    int outMsgEnd;   /* offset to msg end (so far) */

    /* Buffer for current error message */
    PQExpBufferData errorMessage; /* expansible string */

    /* Buffer for receiving various parts of messages */
    PQExpBufferData workBuffer; /* expansible string */

    /* Pointer to the result of last operation */
    GTM_Result* result;

    /* Support kerberos authentication for gtm server */
#ifdef ENABLE_GSS
    char* krbsrvname;           /* Kerberos service name */
    gss_ctx_id_t gss_ctx;       /* GSS context */
    gss_name_t gss_targ_nam;    /* GSS target name */
    gss_buffer_desc gss_inbuf;  /* GSS input token */
    gss_buffer_desc gss_outbuf; /* GSS output token */
#endif
};

/* === in fe-misc.c === */
extern THR_LOCAL bool g_gtm_interrupt_happened;

/*
 * "Get" and "Put" routines return 0 if successful, EOF if not. Note that for
 * Get, EOF merely means the buffer is exhausted, not that there is
 * necessarily any error.
 */
extern int gtmpqCheckOutBufferSpace(size_t bytes_needed, GTM_Conn* conn);
extern int gtmpqCheckInBufferSpace(size_t bytes_needed, GTM_Conn* conn);
extern int gtmpqGetc(char* result, GTM_Conn* conn);
extern int gtmpqPutc(char c, GTM_Conn* conn);
extern int gtmpqGets(PQExpBuffer buf, GTM_Conn* conn);
extern int gtmpqGets_append(PQExpBuffer buf, GTM_Conn* conn);
extern int gtmpqPuts(const char* s, GTM_Conn* conn);
extern int gtmpqGetnchar(char* s, size_t len, GTM_Conn* conn);
extern int gtmpqPutnchar(const char* s, size_t len, GTM_Conn* conn);
extern int gtmpqGetInt(int* result, size_t bytes, GTM_Conn* conn);
extern int64 gtmpqGetInt64(uint64* result, GTM_Conn* conn);
extern int gtmpqPutInt(int value, size_t bytes, GTM_Conn* conn);
extern int gtmpqPutInt64(uint64 value, GTM_Conn* conn);
extern int gtmpqPutMsgStart(char msg_type, bool force_len, GTM_Conn* conn);
extern int gtmpqPutMsgEnd(GTM_Conn* conn);
extern int gtmpqReadData(GTM_Conn* conn);
extern int gtmpqFlush(GTM_Conn* conn);
extern int gtmpqWait(int forRead, int forWrite, GTM_Conn* conn);
extern int gtmpqWaitTimed(int forRead, int forWrite, GTM_Conn* conn, time_t finish_time);
extern int gtmpqReadReady(GTM_Conn* conn);
extern int gtmpqWriteReady(GTM_Conn* conn);

/*
 * In fe-protocol.c
 */
GTM_Result* GTMPQgetResult(GTM_Conn* conn);
extern int gtmpqGetError(GTM_Conn* conn, GTM_Result* result);
void gtmpqFreeResultData(GTM_Result* result, GTM_PGXCNodeType remote_type);

// In gtmctl-protocol.c
GTM_Result* GTMCTLPQgetResult(GTM_Conn* conn);
int gtmpqPutMsgBytes(const void* buf, size_t len, GTM_Conn* conn);

#define SOCK_ERRNO errno
#define SOCK_ERRNO_SET(e) (errno = (e))

#ifdef __cplusplus
}
#endif

#endif /* LIBPQ_INT_H */
