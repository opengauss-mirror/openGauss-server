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

/* src/bin/pgevent/pgmsgevent.h */

/*	*/
/*	 Values are 32 bit values laid out as follows: */
/*	*/
/*	  3 3 2 2 2 2 2 2 2 2 2 2 1 1 1 1 1 1 1 1 1 1 */
/*	  1 0 9 8 7 6 5 4 3 2 1 0 9 8 7 6 5 4 3 2 1 0 9 8 7 6 5 4 3 2 1 0 */
/*	 +---+-+-+-----------------------+-------------------------------+ */
/*	 |Sev|C|R|	   Facility			 |				 Code			 | */
/*	 +---+-+-+-----------------------+-------------------------------+ */
/*	*/
/*	 where */
/*	*/
/*		 Sev - is the severity code */
/*	*/
/*			 00 - Success */
/*			 01 - Informational */
/*			 10 - Warning */
/*			 11 - Error */
/*	*/
/*		 C - is the Customer code flag */
/*	*/
/*		 R - is a reserved bit */
/*	*/
/*		 Facility - is the facility code */
/*	*/
/*		 Code - is the facility's status code */
/*	*/
/*	*/
/*	Define the facility codes */
/*	*/

/*	*/
/*	Define the severity codes */
/*	*/

/*	*/
/*	MessageId: PGWIN32_EVENTLOG_MSG */
/*	*/
/*	MessageText: */
/*	*/
/*	 %1 */
/*	*/
#ifndef PGEVENT_PGMSGEVENT_H
#define PGEVENT_PGMSGEVENT_H

#define PGWIN32_EVENTLOG_MSG 0x00000000L

#endif /* PGEVENT_PGMSGEVENT_H */
