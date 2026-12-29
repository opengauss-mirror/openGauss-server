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
 * src/common/pl/plpython/plpy_subxactobject.h
 */

#ifndef PLPY_SUBXACTOBJECT
#define PLPY_SUBXACTOBJECT

#include "nodes/pg_list.h"
#include "utils/resowner.h"
#ifdef ENABLE_MULTIPLE_NODES
#include "pgxc/execRemote.h"
#include "pgxc/pgxc.h"
#endif

typedef struct PLySubtransactionObject {
    PyObject_HEAD bool started;
    bool exited;
} PLySubtransactionObject;

/* explicit subtransaction data */
typedef struct PLySubtransactionData {
    MemoryContext oldcontext;
    ResourceOwner oldowner;
} PLySubtransactionData;

extern void PLy_subtransaction_init_type(void);
extern PyObject* PLy_subtransaction_new(PyObject* self, PyObject* unused);

#endif /* PLPY_SUBXACTOBJECT */
