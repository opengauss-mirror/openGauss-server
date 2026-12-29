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
 * src/common/pl/plpython/plpy_spi.h
 */

#ifndef PLPY_SPI_H
#define PLPY_SPI_H

#include "utils/palloc.h"
#include "utils/resowner.h"
#ifdef ENABLE_MULTIPLE_NODES
#include "pgxc/execRemote.h"
#include "pgxc/pgxc.h"
#endif

extern PyObject* PLy_spi_prepare(PyObject* self, PyObject* args);
extern PyObject* PLy_spi_execute(PyObject* self, PyObject* args);
extern PyObject *PLy_spi_execute_plan(PyObject *ob, PyObject *list, long limit);

typedef struct PLyExceptionEntry {
    int sqlstate;  /* hash key, must be first */
    PyObject* exc; /* corresponding exception */
} PLyExceptionEntry;

/* handling of SPI operations inside subtransactions */
extern void PLy_spi_subtransaction_begin(MemoryContext oldcontext, ResourceOwner oldowner);
extern void PLy_spi_subtransaction_commit(MemoryContext oldcontext, ResourceOwner oldowner);
extern void PLy_spi_subtransaction_abort(MemoryContext oldcontext, ResourceOwner oldowner);

#endif /* PLPY_SPI_H */
