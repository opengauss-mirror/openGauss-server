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
 * src/common/pl/plpython/plpy_resultobject.h
 */

#ifndef PLPY_RESULTOBJECT_H
#define PLPY_RESULTOBJECT_H

#include "access/tupdesc.h"

typedef struct PLyResultObject {
    PyObject_HEAD
        /* HeapTuple *tuples; */
        PyObject* nrows; /* number of rows returned by query */
    PyObject* rows;      /* data rows, or empty list if no data
                          * returned */
    PyObject* status;    /* query status, SPI_OK_*, or SPI_ERR_* */
    TupleDesc tupdesc;
} PLyResultObject;

extern void PLy_result_init_type(void);
extern PyObject* PLy_result_new(void);

#endif /* PLPY_RESULTOBJECT_H */
