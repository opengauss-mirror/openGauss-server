/*-------------------------------------------------------------------------
 *
 * logger.h: - prototypes of logger functions.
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
 * Copyright (c) 2017-2019, Postgres Professional
 *
 *-------------------------------------------------------------------------
 */

#ifndef LOGGER_H
#define LOGGER_H

#include "bin/elog.h"

#define LOG_NONE    (-10)

/* Log level */
#define VERBOSE        (-5)
#undef LOG
#undef INFO
#undef NOTICE
#undef WARNING
#undef ERROR

#define LOG            (-4)
#define INFO        (-3)
#define NOTICE        (-2)
#define WARNING        (-1)
#define ERROR        1
#define LOG_OFF        10

typedef struct LoggerConfig
{
    int            log_level_console;
    int            log_level_file;
    char       *log_filename;
    char       *error_log_filename;
    char       *log_directory;
    /* Maximum size of an individual log file in kilobytes */
    uint64        log_rotation_size;
    /* Maximum lifetime of an individual log file in minutes */
    uint64        log_rotation_age;
} LoggerConfig;

/* Logger parameters */
extern LoggerConfig logger_config;

#define LOG_ROTATION_SIZE_DEFAULT    0
#define LOG_ROTATION_AGE_DEFAULT    0

#define LOG_LEVEL_CONSOLE_DEFAULT    LOG
#define LOG_LEVEL_FILE_DEFAULT        LOG_OFF

#define LOG_FILENAME_DEFAULT        "pg_probackup.log"
#define LOG_DIRECTORY_DEFAULT        "log"
#define pg_attribute_printf(f,a)
#define PG_IOLBF    _IONBF

#undef elog
extern void elog(int elevel, const char *fmt, ...); //pg_attribute_printf(2, 3);
extern void elog_file(int elevel, const char *fmt, ...); // pg_attribute_printf(2, 3);

extern void init_logger(const char *root_path, LoggerConfig *config);
extern void release_logfile(void);

extern int parse_log_level(const char *level);
extern const char *deparse_log_level(int level);
size_t format_and_insert_text(char *buf, size_t len, const char *fmt, va_list args);
#endif   /* LOGGER_H */
