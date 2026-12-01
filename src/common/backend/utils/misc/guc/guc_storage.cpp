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


/* --------------------------------------------------------------------
 * guc_storage.cpp
 *
 * Support for grand unified configuration schema, including SET
 * command, configuration file, and command line options.
 * See src/backend/utils/misc/README for more information.
 *
 *
 * Copyright (c) 2000-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 2010-2012 Postgres-XC Development Group
 * Written by Peter Eisentraut <peter_e@gmx.net>.
 *
 * IDENTIFICATION
 * src/backend/utils/misc/guc/guc_storage.cpp
 *
 * --------------------------------------------------------------------
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include <float.h>
#include <math.h>
#include <limits.h>
#include <sys/sysinfo.h>
#include <string>
#include <set>
#include "utils/elog.h"

#ifdef HAVE_SYSLOG
#include <syslog.h>
#endif

#include "access/cbmparsexlog.h"
#include "access/datavec/vector_buffer.h"
#include "access/gin.h"
#include "access/gtm.h"
#include "pgxc/pgxc.h"
#include "access/slru.h"
#include "access/transam.h"
#include "access/twophase.h"
#include "access/xact.h"
#include "access/xlog.h"
#ifdef ENABLE_BBOX
#include "gs_bbox.h"
#endif
#include "catalog/namespace.h"
#include "catalog/pgxc_group.h"
#include "catalog/storage_gtt.h"
#include "commands/async.h"
#include "commands/copy.h"
#include "commands/prepare.h"
#include "commands/vacuum.h"
#include "commands/variable.h"
#include "commands/tablespace.h"
#include "commands/trigger.h"
#include "funcapi.h"
#include "instruments/instr_statement.h"
#include "job/job_scheduler.h"
#include "libpq/auth.h"
#include "libpq/be-fsstubs.h"
#include "libpq/libpq.h"
#include "libpq/pqformat.h"
#include "miscadmin.h"
#include "opfusion/opfusion.h"
#include "optimizer/cost.h"
#include "optimizer/geqo.h"
#include "optimizer/nodegroups.h"
#include "optimizer/paths.h"
#include "optimizer/planmain.h"
#include "optimizer/prep.h"
#include "optimizer/gtmfree.h"
#include "parser/parse_expr.h"
#include "parser/parse_oper.h"
#include "parser/parse_type.h"
#include "parser/parser.h"
#include "parser/scansup.h"
#include "pgstat.h"
#include "pgxc/route.h"
#include "workload/workload.h"
#include "pgaudit.h"
#include "instruments/instr_unique_sql.h"
#include "commands/tablecmds.h"
#include "nodes/nodes.h"
#include "optimizer/pgxcship.h"
#include "pgxc/execRemote.h"
#include "pgxc/locator.h"
#include "optimizer/pgxcplan.h"
#include "pgxc/poolmgr.h"
#include "pgxc/nodemgr.h"
#include "utils/lsyscache.h"
#include "access/multi_redo_settings.h"
#include "catalog/pg_authid.h"
#include "commands/user.h"
#include "commands/user.h"
#include "flock.h"
#include "gaussdb_version.h"
#include "libcomm/libcomm.h"
#include "libpq/libpq-be.h"
#include "libpq/md5.h"
#include "libpq/sha2.h"
#include "optimizer/planner.h"
#include "optimizer/streamplan.h"
#include "postmaster/alarmchecker.h"
#include "postmaster/autovacuum.h"
#include "postmaster/bgwriter.h"
#include "postmaster/pagewriter.h"
#include "postmaster/postmaster.h"
#include "postmaster/syslogger.h"
#include "postmaster/twophasecleaner.h"
#include "postmaster/walwriter.h"
#include "postmaster/bgworker.h"
#include "replication/dataqueue.h"
#include "replication/datareceiver.h"
#include "replication/logical.h"
#include "replication/reorderbuffer.h"
#include "replication/replicainternal.h"
#include "replication/slot.h"
#include "replication/syncrep.h"
#include "replication/walreceiver.h"
#include "replication/walsender.h"
#include "replication/dcf_replication.h"
#include "replication/ss_disaster_cluster.h"
#include "storage/buf/bufmgr.h"
#include "storage/cucache_mgr.h"
#include "storage/smgr/fd.h"
#include "storage/predicate.h"
#include "storage/procarray.h"
#include "storage/standby.h"
#include "storage/remote_adapter.h"
#include "tcop/tcopprot.h"
#include "threadpool/threadpool.h"
#include "tsearch/ts_cache.h"
#include "utils/acl.h"
#include "utils/anls_opt.h"
#include "utils/atomic.h"
#include "utils/be_module.h"
#include "utils/builtins.h"
#include "utils/bytea.h"
#include "utils/distribute_test.h"
#include "utils/segment_test.h"
#include "utils/guc_tables.h"
#include "utils/memtrack.h"
#include "utils/memutils.h"
#include "utils/pg_locale.h"
#include "utils/plancache.h"
#include "utils/portal.h"
#include "utils/ps_status.h"
#include "utils/rel_gs.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "access/heapam.h"
#include "utils/tzparser.h"
#include "utils/xml.h"
#include "workload/cpwlm.h"
#include "workload/workload.h"
#include "utils/guc_storage.h"
#include "access/ustore/knl_undoworker.h"
#include "ddes/dms/ss_init.h"
#include "ddes/dms/ss_dms.h"
#include "ddes/dms/ss_transaction.h"
#include "storage/dss/dss_log.h"
#include "storage/file/fio_device.h"

#define atooid(x) ((Oid)strtoul((x), NULL, 10))

const int PROC_OID_LIST_LENGTH = 2;
const int TYPE_OID_LIST_LENGTH = 4;
const int CATALOG_OID_LIST_LENGTH = 7;
const int NAMESPACE_OID_LIST_LENGTH = 2;
const int GENERAL_OID_LIST_LENGTH = 2;
const int MS_PER_S = 1000;
const int BUFSIZE = 1024;
const int MAX_CPU_NUMS = 104;
const int MAXLENS = 5;
const int DECIMAL_BASE = 10;
const int DMS_SHM_UB_CPU_BIND_EXPAND_CAP = 256;
const int DMS_SHM_UB_CPU_BIND_INNER_MAX = 512;
const int SS_WORK_THREAD_POOL_MAX_CNT_UPPER = 128;
const int SS_WORK_THREAD_POOL_MAX_CNT_LOWER = 16;
/* options for cstore_insert_mode */
#define TO_AUTO 1  /* means enable_delta_store = true, tail data to delta table */
#define TO_MAIN 2  /* means enable_delta_store = false, all data to hdfs store */
#define TO_DELTA 3 /* new option, all data to delta table */

static bool check_and_assign_catalog_oids(List* elemlist);
static const char* show_archive_command(void);
bool check_enable_gtm_free(bool* newval, void** extra, GucSource source);
static bool check_phony_autocommit(bool* newval, void** extra, GucSource source);
static void assign_phony_autocommit(bool newval, void* extra);
static void assign_enable_ub_ha(bool newval, void* extra);
static bool check_enable_data_replicate(bool* newval, void** extra, GucSource source);
static bool check_adio_debug_guc(bool* newval, void** extra, GucSource source);
static bool check_adio_function_guc(bool* newval, void** extra, GucSource source);
static bool check_enable_segment_guc(bool* newval, void** extra, GucSource source);
static bool check_temp_buffers(int* newval, void** extra, GucSource source);
static bool check_replication_type(int* newval, void** extra, GucSource source);
static void plog_merge_age_assign(int newval, void* extra);
static bool check_replconninfo(char** newval, void** extra, GucSource source);
static void assign_replconninfo1(const char* newval, void* extra);
static void assign_replconninfo2(const char* newval, void* extra);
static void assign_replconninfo3(const char* newval, void* extra);
static void assign_replconninfo4(const char* newval, void* extra);
static void assign_replconninfo5(const char* newval, void* extra);
static void assign_replconninfo6(const char* newval, void* extra);
static void assign_replconninfo7(const char* newval, void* extra);
static void assign_replconninfo8(const char* newval, void* extra);
static void assign_cross_cluster_replconninfo1(const char* newval, void* extra);
static void assign_cross_cluster_replconninfo2(const char* newval, void* extra);
static void assign_cross_cluster_replconninfo3(const char* newval, void* extra);
static void assign_cross_cluster_replconninfo4(const char* newval, void* extra);
static void assign_cross_cluster_replconninfo5(const char* newval, void* extra);
static void assign_cross_cluster_replconninfo6(const char* newval, void* extra);
static void assign_cross_cluster_replconninfo7(const char* newval, void* extra);
static void assign_cross_cluster_replconninfo8(const char* newval, void* extra);
static bool check_repl_uuid(char** newval, void** extra, GucSource source);
static const char* logging_module_guc_show(void);
static bool check_inplace_upgrade_next_oids(char** newval, void** extra, GucSource source);
static bool check_autovacuum_max_workers(int* newval, void** extra, GucSource source);
static bool check_autovacuum_max_freeze_workers(int* newval, void** extra, GucSource source);
static ReplConnInfo* ParseReplConnInfo(const char* ConnInfoList, int* InfoLength);
static bool check_and_assign_proc_oids(List* elemlist);
static bool check_and_assign_type_oids(List* elemlist);
static bool check_and_assign_namespace_oids(List* elemlist);
static bool check_and_assign_general_oids(List* elemlist);
static int GetLengthAndCheckReplConn(const char* ConnInfoList);

static bool check_ss_interconnect_url(char **newval, void **extra, GucSource source);
static bool check_ss_ock_log_path(char **newval, void **extra, GucSource source);
static bool check_ss_interconnect_type(char **newval, void **extra, GucSource source);
static bool check_ss_rdma_work_config(char** newval, void** extra, GucSource source);
static bool check_ss_shm_ub_comm_cpu_bind(char** newval, void** extra, GucSource source);
static bool check_ss_dss_vg_name(char** newval, void** extra, GucSource source);
static bool check_ss_dss_conn_path(char** newval, void** extra, GucSource source);
static bool check_ss_enable_ssl(bool* newval, void** extra, GucSource source);

#ifdef USE_ASSERT_CHECKING
static void assign_ss_enable_verify_page(bool newval, void *extra);
#endif
static bool check_ss_txnstatus_cache_size(int* newval, void** extra, GucSource source);
static bool check_ss_work_thread_pool_attr(char** newval, void** extra, GucSource source);
#ifdef USE_ASSERT_CHECKING
static bool check_ss_fi_packet_loss_entries(char** newval, void** extra, GucSource source);
static bool check_ss_fi_net_latency_entries(char** newval, void** extra, GucSource source);
static bool check_ss_fi_cpu_latency_entries(char** newval, void** extra, GucSource source);
static bool check_ss_fi_process_fault_entries(char** newval, void** extra, GucSource source);
static bool check_ss_fi_custom_fault_entries(char** newval, void** extra, GucSource source);
static bool check_ss_fi_packet_loss_prob(int* newval, void** extra, GucSource source);
static bool check_ss_fi_net_latency_ms(int* newval, void** extra, GucSource source);
static bool check_ss_fi_cpu_latency_ms(int* newval, void** extra, GucSource source);
static bool check_ss_fi_process_fault_prob(int* newval, void** extra, GucSource source);
static bool check_ss_fi_custom_fault_param(int* newval, void** extra, GucSource source);
#endif

#ifndef ENABLE_MULTIPLE_NODES
static void assign_dcf_election_timeout(int newval, void* extra);
static void assign_dcf_auto_elc_priority_en(int newval, void* extra);
static void assign_dcf_election_switch_threshold(int newval, void* extra);
static void assign_dcf_run_mode(int newval, void* extra);
static void assign_dcf_log_level(const char* newval, void* extra);
static void assign_dcf_majority_groups(const char* newval, void* extra);
static void assign_dcf_max_log_file_size(int newval, void* extra);
static void assign_dcf_flow_control_cpu_threshold(int newval, void* extra);
static void assign_dcf_flow_control_net_queue_message_num_threshold(int newval, void* extra);
static void assign_dcf_flow_control_disk_rawait_threshold(int newval, void* extra);
static void assign_dcf_log_backup_file_count(int newval, void* extra);
static void assign_dcf_flow_control_rto(int newval, void *extra);
static void assign_dcf_flow_control_rpo(int newval, void *extra);
#endif

static void assign_ss_log_level(int newval, void *extra);
static void assign_ss_log_max_file_size(int newval, void *extra);
static void assign_ss_log_backup_file_count(int newval, void *extra);

static void assign_vacuum_bulk_read_buffer_reallocate(int newval, void* extra);
static void assign_heap_bulk_read_buffer_reallocate(int newval, void* extra);

static void InitStorageConfigureNamesBool();
static void InitStorageConfigureNamesInt();
static void InitStorageConfigureNamesInt64();
static void InitStorageConfigureNamesReal();
static void InitStorageConfigureNamesString();
static void InitStorageConfigureNamesEnum();

static bool check_logical_decode_options_default(char** newval, void** extra, GucSource source);
static void assign_logical_decode_options_default(const char* newval, void* extra);
static bool check_uwal_devices_path(char** newval, void** extra, GucSource source);
static bool check_uwal_log_path(char** newval, void** extra, GucSource source);
static void assign_recovery_parallelism(int newval, void* extra);
static bool check_xlog_archive_command(char** newval, void** extra, GucSource source);
static bool check_xlog_archive_dest(char** newval, void** extra, GucSource source);
static bool check_enable_mmap_guc(bool* newval, void** extra, GucSource source);
static bool check_vbp_chunk_size_guc(int* newval, void** extra, GucSource source);
static bool check_vbp_hash_partitions_guc(int* newval, void** extra, GucSource source);
static void AssignSmbBuffers(int newval, void* extra);

static const struct config_enum_entry resource_track_log_options[] = {
    {"summary", SUMMARY, false},
    {"detail", DETAIL, false},
    {NULL, 0, false}
};

/* autovac mode */
static const struct config_enum_entry autovacuum_mode_options[] = {
    {"analyze", AUTOVACUUM_DO_ANALYZE, false},
    {"vacuum", AUTOVACUUM_DO_VACUUM, false},
    {"mix", AUTOVACUUM_DO_ANALYZE_VACUUM, false},
    {"none", AUTOVACUUM_DO_NONE, false},
    {NULL, 0, false}
};

/*
 * define insert mode for dfs_insert
 */
static const struct config_enum_entry cstore_insert_mode_options[] = {
    {"auto", TO_AUTO, true},
    {"main", TO_MAIN, true},
    {"delta", TO_DELTA, true},
    {NULL, 0, false}
};

static const struct config_enum_entry remote_read_options[] = {
    {"off", REMOTE_READ_OFF, false},
    {"non_authentication", REMOTE_READ_NON_AUTH, false},
    {"authentication", REMOTE_READ_AUTH, false},
    {NULL, 0, false}
};

static const struct config_enum_entry repl_auth_mode_options[] = {
    {"default", REPL_AUTH_DEFAULT, false},
    {"off", REPL_AUTH_DEFAULT, false},
    {"uuid", REPL_AUTH_UUID, false},
    {NULL, 0, false}
};

static const struct config_enum_entry ConflictResolvers[] = {
    {"error", RESOLVE_ERROR, false},
    {"apply_remote", RESOLVE_APPLY_REMOTE, false},
    {"keep_local", RESOLVE_KEEP_LOCAL, false},
    {NULL, 0, false}
};

static const struct config_enum_entry ss_disaster_mode_options[] = {
    {"single", SS_DISASTER_SINGLE, false},
    {"stream", SS_DISASTER_STREAM, false},
    {"dorado", SS_DISASTER_DORADO, false},
    {NULL, 0, false}
};

/*
 * Although only "on", "off", "remote_write", and "local" are documented, we
 * accept all the likely variants of "on" and "off".
 */
static const struct config_enum_entry synchronous_commit_options[] = {
    {"local", SYNCHRONOUS_COMMIT_LOCAL_FLUSH, false},
    {"remote_receive", SYNCHRONOUS_COMMIT_REMOTE_RECEIVE, false},
    {"remote_write", SYNCHRONOUS_COMMIT_REMOTE_WRITE, false},
    {"remote_apply", SYNCHRONOUS_COMMIT_REMOTE_APPLY, false},
    {"on", SYNCHRONOUS_COMMIT_ON, false},
    {"off", SYNCHRONOUS_COMMIT_OFF, false},
    {"true", SYNCHRONOUS_COMMIT_ON, true},
    {"false", SYNCHRONOUS_COMMIT_OFF, true},
    {"yes", SYNCHRONOUS_COMMIT_ON, true},
    {"no", SYNCHRONOUS_COMMIT_OFF, true},
    {"1", SYNCHRONOUS_COMMIT_ON, true},
    {"0", SYNCHRONOUS_COMMIT_OFF, true},
    {"2", SYNCHRONOUS_COMMIT_REMOTE_APPLY, true},
    {NULL, 0, false}
};

#ifndef ENABLE_MULTIPLE_NODES
static const struct config_enum_entry dcf_log_file_permission_options[] = {
        {"600", DCF_LOG_FILE_PERMISSION_600, false},
        {"640", DCF_LOG_FILE_PERMISSION_640, false},
        {NULL, 0, false}
};

static const struct config_enum_entry dcf_log_path_permission_options[] = {
        {"700", DCF_LOG_PATH_PERMISSION_700, false},
        {"750", DCF_LOG_PATH_PERMISSION_750, false},
        {NULL, 0, false}
};
static const struct config_enum_entry dcf_run_mode_options[] = {
        {"0", DCF_RUN_MODE_AUTO, false},
        {"2", DCF_RUN_MODE_DISABLE, false},
        {NULL, 0, false}
};
#endif

/*
 * Contents of GUC tables
 *
 * See src/backend/utils/misc/README for design notes.
 *
 * TO ADD AN OPTION AS FOLLOWS.
 *
 * 1. Declare a global variable of type bool, int, double, or char*
 *	  and make use of it.
 *
 * 2. Decide at what times it's safe to set the option. See guc.h for
 *	  details.
 *
 * 3. Decide on a name, a default value, upper and lower bounds (if
 *	  applicable), etc.
 *
 * 4. Add a record below.
 *
 * 5. Add it to src/backend/utils/misc/postgresql_single.conf.sample or
 *	  src/backend/utils/misc/postgresql_distribute.conf.sample or both,
 *	  if appropriate.
 *
 * 6. Don't forget to document the option (at least in config.sgml).
 *
 * 7. If it's a new GUC_LIST option you must edit pg_dumpall.c to ensure
 *	  it is not single quoted at dump time.
 */
/* ******* option records follow ******* */
void InitStorageConfigureNames()
{
    InitStorageConfigureNamesBool();
    InitStorageConfigureNamesInt();
    InitStorageConfigureNamesInt64();
    InitStorageConfigureNamesReal();
    InitStorageConfigureNamesString();
    InitStorageConfigureNamesEnum();

    return;
}

static void InitStorageConfigureNamesBool()
{
    struct config_bool localConfigureNamesBool[] = {
        {{"raise_errors_if_no_files",
            PGC_SUSET,
            NODE_ALL,
            LOGGING_WHAT,
            gettext_noop("raise errors if no files to be imported."),
            NULL},
            &u_sess->attr.attr_storage.raise_errors_if_no_files,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_delta_store",
            PGC_POSTMASTER,
            NODE_ALL,
            QUERY_TUNING,
            gettext_noop("Enable delta for column store."),
            NULL},
            &g_instance.attr.attr_storage.enable_delta_store,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_incremental_catchup",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Enable incremental searching bcm files when catchup."),
            },
            &u_sess->attr.attr_storage.enable_incremental_catchup,
            true,
            NULL,
            NULL,
            NULL},
        {{"fsync",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Forces synchronization of updates to disk."),
            gettext_noop("The server will use the fsync() system call in several places to make "
                        "sure that updates are physically written to disk. This insures "
                        "that a database cluster will recover to a consistent state after "
                        "an operating system or hardware crashes.")},
            &u_sess->attr.attr_storage.enableFsync,
            true,
            NULL,
            NULL,
            NULL},
        {{"full_page_writes",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Writes full pages to WAL when first modified after a checkpoint."),
            gettext_noop("A page write in process during an operating system crash might be "
                        "only partially written to disk.  During recovery, the row changes "
                        "stored in WAL are not enough to recover.  This option writes "
                        "pages when first modified after a checkpoint to WAL so full recovery "
                        "is possible.")},
            &u_sess->attr.attr_storage.fullPageWrites,
            true,
            NULL,
            NULL,
            NULL},
        {{"wal_log_hints",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Writes full pages to WAL when first modified after a checkpoint, even for a non-critical "
                        "modifications."),
            NULL},
            &g_instance.attr.attr_storage.wal_log_hints,
            true,
            NULL,
            NULL,
            NULL},
        {{"log_connections",
            PGC_BACKEND,
            NODE_ALL,
            LOGGING_WHAT,
            gettext_noop("Logs each successful connection."),
            NULL},
            &u_sess->attr.attr_storage.Log_connections,
            false,
            NULL,
            NULL,
            NULL},
        {{"autovacuum",
            PGC_SIGHUP,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Starts the autovacuum subprocess."),
            NULL},
            &u_sess->attr.attr_storage.autovacuum_start_daemon,
            true,
            NULL,
            NULL,
            NULL},
#ifdef LOCK_DEBUG
        {{"trace_locks",
            PGC_SUSET,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("No description available."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &u_sess->attr.attr_storage.Trace_locks,
            false,
            NULL,
            NULL,
            NULL},
        {{"trace_userlocks",
            PGC_SUSET,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("No description available."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &u_sess->attr.attr_storage.Trace_userlocks,
            false,
            NULL,
            NULL,
            NULL},
        {{"trace_lwlocks",
            PGC_SUSET,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("No description available."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &u_sess->attr.attr_storage.Trace_lwlocks,
            false,
            NULL,
            NULL,
            NULL},
        {{"debug_deadlocks",
            PGC_SUSET,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("No description available."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &u_sess->attr.attr_storage.Debug_deadlocks,
            false,
            NULL,
            NULL,
            NULL},
#endif

        {{"log_lock_waits",
            PGC_SUSET,
            NODE_ALL,
            LOGGING_WHAT,
            gettext_noop("Logs long lock waits."),
            NULL},
            &u_sess->attr.attr_storage.log_lock_waits,
            false,
            NULL,
            NULL,
            NULL},
        /* only here for backwards compatibility */
        {{"autocommit",
            PGC_USERSET,
            NODE_ALL,
            CLIENT_CONN_STATEMENT,
            gettext_noop("This parameter is only used in B compatibility."),
            gettext_noop("Otherwise, it's just here so that we won't choke on SET AUTOCOMMIT TO ON from 7.3-vintage clients.\n"
                        "This parameter is used to control whether the transactions are committed automatically in B compatibility."),
            GUC_NO_SHOW_ALL | GUC_NOT_IN_SAMPLE},
            &u_sess->attr.attr_storage.phony_autocommit,
            true,
            check_phony_autocommit,
            assign_phony_autocommit,
            NULL},
        /*
         * security requirements: system/ordinary users can not set current transaction to read-only,
         * promoting the setting level to database level.
         */
        {{"default_transaction_read_only",
#ifdef ENABLE_MULTIPLE_NODES
            PGC_SIGHUP,
#else
            PGC_USERSET,
#endif
            NODE_ALL,
            CLIENT_CONN_STATEMENT,
            gettext_noop("Sets the default read-only status of new transactions."),
            NULL},
            &u_sess->attr.attr_storage.DefaultXactReadOnly,
            false,
            check_default_transaction_read_only,
            NULL,
            NULL},
        {{"default_transaction_deferrable",
            PGC_USERSET,
            NODE_ALL,
            CLIENT_CONN_STATEMENT,
            gettext_noop("Sets the default deferrable status of new transactions."),
            NULL},
            &u_sess->attr.attr_storage.DefaultXactDeferrable,
            false,
            NULL,
            NULL,
            NULL},
        {{"transaction_deferrable",
            PGC_USERSET,
            NODE_ALL,
            CLIENT_CONN_STATEMENT,
            gettext_noop("Whether to defer a read-only serializable transaction until it can be executed with no "
                        "possible serialization failures."),
            NULL,
            GUC_NO_RESET | GUC_NO_RESET_ALL | GUC_NOT_IN_SAMPLE | GUC_DISALLOW_IN_FILE},
            &u_sess->attr.attr_storage.XactDeferrable,
            false,
            check_transaction_deferrable,
            NULL,
            NULL},
#ifdef WAL_DEBUG
        {{"wal_debug",
            PGC_SUSET,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("Emits WAL-related debugging output."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &u_sess->attr.attr_storage.XLOG_DEBUG,
            false,
            NULL,
            NULL,
            NULL},
#endif
        {{"synchronize_seqscans",
            PGC_USERSET,
            NODE_ALL,
            COMPAT_OPTIONS_PREVIOUS,
            gettext_noop("Enables synchronized sequential scans."),
            NULL},
            &u_sess->attr.attr_storage.synchronize_seqscans,
            true,
            NULL,
            NULL,
            NULL},
        {{"hot_standby",
            PGC_POSTMASTER,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Allows connections and queries during recovery."),
            NULL},
            &g_instance.attr.attr_storage.EnableHotStandby,
            false,
            NULL,
            NULL,
            NULL},

        {{"enable_data_replicate",
            PGC_USERSET,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Allows data replicate."),
            NULL},
            &u_sess->attr.attr_storage.enable_data_replicate,
            true,
            check_enable_data_replicate,
            NULL,
            NULL},

        {{"enable_wal_shipping_compression",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("enable compress xlog during xlog shipping."),
            NULL},
            &g_instance.attr.attr_storage.enable_wal_shipping_compression,
            false,
            NULL,
            NULL,
            NULL},

        {{"enable_mix_replication",
            PGC_POSTMASTER,
            NODE_ALL,
            REPLICATION,
            gettext_noop("All the replication log sent by the wal streaming."),
            NULL},
            &g_instance.attr.attr_storage.enable_mix_replication,
            false,
            check_mix_replication_param,
            NULL,
            NULL},

#ifndef ENABLE_MULTIPLE_NODES
#ifndef ENABLE_FINANCE_MODE
        {{"enable_dcf",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Enable DCF to replicate redo Log."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.enable_dcf,
            false,
            NULL,
            NULL,
            NULL},
        {{"dcf_ssl",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("DCF enable ssl on."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_ssl,
            true,
            NULL,
            NULL,
            NULL},
#else
        {{"enable_dcf",
            PGC_INTERNAL,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Enable DCF to replicate redo Log."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.enable_dcf,
            false,
            NULL,
            NULL,
            NULL},
        {{"dcf_ssl",
            PGC_INTERNAL,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("DCF enable ssl on."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_ssl,
            true,
            NULL,
            NULL,
            NULL},
#endif
#endif
        {{"ha_module_debug",
            PGC_USERSET,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("debug ha module."),
            NULL},
            &u_sess->attr.attr_storage.HaModuleDebug,
            false,
            NULL,
            NULL,
            NULL},
        {{"hot_standby_feedback",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Allows feedback from a hot standby to the primary that will avoid query conflicts."),
            NULL},
            &u_sess->attr.attr_storage.hot_standby_feedback,
            false,
            NULL,
            NULL,
            NULL},

        {{"enable_stream_replication",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Allows stream replication to standby or secondary."),
            NULL},
            &u_sess->attr.attr_storage.enable_stream_replication,
            true,
            NULL,
            NULL,
            NULL},
        {{"enable_roach_standby_cluster",
            PGC_POSTMASTER,
            NODE_ALL,
            REPLICATION,
            gettext_noop("True if current instance is in ROACH standby cluster."),
            NULL,
            GUC_NOT_IN_SAMPLE | GUC_NO_SHOW_ALL | GUC_NO_RESET_ALL | GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.IsRoachStandbyCluster,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_twophase_commit",
            PGC_USERSET,
            NODE_DISTRIBUTE,
            XC_HOUSEKEEPING_OPTIONS,
            gettext_noop("Enable two phase commit when gtm free is on."),
            NULL},
            &u_sess->attr.attr_storage.enable_twophase_commit,
            true,
            NULL,
            NULL,
            NULL},
        {{"most_available_sync",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_MASTER,
            gettext_noop("Enables master to continue when sync standbys failure."),
            NULL,
            },
            &u_sess->attr.attr_storage.guc_most_available_sync,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_show_any_tuples",
            PGC_USERSET,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("This parameter is just valid when it's a read-only transction, just for analyse."
                        "The default_transaction_read_only and transaction_read_only should be true."
                        "You'd better keep enable_indexscan and enable_bitmapscan  be false to keep seqscan occurs."
                        "When enable_show_any_tuples is true, all versions of the tuples are visible, including "
                        "dirty versions."),
            NULL,
            },
            &u_sess->attr.attr_storage.enable_show_any_tuples,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_debug_vacuum",
            PGC_SIGHUP,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("This parameter is just used for logging some vacuum info."),
            NULL,
            },
            &u_sess->attr.attr_storage.enable_debug_vacuum,
            false,
            NULL,
            NULL,
            NULL},

        {{"enable_vacuum_extreme_xmin",
            PGC_SIGHUP,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Use extreme xmin to vacuum."),
            NULL,
            },
            &u_sess->attr.attr_storage.enableVacuumExtremeXmin,
            false,
            NULL,
            NULL,
            NULL},
        {{"vacuum_truncate",
            PGC_USERSET,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Enables vacuum to try to truncate off any empty pages at the end of the table."),
            gettext_noop("If true, VACUUM and autovacuum do the truncation and the disk space for the truncated "
                         "pages is returned to the operating system. Note that the truncation requires an "
                         "ACCESS EXCLUSIVE lock on the table. The setting can also be overridden for individual "
                         "tables by changing table storage parameters."),
            },
            &u_sess->attr.attr_storage.vacuum_truncate,
            true,
            NULL,
            NULL,
            NULL},
#ifndef ENABLE_LITE_MODE
        {{"enable_adio_debug",
            PGC_SUSET,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("Enable log debug adio function."),
            NULL},
            &u_sess->attr.attr_storage.enable_adio_debug,
            false,
            check_adio_debug_guc,
            NULL,
            NULL},
#endif
        {{"enable_adio_function",
#ifdef ENABLE_LITE_MODE
            PGC_INTERNAL,
#else
            PGC_POSTMASTER,
#endif
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("Enable adio function."),
            NULL},
            &g_instance.attr.attr_storage.enable_adio_function,
            false,
            check_adio_function_guc,
            NULL,
            NULL},
        {{"gds_debug_mod",
            PGC_USERSET,
            NODE_DISTRIBUTE,
            LOGGING_WHEN,
            gettext_noop("Enable GDS-related troubleshoot-logging."),
            NULL},
            &u_sess->attr.attr_storage.gds_debug_mod,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_cbm_tracking",
            PGC_SIGHUP,
            NODE_ALL,
            WAL,
            gettext_noop("Turn on cbm tracking function. "),
            NULL},
            &u_sess->attr.attr_storage.enable_cbm_tracking,
            false,
            NULL,
            NULL,
            NULL},

        {{"enable_copy_server_files",
            PGC_SIGHUP,
            NODE_ALL,
            UNGROUPED,
            gettext_noop("enable sysadmin to copy from/to file"),
            NULL},
            &u_sess->attr.attr_storage.enable_copy_server_files,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_access_server_directory",
            PGC_SIGHUP,
            NODE_ALL,
            UNGROUPED,
            gettext_noop("enable sysadmin to create directory"),
            NULL},
            &u_sess->attr.attr_storage.enable_access_server_directory,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_incremental_checkpoint",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_CHECKPOINTS,
            gettext_noop("Enable master incremental checkpoint."),
            NULL,
            },
            &g_instance.attr.attr_storage.enableIncrementalCheckpoint,
            true,
            NULL,
            NULL,
            NULL},

        {{"enable_double_write",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_CHECKPOINTS,
            gettext_noop("Enable master double write."),
            NULL,
            },
            &g_instance.attr.attr_storage.enable_double_write,
            true,
            NULL,
            NULL,
            NULL},

        {{"enable_btree_rootbuf_cache",
            PGC_POSTMASTER,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("Enable btree root buffer cache on shared-storage standby."),
            NULL},
            &g_instance.attr.attr_storage.enable_btree_rootbuf_cache,
            false,
            NULL,
            NULL,
            NULL},

        {{"log_pagewriter",
            PGC_SIGHUP,
            NODE_ALL,
            LOGGING_WHAT,
            gettext_noop("Logs pagewriter thread."),
            NULL},
            &u_sess->attr.attr_storage.log_pagewriter,
            false,
            NULL,
            NULL,
            NULL},
        {{"log_btree_rootbuf_cache",
            PGC_SIGHUP,
            NODE_ALL,
            LOGGING_WHAT,
            gettext_noop("Logs btree root buffer cache enter and leave events."),
            NULL},
            &u_sess->attr.attr_storage.log_btree_rootbuf_cache,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_page_lsn_check",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL,
            gettext_noop("Enable check page lsn when redo"),
            NULL,
            },
            &g_instance.attr.attr_storage.enableWalLsnCheck,
            true,
            NULL,
            NULL,
            NULL},
        {{"enable_xlog_prune",
            PGC_SIGHUP,
            NODE_ALL,
            WAL,
            gettext_noop("Enable xlog prune when not all standys connected "
                         "and xlog size is largger than max_xlog_size"),
            NULL},
            &u_sess->attr.attr_storage.enable_xlog_prune,
            true,
            NULL,
            NULL,
            NULL},
        {{"enable_recyclebin",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            UNGROUPED,
            gettext_noop("Enable recyclebin for user-defined objects restore."),
            NULL},
            &u_sess->attr.attr_storage.enable_recyclebin,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_tpc_fragment_chunks",
            PGC_POSTMASTER,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("Enable tpc fragment chunks to ensure that chunks are continuously arranged "
                         "when updating transparent page compression table."),
            NULL},
            &g_instance.attr.attr_storage.enable_tpc_fragment_chunks,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_async_ogai",
            PGC_POSTMASTER,
            NODE_ALL,
            UNGROUPED,
            gettext_noop("Enable async ogai."),
            NULL},
            &g_instance.attr.attr_storage.enable_async_ogai,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_defer_calculate_snapshot",
            PGC_SIGHUP,
            NODE_ALL,
            UNGROUPED,
            gettext_noop("Enable defer to calculate mvcc snapshot when commit"),
            NULL},
            &u_sess->attr.attr_storage.enable_defer_calculate_snapshot,
            true,
            NULL,
            NULL,
            NULL},

        {{"enable_nvm",
            PGC_POSTMASTER,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("Enable nvm buffer manager."),
            NULL},
            &g_instance.attr.attr_storage.nvm_attr.enable_nvm,
            false,
            NULL,
            NULL,
            NULL},

        {{"enable_segment",
            PGC_SIGHUP,
            NODE_ALL,
            UNGROUPED,
            gettext_noop("create segment table."),
            NULL},
            &u_sess->attr.attr_storage.enable_segment,
            false,
            check_enable_segment_guc,
            NULL,
            NULL},

        {{"enable_gtm_free",
            PGC_POSTMASTER,
            NODE_DISTRIBUTE,
            XC_HOUSEKEEPING_OPTIONS,
            gettext_noop("Turns on gtm free mode."),
            NULL},
            &g_instance.attr.attr_storage.enable_gtm_free,
            false,
            check_enable_gtm_free,
            NULL,
            NULL},

        {{"enable_dbsd_plugin",
            PGC_POSTMASTER,
            NODE_ALL,
            UNGROUPED,
            gettext_noop("enable DBSD plugin."),
            NULL},
            &g_instance.attr.attr_storage.enable_dbsd,
            false,
            NULL,
            NULL,
            NULL},

        /* logic connection between cn & dn */
        {{"comm_cn_dn_logic_conn",
            PGC_POSTMASTER,
            NODE_DISTRIBUTE,
            CLIENT_CONN,
            gettext_noop("Whether use logic connection between cn and dn"),
            NULL,
            },
            &g_instance.attr.attr_storage.comm_cn_dn_logic_conn,
            false,
            NULL,
            NULL,
            NULL},

        {{"enable_consider_usecount",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_KERNEL,
            gettext_noop("Whether consider buffer usecount when get buffer slot"),
            NULL,
            },
            &u_sess->attr.attr_storage.enable_candidate_buf_usage_count,
            false,
            NULL,
            NULL,
            NULL},

        {{"page_repair_function",
            PGC_SIGHUP,
            NODE_ALL,
            UNGROUPED,
            gettext_noop("enable page repair ability"),
            NULL,
            },
            &u_sess->attr.attr_storage.enable_page_repair_function,
            false,
            NULL,
            NULL,
            NULL},

        {{"ss_enable_dss",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Whether use dss"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dss_attr.ss_enable_dss,
            false,
            NULL,
            NULL,
            NULL},

        {{"ss_enable_dms",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Whether use dms"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_dms,
            false,
            NULL,
            NULL,
            NULL},

        {{"enable_ub",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Enable UB feature."),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_ub,
            false,
            NULL,
            NULL,
            NULL},

        {{"enable_ub_ha",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Enable UB HA feature. UB is active only when both enable_ub and enable_ub_ha are on."),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_ub_ha,
            false,
            NULL,
            assign_enable_ub_ha,
            NULL},

        {{"ub_debug_log",
            PGC_USERSET,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Enable UB transaction cache debug logging."),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.ub_debug_log,
            false,
            NULL,
            NULL,
            NULL},

        {{"ub_sigbus_handler",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Enable UB SIGBUS handler for ESB instruction."),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.ub_sigbus_handler,
            false,
            NULL,
            NULL,
            NULL},

        {{"ss_enable_vtable",
          PGC_POSTMASTER,
          NODE_SINGLENODE,
          SHARED_STORAGE_OPTIONS,
          gettext_noop("Whether use vtable"),
          NULL,
          GUC_SUPERUSER_ONLY},
         &g_instance.attr.attr_storage.dss_attr.ss_enable_vtable,
         false,
         NULL,
         NULL,
         NULL},
        
        {{"ss_enable_aio",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Whether use dss aio"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_dss_aio,
            true,
            NULL,
            NULL,
            NULL},

        {{"ss_enable_ondemand_realtime_build",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Whether use on-demand real time build"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_ondemand_realtime_build,
            false,
            NULL,
            NULL,
            NULL},

        {{"ss_enable_ondemand_recovery",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Whether use on-demand recovery"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_ondemand_recovery,
            false,
            NULL,
            NULL,
            NULL},
        {{"ss_enable_distirbution_storage",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Whether use dms"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_distirbution_storage,
            false,
            NULL,
            NULL,
            NULL},

#ifdef USE_ASSERT_CHECKING
        {{"ss_enable_verify_page",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Whether enable verify page version"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_verify_page,
            true,
            NULL,
            assign_ss_enable_verify_page,
            NULL},
#endif

        {{"ss_enable_catalog_centralized",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Whether dms catalog stored centralized or distributed"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_catalog_centralized,
            true,
            NULL,
            NULL,
            NULL},
        {{"ss_enable_dynamic_trace",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Whether dms dynamic trace is enabled"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_dyn_trace,
            false,
            NULL,
            NULL,
            NULL},
        {{"ss_enable_reform_trace",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Whether dms reform dynamic trace is enabled"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_reform_trace,
            false,
            NULL,
            NULL,
            NULL},
        {{"ss_mes_elapsed_switch",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Enable MES elapsed time and command statistics (mes_elapsed_switch); requires restart"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.ss_mes_elapsed_switch,
            false,
            NULL,
            NULL,
            NULL},
        {{"ss_enable_ssl",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Whether use dms ssl"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_ssl,
            true,
            check_ss_enable_ssl,
            NULL,
            NULL},

        {{"ss_enable_scrlock",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Whether use ock scrlock"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_scrlock,
            false,
            NULL,
            NULL,
            NULL},

        {{"ss_enable_scrlock_sleep_mode",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Enable scrlock server sleep mode"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.enable_scrlock_sleep_mode,
            true,
            NULL,
            NULL,
            NULL},

#ifdef USE_ASSERT_CHECKING
        {{"enable_hashbucket",
            PGC_SUSET,
            NODE_DISTRIBUTE,
            UNGROUPED,
            gettext_noop("create hash bucket table, only used in debug mode"),
            NULL},
            &u_sess->attr.attr_storage.enable_hashbucket,
            false,
            NULL,
            NULL,
            NULL},
#endif

#ifdef ENABLE_MULTIPLE_NODES
        {{"auto_csn_barrier",
            PGC_SIGHUP,
            NODE_DISTRIBUTE,
            WAL,
            gettext_noop("Enable auto csn barrier creation."),
            NULL},
            &g_instance.attr.attr_storage.auto_csn_barrier,
            false,
            NULL,
            NULL,
            NULL},
#endif
#ifndef ENABLE_MULTIPLE_NODES
        {{"enable_save_confirmed_lsn",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            UNGROUPED,
            gettext_noop("Enable save confirmed lsn at xact commit."),
            NULL},
            &g_instance.attr.attr_storage.enable_save_confirmed_lsn,
            false,
            NULL,
            NULL,
            NULL},
#endif

#ifndef ENABLE_MULTIPLE_NODES
        {{"enable_availablezone",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            AUDIT_OPTIONS,
            gettext_noop("enable identifying available zone during cascade standby connection"),
            NULL},
            &g_instance.attr.attr_storage.enable_availablezone,
            false,
            NULL,
            NULL,
            NULL},
#endif

        {{"ss_enable_bcast_getoldestxmin",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Enable broadcast to get oldest xmin by primay."),
            NULL},
            &g_instance.attr.attr_storage.dms_attr.enable_bcast_getoldestxmin,
            false,
            NULL,
            NULL,
            NULL},
        {{"ss_enable_bcast_snapshot",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Enable broadcast snapshot by primay."),
            NULL},
            &g_instance.attr.attr_storage.dms_attr.enable_bcast_snapshot,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_huge_pages",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            RESOURCES_MEM,
            gettext_noop("whether shared memory using huge pages."),
            NULL},
            &g_instance.attr.attr_storage.enable_huge_pages,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_time_report",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            RESOURCES_RECOVERY,
            gettext_noop("Record process time in every stage of parallel reovery"),
            NULL},
            &g_instance.attr.attr_storage.enable_time_report,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_batch_dispatch",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            RESOURCES_RECOVERY,
            gettext_noop("Enable batch dispatch for parallel reovery"),
            NULL},
            &g_instance.attr.attr_storage.enable_batch_dispatch,
            false,
            NULL,
            NULL,
            NULL},
        {{"exrto_standby_read_opt",
            PGC_POSTMASTER,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Enable performance optimization of extreme-rto standby read."),
            NULL},
            &g_instance.attr.attr_storage.enable_exrto_standby_read_opt,
            true,
            NULL,
            NULL,
            NULL},
        {{"enable_uwal",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            UWAL,
            gettext_noop("Whether to enable uwal"),
            NULL},
            &g_instance.attr.attr_storage.enable_uwal,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_subscription",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            RESOURCES_MEM,
            gettext_noop("Whether to start the publish-subscribe thread."),
            NULL},
            &g_instance.attr.attr_storage.enable_subscription,
            false,
            NULL,
            NULL,
            NULL},
        {{"uwal_rpc_compression_switch",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            UWAL,
            gettext_noop("Whether to compress RPC messages"),
            NULL},
            &g_instance.attr.attr_storage.uwal_rpc_compression_switch,
            false,
            NULL,
            NULL,
            NULL},
        {{"uwal_async_append_switch",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            UWAL,
            gettext_noop("Whether to append uwal async"),
            NULL},
            &g_instance.attr.attr_storage.uwal_async_append_switch,
            false,
            NULL,
            NULL,
            NULL},
        {{"uwal_rpc_flowcontrol_switch",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            UWAL,
            gettext_noop("Whether to limit RPC traffic"),
            NULL},
            &g_instance.attr.attr_storage.uwal_rpc_flowcontrol_switch,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_ivfflat_npu",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            QUERY_TUNING_OTHER,
            gettext_noop("Whether enable ivfflat_npu in datavec"),
            NULL},
            &g_instance.attr.attr_storage.enable_ivfflat_npu,
            false,
            NULL,
            NULL,
            NULL},
        {{"cache_data_on_npu",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            QUERY_TUNING_OTHER,
            gettext_noop("Whether cache data on npu for ivfflat_npu"),
            NULL},
            &g_instance.attr.attr_storage.cache_data_on_npu,
            false,
            NULL,
            NULL,
            NULL},
        {{"enable_mmap",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            QUERY_TUNING_OTHER,
            gettext_noop("Whether enable mmap in hnsw search"),
            NULL},
            &g_instance.attr.attr_storage.enable_mmap,
            false,
            check_enable_mmap_guc,
            NULL,
            NULL},
        {{"vbp_cold_evict",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Enable cold-path vector buffer reclaim (SetLatch + reclaim util thread)."),
            gettext_noop("When off, pool-full miss still falls back privately and does not wake reclaim.")},
            &g_instance.attr.attr_storage.vbp_cold_evict,
            true,
            NULL,
            NULL,
            NULL},
        /* End-of-list marker */
        {{"handle_toast_in_autovac",
            PGC_SIGHUP,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Set whether toast needs to be processed in autovacuum."),
            NULL},
            &u_sess->attr.attr_storage.handle_toast_in_autovac,
            false,
            NULL,
            NULL,
            NULL},
        {{NULL,
            (GucContext)0,
            (GucNodeType)0,
            (config_group)0,
            NULL,
            NULL},
            NULL,
            false,
            NULL,
            NULL,
            NULL}
    };

    Size bytes = sizeof(localConfigureNamesBool);
    KNL_UTILS_GUC_FIELD(&u_sess->utils_cxt, ConfigureNamesBool)[GUC_ATTR_STORAGE] =
        (struct config_bool*)MemoryContextAlloc(SESS_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_CBB), bytes);
    errno_t rc = memcpy_s(KNL_UTILS_GUC_FIELD(&u_sess->utils_cxt, ConfigureNamesBool)[GUC_ATTR_STORAGE], bytes,
        localConfigureNamesBool, bytes);
    securec_check_ss(rc, "\0", "\0");
}

static void InitStorageConfigureNamesInt()
{
    struct config_int localConfigureNamesInt[] = {
        {{"cbm_xlog_files_epoch",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            WAL,
            gettext_noop("cbm tracking xlog files in one epoch"),
            NULL},
            &u_sess->attr.attr_storage.cbm_xlog_files_epoch,
            1,
            1,
            16,
            NULL,
            NULL,
            NULL},
        {{"cbm_threads_num",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            WAL,
            gettext_noop("cbm read threads number"),
            NULL},
            &u_sess->attr.attr_storage.cbm_threads_num,
            8,
            1,
            10,
            NULL,
            NULL,
            NULL},
        {{"max_active_global_temporary_table",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            UNGROUPED,
            gettext_noop("max active global temporary table."),
            NULL},
            &g_instance.attr.attr_storage.max_active_gtt,
            1000,
            0,
            1000000,
            NULL,
            NULL,
            NULL},
        /*
         * We sometimes multiply the number of shared buffers by two without
         * checking for overflow, so we mustn't allow more than INT_MAX / 2.
         */
        {{"shared_buffers",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the number of shared memory buffers used by the server."),
            NULL,
            GUC_UNIT_BLOCKS},
            &g_instance.attr.attr_storage.NBuffers,
            1024,
            16,
            INT_MAX / 2,
            NULL,
            NULL,
            NULL},
        {{"clog_buffers",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the number of shared memory buffers of clog."),
            NULL,
            GUC_UNIT_BLOCKS},
            &g_instance.attr.attr_storage.NCLOGBuffers,
            1024,
            16,
            67108864,
            NULL,
            NULL,
            NULL},
        {{"csnlog_buffers",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the number of shared memory buffers of csnlog."),
            NULL,
            GUC_UNIT_BLOCKS},
            &g_instance.attr.attr_storage.NCSNLOGBuffers,
            1024,
            16,
            67108864,
            NULL,
            NULL,
            NULL},
        {{"max_smb_memory",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the maximum number of shared memory buffer."),
            NULL,
            GUC_UNIT_BLOCKS},
            &g_instance.smb_cxt.NSMBBuffers,
            0,
            0,
            13107200, /* 100GB */
            NULL,
            AssignSmbBuffers,
            NULL},
        {{"vacuum_bulk_read_size",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            RESOURCES_MEM,
            gettext_noop("bulk blocks number for vacuum pre-read."),
            NULL,
            GUC_UNIT_BLOCKS},
            &u_sess->attr.attr_storage.vacuum_bulk_read_size,
            0,
            0,
            64,
            NULL,
            assign_vacuum_bulk_read_buffer_reallocate,
            NULL},
        {{"heap_bulk_read_size",
            PGC_USERSET,
            NODE_SINGLENODE,
            RESOURCES_MEM,
            gettext_noop("bulk blocks number for seqscan pre-read."),
            NULL,
            GUC_UNIT_BLOCKS},
            &u_sess->attr.attr_storage.heap_bulk_read_size,
            0,
            0,
            64,
            NULL,
            assign_heap_bulk_read_buffer_reallocate,
            NULL},
        {{"huge_page_size",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            RESOURCES_MEM,
            gettext_noop("Sets the size of huge pages used by the server."),
            NULL,
            GUC_UNIT_BLOCKS},
            &g_instance.attr.attr_storage.huge_page_size,
            0,
            0,
            INT_MAX / 2,
            NULL,
            NULL,
            NULL},
        {{"nvm_buffers",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the number of shared memory buffers used by the server."),
            NULL,
            GUC_UNIT_BLOCKS},
            &g_instance.attr.attr_storage.NNvmBuffers,
            0,
            0,
            INT_MAX / 2,
            NULL,
            NULL,
            NULL},
        {{"segment_buffers",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the number of shared memory buffers used by the server."),
            NULL,
            GUC_UNIT_BLOCKS},
            &g_instance.attr.attr_storage.NSegBuffers,
            1024,
            16,
            INT_MAX / 2,
            NULL,
            NULL,
            NULL},
        {{"vacuum_gtt_defer_check_age",
            PGC_USERSET,
            NODE_SINGLENODE,
            CLIENT_CONN_STATEMENT,
            gettext_noop("The defer check age of GTT, used to check expired data after vacuum."),
            NULL},
            &u_sess->attr.attr_storage.vacuum_gtt_defer_check_age,
            10000,
            0,
            1000000,
            NULL,
            NULL,
            NULL},
        {{"vector_buffers",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the amount of shared memory used by datavec vector buffer."),
            NULL,
            GUC_UNIT_KB},
            &g_instance.attr.attr_storage.vectorBuffers,
            0,
            0,
            INT_MAX / 2,
            NULL,
            NULL,
            NULL},
        {{"vbp_chunk_size",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the vector buffer payload chunk size."),
            NULL,
            GUC_UNIT_KB},
            &g_instance.attr.attr_storage.vbpChunkSize,
            VECTOR_BUFFER_DEFAULT_CHUNK_SIZE_KB,
            1024,
            INT_MAX / 2,
            check_vbp_chunk_size_guc,
            NULL,
            NULL},
        {{"vbp_hash_partitions",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the number of vector buffer hash lock partitions."),
            gettext_noop("Valid values are powers of two. Each partition has a spinlock "
                         "covering a stripe of buckets.")},
            &g_instance.attr.attr_storage.vbpHashPartitions,
            VECTOR_BUFFER_DEFAULT_HASH_PARTITIONS,
            1,
            4096,
            check_vbp_hash_partitions_guc,
            NULL,
            NULL},
        {{"vbp_min_payload",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the minimum payload size cached by vector buffer."),
            NULL},
            &g_instance.attr.attr_storage.vbpMinPayload,
            VECTOR_BUFFER_DEFAULT_MIN_PAYLOAD,
            1,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"vbp_reclaim_scan_limit",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the maximum number of vector buffer entries scanned for reclaim."),
            NULL},
            &g_instance.attr.attr_storage.vbpReclaimScanLimit,
            VECTOR_BUFFER_DEFAULT_RECLAIM_SCAN_LIMIT,
            1,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"vector_buffer_reclaim_batch_size",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the default budget (entry count) for one cold-path vector buffer evict batch."),
            NULL},
            &g_instance.attr.attr_storage.vectorBufferReclaimBatchSize,
            VECTOR_BUFFER_DEFAULT_RECLAIM_BATCH_SIZE,
            1,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"vector_buffer_reclaim_interval",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("WaitLatch timeout for the vector buffer reclaim util thread."),
            NULL,
            GUC_UNIT_MS},
            &g_instance.attr.attr_storage.vectorBufferReclaimInterval,
            VECTOR_BUFFER_DEFAULT_RECLAIM_INTERVAL_MS,
            10,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"wait_dummy_time",
            PGC_SIGHUP,
            NODE_ALL,
            CUSTOM_OPTIONS,
            gettext_noop("Wait for dummy starts or bcm file list received when catchup."),
            },
            &u_sess->attr.attr_storage.wait_dummy_time,
            300,
            1,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"catchup2normal_wait_time",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("The maximal allowed duration for waiting from catchup to normal state."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.catchup2normal_wait_time,
            -1,
            -1,
            10000,
            NULL,
            NULL,
            NULL},
        /* This is PGC_SUSET to prevent hiding from log_lock_waits. */
        {{"deadlock_timeout",
            PGC_SUSET,
            NODE_ALL,
            LOCK_MANAGEMENT,
            gettext_noop("Sets the time to wait on a lock before checking for deadlock."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.DeadlockTimeout,
            1000,
            1,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        /* This is PGC_SUSET to prevent hiding from log_lock_waits. */
        {{"lockwait_timeout",
            PGC_SUSET,
            NODE_ALL,
            LOCK_MANAGEMENT,
            gettext_noop("Sets the max time to wait on a lock acquire."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.LockWaitTimeout,
            1200000,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        /* This is PGC_SUSET to prevent hiding from log_lock_waits. */
        {{"update_lockwait_timeout",
            PGC_SUSET,
            NODE_ALL,
            LOCK_MANAGEMENT,
            gettext_noop("Sets the max time to wait on a lock acquire when concurrently update same tuple."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.LockWaitUpdateTimeout,
            120000,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"max_standby_archive_delay",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Sets the maximum delay before canceling queries when a hot standby server is processing "
                        "archived WAL data."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.max_standby_archive_delay,
            3 * 1000,
            -1,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"max_standby_streaming_delay",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Sets the maximum delay before canceling queries when a hot standby server is processing "
                        "streamed WAL data."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.max_standby_streaming_delay,
            3 * 1000,
            -1,
            INT_MAX,
            NULL,
            NULL,
            NULL},

#ifndef ENABLE_MULTIPLE_NODES
        {{"recovery_min_apply_delay",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_STANDBY,
            gettext_noop("Sets the minimum delay for applying changes during recovery."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.recovery_min_apply_delay,
            0,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
#endif

        {{"wal_receiver_status_interval",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Sets the maximum interval between WAL receiver status reports to the primary."),
            NULL,
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.wal_receiver_status_interval,
            5,
            0,
            INT_MAX / 1000,
            NULL,
            NULL,
            NULL},

        {{"wal_receiver_timeout",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Sets the maximum wait time to receive data from master."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.wal_receiver_timeout,
            6 * 1000,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"ds_limit_write_xlog_size",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("set distribute storage limit write xlog size"),
            NULL,
            GUC_UNIT_KB},
            &g_instance.attr.attr_storage.ds_limit_write_xlog_size,
            0,
            0,
            16 * 1024,
            NULL,
            NULL,
            NULL},
        {{"parallel_recovery_dispatch_algorithm",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            RESOURCES_RECOVERY,
            gettext_noop("wal dispatch algorithm. It valid only when enable_batch_dispatch=on"),
            NULL},
            &g_instance.attr.attr_storage.parallel_recovery_dispatch_algorithm,
            2,
            1,
            2,
            NULL,
            NULL,
            NULL},
        {{"basebackup_timeout",
            PGC_USERSET,
            NODE_SINGLENODE,
            WAL_SETTINGS,
            gettext_noop("Sets the timeout in seconds for a reponse from gs_basebackup."),
            NULL,
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.basebackup_timeout,
            60 * 10,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"wal_receiver_connect_timeout",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Sets the maximum wait time to connect master."),
            NULL,
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.wal_receiver_connect_timeout,
            2,
            0,
            INT_MAX / 1000,
            NULL,
            NULL,
            NULL},

        {{"wal_receiver_connect_retries",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Sets the maximum retries to connect master."),
            NULL},
            &u_sess->attr.attr_storage.wal_receiver_connect_retries,
            1,
            1,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"wal_receiver_buffer_size",
            PGC_POSTMASTER,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Sets the buffer size to receive data from master."),
            NULL,
            GUC_UNIT_KB},
            &g_instance.attr.attr_storage.WalReceiverBufSize,
            64 * 1024,
            0,
            1023 * 1024,
            NULL,
            NULL,
            NULL},
        {{"data_replicate_buffer_size",
            PGC_POSTMASTER,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the buffer size of data replication."),
            NULL,
            GUC_UNIT_KB},
            &g_instance.attr.attr_storage.DataQueueBufSize,
            16 * 1024,
            4096,
            1023 * 1024 * 1024,
            NULL,
            NULL,
            NULL},

#ifndef ENABLE_MULTIPLE_NODES
        {{"dcf_node_id",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Local node id in DCF replication group."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_node_id,
            1,
            1,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"dcf_max_workers",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the maximum number of DCF worker threads."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_max_workers,
            10,
            10,
            MAX_BACKENDS,
            NULL,
            NULL,
            NULL},
        {{"dcf_election_timeout",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the election timeout of local DCF node."),
            NULL},
            &u_sess->attr.attr_storage.dcf_attr.dcf_election_timeout,
            3,
            1,
            600,
            NULL,
            assign_dcf_election_timeout,
            NULL},
        {{"dcf_enable_auto_election_priority",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the election priority of local DCF node."),
            NULL},
            &u_sess->attr.attr_storage.dcf_attr.dcf_auto_elc_priority_en,
            1,
            0,
            1,
            NULL,
            assign_dcf_auto_elc_priority_en,
            NULL},
        {{"dcf_election_switch_threshold",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the election switch threshold of local DCF node."),
            NULL},
            &u_sess->attr.attr_storage.dcf_attr.dcf_election_switch_threshold,
            0,
            0,
            INT_MAX,
            NULL,
            assign_dcf_election_switch_threshold,
            NULL},
        {{"dcf_max_log_file_size",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the max log file size of local DCF node."),
            NULL},
            &u_sess->attr.attr_storage.dcf_attr.dcf_max_log_file_size,
            10,
            1,
            1000,
            NULL,
            assign_dcf_max_log_file_size,
            NULL},
        {{"dcf_flow_control_cpu_threshold",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the dcf flow control cpu threshold of local DCF node."),
            NULL},
            &u_sess->attr.attr_storage.dcf_attr.dcf_flow_control_cpu_threshold,
            100,
            0,
            INT_MAX,
            NULL,
            assign_dcf_flow_control_cpu_threshold,
            NULL},
        {{"dcf_flow_control_net_queue_message_num_threshold",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the dcf cm default net queue mess num of local DCF node."),
            NULL},
            &u_sess->attr.attr_storage.dcf_attr.dcf_flow_control_net_queue_message_num_threshold,
            1024,
            0,
            INT_MAX,
            NULL,
            assign_dcf_flow_control_net_queue_message_num_threshold,
            NULL},
        {{"dcf_flow_control_disk_rawait_threshold",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the dcf flow control disk rawait threshold of local DCF node."),
            NULL},
            &u_sess->attr.attr_storage.dcf_attr.dcf_flow_control_disk_rawait_threshold,
            100000,
            0,
            INT_MAX,
            NULL,
            assign_dcf_flow_control_disk_rawait_threshold,
            NULL},
        {{"dcf_truncate_threshold",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the dcf truncate threshold of local DCF node."),
            NULL},
            &u_sess->attr.attr_storage.dcf_attr.dcf_truncate_threshold,
            100000,
            1,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"dcf_log_backup_file_count",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the log backup file count of local DCF node."),
            NULL},
            &u_sess->attr.attr_storage.dcf_attr.dcf_log_backup_file_count,
            10,
            1,
            100,
            NULL,
            assign_dcf_log_backup_file_count,
            NULL},
        {{"dcf_mec_agent_thread_num",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the mec agent thread num of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_mec_agent_thread_num,
            10,
            1,
            1000,
            NULL,
            NULL,
            NULL},
        {{"dcf_mec_reactor_thread_num",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the mec reactor thread num of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_mec_reactor_thread_num,
            1,
            1,
            100,
            NULL,
            NULL,
            NULL},
        {{"dcf_mec_channel_num",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the mec channel num of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_mec_channel_num,
            1,
            1,
            64,
            NULL,
            NULL,
            NULL},
        {{"dcf_mem_pool_init_size",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the mem pool init size of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_mem_pool_init_size,
            32,
            32,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"dcf_mem_pool_max_size",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the mem pool max size of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_mem_pool_max_size,
            2048,
            32,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"dcf_compress_algorithm",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the compress algorithm of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_compress_algorithm,
            0,
            0,
            2,
            NULL,
            NULL,
            NULL},
        {{"dcf_compress_level",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the compress level of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_compress_level,
            1,
            1,
            22,
            NULL,
            NULL,
            NULL},
        {{"dcf_socket_timeout",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the socket timeout of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_socket_timeout,
            5000,
            10,
            600000,
            NULL,
            NULL,
            NULL},
        {{"dcf_connect_timeout",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the connect timeout of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_connect_timeout,
            60000,
            10,
            600000,
            NULL,
            NULL,
            NULL},
        {{"dcf_rep_append_thread_num",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the rep append thread num of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_rep_append_thread_num,
            2,
            1,
            1000,
            NULL,
            NULL,
            NULL},
        {{"dcf_mec_fragment_size",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the mec fragment size of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_mec_fragment_size,
            64,
            32,
            10 * 1024,
            NULL,
            NULL,
            NULL},
        {{"dcf_stg_pool_init_size",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the stg pool init size of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_stg_pool_init_size,
            32,
            32,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"dcf_stg_pool_max_size",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the stg pool max size of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_stg_pool_max_size,
            2048,
            32,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"dcf_mec_pool_max_size",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the mec pool max size of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_mec_pool_max_size,
            200,
            32,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"dcf_mec_batch_size",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the mec batch size of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_mec_batch_size,
            0,
            0,
            1024,
            NULL,
            NULL,
            NULL},
#endif

        {{"cstore_buffers",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the number of CStore buffers used by the server."),
            NULL,
            GUC_UNIT_KB},
            &g_instance.attr.attr_storage.cstore_buffers,
            131072,
            256,
            INT_MAX / 2,
            NULL,
            NULL,
            NULL},

        {{"max_loaded_cudesc",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the number of loaded cudesc per column."),
            NULL},
            &u_sess->attr.attr_storage.max_loaded_cudesc,
            1024,
            100,
            INT_MAX / 2,
            NULL,
            NULL,
            NULL},

        {{"temp_buffers",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the maximum number of temporary buffers used by each session."),
            NULL,
            GUC_UNIT_BLOCKS},
            &u_sess->attr.attr_storage.num_temp_buffers,
            128,
            100,
            INT_MAX / 2,
            check_temp_buffers,
            NULL,
            NULL},
        {{"psort_work_mem",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the maximum memory to be used for partial sort."),
            gettext_noop("This much memory can be used by each internal "
                        "partial sort operation before switching to "
                        "temporary disk files."),
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.psort_work_mem,
            512 * 1024,
            64,
            MAX_KILOBYTES,
            NULL,
            NULL,
            NULL},
        {{"bulk_write_ring_size",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Size of bulk write buffer ring."),
            gettext_noop("size of bulk write buffer ring, default values is "
                        "16M."),
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.bulk_write_ring_size,
            16384,
            256,
            MAX_KILOBYTES,
            NULL,
            NULL,
            NULL},
        {{"bulk_read_ring_size",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Size of bulk read buffer ring."),
            gettext_noop("size of bulk read buffer ring, default values is "
                        "256K."),
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.bulk_read_ring_size,
            16384,
            256,
            MAX_KILOBYTES,
            NULL,
            NULL,
            NULL},
        {{"partition_mem_batch",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Number of partition in-memory batch"),
            gettext_noop("number of partition in-memory batch, default values is "
                        "256.")},
            &u_sess->attr.attr_storage.partition_mem_batch,
            256,
            1,
            65535,
            NULL,
            NULL,
            NULL},
        {{"partition_max_cache_size",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("The max partition cache size for cstore when do insert"),
            gettext_noop("the max partition cache size for cstore when do insert, default values is "
                        "2097152KB."),
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.partition_max_cache_size,
            2097152,
            4096,
            INT_MAX / 2,
            NULL,
            NULL,
            NULL},

        {{"walsender_max_send_size",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Size of walsender max send size."),
            gettext_noop("size of walsender max send size, default values is "
                        "8M."),
            GUC_UNIT_KB},
            &g_instance.attr.attr_storage.MaxSendSize,
            8192,
            8,
            MAX_KILOBYTES,
            NULL,
            NULL,
            NULL},
        {{"vacuum_cost_page_hit",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_VACUUM_DELAY,
            gettext_noop("Vacuum cost for a page found in the buffer cache."),
            NULL},
            &u_sess->attr.attr_storage.VacuumCostPageHit,
            1,
            0,
            10000,
            NULL,
            NULL,
            NULL},

        {{"vacuum_cost_page_miss",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_VACUUM_DELAY,
            gettext_noop("Vacuum cost for a page not found in the buffer cache."),
            NULL},
            &u_sess->attr.attr_storage.VacuumCostPageMiss,
            10,
            0,
            10000,
            NULL,
            NULL,
            NULL},

        {{"vacuum_cost_page_dirty",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_VACUUM_DELAY,
            gettext_noop("Vacuum cost for a page dirtied by vacuum."),
            NULL},
            &u_sess->attr.attr_storage.VacuumCostPageDirty,
            20,
            0,
            10000,
            NULL,
            NULL,
            NULL},

        {{"vacuum_cost_limit",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_VACUUM_DELAY,
            gettext_noop("Vacuum cost amount available before napping."),
            NULL},
            &u_sess->attr.attr_storage.VacuumCostLimit,
            200,
            1,
            10000,
            NULL,
            NULL,
            NULL},

        {{"vacuum_cost_delay",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_VACUUM_DELAY,
            gettext_noop("Vacuum cost delay in milliseconds."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.VacuumCostDelay,
            0,
            0,
            100,
            NULL,
            NULL,
            NULL},

        {{"autovacuum_vacuum_cost_delay",
            PGC_SIGHUP,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Vacuum cost delay in milliseconds, for autovacuum."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.autovacuum_vac_cost_delay,
            20,
            -1,
            100,
            NULL,
            NULL,
            NULL},

        {{"autovacuum_vacuum_cost_limit",
            PGC_SIGHUP,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Vacuum cost amount available before napping, for autovacuum."),
            NULL},
            &u_sess->attr.attr_storage.autovacuum_vac_cost_limit,
            -1,
            -1,
            10000,
            NULL,
            NULL,
            NULL},
        /*
         * See also CheckRequiredParameterValues() if this parameter changes
         */
        {{"max_prepared_transactions",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the maximum number of simultaneously prepared transactions."),
            NULL},
            &g_instance.attr.attr_storage.max_prepared_xacts,
#ifdef PGXC
            10,
            0,
            MAX_BACKENDS,
            NULL,
            NULL,
            NULL
#else
            0,
            0,
            MAX_BACKENDS,
            NULL,
            NULL,
            NULL
#endif
        },
#ifdef LOCK_DEBUG
        {{"trace_lock_oidmin",
            PGC_SUSET,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("No description available."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &u_sess->attr.attr_storage.Trace_lock_oidmin,
            FirstNormalObjectId,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"trace_lock_table",
            PGC_SUSET,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("No description available."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &u_sess->attr.attr_storage.Trace_lock_table,
            0,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
#endif
        {{"RepOriginId",
            PGC_USERSET,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("RepOriginId."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &u_sess->attr.attr_storage.replorigin_sesssion_origin,
            0,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        /*
         * See also CheckRequiredParameterValues() if this parameter changes
         */
        {{"max_locks_per_transaction",
            PGC_POSTMASTER,
            NODE_ALL,
            LOCK_MANAGEMENT,
            gettext_noop("Sets the maximum number of locks per transaction."),
            gettext_noop("The shared lock table is sized on the assumption that "
                        "at most max_locks_per_transaction * max_connections distinct "
                        "objects will need to be locked at any one time.")},
            &g_instance.attr.attr_storage.max_locks_per_xact,
            256,
            10,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"max_pred_locks_per_transaction",
            PGC_POSTMASTER,
            NODE_ALL,
            LOCK_MANAGEMENT,
            gettext_noop("Sets the maximum number of predicate locks per transaction."),
            gettext_noop("The shared predicate lock table is sized on the assumption that "
                        "at most max_pred_locks_per_transaction * max_connections distinct "
                        "objects will need to be locked at any one time.")},
            &g_instance.attr.attr_storage.max_predicate_locks_per_xact,
            64,
            10,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"wal_keep_segments",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the number of WAL files held for standby servers."),
            NULL},
            &u_sess->attr.attr_storage.wal_keep_segments,
            16,
            2,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"checkpoint_segments",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_CHECKPOINTS,
            gettext_noop("Sets the maximum distance in log segments between automatic WAL checkpoints."),
            NULL},
            &u_sess->attr.attr_storage.CheckPointSegments,
            64,
            1,
            INT_MAX - 1,
            NULL,
            NULL,
            NULL},

        {{"checkpoint_timeout",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_CHECKPOINTS,
            gettext_noop("Sets the maximum time between automatic WAL checkpoints."),
            NULL,
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.fullCheckPointTimeout,
            900,
            30,
            3600,
            NULL,
            NULL,
            NULL},

        {{"checkpoint_warning",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_CHECKPOINTS,
            gettext_noop("Enables warnings if checkpoint segments are filled more "
                        "frequently than this."),
            gettext_noop("Writes a message to the server log if checkpoints "
                        "caused by the filling of checkpoint segment files happens more "
                        "frequently than this number of seconds. Zero turns off the warning."),
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.CheckPointWarning,
            300,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"checkpoint_flush_after",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_CHECKPOINTS,
            gettext_noop("Number of pages after which previously performed writes are flushed to disk."),
            NULL,
            GUC_UNIT_BLOCKS},
            &u_sess->attr.attr_storage.checkpoint_flush_after,
            DEFAULT_CHECKPOINT_FLUSH_AFTER,
            0,
            WRITEBACK_MAX_PENDING_FLUSHES,
            NULL,
            NULL,
            NULL},

        {{"xloginsert_locks",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Sets the number of locks used for concurrent xlog insertions."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &g_instance.attr.attr_storage.num_xloginsert_locks,
            8,
            1,
            1000,
            NULL,
            NULL,
            NULL},
        {{"walwriter_cpu_bind",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Sets the binding CPU number for the WAL writer thread."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &g_instance.attr.attr_storage.walwriter_cpu_bind,
            -1,
            -1,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"wal_file_init_num",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Sets the number of xlog segment files that WAL writer auxiliary thread "
                        "creates at one time."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &g_instance.attr.attr_storage.wal_file_init_num,
            10,
            0,
            1000000,
            NULL,
            NULL,
            NULL},

        {{"wal_file_preinit_threshold",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Threshold for pre-initializing xlogs, in percentages."),
            NULL,
            NULL},
            &u_sess->attr.attr_storage.walFilePreinitThreshold,
            100,
            1,
            100,
            NULL,
            NULL,
            NULL},

        {{"advance_xlog_file_num",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Sets the number of xlog files to be initialized in advance."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &g_instance.attr.attr_storage.advance_xlog_file_num,
            0,
            0,
            1000000,
            NULL,
            NULL,
            NULL},
        {{"wal_flush_timeout",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("set timeout when iterator table entry."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &g_instance.attr.attr_storage.wal_flush_timeout,
            2,
            0,
            90000000,
            NULL,
            NULL,
            NULL},
        {{"wal_flush_delay",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("set delay time when iterator table entry."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &g_instance.attr.attr_storage.wal_flush_delay,
            1,
            0,
            90000000,
            NULL,
            NULL,
            NULL},
        {{"checkpoint_wait_timeout",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_CHECKPOINTS,
            gettext_noop("Sets the maximum wait timeout for checkpointer to start."),
            NULL,
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.CheckPointWaitTimeOut,
            60,
            2,
            3600,
            NULL,
            NULL,
            NULL},

        {{"wal_buffers",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Sets the number of disk-page buffers in shared memory for WAL."),
            NULL,
            GUC_UNIT_XBLOCKS},
            &g_instance.attr.attr_storage.XLOGbuffers,
            2048,
            -1,
            (INT_MAX / XLOG_BLCKSZ)+1,
            check_wal_buffers,
            NULL,
            NULL},

        {{"wal_writer_delay",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("WAL writer sleep time between WAL flushes."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.WalWriterDelay,
            200,
            1,
            10000,
            NULL,
            NULL,
            NULL},
        {{"archive_interval",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_ARCHIVING,
            gettext_noop("OBS archive time interval."),
            NULL,
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.archive_interval,
            1,
            1,
            1000,
            NULL,
            NULL,
            NULL},
        /* see max_connections */
        {{"max_wal_senders",
            PGC_POSTMASTER,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the maximum number of simultaneously running WAL sender processes."),
            NULL},
            &g_instance.attr.attr_storage.max_wal_senders,
#ifdef ENABLE_MULTIPLE_NODES
            4,
#else
            16,
#endif
            0,
            1024,
            NULL,
            NULL,
            NULL},
        /* see max_connections */
        {{"max_replication_slots",
            PGC_POSTMASTER,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the maximum number of simultaneously defined replication slots."),
            NULL},
            &g_instance.attr.attr_storage.max_replication_slots,
            8,
            0,
            1024, /* XXX? */
            NULL,
            NULL,
            NULL},

        {{"max_logical_replication_workers",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION,
            gettext_noop("Maximum number of logical replication worker processes."),
            NULL},
            &g_instance.attr.attr_storage.max_logical_replication_workers,
            4,
            0,
            MAX_BACKENDS,
            NULL,
            NULL,
            NULL},

        {{"max_parallel_apply_workers_per_subscription",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION,
            gettext_noop("Maximum number of parallel apply workers per subscription."),
            NULL},
            &u_sess->attr.attr_storage.max_parallel_apply_workers_per_subscription,
            2,
            0,
            64,
            NULL,
            NULL,
            NULL},

        {{"max_sync_workers_per_subscription",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION,
            gettext_noop("Maximum number of table synchronization workers per subscription."),
            NULL},
            &u_sess->attr.attr_storage.max_sync_workers_per_subscription,
            2,
            0,
            MAX_BACKENDS,
            NULL,
            NULL,
            NULL},

        {{"recovery_time_target",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("The target redo time in seconds for recovery"),
            NULL},
            &u_sess->attr.attr_storage.target_rto,
            0,
            0,
            3600,
            NULL,
#ifndef ENABLE_MULTIPLE_NODES
            assign_dcf_flow_control_rto,
#else
            NULL,
#endif
            NULL},
        {{"time_to_target_rpo",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("The time to the target recovery point in seconds"),
            NULL},
            &u_sess->attr.attr_storage.time_to_target_rpo,
            0,
            0,
            3600,
            NULL,
#ifndef ENABLE_MULTIPLE_NODES
            assign_dcf_flow_control_rpo,
#else
            NULL,
#endif
            NULL},
        {{"hadr_recovery_time_target",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("The target redo time in seconds for recovery in disaster mode"),
            NULL},
            &u_sess->attr.attr_storage.hadr_recovery_time_target,
            0,
            0,
            3600,
            NULL,
            NULL,
            NULL},
        {{"hadr_recovery_point_target",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("The time to the target recovery point in seconds in disaster mode"),
            NULL},
            &u_sess->attr.attr_storage.hadr_recovery_point_target,
            0,
            0,
            3600,
            NULL,
            NULL,
            NULL},

        {{"wal_sender_timeout",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the maximum time to wait for WAL replication."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.wal_sender_timeout,
            6 * 1000,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"logical_sender_timeout",
            PGC_USERSET,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the maximum time to wait for logical replication."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.logical_sender_timeout,
            30 * 1000,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"ignore_standby_lsn_window",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the maximum time to wait for WAL replication."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.ignore_standby_lsn_window,
            0,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"ignore_feedback_xmin_window",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the maximum time to wait for feedback xmin."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.ignore_feedback_xmin_window,
            0,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"replication_type",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Sets the dn's HA mode."),
            NULL},
            &g_instance.attr.attr_storage.replication_type,
#ifdef ENABLE_MULTIPLE_NODES
            RT_WITH_DUMMY_STANDBY,
#else
            RT_WITH_MULTI_STANDBY,
#endif
            RT_WITH_DUMMY_STANDBY,
            RT_NUM,
            check_replication_type,
            NULL,
            NULL},

        {{"commit_delay",
            PGC_USERSET,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Sets the delay in microseconds between transaction commit and "
                        "flushing WAL to disk."),
            NULL},
            &u_sess->attr.attr_storage.CommitDelay,
            0,
            0,
            100000,
            NULL,
            NULL,
            NULL},

        {{"partition_lock_upgrade_timeout",
            PGC_USERSET,
            NODE_ALL,
            LOCK_MANAGEMENT,
            gettext_noop("Sets the timeout for partition lock upgrade, in seconds"),
            NULL},
            &u_sess->attr.attr_storage.partition_lock_upgrade_timeout,
            1800,
            -1,
            3000,
            NULL,
            NULL,
            NULL},
        {{"commit_siblings",
            PGC_USERSET,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Sets the minimum concurrent open transactions before performing "
                        "commit_delay."),
            NULL},
            &u_sess->attr.attr_storage.CommitSiblings,
            5,
            0,
            1000,
            NULL,
            NULL,
            NULL},
        {{"log_min_duration_statement",
            PGC_SUSET,
            NODE_ALL,
            LOGGING_WHEN,
            gettext_noop("Sets the minimum execution time above which "
                        "statements will be logged."),
            gettext_noop("Zero prints all queries. -1 turns this feature off."),
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.log_min_duration_statement,
            -1,
            -1,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"log_autovacuum_min_duration",
            PGC_SIGHUP,
            NODE_ALL,
            LOGGING_WHAT,
            gettext_noop("Sets the minimum execution time above which "
                        "autovacuum actions will be logged."),
            gettext_noop("Zero prints all actions. -1 turns autovacuum logging off."),
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.Log_autovacuum_min_duration,
            -1,
            -1,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"bgwriter_delay",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_BGWRITER,
            gettext_noop("Background writer sleep time between rounds."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.BgWriterDelay,
            2000,
            10,
            10000,
            NULL,
            NULL,
            NULL},

        {{"bgwriter_lru_maxpages",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_BGWRITER,
            gettext_noop("Background writer maximum number of LRU pages to flush per round."),
            NULL},
            &u_sess->attr.attr_storage.bgwriter_lru_maxpages,
            100,
            0,
            1000,
            NULL,
            NULL,
            NULL},

        {{"bgwriter_flush_after",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_BGWRITER,
            gettext_noop("Number of pages after which previously performed writes are flushed to disk."),
            NULL,
            GUC_UNIT_BLOCKS},
            &u_sess->attr.attr_storage.bgwriter_flush_after,
            DEFAULT_BGWRITER_FLUSH_AFTER,
            0,
            WRITEBACK_MAX_PENDING_FLUSHES,
            NULL,
            NULL,
            NULL},
        {{"max_index_keys",
            PGC_INTERNAL,
            NODE_ALL,
            PRESET_OPTIONS,
            gettext_noop("Shows the maximum number of index keys."),
            NULL,
            GUC_NOT_IN_SAMPLE | GUC_DISALLOW_IN_FILE},
            &u_sess->attr.attr_storage.max_index_keys,
            INDEX_MAX_KEYS,
            INDEX_MAX_KEYS,
            INDEX_MAX_KEYS,
            NULL,
            NULL,
            NULL},

        {{"max_identifier_length",
            PGC_INTERNAL,
            NODE_ALL,
            PRESET_OPTIONS,
            gettext_noop("Shows the maximum identifier length."),
            NULL,
            GUC_NOT_IN_SAMPLE | GUC_DISALLOW_IN_FILE},
            &u_sess->attr.attr_storage.max_identifier_length,
            NAMEDATALEN - 1,
            NAMEDATALEN - 1,
            NAMEDATALEN - 1,
            NULL,
            NULL,
            NULL},
        {{"block_size",
            PGC_INTERNAL,
            NODE_ALL,
            PRESET_OPTIONS,
            gettext_noop("Shows the size of a disk block."),
            NULL,
            GUC_NOT_IN_SAMPLE | GUC_DISALLOW_IN_FILE},
            &u_sess->attr.attr_storage.block_size,
            BLCKSZ,
            BLCKSZ,
            BLCKSZ,
            NULL,
            NULL,
            NULL},

        {{"segment_size",
            PGC_INTERNAL,
            NODE_ALL,
            PRESET_OPTIONS,
            gettext_noop("Shows the number of pages per disk file."),
            NULL,
            GUC_UNIT_BLOCKS | GUC_NOT_IN_SAMPLE | GUC_DISALLOW_IN_FILE},
            &u_sess->attr.attr_storage.segment_size,
            RELSEG_SIZE,
            RELSEG_SIZE,
            RELSEG_SIZE,
            NULL,
            NULL,
            NULL},

        {{"wal_block_size",
            PGC_INTERNAL,
            NODE_ALL,
            PRESET_OPTIONS,
            gettext_noop("Shows the block size in the write ahead log."),
            NULL,
            GUC_NOT_IN_SAMPLE | GUC_DISALLOW_IN_FILE},
            &u_sess->attr.attr_storage.wal_block_size,
            XLOG_BLCKSZ,
            XLOG_BLCKSZ,
            XLOG_BLCKSZ,
            NULL,
            NULL,
            NULL},

        {{"wal_segment_size",
            PGC_INTERNAL,
            NODE_ALL,
            PRESET_OPTIONS,
            gettext_noop("Shows the number of pages per write ahead log segment."),
            NULL,
            GUC_UNIT_XBLOCKS | GUC_NOT_IN_SAMPLE | GUC_DISALLOW_IN_FILE},
            &u_sess->attr.attr_storage.wal_segment_size,
            (XLOG_SEG_SIZE / XLOG_BLCKSZ),
            (XLOG_SEG_SIZE / XLOG_BLCKSZ),
            (DSS_XLOG_SEG_SIZE / XLOG_BLCKSZ),
            NULL,
            NULL,
            NULL},

        {{"autovacuum_naptime",
            PGC_SIGHUP,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Time to sleep between autovacuum runs."),
            NULL,
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.autovacuum_naptime,
            600,
            1,
            INT_MAX / 1000,
            NULL,
            NULL,
            NULL},
        {{"autoanalyze_timeout",
            PGC_SIGHUP,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Sets the timeout for auto-analyze action."),
            NULL,
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.autoanalyze_timeout,
            300,
            0,
            INT_MAX / 1000,
            NULL,
            NULL,
            NULL},
        {{"autovacuum_vacuum_threshold",
            PGC_SIGHUP,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Minimum number of tuple updates or deletes prior to vacuum."),
            NULL},
            &u_sess->attr.attr_storage.autovacuum_vac_thresh,
            50,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"autovacuum_analyze_threshold",
            PGC_SIGHUP,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Minimum number of tuple inserts, updates, or deletes prior to analyze."),
            NULL},
            &u_sess->attr.attr_storage.autovacuum_anl_thresh,
            50,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        /* see max_connections */
        {{"autovacuum_max_workers",
            PGC_POSTMASTER,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Sets the maximum number of simultaneously running autovacuum worker processes."),
            NULL},
            &g_instance.attr.attr_storage.autovacuum_max_workers,
            3,
            0,
            MAX_BACKENDS,
            check_autovacuum_max_workers,
            NULL,
            NULL},
        {{"autovacuum_max_freeze_workers",
 	        PGC_SIGHUP,
 	        NODE_ALL,
 	        AUTOVACUUM,
 	        gettext_noop("Sets the maximum number of simultaneously running autovacuum freeze processes."),
 	        NULL},
 	        &u_sess->attr.attr_storage.autovacuum_max_freeze_workers,
 	        0,
 	        0,
 	        MAX_BACKENDS,
 	        check_autovacuum_max_freeze_workers,
 	        NULL,
 	        NULL},
        /* see max_connections */
        {{"max_undo_workers",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            CLIENT_CONN_OTHER,
            gettext_noop("Sets the maximum number of simultaneously running undo worker processes."),
            NULL},
            &g_instance.attr.attr_storage.max_undo_workers,
            5,
            1,
            MAX_UNDO_WORKERS,
            NULL,
            NULL,
            NULL},
        /* This is PGC_SIGHUP to set the interval time to push cut_off_csn_num. 0 means never do cleanup */
        {{"defer_csn_cleanup_time",
            PGC_SIGHUP,
            NODE_ALL,
            DATA_NODES,
            gettext_noop("Sets the interval time to push cut off csn num."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.defer_csn_cleanup_time,
            5000,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
#ifndef ENABLE_LITE_MODE
        {{"adio_prefetch_quantity",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the IO quantity of prefetch buffers used by async dirct IO interface."),
            NULL,
            GUC_UNIT_BLOCKS},
            &u_sess->attr.attr_storage.adioPrefetchQuantity,
            4096,
            128,
            131072,
            NULL,
            NULL,
            NULL},
#endif
        {{"backwrite_quantity",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the IO quantity of backwrite buffers used by async dirct IO interface."),
            NULL,
            GUC_UNIT_BLOCKS},
            &u_sess->attr.attr_storage.backwrite_quantity,
            1024,
            128,
            131072,
            NULL,
            NULL,
            NULL},

        {{"cstore_prefetch_quantity",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the IO quantity of prefetch CUs used by async dirct IO interface for column store."),
            NULL,
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.cstore_prefetch_quantity,
            32768,
            1024,
            1048576,
            NULL,
            NULL,
            NULL},

        {{"cstore_backwrite_max_threshold",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Cu cache threshold for cstore when do insert by async dirct IO"),
            gettext_noop("Cu cache threshold for cstore when do insert by async dirct IO , default values is "
                        "2097152KB."),
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.cstore_backwrite_max_threshold,
            2097152,
            4096,
            INT_MAX / 2,
            NULL,
            NULL,
            NULL},
        {{"cstore_backwrite_quantity",
            PGC_USERSET,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Each column write threshold for cstore when do insert by async dirct IO"),
            gettext_noop("Each column write threshold for cstore when do insert by async dirct IO , default values is "
                        "8192KB."),
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.cstore_backwrite_quantity,
            8192,
            1024,
            1048576,
            NULL,
            NULL,
            NULL},

        {{"fast_extend_file_size",
            PGC_SUSET,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Set fast extend file size used by async dirct IO interface for row store."),
            NULL,
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.fast_extend_file_size,
            8192,
            1024,
            1048576,
            NULL,
            NULL,
            NULL},

        {{"gin_pending_list_limit",
            PGC_USERSET,
            NODE_ALL,
            CLIENT_CONN_STATEMENT,
            gettext_noop("Sets the maximum size of the pending list for GIN index."),
            NULL,
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.gin_pending_list_limit,
            4096,
            64,
            MAX_KILOBYTES,
            NULL,
            NULL,
            NULL},
        {{"dfs_partition_directory_length",
            PGC_USERSET,
            NODE_ALL,
            UNGROUPED,
            gettext_noop("The max length of the value partition directory."),
            NULL},
            &u_sess->attr.attr_storage.dfs_max_parsig_length,
            512,
            92,
            7999, /* 7999 is the max value of dfs.namenode.fs-limits.max-component-length in HDFS of FI */
            NULL,
            NULL,
            NULL},

        /* profile log GUC */
        {{"plog_merge_age",
            PGC_USERSET,
            NODE_ALL,
            LOGGING_WHEN,
            gettext_noop("how long to aggregate profile logs."),
            gettext_noop("0 disable logging. suggest setting value is 1000 times."),
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.plog_merge_age,
            0,
            0,
            INT_MAX,
            NULL,
            plog_merge_age_assign,
            NULL},
        {{"recovery_max_workers",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_RECOVERY,
            gettext_noop("The max number of recovery threads allowed to run in parallel."),
            gettext_noop("Zero lets the system determine this value.")},
            &g_instance.attr.attr_storage.max_recovery_parallelism,
            1,
            0,
            MOST_FAST_RECOVERY_LIMIT,
            NULL,
            NULL,
            NULL},

        {{"recovery_parallelism",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_RECOVERY,
            gettext_noop("The actual number of recovery threads running in parallel."),
            NULL},
            &g_instance.attr.attr_storage.real_recovery_parallelism,
            1,
            1,
            INT_MAX,
            NULL,
            assign_recovery_parallelism,
            NULL},
        
        {{"parallel_recovery_batch",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            RESOURCES_RECOVERY,
            gettext_noop("Set the batch that starup thread hold in parallel recovery."),
            NULL,
            0},
            &g_instance.attr.attr_storage.parallel_recovery_batch,
            1000,
            1,
            100000,
            NULL,
            NULL,
            NULL},

        {{"incremental_checkpoint_timeout",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_CHECKPOINTS,
            gettext_noop("Sets the maximum time between automatic WAL checkpoints."),
            NULL,
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.incrCheckPointTimeout,
            60,
            1,
            3600,
            NULL,
            NULL,
            NULL},

        {{"pagewriter_sleep",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_CHECKPOINTS,
            gettext_noop("PageWriter sleep time."),
            NULL,
            GUC_UNIT_MS},
            &u_sess->attr.attr_storage.pageWriterSleep,
            2000,
            0,
            3600 * 1000,
            NULL,
            NULL,
            NULL},

        {{"pagewriter_thread_num",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_CHECKPOINTS,
            gettext_noop("Sets the number of page writer threads."),
            NULL,
            0},
            &g_instance.attr.attr_storage.pagewriter_thread_num,
            4,
            1,
            16,
            NULL,
            NULL,
            NULL},
         {{"dw_file_num",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_CHECKPOINTS,
            gettext_noop("Sets the number of dw batch files."),
            NULL,
            0},
            &g_instance.attr.attr_storage.dw_file_num,
            1,
            1,
            16,
            NULL,
            NULL,
            NULL},
         {{"dw_file_size",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_CHECKPOINTS,
            gettext_noop("Sets the size of each dw batch file."),
            NULL,
            0},
            &g_instance.attr.attr_storage.dw_file_size,
            256,
            32,
            256,
            NULL,
            NULL,
            NULL},
        {{"recovery_parse_workers",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_RECOVERY,
            gettext_noop("The number of recovery threads to do xlog parse."),
            gettext_noop("Zero lets the system determine this value.")},
            &g_instance.attr.attr_storage.recovery_parse_workers,
            1,
            1,
            MAX_PARSE_WORKERS,
            NULL,
            NULL,
            NULL},
        {{"recovery_redo_workers",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_RECOVERY,
            gettext_noop("The number belonging to one parse worker to do xlog redo."),
            gettext_noop("Zero lets the system determine this value.")},
            &g_instance.attr.attr_storage.recovery_redo_workers_per_paser_worker,
            1,
            1,
            MAX_REDO_WORKERS_PER_PARSE,
            NULL,
            NULL,
            NULL},
#ifndef ENABLE_LITE_MODE        
        {{"standby_recycle_interval",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_RECOVERY,
            gettext_noop("Sets the maximum wait time to recycle."),
            NULL,
            GUC_UNIT_S},
            &g_instance.attr.attr_storage.standby_recycle_interval,
            10, /* 10s */
            0,
            3600 * 24, /* 24hour */
            NULL,
            NULL,
            NULL},
        {{"standby_max_query_time",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_RECOVERY,
            gettext_noop("Sets the maximum time allowed for query on standby."),
            NULL,
            GUC_UNIT_S},
            &g_instance.attr.attr_storage.standby_max_query_time,
            600, /* 10min */
            0,
            3600 * 24, /* 24hour */
            NULL,
            NULL,
            NULL},
        {{"base_page_saved_interval",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_RECOVERY,
            gettext_noop("Save a base page every time the page redo as many xlogs as the parameter value."),
            NULL,
            0},
            &g_instance.attr.attr_storage.base_page_saved_interval,
            400,
            5,
            2000,
            NULL,
            NULL,
            NULL},
#endif
        {{"force_promote",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL,
            gettext_noop("Enable master update min recovery point."),
            NULL,
            0},
            &g_instance.attr.attr_storage.enable_update_max_page_flush_lsn,
            0,
            0,
            1,
            NULL,
            NULL,
            NULL},

        {{"max_keep_log_seg",
            PGC_SUSET,
            NODE_ALL,
            WAL,
            gettext_noop("Sets the threshold for implementing logical replication flow control."),
            NULL},
            &g_instance.attr.attr_storage.max_keep_log_seg,
            0,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"max_size_for_xlog_prune",
            PGC_SIGHUP,
            NODE_ALL,
            WAL,
            gettext_noop("This param set by user is used for xlog to be recycled when not all are connected "
                         "and the ""param enable_xlog_prune is on."),
            NULL,
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.max_size_for_xlog_prune,
            INT_MAX,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"max_size_xlog_force_prune",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            WAL,
            gettext_noop("This param is used for xlog recycled forcely when the majority is satisfied, regardless of "
                         "whether the standby is connected or not, and whether there are residual replication slots."),
            NULL,
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.max_size_xlog_force_prune,
            0,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},

        {{"hadr_max_size_for_xlog_receiver",
             PGC_SIGHUP,
             NODE_ALL,
             WAL,
             gettext_noop(
                 "This param set by user is used for xlog to stop receiving when "
                 "the gap is larger than this param between replay xlog location and walreceiver received location."),
             NULL,
             GUC_UNIT_KB},
            &g_instance.attr.attr_storage.max_size_for_xlog_receiver,
            268435456,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},

#ifdef EXTREME_RTO_DEBUG_AB
        {{"rto_ab_pos",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_RECOVERY,
            gettext_noop("for extreme rto debug."),
            gettext_noop("for extreme rto debug")},
            &g_instance.attr.attr_storage.extreme_rto_ab_pos,
            0,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"rto_ab_type",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_RECOVERY,
            gettext_noop("for extreme rto debug."),
            gettext_noop("for extreme rto debug")},
            &g_instance.attr.attr_storage.extreme_rto_ab_type,
            0,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"rto_ab_count",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_RECOVERY,
            gettext_noop("for extreme rto debug."),
            gettext_noop("for extreme rto debug")},
            &g_instance.attr.attr_storage.extreme_rto_ab_count,
            0,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
#endif
        /* max_size_for_xlog_prune for xlog recycle size limit, max_redo_log_size for redo log limit */
        {{"max_redo_log_size",
            PGC_SIGHUP,
            NODE_ALL,
            WAL,
            gettext_noop("max redo log size."),
            NULL,
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.max_redo_log_size,
            1048576,    /* 1GB */
            163840,    /* 160MB */
            INT_MAX,
            NULL,
            NULL,
            NULL},

        /* The I/O upper limit of batch flush dirty page every second */
        {{"max_io_capacity",
            PGC_SIGHUP,
            NODE_ALL,
            WAL,
            gettext_noop("The I/O upper limit of batch flush dirty page every second."),
            NULL,
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.max_io_capacity,
            512000,    /* 500MB */
            30720,    /* 30MB */
            10485760,  /* 10 GB */
            NULL,
            NULL,
            NULL},
        {{"undo_space_limit_size",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            RESOURCES_DISK,
            gettext_noop("Undo space limit size for force recycle."),
            NULL,
            GUC_UNIT_BLOCKS},
            &u_sess->attr.attr_storage.undo_space_limit_size,
            33554432,  /* 256 GB */
            102400,   /* 800 MB */
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"undo_limit_size_per_transaction",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            RESOURCES_DISK,
            gettext_noop("Undo limit size per transaction."),
            NULL,
            GUC_UNIT_BLOCKS},
            &u_sess->attr.attr_storage.undo_limit_size_transaction,
            4194304,  /* 32 GB */
            256,      /* 2 MB */
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"undo_zone_count",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Undo zone total count."),
            NULL},
            &g_instance.attr.attr_storage.undo_zone_count,
            0,  /* default undo zone count */
            0,      /* disable undo */
            1048576,
            NULL,
            NULL,
            NULL},
        {{"keep_sync_window",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_MASTER,
            gettext_noop("The length of keep sync window."),
            NULL,
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.keep_sync_window,
            0,
            0,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"max_concurrent_autonomous_transactions",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_WORKLOAD,
            gettext_noop("Maximum number of concurrent autonomous transactions processes."),
            NULL},
            &g_instance.attr.attr_storage.max_concurrent_autonomous_transactions,
            10,
            0,
            1024,
            NULL,
            NULL,
            NULL},
        {{"gs_clean_timeout",
            PGC_SIGHUP,
            NODE_ALL,
            STATS_MONITORING,
            gettext_noop("Sets the timeout to call gs_clean."),
            gettext_noop("A value of 0 turns off the timeout."),
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.gs_clean_timeout,
            60,
            0,
            INT_MAX / 1000,
            NULL,
            NULL,
            NULL},
        {{"twophase_clean_workers",
            PGC_SIGHUP,
            NODE_DISTRIBUTE,
            RESOURCES_KERNEL,
            gettext_noop("Sets the parallel job number of gs_clean to clean prepared transactions."),
            NULL},
            &u_sess->attr.attr_storage.twophase_clean_workers,
            3,
            1,
            10,
            NULL,
            NULL,
            NULL},
        {{"gtm_option",
            PGC_POSTMASTER,
            NODE_DISTRIBUTE,
            GTM,
            gettext_noop("Set gtm option, 0 for GTM ,1 GTMLite and 2 GTMFree"),
            NULL},
            &g_instance.attr.attr_storage.gtm_option,
            GTMOPTION_GTMLITE,
            GTMOPTION_GTM,
            GTMOPTION_GTMFREE,
            NULL,
            NULL,
            NULL},
        {{"gtm_connect_retries",
            PGC_SIGHUP,
            NODE_DISTRIBUTE,
            GTM,
            gettext_noop("Sets the max retry times to connect GTM."),
            NULL},
            &u_sess->attr.attr_storage.gtm_connect_retries,
            30,
            1,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"gtm_conn_check_interval",
            PGC_SIGHUP,
            NODE_DISTRIBUTE,
            STATS_MONITORING,
            gettext_noop("Sets the interval in seconds to cancel those backends "
                        "connected to a demoted GTM."),
            gettext_noop("A value of 0 turns off the function."),
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.gtm_conn_check_interval,
            10,
            0,
            INT_MAX / 1000,
            NULL,
            NULL,
            NULL},
        {{"default_index_kind",
            PGC_USERSET,
            NODE_DISTRIBUTE,
            DEVELOPER_OPTIONS,
            gettext_noop("Sets default index kind (global or local) when creating index."),
            NULL},
            &u_sess->attr.attr_storage.default_index_kind,
            DEFAULT_INDEX_KIND_GLOBAL,
            DEFAULT_INDEX_KIND_NONE,
            DEFAULT_INDEX_KIND_GLOBAL,
            NULL,
            NULL,
            NULL},
        {{"recyclebin_retention_time",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            UNGROUPED,
            gettext_noop("Sets the maximum retention time of objects in recyclebin."),
            NULL,
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.recyclebin_retention_time,
            900,
            1,
            INT_MAX,
            NULL,
            NULL,
            NULL},
        {{"undo_retention_time",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            UNGROUPED,
            gettext_noop("Sets the maximum retention time of undo record."),
            NULL,
            GUC_UNIT_S},
            &u_sess->attr.attr_storage.undo_retention_time,
            0,
            0,
            259200,
            NULL,
            NULL,
            NULL},
        {{"pca_shared_buffers",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("Sets the number of pca shared memory buffers used by the server."),
            NULL,
            GUC_UNIT_BLOCKS},
            &g_instance.attr.attr_storage.NPcaBuffers,
            8,
            8,
            INT_MAX / 2,
            NULL,
            NULL,
            NULL},
        {{"ss_instance_id",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets the instance id."),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.instance_id,
            0,
            0,
            63,
            NULL,
            NULL,
            NULL},
        {{"ss_interconnect_channel_count",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets ss mes interconnect channel count"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.channel_count,
            16,
            1,
            32,
            NULL,
            NULL,
            NULL},
        {{"ss_work_thread_count",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets ss mes work thread count"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.work_thread_count,
            32,
            16,
            128,
            NULL,
            NULL,
            NULL},
#ifdef USE_ASSERT_CHECKING
        {{"ss_fi_packet_loss_prob",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets ss DMS fault injection: packet loss probability"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &u_sess->attr.attr_storage.dms_attr.packet_loss.fi_value,
            10,
            0,
            100,
            check_ss_fi_packet_loss_prob,
            NULL,
            NULL},
        {{"ss_fi_net_latency_ms",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets ss DMS fault injection: net latency ms"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &u_sess->attr.attr_storage.dms_attr.net_latency.fi_value,
            10,
            0,
            INT_MAX,
            check_ss_fi_net_latency_ms,
            NULL,
            NULL},
        {{"ss_fi_cpu_latency_ms",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets ss DMS fault injection: cpu latency ms"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &u_sess->attr.attr_storage.dms_attr.cpu_latency.fi_value,
            10,
            0,
            INT_MAX,
            check_ss_fi_cpu_latency_ms,
            NULL,
            NULL},
        {{"ss_fi_process_fault_prob",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets ss DMS fault injection: process fault prob"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &u_sess->attr.attr_storage.dms_attr.process_fault.fi_value,
            10,
            0,
            100,
            check_ss_fi_process_fault_prob,
            NULL,
            NULL},
        {{"ss_fi_custom_fault_param",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets ss DMS fault injection: custom fault param"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &u_sess->attr.attr_storage.dms_attr.custom_fault.fi_value,
            3000,
            0,
            INT_MAX,
            check_ss_fi_custom_fault_param,
            NULL,
            NULL},
#endif
        {{"ss_recv_msg_pool_size",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets the ss receive message pool size (KB)"),
            NULL,
            GUC_SUPERUSER_ONLY | GUC_UNIT_KB},
            &g_instance.attr.attr_storage.dms_attr.recv_msg_pool_size,
            64 * 1024,
            32 * 1024,
            1024 * 1024,
            NULL,
            NULL,
            NULL},
        {{"ss_scrlock_server_port",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets the scrlock server listens on"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.scrlock_server_port,
            8000,
            1024,
            65535,
            NULL,
            NULL,
            NULL},
        {{"ss_scrlock_worker_count",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets the scrlock background thread count"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.scrlock_worker_count,
            2,
            2,
            16,
            NULL,
            NULL,
            NULL},
        {{"ss_log_level",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets the ss log level"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.sslog_level,
            7,
            0,
            887,
            NULL,
            assign_ss_log_level,
            NULL},
        {{"ss_log_backup_file_count",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets the ss log backup file count"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.sslog_backup_file_count,
            10,
            0,
            1024,
            NULL,
            assign_ss_log_backup_file_count,
            NULL},
        {{"ss_log_max_file_size",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets the ss log max file size (KB)"),
            NULL,
            GUC_SUPERUSER_ONLY | GUC_UNIT_KB},
            &g_instance.attr.attr_storage.dms_attr.sslog_max_file_size,
            10 * 1024,
            1 * 1024,
            4 * 1024 *1024,
            NULL,
            assign_ss_log_max_file_size,
            NULL},
        {{"ss_parallel_thread_count",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets ss reform parallel thread count"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.parallel_thread_num,
            16,
            0,
            64,
            NULL,
            NULL,
            NULL},
        {{"ss_ondemand_recovery_mem_size",
            PGC_POSTMASTER,
            NODE_ALL,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets the number of on-demand recovery memory buffers."),
            NULL,
            GUC_SUPERUSER_ONLY | GUC_UNIT_KB},
            &g_instance.attr.attr_storage.dms_attr.ondemand_recovery_mem_size,
            4194304,
            1048576,
            104857600,
            NULL,
            NULL,
            NULL},
        {{"ss_init_clog_size",
            PGC_POSTMASTER,
            NODE_ALL,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets the max clog size scanned when initializing recovery clog/csnlog dump."),
            NULL,
            GUC_SUPERUSER_ONLY | GUC_UNIT_KB},
            &g_instance.attr.attr_storage.dms_attr.init_clog_size,
            0,
            0,
            1024 * 1024,
            NULL,
            NULL,
            NULL},
        {{"ss_txnstatus_cache_size",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Number of entries in txnstatus_cache"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.txnstatus_cache_size,
            131072,
            0,
            524288,
            check_ss_txnstatus_cache_size,
            NULL,
            NULL},
        {{"parallel_recovery_timeout",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            RESOURCES_RECOVERY,
            gettext_noop("parallel recovery timeout."),
            NULL,
            GUC_UNIT_MS},
            &g_instance.attr.attr_storage.parallel_recovery_timeout,
            300,
            1,
            1000,
            NULL,
            NULL,
            NULL},
        {{"uwal_rpc_flowcontrol_value", 
            PGC_POSTMASTER, 
            NODE_SINGLENODE, 
            UWAL, 
            gettext_noop("RPC traffic limit per second(MB/s)"), 
            NULL},
            &g_instance.attr.attr_storage.uwal_rpc_flowcontrol_value,
            128,
            8,
            2048,
            NULL,
            NULL,
            NULL},
        {{"uwal_truncate_interval", 
            PGC_POSTMASTER, 
            NODE_SINGLENODE, 
            UWAL, 
            gettext_noop("Interval(s) for moving xlog files"), 
            NULL},
            &g_instance.attr.attr_storage.uwal_truncate_interval,
            60,
            0,
            7200,
            NULL,
            NULL,
            NULL},
        {{"max_notify_queue_pages",
            PGC_POSTMASTER,
            NODE_ALL,
            RESOURCES_DISK,
            gettext_noop("Sets the maximum number of allocated pages for NOTIFY / LISTEN queue."),
            NULL,
            },
            &g_instance.attr.attr_storage.maxNotifyQueuePages,
            1048576,
            64,
            INT_MAX,
            NULL,
            NULL,
            NULL},
#ifdef ENABLE_HTAP
        {{"htap_wait_xlog_lsn_timeout",
            PGC_POSTMASTER,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Sets the timeout for standby to wait xlog redo to latest lsn."),
            NULL,
            GUC_UNIT_S},
            &g_instance.attr.attr_storage.htap_wait_xlog_lsn_timeout,
            60,
            0,
            INT_MAX / 1000,
            NULL,
            NULL,
            NULL},
#endif
#ifndef ENABLE_LITE_MODE
        {{"adio_buffer_align_size",
            PGC_POSTMASTER,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("Buffer aligned size for adio, should set to the page size of file system."),
            NULL},
            &g_instance.attr.attr_storage.adioBufferAlignSize,
            BLCKSZ,
            512,
            BLCKSZ,
            NULL,
            NULL,
            NULL},
        {{"adio_reader_thread_num",
            PGC_POSTMASTER,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("Buffer aligned size for adio, should set to the page size of file system."),
            NULL},
            &g_instance.attr.attr_storage.adioReaderThreadNum,
            2,
            1,
            10,
            NULL,
            NULL,
            NULL},
        {{"adio_writer_thread_num",
            PGC_POSTMASTER,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("Buffer aligned size for adio, should set to the page size of file system."),
            NULL},
            &g_instance.attr.attr_storage.adioWriterThreadNum,
            2,
            1,
            10,
            NULL,
            NULL,
            NULL},
#endif
        /* End-of-list marker */
        {{NULL,
            (GucContext)0,
            (GucNodeType)0,
            (config_group)0,
            NULL,
            NULL},
            NULL,
            0,
            0,
            0,
            NULL,
            NULL,
            NULL}
    };

    Size bytes = sizeof(localConfigureNamesInt);
    KNL_UTILS_GUC_FIELD(&u_sess->utils_cxt, ConfigureNamesInt)[GUC_ATTR_STORAGE] =
        (struct config_int*)MemoryContextAlloc(SESS_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_CBB), bytes);
    errno_t rc = memcpy_s(KNL_UTILS_GUC_FIELD(&u_sess->utils_cxt, ConfigureNamesInt)[GUC_ATTR_STORAGE], bytes, localConfigureNamesInt, bytes);
    securec_check_ss(rc, "\0", "\0");
}

static void InitStorageConfigureNamesReal()
{
    struct config_real localConfigureNamesReal[] = {
        {{"bgwriter_lru_multiplier",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_BGWRITER,
            gettext_noop("Multiple of the average buffer usage to free per round."),
            NULL},
            &u_sess->attr.attr_storage.bgwriter_lru_multiplier,
            2.0,
            0.0,
            10.0,
            NULL,
            NULL,
            NULL},

        {{"standby_shared_buffers_fraction",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_MEM,
            gettext_noop("The max fraction of shared_buffers usage to standby."),
            NULL},
            &u_sess->attr.attr_storage.shared_buffers_fraction,
            0.3,
            0.1,
            1.0,
            NULL,
            NULL,
            NULL},
        {{"autovacuum_vacuum_scale_factor",
            PGC_SIGHUP,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Number of tuple updates or deletes prior to vacuum as a fraction of reltuples."),
            NULL},
            &u_sess->attr.attr_storage.autovacuum_vac_scale,
            0.2,
            0.0,
            100.0,
            NULL,
            NULL,
            NULL},
        {{"autovacuum_analyze_scale_factor",
            PGC_SIGHUP,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop(
                "Number of tuple inserts, updates, or deletes prior to analyze as a fraction of reltuples."),
            NULL},
            &u_sess->attr.attr_storage.autovacuum_anl_scale,
            0.1,
            0.0,
            100.0,
            NULL,
            NULL,
            NULL},
        {{"candidate_buf_percent_target",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_KERNEL,
            gettext_noop(
                "Sets the candidate buffers percent."),
            NULL},
            &u_sess->attr.attr_storage.candidate_buf_percent_target,
            0.3,
            0.1,
            0.85,
            NULL,
            NULL,
            NULL},
        {{"dirty_page_percent_max",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_KERNEL,
            gettext_noop(
                "Sets the dirty buffers percent."),
            NULL},
            &u_sess->attr.attr_storage.dirty_page_percent_max,
            0.9,
            0.1,
            1,
            NULL,
            NULL,
            NULL},
        {{"checkpoint_completion_target",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_CHECKPOINTS,
            gettext_noop(
                "Time spent flushing dirty buffers during checkpoint, as fraction of checkpoint interval."),
            NULL},
            &u_sess->attr.attr_storage.CheckPointCompletionTarget,
            0.5,
            0.0,
            1.0,
            NULL,
            NULL,
            NULL},
#ifndef ENABLE_LITE_MODE
        {{"standby_force_recycle_ratio",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_RECOVERY,
            gettext_noop("Sets the ratio that triggers forced recycling in extreme-rto standby read."),
            NULL},
            &g_instance.attr.attr_storage.standby_force_recycle_ratio,
            0.8,
            0.0,
            1.0,
            NULL,
            NULL,
            NULL},
#endif            
        {{"bypass_dram",
            PGC_SIGHUP,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("bypass_dram."),
            NULL},
            &g_instance.attr.attr_storage.nvm_attr.bypassDram,
            0.01,
            0.0,
            1.0,
            NULL,
            NULL,
            NULL},
        {{"bypass_nvm",
            PGC_SIGHUP,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("bypass_nvm."),
            NULL},
            &g_instance.attr.attr_storage.nvm_attr.bypassNvm,
            0.5,
            0.0,
            1.0,
            NULL,
            NULL,
            NULL},

        /* End-of-list marker */
        {{NULL,
            (GucContext)0,
            (GucNodeType)0,
            (config_group)0,
            NULL,
            NULL},
            NULL,
            0.0,
            0.0,
            0.0,
            NULL,
            NULL,
            NULL}
    };

    Size bytes = sizeof(localConfigureNamesReal);
    KNL_UTILS_GUC_FIELD(&u_sess->utils_cxt, ConfigureNamesReal)[GUC_ATTR_STORAGE] =
        (struct config_real*)MemoryContextAlloc(SESS_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_CBB), bytes);
    errno_t rc = memcpy_s(KNL_UTILS_GUC_FIELD(&u_sess->utils_cxt, ConfigureNamesReal)[GUC_ATTR_STORAGE], bytes,
        localConfigureNamesReal, bytes);
    securec_check_ss(rc, "\0", "\0");
}

static void InitStorageConfigureNamesInt64()
{
    struct config_int64 localConfigureNamesInt64[] = {
        {{"version_retention_age",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_MASTER,
            gettext_noop("Retention age of tuple versions for MVCC-based timecapsule."),
            NULL},
            &u_sess->attr.attr_storage.version_retention_age,
            INT64CONST(0),
            INT64CONST(0),
            INT64CONST(0x7FFFFFFFFFFFFFF),
            NULL,
            NULL,
            NULL},
        {{"vacuum_freeze_min_age",
            PGC_USERSET,
            NODE_ALL,
            CLIENT_CONN_STATEMENT,
            gettext_noop("Minimum age at which VACUUM should freeze a table row."),
            NULL},
            &u_sess->attr.attr_storage.vacuum_freeze_min_age,
            INT64CONST(2000000000),
            INT64CONST(0),
            INT64CONST(0x7FFFFFFFFFFFFFF),
            NULL,
            NULL,
            NULL},
        {{"vacuum_freeze_table_age",
            PGC_USERSET,
            NODE_ALL,
            CLIENT_CONN_STATEMENT,
            gettext_noop("Age at which VACUUM should scan whole table to freeze tuples."),
            NULL},
            &u_sess->attr.attr_storage.vacuum_freeze_table_age,
            INT64CONST(4000000000),
            INT64CONST(0),
            INT64CONST(0x7FFFFFFFFFFFFFF),
            NULL,
            NULL,
            NULL},

        {{"vacuum_defer_cleanup_age",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_MASTER,
            gettext_noop("Number of transactions by which VACUUM and HOT cleanup should be deferred, if any."),
            NULL},
            &u_sess->attr.attr_storage.vacuum_defer_cleanup_age,
            INT64CONST(0),
            INT64CONST(0),
            INT64CONST(1000000),
            NULL,
            NULL,
            NULL},
        /* see varsup.c for why this is PGC_POSTMASTER not PGC_SIGHUP */
        {{"autovacuum_freeze_max_age",
            PGC_POSTMASTER,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Age at which to autovacuum a table."),
            NULL},
            &g_instance.attr.attr_storage.autovacuum_freeze_max_age,
            /* see pg_resetxlog if you change the upper-limit value */
            INT64CONST(4000000000),
            INT64CONST(100000),
            INT64CONST(0x7FFFFFFFFFFFFFF),
            NULL,
            NULL,
            NULL},
        {{"walwriter_sleep_threshold",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Number of idle xlog flushes before xlog flusher goes to sleep."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &g_instance.attr.attr_storage.walwriter_sleep_threshold,
            INT64CONST(500),
            INT64CONST(1),
            INT64CONST(50000),
            NULL,
            NULL,
            NULL},
        {{"xlog_file_size",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            WAL,
            gettext_noop("share storage xlog file size"),
            NULL,
            GUC_NOT_IN_SAMPLE | GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.xlog_file_size,
            INT64CONST(0x8000000000),  // 512*1024*1024*1024
            INT64CONST(128 * 1024 * 1024),
            INT64CONST(0x7FFFFFFFFFFFFFF),
            NULL,
            NULL,
            NULL},
#ifndef ENABLE_LITE_MODE            
        {{"max_standby_base_page_size",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_RECOVERY,
            gettext_noop("Sets the max size of base page files on standby"),
            NULL,
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.max_standby_base_page_size,
            268435456,  /* 256GB */
            1048576,  /* 1GB */
            562949953421311,
            NULL,
            NULL,
            NULL},
        {{"max_standby_lsn_info_size",
            PGC_SIGHUP,
            NODE_ALL,
            RESOURCES_RECOVERY,
            gettext_noop("Sets the max size of lsn info files on standby"),
            NULL,
            GUC_UNIT_KB},
            &u_sess->attr.attr_storage.max_standby_lsn_info_size,
            268435456,  /* 256GB */
            1048576,  /* 1GB */
            562949953421311,
            NULL,
            NULL,
            NULL},
#endif
        {{"uwal_disk_size", 
            PGC_POSTMASTER, 
            NODE_SINGLENODE, 
            UWAL, 
            gettext_noop("Disk size(Byte) used by uwal, align 2MB"), 
            NULL},
            &g_instance.attr.attr_storage.uwal_disk_size,
            8589934592,
            8589934592,        /* 8GB */
            4398046511104,   /* 4TB */
            NULL,
            NULL,
            NULL},
        /* End-of-list marker */
        {{NULL,
            (GucContext)0,
            (GucNodeType)0,
            (config_group)0,
            NULL,
            NULL},
            NULL,
            0,
            0,
            0,
            NULL,
            NULL,
            NULL}
    };

    Size bytes = sizeof(localConfigureNamesInt64);
    KNL_UTILS_GUC_FIELD(&u_sess->utils_cxt, ConfigureNamesInt64)[GUC_ATTR_STORAGE] =
        (struct config_int64*)MemoryContextAlloc(SESS_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_CBB), bytes);
    errno_t rc = memcpy_s(KNL_UTILS_GUC_FIELD(&u_sess->utils_cxt, ConfigureNamesInt64)[GUC_ATTR_STORAGE], bytes,
        localConfigureNamesInt64, bytes);
    securec_check_ss(rc, "\0", "\0");
}

static void InitStorageConfigureNamesString()
{
    struct config_string localConfigureNamesString[] = {
        {{"archive_command",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_ARCHIVING,
            gettext_noop("Sets the shell command that will be called to archive a WAL file."),
            NULL},
            &u_sess->attr.attr_storage.XLogArchiveCommand,
            "%p %f",
            check_xlog_archive_command,
            NULL,
            show_archive_command},
        {{"transaction_isolation",
            PGC_USERSET,
            NODE_ALL,
            CLIENT_CONN_STATEMENT,
            gettext_noop("Sets the current transaction's isolation level."),
            NULL,
            GUC_NO_RESET | GUC_NO_RESET_ALL | GUC_NOT_IN_SAMPLE | GUC_DISALLOW_IN_FILE},
            &u_sess->attr.attr_storage.XactIsoLevel_string,
            "default",
            check_XactIsoLevel,
            assign_XactIsoLevel,
            show_XactIsoLevel},

        {{"archive_dest",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_ARCHIVING,
            gettext_noop("Sets the path that will be used to archive a WAL file."),
            NULL},
            &u_sess->attr.attr_storage.XLogArchiveDest,
            "",
            check_xlog_archive_dest,
            NULL,
            NULL},

        {{"nvm_file_path",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            DEVELOPER_OPTIONS,
            gettext_noop("Sets file path of nvm."),
            NULL},
            &g_instance.attr.attr_storage.nvm_attr.nvm_file_path,
            "",
            check_nvm_path,
            NULL,
            NULL},

#ifndef ENABLE_MULTIPLE_NODES
        {{"dcf_config",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets config string of DCF group."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_config,
            "",
            NULL,
            NULL,
            NULL},

        {{"dcf_data_path",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets data path of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_data_path,
            "",
            NULL,
            NULL,
            NULL},

        {{"dcf_log_path",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets log path of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_log_path,
            "",
            NULL,
            NULL,
            NULL},

        {{"dcf_log_level",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the log level of local DCF node."),
            NULL},
            &u_sess->attr.attr_storage.dcf_attr.dcf_log_level,
            "RUN_ERR|RUN_WAR|DEBUG_ERR|OPER|RUN_INF|PROFILE",
            NULL,
            assign_dcf_log_level,
            NULL},

        {{"dcf_majority_groups",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the majority groups of local DCF node."),
            NULL},
            &u_sess->attr.attr_storage.dcf_attr.dcf_majority_groups,
            "",
            NULL,
            assign_dcf_majority_groups,
            NULL},
#endif

        {{"default_tablespace",
            PGC_USERSET,
            NODE_ALL,
            CLIENT_CONN_STATEMENT,
            gettext_noop("Sets the default tablespace to create tables and indexes in."),
            gettext_noop("An empty string selects the database's default tablespace."),
            GUC_IS_NAME},
            &u_sess->attr.attr_storage.default_tablespace,
            "",
            check_default_tablespace,
            NULL,
            NULL},

        {{"temp_tablespaces",
            PGC_USERSET,
            NODE_ALL,
            CLIENT_CONN_STATEMENT,
            gettext_noop("Sets the tablespace(s) to use for temporary tables and sort files."),
            NULL,
            GUC_LIST_INPUT | GUC_LIST_QUOTE},
            &u_sess->attr.attr_storage.temp_tablespaces,
            "",
            check_temp_tablespaces,
            assign_temp_tablespaces,
            NULL},
        {{"synchronous_standby_names",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_MASTER,
            gettext_noop("List of names of potential synchronous standbys."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.SyncRepStandbyNames,
            "*",
            check_synchronous_standby_names,
            assign_synchronous_standby_names,
            NULL},
#ifndef ENABLE_MULTIPLE_NODES
        /* availablezone of current instance, currently, it is only used in cascade standby */
        {{"available_zone",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            AUDIT_OPTIONS,
            gettext_noop("Sets the available zone of current instance."),
            gettext_noop("The available zone is only used in cascade standby scenes"),
            GUC_SUPERUSER_ONLY | GUC_IS_NAME},
            &g_instance.attr.attr_storage.available_zone,
            "",
            NULL,
            NULL,
            NULL},
#endif
        /* Get the ReplConnInfo1 from postgresql.conf and assign to ReplConnArray1. */
        {{"replconninfo1",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the replconninfo1 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.ReplConnInfoArr[1],
            "",
            check_replconninfo,
            assign_replconninfo1,
            NULL},

        /* Get the ReplConnInfo2 from postgresql.conf and assign to ReplConnArray2. */
        {{"replconninfo2",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the replconninfo2 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.ReplConnInfoArr[2],
            "",
            check_replconninfo,
            assign_replconninfo2,
            NULL},
        /* Get the ReplConnInfo3 from postgresql.conf and assign to ReplConnArray3. */
        {{"replconninfo3",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the replconninfo3 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.ReplConnInfoArr[3],
            "",
            check_replconninfo,
            assign_replconninfo3,
            NULL},
        /* Get the ReplConnInfo4 from postgresql.conf and assign to ReplConnArray4. */
        {{"replconninfo4",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the replconninfo4 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.ReplConnInfoArr[4],
            "",
            check_replconninfo,
            assign_replconninfo4,
            NULL},
        /* Get the ReplConnInfo5 from postgresql.conf and assign to ReplConnArray5. */
        {{"replconninfo5",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the replconninfo5 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.ReplConnInfoArr[5],
            "",
            check_replconninfo,
            assign_replconninfo5,
            NULL},
        /* Get the ReplConnInfo6 from postgresql.conf and assign to ReplConnArray6. */
        {{"replconninfo6",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the replconninfo6 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.ReplConnInfoArr[6],
            "",
            check_replconninfo,
            assign_replconninfo6,
            NULL},
        /* Get the ReplConnInfo7 from postgresql.conf and assign to ReplConnArray7. */
        {{"replconninfo7",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the replconninfo7 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.ReplConnInfoArr[7],
            "",
            check_replconninfo,
            assign_replconninfo7,
            NULL},
        /* Get the ReplConnInfo8 from postgresql.conf and assign to ReplConnArray8. */
        {{"replconninfo8",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_SENDING,
            gettext_noop("Sets the replconninfo8 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.ReplConnInfoArr[8],
            "",
            check_replconninfo,
            assign_replconninfo8,
            NULL},
        {{"primary_slotname",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_STANDBY,
            gettext_noop("Set the primary slot name."),
            NULL,
            GUC_NO_RESET_ALL | GUC_IS_NAME},
            &u_sess->attr.attr_storage.PrimarySlotName,
            NULL,
            NULL,
            NULL,
            NULL},
        {{"repl_uuid",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION,
            gettext_noop("Set uuid value used for replication authentification."),
            gettext_noop("Accecpt alphanumeric character, case insensitive."),
            GUC_NOT_IN_SAMPLE | GUC_SUPERUSER_ONLY},
            &u_sess->attr.attr_storage.repl_uuid,
            "",
            check_repl_uuid,
            NULL,
            NULL},
        /* control for logging backend modules */
        {{"logging_module",
            PGC_USERSET,
            NODE_ALL,
            LOGGING_WHAT,
            gettext_noop("enable/disable module logging."),
            NULL,
            GUC_NOT_IN_SAMPLE},
            &u_sess->attr.attr_storage.logging_module,
            "off(ALL)",
            logging_module_check,
            logging_module_guc_assign,
            logging_module_guc_show},
        {{"inplace_upgrade_next_system_object_oids",
            PGC_SUSET,
            NODE_ALL,
            UPGRADE_OPTIONS,
            gettext_noop("Sets oids for the system object to be added next during inplace upgrade."),
            NULL,
            GUC_NOT_IN_SAMPLE | GUC_NO_SHOW_ALL | GUC_NO_RESET_ALL | GUC_SUPERUSER_ONLY | GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.Inplace_upgrade_next_system_object_oids,
            NULL,
            check_inplace_upgrade_next_oids,
            NULL,
            NULL},
        {{"num_internal_lock_partitions",
            PGC_POSTMASTER,
            NODE_ALL,
            LOCK_MANAGEMENT,
            gettext_noop("num of internal lwlock partitions."),
            NULL,
            GUC_LIST_INPUT | GUC_LIST_QUOTE | GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.num_internal_lock_partitions_str,
            "CLOG_PART=256,CSNLOG_PART=512,LOG2_LOCKTABLE_PART=4,TWOPHASE_PART=1,FASTPATH_PART=20",
            NULL,
            NULL,
            NULL},
        {{"num_slru_buffers",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            LOCK_MANAGEMENT,
            gettext_noop("num of simple lru buffers."),
            NULL,
            GUC_LIST_INPUT | GUC_LIST_QUOTE | GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.num_slru_buffers_str,
            "MXACT_OFFSET=16,MXACT_MEMBER=16",
            NULL,
            NULL,
            NULL},
        /* Get the cross_cluster_ReplConnInfo1 from postgresql.conf and assign to cross_cluster_ReplConnArray1. */
        {{"cross_cluster_replconninfo1",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_SENDING,
            gettext_noop("Sets the cross_cluster_replconninfo1 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[1],
            "",
            check_replconninfo,
            assign_cross_cluster_replconninfo1,
            NULL},
        /* Get the cross_cluster_ReplConnInfo2 from postgresql.conf and assign to cross_cluster_ReplConnArray2. */
        {{"cross_cluster_replconninfo2",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_SENDING,
            gettext_noop("Sets the cross_cluster_replconninfo2 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[2],
            "",
            check_replconninfo,
            assign_cross_cluster_replconninfo2,
            NULL},
        /* Get the cross_cluster_ReplConnInfo3 from postgresql.conf and assign to cross_cluster_ReplConnArray3. */
        {{"cross_cluster_replconninfo3",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_SENDING,
            gettext_noop("Sets the cross_cluster_replconninfo3 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[3],
            "",
            check_replconninfo,
            assign_cross_cluster_replconninfo3,
            NULL},
        /* Get the cross_cluster_ReplConnInfo4 from postgresql.conf and assign to cross_cluster_ReplConnArray4. */
        {{"cross_cluster_replconninfo4",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_SENDING,
            gettext_noop("Sets the cross_cluster_replconninfo4 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[4],
            "",
            check_replconninfo,
            assign_cross_cluster_replconninfo4,
            NULL},
        /* Get the cross_cluster_ReplConnInfo5 from postgresql.conf and assign to cross_cluster_ReplConnArray5. */
        {{"cross_cluster_replconninfo5",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_SENDING,
            gettext_noop("Sets the cross_cluster_replconninfo5 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[5],
            "",
            check_replconninfo,
            assign_cross_cluster_replconninfo5,
            NULL},
        /* Get the cross_cluster_ReplConnInfo6 from postgresql.conf and assign to cross_cluster_ReplConnArray6. */
        {{"cross_cluster_replconninfo6",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_SENDING,
            gettext_noop("Sets the cross_cluster_replconninfo6 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[6],
            "",
            check_replconninfo,
            assign_cross_cluster_replconninfo6,
            NULL},
        /* Get the cross_cluster_ReplConnInfo7 from postgresql.conf and assign to cross_cluster_ReplConnArray7. */
        {{"cross_cluster_replconninfo7",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_SENDING,
            gettext_noop("Sets the cross_cluster_replconninfo7 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[7],
            "",
            check_replconninfo,
            assign_cross_cluster_replconninfo7,
            NULL},

        /* Get the cross_cluster_ReplConnInfo8 from postgresql.conf and assign to cross_cluster_ReplConnArray8. */
        {{
            "cross_cluster_replconninfo8",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_SENDING,
            gettext_noop("Sets the cross_cluster_replconninfo8 of the HA to listen and authenticate."),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[8],
            "",
            check_replconninfo,
            assign_cross_cluster_replconninfo8,
            NULL},

        {{"xlog_file_path",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            WAL,
            gettext_noop("use only one xlog file, the path of it"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.xlog_file_path,
            NULL,
            NULL,
            NULL,
            NULL},
        {{"hadr_super_user_record_path",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION_SENDING,
            gettext_noop("Sets the secure file path for initial user."),
            NULL},
            &u_sess->attr.attr_storage.hadr_super_user_record_path,
            "",
            NULL,
            NULL,
            NULL},
        {{"xlog_lock_file_path",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            WAL,
            gettext_noop("used to control write to xlog_file_path"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.xlog_lock_file_path,
            NULL,
            NULL,
            NULL,
            NULL},
        {{"redo_bind_cpu_attr",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("bind redo worker threads to specified cpus"),
            NULL,
            GUC_LIST_INPUT | GUC_LIST_QUOTE | GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.redo_bind_cpu_attr,
            "nobind",
            NULL,
            NULL,
            NULL},
        {{"logical_decode_options_default",
            PGC_SIGHUP,
            NODE_ALL,
            UNGROUPED,
            gettext_noop("default setting for unspecified options in startup logical decode."),
            gettext_noop("supported options include parallel-decode-num, parallel-queue-size, max-txn-in-memory and "
                "max-reorderbuffer-in-memory. parallel-decode-num is the parallism degree of logical decode. Its "
                "value range is [1, 20] and default is 1. parallel-queue-size is the size of queues used to exchange "
                "data between two decode threads. Its value must be power of two, range is [2, 1024] and default is "
                "128. max-txn-in-memory and max-reorderbuffer-in-memory are the maximum used to keep transactions' "
                "decode intermediate result in memory. max-txn-in-memory is for a single transaction while "
                "max-reorderbuffer-in-memory is the sum for all concurrent transactions. max-txn-in-memory's value "
                "range is [0, 100], unit is MB and default is 0. max-reorderbuffer-in-memory's value range "
                "is [0, 100], unit is GB and default is 0. Here 0 means no memory control will be performed."),
            GUC_LIST_INPUT | GUC_LIST_QUOTE},
            &u_sess->attr.attr_storage.logical_decode_options_default_str,
            "",
            check_logical_decode_options_default,
            assign_logical_decode_options_default,
            NULL},
        {{"ss_dss_data_vg_name",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("the data vg name of DSS node."),
            NULL},
            &g_instance.attr.attr_storage.dss_attr.ss_dss_data_vg_name,
            "",
            check_ss_dss_vg_name,
            NULL,
            NULL},
        {{"ss_dss_xlog_vg_name",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("the xlog vg name of DSS node."),
            NULL},
            &g_instance.attr.attr_storage.dss_attr.ss_dss_xlog_vg_name,
            "",
            check_ss_dss_vg_name,
            NULL,
            NULL},
        {{"ss_dss_conn_path",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets the socket file path of DSS node."),
            NULL},
            &g_instance.attr.attr_storage.dss_attr.ss_dss_conn_path,
            "UDS:/tmp/.dss_unix_d_socket",
            check_ss_dss_conn_path,
            NULL,
            NULL},
        {{"ss_interconnect_url",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets the url to connect to ss."),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.interconnect_url,
            "0:127.0.0.1:1611",
            check_ss_interconnect_url,
            NULL,
            NULL},
        {{"ss_interconnect_type",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets the type of connect to ss, range: TCP, RDMA, UBC."),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.interconnect_type,
            "TCP",
            check_ss_interconnect_type,
            NULL,
            NULL},
        {{"ss_shm_ub_comm_cpu_bind",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Per-queue CPU affinity for SHM ub_comm when interconnect is SHM. "
                "9 slots (one per MES priority 0-7 plus prio6 mirror). "
                "Format: [id,id,...] or [lo~hi]; -1 per slot means no bind."),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.ss_shm_ub_comm_cpu_bind,
            "",
            check_ss_shm_ub_comm_cpu_bind,
            NULL,
            NULL},
        {{"ss_rdma_work_config",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets config with digit number: A B."),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.rdma_work_config,
            "",
            check_ss_rdma_work_config,
            NULL,
            NULL},
        {{"ss_ock_log_path",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets config with string file path."),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.ock_log_path,
            "",
            check_ss_ock_log_path,
            NULL,
            NULL},
        {{"ss_scrlock_worker_bind_core",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets config of scrlock worker threads with digit number: A B."),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.scrlock_worker_bind_core_config,
            "",
            check_ss_rdma_work_config,
            NULL,
            NULL},
        {{"ss_scrlock_server_bind_core",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets config of scrlock server threads with digit number: A B."),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.scrlock_server_bind_core_config,
            "",
            check_ss_rdma_work_config,
            NULL,
            NULL},
        {{"ss_work_thread_pool_attr",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets the attr to work threadpool"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.dms_attr.work_thread_pool_attr,
            "",
            check_ss_work_thread_pool_attr,
            NULL,
            NULL},
#ifdef USE_ASSERT_CHECKING
        {{"ss_fi_packet_loss_entries",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets ss DMS fault injection: packet loss entries"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &u_sess->attr.attr_storage.dms_attr.packet_loss.fi_entries,
            "",
            check_ss_fi_packet_loss_entries,
            NULL,
            NULL},
        {{"ss_fi_net_latency_entries",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets ss DMS fault injection: net latency entries"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &u_sess->attr.attr_storage.dms_attr.net_latency.fi_entries,
            "",
            check_ss_fi_net_latency_entries,
            NULL,
            NULL},
        {{"ss_fi_cpu_latency_entries",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets ss DMS fault injection: cpu latency entries"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &u_sess->attr.attr_storage.dms_attr.cpu_latency.fi_entries,
            "",
            check_ss_fi_cpu_latency_entries,
            NULL,
            NULL},
        {{"ss_fi_process_fault_entries",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets ss DMS fault injection: process fault entries"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &u_sess->attr.attr_storage.dms_attr.process_fault.fi_entries,
            "",
            check_ss_fi_process_fault_entries,
            NULL,
            NULL},
        {{"ss_fi_custom_fault_entries",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            SHARED_STORAGE_OPTIONS,
            gettext_noop("Sets ss DMS fault injection: custom fault entries"),
            NULL,
            GUC_SUPERUSER_ONLY},
            &u_sess->attr.attr_storage.dms_attr.custom_fault.fi_entries,
            "",
            check_ss_fi_custom_fault_entries,
            NULL,
            NULL},
#endif
        {{"uwal_devices_path",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            UWAL,
            gettext_noop("Sets file path of uwal."),
            NULL},
            &g_instance.attr.attr_storage.uwal_devices_path,
            "",
            check_uwal_devices_path,
            NULL,
            NULL},
        {{"uwal_config",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            UWAL,
            gettext_noop("Sets config string for uwal."),
            NULL},
            &g_instance.attr.attr_storage.uwal_config,
            "",
            NULL,
            NULL,
            NULL},
        {{"uwal_log_path",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            UWAL,
            gettext_noop("Sets uwal log path of uwal."),
            NULL},
            &g_instance.attr.attr_storage.uwal_log_path,
            "",
            check_uwal_log_path,
            NULL,
            NULL},
        {{"ubs_mem_path",
            PGC_POSTMASTER,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("Sets file path of libubsm_sdk.so."),
            NULL},
            &g_instance.attr.attr_storage.ubs_mem_path,
            "libubsm_sdk.so",
            NULL,
            NULL,
            NULL},
        {{"uadk_path",
            PGC_POSTMASTER,
            NODE_ALL,
            DEVELOPER_OPTIONS,
            gettext_noop("Sets file path of libwd_dae.so."),
            NULL},
            &g_instance.attr.attr_storage.uadk_path,
            "libwd_dae.so",
            NULL,
            NULL,
            NULL},
        {{"ivfflat_npubind_info",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            QUERY_TUNING_OTHER,
            gettext_noop("Sets npu bind info of ivfflat in datavec."),
            NULL,
            GUC_LIST_INPUT | GUC_LIST_QUOTE | GUC_SUPERUSER_ONLY},
            &g_instance.attr.attr_storage.ivfflat_npubind_info,
            "0",
            NULL,
            NULL,
            NULL},
        {{NULL,
            (GucContext)0,
            (GucNodeType)0,
            (config_group)0,
            NULL,
            NULL},
            NULL,
            NULL,
            NULL,
            NULL,
            NULL}
    };

    Size bytes = sizeof(localConfigureNamesString);
    KNL_UTILS_GUC_FIELD(&u_sess->utils_cxt, ConfigureNamesString)[GUC_ATTR_STORAGE] =
        (struct config_string*)MemoryContextAlloc(SESS_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_CBB), bytes);
    errno_t rc = memcpy_s(KNL_UTILS_GUC_FIELD(&u_sess->utils_cxt, ConfigureNamesString)[GUC_ATTR_STORAGE], bytes,
        localConfigureNamesString, bytes);
    securec_check_ss(rc, "\0", "\0");
}

static void InitStorageConfigureNamesEnum()
{
    struct config_enum localConfigureNamesEnum[] = {
        {{"resource_track_log",
            PGC_USERSET,
            NODE_ALL,
            QUERY_TUNING,
            gettext_noop("Sets resource track log level"),
            NULL,
            GUC_LIST_INPUT},
            &u_sess->attr.attr_storage.resource_track_log,
            SUMMARY,
            resource_track_log_options,
            NULL,
            NULL,
            NULL},
        {{"synchronous_commit",
            PGC_USERSET,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Sets the current transaction's synchronization level."),
            NULL},
            &u_sess->attr.attr_storage.guc_synchronous_commit,
            SYNCHRONOUS_COMMIT_ON,
            synchronous_commit_options,
            NULL,
            assign_synchronous_commit,
            NULL},
        {{"wal_level",
            PGC_POSTMASTER,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Sets the level of information written to the WAL."),
            NULL},
            &g_instance.attr.attr_storage.wal_level,
            WAL_LEVEL_MINIMAL,
            wal_level_options,
            NULL,
            NULL,
            NULL},

        {{"wal_sync_method",
            PGC_SIGHUP,
            NODE_ALL,
            WAL_SETTINGS,
            gettext_noop("Selects the method used for forcing WAL updates to disk."),
            NULL},
            &u_sess->attr.attr_storage.sync_method,
            DEFAULT_SYNC_METHOD,
            sync_method_options,
            NULL,
            assign_xlog_sync_method,
            NULL},
        {{"autovacuum_mode",
            PGC_SIGHUP,
            NODE_ALL,
            AUTOVACUUM,
            gettext_noop("Sets the behavior of autovacuum"),
            NULL},
            &u_sess->attr.attr_storage.autovacuum_mode,
            AUTOVACUUM_DO_ANALYZE_VACUUM,
            autovacuum_mode_options,
            NULL,
            NULL,
            NULL},
        {{"cstore_insert_mode",
            PGC_USERSET,
            NODE_ALL,
            UNGROUPED,
            gettext_noop("decide destination of data inserted"),
            NULL},
            &u_sess->attr.attr_storage.cstore_insert_mode,
            TO_AUTO,
            cstore_insert_mode_options,
            NULL,
            NULL,
            NULL},
        {{"remote_read_mode",
            PGC_POSTMASTER,
            NODE_ALL,
            UNGROUPED,
            gettext_noop("decide way of remote read"),
            NULL},
            &g_instance.attr.attr_storage.remote_read_mode,
            REMOTE_READ_AUTH,
            remote_read_options,
            NULL,
            NULL,
            NULL},
        {{"repl_auth_mode",
            PGC_SIGHUP,
            NODE_ALL,
            REPLICATION,
            gettext_noop("set replication auth mode between master and standby"),
            NULL},
            &u_sess->attr.attr_storage.repl_auth_mode,
            REPL_AUTH_DEFAULT,
            repl_auth_mode_options,
            NULL,
            NULL,
            NULL},
        {{"subscription_conflict_resolution",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION,
            gettext_noop("Sets method used for conflict resolution for resolvable conflicts."),
            NULL},
            &u_sess->attr.attr_storage.subscription_conflict_resolution,
            RESOLVE_ERROR,
            ConflictResolvers,
            NULL,
            NULL,
            NULL},
        {{"ss_disaster_mode",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION,
            gettext_noop("Use to enabel dorado/stream/single disaster recovery mode in share storage mode."),
            NULL},
            &g_instance.attr.attr_storage.ss_disaster_mode,
            SS_DISASTER_SINGLE,
            ss_disaster_mode_options,
            NULL,
            NULL,
            NULL},
#ifndef ENABLE_MULTIPLE_NODES
        {{"dcf_log_file_permission",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the log file permission of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_log_file_permission,
            DCF_LOG_FILE_PERMISSION_600,
            dcf_log_file_permission_options,
            NULL,
            NULL,
            NULL},
        {{"dcf_log_path_permission",
            PGC_POSTMASTER,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the log path permission of local DCF node."),
            NULL},
            &g_instance.attr.attr_storage.dcf_attr.dcf_log_path_permission,
            DCF_LOG_PATH_PERMISSION_700,
            dcf_log_path_permission_options,
            NULL,
            NULL,
            NULL},
        {{"dcf_run_mode",
            PGC_SIGHUP,
            NODE_SINGLENODE,
            REPLICATION_PAXOS,
            gettext_noop("Sets the run mode of local DCF node."),
            NULL},
            &u_sess->attr.attr_storage.dcf_attr.dcf_run_mode,
            DCF_RUN_MODE_AUTO,
            dcf_run_mode_options,
            NULL,
            assign_dcf_run_mode,
            NULL},
#endif
        /* End-of-list marker */
        {{NULL,
            (GucContext)0,
            (GucNodeType)0,
            (config_group)0,
            NULL,
            NULL},
            NULL,
            0,
            NULL,
            NULL,
            NULL,
            NULL}
    };

    Size bytes = sizeof(localConfigureNamesEnum);
    KNL_UTILS_GUC_FIELD(&u_sess->utils_cxt, ConfigureNamesEnum)[GUC_ATTR_STORAGE] =
        (struct config_enum*)MemoryContextAlloc(SESS_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_CBB), bytes);
    errno_t rc = memcpy_s(KNL_UTILS_GUC_FIELD(&u_sess->utils_cxt, ConfigureNamesEnum)[GUC_ATTR_STORAGE], bytes,
        localConfigureNamesEnum, bytes);
    securec_check_ss(rc, "\0", "\0");
}

/* ******* end of options list ******* */

static bool check_and_assign_catalog_oids(List* elemlist)
{
    if (list_length(elemlist) != CATALOG_OID_LIST_LENGTH)
        return false;

    bool isshared = false;
    bool needstorage = false;
    Oid relid = InvalidOid;
    Oid comtypeid = InvalidOid;
    Oid toastrelid = InvalidOid;
    Oid indexrelid = InvalidOid;

    if (!parse_bool(static_cast<char*>(list_nth(elemlist, 1)), &isshared) ||
        !parse_bool(static_cast<char*>(list_nth(elemlist, 2)), &needstorage) ||
        (relid = atooid(static_cast<char*>(list_nth(elemlist, 3)))) >= FirstBootstrapObjectId ||
        (comtypeid = atooid(static_cast<char*>(list_nth(elemlist, 4)))) >= FirstBootstrapObjectId ||
        (toastrelid = atooid(static_cast<char*>(list_nth(elemlist, 5)))) >= FirstBootstrapObjectId ||
        (indexrelid = atooid(static_cast<char*>(list_nth(elemlist, 6)))) >= FirstBootstrapObjectId)
        return false;

    u_sess->upg_cxt.new_catalog_isshared = isshared;
    u_sess->upg_cxt.new_catalog_need_storage = needstorage;
    u_sess->upg_cxt.Inplace_upgrade_next_heap_pg_class_oid = relid;
    u_sess->upg_cxt.Inplace_upgrade_next_pg_type_oid = comtypeid;
    u_sess->upg_cxt.Inplace_upgrade_next_toast_pg_class_oid = toastrelid;
    u_sess->upg_cxt.Inplace_upgrade_next_index_pg_class_oid = indexrelid;
    if (isshared) {
        MemoryContext oldcxt = MemoryContextSwitchTo(SESS_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_CBB));

        if (OidIsValid(relid))
            u_sess->upg_cxt.new_shared_catalog_list = lappend_oid(u_sess->upg_cxt.new_shared_catalog_list, relid);
        if (OidIsValid(toastrelid))
            u_sess->upg_cxt.new_shared_catalog_list = lappend_oid(u_sess->upg_cxt.new_shared_catalog_list, toastrelid);
        if (OidIsValid(indexrelid))
            u_sess->upg_cxt.new_shared_catalog_list = lappend_oid(u_sess->upg_cxt.new_shared_catalog_list, indexrelid);

        MemoryContextSwitchTo(oldcxt);
    }

    return true;
}

static const char* show_archive_command(void)
{
    if (XLogArchivingActive())
        return u_sess->attr.attr_storage.XLogArchiveCommand;
    else
        return "(disabled)";
}

bool check_enable_gtm_free(bool* newval, void** extra, GucSource source)
{
    /* Always gtm free for any version when it is single database */
    if (IS_SINGLE_NODE) {
        *newval = true;
    } else {
        /* check our gaussdb version num */
        if (is_feature_disabled(GTM_FREE)) {
            *newval = false;
        }
    }

    return true;
}

/* Initialize storage critical lwlock partition num */
void InitializeNumLwLockPartitions(void)
{
    Assert(lengthof(LWLockPartInfo) == LWLOCK_PART_KIND);
    /* set default values */
    SetLWLockPartDefaultNum();
    /* Do str copy and remove space. */
    char* attr = TrimStrQuote(g_instance.attr.attr_storage.num_internal_lock_partitions_str, true);
    if (attr == NULL || attr[0] == '\0') { /* use default values */
        return;
    }
    const char* pdelimiter = ",";
    List *res = NULL;
    char* nextToken = NULL;
    char* token = strtok_s(attr, pdelimiter, &nextToken);
    while (token != NULL) {
        res = lappend(res, TrimStr(token));
        token = strtok_s(NULL, pdelimiter, &nextToken);
    }
    pfree(attr);
    /* check input string and set lwlock num */
    CheckAndSetLWLockPartInfo(res);
    /* check range */
    CheckLWLockPartNumRange();

    list_free_deep(res);
}

static bool CheckOptionCombine(char* option)
{
    while (*option) {
        if (!isalnum(*option) && *option != ',' && *option != '=' && *option != '_') {
            return false;
        }
        option++;
    }
    return true;
}

/* Initialize storage critical Simple lru buffers num */
void InitializeNumSlruBuffers(void)
{
    Assert(lengthof(SLRU_BUFFER_INFO) == SLRU_BUFFER_KIND);
    /* set default values */
    SetSlruBufferDefaultNum();
    /* Do str copy and remove space. */
    char* attr = TrimStrQuote(g_instance.attr.attr_storage.num_slru_buffers_str, true);
    if (attr == NULL || attr[0] == '\0') { /* use default values */
        return;
    }
    if (!CheckOptionCombine(attr)) {
        ereport(FATAL, (errcode(ERRCODE_OPERATE_INVALID_PARAM),
            errmsg("Invalid attribute for internal slru buffers."),
            errdetail("The attribute contains unallowed characters, "
                      "only a-z, A-Z, 0-9, \',\', \'=\', '_' are allowed, the attribute: %s.",
                      attr)));
    }
    const char* pdelimiter = ",";
    List *res = NULL;
    char* nextToken = NULL;
    char* token = strtok_s(attr, pdelimiter, &nextToken);
    while (token != NULL) {
        res = lappend(res, TrimStr(token));
        token = strtok_s(NULL, pdelimiter, &nextToken);
    }
    pfree(attr);
    /* check input string and set lwlock num */
    CheckAndSetSlruBufferInfo(res);
    /* check range */
    CheckSlruBufferNumRange();

    list_free_deep(res);
}

static bool check_phony_autocommit(bool* newval, void** extra, GucSource source)
{
    if (!*newval && (!OidIsValid(u_sess->proc_cxt.MyDatabaseId) || !DB_IS_CMPT(B_FORMAT))) {
        GUC_check_errcode(ERRCODE_FEATURE_NOT_SUPPORTED);
        GUC_check_errmsg("SET AUTOCOMMIT TO OFF is no longer supported");
        return false;
    }

    return true;
}


static void assign_phony_autocommit(bool newval, void* extra)
{
    /* change autocommit from false to on */
    if (newval && u_sess->attr.attr_storage.phony_autocommit != newval) {
        if (IsTransactionInProgressState() && !EndTransactionBlock()) {
            ereport(ERROR, (errmsg("end transaction failed")));
        }
    }
    return;
}

static bool check_enable_data_replicate(bool* newval, void** extra, GucSource source)
{
    /* Always disable data replication in multi standbys mode */
    if (IS_DN_MULTI_STANDYS_MODE()) {
        *newval = false;
    }
    return true;
}

static bool check_adio_debug_guc(bool* newval, void** extra, GucSource source)
{
#ifdef ENABLE_LITE_MODE
    /* This value is always false no matter how the user sets it.  */
    if (*newval == true) {
        *newval = false;
    }
#endif

    return true;
}

static bool check_adio_function_guc(bool* newval, void** extra, GucSource source)
{
#ifdef ENABLE_LITE_MODE
    /* This value is always false no matter how the user sets it.  */
    if (*newval == true) {
        *newval = false;
    }
#endif

    return true;
}

static bool check_enable_segment_guc(bool* newval, void** extra, GucSource source)
{
    if (*newval == true && BLCKSZ == 4096) {
        *newval = false;
    }

    return true;
}

static bool check_temp_buffers(int* newval, void** extra, GucSource source)
{
    /*
     * Once local buffers have been initialized, it's too late to change this.
     */
    if (u_sess->storage_cxt.NLocBuffer && u_sess->storage_cxt.NLocBuffer != *newval) {
        GUC_check_errdetail(
            "\"temp_buffers\" cannot be changed after any temporary tables have been accessed in the session.");
        return false;
    }

    return true;
}

static bool check_replication_type(int* newval, void** extra, GucSource source)
{
    if (*newval == RT_WITH_MULTI_STANDBY) {
        if (!IsInitdb && (is_feature_disabled(DOUBLE_LIVE_DISASTER_RECOVERY_IN_THE_SAME_CITY) ||
            is_feature_disabled(DISASTER_RECOVERY_IN_TWO_PLACES_AND_THREE_CENTRES) ||
            is_feature_disabled(HA_SINGLE_PRIMARY_MULTI_STANDBY))) {
            ereport(FATAL,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                    errmsg("replication_type is not allowed set 1 "
                           "in Current Version. Set to default (0).")));
        }
#ifndef ENABLE_MULTIPLE_NODES
    } else {
        ereport(FATAL, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("replication_type is only allowed set to 1, newval=%d.", *newval)));
#endif
    }
    return true;
}

/*
 * @Description: update plog_merge_age GUC argument according new value.
 * @IN extra: unused
 * @IN newval: new value about merging plog age, whose unit is MS.
 */
static void plog_merge_age_assign(int newval, void* extra)
{
    ((void)extra); /* not used argument */
    t_thrd.log_cxt.plog_msg_switch_tm.tv_sec = newval / MS_PER_S;
    t_thrd.log_cxt.plog_msg_switch_tm.tv_usec = (newval - MS_PER_S * t_thrd.log_cxt.plog_msg_switch_tm.tv_sec) * 1000;
}

/*
 * @@GaussDB@@
 * Brief			: Check all the channel of one replconninfo.
 * Description		: Check each channel of one replconninfo. If one channel'format is not right, then return false.
 */
static bool check_replconninfo(char** newval, void** extra, GucSource source)
{
    char* ReplStr = NULL;
    char* token = NULL;
    char* tmp_token = NULL;
    char* ptr = NULL;
    if (NULL == newval) {
        return false;
    } else {
        ReplStr = pstrdup(*newval);
        if (NULL == ReplStr) {
            return false;
        }
        ptr = ReplStr;
        while (*ptr != '\0') {
            if (*ptr != ' ') {
                break;
            }
            ptr++;
        }
        if (*ptr == '\0') {
            pfree(ReplStr);
            return true;
        }
        token = strtok_r(ReplStr, ",", &tmp_token);
        while (token != NULL) {
            if (!CheckReplChannel(token)) {
                pfree(ReplStr);
                return false;
            }

            token = strtok_r(NULL, ",", &tmp_token);
        }
    }

    pfree(ReplStr);
    return true;
}

#ifndef ENABLE_MULTIPLE_NODES
/*
 * @@GaussDB@@
 * Brief			: Determine if all eight replconninfos are empty.
 */
static inline bool GetReplCurArrayIsNull()
{
    for (int i = 1; i < MAX_REPLNODE_NUM; i++) {
        if (t_thrd.postmaster_cxt.ReplConnArray[i] != NULL) {
            return false;
        }
    }
    return true;
}
#endif

static int IsReplConnInfoChanged(const char* replConnInfo, const char* newval)
{
    char* temptok = NULL;
    char* toker = NULL;
    char* temp = NULL;
    char* oldReplStr = NULL;
    char* newReplStr = NULL;
    int repl_length = 0;
    replconninfo* newReplInfo = NULL;
    replconninfo* ReplInfo_1 = t_thrd.postmaster_cxt.ReplConnArray[1];
    if (replConnInfo == NULL || newval == NULL) {
        return NO_CHANGE;
    }

    newReplInfo = ParseReplConnInfo(newval, &repl_length);
    oldReplStr = pstrdup(replConnInfo);
    newReplStr = pstrdup(newval);

    /* Added replication info and enabled new ip or port */
    if (strcmp(oldReplStr, "") == 0) {
        if (strcmp(newReplStr, "") != 0) {
            /* ReplConnInfo_1 is not configured, it is considered to be new repconninfo */
            if (ReplInfo_1 == NULL) {
                pfree_ext(newReplInfo);
                pfree_ext(oldReplStr);
                pfree_ext(newReplStr);
                return ADD_REPL_CONN_INFO_WITH_NEW_LOCAL_IP_PORT;
            }

            if (newReplInfo != NULL && (strcmp(ReplInfo_1->localhost, newReplInfo->localhost) != 0 ||
                ReplInfo_1->localport != newReplInfo->localport ||
                ReplInfo_1->localheartbeatport != newReplInfo->localheartbeatport)) {
                pfree_ext(newReplInfo);
                pfree_ext(oldReplStr);
                pfree_ext(newReplStr);
                return ADD_REPL_CONN_INFO_WITH_NEW_LOCAL_IP_PORT;
            } else {
                pfree_ext(newReplInfo);
                pfree_ext(oldReplStr);
                pfree_ext(newReplStr);
                return ADD_REPL_CONN_INFO_WITH_OLD_LOCAL_IP_PORT;
            }
        } else {
            pfree_ext(newReplInfo);
            pfree_ext(oldReplStr);
            pfree_ext(newReplStr);
            return NO_CHANGE;
        }
    }

    pfree_ext(newReplInfo);
    temp = strstr(oldReplStr, "iscascade");
    if (temp == NULL) {
        temptok = strstr(newReplStr, "iscascade");
        if (temptok == NULL) {
            /* Modify the old replication info,
            excluding disaster recovery configuration information */
            if (strcmp(oldReplStr, newReplStr) == 0) {
                pfree_ext(oldReplStr);
                pfree_ext(newReplStr);
                return NO_CHANGE;
            } else {
                pfree_ext(oldReplStr);
                pfree_ext(newReplStr);
                return OLD_REPL_CHANGE_IP_OR_PORT;
            }
        } else {
            toker = strstr(newReplStr, "iscrossregion");
            if (toker == NULL) {
                pfree_ext(oldReplStr);
                pfree_ext(newReplStr);
                return OLD_REPL_CHANGE_IP_OR_PORT;
            } else {
                /* Modify the old replication info and
                add disaster recovery configuration information */
                pfree_ext(oldReplStr);
                pfree_ext(newReplStr);
                return ADD_DISASTER_RECOVERY_INFO;
            }
        }
    } else {
        temptok = strstr(newReplStr, "iscascade");
        if (temptok == NULL) {
            /* Modify the replication info message,
            the new message does not carry disaster recovery information */
            if (strcmp(newReplStr, "") == 0) {
                pfree_ext(oldReplStr);
                pfree_ext(newReplStr);
                return REMOVE_DISASTER_RECOVERY_INFO;
            } else if (strncasecmp(oldReplStr, newReplStr, strlen(newReplStr)) == 0) {
                pfree_ext(oldReplStr);
                pfree_ext(newReplStr);
                return NO_CHANGE;
            } else {
                pfree_ext(oldReplStr);
                pfree_ext(newReplStr);
                return OLD_REPL_CHANGE_IP_OR_PORT;
            }
        } else {
            /* Modify the replication info carrying disaster recovery information */
            if (strcmp(oldReplStr, newReplStr) == 0) {
                pfree_ext(oldReplStr);
                pfree_ext(newReplStr);
                return NO_CHANGE;
            } else {
                pfree_ext(oldReplStr);
                pfree_ext(newReplStr);
                return OLD_REPL_CHANGE_IP_OR_PORT;
            }
        }
    }
}

/*
 * @@GaussDB@@
 * Brief			: Parse replconninfo1.
 */
static void assign_replconninfo1(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.ReplConnArray[1] != NULL)
        pfree(t_thrd.postmaster_cxt.ReplConnArray[1]);

    /*
     * We may need to move ReplConnArray to session level.
     * At present, ReplConnArray is only used by PM, so it is safe.
     */
    t_thrd.postmaster_cxt.ReplConnArray[1] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.ReplConnInfoArr[1] != NULL && newval != NULL) {
        t_thrd.postmaster_cxt.ReplConnChangeType[1] =
            IsReplConnInfoChanged(u_sess->attr.attr_storage.ReplConnInfoArr[1], newval);

#if ((!defined(ENABLE_MULTIPLE_NODES)) && (!defined(ENABLE_PRIVATEGAUSS)))
        /* perceive single --> primary_standby */
        if (t_thrd.postmaster_cxt.HaShmData != NULL &&
            t_thrd.postmaster_cxt.HaShmData->current_mode == NORMAL_MODE &&
            !GetReplCurArrayIsNull() && !g_instance.attr.attr_storage.dms_attr.enable_dms) {
                t_thrd.postmaster_cxt.HaShmData->current_mode = PRIMARY_MODE;
                NotifyGscHotStandby();
        }
#endif
    }
}

/*
 * @@GaussDB@@
 * Brief			: Parse replconninfo2.
 */
static void assign_replconninfo2(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.ReplConnArray[2] != NULL)
        pfree(t_thrd.postmaster_cxt.ReplConnArray[2]);

    t_thrd.postmaster_cxt.ReplConnArray[2] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.ReplConnInfoArr[2] != NULL && newval != NULL) {
        t_thrd.postmaster_cxt.ReplConnChangeType[2] =
            IsReplConnInfoChanged(u_sess->attr.attr_storage.ReplConnInfoArr[2], newval);
    }
}

static void assign_replconninfo3(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.ReplConnArray[3])
        pfree(t_thrd.postmaster_cxt.ReplConnArray[3]);

    t_thrd.postmaster_cxt.ReplConnArray[3] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.ReplConnInfoArr[3] != NULL && newval != NULL) {
        t_thrd.postmaster_cxt.ReplConnChangeType[3] =
            IsReplConnInfoChanged(u_sess->attr.attr_storage.ReplConnInfoArr[3], newval);
    }
}

static void assign_replconninfo4(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.ReplConnArray[4])
        pfree(t_thrd.postmaster_cxt.ReplConnArray[4]);

    t_thrd.postmaster_cxt.ReplConnArray[4] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.ReplConnInfoArr[4] != NULL && newval != NULL) {
        t_thrd.postmaster_cxt.ReplConnChangeType[4] =
            IsReplConnInfoChanged(u_sess->attr.attr_storage.ReplConnInfoArr[4], newval);
    }
}

static void assign_replconninfo5(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.ReplConnArray[5])
        pfree(t_thrd.postmaster_cxt.ReplConnArray[5]);

    t_thrd.postmaster_cxt.ReplConnArray[5] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.ReplConnInfoArr[5] != NULL && newval != NULL) {
        t_thrd.postmaster_cxt.ReplConnChangeType[5] =
            IsReplConnInfoChanged(u_sess->attr.attr_storage.ReplConnInfoArr[5], newval);
    }
}

static void assign_replconninfo6(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.ReplConnArray[6])
        pfree(t_thrd.postmaster_cxt.ReplConnArray[6]);

    t_thrd.postmaster_cxt.ReplConnArray[6] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.ReplConnInfoArr[6] != NULL && newval != NULL) {
        t_thrd.postmaster_cxt.ReplConnChangeType[6] =
            IsReplConnInfoChanged(u_sess->attr.attr_storage.ReplConnInfoArr[6], newval);
    }
}

static void assign_replconninfo7(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.ReplConnArray[7])
        pfree(t_thrd.postmaster_cxt.ReplConnArray[7]);

    t_thrd.postmaster_cxt.ReplConnArray[7] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.ReplConnInfoArr[7] != NULL && newval != NULL) {
        t_thrd.postmaster_cxt.ReplConnChangeType[7] =
            IsReplConnInfoChanged(u_sess->attr.attr_storage.ReplConnInfoArr[7], newval);
    }
}

static void assign_replconninfo8(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.ReplConnArray[8]) {
        pfree(t_thrd.postmaster_cxt.ReplConnArray[8]);
    }

    t_thrd.postmaster_cxt.ReplConnArray[8] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.ReplConnInfoArr[8] != NULL && newval != NULL) {
        t_thrd.postmaster_cxt.ReplConnChangeType[8] =
            IsReplConnInfoChanged(u_sess->attr.attr_storage.ReplConnInfoArr[8], newval);
    }
}

static void assign_cross_cluster_replconninfo1(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.CrossClusterReplConnArray[1] != NULL)
        pfree(t_thrd.postmaster_cxt.CrossClusterReplConnArray[1]);

    t_thrd.postmaster_cxt.CrossClusterReplConnArray[1] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[1] != NULL && newval != NULL &&
        strcmp(u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[1], newval) != 0) {
        t_thrd.postmaster_cxt.CrossClusterReplConnChanged[1] = true;
    }
}

static void assign_cross_cluster_replconninfo2(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.CrossClusterReplConnArray[2] != NULL)
        pfree(t_thrd.postmaster_cxt.CrossClusterReplConnArray[2]);

    t_thrd.postmaster_cxt.CrossClusterReplConnArray[2] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[2] != NULL && newval != NULL &&
        strcmp(u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[2], newval) != 0) {
        t_thrd.postmaster_cxt.CrossClusterReplConnChanged[2] = true;
    }
}

static void assign_cross_cluster_replconninfo3(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.CrossClusterReplConnArray[3])
        pfree(t_thrd.postmaster_cxt.CrossClusterReplConnArray[3]);

    t_thrd.postmaster_cxt.CrossClusterReplConnArray[3] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[3] != NULL && newval != NULL &&
        strcmp(u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[3], newval) != 0) {
        t_thrd.postmaster_cxt.CrossClusterReplConnChanged[3] = true;
    }
}

static void assign_cross_cluster_replconninfo4(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.CrossClusterReplConnArray[4])
        pfree(t_thrd.postmaster_cxt.CrossClusterReplConnArray[4]);

    t_thrd.postmaster_cxt.CrossClusterReplConnArray[4] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[4] != NULL && newval != NULL &&
        strcmp(u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[4], newval) != 0) {
        t_thrd.postmaster_cxt.CrossClusterReplConnChanged[4] = true;
    }
}

static void assign_cross_cluster_replconninfo5(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.CrossClusterReplConnArray[5])
        pfree(t_thrd.postmaster_cxt.CrossClusterReplConnArray[5]);

    t_thrd.postmaster_cxt.CrossClusterReplConnArray[5] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[5] != NULL && newval != NULL &&
        strcmp(u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[5], newval) != 0) {
        t_thrd.postmaster_cxt.CrossClusterReplConnChanged[5] = true;
    }
}

static void assign_cross_cluster_replconninfo6(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.CrossClusterReplConnArray[6])
        pfree(t_thrd.postmaster_cxt.CrossClusterReplConnArray[6]);

    t_thrd.postmaster_cxt.CrossClusterReplConnArray[6] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[6] != NULL && newval != NULL &&
        strcmp(u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[6], newval) != 0) {
        t_thrd.postmaster_cxt.CrossClusterReplConnChanged[6] = true;
    }
}

static void assign_cross_cluster_replconninfo7(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.CrossClusterReplConnArray[7])
        pfree(t_thrd.postmaster_cxt.CrossClusterReplConnArray[7]);

    t_thrd.postmaster_cxt.CrossClusterReplConnArray[7] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[7] != NULL && newval != NULL &&
        strcmp(u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[7], newval) != 0) {
        t_thrd.postmaster_cxt.CrossClusterReplConnChanged[7] = true;
    }
}

static void assign_cross_cluster_replconninfo8(const char* newval, void* extra)
{
    int repl_length = 0;

    if (t_thrd.postmaster_cxt.CrossClusterReplConnArray[8]) {
        pfree(t_thrd.postmaster_cxt.CrossClusterReplConnArray[8]);
    }

    t_thrd.postmaster_cxt.CrossClusterReplConnArray[8] = ParseReplConnInfo(newval, &repl_length);
    if (u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[8] != NULL && newval != NULL &&
        strcmp(u_sess->attr.attr_storage.CrossClusterReplConnInfoArr[8], newval) != 0) {
        t_thrd.postmaster_cxt.CrossClusterReplConnChanged[8] = true;
    }
}

static bool check_repl_uuid(char** newval, void** extra, GucSource source)
{
#define IsAlNum(c) (((c) >= 'A' && (c) <= 'Z') || ((c) >= 'a' && (c) <= 'z') || ((c) >= '0' && (c) <= '9'))

    if (*newval == NULL) {
        return true;
    }

    int ptr = 0;

    if (strlen(*newval) >= NAMEDATALEN) {
        GUC_check_errdetail("Max repl_uuid string length is 63.");
        return false;
    }

    while ((*newval)[ptr] != '\0') {
        if (!IsAlNum((*newval)[ptr])) {
            GUC_check_errdetail("repl_uuid only accepts alphabetic or digital character, case insensitive.");
            return false;
        }

        (*newval)[ptr] = pg_ascii_tolower((*newval)[ptr]);
        ptr++;
    }

    return true;
}

/* return true if replication uuid check is needed at wal sender initialization stage */
bool need_check_repl_uuid(GucContext ctx)
{
    return (ctx != PGC_POSTMASTER && AM_WAL_NORMAL_SENDER && !IS_SHARED_STORAGE_MODE &&
            u_sess->attr.attr_storage.repl_auth_mode == REPL_AUTH_UUID &&
            u_sess->attr.attr_storage.repl_uuid != NULL && strlen(u_sess->attr.attr_storage.repl_uuid) > 0);
}

/*
 * @Description: show the content of GUC "logging_module"
 * @Return: logging_module descripting text
 */
static const char* logging_module_guc_show(void)
{
    /*
     * showing results is as following:
     *     ALL,on(mod1,mod2,...),off(mod3,mod4,...)
     */
    StringInfoData outbuf;
    initStringInfo(&outbuf);

    const char* mod_name = NULL;
    bool rm_last_delim = false;

    /* copy the special "ALL" */
    mod_name = get_valid_module_name(MOD_ALL);
    appendStringInfo(&outbuf, "%s%c", mod_name, MOD_DELIMITER);

    /* copy the string "on(" */
    appendStringInfo(&outbuf, "on(");

    /* copy each module name whose logging is enable */
    rm_last_delim = false;
    for (int i = MOD_ALL + 1; i < MOD_MAX; i++) {
        if (module_logging_is_on((ModuleId)i)) {
            /* FOR condition and module_logging_is_on() will assure its requirement.  */
            mod_name = get_valid_module_name((ModuleId)i);
            appendStringInfo(&outbuf, "%s%c", mod_name, MOD_DELIMITER);
            rm_last_delim = true;
        }
    }
    if (rm_last_delim) {
        --outbuf.len;
        outbuf.data[outbuf.len] = '\0';
    }

    /* copy the string "),off(" */
    appendStringInfo(&outbuf, "),off(");

    /* copy each module name whose logging is disable */
    rm_last_delim = false;
    for (int i = MOD_ALL + 1; i < MOD_MAX; i++) {
        if (!module_logging_is_on((ModuleId)i)) {
            /* FOR condition will assure its requirement.  */
            mod_name = get_valid_module_name((ModuleId)i);
            appendStringInfo(&outbuf, "%s%c", mod_name, MOD_DELIMITER);
            rm_last_delim = true;
        }
    }
    if (rm_last_delim) {
        --outbuf.len;
        outbuf.data[outbuf.len] = '\0';
    }

    /* end with string ")" */
    appendStringInfoChar(&outbuf, ')');

    return outbuf.data;
}

static bool check_inplace_upgrade_next_oids(char** newval, void** extra, GucSource source)
{
    if (!u_sess->attr.attr_common.IsInplaceUpgrade && source != PGC_S_DEFAULT) {
        ereport(WARNING, (errmsg("Can't set next object oids while not performing upgrade.")));
        *newval = NULL;
    }

    if (*newval == NULL)
        return true;

    char* rawstring = NULL;
    List* elemlist = NIL;

    /* Need a modifiable copy of string */
    rawstring = pstrdup(*newval);
    /* Parse string into list of identifiers */
    if (!SplitIdentifierString(rawstring, ',', &elemlist)) {
        /* syntax error in list */
        GUC_check_errdetail("List syntax is invalid.");
        pfree(rawstring);
        list_free(elemlist);
        return false;
    }

    char* objectkind = static_cast<char*>(list_nth(elemlist, 0));
    bool checkpass = false;

    if (pg_strcasecmp(objectkind, "IUO_CATALOG") == 0)
        checkpass = check_and_assign_catalog_oids(elemlist);
    else if (pg_strcasecmp(objectkind, "IUO_PROC") == 0)
        checkpass = check_and_assign_proc_oids(elemlist);
    else if (pg_strcasecmp(objectkind, "IUO_TYPE") == 0)
        checkpass = check_and_assign_type_oids(elemlist);
    else if (pg_strcasecmp(objectkind, "IUO_NAMESPACE") == 0)
        checkpass = check_and_assign_namespace_oids(elemlist);
    else if (pg_strcasecmp(objectkind, "IUO_GENERAL") == 0)
        checkpass = check_and_assign_general_oids(elemlist);
    else {
        GUC_check_errdetail("String of object kind is invalid.");
        pfree(rawstring);
        list_free(elemlist);
        return false;
    }

    pfree(rawstring);
    list_free(elemlist);

    if (!checkpass) {
        GUC_check_errdetail("Format of object oid assignment is invalid.");
        return false;
    } else {
        return true;
    }
}

static bool check_autovacuum_max_workers(int* newval, void** extra, GucSource source)
{
    if (g_instance.attr.attr_network.MaxConnections + *newval + g_instance.attr.attr_sql.job_queue_processes +
        AUXILIARY_BACKENDS + AV_LAUNCHER_PROCS +
        g_instance.attr.attr_network.maxInnerToolConnections + g_max_worker_processes > MAX_BACKENDS) {
        return false;
    }

    // check autovacuum_max_freeze_workers must less than autovacuum_max_workers
    if (u_sess->attr.attr_storage.autovacuum_max_freeze_workers > 0 &&
            *newval <= u_sess->attr.attr_storage.autovacuum_max_freeze_workers) {
        GUC_check_errdetail("autovacuum_max_freeze_workers must be less than autovacuum_max_workers.");
        return false;
    }
    return true;
}

static bool check_autovacuum_max_freeze_workers(int* newval, void** extra, GucSource source)
{
    if (*newval > 0 && *newval >= g_instance.attr.attr_storage.autovacuum_max_workers) {
        GUC_check_errdetail("autovacuum_max_freeze_workers must be less than autovacuum_max_workers.");
        return false;
    }
    return true;
}


#ifdef ENABLE_HTAP
ReplConnInfo* GetReplConnInfo(const char* ConnInfoList, int* InfoLength)
{
    return ParseReplConnInfo(ConnInfoList, InfoLength);
}
#endif

/*
 * @@GaussDB@@
 * Brief			: Parse one replconninfo, and get the connect info of each channel.
 * Description		: Parse one replconninfo, get the connect info of each channel.
 *					  Then fill the ReplConnInfo array, and return it.
 */
static ReplConnInfo* ParseReplConnInfo(const char* ConnInfoList, int* InfoLength)
{
    ReplConnInfo* repl = NULL;

    int repl_length = 0;
    char* iter = NULL;
    char* pNext = NULL;
    char* ReplStr = NULL;
    char* token = NULL;
    char* tmp_token = NULL;
    char cascadeToken[MAXLENS] = {0};
    char crossRegionToken[MAXLENS] = {0};
    char* ptr = NULL;
    int parsed = 0;
    int iplen = 0;
    int portlen = strlen("localport");
    int rportlen = strlen("remoteport");
    int local_heartbeat_len = strlen("localheartbeatport");
    int remote_nodeid_len = strlen("remotenodeid");
    int remote_uwal_host_len = strlen("remoteuwalhost");
    int remote_uwal_port_len = strlen("remoteuwalport");
    int remote_heartbeat_len = strlen("remoteheartbeatport");
    int cascadeLen = strlen("iscascade");
    int corssRegionLen = strlen("isCrossRegion");

    errno_t errorno = EOK;

    if (InfoLength != NULL) {
        *InfoLength = 0;
    }

    if (NULL == ConnInfoList || NULL == InfoLength) {
        ereport(LOG, (errmsg("parameter error in ParseReplConnInfo()")));
        return NULL;
    } else {
        ReplStr = pstrdup(ConnInfoList);
        if (NULL == ReplStr) {
            return NULL;
        }

        ptr = ReplStr;
        while (*ptr != '\0') {
            if (*ptr != ' ') {
                break;
            }
            ptr++;
        }
        if (*ptr == '\0') {
            pfree(ReplStr);
            return NULL;
        }

        repl_length = GetLengthAndCheckReplConn(ReplStr);
        if (repl_length == 0) {
            pfree(ReplStr);
            return NULL;
        }
        repl = static_cast<ReplConnInfo*>(MemoryContextAlloc(THREAD_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_CBB),
            sizeof(ReplConnInfo) * repl_length));
        if (NULL == repl) {
            pfree(ReplStr);
            return NULL;
        }
        errorno = memset_s(repl, sizeof(ReplConnInfo) * repl_length, 0, sizeof(ReplConnInfo) * repl_length);
        securec_check(errorno, "\0", "\0");
        token = strtok_r(ReplStr, ",", &tmp_token);
        while (token != NULL) {
            /* localhost */
            iter = strstr(token, "localhost");
            if (NULL == iter) {
                token = strtok_r(NULL, ",", &tmp_token);
                continue;
            }
            iter += strlen("localhost");
            while (*iter == ' ' || *iter == '=') {
                iter++;
            }
            if (!isdigit(*iter) && *iter != ':' && !isalpha(*iter)) {
                token = strtok_r(NULL, ",", &tmp_token);
                continue;
            }
            pNext = iter;
            iplen = 0;
            while (*pNext != ' ' && strncmp(pNext, "localport", portlen) != 0) {
                iplen++;
                pNext++;
            }
            errorno = strncpy_s(repl[parsed].localhost, IP_LEN - 1, iter, iplen);
            securec_check(errorno, "\0", "\0");
            repl[parsed].localhost[iplen] = '\0';

            /* localport */
            iter = strstr(token, "localport");
            if (NULL == iter) {
                token = strtok_r(NULL, ",", &tmp_token);
                continue;
            }
            iter += portlen;
            while (*iter == ' ' || *iter == '=') {
                iter++;
            }
            if (!isdigit(*iter)) {
                token = strtok_r(NULL, ",", &tmp_token);
                continue;
            }
            repl[parsed].localport = atoi(iter);

            /* localheartbeatport */
            iter = strstr(token, "localheartbeatport");
            if (NULL != iter) {
                iter += local_heartbeat_len;
                while (*iter == ' ' || *iter == '=') {
                    iter++;
                }

                if (isdigit(*iter)) {
                    repl[parsed].localheartbeatport = atoi(iter);
                }
            }

            /* remotehost */
            iter = strstr(token, "remotehost");
            if (NULL == iter) {
                token = strtok_r(NULL, ",", &tmp_token);
                continue;
            }
            iter += strlen("remotehost");
            while (*iter == ' ' || *iter == '=') {
                iter++;
            }
            if (!isdigit(*iter) && *iter != ':' && !isalpha(*iter)) {
                token = strtok_r(NULL, ",", &tmp_token);
                continue;
            }
            pNext = iter;
            iplen = 0;
            while (*pNext != ' ' && strncmp(pNext, "remoteport", rportlen) != 0) {
                iplen++;
                pNext++;
            }
            iplen = (iplen >= IP_LEN) ? (IP_LEN - 1) : iplen;
            errorno = strncpy_s(repl[parsed].remotehost, IP_LEN, iter, iplen);
            securec_check(errorno, "\0", "\0");
            repl[parsed].remotehost[iplen] = '\0';

            /* remoteport */
            iter = strstr(token, "remoteport");
            if (NULL == iter) {
                token = strtok_r(NULL, ",", &tmp_token);
                continue;
            }
            iter += rportlen;
            while (*iter == ' ' || *iter == '=') {
                iter++;
            }
            if (!isdigit(*iter)) {
                token = strtok_r(NULL, ",", &tmp_token);
                continue;
            }
            repl[parsed].remoteport = atoi(iter);

            /* remote heartbeat port */
            iter = strstr(token, "remoteheartbeatport");
            if (NULL != iter) {
                iter += remote_heartbeat_len;
                while (*iter == ' ' || *iter == '=') {
                    iter++;
                }

                if (isdigit(*iter)) {
                    repl[parsed].remoteheartbeatport = atoi(iter);
                }
            }

            /* remotenodeid */
            iter = strstr(token, "remotenodeid");
            if (NULL != iter) {
                iter += remote_nodeid_len;
                while (*iter == ' ' || *iter == '=') {
                    iter++;
                }

                if (isdigit(*iter)) {
                    repl[parsed].remotenodeid = atoi(iter);
                }
            }

            /* remoteuwalhost */
            iter = strstr(token, "remoteuwalhost");
            if (NULL != iter) {
                iter += remote_uwal_host_len;
                while (*iter == ' ' || *iter == '=') {
                    iter++;
                }
                if (isdigit(*iter) || *iter == ':' || isalpha(*iter)) {
                    pNext = iter;
                    iplen = 0;
                    while (*pNext != ' ' && strncmp(pNext, "remoteuwalhost", rportlen) != 0) {
                        iplen++;
                        pNext++;
                    }
                    iplen = (iplen >= IP_LEN) ? (IP_LEN - 1) : iplen;
                    errorno = strncpy_s(repl[parsed].remoteuwalhost, IP_LEN, iter, iplen);
                    securec_check(errorno, "\0", "\0");
                    repl[parsed].remoteuwalhost[iplen] = '\0';
                }
            }

            /* remoteuwalport */
            iter = strstr(token, "remoteuwalport");
            if (NULL != iter) {
                iter += remote_uwal_port_len;
                while (*iter == ' ' || *iter == '=') {
                    iter++;
                }

                if (isdigit(*iter)) {
                    repl[parsed].remoteuwalport = atoi(iter);
                }
            }

            /* is a cascade standby */
            iter = strstr(token, "iscascade");
            if (NULL != iter) {
                iter += cascadeLen;
                while (*iter == ' ' || *iter == '=') {
                    iter++;
                }
                errorno = strncpy_s(cascadeToken, MAXLENS, iter, strlen("true"));
                securec_check(errorno, "\0", "\0");
                if (strcmp(cascadeToken, "true") == 0) {
                    repl[parsed].isCascade = true;
                }
            }

            /* is cross region */
            iter = strstr(token, "iscrossregion");
            if (iter != NULL) {
                iter += corssRegionLen;
                while (*iter == ' ' || *iter == '=') {
                    iter++;
                }
                strncpy_s(crossRegionToken, MAXLENS, iter, strlen("true"));
                securec_check(errorno, "\0", "\0");
                if (strcmp(crossRegionToken, "true") == 0) {
                    repl[parsed].isCrossRegion = true;
                }
            }

#ifdef ENABLE_LITE_MODE
            iter = strstr(token, "sslmode");
            if (iter != NULL) {
                iter += sizeof("sslmode");
                while (*iter == ' ' || *iter == '=') {
                    iter++;
                }

                pNext = iter;
                iplen = 0;
                while (*pNext != ' ' && *pNext != '\0') {
                    iplen++;
                    pNext++;
                }
                errorno = strncpy_s(repl[parsed].sslmode, SSL_MODE_LEN - 1, iter, iplen);
                securec_check(errorno, "\0", "\0");
                repl[parsed].sslmode[iplen] = '\0';

                if (strcmp(repl[parsed].sslmode, "disable") != 0 && strcmp(repl[parsed].sslmode, "allow") != 0 &&
                    strcmp(repl[parsed].sslmode, "prefer") != 0 && strcmp(repl[parsed].sslmode, "require") != 0 &&
                    strcmp(repl[parsed].sslmode, "verify-ca") != 0 && strcmp(repl[parsed].sslmode, "verify-full") != 0) {
                    errorno = strcpy_s(repl[parsed].sslmode, SSL_MODE_LEN, "prefer");
                    securec_check(errorno, "\0", "\0");
                }
            }
#endif

            token = strtok_r(NULL, ",", &tmp_token);
            parsed++;
        }
    }

    pfree(ReplStr);

    *InfoLength = repl_length;

    return repl;
}

static bool check_and_assign_proc_oids(List* elemlist)
{
    if (list_length(elemlist) != PROC_OID_LIST_LENGTH)
        return false;

    Oid procid = InvalidOid;

    if ((procid = atooid(static_cast<char*>(list_nth(elemlist, 1)))) >= FirstBootstrapObjectId)
        return false;

    u_sess->upg_cxt.Inplace_upgrade_next_pg_proc_oid = procid;

    return true;
}

static bool check_and_assign_type_oids(List* elemlist)
{
    if (list_length(elemlist) != TYPE_OID_LIST_LENGTH)
        return false;

    Oid typeoid = InvalidOid;
    Oid arraytypeid = InvalidOid;
    char typtype = TYPTYPE_BASE;

    if ((typeoid = atooid(static_cast<char*>(list_nth(elemlist, 1)))) >= FirstBootstrapObjectId ||
        (arraytypeid = atooid(static_cast<char*>(list_nth(elemlist, 2)))) >= FirstBootstrapObjectId ||
        ((typtype = *static_cast<char*>(list_nth(elemlist, 3))) != TYPTYPE_BASE 
         && typtype != TYPTYPE_PSEUDO && typtype != TYPTYPE_SET && typtype != TYPTYPE_UNDEFINE))
        return false;

    u_sess->upg_cxt.Inplace_upgrade_next_pg_type_oid = typeoid;
    u_sess->upg_cxt.Inplace_upgrade_next_array_pg_type_oid = arraytypeid;
    u_sess->cmd_cxt.TypeCreateType = typtype;

    return true;
}

static bool check_and_assign_namespace_oids(List* elemlist)
{
    if (list_length(elemlist) != NAMESPACE_OID_LIST_LENGTH)
        return false;

    Oid namespaceid = InvalidOid;

    if ((namespaceid = atooid(static_cast<char*>(list_nth(elemlist, 1)))) >= FirstBootstrapObjectId)
        return false;

    u_sess->upg_cxt.Inplace_upgrade_next_pg_namespace_oid = namespaceid;

    return true;
}

static bool check_and_assign_general_oids(List* elemlist)
{
    if (list_length(elemlist) != GENERAL_OID_LIST_LENGTH)
        return false;

    Oid generalid = InvalidOid;

    if ((generalid = atooid(static_cast<char*>(list_nth(elemlist, 1)))) >= FirstBootstrapObjectId)
        return false;

    u_sess->upg_cxt.Inplace_upgrade_next_general_oid = generalid;

    return true;
}

/*
 * @@GaussDB@@
 * Brief			: Get the number of right-format-channel in a replconninfo.
 * Description		: Check each channel of a replconninfo, and return the number of the right-format ones.
 */
static int GetLengthAndCheckReplConn(const char* ConnInfoList)
{
    int repl_len = 0;
    char* ReplStr = NULL;
    char* token = NULL;
    char* tmp_token = NULL;

    if (NULL == ConnInfoList) {
        return repl_len;
    } else {
        ReplStr = pstrdup(ConnInfoList);
        if (NULL == ReplStr) {
            ereport(LOG, (errmsg("ConnInfoList is null")));
            return repl_len;
        }
        token = strtok_r(ReplStr, ",", &tmp_token);
        while (token != NULL) {
            if (CheckReplChannel(token)) {
                repl_len++;
            }

            token = strtok_r(NULL, ",", &tmp_token);
        }
    }

    pfree(ReplStr);
    return repl_len;
}

static bool check_ss_interconnect_type(char **newval, void **extra, GucSource source)
{
    return (strcmp("TCP", *newval) == 0 || strcmp("RDMA", *newval) == 0 || strcmp("UBC", *newval) == 0 ||
            strcmp("SHM", *newval) == 0);
}

static const char *SkipSsShmUbCpuBindSpace(const char *p)
{
    while (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r') {
        p++;
    }
    return p;
}

static bool ParseSsShmUbCpuBindLong(const char *start, const char *end, long *out)
{
    char *parseEnd = NULL;
    const char *p = SkipSsShmUbCpuBindSpace(start);

    errno = 0;
    long val = strtol(p, &parseEnd, DECIMAL_BASE);
    if (parseEnd == p || errno == ERANGE || val < INT_MIN || val > INT_MAX) {
        return false;
    }
    parseEnd = (char *)SkipSsShmUbCpuBindSpace(parseEnd);
    if (parseEnd != end) {
        return false;
    }
    *out = val;
    return true;
}

static bool AppendSsShmUbCpuBindRange(long lo, long hi, int *count)
{
    int ncpus = get_nprocs_conf();

    if (lo > hi) {
        return false;
    }
    for (long id = lo; id <= hi; id++) {
        if (id < 0 || id >= (long)ncpus || *count >= DMS_SHM_UB_CPU_BIND_EXPAND_CAP) {
            return false;
        }
        (*count)++;
    }
    return true;
}

static bool ParseSsShmUbCpuBindToken(const char *start, const char *end, int *count)
{
    const char *left = SkipSsShmUbCpuBindSpace(start);
    const char *right = end;
    const char *tilde = NULL;
    long lo = 0;
    long hi = 0;
    long val = 0;
    int ncpus = get_nprocs_conf();

    while (right > left && (*(right - 1) == ' ' || *(right - 1) == '\t' ||
        *(right - 1) == '\n' || *(right - 1) == '\r')) {
        right--;
    }
    if (left == right) {
        return false;
    }

    tilde = (const char *)memchr(left, '~', (size_t)(right - left));
    if (tilde == NULL) {
        if (!ParseSsShmUbCpuBindLong(left, right, &val)) {
            return false;
        }
        if (val != -1L && (val < 0 || val >= (long)ncpus)) {
            return false;
        }
        if (*count >= DMS_SHM_UB_CPU_BIND_EXPAND_CAP) {
            return false;
        }
        (*count)++;
        return true;
    }

    if (memchr(tilde + 1, '~', (size_t)(right - tilde - 1)) != NULL ||
        !ParseSsShmUbCpuBindLong(left, tilde, &lo) ||
        !ParseSsShmUbCpuBindLong(tilde + 1, right, &hi)) {
        return false;
    }
    return AppendSsShmUbCpuBindRange(lo, hi, count);
}

static bool ParseSsShmUbCpuBindValue(const char *start, const char *end)
{
    const char *tokenStart = start;
    int count = 0;

    if (start == end) {
        return true;
    }
    while (tokenStart <= end) {
        const char *tokenEnd = (const char *)memchr(tokenStart, ',', (size_t)(end - tokenStart));
        if (tokenEnd == NULL) {
            tokenEnd = end;
        }
        if (!ParseSsShmUbCpuBindToken(tokenStart, tokenEnd, &count)) {
            return false;
        }
        if (tokenEnd == end) {
            break;
        }
        tokenStart = tokenEnd + 1;
    }
    return true;
}

static bool check_ss_shm_ub_comm_cpu_bind(char** newval, void** extra, GucSource source)
{
    (void)extra;
    (void)source;
    if (newval == NULL || *newval == NULL || **newval == '\0') {
        return true;
    }
    const char *s = SkipSsShmUbCpuBindSpace(*newval);
    if (*s != '[') {
        GUC_check_errdetail("Value must start with '['.");
        return false;
    }
    s++;
    const char *rb = strchr(s, ']');
    if (rb == NULL) {
        GUC_check_errdetail("Value must end with ']'.");
        return false;
    }
    if ((size_t)(rb - s) >= DMS_SHM_UB_CPU_BIND_INNER_MAX) {
        GUC_check_errdetail("Value inside brackets is too long.");
        return false;
    }
    if (*SkipSsShmUbCpuBindSpace(rb + 1) != '\0') {
        GUC_check_errdetail("Unexpected characters after ']'.");
        return false;
    }
    for (const char *p = s; p < rb; p++) {
        if (*p == ' ' || *p == '\t' || *p == ',' || *p == '~' || *p == '-' ||
            (*p >= '0' && *p <= '9')) {
            continue;
        }
        GUC_check_errdetail("Unexpected character '%c' inside brackets; "
            "allowed: digits, commas, tildes, minus, spaces.", *p);
        return false;
    }
    if (!ParseSsShmUbCpuBindValue(s, rb)) {
        GUC_check_errdetail("CPU bind value is invalid.");
        return false;
    }
    return true;
}

static bool check_ss_rdma_work_config(char** newval, void** extra, GucSource source)
{
    if(**newval == '\0') {
        return true;
    }
    
    char* str = *newval;
    bool parsing = false;
    int cnt = 0;
    const int len = strlen(str);

    for (int i = 0; i < len; i++) {
        if (isdigit(str[i])) {
            if (!parsing) {
                cnt++;
                parsing = true;
            }
        } else if (isspace(str[i])) {
            parsing = false;
        } else {
            return false;
        }
    }
    if (cnt == 2) {
        return true;
    }
    return false;
}

extern bool check_special_character(char c);

static bool check_ss_ock_log_path(char **newval, void **extra, GucSource source)
{
    if (newval == NULL || *newval == NULL || **newval == '\0') {
        return true;
    }

    char *absPath;
    absPath = pstrdup(*newval);

    int len = strlen(absPath);
    for (int i = 0; i < len; i++) {
        if (!check_special_character(absPath[i]) || isspace(absPath[i])) {
            ereport(ERROR, (errmsg("Special character \"%c\" can not used.", absPath[i])));
            return false;
        }
    }

    char realPath[PATH_MAX + 1] = {0};
    if (realpath(*newval, realPath) == NULL) {
        ereport(ERROR, (errmsg("Fail to realpath config param ss_ock_log_path.")));
        return false;
    }

    return true;
}

static bool check_ss_dss_vg_name(char** newval, void** extra, GucSource source)
{
    char *ReplStr = NULL;
    char *ptr = NULL;
    if (newval == NULL || *newval == NULL || **newval == '\0') {
        return true;
    }

    ReplStr = pstrdup(*newval);
    if (*ReplStr == '+') {
        ptr = ReplStr;
        while (*ptr != '\0') {
            if (*ptr == '/') {
                break;
            }
            ptr++;
        }
        if (*ptr == '\0') {
            pfree(ReplStr);
            return true;
        }
    }
    ereport(ERROR, (errmsg("DSS vg name must start with '+' and not comtain '\\'.")));
    pfree(ReplStr);
    return false;
}

static inline bool check_str_is_digit(char* s)
{
    if (s == NULL) {
        return false;
    }

    int len = strlen(s);
    for (int i = 0; i < len; ++i) {
        if (!isdigit((unsigned char)(s[i]))) {
            return false;
        }
    }
    return true;
}

static bool check_every_interconnect_url(char* url)
{
    List* l = NULL;
    const int URL_PART_NUM = 3;
    if (!SplitIdentifierString(url, ':', &l) || list_length(l) != URL_PART_NUM) {
        return false;
    }

    char* instId = (char*)linitial(l);
    char* ip = (char*)lsecond(l);
    char* port = (char*)lthird(l);

    if (!check_str_is_digit(instId)) {
        return false; 
    }
    if (!check_str_is_digit(port)) {
        return false;
    }

    List* lp = NULL;
    ListCell* cell = NULL;
    char *ipNum = NULL;
    const int IP_PART_NUM = 4;
    if (!SplitIdentifierString(ip, '.', &lp) || list_length(lp) != IP_PART_NUM) {
        return false;
    }

    foreach(cell, lp) {
        ipNum = (char*)lfirst(cell);
        if (!check_str_is_digit(ipNum)) {
            return false;
        }
    }
    return true;
}

static bool check_ss_interconnect_url_list_valid(List *l)
{
    char* port = NULL;
    ListCell* cell = NULL;

    foreach(cell, l) {
        port = (char*)lfirst(cell);
        if (!check_every_interconnect_url(port)) {
            return false;
        }
    }
    return true;
}

static bool check_ss_interconnect_url(char **newval, void **extra, GucSource source)
{
    if (!ENABLE_DMS) {
        return true;
    }
    
    if (newval == NULL || *newval == NULL || **newval == '\0') {
        ereport(ERROR, (errmsg("ss_interconnect_url cannot be NULL.")));
        return false;
    }

    char* replStr = NULL;
    List* l = NULL;
    replStr = pstrdup(*newval);

    if (!SplitIdentifierString(replStr, ',', &l)) {
        return false;
    }

    if (list_length(l) == 0 || list_length(l) > DMS_MAX_INSTANCE) {
        return false;
    }

    if (!check_ss_interconnect_url_list_valid(l)) {
        return false;
    }

    pfree(replStr);
    return true;
}

static bool check_ss_dss_conn_path(char** newval, void** extra, GucSource source)
{
    char *ReplStr = NULL;
    int strlen = sizeof("UDS:") - 1;
    if (newval == NULL || *newval == NULL || **newval == '\0') {
        ereport(ERROR, (errmsg("DSS conn path can not be NULL.")));
        return false;
    }

    canonicalize_path(*newval);
    ReplStr = pstrdup(*newval);
    if (strncmp(ReplStr, "UDS:", strlen) != 0) {
        ereport(ERROR, (errmsg("DSS conn path format: \"UDS:socket_domain\"")));
        return false;
    }

    if (!ENABLE_DSS) {
        return true;
    }
    
    ReplStr = ReplStr + strlen;
    if (is_absolute_path(ReplStr)) {
        return true;
    } else {
        ereport(ERROR, (errmsg("DSS conn path must be absolute path.")));
    }
    return false;
}

static bool check_ss_enable_ssl(bool *newval, void **extra, GucSource source)
{
    if (!*newval) {
        ereport(WARNING, (errmsg("The SSL connection will be disabled during build, which brings security risks.")));
    }
    return true;
}

#ifdef USE_ASSERT_CHECKING
static void assign_ss_enable_verify_page(bool newval, void *extra)
{
    g_instance.attr.attr_storage.dms_attr.enable_verify_page = newval;
}
#endif

static bool check_ss_txnstatus_cache_size(int* newval, void** extra, GucSource source)
{
    if (*newval == 0) {
        return true;
    }

    const int minval = 8192;
    if (*newval < minval) {
        ereport(ERROR, (errmsg("ss_txnstatus_cache_size set as %d, should be >8192 or 0.", *newval)));
        return false;
    }

    if (*newval % NUM_TXNSTATUS_CACHE_PARTITIONS != 0) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("ss_txnstatus_cache_size should be multiple of partition number 256.")));
        return false;
    }
    return true;
}

static void assign_recovery_parallelism(int newval, void* extra)
{
    if (IsUnderPostmaster && !(t_thrd.role == STARTUP && t_thrd.is_inited)) {
        return;
    }
    g_instance.attr.attr_storage.real_recovery_parallelism = newval;
}

#ifndef ENABLE_MULTIPLE_NODES

static void assign_dcf_election_timeout(int newval, void* extra)
{
    u_sess->attr.attr_storage.dcf_attr.dcf_election_timeout = newval;
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid)
        dcf_set_param("ELECTION_TIMEOUT", std::to_string(newval).c_str());
}

static void assign_dcf_auto_elc_priority_en(int newval, void* extra)
{
    u_sess->attr.attr_storage.dcf_attr.dcf_auto_elc_priority_en = newval;
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid)
        dcf_set_param("AUTO_ELC_PRIORITY_EN", std::to_string(newval).c_str());
}

static void assign_dcf_election_switch_threshold(int newval, void* extra)
{
    u_sess->attr.attr_storage.dcf_attr.dcf_election_switch_threshold = newval;
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid)
        dcf_set_param("ELECTION_SWITCH_THRESHOLD", std::to_string(newval).c_str());
}

static void assign_dcf_run_mode(int newval, void* extra)
{
    u_sess->attr.attr_storage.dcf_attr.dcf_run_mode = newval;
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid)
        dcf_set_param("RUN_MODE", std::to_string(newval).c_str());
}

static void assign_dcf_log_level(const char* newval, void* extra)
{
    if (newval == nullptr)
        return;
    u_sess->attr.attr_storage.dcf_attr.dcf_log_level = const_cast<char*>(newval);
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid)
        dcf_set_param("LOG_LEVEL", const_cast<char*>(newval));
}

static void assign_dcf_majority_groups(const char* newval, void* extra)
{
    if (newval == nullptr)
        return;
    u_sess->attr.attr_storage.dcf_attr.dcf_majority_groups = const_cast<char*>(newval);
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid)
        dcf_set_param("MAJORITY_GROUPS", const_cast<char*>(newval));
}

static void assign_dcf_max_log_file_size(int newval, void* extra)
{
    u_sess->attr.attr_storage.dcf_attr.dcf_max_log_file_size = newval;
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid) {
        uint64_t dcf_guc_param = newval;
        dcf_set_param("MAX_LOG_FILE_SIZE", std::to_string(dcf_guc_param).c_str());
    }
}

static void assign_dcf_flow_control_cpu_threshold(int newval, void* extra)
{
    u_sess->attr.attr_storage.dcf_attr.dcf_flow_control_cpu_threshold = newval;
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid)
        dcf_set_param("FLOW_CONTROL_CPU_THRESHOLD", std::to_string(newval).c_str());
}

static void assign_dcf_flow_control_net_queue_message_num_threshold(int newval, void* extra)
{
    u_sess->attr.attr_storage.dcf_attr.dcf_flow_control_net_queue_message_num_threshold = newval;
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid)
        dcf_set_param("FLOW_CONTROL_NET_QUEUE_MESSAGE_NUM_THRESHOLD", std::to_string(newval).c_str());
}

static void assign_dcf_flow_control_disk_rawait_threshold(int newval, void* extra)
{
    u_sess->attr.attr_storage.dcf_attr.dcf_flow_control_disk_rawait_threshold = newval;
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid)
        dcf_set_param("FLOW_CONTROL_DISK_RAWAIT_THRESHOLD", std::to_string(newval).c_str());
}

static void assign_dcf_log_backup_file_count(int newval, void* extra)
{
    u_sess->attr.attr_storage.dcf_attr.dcf_log_backup_file_count = newval;
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid)
        dcf_set_param("LOG_BACKUP_FILE_COUNT", std::to_string(newval).c_str());
}

static void assign_dcf_flow_control_rto(int newval, void *extra)
{
    int oldval = u_sess->attr.attr_storage.target_rto;
    // used in realtime-build log ctrl
    if (ENABLE_DMS && !SS_DISASTER_CLUSTER && t_thrd.proc_cxt.MyProcPid == PostmasterPid) {
        // clean realtime-build log ctrl cache, before realtime-build log ctrl enable.
        if (g_instance.dms_cxt.dmsInited && SS_PRIMARY_MODE && oldval == 0 && newval > 0) {
            g_instance.dms_cxt.SSRecoveryInfo.realtimeBuildLogCtrlStatus = DISABLE;
            SpinLockInit(&g_instance.dms_cxt.SSRecoveryInfo.sleepTimeSyncLock);
            g_instance.dms_cxt.SSRecoveryInfo.globalSleepTime = 0;
            errno_t rc = memset_s(g_instance.dms_cxt.SSRecoveryInfo.rtBuildCtrl,
                                  sizeof(g_instance.dms_cxt.SSRecoveryInfo.rtBuildCtrl),
                                  0,
                                  sizeof(g_instance.dms_cxt.SSRecoveryInfo.rtBuildCtrl));
            securec_check(rc, "", "");
        }
        g_instance.attr.attr_storage.dms_attr.realtime_build_target_rto = newval;
        // make realtime-build logctrl disable, when recovery_time_target is set to 0;
        if (g_instance.dms_cxt.dmsInited && SS_PRIMARY_MODE && oldval > 0 && newval == 0) {
            g_instance.dms_cxt.SSRecoveryInfo.realtimeBuildLogCtrlStatus = DISABLE;
        }

        // notify nodes, start or stop realtime-build log ctrl.
        if (g_instance.dms_cxt.dmsInited && SS_PRIMARY_MODE && !SS_IN_REFORM &&
            ((oldval == 0 && newval > 0) || (oldval > 0 && newval == 0))) {
            SSBroadcastRealtimeBuildLogCtrlEnable(true);
        }
    }
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid) {
        dcf_set_param("DN_FLOW_CONTROL_RTO", std::to_string(newval).c_str());
    }
}

static void assign_dcf_flow_control_rpo(int newval, void *extra)
{
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid) {
        dcf_set_param("DN_FLOW_CONTROL_RPO", std::to_string(newval).c_str());
    }
}

#endif

static void assign_enable_ub_ha(bool newval, void *extra)
{
    if (newval) {
        return;
    }

    /* Worker GUC initialization must not disable global UB access. */
    if (t_thrd.proc_cxt.MyProcPid != PostmasterPid) {
        return;
    }

    g_instance.shmem_cxt.UBMemAccessEnabled.store(false, std::memory_order_release);

    if (!ENABLE_DMS || !g_instance.dms_cxt.dmsInited) {
        return;
    }
    if (pg_strcasecmp(g_instance.attr.attr_storage.dms_attr.interconnect_type, "SHM") != 0) {
        return;
    }

    int ret = dms_request_mes_shm_to_tcp_fallback(1);
    if (ret != DMS_SUCCESS) {
        ereport(WARNING,
            (errmsg("failed to request MES SHM to TCP fallback when enable_ub_ha is off, ret=%d", ret)));
    }
}

static void assign_ss_log_level(int newval, void *extra)
{
    g_instance.attr.attr_storage.dms_attr.sslog_level = newval;
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid) {
        unsigned long long val = (unsigned long long)newval;
        if (ENABLE_DMS) {
            DMSRefreshLogger("LOG_LEVEL", &val);
        }
        if (ENABLE_DSS) {
            DSSRefreshLogger("LOG_LEVEL", &val);
        }
    }
}

static void assign_ss_log_max_file_size(int newval, void *extra)
{
    g_instance.attr.attr_storage.dms_attr.sslog_max_file_size = newval;
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid) {
        unsigned long long val = (unsigned long long)newval * 1024;
        if (ENABLE_DMS) {
            DMSRefreshLogger("LOG_MAX_FILE_SIZE", &val);
        }
        if (ENABLE_DSS) {
            DSSRefreshLogger("LOG_MAX_FILE_SIZE", &val);
        }
    }
}

static void assign_ss_log_backup_file_count(int newval, void *extra)
{
    g_instance.attr.attr_storage.dms_attr.sslog_backup_file_count = newval;
    if (t_thrd.proc_cxt.MyProcPid == PostmasterPid) {
        unsigned long long val = (unsigned long long)newval;
        if (ENABLE_DMS) {
            DMSRefreshLogger("LOG_BACKUP_FILE_COUNT", &val);
        }
        if (ENABLE_DSS) {
            DSSRefreshLogger("LOG_BACKUP_FILE_COUNT", &val);
        }
    }
}

static void assign_vacuum_bulk_read_buffer_reallocate(int newval, void* extra)
{
    /* If pre_read_mem_cxt is NULL, it means we naver use heap bulk read, buffer will init later */
    if (u_sess->storage_cxt.max_vacuum_bulk_read_size <= newval && u_sess->pre_read_mem_cxt != NULL) {
        MemoryContext oldContext = MemoryContextSwitchTo(u_sess->pre_read_mem_cxt);
        /* It be safe to charge again */
        if (u_sess->storage_cxt.bulk_buf_vacuum != NULL) {
            pfree(u_sess->storage_cxt.bulk_buf_vacuum);
            u_sess->storage_cxt.bulk_buf_vacuum = (char*)palloc(newval * BLCKSZ); 
        }
        (void) MemoryContextSwitchTo(oldContext);
    }
    /* Whever we resize the buffer, we always record the max heap bulk extend size for farther compare*/
    u_sess->storage_cxt.max_vacuum_bulk_read_size = Max(u_sess->storage_cxt.max_vacuum_bulk_read_size, newval);
}

static void assign_heap_bulk_read_buffer_reallocate(int newval, void* extra)
{
    /* If pre_read_mem_cxt is NULL, it means we naver use heap bulk read, buffer will init later */
    if (u_sess->storage_cxt.max_heap_bulk_read_size <= newval && u_sess->pre_read_mem_cxt != NULL) {
        MemoryContext oldContext = MemoryContextSwitchTo(u_sess->pre_read_mem_cxt);
        /* It be safe to charge again */
        if (u_sess->storage_cxt.bulk_buf_read != NULL) {
            pfree(u_sess->storage_cxt.bulk_buf_read);
            u_sess->storage_cxt.bulk_buf_read = (char*)palloc(newval * BLCKSZ); 
        }
        (void) MemoryContextSwitchTo(oldContext);
    }
    /* Whever we resize the buffer, we always record the max heap bulk extend size for farther compare*/
    u_sess->storage_cxt.max_heap_bulk_read_size = Max(u_sess->storage_cxt.max_heap_bulk_read_size, newval);
}

static bool check_logical_decode_options_default(char** newval, void** extra, GucSource source)
{
    /*Check argument whether coming frmo SYATEM ALTER SET*/
    char* temp = *newval;
    int len = strlen(temp);
    char ch = (len > 0) ? temp[len-1] : '\0';
    if(QuoteCheckOut(temp)) {
        temp[len - 1] = '\0';
        temp++;
    }
    if (!LogicalDecodeParseOptionsDefault(temp, extra)) {
        GUC_check_errdetail("invalid parameter setting for loglical_decode_options_default");         
	if(len != 0) {
            (*newval)[len - 1] = ch;
        }
	return false;
    }
    if(len != 0) {
        (*newval)[len - 1] = ch;
    }
    return true;
}

static void assign_logical_decode_options_default(const char* newval, void* extra)
{
    u_sess->attr.attr_storage.logical_decode_options_default = extra;
}

static bool check_uwal_devices_path(char **newval, void **extra, GucSource source)
{
    if (source == PGC_S_DEFAULT) {
        return true;
    }
    if (g_instance.attr.attr_storage.enable_uwal) {
        if (newval == NULL || *newval == NULL || **newval == '\0') {
            ereport(ERROR, (errmsg("enabled uwal but uwal_devices_path is not configured")));
            return false;
        }
    }
    return true;
}

static bool check_uwal_log_path(char **newval, void **extra, GucSource source)
{
    if (source == PGC_S_DEFAULT) {
        return true;
    }
    if (g_instance.attr.attr_storage.enable_uwal) {
        if (newval == NULL || *newval == NULL || **newval == '\0') {
            ereport(ERROR, (errmsg("enabled uwal but uwal_log_path is not configured")));
            return false;
        }
    }
    return true;
}

static bool check_ss_work_thread_pool_attr(char** newval, void** extra, GucSource source)
{
    if (newval == NULL || *newval == NULL || **newval == '\0') {
        g_instance.attr.attr_storage.dms_attr.work_thread_pool_max_cnt = 0;
        return true;
    }

    char* replStr = NULL;
    replStr = pstrdup(*newval);

    if (!check_str_is_digit(replStr)) {
        ereport(ERROR, (errmsg("invalid parameter ss_work_thread_pool_attr:%s should be number",
            replStr)));
        pfree(replStr);
        return false;
    }

    int max_cnt = pg_strtoint32(replStr);
    if (max_cnt < SS_WORK_THREAD_POOL_MAX_CNT_LOWER ||
        max_cnt > SS_WORK_THREAD_POOL_MAX_CNT_UPPER) {
        ereport(ERROR, (errmsg("invalid parameter ss_work_thread_pool_attr:%s, max_cnt:%u should between "
            "SS_WORK_THREAD_POOL_MAX_CNT_LOWER:%u and SS_WORK_THREAD_POOL_MAX_CNT_UPPER:%u",
            replStr, max_cnt, SS_WORK_THREAD_POOL_MAX_CNT_LOWER, SS_WORK_THREAD_POOL_MAX_CNT_UPPER)));
        pfree(replStr);
        return false;
    }

    g_instance.attr.attr_storage.dms_attr.work_thread_pool_max_cnt = max_cnt;
    pfree(replStr);
    return true;
}

#ifdef USE_ASSERT_CHECKING
extern ss_dms_func_t g_ss_dms_func;
static bool parse_ss_fi_entry_list(char *value, uint32 *entry_list, uint32 *count)
{
    char* value_tmp = strdup(value);
    char *p = strtok(value_tmp, ",");
    while (p != NULL) {
        for (uint32 i = 0; i < strlen(p); i++) {
            if (!isdigit(p[i])) {
                ereport(ERROR, (errmsg("The para %s does not meet the environment(0 .. %d).", p, DDES_FI_ENTRY_END)));
                return false;
            }
        }
        uint32 entry_point = atoi(p);
        if (entry_point >= DDES_FI_ENTRY_END || entry_point < 0) {
            ereport(ERROR, (errmsg("%d is outside the valid range for parameter"
                "(0 .. %d).", entry_point, DDES_FI_ENTRY_END)));
            return false;
        }

        if (*count >= DDES_FI_ENTRY_COUNT) {
            ereport(ERROR, (errmsg("The number of fault points exceeds the maximum %d.", DDES_FI_ENTRY_COUNT)));
            return false;
        }

        entry_list[*count] = entry_point;
        *count = *count + 1;
        p = strtok(NULL, ",");
    }

    if (*count > 1) {
        std::set<uint32> s_entry_list;
        for (uint32 i = 0; i < *count; i++) {
            if (!s_entry_list.insert(entry_list[i]).second) {
                ereport(ERROR, (errmsg("set ss_fi_packet_loss_entries fail, duplicate fault points exist.")));
                return false;
            } 
        }
    }

    return true;
}

static bool check_ss_fi_packet_loss_entries(char** newval, void** extra, GucSource source)
{
    uint32 entry_list[DDES_FI_ENTRY_COUNT_PER_TYPE] = {0};
    uint32 count = 0;

    if (!g_ss_dms_func.inited || !g_instance.fi_ctx_init_finished) {
        return true;
    }

    if (!parse_ss_fi_entry_list(*newval, entry_list, &count)) {
        return false;
    }

    if (ss_fi_set_entries(DDES_FI_TYPE_PACKET_LOSS, entry_list, count) != DMS_SUCCESS) {
        ereport(WARNING, (errmsg("[DMS]set parameter ss_fi_packet_loss_entries fail")));
        return true;
    }
    return true;
}

static bool check_ss_fi_net_latency_entries(char** newval, void** extra, GucSource source)
{
    uint32 entry_list[DDES_FI_ENTRY_COUNT_PER_TYPE] = {0};
    uint32 count = 0;

    if (!g_ss_dms_func.inited || !g_instance.fi_ctx_init_finished) {
        return true;
    }

    if (!parse_ss_fi_entry_list(*newval, entry_list, &count)) {
        return false;
    }

    if (ss_fi_set_entries(DDES_FI_TYPE_NET_LATENCY, entry_list, count) != DMS_SUCCESS) {
        ereport(WARNING, (errmsg("[DMS]set parameter ss_fi_net_latency_entries fail")));
        return false;
    }
    return true;
}

static bool check_ss_fi_cpu_latency_entries(char** newval, void** extra, GucSource source)
{
    uint32 entry_list[DDES_FI_ENTRY_COUNT_PER_TYPE] = {0};
    uint32 count = 0;

    if (!g_ss_dms_func.inited) {
        return true;
    }

    if (!g_instance.fi_ctx_inited.exchange(true) && g_instance.shared_fi_ctx == NULL) {
        int32 shared_fi_ctx_size = ss_fi_get_context_size();
        if (shared_fi_ctx_size <= 0) {
            ereport(FATAL, (errmsg("failed to get fi context size")));
            return false;
        }
        g_instance.shared_fi_ctx = malloc(shared_fi_ctx_size);
        if (g_instance.shared_fi_ctx == NULL) {
            ereport(FATAL, (errmsg("failed to alloc fi context")));
            return false;
        }

        ss_fi_set_and_init_context(g_instance.shared_fi_ctx);
        g_instance.fi_ctx_init_finished = true;
    }

    if (!g_instance.fi_ctx_init_finished) {
        return true;
    }
    if (!parse_ss_fi_entry_list(*newval, entry_list, &count)) {
        return false;
    }

    if (ss_fi_set_entries(DDES_FI_TYPE_NET_LATENCY, entry_list, count) != DMS_SUCCESS) {
        ereport(WARNING, (errmsg("[DMS]set parameter ss_fi_net_latency_entries fail")));
        return false;
    }
    return true;
}

static bool check_ss_fi_process_fault_entries(char** newval, void** extra, GucSource source)
{
    uint32 entry_list[DDES_FI_ENTRY_COUNT_PER_TYPE] = {0};
    uint32 count = 0;

    if (!g_ss_dms_func.inited || !g_instance.fi_ctx_init_finished) {
        return true;
    }

    if (!parse_ss_fi_entry_list(*newval, entry_list, &count)) {
        return false;
    }

    if (ss_fi_set_entries(DDES_FI_TYPE_PROCESS_FAULT, entry_list, count) != DMS_SUCCESS) {
        ereport(WARNING, (errmsg("[DMS]set parameter ss_fi_process_fault_entries fail")));
        return false;
    }
    return true;
}

static bool check_ss_fi_custom_fault_entries(char** newval, void** extra, GucSource source)
{
    uint32 entry_list[DDES_FI_ENTRY_COUNT_PER_TYPE] = {0};
    uint32 count = 0;

    if (!g_ss_dms_func.inited || !g_instance.fi_ctx_init_finished) {
        return true;
    }

    if (!parse_ss_fi_entry_list(*newval, entry_list, &count)) {
        return false;
    }

    if (ss_fi_set_entries(DDES_FI_TYPE_CUSTOM_FAULT, entry_list, count) != DMS_SUCCESS) {
        ereport(WARNING, (errmsg("[DMS]set parameter ss_fi_custom_fault_entries fail")));
        return false;
    }
    return true;
}

static bool check_ss_fi_packet_loss_prob(int* newval, void** extra, GucSource source)
{
    int32 int_val;
    int_val = *newval;

    if (!g_ss_dms_func.inited || !g_instance.fi_ctx_init_finished) {
        return true;
    }

    if (ss_fi_set_entry_value(DDES_FI_TYPE_PACKET_LOSS, (unsigned int)int_val) != DMS_SUCCESS) {
        ereport(WARNING, (errmsg("[DMS]set parameter ss_fi_packet_loss_prob fail")));
        return false;
    }

    return true;
}

static bool check_ss_fi_net_latency_ms(int* newval, void** extra, GucSource source)
{
    int32 int_val;
    int_val = *newval;

    if (!g_ss_dms_func.inited || !g_instance.fi_ctx_init_finished) {
        return true;
    }

    if (ss_fi_set_entry_value(DDES_FI_TYPE_NET_LATENCY, (unsigned int)int_val) != DMS_SUCCESS) {
        ereport(WARNING, (errmsg("[DMS]set parameter ss_fi_net_latency_ms fail")));
        return false;
    }

    return true;
}

static bool check_ss_fi_cpu_latency_ms(int* newval, void** extra, GucSource source)
{
    int32 int_val;
    int_val = *newval;

    if (!g_ss_dms_func.inited || !g_instance.fi_ctx_init_finished) {
        return true;
    }

    if (ss_fi_set_entry_value(DDES_FI_TYPE_CPU_LATENCY, (unsigned int)int_val) != DMS_SUCCESS) {
        ereport(WARNING, (errmsg("[DMS]set parameter ss_fi_cpu_latency_ms fail")));
        return false;
    }

    return true;
}

static bool check_ss_fi_process_fault_prob(int* newval, void** extra, GucSource source)
{
    int32 int_val;
    int_val = *newval;

    if (!g_ss_dms_func.inited || !g_instance.fi_ctx_init_finished) {
        return true;
    }

    if (ss_fi_set_entry_value(DDES_FI_TYPE_PROCESS_FAULT, (unsigned int)int_val) != DMS_SUCCESS) {
        ereport(WARNING, (errmsg("[DMS]set parameter ss_fi_process_fault_prob fail")));
        return false;
    }

    return true;
}

static bool check_ss_fi_custom_fault_param(int* newval, void** extra, GucSource source)
{
    int32 int_val;
    int_val = *newval;

    if (!g_ss_dms_func.inited || !g_instance.fi_ctx_init_finished) {
        return true;
    }

    if (ss_fi_set_entry_value(DDES_FI_TYPE_CUSTOM_FAULT, (unsigned int)int_val) != DMS_SUCCESS) {
        ereport(WARNING, (errmsg("[DMS]set parameter ss_fi_custom_fault_param fail")));
        return false;
    }

    return true;
}
#endif

static bool check_xlog_archive_command(char** newval, void** extra, GucSource source)
{
    char xlogarchpath[MAXPGPATH * 2] = {'\0'};
    char* endsp = nullptr;
    int rc = 0;

    if (*newval == nullptr || **newval == '\0') {
        GUC_check_errdetail("Archive_command cannot be empty in runtime.");
        return false;
    }
    if ((int)strlen(*newval) + 1 > MAXPGPATH) {
        GUC_check_errdetail("Archive_command is too long. Please check and make sure it is correct.");
        return false;
    }
    rc = snprintf_s(xlogarchpath, MAXPGPATH * 2, MAXPGPATH * 2 - 1, "%s", *newval);
    securec_check_ss_c(rc, "\0", "\0");
    if ((endsp = strstr(xlogarchpath, "%f")) == NULL) {
        GUC_check_errdetail("Archive_command should be set with \"%%f\".");
        return false;
    }
    if ((endsp = strstr(xlogarchpath, "%p")) == NULL) {
        GUC_check_errdetail("Archive_command should be set with \"%%p\".");
        return false;
    }
    return true;
}

static bool check_xlog_archive_dest(char** newval, void** extra, GucSource source)
{
    if (is_dss_file(*newval)) {
        GUC_check_errdetail("Do not allow set archive log path to a shared storage path. "
            "The first character of archive_dest is illegal.");
        return false;
    }

    return true;
}

static bool check_enable_mmap_guc(bool* newval, void** extra, GucSource source)
{
#ifdef __x86_64__
    if (*newval) {
        GUC_check_errdetail("MMap only support in arm.");
        return false;
    }
    return true;
#endif
    return true;
}

static bool check_vbp_chunk_size_guc(int* newval, void** extra, GucSource source)
{
    (void)extra;
    (void)source;

    if (*newval < VECTOR_BUFFER_MIN_CHUNK_SIZE_KB || ((*newval & (*newval - 1)) != 0)) {
        GUC_check_errdetail("vbp_chunk_size must be a power of two and at least 1024kB.");
        return false;
    }
    return true;
}

static bool check_vbp_hash_partitions_guc(int* newval, void** extra, GucSource source)
{
    (void)extra;
    (void)source;

    if (*newval <= 0 || ((*newval & (*newval - 1)) != 0)) {
        GUC_check_errdetail("vbp_hash_partitions must be a positive power of two.");
        return false;
    }
    return true;
}

static void AssignSmbBuffers(int newval, void* extra)
{
    if (!g_instance.smb_cxt.use_smb) {
        g_instance.smb_cxt.use_smb = (newval != 0);
    }
}
