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
/*-------------------------------------------------------------------------
 *
 * merge.c: merge FULL and incremental backups
 *
 * Copyright (c) 2018-2019, Postgres Professional
 *
 *-------------------------------------------------------------------------
 */

#include "pg_probackup.h"

#include <sys/stat.h>
#include <unistd.h>

#include "thread.h"
#include "common/fe_memutils.h"
#include "storage/file/fio_device.h"

typedef struct
{
    parray  *merge_filelist;
    parray  *parent_chain;

    pgBackup    *dest_backup;
    pgBackup    *full_backup;

    const char	*full_database_dir;
    const char	*full_external_prefix;
    const char  *full_dss_dir;

    //  size_t  in_place_merge_bytes;
    bool    compression_match;
    bool    program_version_match;
    bool        use_bitmap;
    bool        is_retry;

    /*
     * Return value from the thread.
     * 0 means there is no error, 1 - there is an error.
     */
    int     ret;
} merge_files_arg;


static void *merge_files(void *arg);
static void do_in_place_merge(merge_files_arg *arguments,
                              pgFile *dest_file,
                              pgFile *tmp_file,
                              bool *iscontinue);
static void
reorder_external_dirs(pgBackup *to_backup, parray *to_external,
                                            parray *from_external);
static int
get_external_index(const char *key, const parray *list);

static void
merge_data_file(parray *parent_chain, pgBackup *full_backup,
                                pgBackup *dest_backup, pgFile *dest_file, 
                                pgFile *tmp_file, const char *full_database_dir, const char *full_dss_dir,
                                bool use_bitmap, bool is_retry);

static void
merge_non_data_file(parray *parent_chain, pgBackup *full_backup,
                                        pgBackup *dest_backup, pgFile *dest_file,
                                        pgFile *tmp_file, const char *full_database_dir,
                                        const char *full_dss_dir, const char *full_external_prefix);
static pgBackup* find_dest_backup(parray *backups, time_t backup_id);
static pgBackup *check_dest_backup(parray *backups,
                                   pgBackup *full_backup);
static void handle_incr_chains(pgBackup *dest_backup, parray *merge_list);
static pgBackup* find_full_backup(pgBackup *dest_backup, parray *backups);
static void validate_parent_chain(parray *parent_chain, pgBackup *dest_backup);
static void get_backup_files(pgBackup *dest_backup,
                             pgBackup *full_backup,
                             char *full_external_prefix,
                             char *full_database_dir,
                             char *full_dss_dir,
                             parray *dest_externals,
                             parray *full_externals,
                             parray *parent_chain);
static void threads_handle(pgBackup *dest_backup,
                           pgBackup *full_backup,
                           char *full_external_prefix,
                           char *full_database_dir,
                           char *full_dss_dir,
                           pthread_t *threads,
                           merge_files_arg *threads_args,
                           parray *parent_chain,
                           bool compression_match,
                           bool program_version_match,
                           bool is_retry,
                           parray *result_filelist);
static void del_full_backup_files(pgBackup *dest_backup,
                                  pgBackup *full_backup,
                                  const char *full_database_dir,
                                  const char *full_dss_dir,
                                  parray *full_externals);
static void merge_rename(pgBackup *dest_backup,
                         pgBackup *full_backup,
                         pthread_t *threads,
                         merge_files_arg *threads_args,
                         parray *result_filelist,
                         parray *dest_externals,
                         parray *full_externals,
                         parray *parent_chain);
static void forward_compatibility_check(parray *parent_chain);
static void CheckMergeSiblings(parray *backups, pgBackup *fullBackup, pgBackup *destBackup);
static void OrphanDanglingBackups(void);

/*
 * Implementation of MERGE command.
 *
 * - Find target and its parent full backup
 * - Merge data files of target, parent and intermediate backups
 * - Remove unnecessary files, which doesn't exist in the target backup anymore
 */
void
do_merge(time_t backup_id)
{
    parray  *backups;
    parray  *merge_list = parray_new();
    pgBackup   *dest_backup = NULL;
    pgBackup   *full_backup = NULL;

    
    if (current.media_type == MEDIA_TYPE_OSS) {
        elog(ERROR, "Not supported when specifying S3 options");
    }

    if (backup_id == INVALID_BACKUP_ID)
        elog(ERROR, "required parameter is not specified: --backup-id");

    if (instance_name == NULL)
        elog(ERROR, "required parameter is not specified: --instance");

    elog(INFO, "Merge started");

    /* Get list of all backups sorted in order of descending start time */
    backups = catalog_get_backup_list(instance_name, INVALID_BACKUP_ID);

    /* Find destination backup */
    dest_backup = find_dest_backup(backups, backup_id);
    if (dest_backup == NULL) {
        elog(ERROR, "Target backup %s was not found", base36enc(backup_id));
    }

    /* It is possible to use FULL backup as target backup for merge.
    * There are two possible cases:
    * 1. The user want to merge FULL backup with closest incremental backup.
    *   In this case we must find suitable destination backup and merge them.
    *
    * 2. Previous merge has failed after destination backup was deleted,
    *    but before FULL backup was renamed:
    * Example A:
    *   PAGE2_1 OK
    *   FULL2   OK
    *   PAGE1_1 MISSING/DELETING <-
    *   FULL1   MERGED/MERGING
    */
    if (dest_backup->backup_mode == BACKUP_MODE_FULL) {
        full_backup = dest_backup;
        dest_backup = NULL;
        elog(INFO, "Merge target backup %s is full backup",
            base36enc(full_backup->start_time));

        /* sanity */
        if (full_backup->status == BACKUP_STATUS_DELETING) {
            elog(ERROR, "Backup %s has status: %s",
                base36enc(full_backup->start_time),
                status2str(full_backup->status));
        }

        dest_backup = check_dest_backup(backups, full_backup);
    } else {
        /*
        * Legal Case #1:
        *   PAGE2 OK <- target
        *   PAGE1 OK
        *   FULL OK
        * Legal Case #2:
        *   PAGE2 MERGING <- target
        *   PAGE1 MERGING
        *   FULL MERGING
        * Legal Case #3:
        *   PAGE2 MERGING <- target
        *   PAGE1 DELETING
        *   FULL MERGED
        * Legal Case #4:
        *   PAGE2 MERGING <- target
        *   PAGE1 missing
        *   FULL MERGED
        * Legal Case #5:
        *   PAGE2 DELETING <- target
        *   FULL MERGED
        * Legal Case #6:
        *   PAGE2 MERGING <- target
        *   PAGE1 missing
        *   FULL MERGED
        * Illegal Case #7:
        *   PAGE2 MERGING <- target
        *   PAGE1 missing
        *   FULL MERGING
        */

        if (dest_backup->status == BACKUP_STATUS_MERGING ||
            dest_backup->status == BACKUP_STATUS_DELETING) {
            elog(WARNING, "Rerun unfinished merge for backup %s",
                base36enc(dest_backup->start_time));
        }

        full_backup = find_full_backup(dest_backup, backups);
    }

    /* sanity */
    if (full_backup == NULL) {
        elog(ERROR, "Parent full backup for the given backup %s was not found",
            base36enc(backup_id));
    }

    /* At this point NULL as dest_backup is allowed only in case of full backup
    * having status MERGED */
    if (dest_backup == NULL && full_backup->status != BACKUP_STATUS_MERGED) {
        elog(ERROR, "Cannot run merge for full backup %s",
            base36enc(full_backup->start_time));
    }

    /* sanity */
    if (full_backup->status != BACKUP_STATUS_OK &&
        full_backup->status != BACKUP_STATUS_DONE &&
        /* It is possible that previous merging was interrupted */
        full_backup->status != BACKUP_STATUS_MERGED &&
        full_backup->status != BACKUP_STATUS_MERGING) {
        elog(ERROR, "Backup %s has status: %s",
            base36enc(full_backup->start_time), status2str(full_backup->status));
    }

    /*
     * Cumulative incremental backups allow a FULL backup to have several
     * direct children. In-place merge rewrites the FULL backup, so merging
     * is only allowed into the newest branch; older sibling branches become
     * unrestorable and are marked ORPHAN after the merge.
     */
    if (dest_backup != NULL) {
        CheckMergeSiblings(backups, full_backup, dest_backup);
    }

    handle_incr_chains(dest_backup, merge_list);

    /* Add FULL backup */
    parray_append(merge_list, full_backup);

    /* Lock merge chain */
    catalog_lock_backup_list(merge_list, parray_num(merge_list) - 1, 0, true, true);

    /* do actual merge */
    merge_chain(merge_list, full_backup, dest_backup);

    pgBackupValidate(full_backup, NULL);
    if (full_backup->status == BACKUP_STATUS_CORRUPT) {
        elog(ERROR, "Merging of backup %s failed", base36enc(backup_id));
    }

    /* sibling branches of the consumed FULL backup are now unrestorable */
    OrphanDanglingBackups();

    /* cleanup */
    parray_walk(backups, pgBackupFree);
    parray_free(backups);
    parray_free(merge_list);

    elog(INFO, "Merge of backup %s completed", base36enc(backup_id));
}

/*
 * With cumulative incremental backups a FULL backup may have several direct
 * children. Since merge consumes the FULL backup in place, it is only allowed
 * when dest is the newest among those children: merging an older child would
 * silently invalidate newer restore points. Older siblings are reported here
 * and marked ORPHAN by OrphanDanglingBackups() once the merge is done.
 */
static void CheckMergeSiblings(parray *backups, pgBackup *fullBackup, pgBackup *destBackup)
{
    size_t i;

    for (i = 0; i < parray_num(backups); i++) {
        pgBackup   *backup = (pgBackup *) parray_get(backups, i);
        pgBackup   *walker;
        bool        onDestChain = false;

        if (backup->parent_backup != fullBackup->start_time) {
            continue;
        }

        if (backup->status != BACKUP_STATUS_OK &&
            backup->status != BACKUP_STATUS_DONE) {
            continue;
        }

        /* skip ancestors of dest (including dest itself) */
        for (walker = destBackup; walker != NULL; walker = walker->parent_backup_link) {
            if (walker->start_time == backup->start_time) {
                onDestChain = true;
                break;
            }
        }
        if (onDestChain) {
            continue;
        }

        if (backup->start_time > destBackup->start_time) {
            char *destId = base36enc_dup(destBackup->start_time);
            char *fullId = base36enc_dup(fullBackup->start_time);

            elog(ERROR, "Cannot merge backup %s into FULL backup %s: "
                 "newer backup %s also depends on this FULL backup. "
                 "Merge the newest one instead, or delete it first",
                 destId, fullId, base36enc(backup->start_time));
        }

        elog(WARNING, "Backup %s (with descendants) also depends on FULL backup %s "
             "and will be marked as ORPHAN after the merge",
             base36enc(backup->start_time), base36enc_dup(fullBackup->start_time));
    }
}

/*
 * Mark as ORPHAN every OK/DONE backup whose parent no longer exists in the
 * catalog (e.g. sibling branches whose FULL backup was consumed by merge).
 */
static void OrphanDanglingBackups(void)
{
    parray *backups = catalog_get_backup_list(instance_name, INVALID_BACKUP_ID);
    size_t  i;

    for (i = 0; i < parray_num(backups); i++) {
        pgBackup   *backup = (pgBackup *) parray_get(backups, i);
        if (backup->parent_backup == INVALID_BACKUP_ID) {
            continue;
        }

        if (backup->status != BACKUP_STATUS_OK &&
            backup->status != BACKUP_STATUS_DONE) {
            continue;
        }

        if (find_dest_backup(backups, backup->parent_backup) != NULL) {
            continue;
        }

        backup->status = BACKUP_STATUS_ORPHAN;
        write_backup(backup, true);
        elog(WARNING, "Backup %s is marked as ORPHAN: its parent %s no longer exists",
             base36enc_dup(backup->start_time), base36enc(backup->parent_backup));
    }

    parray_walk(backups, pgBackupFree);
    parray_free(backups);
}

static pgBackup* find_dest_backup(parray *backups, time_t backup_id)
{
    size_t i = 0;
    pgBackup *dest_backup = NULL;

    /* Find destination backup first */
    for (i = 0; i < parray_num(backups); i++)
    {
        pgBackup   *backup = (pgBackup *) parray_get(backups, i);

        /* found target */
        if (backup->start_time == backup_id)
        {
            /* sanity */
            if (backup->status != BACKUP_STATUS_OK &&
                backup->status != BACKUP_STATUS_DONE &&
                /* It is possible that previous merging was interrupted */
                backup->status != BACKUP_STATUS_MERGING &&
                backup->status != BACKUP_STATUS_MERGED &&
                backup->status != BACKUP_STATUS_DELETING)
                elog(ERROR, "Backup %s has status: %s",
                base36enc(backup->start_time), status2str(backup->status));

            dest_backup = backup;
            break;
        }
    }

    /*
    * Handle the case of crash right after deletion of the target
    * incremental backup. We still can recover from this.
    * Iterate over backups and look for the FULL backup with
    * MERGED status, that has merge-target-id eqial to backup_id.
    */
    if (dest_backup == NULL)
    {
        for (i = 0; i < parray_num(backups); i++)
        {
            pgBackup   *backup = (pgBackup *) parray_get(backups, i);

            if (backup->status == BACKUP_STATUS_MERGED &&
            backup->merge_dest_backup == backup_id)
            {
                dest_backup = backup;
                break;
            }
        }
    }

    return dest_backup;
}

static pgBackup *check_dest_backup(parray *backups,
                                   pgBackup *full_backup)
{
    size_t i = 0;
    pgBackup *dest_backup = NULL;

    /* Case #1 */
    if (full_backup->status == BACKUP_STATUS_OK ||
        full_backup->status == BACKUP_STATUS_DONE)
    {
        /* Check the case of FULL backup having more than one direct children */
        if (is_prolific(backups, full_backup))
            elog(ERROR, "Merge target is full backup and has multiple direct children, "
            "you must specify child backup id you want to merge with");

        elog(LOG, "Looking for closest incremental backup to merge with");

        /* Look for closest child backup */
        for (i = 0; i < parray_num(backups); i++)
        {
            pgBackup   *backup = (pgBackup *) parray_get(backups, i);

            /* skip unsuitable candidates */
            if (backup->status != BACKUP_STATUS_OK &&
                backup->status != BACKUP_STATUS_DONE)
                continue;

            if (backup->parent_backup == full_backup->start_time)
            {
                dest_backup = backup;
                break;
            }
        }

        /* sanity */
        if (dest_backup == NULL)
            elog(ERROR, "Failed to find merge candidate, "
                "backup %s has no valid children",
                base36enc(full_backup->start_time));

    }
    /* Case #2 */
    else if (full_backup->status == BACKUP_STATUS_MERGING)
    {
        /*
        * MERGING - merge was ongoing at the moment of crash.
        * We must find destination backup and rerun merge.
        * If destination backup is missing, then merge must be aborted,
        * there is no recovery from this situation.
        */

        if (full_backup->merge_dest_backup == INVALID_BACKUP_ID)
            elog(ERROR, "Failed to determine merge destination backup");

        /* look up destination backup */
        for (i = 0; i < parray_num(backups); i++)
        {
            pgBackup   *backup = (pgBackup *) parray_get(backups, i);

            if (backup->start_time == full_backup->merge_dest_backup)
            {
                dest_backup = backup;
                break;
            }
        }
        if (!dest_backup)
        {
            char *tmp_backup_id = base36enc_dup(full_backup->start_time);
            elog(ERROR, "Full backup %s has unfinished merge with missing backup %s",
                tmp_backup_id,
                base36enc(full_backup->merge_dest_backup));
            pg_free(tmp_backup_id);
        }
    }
    else if (full_backup->status == BACKUP_STATUS_MERGED)
    {
        /*
        * MERGED - merge crashed after files were transfered, but
        * before rename could take place.
        * If destination backup is missing, this is ok.
        * If destination backup is present, then it should be deleted.
        * After that FULL backup must acquire destination backup ID.
        */

        /* destination backup may or may not exists */
        for (i = 0; i < parray_num(backups); i++)
        {
            pgBackup   *backup = (pgBackup *) parray_get(backups, i);

            if (backup->start_time == full_backup->merge_dest_backup)
            {
                dest_backup = backup;
                break;
            }
        }
        if (!dest_backup)
        {
            char *tmp_backup_id = base36enc_dup(full_backup->start_time);
            elog(WARNING, "Full backup %s has unfinished merge with missing backup %s",
                tmp_backup_id,
                base36enc(full_backup->merge_dest_backup));
            pg_free(tmp_backup_id);
        }
    }
    else
        elog(ERROR, "Backup %s has status: %s",
            base36enc(full_backup->start_time),
            status2str(full_backup->status));
    return dest_backup;
}

static void handle_incr_chains(pgBackup *dest_backup, parray *merge_list)
{
    /* Form merge list */
    pgBackup *dest_backup_tmp = dest_backup;

    /* While loop below may looks strange, it is done so on purpose
    * to handle both whole and broken incremental chains.
    */
    while (dest_backup_tmp)
    {
        /* sanity */
        if (dest_backup_tmp->status != BACKUP_STATUS_OK &&
            dest_backup_tmp->status != BACKUP_STATUS_DONE &&
            /* It is possible that previous merging was interrupted */
            dest_backup_tmp->status != BACKUP_STATUS_MERGING &&
            dest_backup_tmp->status != BACKUP_STATUS_MERGED &&
            dest_backup_tmp->status != BACKUP_STATUS_DELETING)
            elog(ERROR, "Backup %s has status: %s",
                base36enc(dest_backup_tmp->start_time),
                status2str(dest_backup_tmp->status));

        if (dest_backup_tmp->backup_mode == BACKUP_MODE_FULL)
            break;

        parray_append(merge_list, dest_backup_tmp);
        dest_backup_tmp = dest_backup_tmp->parent_backup_link;
    }
}

static pgBackup* find_full_backup(pgBackup *dest_backup, parray *backups)
{
    pgBackup *full_backup = NULL;
    
    /* First we should try to find parent FULL backup */
    full_backup = find_parent_full_backup(dest_backup);

    /* Chain is broken, one or more member of parent chain is missing */
    if (full_backup == NULL)
    {
        /* It is the legal state of affairs in Case #4, but
        * only for MERGING incremental target backup and only
        * if FULL backup has MERGED status.
        */
        if (dest_backup->status != BACKUP_STATUS_MERGING)
            elog(ERROR, "Failed to find parent full backup for %s",
                base36enc(dest_backup->start_time));

        /* Find FULL backup that has unfinished merge with dest backup */
        for (size_t i = 0; i < parray_num(backups); i++)
        {
            pgBackup   *backup = (pgBackup *) parray_get(backups, i);

            if (backup->merge_dest_backup == dest_backup->start_time)
            {
                full_backup = backup;
                break;
            }
        }

        if (!full_backup)
            elog(ERROR, "Failed to find full backup that has unfinished merge"
                "with backup %s, cannot rerun merge",
                base36enc(dest_backup->start_time));

        if (full_backup->status == BACKUP_STATUS_MERGED)
            elog(WARNING, "Incremental chain is broken, try to recover unfinished merge");
        else
            elog(ERROR, "Incremental chain is broken, merge is impossible to finish");
    }
    else
    {
        if ((full_backup->status == BACKUP_STATUS_MERGED ||
            full_backup->status == BACKUP_STATUS_MERGED) &&
            dest_backup->start_time != full_backup->merge_dest_backup)
        {
            char *tmp_backup_id = base36enc_dup(full_backup->start_time);
            elog(ERROR, "Full backup %s has unfinished merge with backup %s",
            tmp_backup_id, base36enc(full_backup->merge_dest_backup));
            pg_free(tmp_backup_id);
        }
    }

    return full_backup;
}

/*
 * Merge backup chain.
 * dest_backup - incremental backup.
 * parent_chain - array of backups starting with dest_backup and
 *	ending with full_backup.
 *
 * Copy backup files from incremental backups from parent_chain into
 * full backup directory.
 * Remove unnecessary directories and files from full backup directory.
 * Update metadata of full backup to represent destination backup.
 *
 * TODO: stop relying on caller to provide valid parent_chain, make sure
 * that chain is ok.
 */
void
merge_chain(parray *parent_chain, pgBackup *full_backup, pgBackup *dest_backup)
{
    int     i;
    char        full_external_prefix[MAXPGPATH];
    char        full_database_dir[MAXPGPATH];
    char        full_dss_dir[MAXPGPATH];
    parray      *full_externals = NULL,
                    *dest_externals = NULL;

    parray  *result_filelist = NULL;
    bool        is_retry = false;
    //  size_t  total_in_place_merge_bytes = 0;

    pthread_t   *threads = NULL;
    merge_files_arg *threads_args = NULL;
    /* in-place merge flags */
    bool    compression_match = false;
    bool    program_version_match = false;
    /* It's redundant to check block checksumms during merge */
    skip_block_validation = true;

    /* Handle corner cases of missing destination backup */
    if (dest_backup == NULL &&
        full_backup->status == BACKUP_STATUS_MERGED)
        goto merge_rename;

    if (!dest_backup)
        elog(ERROR, "Destination backup is missing, cannot continue merge");

    if (dest_backup->status == BACKUP_STATUS_MERGING ||
        full_backup->status == BACKUP_STATUS_MERGING ||
        full_backup->status == BACKUP_STATUS_MERGED)
    {
        is_retry = true;
        elog(INFO, "Retry failed merge of backup %s with parent chain", base36enc(dest_backup->start_time));
    }
    else
        elog(INFO, "Merging backup %s with parent chain", base36enc(dest_backup->start_time));

    /* sanity */
    if (full_backup->merge_dest_backup != INVALID_BACKUP_ID &&
        full_backup->merge_dest_backup != dest_backup->start_time)
    {
        char *merge_dest_backup_current = base36enc_dup(dest_backup->start_time);
        char *merge_dest_backup = base36enc_dup(full_backup->merge_dest_backup);

        elog(ERROR, "Cannot run merge for %s, because full backup %s has "
            "unfinished merge with backup %s",
            merge_dest_backup_current,
            base36enc(full_backup->start_time),
            merge_dest_backup);

        pg_free(merge_dest_backup_current);
        pg_free(merge_dest_backup);
    }

    /*
    * Previous merging was interrupted during deleting source backup. It is
    * safe just to delete it again.
    */
    if (full_backup->status == BACKUP_STATUS_MERGED)
        goto merge_delete;

    forward_compatibility_check(parent_chain);

    /* If destination backup compression algorithm differs from
    * full backup compression algorithm, then in-place merge is
    * not possible.
    */
    if (full_backup->compress_alg == dest_backup->compress_alg)
        compression_match = true;
    else
        elog(WARNING, "In-place merge is disabled because of compression "
                "algorithms mismatch");

    /*
    * If current program version differs from destination backup version,
    * then in-place merge is not possible.
    */
    if ((parse_program_version(full_backup->program_version) ==
        parse_program_version(dest_backup->program_version)) &&
        (parse_program_version(dest_backup->program_version) ==
        parse_program_version(PROGRAM_VERSION)))
        program_version_match = true;
    else
        elog(WARNING, "In-place merge is disabled because of program "
                "versions mismatch. Full backup version: %s, "
                "destination backup version: %s, "
                "current program version: %s",
                full_backup->program_version,
                dest_backup->program_version,
                PROGRAM_VERSION);

    /* Forbid merge retry for failed merges between 2.4.0 and any
    * older version. Several format changes makes it impossible
    * to determine the exact format any speific file is got.
    */
    if (is_retry &&
        parse_program_version(dest_backup->program_version) >= 20400 &&
        parse_program_version(full_backup->program_version) < 20400)
    {
        elog(ERROR, "Retry of failed merge for backups with different between minor "
        "versions is forbidden to avoid data corruption because of storage format "
        "changes introduced in 2.4.0 version, please take a new full backup");
    }

    validate_parent_chain(parent_chain, dest_backup);

    get_backup_files(dest_backup, full_backup, full_external_prefix, full_database_dir,
                     full_dss_dir, dest_externals, full_externals, parent_chain);

    threads_handle(dest_backup, full_backup, full_external_prefix, full_database_dir,
                   full_dss_dir, threads, threads_args, parent_chain, compression_match,
                   program_version_match, is_retry, result_filelist);

    del_full_backup_files(dest_backup, full_backup, full_database_dir, full_dss_dir, full_externals);

    merge_delete:
    for (i = parray_num(parent_chain) - 2; i >= 0; i--)
    {
        pgBackup   *backup = (pgBackup *) parray_get(parent_chain, i);
        delete_backup_files(backup);
    }

    /*
    * PAGE2 DELETED
    * PAGE1 DELETED
    * FULL  MERGED
    * If we crash now, automatic rerun of failed merge is still possible:
    * The user should start merge with full backup ID as an argument to option '-i'.
    */

merge_rename:
    merge_rename(dest_backup, full_backup, threads, threads_args, result_filelist,
                 dest_externals, full_externals, parent_chain);
}

static void forward_compatibility_check(parray *parent_chain)
{
    /* Forward compatibility is not supported */
    for (int i = parray_num(parent_chain) - 1; i >= 0; i--)
    {
        pgBackup   *backup = (pgBackup *) parray_get(parent_chain, i);

        if (parse_program_version(backup->program_version) >
            parse_program_version(PROGRAM_VERSION))
        {
            elog(ERROR, "Backup %s has been produced by gs_probackup version %s, "
                    "but current program version is %s. Forward compatibility "
                    "is not supported.",
                    base36enc(backup->start_time),
                    backup->program_version,
                    PROGRAM_VERSION);
        }
    }
}

static void validate_parent_chain(parray *parent_chain, pgBackup *dest_backup)
{
    /*
     * Validate or revalidate all members of parent chain
     * with sole exception of FULL backup. If it has MERGING status
     * then it isn't valid backup until merging is finished.
     */
    elog(INFO, "Validate parent chain for backup %s",
        base36enc(dest_backup->start_time));

    for (int i = parray_num(parent_chain) - 1; i >= 0; i--)
    {
        pgBackup   *backup = (pgBackup *) parray_get(parent_chain, i);

        /* FULL backup is not to be validated if its status is MERGING */
        if (backup->backup_mode == BACKUP_MODE_FULL &&
            backup->status == BACKUP_STATUS_MERGING)
        {
            continue;
        }

        pgBackupValidate(backup, NULL);

        if (backup->status != BACKUP_STATUS_OK)
            elog(ERROR, "Backup %s has status %s, merge is aborted",
                base36enc(backup->start_time), status2str(backup->status));
    }
}

static void get_backup_files(pgBackup *dest_backup,
                             pgBackup *full_backup,
                             char *full_external_prefix,
                             char *full_database_dir,
                             char *full_dss_dir,
                             parray *dest_externals,
                             parray *full_externals,
                             parray *parent_chain)
{
    /*
    * Get backup files.
    */
    for (int i = parray_num(parent_chain) - 1; i >= 0; i--)
    {
        pgBackup   *backup = (pgBackup *) parray_get(parent_chain, i);

        backup->files = get_backup_filelist(backup, true);
        parray_qsort(backup->files, pgFileCompareRelPathWithExternal);

        /* Set MERGING status for every member of the chain */
        if (backup->backup_mode == BACKUP_MODE_FULL)
        {
            /* In case of FULL backup also remember backup_id of
            * of destination backup we are merging with, so
            * we can safely allow rerun merge in case of failure.
            */
            backup->merge_dest_backup = dest_backup->start_time;
            backup->status = BACKUP_STATUS_MERGING;
            write_backup(backup, true);
        }
        else
            write_backup_status(backup, BACKUP_STATUS_MERGING, instance_name, true);
    }

    /* Construct path to database dir: /backup_dir/instance_name/FULL/database */
    join_path_components(full_database_dir, full_backup->root_dir, DATABASE_DIR);
    /* Construct path to vgname dir: /backup_dir/instance_name/FULL/dssdata */
    join_path_components(full_dss_dir, full_backup->root_dir, DSSDATA_DIR);
    /* Construct path to external dir: /backup_dir/instance_name/FULL/external */
    join_path_components(full_external_prefix, full_backup->root_dir, EXTERNAL_DIR);

    /* Create directories in database_dir*/
    create_data_directories(dest_backup->files, full_database_dir, NULL,
        dest_backup->root_dir, false, false, FIO_BACKUP_HOST, false);
    /* Create directories in dssdata_dir */
    create_data_directories(dest_backup->files, full_dss_dir, NULL,
        dest_backup->root_dir, false, false, FIO_BACKUP_HOST, false);

    /* External directories stuff */
    if (dest_backup->external_dir_str)
        dest_externals = make_external_directory_list(dest_backup->external_dir_str, false);
    if (full_backup->external_dir_str)
        full_externals = make_external_directory_list(full_backup->external_dir_str, false);
    /*
    * Rename external directories in FULL backup (if exists)
    * according to numeration of external dirs in destionation backup.
    */
    if (full_externals && dest_externals)
        reorder_external_dirs(full_backup, full_externals, dest_externals);
}

static void threads_handle(pgBackup *dest_backup,
                           pgBackup *full_backup,
                           char *full_external_prefix,
                           char *full_database_dir,
                           char *full_dss_dir,
                           pthread_t *threads,
                           merge_files_arg *threads_args,
                           parray *parent_chain,
                           bool compression_match,
                           bool program_version_match,
                           bool is_retry,
                           parray *result_filelist)
{
    int    i = 0;
    time_t merge_time;
    time_t end_time;
    char   pretty_time[20];
    bool   use_bitmap = true;
    bool   merge_isok = true;
    errno_t rc = 0;

    /* bitmap optimization rely on n_blocks, which is generally available since 2.3.0 */
    if (parse_program_version(dest_backup->program_version) < 20300)
        use_bitmap = false;

    /* Setup threads */
    for (i = 0; (size_t)i < parray_num(dest_backup->files); i++)
    {
        pgFile   *file = (pgFile *) parray_get(dest_backup->files, i);

        /* if the entry was an external directory, create it in the backup */
        if (file->external_dir_num && S_ISDIR(file->mode))
        {
            char    dirpath[MAXPGPATH];
            char    new_container[MAXPGPATH];

            makeExternalDirPathByNum(new_container, full_external_prefix,
                                            file->external_dir_num);
            join_path_components(dirpath, new_container, file->rel_path);
            dir_create_dir(dirpath, DIR_PERMISSION);
        }

        pg_atomic_init_flag(&file->lock);
    }

    threads = (pthread_t *) palloc(sizeof(pthread_t) * num_threads);
    threads_args = (merge_files_arg *) palloc(sizeof(merge_files_arg) * num_threads);

    thread_interrupted = false;
    merge_time = time(NULL);
    elog(INFO, "Start merging backup files");
    for (i = 0; i < num_threads; i++)
    {
        merge_files_arg *arg = &(threads_args[i]);
        arg->merge_filelist = parray_new();
        arg->parent_chain = parent_chain;
        arg->dest_backup = dest_backup;
        arg->full_backup = full_backup;
        arg->full_database_dir = full_database_dir;
        arg->full_dss_dir = full_dss_dir;
        arg->full_external_prefix = full_external_prefix;

        arg->compression_match = compression_match;
        arg->program_version_match = program_version_match;
        arg->use_bitmap = use_bitmap;
        arg->is_retry = is_retry;
        /* By default there are some error */
        arg->ret = 1;

        elog(VERBOSE, "Start thread: %d", i);

        pthread_create(&threads[i], NULL, merge_files, arg);
    }

    /* Wait threads */
    result_filelist = parray_new();
    for (i = 0; i < num_threads; i++)
    {
        pthread_join(threads[i], NULL);
        if (threads_args[i].ret == 1)
        merge_isok = false;

        /* Compile final filelist */
        parray_concat(result_filelist, threads_args[i].merge_filelist);

        /* cleanup */
        parray_free(threads_args[i].merge_filelist);
    }

    time(&end_time);
    pretty_time_interval(difftime(end_time, merge_time),
         pretty_time, lengthof(pretty_time));

    if (merge_isok)
        elog(INFO, "Backup files are successfully merged, time elapsed: %s",
            pretty_time);
    else
        elog(ERROR, "Backup files merging failed, time elapsed: %s",
            pretty_time);

    /* If temp header map is open, then close it and make rename */
    if (full_backup->hdr_map.fp)
    {
        cleanup_header_map(&(full_backup->hdr_map));

        /* sync new header map to disk */
        if (fio_sync(full_backup->hdr_map.path_tmp, FIO_BACKUP_HOST) != 0)
            elog(ERROR, "Cannot sync temp header map \"%s\": %s",
                full_backup->hdr_map.path_tmp, strerror(errno));

        /* Replace old header map with new one */
        if (rename(full_backup->hdr_map.path_tmp, full_backup->hdr_map.path))
            elog(ERROR, "Could not rename file \"%s\" to \"%s\": %s",
                full_backup->hdr_map.path_tmp, full_backup->hdr_map.path, strerror(errno));
    }

    /* Close page header maps */
    for (i = parray_num(parent_chain) - 1; i >= 0; i--)
    {
        pgBackup   *backup = (pgBackup *) parray_get(parent_chain, i);
        cleanup_header_map(&(backup->hdr_map));
    }

    /*
    * Update FULL backup metadata.
    * We cannot set backup status to OK just yet,
    * because it still has old start_time.
    */
    rc = strncpy_s(full_backup->program_version, sizeof(full_backup->program_version), PROGRAM_VERSION,
                   sizeof(full_backup->program_version) -1);
    securec_check_c(rc, "", "");
    full_backup->parent_backup = INVALID_BACKUP_ID;
    full_backup->start_lsn = dest_backup->start_lsn;
    full_backup->stop_lsn = dest_backup->stop_lsn;
    full_backup->recovery_time = dest_backup->recovery_time;
    full_backup->recovery_xid = dest_backup->recovery_xid;
    full_backup->tli = dest_backup->tli;
    full_backup->from_replica = dest_backup->from_replica;

    pfree(full_backup->external_dir_str);
    full_backup->external_dir_str = pgut_strdup(dest_backup->external_dir_str);

    full_backup->merge_time = merge_time;
    full_backup->end_time = time(NULL);

    full_backup->compress_alg = dest_backup->compress_alg;
    full_backup->compress_level = dest_backup->compress_level;

    /* If incremental backup is pinned,
    * then result FULL backup must also be pinned.
    * And reverse, if FULL backup was pinned and dest was not,
    * then pinning is no more.
    */
    full_backup->expire_time = dest_backup->expire_time;

    pg_free(full_backup->note);
    full_backup->note = NULL;

    if (dest_backup->note)
        full_backup->note = pgut_strdup(dest_backup->note);

    /* FULL backup must inherit wal mode. */
    full_backup->stream = dest_backup->stream;

    /* ARCHIVE backup must inherit wal_bytes too.
    * STREAM backup will have its wal_bytes calculated by
    * write_backup_filelist().
    */
    if (!dest_backup->stream)
        full_backup->wal_bytes = dest_backup->wal_bytes;

    parray_qsort(result_filelist, pgFileCompareRelPathWithExternal);

    write_backup_filelist(full_backup, result_filelist, full_database_dir, NULL, true);
    write_backup(full_backup, true);
}

static void del_full_backup_files(pgBackup *dest_backup,
                                  pgBackup *full_backup,
                                  const char *full_database_dir,
                                  const char *full_dss_dir,
                                  parray *full_externals)
{
    /* Delete FULL backup files, that do not exists in destination backup
    * Both arrays must be sorted in in reversed order to delete from leaf
    */
    parray_qsort(dest_backup->files, pgFileCompareRelPathWithExternalDesc);
    parray_qsort(full_backup->files, pgFileCompareRelPathWithExternalDesc);
    for (size_t i = 0; i < parray_num(full_backup->files); i++)
    {
        pgFile	   *full_file = (pgFile *) parray_get(full_backup->files, i);

        if (full_file->external_dir_num && full_externals)
        {
            char *dir_name = (char *)parray_get(full_externals, full_file->external_dir_num - 1);
            if (backup_contains_external(dir_name, full_externals))
                /* Dir already removed*/
                continue;
        }

        if (parray_bsearch(dest_backup->files, full_file, pgFileCompareRelPathWithExternalDesc) == NULL)
        {
            char    full_file_path[MAXPGPATH];

            /* We need full path, file object has relative path */
            if (is_dss_type(full_file->type))
                join_path_components(full_file_path, full_dss_dir, full_file->rel_path);
            else
                join_path_components(full_file_path, full_database_dir, full_file->rel_path);

            pgFileDelete(full_file->mode, full_file_path);
            elog(VERBOSE, "Deleted \"%s\"", full_file_path);
        }
    }

    /* Critical section starts.
    * Change status of FULL backup.
    * Files are merged into FULL backup. It is time to remove incremental chain.
    */
    full_backup->status = BACKUP_STATUS_MERGED;
    write_backup(full_backup, true);
}

static void merge_rename(pgBackup *dest_backup,
                         pgBackup *full_backup,
                         pthread_t *threads,
                         merge_files_arg *threads_args,
                         parray *result_filelist,
                         parray *dest_externals,
                         parray *full_externals,
                         parray *parent_chain)
{
    char *dest_backup_id;

    /*
    * Rename FULL backup directory to destination backup directory.
    */
    if (dest_backup)
    {
        char *oldRoot = pgut_strdup(full_backup->root_dir);

        elog(LOG, "Rename %s to %s", full_backup->root_dir, dest_backup->root_dir);
        if (rename(full_backup->root_dir, dest_backup->root_dir) == -1)
            elog(ERROR, "Could not rename directory \"%s\" to \"%s\": %s",
                full_backup->root_dir, dest_backup->root_dir, strerror(errno));

        EncryptBackupRenamed(oldRoot, dest_backup->root_dir);
        pg_free(oldRoot);

        /* update root_dir after rename */
        pg_free(full_backup->root_dir);
        full_backup->root_dir = pgut_strdup(dest_backup->root_dir);
    }
    else
    {
        /* Ugly */
        char    backups_dir[MAXPGPATH];
        char    instance_dir[MAXPGPATH];
        char    destination_path[MAXPGPATH];

        join_path_components(backups_dir, backup_path, BACKUPS_DIR);
        join_path_components(instance_dir, backups_dir, instance_name);
        join_path_components(destination_path, instance_dir,
            base36enc(full_backup->merge_dest_backup));

        elog(LOG, "Rename %s to %s", full_backup->root_dir, destination_path);
        if (rename(full_backup->root_dir, destination_path) == -1)
            elog(ERROR, "Could not rename directory \"%s\" to \"%s\": %s",
                full_backup->root_dir, destination_path, strerror(errno));

        /* update root_dir after rename */
        pg_free(full_backup->root_dir);
        full_backup->root_dir = pgut_strdup(destination_path);
    }

    /* Reinit path to database_dir */
    join_path_components(full_backup->database_dir, full_backup->root_dir, DATABASE_DIR);

    /* If we crash here, it will produce full backup in MERGED
    * status, located in directory with wrong backup id.
    * It should not be a problem.
    */

    /*
     * Merging finished, now we can safely update ID of the FULL backup
     */
    dest_backup_id = base36enc_dup(full_backup->merge_dest_backup);
    elog(INFO, "Rename merged full backup %s to %s",
        base36enc(full_backup->start_time), dest_backup_id);

    full_backup->status = BACKUP_STATUS_OK;
    full_backup->start_time = full_backup->merge_dest_backup;
    full_backup->merge_dest_backup = INVALID_BACKUP_ID;
    write_backup(full_backup, true);
    /* Critical section end */

    /* Cleanup */
    pg_free(dest_backup_id);
    if (threads)
    {
        pfree(threads_args);
        pfree(threads);
    }

    if (result_filelist && parray_num(result_filelist) > 0)
    {
        parray_walk(result_filelist, pgFileFree);
        parray_free(result_filelist);
    }

    if (dest_externals != NULL)
        free_dir_list(dest_externals);

    if (full_externals != NULL)
        free_dir_list(full_externals);

    for (int i = parray_num(parent_chain) - 1; i >= 0; i--)
    {
        pgBackup   *backup = (pgBackup *) parray_get(parent_chain, i);

        if (backup->files)
        {
            parray_walk(backup->files, pgFileFree);
            parray_free(backup->files);
        }
    }
}

/*
 * Thread worker of merge_chain().
 */
static void *
merge_files(void *arg)
{
    size_t i = 0;
    merge_files_arg *arguments = (merge_files_arg *) arg;
    size_t n_files = parray_num(arguments->dest_backup->files);

    for (i = 0; i < n_files; i++)
    {
        pgFile  *dest_file = (pgFile *) parray_get(arguments->dest_backup->files, i);
        pgFile  *tmp_file;
        bool iscontinue = false;

        /* check for interrupt */
        if (interrupted || thread_interrupted)
            elog(ERROR, "Interrupted during merge");

        if (!pg_atomic_test_set_flag(&dest_file->lock))
            continue;

        tmp_file = pgFileInit(dest_file->rel_path);
        tmp_file->mode = dest_file->mode;
        tmp_file->is_datafile = dest_file->is_datafile;
        tmp_file->is_cfs = dest_file->is_cfs;
        tmp_file->external_dir_num = dest_file->external_dir_num;
        tmp_file->dbOid = dest_file->dbOid;
        tmp_file->type = dest_file->type;

        /* Directories were created before */
        if (S_ISDIR(dest_file->mode))
            goto done;

        if (progress)
            elog(INFO, "Progress: (%d/%lu). Merging file \"%s\"",
                i + 1, n_files, dest_file->rel_path);

        if (dest_file->is_datafile && !dest_file->is_cfs)
            tmp_file->segno = dest_file->segno;

        // If destination file is 0 sized, then go for the next
        if (dest_file->write_size == 0)
        {
            if (!dest_file->is_datafile || dest_file->is_cfs)
                tmp_file->crc = dest_file->crc;

            tmp_file->write_size = 0;
            goto done;
        }

        do_in_place_merge(arguments, dest_file, tmp_file, &iscontinue);
        if (iscontinue) {
            continue;
        }

        if (dest_file->is_datafile && !dest_file->is_cfs)
            merge_data_file(arguments->parent_chain,
                                        arguments->full_backup,
                                        arguments->dest_backup,
                                        dest_file, tmp_file,
                                        arguments->full_database_dir,
                                        arguments->full_dss_dir,
                                        arguments->use_bitmap,
                                        arguments->is_retry);
        else
            merge_non_data_file(arguments->parent_chain,
                                                arguments->full_backup,
                                                arguments->dest_backup,
                                                dest_file, tmp_file,
                                                arguments->full_database_dir,
                                                arguments->full_dss_dir,
                                                arguments->full_external_prefix);

        done:
            tmp_file->compressed_file = dest_file->compressed_file;
            tmp_file->compressed_algorithm = dest_file->compressed_algorithm;
            tmp_file->compressed_chunk_size = dest_file->compressed_chunk_size;
            parray_append(arguments->merge_filelist, tmp_file);
    }

    /* Data files merging is successful */
    arguments->ret = 0;

    return NULL;
}

static void do_in_place_merge(merge_files_arg *arguments,
                              pgFile *dest_file,
                              pgFile *tmp_file,
                              bool *iscontinue)
{
    bool in_place = false; /* keep file as it is */

    /*
    * If file didn`t changed over the course of all incremental chain,
    * then do in-place merge, unless destination backup has
    * different compression algorithm.
    * In-place merge is also impossible, if program version of destination
    * backup differs from PROGRAM_VERSION
    */
    if (arguments->program_version_match && arguments->compression_match &&
        !arguments->is_retry)
    {
        /*
        * Case 1:
        * in this case in place merge is possible:
        * 0 PAGE; file, size BYTES_INVALID
        * 1 PAGE; file, size BYTES_INVALID
        * 2 FULL; file, size 100500
        *
        * Case 2:
        * in this case in place merge is possible:
        * 0 PAGE; file, size 0
        * 1 PAGE; file, size 0
        * 2 FULL; file, size 100500
        *
        * Case 3:
        * in this case in place merge is impossible:
        * 0 PAGE; file, size BYTES_INVALID
        * 1 PAGE; file, size 100501
        * 2 FULL; file, size 100500
        *
        * Case 4 (good candidate for future optimization):
        * in this case in place merge is impossible:
        * 0 PAGE; file, size BYTES_INVALID
        * 1 PAGE; file, size 100501
        * 2 FULL; file, not exists yet
        */

        in_place = true;

        for (int j = parray_num(arguments->parent_chain) - 1; j >= 0; j--)
        {
            pgFile  **res_file = NULL;
            pgFile  *file = NULL;

            pgBackup   *backup = (pgBackup *) parray_get(arguments->parent_chain, j);

            /* lookup file in intermediate backup */
            res_file =  (pgFile **)parray_bsearch(backup->files, dest_file, pgFileCompareRelPathWithExternal);
            file = (res_file) ? *res_file : NULL;

            /* Destination file is not exists yet,
            * in-place merge is impossible
            */
            if (file == NULL)
            {
                in_place = false;
                break;
            }

            /* Skip file from FULL backup */
            if (backup->backup_mode == BACKUP_MODE_FULL)
                continue;

            if (file->write_size != BYTES_INVALID)
            {
                in_place = false;
                break;
            }
        }
    }

    /*
    * In-place merge means that file in FULL backup stays as it is,
    * no additional actions are required.
    * page header map cannot be trusted when retrying, so no
    * in place merge for retry.
    */
    if (in_place)
    {
        pgFile  **res_file = NULL;
        pgFile  *file = NULL;
        res_file = (pgFile **)parray_bsearch(arguments->full_backup->files, dest_file,
                                                                pgFileCompareRelPathWithExternal);
        file = (res_file) ? *res_file : NULL;

        /* If file didn`t changed in any way, then in-place merge is possible */
        if (file &&
            file->n_blocks == dest_file->n_blocks)
        {
            BackupPageHeader2 *headers = NULL;

            elog(VERBOSE, "The file didn`t changed since FULL backup, skip merge: \"%s\"",
                file->rel_path);

            tmp_file->crc = file->crc;
            tmp_file->write_size = file->write_size;

            if (dest_file->is_datafile && !dest_file->is_cfs)
            {
                tmp_file->n_blocks = file->n_blocks;
                tmp_file->compress_alg = file->compress_alg;
                tmp_file->uncompressed_size = file->n_blocks * BLCKSZ;

                tmp_file->n_headers = file->n_headers;
                tmp_file->hdr_crc = file->hdr_crc;
            }
            else
                tmp_file->uncompressed_size = tmp_file->write_size;

            /* Copy header metadata from old map into a new one */
            tmp_file->n_headers = file->n_headers;
            headers = get_data_file_headers(&(arguments->full_backup->hdr_map), file,
                                                                    parse_program_version(arguments->full_backup->program_version),
                                                                    true);

            /* sanity */
            if (!headers && file->n_headers > 0)
                elog(ERROR, "Failed to get headers for file \"%s\"", file->rel_path);

            write_page_headers(headers, tmp_file, &(arguments->full_backup->hdr_map), true);
            pg_free(headers);

            //TODO: report in_place merge bytes.
            parray_append(arguments->merge_filelist, tmp_file);
            *iscontinue = true;
            return;
        }
    }

    *iscontinue = false;
}

/* Recursively delete a directory and its contents */
static void
remove_dir_with_files(const char *path)
{
    parray  *files = parray_new();
    size_t  i = 0;
    char    full_path[MAXPGPATH];

    dir_list_file(files, path, false, false, true, false, false, 0, FIO_LOCAL_HOST);
    parray_qsort(files, pgFileCompareRelPathWithExternalDesc);
    for (i = 0; i < parray_num(files); i++)
    {
        pgFile  *file = (pgFile *) parray_get(files, i);

        join_path_components(full_path, path, file->rel_path);

        pgFileDelete(file->mode, full_path);
        elog(VERBOSE, "Deleted \"%s\"", full_path);
    }

    /* cleanup */
    parray_walk(files, pgFileFree);
    parray_free(files);
}

/* Get index of external directory */
static int
get_external_index(const char *key, const parray *list)
{
    size_t     i = 0;

    if (!list) /* Nowhere to search */
        return -1;
    for (i = 0; i < parray_num(list); i++)
    {
        if (strcmp(key, (char *)parray_get(list, i)) == 0)
            return i + 1;
    }
    return -1;
}

/* Rename directories in to_backup according to order in from_external */
static void
reorder_external_dirs(pgBackup *to_backup, parray *to_external,
                                            parray *from_external)
{
    char    externaldir_template[MAXPGPATH];
    size_t  i = 0;

    join_path_components(externaldir_template, to_backup->root_dir, EXTERNAL_DIR);
    for (i = 0; i < parray_num(to_external); i++)
    {
        int from_num = get_external_index((const char *)parray_get(to_external, i),
        from_external);
        if (from_num == -1)
        {
            char old_path[MAXPGPATH];
            makeExternalDirPathByNum(old_path, externaldir_template, i + 1);
            remove_dir_with_files(old_path);
        }
        else if ((size_t)from_num != i + 1)
        {
            char old_path[MAXPGPATH];
            char new_path[MAXPGPATH];
            makeExternalDirPathByNum(old_path, externaldir_template, i + 1);
            makeExternalDirPathByNum(new_path, externaldir_template, from_num);
            elog(VERBOSE, "Rename %s to %s", old_path, new_path);
            if (rename (old_path, new_path) == -1)
                elog(ERROR, "Could not rename directory \"%s\" to \"%s\": %s",
                    old_path, new_path, strerror(errno));
        }
    }
}

/* Merge is usually happens as usual backup/restore via temp files, unless
 * file didn`t changed since FULL backup AND full a dest backup have the
 * same compression algorithm. In this case file can be left as it is.
 */
void
merge_data_file(parray *parent_chain, pgBackup *full_backup,
                                pgBackup *dest_backup, pgFile *dest_file, pgFile *tmp_file,
                                const char *full_database_dir, const char *full_dss_dir,
                                bool use_bitmap, bool is_retry)
{
    FILE   *out = NULL;
    char   *buffer = (char *)pgut_malloc(STDIO_BUFSIZE);
    char    to_fullpath[MAXPGPATH];
    char    to_fullpath_tmp1[MAXPGPATH]; /* used for restore */
    char    to_fullpath_tmp2[MAXPGPATH]; /* used for backup */
    int nRet = 0;

    /* The next possible optimization is copying "as is" the file
    * from intermediate incremental backup, that didn`t changed in
    * subsequent incremental backups. TODO.
    */

    /* set fullpath of destination file and temp files */
    if (is_dss_type(tmp_file->type))
        join_path_components(to_fullpath, full_dss_dir, tmp_file->rel_path);
    else
        join_path_components(to_fullpath, full_database_dir, tmp_file->rel_path);
    nRet = snprintf_s(to_fullpath_tmp1, MAXPGPATH, MAXPGPATH - 1, "%s_tmp1", to_fullpath);
    securec_check_ss_c(nRet, "\0", "\0");
    nRet = snprintf_s(to_fullpath_tmp2, MAXPGPATH, MAXPGPATH - 1, "%s_tmp2", to_fullpath);
    securec_check_ss_c(nRet, "\0", "\0");

    /* open temp file */
    out = EncFopenStaged(to_fullpath_tmp1);
    if (out == NULL)
        elog(ERROR, "Cannot open merge target file \"%s\": %s",
            to_fullpath_tmp1, strerror(errno));
    setvbuf(out, buffer, _IOFBF, STDIO_BUFSIZE);

    /* restore file into temp file */
    restore_data_file(parent_chain, dest_file, out, to_fullpath_tmp1,
                      use_bitmap, NULL, InvalidXLogRecPtr, NULL,
                      /* when retrying merge header map cannot be trusted */
                      is_retry ? false : true);
    if (!EncSealStagedFile(out, to_fullpath_tmp1)) {
        elog(ERROR, "Cannot seal merge staging file \"%s\"", to_fullpath_tmp1);
    }
    if (fclose(out) != 0)
        elog(ERROR, "Cannot close anonymous merge staging file for \"%s\": %s",
            to_fullpath_tmp1, strerror(errno));

    pg_free(buffer);

    /* In the case of incremental backup,
    * the write size returned by restore_data_file()
    * is different from the total file size.
    * Since n_blocks was supported from the original version in gs_probackup,
    * we should just trust dest_file->n_blocks
    */
    tmp_file->size = dest_file->n_blocks * BLCKSZ;

    backup_data_file(NULL, tmp_file, to_fullpath_tmp1, to_fullpath_tmp2,
                                 InvalidXLogRecPtr, BACKUP_MODE_FULL,
                                 dest_backup->compress_alg, dest_backup->compress_level,
                                 dest_backup->checksum_version,
                                 &(full_backup->hdr_map), true);

    /* drop restored temp file */
    if (unlink(to_fullpath_tmp1) == -1)
        elog(ERROR, "Cannot remove file \"%s\": %s", to_fullpath_tmp1,
            strerror(errno));

    /*
    * In old (=<2.2.7) versions of pg_probackup n_blocks attribute of files
    * in PAGE and PTRACK wasn`t filled.
    */
    

    /* Backward compatibility kludge:
    * When merging old backups, it is possible that
    * to_fullpath_tmp2 size will be 0, and so it will be
    * truncated in backup_data_file().
    * TODO: remove in 3.0.0
    */
    if (tmp_file->write_size == 0)
        return;

    /* sync second temp file to disk */
    if (fio_sync(to_fullpath_tmp2, FIO_BACKUP_HOST) != 0)
        elog(ERROR, "Cannot sync merge temp file \"%s\": %s",
            to_fullpath_tmp2, strerror(errno));

    /* Do atomic rename from second temp file to destination file */
    if (rename(to_fullpath_tmp2, to_fullpath) == -1)
        elog(ERROR, "Could not rename file \"%s\" to \"%s\": %s",
            to_fullpath_tmp2, to_fullpath, strerror(errno));

    /* drop temp file */
    unlink(to_fullpath_tmp1);
}

/*
 * For every destionation file lookup the newest file in chain and
 * copy it.
 * Additional pain is external directories.
 */
void
merge_non_data_file(parray *parent_chain, pgBackup *full_backup,
                                        pgBackup *dest_backup, pgFile *dest_file, pgFile *tmp_file,
                                        const char *full_database_dir, const char *full_dss_dir,
                                        const char *to_external_prefix)
{
    size_t  i = 0;
    char    to_fullpath[MAXPGPATH];
    char    to_fullpath_tmp[MAXPGPATH]; /* used for backup */
    char    from_fullpath[MAXPGPATH];
    pgBackup *from_backup = NULL;
    pgFile *from_file = NULL;
    int nRet = 0;

    /* We need to make full path to destination file */
    if (dest_file->external_dir_num)
    {
        char temp[MAXPGPATH];
        makeExternalDirPathByNum(temp, to_external_prefix,
            dest_file->external_dir_num);
        join_path_components(to_fullpath, temp, dest_file->rel_path);
    }
    else if (is_dss_type(dest_file->type))
    {
        join_path_components(to_fullpath, full_dss_dir, dest_file->rel_path);
    }
    else
    {
        join_path_components(to_fullpath, full_database_dir, dest_file->rel_path);
    }

    nRet = snprintf_s(to_fullpath_tmp, MAXPGPATH, MAXPGPATH - 1, "%s_tmp", to_fullpath);
    securec_check_ss_c(nRet, "\0", "\0");

    /*
    * Iterate over parent chain starting from direct parent of destination
    * backup to oldest backup in chain, and look for the first
    * full copy of destination file.
    * Full copy is latest possible destination file with size equal(!)
    * or greater than zero.
    */
    for (i = 0; i < parray_num(parent_chain); i++)
    {
        pgFile  **res_file = NULL;
        from_backup = (pgBackup *) parray_get(parent_chain, i);

        /* lookup file in intermediate backup */
        res_file = (pgFile **)parray_bsearch(from_backup->files, dest_file, pgFileCompareRelPathWithExternal);
        from_file = (res_file) ? *res_file : NULL;

        /*
        * It should not be possible not to find source file in intermediate
        * backup, without encountering full copy first.
        */
        if (!from_file)
        {
            elog(ERROR, "Failed to locate nonedata file \"%s\" in backup %s",
                dest_file->rel_path, base36enc(from_backup->start_time));
            continue;
        }

        if (from_file->write_size > 0)
            break;
    }

    /* sanity */
    if (!from_backup)
        elog(ERROR, "Failed to found a backup containing full copy of nonedata file \"%s\"",
        dest_file->rel_path);

    if (!from_file)
        elog(ERROR, "Failed to locate a full copy of nonedata file \"%s\"", dest_file->rel_path);

    /* set path to source file */
    if (from_file->external_dir_num)
    {
        char temp[MAXPGPATH];
        char external_prefix[MAXPGPATH];

        join_path_components(external_prefix, from_backup->root_dir, EXTERNAL_DIR);
        makeExternalDirPathByNum(temp, external_prefix, dest_file->external_dir_num);

        join_path_components(from_fullpath, temp, from_file->rel_path);
    }
    else if (is_dss_type(from_file->type))
    {
        char backup_dss_dir[MAXPGPATH];
        join_path_components(backup_dss_dir, from_backup->root_dir, DSSDATA_DIR);
        join_path_components(from_fullpath, backup_dss_dir, from_file->rel_path);
    }
    else
    {
        char backup_database_dir[MAXPGPATH];
        join_path_components(backup_database_dir, from_backup->root_dir, DATABASE_DIR);
        join_path_components(from_fullpath, backup_database_dir, from_file->rel_path);
    }

    /* Copy file to FULL backup directory into temp file */
    backup_non_data_file(tmp_file, NULL, from_fullpath,
                                            to_fullpath_tmp, BACKUP_MODE_FULL, 0, false);

    /* sync temp file to disk */
    if (fio_sync(to_fullpath_tmp, FIO_BACKUP_HOST) != 0)
        elog(ERROR, "Cannot sync merge temp file \"%s\": %s",
            to_fullpath_tmp, strerror(errno));

    /* Do atomic rename from second temp file to destination file */
    if (rename(to_fullpath_tmp, to_fullpath) == -1)
        elog(ERROR, "Could not rename file \"%s\" to \"%s\": %s",
            to_fullpath_tmp, to_fullpath, strerror(errno));

}
