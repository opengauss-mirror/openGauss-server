#!/bin/bash
# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# openGauss-server is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#          http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
# EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.

case_db=pa_dml_regress
source "$1/testcase/parallel_apply_common.sh"
for port in "$pub" "$sub"; do sql "$port" 'CREATE TABLE pa_test(id int primary key,payload text)'; done
sql "$pub" 'CREATE PUBLICATION pa_pub FOR TABLE pa_test'
subscribe "$sub" "$pub" pa_forward pa_pub
sql "$pub" "INSERT INTO pa_test VALUES(1,'ready')"
await same_rows pa_test
session "$pub" a; a=$session_fd
session "$pub" b; b=$session_fd
session "$pub" c; c=$session_fd
session "$sub" blocker; lock=$session_fd
send_sql "$a" "BEGIN; $(batch pa_test 10000 3000)"
await workers 1
matches "$sub" 'SELECT count(*) FROM pa_test' 1
paw_filter="application_name='ParallelApplyWorker' AND datname=current_database()"
idle_paw=$(sql "$sub" "SELECT pid FROM pg_stat_activity WHERE $paw_filter")
[[ $idle_paw =~ ^[0-9]+$ ]]
send_sql "$a" COMMIT
# Seeing the next small transaction proves the leader has finished handling the streamed commit.
sql "$pub" "INSERT INTO pa_test VALUES(2,'after streamed commit')"
await same_rows pa_test
matches "$sub" "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE $paw_filter AND pid=$idle_paw" t
await matches "$sub" "SELECT count(*) FROM pg_stat_activity WHERE $paw_filter AND pid=$idle_paw" 0
send_sql "$a" "BEGIN; $(batch pa_test 15000 3000); COMMIT"
await same_rows pa_test
matches "$sub" 'SELECT count(*) FROM pa_test WHERE id BETWEEN 15000 AND 17999' 3000
send_sql "$a" "BEGIN; $(batch pa_test 20000 3000); ROLLBACK"
send_sql "$a" "BEGIN; INSERT INTO pa_test VALUES(3,'parent'); SAVEPOINT a; $(batch pa_test 30000 3000); SAVEPOINT b; $(batch pa_test 40000 3000); ROLLBACK TO a; INSERT INTO pa_test VALUES(4,'after rollback'); COMMIT"
await same_rows pa_test
matches "$sub" 'SHOW max_parallel_apply_workers_per_subscription' 2
send_sql "$a" "BEGIN; $(batch pa_test 50000 3000)"
send_sql "$b" "BEGIN; $(batch pa_test 60000 3000)"
send_sql "$c" "BEGIN; $(batch pa_test 70000 3000)"
await workers 2
for fd in "$b" "$a" "$c"; do send_sql "$fd" COMMIT; done
await same_rows pa_test
start=90000
for mode in off on parallel; do
    sql "$sub" "ALTER SUBSCRIPTION pa_forward SET(streaming=$mode)"
    sql "$pub" "$(batch pa_test "$start" 1500)"
    await same_rows pa_test
    start=$((start+10000))
done
spilled_bytes() {
    find "$g_data_path/sub_datanode1/base" -name 'parallel_changes.*' -printf '%s\n' | awk '{n+=$1} END{print n+0}'
}
has_spill() { (( $(spilled_bytes) > $1 )); }
no_spill() { [[ $(spilled_bytes) == 0 ]]; }
send_sql "$lock" 'BEGIN; LOCK TABLE pa_test IN ACCESS EXCLUSIVE MODE'
send_sql "$a" "BEGIN; INSERT INTO pa_test VALUES (129999, 'parent'); SAVEPOINT before_spill; $(batch pa_test 130000 12000 64)"
await has_spill 0
send_sql "$a" "$(batch pa_test 142000 6000 64)"
await has_spill 12582912
send_sql "$a" "ROLLBACK TO SAVEPOINT before_spill; INSERT INTO pa_test VALUES (148000, 'after rollback')"
send_sql "$lock" ROLLBACK
send_sql "$a" COMMIT
await same_rows pa_test
await no_spill
matches "$sub" 'SELECT count(*) FROM pa_test WHERE id BETWEEN 130000 AND 147999' 0
matches "$sub" 'SELECT count(*) FROM pa_test WHERE id IN (129999, 148000)' 2
sql "$pub" "UPDATE pa_test SET payload='updated' WHERE id BETWEEN 10000 AND 10099; DELETE FROM pa_test WHERE id BETWEEN 10100 AND 10199"
await same_rows pa_test
send_sql "$a" "BEGIN; $(batch pa_test 160000 3000)"
await workers 1
matches "$sub" "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='ParallelApplyWorker' AND datname='$case_db' LIMIT 1" t
send_sql "$a" COMMIT
await same_rows pa_test
sql "$sub" 'ALTER SUBSCRIPTION pa_forward DISABLE'
await matches "$sub" "SELECT count(*) FROM pg_stat_activity WHERE application_name='ParallelApplyWorker' AND datname='$case_db'" 0
sql "$pub" "$(batch pa_test 170000 1000)"
matches "$sub" 'SELECT count(*) FROM pa_test WHERE id>=170000' 0
sql "$sub" 'ALTER SUBSCRIPTION pa_forward ENABLE'
await same_rows pa_test
send_sql "$a" "BEGIN; TRUNCATE pa_test; $(batch pa_test 1 3000); COMMIT"
await same_rows pa_test
