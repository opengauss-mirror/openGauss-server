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

case_db=pa_ddl_regress
source "$1/testcase/parallel_apply_common.sh"
for port in "$pub" "$sub"; do
    # Replicated B-mode DDL uses quoted identifiers, as in ddl_replication.sh.
    if [[ $dbcompatibility == B ]]; then
        sql "$port" "ALTER DATABASE $case_db SET dolphin.sql_mode='sql_mode_full_group,pipes_as_concat,ansi_quotes,no_zero_date,pad_char_to_full_length'"
    fi
    sql "$port" 'CREATE TABLE pa_seed(id int primary key,payload text)'
    sql "$port" "CREATE PUBLICATION pa_pub FOR ALL TABLES WITH(ddl='all')"
done
subscribe "$sub" "$pub" pa_forward pa_pub
subscribe "$pub" "$sub" pa_reverse pa_pub
sql "$pub" "INSERT INTO pa_seed VALUES(0,'ready')"
await same_rows pa_seed
session "$pub" writer; fd=$session_fd
begin_stream() {
    send_sql "$fd" "BEGIN; $(batch pa_seed "$1" 3000)"
    await workers 1
}
new_table() {
    send_sql "$fd" "CREATE TABLE public.$1(id int primary key,payload text); INSERT INTO public.$1 VALUES(1,'forward')"
}
reverse_check() {
    local table=$1
    await matches "$pub" "SELECT count(*) FROM pg_subscription_rel r JOIN pg_subscription s ON r.srsubid=s.oid JOIN pg_class c ON c.oid=r.srrelid WHERE s.subname='pa_reverse' AND c.relname='$table' AND r.srsubstate='r'" 1
    sql "$sub" "INSERT INTO $table VALUES(2,'reverse')"
    await same_rows "$table"
}
begin_stream 10000
new_table pa_committed
send_sql "$fd" COMMIT
reverse_check pa_committed
begin_stream 20000
new_table pa_saved
send_sql "$fd" 'SAVEPOINT discard_table'
new_table pa_rolled
send_sql "$fd" "$(batch pa_seed 30000 3000); ROLLBACK TO discard_table; COMMIT"
reverse_check pa_saved
begin_stream 40000
new_table pa_aborted
send_sql "$fd" "$(batch pa_seed 50000 3000); ROLLBACK"
begin_stream 60000
new_table pa_reused
send_sql "$fd" COMMIT
reverse_check pa_reused
for port in "$pub" "$sub"; do
    matches "$port" "SELECT count(*) FROM pg_class WHERE relname IN ('pa_rolled','pa_aborted')" 0
done
await same_rows pa_seed
