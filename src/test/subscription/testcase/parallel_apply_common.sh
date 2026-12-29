# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# openGauss-server is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#          http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
# EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.

# Shared setup for the two parallel apply regression cases.
source "$1/env_utils.sh" "$1" "$2" "$3"
set -euo pipefail
pub=$pub_node1_port
sub=$sub_node1_port
tmp=$(mktemp -d "$scripts_dir/results/pa.XXXXXX")
declare -a session_pids=() owned_ports=()
sql() {
    local port=$1 statement=$2 database=${3:-$case_db}
    gsql -X -Atq -v ON_ERROR_STOP=1 -d "$database" -p "$port" -c "$statement"
}
finish() {
    local rc=$? port pid
    trap - EXIT
    set +e
    for pid in "${session_pids[@]}"; do kill "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
    for port in "${owned_ports[@]}"; do
        for name in pa_forward pa_reverse; do
            sql "$port" "DROP SUBSCRIPTION IF EXISTS $name" >/dev/null || rc=1
        done
    done
    for port in "${owned_ports[@]}"; do
        sql "$port" "SET dolphin.b_compatibility_mode=off; DROP DATABASE $case_db" postgres || rc=1
    done
    if ((rc)); then echo "$failed_keyword $case_db (session logs: $tmp)"; else rm -r -- "$tmp"; fi
    exit "$rc"
}
trap finish EXIT
for port in "$pub" "$sub"; do
    sql "$port" "SET dolphin.b_compatibility_mode=off; CREATE DATABASE $case_db" postgres
    owned_ports+=("$port")
    sql "$port" "ALTER DATABASE $case_db SET logical_decoding_work_mem='64kB'"
done
subscribe() {
    local dst=$1 src=$2 name=$3 publication=$4
    sql "$dst" "CREATE SUBSCRIPTION $name CONNECTION 'host=$g_local_ip port=$src user=$username password=$passwd dbname=$case_db' PUBLICATION $publication WITH (copy_data=false,streaming=parallel,syncconninfo=false)"
}
await() {
    local deadline=$((SECONDS+90))
    until "$@"; do
        if ((SECONDS >= deadline)); then echo "timeout: $*" >&2; return 1; fi
        sleep 0.2
    done
}
matches() { [[ $(sql "$1" "$2") == "$3" ]]; }
workers() { matches "$sub" "SELECT count(*) >= $1 FROM pg_stat_activity WHERE application_name='ParallelApplyWorker' AND datname='$case_db'" t; }
same_rows() {
    local q="SELECT id,md5(payload) FROM $1 ORDER BY id"
    sql "$pub" "$q" >"$tmp/pub.rows" && sql "$sub" "$q" >"$tmp/sub.rows" && cmp -s "$tmp/pub.rows" "$tmp/sub.rows"
}
# A FIFO keeps a transaction open while a different connection observes it.
session() {
    local port=$1 name=$2
    mkfifo "$tmp/$name"
    gsql -X -Atq -v ON_ERROR_STOP=1 -p "$port" -d "$case_db" <"$tmp/$name" >"$tmp/$name.log" 2>&1 &
    session_pids+=("$!")
    exec {session_fd}>"$tmp/$name"
}
send_sql() {
    local fd=$1 statement=$2
    rm -f "$tmp/ack"
    printf '%s;\n\\! touch %s/ack\n' "$statement" "$tmp" >&"$fd"
    await test -f "$tmp/ack"
}
batch() {
    printf "INSERT INTO %s SELECT i, repeat(md5(i::text),%d) FROM generate_series(%d,%d) i" "$1" "${4:-32}" "$2" "$(($2+$3-1))"
}
