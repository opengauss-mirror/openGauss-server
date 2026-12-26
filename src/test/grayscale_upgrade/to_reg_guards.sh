#!/bin/bash
# Run on a disposable database before installing 93_105 (pre) or after
# installing it (rollback). Example: bash to_reg_guards.sh pre -d test -p 5432
# Each case runs the shipped SQL in a transaction. An expected error closes
# the connection with the transaction still open, undoing the test DDL.
set -euo pipefail

if [[ $# -eq 0 || ( "$1" != pre && "$1" != rollback ) ]]; then
    echo 'Usage: bash to_reg_guards.sh {pre|rollback} [gsql connection options]' >&2
    exit 1
fi
phase=$1
shift
catalog=$(cd "$(dirname "$0")/../../include/catalog/upgrade_sql" && pwd)
client=(gsql -XAtq -v ON_ERROR_STOP=1 "$@")

check_guard()
{
    local ddl=$1 state=$2 object=$3 output
    if output=$(
        {
            echo '\set VERBOSITY verbose'
            echo 'BEGIN;'
            echo 'CREATE SCHEMA reg_guard;'
            echo 'SET LOCAL search_path = reg_guard;'
            echo "$ddl"
            cat "$script"
            echo
            echo 'ROLLBACK;'
        } | "${client[@]}" 2>&1
    ); then
        if [[ -z "$state" ]]; then
            return
        fi
    elif [[ -n "$state" && "$output" == *"SQLSTATE: $state"* && "$output" == *"$object"* ]]; then
        return
    fi
    printf 'Unexpected result for %s\n%s\n%s\n' "$script" "$ddl" "$output" >&2
    exit 1
}

for db in maindb otherdb; do
    case "$phase" in
        pre)
            script="$catalog/upgrade_catalog_$db/upgrade_catalog_${db}_93_105.sql"
            body="RETURNS oid LANGUAGE SQL AS 'SELECT 4242::oid';"
            check_guard "CREATE FUNCTION to_regrole(text, int DEFAULT 0) $body" P0001 'reg_guard.to_regrole('
            check_guard "SET LOCAL behavior_compat_options = 'proc_uncheck_default_param';
                         CREATE FUNCTION to_regrole(p text DEFAULT '1', q int) $body" P0001 'reg_guard.to_regrole('
            check_guard "CREATE FUNCTION to_regrole(VARIADIC text[]) $body" P0001 'reg_guard.to_regrole('
            check_guard "CREATE FUNCTION to_regrole(text, int) $body" '' ''
            check_guard "CREATE FUNCTION to_regrole(int, int DEFAULT 0) $body" '' ''
            ;;
        rollback)
            script="$catalog/rollback_catalog_$db/rollback-post_catalog_${db}_93_105.sql"
            check_guard "CREATE AGGREGATE guard_agg(text) (SFUNC = pg_catalog.textcat, STYPE = text,
                         INITCOND = '', FINALFUNC = pg_catalog.to_regclass);" 2BP01 guard_agg
            check_guard "CREATE OPERATOR FAMILY guard_family USING hash;
                         ALTER OPERATOR FAMILY guard_family USING hash
                         ADD FUNCTION 1 pg_catalog.to_regtypemod(text);" 2BP01 guard_family
            ;;
    esac
    echo "$phase $db passed"
done
