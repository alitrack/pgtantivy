#!/usr/bin/env bash
# Run native AM experiments in a fresh server, never an inherited PG service.
set -euo pipefail
if [[ $# -ne 1 ]]; then
    printf 'Usage: bash tests/run_rank_probe.sh /absolute/path/libpgtantivy.so\n' >&2
    exit 2
fi
repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
lib_dir=$(cd -- "$(dirname -- "$1")" && pwd -P)
probe_library="$lib_dir/$(basename -- "$1")"
[[ -f "$probe_library" ]] || { printf 'Library does not exist\n' >&2; exit 2; }
pg_config_bin=${PGRX_PG_CONFIG_PATH:-pg_config}
pg_bin=$("$pg_config_bin" --bindir)
probe_parent=$(cd -- "${TMPDIR:-$repo_root/target}" && pwd -P)
probe_root=$(mktemp -d "$probe_parent/pgtantivy-rank.XXXXXXXX")
mkdir "$probe_root/s"
if (( ${#probe_root} > 80 )); then
    printf 'Socket path too long; set TMPDIR to a shorter directory. Artifacts: %s\n' "$probe_root" >&2
    exit 2
fi
export PGHOST="$probe_root/s" PGPORT=55437
PGUSER=$(id -un)
export PGUSER
unset PGHOSTADDR PGSERVICE PGSERVICEFILE PGOPTIONS PGDATABASE
"$pg_bin/initdb" -D "$probe_root/data" --no-locale --encoding=UTF8 --auth=trust > "$probe_root/initdb.log"
"$pg_bin/postgres" -D "$probe_root/data" -p "$PGPORT" -h '' -k "$PGHOST" > "$probe_root/server.log" 2>&1 &
probe_pid=$!
cleanup() {
    local result=$?
    trap - EXIT
    if kill -0 "$probe_pid" 2>/dev/null; then
        if "$pg_bin/pg_ctl" -D "$probe_root/data" -m fast -t 15 -w stop >> "$probe_root/server.log" 2>&1; then
            wait "$probe_pid" || true
        else
            printf 'Could not stop isolated server; inspect %s\n' "$probe_root" >&2
            result=1
        fi
    else
        wait "$probe_pid" || true
    fi
    printf 'Retained isolated test artifacts: %s\n' "$probe_root"
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
for ((attempt=0; attempt<50; attempt++)); do
    if "$pg_bin/pg_isready" -q -h "$PGHOST" -p "$PGPORT"; then
        break
    fi
    kill -0 "$probe_pid" 2>/dev/null || { printf 'Isolated server exited; inspect its log\n' >&2; exit 1; }
    sleep 0.1
done
"$pg_bin/pg_isready" -q -h "$PGHOST" -p "$PGPORT"
"$pg_bin/createdb" rank_order
"$pg_bin/psql" -X -d rank_order -v "probe_library=$probe_library" \
    -v "probe_expected_data=$probe_root/data" -f "$repo_root/tests/rank_probe_order.sql"
"$pg_bin/createdb" rank_score
"$pg_bin/psql" -X -d rank_score -v "probe_library=$probe_library" \
    -v "probe_expected_data=$probe_root/data" -f "$repo_root/tests/rank_probe_score.sql"
# Verify a mismatched server guard is the actual reason for rejection.
if "$pg_bin/psql" -X -d rank_score -v "probe_library=$probe_library" \
    -v "probe_expected_data=$probe_root/not-the-server" -f "$repo_root/tests/rank_probe_score.sql" \
    > "$probe_root/guard-refusal.log" 2>&1; then
    printf 'Expected guard refusal, but the SQL ran\n' >&2
    exit 1
fi
grep -Fq 'Refusing to load experimental AM code' "$probe_root/guard-refusal.log"
printf 'PASS: independent-server guard rejects mismatched PGDATA before LOAD\n'
