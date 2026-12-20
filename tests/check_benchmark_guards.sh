#!/usr/bin/env bash
# Run with bash tests/check_benchmark_guards.sh. No Docker daemon required.
set -euo pipefail
cd "$(dirname "$0")/.."
source tools/benchmark_common.sh
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
expect_failure() {
    local label=$1
    shift
    if "$@" >"$scratch/output" 2>&1; then
        echo "FAIL $label unexpectedly succeeded" >&2
        exit 1
    fi
    echo "PASS $label"
}

# Deliberate overrides: tools/benchmark_common.sh defines inlog and sql, and wait_for_writer
# and wait_for_drain call them by these names. These stubs replace the real helpers for this test only.
inlog() { grep -q "$1" "$scratch/log"; }
sql() { echo 12; }
echo 'started: test' > "$scratch/log"
wait_for_writer startup 2
echo "PASS successful startup"
wait_for_drain 12 "test query" 2
echo "PASS complete drain"
expect_failure "startup timeout" wait_for_writer startup 0
expect_failure "incomplete drain" wait_for_drain 13 "test query" 1
echo 'exit=1' >> "$scratch/log"
expect_failure "early exit even with started line" wait_for_writer startup 2
expect_failure "abnormal shutdown" wait_for_writer shutdown 2
expect_failure "writer stopped during drain" wait_for_drain 12 "test query" 2
echo 'exit=0' > "$scratch/log"
wait_for_writer shutdown 2
echo "PASS clean shutdown"
echo 'canary not visible after 120 s' > "$scratch/log"
check_probe_result 1 "$scratch/log"
echo "PASS measured overload"
expect_failure "unexpected probe exit" check_probe_result 2 "$scratch/log"
echo 'connection failed' > "$scratch/log"
expect_failure "probe connection failure" check_probe_result 1 "$scratch/log"

# Exercise the actual wrappers with fake Docker and a disposable project.
mkdir -p "$scratch/project/tools" "$scratch/project/sql" "$scratch/bin"
cp tools/{benchmark_common,run_load,run_latency,run_catchup}.sh "$scratch/project/tools/"
echo 'SELECT 1;' > "$scratch/project/sql/001.sql"
cat > "$scratch/bin/docker" <<'MOCK'
#!/usr/bin/env bash
echo "$*" >> "$CALLS"
case "$*" in
    *"pgrep -af"*) exit "$BUSY" ;;
    *"CREATE DATABASE"*) exit 17 ;;
esac
exit 0
MOCK
chmod +x "$scratch/bin/docker"
export PATH="$scratch/bin:$PATH" CALLS="$scratch/docker.log" BUSY=1
expect_failure "invalid engine" bash tools/run_load.sh unknown 26
expect_failure "invalid rate" bash tools/run_load.sh spark 0
expect_failure "invalid pair" bash tools/run_latency.sh '../bad'
[[ ! -e $CALLS ]]
expect_failure "active writer" bash "$scratch/project/tools/run_load.sh" spark 26
if grep -q 'CREATE DATABASE' "$CALLS"; then exit 1; fi
export BUSY=0
for script in run_load run_latency; do
    args=(latmock)
    if [[ $script == run_load ]]; then args=(spark 26); fi
    rc=0
    bash "$scratch/project/tools/$script.sh" "${args[@]}" >"$scratch/output" 2>&1 || rc=$?
    if [[ $rc != 17 ]]; then cat "$scratch/output"; exit 1; fi
    echo "PASS $script propagates database error through tee"
done
if grep -Eq 'compose up|spark-submit' "$CALLS"; then exit 1; fi
echo "RESULT: PASS"
