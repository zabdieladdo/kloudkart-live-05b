#!/usr/bin/env bash
# Shared by the three host-side benchmark scripts. Callers enable strict mode.
readonly BENCH_ROLE=${KK_DB_ROLE:-kloudkart}
readonly BENCH_ADMIN=${KK_ADMIN_DB:-kloudkart}
readonly BENCH_COHORT=${KK_COHORT:-cohort_1}

admin() {
    docker compose exec -T db psql -X -U "$BENCH_ROLE" -d "$BENCH_ADMIN" -v ON_ERROR_STOP=1 -qAt "$@" </dev/null
}

sql() {
    docker compose exec -T db psql -X -U "$BENCH_ROLE" -d "$PGDATABASE" -v ON_ERROR_STOP=1 -qAt "$@"
}

apply_schema() {
    local migration
    for migration in sql/0*.sql; do
        sql -f - < "$migration" || return 1
    done
}

require_idle_stack() {
    # Hold a per-checkout lock for the duration of the benchmark.
    exec 9<tools/benchmark_common.sh
    flock -n 9 || { echo "Another benchmark is running" >&2; return 1; }
    docker compose exec -T spark bash -c '
        if pgrep -af "[s]tream_events.py|[s]ingle_process_ingest.py" ; then
            echo "Stop the running writer before benchmarking" >&2
            exit 1
        else
            result=$?
            [[ $result == 1 ]]
        fi' </dev/null || return 1
    admin -c 'SELECT 1' >/dev/null
}

container_name() {
    local id
    id=$(docker compose ps -q "$1") || return 1
    [[ -n "$id" ]] || { echo "Missing service $1" >&2; return 1; }
    docker inspect --format '{{.Name}}' "$id" | sed 's#^/##'
}

resolve_containers() {
    SPARK=$(container_name spark) || return 1
    DBC=$(container_name db) || return 1
}

inlog() {
    docker compose exec -T spark grep -q "$1" /tmp/job.log </dev/null 2>/dev/null
}

wait_for_writer() {
    local stage=$1 deadline=$((SECONDS + ${2:-120}))
    while (( SECONDS < deadline )); do
        if inlog '^exit='; then
            if [[ $stage == shutdown ]] && inlog '^exit=0$'; then return 0; fi
            echo "Writer exited unexpectedly during $stage" >&2
            return 1
        fi
        if [[ $stage == startup ]] && inlog '^started:'; then return 0; fi
        sleep 0.5
    done
    echo "Timed out during writer $stage" >&2
    return 1
}

wait_for_drain() {
    local expected=$1 statement=$2 deadline=$((SECONDS + $3)) actual
    [[ $expected =~ ^[0-9]+$ ]] && (( expected > 0 )) || { echo "No valid input count" >&2; return 1; }
    while (( SECONDS < deadline )); do
        if inlog '^exit='; then echo "Writer exited while draining" >&2; return 1; fi
        actual=$(sql -c "$statement" </dev/null) || return 1
        if [[ $actual == "$expected" ]]; then return 0; fi
        sleep 0.5
    done
    echo "Drain timed out. Expected $expected, observed ${actual:-unknown}" >&2
    return 1
}

cleanup_benchmark() {
    local status=$? pid
    trap - EXIT
    set +e
    for pid in $(jobs -pr); do kill -TERM "$pid" 2>/dev/null; done
    rm -f -- "$PHASE"
    if [[ -n ${probe_errors:-} ]]; then rm -f -- "$probe_errors"; fi
    if [[ ${pair_changed:-0} == 1 ]]; then
        if (( status != 0 )); then
            docker compose exec -T spark tail -20 /tmp/job.log </dev/null >&2
        fi
        env -u LANDING_DIR -u PGDATABASE docker compose up -d --no-deps spark || status=1
    fi
    exit "$status"
}

prepare_pair() {
    trap cleanup_benchmark EXIT
    require_idle_stack
    local exists
    exists=$(admin -c "SELECT 1 FROM pg_database WHERE datname = '$PGDATABASE'")
    if [[ -e $LANDING_DIR || -n $exists ]]; then
        echo "$LANDING_DIR or $PGDATABASE already exists. Choose a fresh pair." >&2
        return 1
    fi
    mkdir "$LANDING_DIR"
    admin -c "CREATE DATABASE $PGDATABASE"
    apply_schema
    pair_changed=1
    docker compose up -d --no-deps spark
    resolve_containers
}

check_probe_result() {
    local status=$1 log=$2
    if (( status == 0 )); then return 0; fi
    if (( status == 1 )) && grep -Eq 'not visible after [0-9]+ s$' "$log"; then
        echo "Canary timeout recorded as a freshness breach. Continue to drain and reconcile."
        return 0
    fi
    echo "Probe failed with exit $status. Inspect $log" >&2
    return "$status"
}
