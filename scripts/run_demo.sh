#!/usr/bin/env bash
# Automated demo & verification runner for the 5 fault-tolerance scenarios.
# Works on Linux, macOS, WSL, and Windows Git Bash.
#
# Usage:
#   ./scripts/run_demo.sh <scenario> [options]
#
# Scenarios:
#   chaos         Random SIGKILLs (Chaos Monkey) with gateways + watchdog_1 immune
#   catastrophe   Simultaneous SIGKILL of all ~43 pipeline/router/wd2/wd3 nodes at t=60s
#   leader        Bully leader election failover (watchdog_3 -> watchdog_2 -> watchdog_1)
#   client-drop   Client crash, MsgClientAbort progressive state cleanup, and new isolated client
#   duplication   Forced message duplication across all stages (DUP_INJECT_RATE)
#   all           Run all 5 scenarios sequentially and print a PASS/FAIL summary
#
# Options:
#   --data <path>       Container dataset path under /data (default: /data/full)
#   --subset <N>        Build a zero-copy hardlink subset of N parquets from datasets/full
#   --interval <dur>    CHAOS_INTERVAL for 'chaos' (default: 1s)
#   --dup-rate <float>  DUP_INJECT_RATE for 'duplication' (default: 0.25)
#   --kill-at <sec>     Seconds before mass kill in 'catastrophe' (default: 60)
#   --clients <N>       Number of concurrent clients (default: 3)
#   --build             Rebuild Docker images before starting
#   --keep-up           Keep containers running after scenario finishes
#   --skip-checker      Skip tp-wikimedia-checker validation

set -euo pipefail
export MSYS_NO_PATHCONV=1

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

PYTHON_BIN="python"
if python3 --version >/dev/null 2>&1; then
    PYTHON_BIN="python3"
fi

SCENARIO="${1:-}"
if [ -z "$SCENARIO" ] || [ "$SCENARIO" = "-h" ] || [ "$SCENARIO" = "--help" ]; then
    sed -n '2,25p' "$0" | sed 's/^# \{0,1\}//'
    exit 0
fi
shift || true

DATA_DIR="/data/full"
SUBSET_N=0
CHAOS_INTERVAL="1s"
DUP_RATE="0.25"
KILL_AT=60
CLIENT_QTY=1
DO_BUILD=0
KEEP_UP=0
SKIP_CHECKER=0

while [ $# -gt 0 ]; do
    case "$1" in
        --data)         DATA_DIR="$2"; shift 2 ;;
        --subset)       SUBSET_N="$2"; shift 2 ;;
        --interval)     CHAOS_INTERVAL="$2"; shift 2 ;;
        --dup-rate)     DUP_RATE="$2"; shift 2 ;;
        --kill-at)      KILL_AT="$2"; shift 2 ;;
        --clients)      CLIENT_QTY="$2"; shift 2 ;;
        --build)        DO_BUILD=1; shift ;;
        --keep-up)      KEEP_UP=1; shift ;;
        --skip-checker) SKIP_CHECKER=1; shift ;;
        *)              echo "Unknown option: $1" >&2; exit 1 ;;
    esac
done

TMP_ENV=".demo_run.env"
TMP_SUBSET_DIR=""
CHECKER_MODE=""
CHECKER_ARG=""

cleanup() {
    rm -f "$TMP_ENV"
    if [ -n "$TMP_SUBSET_DIR" ] && [ -d "$TMP_SUBSET_DIR" ]; then
        rm -rf "$TMP_SUBSET_DIR"
    fi
}
trap cleanup EXIT

prepare_dataset() {
    if [ "$SUBSET_N" -gt 0 ]; then
        local name="_demo_subset_${SUBSET_N}"
        TMP_SUBSET_DIR="$ROOT_DIR/datasets/$name"
        rm -rf "$TMP_SUBSET_DIR"
        mkdir -p "$TMP_SUBSET_DIR"
        local count=0
        while IFS= read -r f; do
            ln "$f" "$TMP_SUBSET_DIR/$(basename "$f")"
            count=$((count + 1))
            if [ "$count" -ge "$SUBSET_N" ]; then
                break
            fi
        done < <(find "$ROOT_DIR/datasets/full" -maxdepth 1 -name '*.parquet' | sort)
        if [ "$count" -eq 0 ]; then
            echo "ERROR: no .parquet files found in datasets/full" >&2
            exit 1
        fi
        DATA_DIR="/data/$name"
        CHECKER_MODE="dir"
        CHECKER_ARG="../datasets/$name"
        echo "=== Prepared hardlink subset: $count parquets ($DATA_DIR) ==="
    else
        local rel="${DATA_DIR#/data/}"
        if [ -d "$ROOT_DIR/tp-wikimedia-checker/expected/$rel" ]; then
            CHECKER_MODE="expected"
            CHECKER_ARG="$rel"
        else
            CHECKER_MODE="dir"
            CHECKER_ARG="../datasets/$rel"
        fi
    fi
}

generate_compose() {
    local chaos_qty="$1"
    local dup_rate="$2"
    cat > "$TMP_ENV" <<EOF
ROUTER_QUANTITY=3
GATEWAY_QUANTITY=3
PARSER_QUANTITY=3
RESULTS_Q1_QUANTITY=3
RESULTS_Q2_QUANTITY=3
TOKENIZER_QUANTITY=3
IMAGES_DOWNLOADER_QUANTITY=3
SPLIT_WORDS_QUANTITY=3
SUM_Q4_QUANTITY=3
TOP20_JOINER_QUANTITY=3
COUNT_WORDS_QUANTITY=3
SUM_Q5_QUANTITY=3
AVG_JOINER_QUANTITY=3
FILTER_Q5_QUANTITY=3
CLIENT_QUANTITY=$CLIENT_QTY
PARTITIONS_R=2
CLIENT_DATA_DIR=$DATA_DIR
MOCK_IMAGE_DOWNLOAD=true
CHAOS_MONKEY_QUANTITY=$chaos_qty
CHAOS_INTERVAL=$CHAOS_INTERVAL
CHAOS_INITIAL_DELAY=5s
CHAOS_COOLDOWN=4s
CHAOS_SIGNAL=SIGKILL
CHAOS_EXCLUDE=rabbitmq,client,chaos_monkey,gateway,watchdog_1
DUP_INJECT_RATE=$dup_rate
EOF
    "$PYTHON_BIN" scripts/gen_scenario.py "$TMP_ENV" docker-compose.yaml
}

reset_cluster() {
    docker compose down -v --remove-orphans >/dev/null 2>&1 || true
    rm -rf output/client_*
    for i in $(seq 1 "$CLIENT_QTY"); do
        mkdir -p "output/client_$i"
    done
}

start_infra() {
    echo "=== Stage 1: Starting pipeline up to router ==="
    if [ "$DO_BUILD" -eq 1 ]; then
        docker compose up -d --build router
        DO_BUILD=0
    else
        docker compose up -d router
    fi
    echo "=== Stage 2: Starting watchdogs (1..3) ==="
    docker compose up -d watchdog_1 watchdog_2 watchdog_3
    sleep 3
}

client_names() {
    local names=()
    for i in $(seq 1 "$CLIENT_QTY"); do
        names+=("client_$i")
    done
    echo "${names[@]}"
}

run_checker() {
    if [ "$SKIP_CHECKER" -eq 1 ]; then
        echo "=== Skipping tp-wikimedia-checker (--skip-checker) ==="
        return 0
    fi
    if [ ! -d "$ROOT_DIR/tp-wikimedia-checker" ]; then
        echo "WARN: tp-wikimedia-checker not found, skipping validation" >&2
        return 0
    fi
    echo "=== Running tp-wikimedia-checker ==="
    local rc=0
    (
        cd "$ROOT_DIR/tp-wikimedia-checker"
        if [ "$CHECKER_MODE" = "expected" ]; then
            go run . -e "$CHECKER_ARG" --check-images ../output
        else
            go run . -d "$CHECKER_ARG" --check-images ../output
        fi
    ) || rc=$?
    echo "=== Checker exit code: $rc ==="
    return "$rc"
}

teardown_if_needed() {
    if [ "$KEEP_UP" -eq 0 ]; then
        echo "=== Tearing down cluster ==="
        docker compose down -v --remove-orphans >/dev/null 2>&1 || true
    else
        echo "=== Keeping cluster up (--keep-up) ==="
    fi
}

print_wd_summary() {
    local restarts=0 leaders=0
    for w in watchdog_1 watchdog_2 watchdog_3; do
        local l
        l=$(docker logs "$w" 2>&1 || true)
        restarts=$((restarts + $(printf '%s\n' "$l" | grep -c 'event=WD_RESTART_EXECUTED' || true)))
        leaders=$((leaders + $(printf '%s\n' "$l" | grep -c 'event=WD_LEADER_CHANGED' || true)))
    done
    echo "=== Watchdog stats: WDRestarts=$restarts | LeaderChanges=$leaders ==="
}

print_rabbit_evidence() {
    local qout non_zero orphan_results
    qout=$(docker compose exec -T rabbitmq rabbitmqctl list_queues -q name messages 2>/dev/null || true)
    non_zero=$(printf '%s\n' "$qout" | awk '$2+0 > 0 { print "  " $1 " = " $2 " msgs" }')
    orphan_results=$(printf '%s\n' "$qout" | awk '$1 ~ /^results\./ { print "  " $1 " (" $2 " msgs)" }')
    if [ -z "$non_zero" ]; then
        echo "=== RabbitMQ evidence: 0 queues with pending messages ==="
    else
        echo "=== RabbitMQ evidence (non-zero queues): ==="
        printf '%s\n' "$non_zero"
    fi
    if [ -z "$orphan_results" ]; then
        echo "=== RabbitMQ results.* queues: 0 remaining (all cleaned up) ==="
    else
        echo "=== RabbitMQ results.* queues still present: ==="
        printf '%s\n' "$orphan_results"
    fi
}

# -----------------------------------------------------------------------------
# Scenario 1: Bajas al azar (Chaos Monkey)
# -----------------------------------------------------------------------------
run_chaos() {
    echo "============================================================"
    echo "  SCENARIO: BAJAS AL AZAR (SIGKILL every $CHAOS_INTERVAL)"
    echo "============================================================"
    generate_compose 1 ""
    reset_cluster
    start_infra

    local clients
    read -r -a clients <<< "$(client_names)"
    echo "=== Stage 3: Starting ${clients[*]} + chaos_monkey ==="
    echo "TIP: In another terminal run: ./scripts/watch_failures.sh"
    local t0 t1
    t0=$(date +%s)
    docker compose up -d "${clients[@]}" chaos_monkey

    local codes
    codes=$(docker wait "${clients[@]}")
    t1=$(date +%s)
    echo "=== Clients exited ($((t1 - t0))s) with codes: $(echo "$codes" | tr '\n' ' ') ==="

    sleep 3
    local kills
    kills=$(docker logs chaos_monkey 2>&1 | grep -c 'msg="killing container"' || true)
    echo "=== Chaos stats: SIGKILLs=$kills ==="
    print_wd_summary
    print_rabbit_evidence

    local rc=0
    run_checker || rc=$?
    teardown_if_needed
    return "$rc"
}

# -----------------------------------------------------------------------------
# Scenario 2: Catástrofe
# -----------------------------------------------------------------------------
run_catastrophe() {
    echo "============================================================"
    echo "  SCENARIO: CATASTROFE (Mass SIGKILL at t=${KILL_AT}s)"
    echo "============================================================"
    generate_compose 0 ""
    reset_cluster
    start_infra

    local clients
    read -r -a clients <<< "$(client_names)"
    echo "=== Stage 3: Starting ${clients[*]} ==="
    echo "TIP: In another terminal run: ./scripts/watch_failures.sh"
    local t0 t1
    t0=$(date +%s)
    docker compose up -d "${clients[@]}"

    echo "=== Running normally for ${KILL_AT}s before catastrophic failure ==="
    sleep "$KILL_AT"

    local victims=()
    while IFS= read -r name; do
        case "$name" in
            rabbitmq|gateway_*|client_*|watchdog_1) continue ;;
            *) victims+=("$name") ;;
        esac
    done < <(docker ps --format '{{.Names}}')

    echo "=== CATASTROPHE: Sending SIGKILL to ${#victims[@]} containers simultaneously ==="
    docker kill -s SIGKILL "${victims[@]}" >/dev/null
    echo "=== Surviving containers immediately after kill: ==="
    docker ps --format "  {{.Names}}  ({{.Status}})" | sort

    for tick in $(seq 1 18); do
        sleep 5
        local alive=0
        for v in "${victims[@]}"; do
            if docker ps --format '{{.Names}}' | grep -qx "$v"; then
                alive=$((alive + 1))
            fi
        done
        echo "=== +$((tick * 5))s after kill: recovered $alive/${#victims[@]} containers ==="
        if [ "$alive" -ge "${#victims[@]}" ]; then
            break
        fi
    done

    local codes
    codes=$(docker wait "${clients[@]}")
    t1=$(date +%s)
    echo "=== Clients exited ($((t1 - t0))s) with codes: $(echo "$codes" | tr '\n' ' ') ==="
    sleep 3
    print_wd_summary
    print_rabbit_evidence

    local rc=0
    run_checker || rc=$?
    teardown_if_needed
    return "$rc"
}

# -----------------------------------------------------------------------------
# Scenario 3: Elección de líder (Bully)
# -----------------------------------------------------------------------------
run_leader() {
    echo "============================================================"
    echo "  SCENARIO: ELECCION DE LIDER (Bully 3 -> 2 -> 1)"
    echo "============================================================"
    generate_compose 0 ""
    reset_cluster
    start_infra

    local clients
    read -r -a clients <<< "$(client_names)"
    echo "=== Stage 3: Starting ${clients[*]} ==="
    echo "TIP: In another terminal run: ./scripts/watch_failures.sh"
    local t0 t1
    t0=$(date +%s)
    docker compose up -d "${clients[@]}"

    sleep 15
    echo "=== Step 1: Killing initial leader watchdog_3 ==="
    docker kill -s SIGKILL watchdog_3 >/dev/null
    sleep 6
    echo "=== Killing parser_1 to verify watchdog_2 acts as leader ==="
    docker kill -s SIGKILL parser_1 >/dev/null
    sleep 8

    echo "=== Step 2: Killing watchdog_3 and watchdog_2 (forcing watchdog_1 leadership) ==="
    docker kill -s SIGKILL watchdog_3 watchdog_2 >/dev/null
    sleep 6
    echo "=== Killing words_shared_0 to verify watchdog_1 acts as leader ==="
    docker kill -s SIGKILL words_shared_0 >/dev/null

    local codes
    codes=$(docker wait "${clients[@]}")
    t1=$(date +%s)
    echo "=== Clients exited ($((t1 - t0))s) with codes: $(echo "$codes" | tr '\n' ' ') ==="

    echo "=== Leadership & Restart timeline (chronological) ==="
    {
        for w in watchdog_1 watchdog_2 watchdog_3; do
            docker logs "$w" 2>&1 \
                | grep -E 'event=(WD_LEADER_CHANGED|WD_LEADERSHIP_ASSUMED|WD_RESTART_EXECUTED)' \
                | sed "s/^time=\([^ ]*\) /\1 [$w] /" || true
        done
    } | sort
    print_rabbit_evidence

    local rc=0
    run_checker || rc=$?
    teardown_if_needed
    return "$rc"
}

# -----------------------------------------------------------------------------
# Scenario 4: Caída de clientes / Limpieza de archivos y aislamiento
# -----------------------------------------------------------------------------
count_state_files() {
    local total=0
    for n in gateway_1 gateway_2 gateway_3 parser_1 words_shared_0 top20_reducer_0 avg_joiner_1 filter_q5_1; do
        local c
        c=$(docker exec "$n" sh -c 'find /var/lib/tp-state -type f 2>/dev/null | wc -l' 2>/dev/null || echo 0)
        c=$(echo "$c" | tr -d '[:space:]')
        total=$((total + c))
    done
    echo "$total"
}

run_client_drop() {
    echo "============================================================"
    echo "  SCENARIO: CAIDA DE CLIENTES / LIMPIEZA Y AISLAMIENTO"
    echo "============================================================"
    if [ "$CLIENT_QTY" -lt 3 ]; then
        CLIENT_QTY=3
    fi
    generate_compose 0 ""
    reset_cluster
    start_infra

    echo "=== Starting client_1 and client_2 (holding client_3 for isolation test) ==="
    local t0 t1
    t0=$(date +%s)
    docker compose up -d client_1 client_2

    echo "=== Running client_1 + client_2 for 40s ==="
    sleep 40
    echo "=== State files BEFORE kill (across 8 probed nodes): $(count_state_files) ==="
    echo "=== Sample per-client files on disk BEFORE kill: ==="
    for n in gateway_1 gateway_2 parser_1 words_shared_0 top20_reducer_0 filter_q5_1; do
        docker exec "$n" sh -c 'find /var/lib/tp-state -type f 2>/dev/null' 2>/dev/null \
            | head -n 4 | sed "s/^/  [$n] /" || true
    done
    echo "=== Active RabbitMQ results.* queues BEFORE kill: ==="
    docker compose exec -T rabbitmq rabbitmqctl list_queues -q name messages 2>/dev/null \
        | awk '$1 ~ /^results\./ { print "  " $1 " (" $2 " msgs)" }' || true

    echo "=== Killing client_1 with SIGKILL ==="
    docker kill -s SIGKILL client_1 >/dev/null

    for t in 1 2 3 4 5 6; do
        sleep 5
        echo "=== +$((t * 5))s after kill: state_files=$(count_state_files) ==="
        if [ "$t" -eq 3 ]; then
            echo "=== Starting NEW isolated client_3 at +15s ==="
            docker compose up -d client_3
        fi
    done

    local codes
    codes=$(docker wait client_2 client_3)
    t1=$(date +%s)
    echo "=== client_2 & client_3 exited ($((t1 - t0))s) with codes: $(echo "$codes" | tr '\n' ' ') ==="

    sleep 5
    echo "=== State files AFTER completion (across 8 probed nodes): $(count_state_files) ==="
    echo "=== Full disk audit of /var/lib/tp-state across ALL pipeline/gateway nodes: ==="
    local leftover_client_files=0
    while IFS= read -r n; do
        case "$n" in
            rabbitmq|watchdog_*|client_*|router|chaos_monkey) continue ;;
        esac
        local files
        files=$(docker exec "$n" sh -c 'find /var/lib/tp-state -type f 2>/dev/null' 2>/dev/null || true)
        if [ -n "$files" ]; then
            local cfiles
            cfiles=$(printf '%s\n' "$files" | grep -cE 'client_record_|state_' || true)
            leftover_client_files=$((leftover_client_files + cfiles))
            printf '%s\n' "$files" | sed "s/^/  [$n] /"
        fi
    done < <(docker ps --format '{{.Names}}' | sort)
    echo "=== Leftover per-client state/record files: $leftover_client_files (expected: 0; only global TTL sets remain) ==="
    print_rabbit_evidence
    echo "=== Gateway abort logs ==="
    for g in gateway_1 gateway_2 gateway_3; do
        docker logs "$g" 2>&1 | grep -E 'aborting|ClientAbort|disconnected' | head -n 5 | sed "s/^/[$g] /" || true
    done

    # Remove partial output/client_1 so checker validates client_2 and client_3 cleanly
    rm -rf output/client_1
    local rc=0
    run_checker || rc=$?
    mkdir -p output/client_1
    teardown_if_needed
    return "$rc"
}

# -----------------------------------------------------------------------------
# Scenario 5: Duplicación de mensajes
# -----------------------------------------------------------------------------
run_duplication() {
    echo "============================================================"
    echo "  SCENARIO: DUPLICACION DE MENSAJES (DUP_INJECT_RATE=$DUP_RATE)"
    echo "============================================================"
    generate_compose 0 "$DUP_RATE"
    reset_cluster
    start_infra

    local clients
    read -r -a clients <<< "$(client_names)"
    echo "=== Stage 3: Starting ${clients[*]} ==="
    local t0 t1
    t0=$(date +%s)
    docker compose up -d "${clients[@]}"

    local codes
    codes=$(docker wait "${clients[@]}")
    t1=$(date +%s)
    echo "=== Clients exited ($((t1 - t0))s) with codes: $(echo "$codes" | tr '\n' ' ') ==="

    sleep 3
    local dup_total=0 dup_nodes=0 dup_lines=""
    while IFS= read -r n; do
        case "$n" in
            rabbitmq|watchdog_*|client_*) continue ;;
        esac
        local last
        last=$(docker logs "$n" 2>&1 | grep 'event=DUP_INJECTED' | tail -n 1 || true)
        if [ -n "$last" ]; then
            local val
            val=$(echo "$last" | sed -n 's/.*total=\([0-9]*\).*/\1/p')
            if [ -n "$val" ]; then
                dup_total=$((dup_total + val))
                dup_nodes=$((dup_nodes + 1))
                dup_lines+="$(printf '%6d  %s\n' "$val" "$n")"$'\n'
            fi
        fi
    done < <(docker ps --format '{{.Names}}')
    echo "=== Duplication stats: >=${dup_total} duplicates injected across ${dup_nodes} nodes ==="
    echo "=== Top nodes by injected duplicates: ==="
    printf '%s' "$dup_lines" | sort -rn | head -n 15 | sed 's/^/  /'
    print_rabbit_evidence

    local rc=0
    run_checker || rc=$?
    teardown_if_needed
    return "$rc"
}

prepare_dataset

case "$SCENARIO" in
    chaos)       run_chaos ;;
    catastrophe) run_catastrophe ;;
    leader)      run_leader ;;
    client-drop) run_client_drop ;;
    duplication) run_duplication ;;
    all)
        overall=0
        summary=""
        for sc in chaos catastrophe leader client-drop duplication; do
            if "run_${sc//-/_}"; then
                summary+="$(printf '  %-14s PASS\n' "$sc")"
            else
                summary+="$(printf '  %-14s FAIL\n' "$sc")"
                overall=1
            fi
        done
        echo "============================================================"
        echo "  DEMO SUITE SUMMARY"
        echo "============================================================"
        printf '%s\n' "$summary"
        exit "$overall"
        ;;
    *)
        echo "Unknown scenario: $SCENARIO (expected: chaos | catastrophe | leader | client-drop | duplication | all)" >&2
        exit 1
        ;;
esac
