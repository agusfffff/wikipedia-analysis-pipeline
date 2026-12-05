#!/usr/bin/env bash
# Automated demo & verification runner for the 5 fault-tolerance scenarios.
# Works on Linux, macOS, WSL, and Windows Git Bash.
#
# Usage:
#   ./scripts/run_demo.sh <scenario> [options]
#
# Scenarios:
#   chaos-random  Random SIGKILLs (Chaos Monkey) with gateways + watchdog_1 immune
#   catastrophe   Simultaneous SIGKILL of all ~43 pipeline/router/wd2/wd3 nodes at t=60s
#   leader        Bully leader election failover (watchdog_3 -> watchdog_2 -> watchdog_1)
#   client-drop   Client crash, MsgClientAbort progressive state cleanup, and new isolated client
#   duplication   Forced message duplication across all stages (DUP_INJECT_RATE)
#   all           Run all 5 scenarios sequentially and print a PASS/FAIL summary
#
# Options:
#   --data <path>       Container dataset path under /data (default: /data/full)
#   --subset <N>        Build a zero-copy hardlink subset of N parquets from datasets/full
#   --interval <dur>    CHAOS_INTERVAL for 'chaos-random' / '--chaos-after' (default: 1s)
#   --dup-rate <float>  DUP_INJECT_RATE for 'duplication' (default: 0.25)
#   --kill-at <sec>     Seconds before mass kill in 'catastrophe' (default: 60)
#   --chaos-after       Spawn chaos_monkey after the main fault phase (catastrophe/leader/client-drop/duplication)
#   --clients <N>       Number of concurrent clients (default: 1)
#   --replicas <N>      Number of replicas per worker/router/gateway (default: 3)
#   --partitions <N>    Number of Q3/Q4 sharding partitions PARTITIONS_R (default: 2)
#   --split             Split dataset parquets evenly across the N clients (hardlinks)
#   --mock-images       Use realistic mock image API directly from start (MOCK_IMAGE_DOWNLOAD=true; default: real Wikimedia API with automatic mock failover)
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
    sed -n '2,30p' "$0" | sed 's/^# \{0,1\}//'
    exit 0
fi
shift || true

DATA_DIR="/data/full"
SUBSET_N=0
CHAOS_INTERVAL="1s"
DUP_RATE="0.25"
KILL_AT=60
CHAOS_AFTER=0
CLIENT_QTY=1
REPLICAS=3
PARTITIONS_R=2
SPLIT=0
MOCK_IMAGES="false"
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
        --chaos-after)  CHAOS_AFTER=1; shift ;;
        --clients)      CLIENT_QTY="$2"; shift 2 ;;
        --replicas)     REPLICAS="$2"; shift 2 ;;
        --partitions)   PARTITIONS_R="$2"; shift 2 ;;
        --split)        SPLIT=1; shift ;;
        --mock-images)  MOCK_IMAGES="true"; shift ;;
        --build)        DO_BUILD=1; shift ;;
        --keep-up)      KEEP_UP=1; shift ;;
        --skip-checker) SKIP_CHECKER=1; shift ;;
        *)              echo "Unknown option: $1" >&2; exit 1 ;;
    esac
done

TMP_ENV=".demo_run.env"
TMP_SUBSET_DIR=""
TMP_SPLIT_DIRS=()
SPLIT_RELS=()
CHECKER_MODE=""
CHECKER_ARG=""

cleanup() {
    rm -f "$TMP_ENV"
    if [ -n "$TMP_SUBSET_DIR" ] && [ -d "$TMP_SUBSET_DIR" ]; then
        rm -rf "$TMP_SUBSET_DIR"
    fi
    for d in "${TMP_SPLIT_DIRS[@]}"; do
        if [ -n "$d" ] && [ -d "$d" ]; then
            rm -rf "$d"
        fi
    done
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
        echo "[demo] subset: $count parquets ($DATA_DIR)"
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

prepare_split_dirs() {
    SPLIT_RELS=()
    if [ "$SPLIT" -eq 0 ] || [ "$CLIENT_QTY" -le 1 ]; then
        return 0
    fi
    # Reuse pre-balanced datasets/full_p1..p3 when splitting /data/full across 3 clients
    if [ "$DATA_DIR" = "/data/full" ] && [ "$CLIENT_QTY" -eq 3 ] \
        && [ -d "$ROOT_DIR/datasets/full_p1" ] \
        && [ -d "$ROOT_DIR/datasets/full_p2" ] \
        && [ -d "$ROOT_DIR/datasets/full_p3" ]; then
        SPLIT_RELS=("full_p1" "full_p2" "full_p3")
        echo "[demo] split: reusing pre-balanced datasets/full_p1..p3"
        return 0
    fi
    for d in "${TMP_SPLIT_DIRS[@]}"; do
        [ -n "$d" ] && [ -d "$d" ] && rm -rf "$d"
    done
    TMP_SPLIT_DIRS=()
    local src_rel="${DATA_DIR#/data/}"
    local src_dir="$ROOT_DIR/datasets/$src_rel"
    for i in $(seq 1 "$CLIENT_QTY"); do
        local name="_demo_split_p${i}"
        local dir="$ROOT_DIR/datasets/$name"
        rm -rf "$dir"
        mkdir -p "$dir"
        TMP_SPLIT_DIRS+=("$dir")
        SPLIT_RELS+=("$name")
    done
    local idx=0
    while IFS= read -r f; do
        local slot=$((idx % CLIENT_QTY))
        ln "$f" "${TMP_SPLIT_DIRS[$slot]}/$(basename "$f")"
        idx=$((idx + 1))
    done < <(find "$src_dir" -maxdepth 1 -name '*.parquet' | sort)
    if [ "$idx" -eq 0 ]; then
        echo "ERROR: no .parquet files found in $src_dir to split" >&2
        exit 1
    fi
    echo "[demo] split: $idx parquets across $CLIENT_QTY clients"
}

generate_compose() {
    local chaos_qty="$1"
    local dup_rate="$2"
    prepare_split_dirs
    cat > "$TMP_ENV" <<EOF
ROUTER_QUANTITY=$REPLICAS
GATEWAY_QUANTITY=$REPLICAS
PARSER_QUANTITY=$REPLICAS
RESULTS_Q1_QUANTITY=$REPLICAS
RESULTS_Q2_QUANTITY=$REPLICAS
TOKENIZER_QUANTITY=$REPLICAS
IMAGES_DOWNLOADER_QUANTITY=$REPLICAS
SPLIT_WORDS_QUANTITY=$REPLICAS
SUM_Q4_QUANTITY=$REPLICAS
TOP20_JOINER_QUANTITY=$REPLICAS
COUNT_WORDS_QUANTITY=$REPLICAS
SUM_Q5_QUANTITY=$REPLICAS
AVG_JOINER_QUANTITY=$REPLICAS
FILTER_Q5_QUANTITY=$REPLICAS
CLIENT_QUANTITY=$CLIENT_QTY
PARTITIONS_R=$PARTITIONS_R
CLIENT_DATA_DIR=$DATA_DIR
MOCK_IMAGE_DOWNLOAD=$MOCK_IMAGES
CHAOS_MONKEY_QUANTITY=$chaos_qty
CHAOS_INTERVAL=$CHAOS_INTERVAL
CHAOS_INITIAL_DELAY=5s
CHAOS_COOLDOWN=4s
CHAOS_SIGNAL=SIGKILL
CHAOS_EXCLUDE=rabbitmq,client,chaos_monkey,gateway,watchdog_1
DUP_INJECT_RATE=$dup_rate
EOF
    if [ "${#SPLIT_RELS[@]}" -gt 0 ]; then
        for i in $(seq 1 "$CLIENT_QTY"); do
            echo "CLIENT_${i}_DATA_DIR=/data/${SPLIT_RELS[$((i - 1))]}" >> "$TMP_ENV"
        done
    fi
    "$PYTHON_BIN" scripts/gen_scenario.py "$TMP_ENV" docker-compose.yaml
}

reset_cluster() {
    docker compose down -v --remove-orphans >/dev/null 2>&1 || true
    # On Linux the containers write output/ as root; fall back to deleting it from a container
    if ! rm -rf output/client_* 2>/dev/null; then
        docker run --rm -v "$ROOT_DIR/output:/output" --entrypoint sh tp-wikimedia \
            -c 'rm -rf /output/client_*'
    fi
    for i in $(seq 1 "$CLIENT_QTY"); do
        mkdir -p "output/client_$i"
    done
}

start_infra() {
    local routers=()
    for i in $(seq 1 "$REPLICAS"); do
        routers+=("router_$i")
    done
    echo "[demo] starting pipeline + ${routers[*]}"
    if [ "$DO_BUILD" -eq 1 ]; then
        docker compose build rabbitmq router_1
        DO_BUILD=0
    fi
    docker compose up -d "${routers[@]}"
    echo "[demo] starting watchdogs (1..3)"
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
        echo "[checker] skipped (--skip-checker)"
        return 0
    fi
    if [ ! -d "$ROOT_DIR/tp-wikimedia-checker" ]; then
        echo "[checker] not found, skipping" >&2
        return 0
    fi
    echo "[checker] running..."
    local rc=0
    if [ "${#SPLIT_RELS[@]}" -gt 0 ]; then
        for i in $(seq 1 "$CLIENT_QTY"); do
            if [ ! -d "$ROOT_DIR/output/client_$i" ]; then
                continue
            fi
            local rel="${SPLIT_RELS[$((i - 1))]}"
            (
                cd "$ROOT_DIR/tp-wikimedia-checker"
                go run . -d "../datasets/$rel" --check-images "../output/client_$i"
            ) || rc=$?
        done
    else
        (
            cd "$ROOT_DIR/tp-wikimedia-checker"
            if [ "$CHECKER_MODE" = "expected" ]; then
                go run . -e "$CHECKER_ARG" --check-images ../output
            else
                go run . -d "$CHECKER_ARG" --check-images ../output
            fi
        ) || rc=$?
    fi
    echo "[checker] exit=$rc"
    return "$rc"
}

teardown_if_needed() {
    if [ "$KEEP_UP" -eq 0 ]; then
        echo "[demo] tearing down cluster"
        docker compose down -v --remove-orphans >/dev/null 2>&1 || true
    else
        echo "[demo] keeping cluster up (--keep-up)"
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
    echo "[wd] restarts=$restarts leader_changes=$leaders"
}

CHAOS_STARTED=0

maybe_spawn_chaos_after() {
    local label="$1"
    shift
    CHAOS_STARTED=0
    if [ "$CHAOS_AFTER" -ne 1 ]; then
        return 0
    fi
    local ps_names running_clients=0 c
    ps_names=$(docker ps --format '{{.Names}}' | tr -d '\r')
    for c in "$@"; do
        if printf '%s\n' "$ps_names" | grep -qx "$c"; then
            running_clients=$((running_clients + 1))
        fi
    done
    if [ "$running_clients" -gt 0 ]; then
        echo "[$label] spawning chaos_monkey (interval=$CHAOS_INTERVAL)"
        docker compose up -d --no-deps --no-recreate chaos_monkey
        CHAOS_STARTED=1
    else
        echo "[$label] clients already finished before chaos_after phase; skipping chaos_monkey"
    fi
}

print_chaos_after_summary() {
    if [ "$CHAOS_STARTED" -eq 1 ]; then
        local kills
        kills=$(docker logs chaos_monkey 2>&1 | grep -c 'msg="killing container"' || true)
        echo "[chaos] sigkills=$kills"
    fi
}

print_client_timings() {
    local c summary
    for c in "$@"; do
        summary=$(docker logs "$c" 2>&1 | awk '/Query duration summary/{flag=1} flag{print} /Successfully completed all operations/{flag=0}' | grep -v 'Successfully completed all operations' || true)
        if [ -n "$summary" ]; then
            echo "[timings] $c:"
            printf '%s\n' "$summary" | sed 's/^/  /'
        fi
    done
}

print_q2_summary() {
    local real=0 mock=0 trips=0 i d l
    for i in $(seq 1 "$REPLICAS"); do
        d="images_downloader_$i"
        l=$(docker logs "$d" 2>&1 || true)
        real=$((real + $(printf '%s\n' "$l" | grep -cE 'event=Q2_IMAGE_DOWNLOADED.*source=real' || true)))
        mock=$((mock + $(printf '%s\n' "$l" | grep -cE 'event=Q2_IMAGE_DOWNLOADED.*source=mock' || true)))
        trips=$((trips + $(printf '%s\n' "$l" | grep -c 'switching to mock image API fallback' || true)))
    done
    local total=$((real + mock))
    if [ "$total" -gt 0 ]; then
        local pct=$(( (mock * 100) / total ))
        echo "[q2] images: total=$total real=$real mock=$mock (${pct}% mock) fallback_trips=$trips"
    fi
}

print_rabbit_evidence() {
    local qout non_zero orphan_results
    for _ in $(seq 1 15); do
        qout=$(docker compose exec -T rabbitmq rabbitmqctl list_queues -q name messages 2>/dev/null || true)
        non_zero=$(printf '%s\n' "$qout" | awk '$2+0 > 0 { print "  " $1 " = " $2 " msgs" }')
        orphan_results=$(printf '%s\n' "$qout" | awk '$1 ~ /^results\./ { print "  " $1 " (" $2 " msgs)" }')
        if [ -z "$non_zero" ] && [ -z "$orphan_results" ]; then
            break
        fi
        sleep 2
    done
    if [ -z "$non_zero" ]; then
        echo "[rabbit] pending_queues=0"
    else
        echo "[rabbit] non-zero queues:"
        printf '%s\n' "$non_zero"
    fi
    if [ -z "$orphan_results" ]; then
        echo "[rabbit] results.*_queues=0"
    else
        echo "[rabbit] results.* queues remaining:"
        printf '%s\n' "$orphan_results"
    fi
}

# -----------------------------------------------------------------------------
# Scenario 1: Bajas al azar (Chaos Monkey)
# -----------------------------------------------------------------------------
run_chaos_random() {
    echo "------------------------------------------------------------"
    echo "scenario: chaos-random (interval=$CHAOS_INTERVAL)"
    echo "------------------------------------------------------------"
    generate_compose 1 ""
    reset_cluster
    start_infra

    local clients
    read -r -a clients <<< "$(client_names)"
    echo "[demo] starting ${clients[*]} + chaos_monkey"
    echo "[demo] watch_failures: ./scripts/watch_failures.sh"
    local t0 t1
    t0=$(date +%s)
    docker compose up -d "${clients[@]}" chaos_monkey

    local codes
    codes=$(docker wait "${clients[@]}")
    t1=$(date +%s)
    echo "[demo] clients exited ($((t1 - t0))s) codes=$(echo "$codes" | tr '\n' ' ')"
    print_client_timings "${clients[@]}"
    print_q2_summary

    sleep 3
    local kills
    kills=$(docker logs chaos_monkey 2>&1 | grep -c 'msg="killing container"' || true)
    echo "[chaos] sigkills=$kills"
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
    echo "------------------------------------------------------------"
    if [ "$CHAOS_AFTER" -eq 1 ]; then
        echo "scenario: catastrophe (kill_at=${KILL_AT}s, chaos_after=on, interval=$CHAOS_INTERVAL)"
    else
        echo "scenario: catastrophe (kill_at=${KILL_AT}s)"
    fi
    echo "------------------------------------------------------------"
    generate_compose "$CHAOS_AFTER" ""
    reset_cluster
    start_infra

    local clients
    read -r -a clients <<< "$(client_names)"
    echo "[demo] starting ${clients[*]}"
    echo "[demo] watch_failures: ./scripts/watch_failures.sh"
    local t0 t1
    t0=$(date +%s)
    docker compose up -d "${clients[@]}"

    echo "[catastrophe] waiting ${KILL_AT}s before mass kill..."
    sleep "$KILL_AT"

    local victims=()
    while IFS= read -r name; do
        name="${name%$'\r'}"
        case "$name" in
            ""|rabbitmq|gateway_*|client_*|watchdog_1|chaos_monkey) continue ;;
            *) victims+=("$name") ;;
        esac
    done < <(docker ps --format '{{.Names}}')

    echo "[catastrophe] sending SIGKILL to ${#victims[@]} containers"
    docker kill -s SIGKILL "${victims[@]}" >/dev/null
    echo "[catastrophe] surviving containers:"
    docker ps --format "  {{.Names}}  ({{.Status}})" | sort

    local recovered=0
    for tick in $(seq 1 18); do
        sleep 5
        local ps_names alive=0
        ps_names=$(docker ps --format '{{.Names}}' | tr -d '\r')
        for v in "${victims[@]}"; do
            if printf '%s\n' "$ps_names" | grep -qx "$v"; then
                alive=$((alive + 1))
            fi
        done
        echo "[catastrophe] +$((tick * 5))s recovered=$alive/${#victims[@]}"
        if [ "$alive" -ge "${#victims[@]}" ]; then
            recovered=1
            break
        fi
    done

    maybe_spawn_chaos_after "catastrophe" "${clients[@]}"

    local codes
    codes=$(docker wait "${clients[@]}")
    t1=$(date +%s)
    echo "[demo] clients exited ($((t1 - t0))s) codes=$(echo "$codes" | tr '\n' ' ')"
    print_client_timings "${clients[@]}"
    print_q2_summary
    sleep 3
    print_chaos_after_summary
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
    echo "------------------------------------------------------------"
    if [ "$CHAOS_AFTER" -eq 1 ]; then
        echo "scenario: leader (bully 3 -> 2 -> 1, chaos_after=on, interval=$CHAOS_INTERVAL)"
    else
        echo "scenario: leader (bully 3 -> 2 -> 1)"
    fi
    echo "------------------------------------------------------------"
    generate_compose "$CHAOS_AFTER" ""
    reset_cluster
    start_infra

    local clients
    read -r -a clients <<< "$(client_names)"
    echo "[demo] starting ${clients[*]}"
    echo "[demo] watch_failures: ./scripts/watch_failures.sh"
    local t0 t1
    t0=$(date +%s)
    docker compose up -d "${clients[@]}"

    sleep 15
    echo "[leader] killing watchdog_3 (expecting watchdog_2)"
    docker kill -s SIGKILL watchdog_3 >/dev/null
    sleep 6
    echo "[leader] killing parser_1 (checking watchdog_2 restarts it)"
    docker kill -s SIGKILL parser_1 >/dev/null
    sleep 8

    echo "[leader] killing watchdog_3 + watchdog_2 (expecting watchdog_1)"
    docker kill -s SIGKILL watchdog_3 watchdog_2 >/dev/null
    sleep 6
    echo "[leader] killing words_shared_1 (checking watchdog_1 restarts it)"
    docker kill -s SIGKILL words_shared_1 >/dev/null

    if [ "$CHAOS_AFTER" -eq 1 ]; then
        sleep 6
        maybe_spawn_chaos_after "leader" "${clients[@]}"
    fi

    local codes
    codes=$(docker wait "${clients[@]}")
    t1=$(date +%s)
    echo "[demo] clients exited ($((t1 - t0))s) codes=$(echo "$codes" | tr '\n' ' ')"
    print_client_timings "${clients[@]}"
    print_q2_summary
    print_chaos_after_summary

    echo "[leader] timeline:"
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
    local nodes=("parser_1" "words_shared_1" "top20_reducer_1" "avg_joiner_1" "filter_q5_1")
    for i in $(seq 1 "$REPLICAS"); do
        nodes+=("gateway_$i")
    done
    for n in "${nodes[@]}"; do
        local c
        c=$(docker exec "$n" sh -c 'find /var/lib/tp-state -type f 2>/dev/null | wc -l' 2>/dev/null || echo 0)
        c=$(echo "$c" | tr -d '[:space:]')
        total=$((total + c))
    done
    echo "$total"
}

run_client_drop() {
    echo "------------------------------------------------------------"
    if [ "$CHAOS_AFTER" -eq 1 ]; then
        echo "scenario: client-drop (abort cleanup & isolation, chaos_after=on, interval=$CHAOS_INTERVAL)"
    else
        echo "scenario: client-drop (abort cleanup & isolation)"
    fi
    echo "------------------------------------------------------------"
    if [ "$CLIENT_QTY" -lt 3 ]; then
        CLIENT_QTY=3
    fi
    generate_compose "$CHAOS_AFTER" ""
    reset_cluster
    start_infra

    echo "[demo] starting client_1 client_2 (holding client_3)"
    echo "[demo] watch_abort: ./scripts/watch_abort.sh"
    local t0 t1
    t0=$(date +%s)
    docker compose up -d client_1 client_2

    echo "[client-drop] running 40s before killing client_1..."
    sleep 40
    echo "[audit] state_files before kill (8 nodes): $(count_state_files)"
    echo "[audit] sample files before kill:"
    for n in gateway_1 gateway_2 parser_1 words_shared_1 top20_reducer_1 filter_q5_1; do
        docker exec "$n" sh -c 'find /var/lib/tp-state -type f 2>/dev/null' 2>/dev/null \
            | head -n 4 | sed "s/^/  [$n] /" || true
    done
    echo "[rabbit] active results.* queues before kill:"
    docker compose exec -T rabbitmq rabbitmqctl list_queues -q name messages 2>/dev/null \
        | awk '$1 ~ /^results\./ { print "  " $1 " (" $2 " msgs)" }' || true

    echo "[client-drop] killing client_1 (SIGKILL)"
    docker kill -s SIGKILL client_1 >/dev/null

    for t in 1 2 3 4 5 6; do
        sleep 5
        echo "[client-drop] +$((t * 5))s state_files=$(count_state_files)"
        if [ "$t" -eq 3 ]; then
            echo "[client-drop] +15s starting isolated client_3"
            docker compose up -d client_3
        fi
    done

    maybe_spawn_chaos_after "client-drop" client_2 client_3

    local codes
    codes=$(docker wait client_2 client_3)
    t1=$(date +%s)
    echo "[demo] client_2 & client_3 exited ($((t1 - t0))s) codes=$(echo "$codes" | tr '\n' ' ')"
    print_client_timings client_2 client_3
    print_q2_summary
    print_chaos_after_summary

    sleep 5
    echo "[audit] state_files after completion (8 nodes): $(count_state_files)"
    echo "[audit] /var/lib/tp-state:"
    local leftover_client_files=0
    while IFS= read -r n; do
        case "$n" in
            rabbitmq|watchdog_*|client_*|router|router_*|chaos_monkey) continue ;;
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
    echo "[audit] leftover client files: $leftover_client_files"
    print_rabbit_evidence
    echo "[audit] ClientAbort propagation & state file deletion summary:"
    local stages=(gateway parser results_q1 images_downloader results_q2 tokenizer split_words words_shared sum_q4 top20_reducer top20_joiner count_words sum_q5 avg_joiner filter_q5)
    local all_ps
    all_ps=$(docker ps --format '{{.Names}}' | tr -d '\r' | sort)
    for st in "${stages[@]}"; do
        local abort_hits=0 del_hits=0 sample=""
        while IFS= read -r n; do
            case "$n" in
                "${st}_"*|"$st")
                    local logs
                    logs=$(docker logs "$n" 2>&1 | grep -E 'event=(CLIENT_ABORT_STARTED|CLIENT_ABORT_PROPAGATED|CLIENT_ABORT_APPLIED|CLIENT_STATE_DELETED)' || true)
                    if [ -n "$logs" ]; then
                        local ah dh
                        ah=$(printf '%s\n' "$logs" | grep -cE 'event=CLIENT_ABORT_' || true)
                        dh=$(printf '%s\n' "$logs" | grep -cE 'event=CLIENT_STATE_DELETED' || true)
                        abort_hits=$((abort_hits + ah))
                        del_hits=$((del_hits + dh))
                        if [ -z "$sample" ]; then
                            sample=$(printf '%s\n' "$logs" | grep -m1 -E 'event=CLIENT_ABORT_' || printf '%s\n' "$logs" | head -n 1)
                        fi
                    fi
                    ;;
            esac
        done <<< "$all_ps"
        if [ "$abort_hits" -gt 0 ] || [ "$del_hits" -gt 0 ]; then
            printf '  %-18s abort_events=%-3d files_deleted=%-3d\n' "$st" "$abort_hits" "$del_hits"
        fi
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
    echo "------------------------------------------------------------"
    if [ "$CHAOS_AFTER" -eq 1 ]; then
        echo "scenario: duplication (rate=$DUP_RATE, chaos_after=on, interval=$CHAOS_INTERVAL)"
    else
        echo "scenario: duplication (rate=$DUP_RATE)"
    fi
    echo "------------------------------------------------------------"
    generate_compose "$CHAOS_AFTER" "$DUP_RATE"
    reset_cluster
    start_infra

    local clients
    read -r -a clients <<< "$(client_names)"
    echo "[demo] starting ${clients[*]}"
    local t0 t1
    t0=$(date +%s)
    docker compose up -d "${clients[@]}"
    maybe_spawn_chaos_after "duplication" "${clients[@]}"

    local codes
    codes=$(docker wait "${clients[@]}")
    t1=$(date +%s)
    echo "[demo] clients exited ($((t1 - t0))s) codes=$(echo "$codes" | tr '\n' ' ')"
    print_client_timings "${clients[@]}"
    print_q2_summary

    sleep 3
    print_chaos_after_summary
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
    echo "[dup] injected>=${dup_total} across ${dup_nodes} nodes"
    echo "[dup] top nodes:"
    printf '%s' "$dup_lines" | sort -rn | head -n 15 | sed 's/^/  /'
    print_rabbit_evidence

    local rc=0
    run_checker || rc=$?
    teardown_if_needed
    return "$rc"
}

prepare_dataset

case "$SCENARIO" in
    chaos-random) run_chaos_random ;;
    catastrophe)  run_catastrophe ;;
    leader)       run_leader ;;
    client-drop)  run_client_drop ;;
    duplication)  run_duplication ;;
    all)
        overall=0
        summary=""
        for sc in chaos-random catastrophe leader client-drop duplication; do
            if "run_${sc//-/_}"; then
                summary+="$(printf '  %-14s PASS' "$sc")"$'\n'
            else
                summary+="$(printf '  %-14s FAIL' "$sc")"$'\n'
                overall=1
            fi
        done
        echo "------------------------------------------------------------"
        echo "summary"
        echo "------------------------------------------------------------"
        printf '%s\n' "$summary"
        exit "$overall"
        ;;
    *)
        echo "Unknown scenario: $SCENARIO (expected: chaos-random | catastrophe | leader | client-drop | duplication | all)" >&2
        exit 1
        ;;
esac
