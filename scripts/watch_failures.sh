#!/usr/bin/env bash
# Live view of chaos kills and watchdog recoveries, merged from container logs.
#
# Usage: scripts/watch_failures.sh [since]   (default since: 2m)
# The initial read is limited to the last 1000 lines per container.
# One line per event:
#   CHAOS    container killed by chaos_monkey
#   SUSPECT  node stopped answering (first missed ping)
#   DOWN     node declared down (watchdog requests restart)
#   RESTART  executor kill+start issued (attempt shown)
#   UP       node answering again (restart confirmed)
#   STALLED / BACKOFF / ELIGIBLE / LEADER   other watchdog events

set -u

SINCE="${1:-2m}"

containers=$(docker ps -a --format '{{.Names}}' | grep -E '^(chaos_monkey|watchdog_)' || true)
if [ -z "$containers" ]; then
    echo "no chaos_monkey/watchdog containers found" >&2
    exit 1
fi

pids=""
cleanup() {
    for p in $pids; do
        pkill -P "$p" 2>/dev/null || true
        kill "$p" 2>/dev/null || true
    done
    exit 0
}
trap cleanup INT TERM

READ_EVENTS='event=(WD_NODE_SUSPECTED|WD_NODE_DOWN|WD_NODE_STALLED|WD_RESTART_EXECUTED|WD_NODE_UP|WD_TARGET_BACKOFF|WD_TARGET_ELIGIBLE|WD_LEADER_CHANGED|WD_ELECTION_STARTED|WD_REJOIN_OBSERVER)'

format_events() {
    local RED=$'\033[31m' YEL=$'\033[33m' GRN=$'\033[32m'
    local CYN=$'\033[36m' DIM=$'\033[2m' OFF=$'\033[0m'
    local line field ts ev subj sig svc extra label color
    local -a fields

    while IFS= read -r line; do
        ts=""; ev=""; subj=""; sig=""; svc=""; extra=""; label=""; color=""
        read -r -a fields <<< "$line"
        for field in "${fields[@]}"; do
            case "$field" in
                time=*)       ts=${field:16:12} ;;
                event=*)      ev=${field:6} ;;
                target=*)     subj=${field:7} ;;
                service=*)    svc=${field:8} ;;
                signal=*)     sig=${field:7} ;;
                attempt=*)    extra=" attempt=${field:8}" ;;
                reason=*)     extra+=" reason=${field:7}" ;;
                new_leader=*) subj="watchdog_${field:11}" ;;
                initiator=*)  subj="watchdog_${field:10}" ;;
                wd_id=*)
                    if [ -z "$subj" ]; then
                        subj="watchdog_${field:6}"
                    fi
                    ;;
                node=*)
                    if [ "$field" != "node=watchdog" ] && [ "$field" != "node=chaos_monkey" ]; then
                        subj=${field:5}
                    fi
                    ;;
            esac
        done

        if [ -n "$svc" ]; then
            label="CHAOS"; color=$RED; subj=$svc
        else
            case "$ev" in
                WD_NODE_DOWN)        label="DOWN"; color=$RED ;;
                WD_NODE_STALLED)     label="STALLED"; color=$RED ;;
                WD_TARGET_BACKOFF)   label="BACKOFF"; color=$RED ;;
                WD_NODE_SUSPECTED)   label="SUSPECT"; color=$DIM ;;
                WD_RESTART_EXECUTED) label="RESTART"; color=$YEL ;;
                WD_NODE_UP)          label="UP"; color=$GRN ;;
                WD_TARGET_ELIGIBLE)  label="ELIGIBLE"; color=$CYN ;;
                WD_LEADER_CHANGED)   label="LEADER"; color=$CYN ;;
                WD_ELECTION_STARTED) label="ELECTION"; color=$YEL ;;
                WD_REJOIN_OBSERVER)  label="OBSERVER"; color=$DIM ;;
                *)                   continue ;;
            esac
        fi
        if [ "$label" = "CHAOS" ]; then extra=" signal=$sig"; fi
        printf '%s%-8s%s %s  %s%s%s%s\n' "$color" "$label" "$OFF" "$ts" "$color" "$subj" "$OFF" "$extra"
    done
}

follow_container() {
    local c="$1" filter="$2" since="$3"
    while true; do
        # Exit cleanly once the container is removed (e.g. docker compose down)
        docker container inspect "$c" >/dev/null 2>&1 || return 0
        # shellcheck disable=SC2086
        docker logs -f --tail 1000 --since "$since" "$c" 2>&1 \
            | grep --line-buffered -E "$filter" \
            | format_events || true
        # Re-attach after SIGKILL + watchdog restart without replaying old history
        since="1s"
        sleep 1
    done
}

for c in $containers; do
    if [ "$c" = "${c#chaos_monkey}" ]; then
        filter="$READ_EVENTS"
    else
        filter='msg="killing container"'
    fi
    follow_container "$c" "$filter" "$SINCE" &
    pids="$pids $!"
done

wait
