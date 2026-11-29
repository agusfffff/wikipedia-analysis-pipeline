#!/usr/bin/env bash
# Live view of chaos kills and watchdog recoveries, merged from container logs.
#
# Usage: scripts/watch_failures.sh [since]   (default since: -2m)
# One line per event:
#   CHAOS    container killed by chaos_monkey
#   SUSPECT  node stopped answering (first missed ping)
#   DOWN     node declared down (watchdog requests restart)
#   RESTART  executor kill+start issued (attempt shown)
#   UP       node answering again (restart confirmed)
#   STALLED / BACKOFF / ELIGIBLE / LEADER   other watchdog events

set -u

SINCE="${1:--2m}"

containers=$(docker ps --format '{{.Names}}' | grep -E '^(chaos_monkey|watchdog_)' || true)
if [ -z "$containers" ]; then
    echo "no chaos_monkey/watchdog containers are running" >&2
    exit 1
fi

pids=""
cleanup() {
    for p in $pids; do kill "$p" 2>/dev/null; done
    exit 0
}
trap cleanup INT TERM

READ_EVENTS='event=(WD_NODE_SUSPECTED|WD_NODE_DOWN|WD_NODE_STALLED|WD_RESTART_EXECUTED|WD_NODE_UP|WD_TARGET_BACKOFF|WD_TARGET_ELIGIBLE|WD_LEADER_CHANGED)'

AWK_PROG='
BEGIN {
    RED="\033[31m"; YEL="\033[33m"; GRN="\033[32m"; CYN="\033[36m"; DIM="\033[2m"; OFF="\033[0m"
}
{
    ts=""; ev=""; subj=""; sig=""; svc=""; extra=""
    for (i = 1; i <= NF; i++) {
        f = $i
        if (f ~ /^time=/)            ts = substr(f, 17, 12)
        else if (f ~ /^event=/)      ev = substr(f, 7)
        else if (f ~ /^target=/)     subj = substr(f, 8)
        else if (f ~ /^service=/)    svc = substr(f, 9)
        else if (f ~ /^signal=/)     sig = substr(f, 8)
        else if (f ~ /^attempt=/)    extra = " attempt=" substr(f, 9)
        else if (f ~ /^reason=/)     extra = extra " reason=" substr(f, 8)
        else if (f ~ /^new_leader=/) subj = "watchdog_" substr(f, 12)
        else if (f ~ /^node=/ && f != "node=watchdog" && f != "node=chaos_monkey") subj = substr(f, 6)
    }
    if (svc != "")                 { label="CHAOS";   color=RED; subj=svc }
    else if (ev == "WD_NODE_DOWN")        { label="DOWN";    color=RED }
    else if (ev == "WD_NODE_STALLED")     { label="STALLED"; color=RED }
    else if (ev == "WD_TARGET_BACKOFF")   { label="BACKOFF"; color=RED }
    else if (ev == "WD_NODE_SUSPECTED")   { label="SUSPECT"; color=DIM }
    else if (ev == "WD_RESTART_EXECUTED") { label="RESTART"; color=YEL }
    else if (ev == "WD_NODE_UP")          { label="UP";      color=GRN }
    else if (ev == "WD_TARGET_ELIGIBLE")  { label="ELIGIBLE"; color=CYN }
    else if (ev == "WD_LEADER_CHANGED")   { label="LEADER";  color=CYN }
    else next
    if (label == "CHAOS") extra = " signal=" sig
    printf "%s%-8s%s %s  %s%s%s%s\n", color, label, OFF, ts, color, subj, OFF, extra
    fflush()
}'

for c in $containers; do
    if [ "$c" = "${c#chaos_monkey}" ]; then
        filter="$READ_EVENTS"
    else
        filter='msg="killing container"'
    fi
    # shellcheck disable=SC2086
    docker logs -f --since "$SINCE" "$c" 2>&1 \
        | grep --line-buffered -E "$filter" \
        | awk "$AWK_PROG" &
    pids="$pids $!"
done

wait
