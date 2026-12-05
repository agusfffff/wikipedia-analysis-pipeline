#!/usr/bin/env bash
# Live monitor of per-client state files (/var/lib/tp-state) and ClientAbort propagation across pipeline stages.
#
# Usage: scripts/watch_abort.sh [-i|--interval SECONDS] [--once] [--max-events N]
#   -i, --interval  refresh period in seconds (default: 1)
#   --once          render a single frame and exit
#   --max-events    max grouped events listed in the flow section (default: 45)

set -u

INTERVAL=1
ONCE=0
MAX_EVENTS=45
while [ $# -gt 0 ]; do
    case "$1" in
        -i|--interval) INTERVAL="$2"; shift 2 ;;
        --once)        ONCE=1; shift ;;
        --max-events)  MAX_EVENTS="$2"; shift 2 ;;
        -h|--help)     sed -n '2,8p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) echo "unknown option: $1" >&2; exit 1 ;;
    esac
done

# Run from the repo root so docker compose resolves this project, and only list its containers
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
PROJECT=$(docker compose config --format json 2>/dev/null \
    | sed -n 's/.*"name": *"\([^"]*\)".*/\1/p' | head -n 1)
PROJECT_FILTER=()
if [ -n "$PROJECT" ]; then
    PROJECT_FILTER=(--filter "label=com.docker.compose.project=$PROJECT")
fi

# Stateful stages in pipeline propagation order
STATEFUL_STAGES="gateway parser results_q1 results_q2 words_shared top20_reducer top20_joiner sum_q5 avg_joiner filter_q5"
# All stages participating in ClientAbort propagation (stateful + stateless forwarders)
ABORT_STAGES="gateway parser results_q1 images_downloader results_q2 tokenizer split_words words_shared sum_q4 top20_reducer top20_joiner count_words sum_q5 avg_joiner filter_q5"
EVENT_RE='event=(CLIENT_ABORT_STARTED|CLIENT_ABORT_PROPAGATED|CLIENT_ABORT_APPLIED|CLIENT_STATE_DELETED)([^A-Z_]|$)'

# Persistent state across ticks (auto-reset when the cluster tears down):
#   aliases   "clientId|client_N"     resolved  docker IDs of client containers already resolved
#   peaks     "stage|clientId"        stages where a client ever had state files
#   stream    "container | log line"  abort/EOF events streamed from docker compose logs
TMP=$(mktemp -d)
STREAM_PID=""
HAD_CLUSTER=0

reset_state() {
    : > "$TMP/aliases"; : > "$TMP/resolved"; : > "$TMP/peaks"; : > "$TMP/stream"
}
reset_state

stop_stream() {
    if [ -n "$STREAM_PID" ]; then
        pkill -P "$STREAM_PID" 2>/dev/null
        kill "$STREAM_PID" 2>/dev/null
        wait "$STREAM_PID" 2>/dev/null
        STREAM_PID=""
    fi
}

ensure_stream() {
    if [ -n "$STREAM_PID" ] && kill -0 "$STREAM_PID" 2>/dev/null; then
        return
    fi
    stop_stream
    (
        docker compose logs -f --no-color --tail 80 2>/dev/null \
            | grep --line-buffered -E "$EVENT_RE|Assigned ID:" >> "$TMP/stream"
    ) &
    STREAM_PID=$!
}

cleanup() {
    stop_stream
    rm -rf "${TMP:?}"
    if [ "$ONCE" -eq 0 ]; then
        printf '\033[?25h\033[0m'
    fi
}
trap cleanup EXIT
trap 'exit 0' INT TERM

stage_of() {
    if [[ "$1" =~ ^(.+)_[0-9]+$ ]]; then echo "${BASH_REMATCH[1]}"; else echo "$1"; fi
}

in_list() {
    case " $2 " in *" $1 "*) return 0 ;; esac
    return 1
}

RENDER_AWK='
function hexval(c) { return index("0123456789abcdef", tolower(c)) - 1 }
function unhex(h,   i, out) {
    if (h == "" || length(h) % 2) return ""
    out = ""
    for (i = 1; i <= length(h); i += 2) out = out sprintf("%c", hexval(substr(h, i, 1)) * 16 + hexval(substr(h, i + 1, 1)))
    return out
}
function stage_of(n) { if (match(n, /_[0-9]+$/)) return substr(n, 1, RSTART - 1); return n }
function short_cid(c,   p) {
    if (c ~ /^gateway_[0-9]+:/) { p = index(c, ":"); return "gw" substr(c, 9, p - 9) ":" substr(c, p + 1) }
    return c
}
function name_of(c) { return (c in alias) ? alias[c] : short_cid(c) }
function sort_key(c) { return (c in alias) ? alias[c] : "zzz_" c }
function know(c) { if (!(c in known)) { known[c] = 1; nknown++; klist[nknown] = c } }
function kv(s, k,   v) {
    if (!match(s, k "=[^ \t\"]+")) return ""
    v = substr(s, RSTART, RLENGTH); sub(/^[^=]*=/, "", v); return v
}
function ev_time(s,   t) {
    if (match(s, /time=[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9](\.[0-9]+)?/)) {
        t = substr(s, RSTART + 16, RLENGTH - 16)
        if (length(t) > 12) t = substr(t, 1, 12)
        return t
    }
    if (match(s, /^([0-9][0-9][0-9][0-9]\/[0-9][0-9]\/[0-9][0-9][ \t]+)?[0-9][0-9]:[0-9][0-9]:[0-9][0-9]/)) {
        return substr(s, RSTART + RLENGTH - 8, 8) ".000"
    }
    return ""
}
function pad(s, w) { return sprintf("%-" w "s", s) }
function rep(ch, n,   out) { out = ""; while (n-- > 0) out = out ch; return out }
function clip(s, w) { return (length(s) > w) ? substr(s, 1, w - 1) "~" : s }
function emit(s) { out = out s EL "\n" }

BEGIN {
    E = sprintf("%c", 27)
    RST = E "[0m"; BOLD = E "[1m"; DIM = E "[2m"; RED = E "[31m"; GRN = E "[32m"
    YEL = E "[33m"; MAG = E "[35m"; CYN = E "[36m"; WHT = E "[37m"; EL = E "[K"
    nstateful = split(stateful, STF, " ")
    nabort = split(abortstages, ABS, " ")
    for (i = 1; i <= nabort; i++) srank[ABS[i]] = i - 1
    prio["CLIENT_ABORT_STARTED"] = 0; prio["CLIENT_ABORT_PROPAGATED"] = 1
    prio["CLIENT_ABORT_APPLIED"] = 2; prio["CLIENT_STATE_DELETED"] = 3
    nknown = 0; total = 0; ng = 0
}

FILENAME == ARGV[1] { p = index($0, "|"); c = substr($0, 1, p - 1); alias[c] = substr($0, p + 1); know(c); next }
FILENAME == ARGV[2] { p = index($0, "|"); cstate[substr($0, 1, p - 1)] = substr($0, p + 1); next }
FILENAME == ARGV[3] { p = index($0, "|"); c = substr($0, p + 1); peak[substr($0, 1, p - 1), c] = 1; know(c); next }
FILENAME == ARGV[4] {
    p = index($0, "|"); st = substr($0, 1, p - 1); base = substr($0, p + 1); sub(/.*\//, "", base)
    if (base ~ /^(state_|client_record_)[0-9a-fA-F]+\.bin$/) {
        h = base; sub(/^(state_|client_record_)/, "", h); sub(/\.bin$/, "", h)
        c = unhex(h)
        if (c != "") {
            know(c); counts[st, c]++; total++
            if (!((st, c) in peak)) { peak[st, c] = 1; print st "|" c > newpeaks }
        }
    }
    next
}
{
    # events: "container | log line"
    if (!match($0, /^[ \t]*[^ \t|]+[ \t]*\|/)) next
    cname = substr($0, RSTART, RLENGTH - 1); gsub(/[ \t]/, "", cname)
    payload = substr($0, RSTART + RLENGTH); sub(/^[ \t]*/, "", payload)
    if (match(payload, /Assigned ID:[ \t]*[^) \t]+/)) {
        c = substr(payload, RSTART, RLENGTH); sub(/^Assigned ID:[ \t]*/, "", c)
        alias[c] = cname; know(c); next
    }
    if ($0 in seen) next
    seen[$0] = 1
    ev = kv(payload, "event"); c = kv(payload, "client")
    if (ev == "" || c == "") next
    st = stage_of(cname)
    ne++; eT[ne] = ev_time(payload); eE[ne] = ev; eC[ne] = c; eN[ne] = cname; eS[ne] = st
    eTg[ne] = kv(payload, "targets"); eF[ne] = kv(payload, "file")
    know(c)
    if (ev == "CLIENT_STATE_DELETED") deleted[st, c] = 1
    else if (!(c in aborted)) { aborted[c] = 1; naborted++ }
}

END {
    # Order known clients by alias (client_1, client_2, ...) then clientId
    for (i = 1; i <= nknown; i++) ord[i] = klist[i]
    for (i = 2; i <= nknown; i++) {
        v = ord[i]; j = i - 1
        while (j >= 1 && sort_key(ord[j]) > sort_key(v)) { ord[j + 1] = ord[j]; j-- }
        ord[j + 1] = v
    }

    sepW = (width - 1 < 108) ? width - 1 : 108
    sep = rep("-", sepW)
    out = once ? "" : E "[H"
    emit(BOLD "client-abort & state files monitor" RST "  " DIM now RST "  |  nodes: " BOLD nodes RST \
        "  active_state_files: " BOLD total RST "  aborted: " RED (naborted + 0) RST "  " DIM "(ctrl+c)" RST)
    emit(DIM sep RST)

    if (nodes == 0) {
        emit(DIM "no pipeline/gateway containers running." RST)
    } else {
        if (nknown == 0) {
            emit(DIM "waiting for clients / state files in /var/lib/tp-state..." RST)
        } else {
            legend = BOLD "CLIENTS:" RST
            for (k = 1; k <= nknown; k++) {
                c = ord[k]; a = name_of(c); s = short_cid(c)
                cs = ((c in alias) && (alias[c] in cstate)) ? cstate[alias[c]] : ""
                if ((c in aborted) || cs == "KILLED") legend = legend "  " BOLD RED a RST DIM "(" s ")" RST RED "[ABORTED]" RST
                else if (cs == "DONE")                legend = legend "  " CYN a RST DIM "(" s ")" RST CYN "[DONE]" RST
                else                                  legend = legend "  " GRN a RST DIM "(" s ")" RST GRN "[ACTIVE]" RST
            }
            emit(legend)
            emit("")

            # Matrix of stateful stages x clients
            stageW = 16; colW = 20
            hdr = BOLD pad("STAGE", stageW) RST; rule = rep("-", stageW)
            for (k = 1; k <= nknown; k++) {
                c = ord[k]; h = name_of(c)
                if (c in aborted) { h = h " (ABORT)"; cc = BOLD RED } else cc = BOLD WHT
                hdr = hdr " " DIM "|" RST " " cc pad(clip(h, colW), colW) RST
                rule = rule "-+-" rep("-", colW)
            }
            emit(hdr)
            emit(DIM rule RST)
            for (si = 1; si <= nstateful; si++) {
                st = STF[si]
                row = WHT pad(st, stageW) RST
                for (k = 1; k <= nknown; k++) {
                    c = ord[k]; n = counts[st, c] + 0; ab = (c in aborted)
                    had = ((st, c) in peak) || ((st, c) in deleted)
                    if (n > 0) {
                        lbl = (n == 1) ? "1 file" : n " files"
                        if (ab) { txt = lbl " (cleaning)"; col = BOLD YEL } else { txt = lbl; col = GRN }
                    } else if (ab && had) { txt = "0 files (DELETED)"; col = CYN }
                    else if (ab)          { txt = "0 files (clean)";   col = DIM }
                    else if (had)         { txt = "0 files (EOF-DEL)"; col = GRN }
                    else                  { txt = "-";                 col = DIM }
                    row = row " " DIM "|" RST " " col pad(clip(txt, colW), colW) RST
                }
                emit(row)
            }
            emit(DIM rule RST)
            row = BOLD pad("TOTAL", stageW) RST
            for (k = 1; k <= nknown; k++) {
                c = ord[k]; sum = 0
                for (si = 1; si <= nstateful; si++) sum += counts[STF[si], c]
                lbl = (sum == 1) ? "1 file" : sum " files"
                if (sum == 0) col = (c in aborted) ? BOLD CYN : BOLD GRN
                else          col = (c in aborted) ? BOLD YEL : BOLD WHT
                row = row " " DIM "|" RST " " col pad(lbl, colW) RST
            }
            emit(row)
        }

        emit("")
        emit(BOLD "CLIENT ABORT & EOF FILE DELETION FLOW" RST "  " DIM "(per stage)" RST)
        emit(DIM sep RST)

        # Show all ClientAbort events, plus CLIENT_STATE_DELETED for aborted clients
        # or for non-aborted clients once that stage has 0 active files left (ignores mid-run WAL compaction).
        # Fan-out repeats are grouped by (stage, event, client), counting unique replicas and files.
        for (i = 1; i <= ne; i++) {
            ev = eE[i]; c = eC[i]; st = eS[i]
            if (ev == "CLIENT_STATE_DELETED" && !(c in aborted) && counts[st, c] + 0 > 0) continue
            g = st SUBSEP ev SUBSEP c
            if (!(g in gidx)) {
                ng++; gidx[g] = ng
                gT[ng] = eT[i]; gS[ng] = st; gE[ng] = ev; gC[ng] = c; gTg[ng] = eTg[i]; gF[ng] = eF[i]
                gN[ng] = 0; gNF[ng] = 0
            }
            x = gidx[g]
            if (eT[i] != "") {
                if (gT[x] == "") gT[x] = eT[i]
                else if (ev == "CLIENT_STATE_DELETED") { if (eT[i] > gT[x]) gT[x] = eT[i] }
                else if (eT[i] < gT[x]) gT[x] = eT[i]
            }
            if (!((x, eN[i]) in gnode)) { gnode[x, eN[i]] = 1; gN[x]++ }
            if (eF[i] != "" && !((x, eN[i] "/" eF[i]) in gfile)) { gfile[x, eN[i] "/" eF[i]] = 1; gNF[x]++ }
        }

        if (ng == 0) {
            emit(DIM "no abort or EOF deletion events observed yet." RST)
        } else {
            for (x = 1; x <= ng; x++) {
                gi[x] = x
                r = (gS[x] in srank) ? srank[gS[x]] : -1
                gkey[x] = sort_key(gC[x]) SUBSEP sprintf("%03d", r + 1) SUBSEP prio[gE[x]] SUBSEP gT[x]
            }
            for (i = 2; i <= ng; i++) {
                v = gi[i]; j = i - 1
                while (j >= 1 && gkey[gi[j]] > gkey[v]) { gi[j + 1] = gi[j]; j-- }
                gi[j + 1] = v
            }
            prev = ""
            for (k = 1; k <= ng && k <= maxev; k++) {
                x = gi[k]; c = gC[x]
                if (c != prev) {
                    if (prev != "") emit("")
                    tagc = (c in aborted) ? BOLD RED name_of(c) " (ABORTED)" RST : BOLD GRN name_of(c) " (EOF)" RST
                    emit(DIM "--" RST " " tagc " " DIM "--" RST)
                    prev = c
                }
                nl = (gN[x] == 1) ? "(1 node) " : "(" gN[x] " nodes)"
                if (gE[x] == "CLIENT_ABORT_STARTED")         { badge = BOLD RED "[ABORT  ]" RST; det = nl " -> " gTg[x]; dc = RED }
                else if (gE[x] == "CLIENT_ABORT_PROPAGATED") { badge = YEL "[PROPAG ]" RST;      det = nl " -> " gTg[x]; dc = YEL }
                else if (gE[x] == "CLIENT_ABORT_APPLIED")    { badge = MAG "[APPLIED]" RST;      det = nl " dropped state"; dc = MAG }
                else {
                    fl = (gNF[x] == 1) ? "(1 file) " : "(" gNF[x] " files)"
                    sf = (length(gF[x]) > 44) ? substr(gF[x], 1, 41) "..." : gF[x]
                    det = fl " rm " sf
                    if (c in aborted) { badge = CYN "[DELETED]" RST; dc = CYN }
                    else              { badge = GRN "[EOF-DEL]" RST; dc = GRN }
                }
                emit(badge " " DIM pad(gT[x], 12) RST " " WHT pad(gS[x], 18) RST " " dc det RST)
            }
        }
    }
    if (!once) out = out E "[J"
    printf "%s", out
}
'

probe_files() {
    local n="$1" st="$2"
    docker exec "$n" find /var/lib/tp-state -type f 2>/dev/null | sed "s/^/$st|/"
}

probe_logs() {
    docker logs --tail 80 "$1" 2>&1 | grep -E "$EVENT_RE" | sed "s/^/$1 | /"
}

render_frame() {
    docker ps -a "${PROJECT_FILTER[@]}" --format '{{.ID}}|{{.Names}}|{{.Status}}' > "$TMP/ps" 2>/dev/null
    : > "$TMP/cstatus"
    local running=() stateful=() id name status stage cid
    while IFS='|' read -r id name status; do
        [ -n "$name" ] || continue
        stage=$(stage_of "$name")
        if [ "$stage" = "client" ]; then
            case "$status" in
                "Exited (0)"*)   echo "$name|DONE" ;;
                Exited*|Dead*)   echo "$name|KILLED" ;;
                Up\ *)           echo "$name|ACTIVE" ;;
                *)               echo "$name|WAIT" ;;
            esac >> "$TMP/cstatus"
            if ! grep -qx "$id" "$TMP/resolved"; then
                cid=$(docker logs --tail 25 "$name" 2>&1 \
                    | sed -n 's/.*Assigned ID:[[:space:]]*\([^)[:space:]]*\).*/\1/p' | head -n 1)
                if [ -n "$cid" ]; then
                    echo "$cid|$name" >> "$TMP/aliases"
                    echo "$id" >> "$TMP/resolved"
                fi
            fi
            continue
        fi
        if [[ "$status" == Up\ * ]] && in_list "$stage" "$ABORT_STAGES"; then
            running+=("$name")
            if in_list "$stage" "$STATEFUL_STAGES"; then
                stateful+=("$name")
            fi
        fi
    done < "$TMP/ps"

    if [ "${#running[@]}" -eq 0 ]; then
        if [ "$HAD_CLUSTER" -eq 1 ]; then
            stop_stream
            reset_state
            HAD_CLUSTER=0
        fi
    else
        HAD_CLUSTER=1
        if [ "$ONCE" -eq 0 ]; then
            ensure_stream
        fi
    fi

    # Probe state files of stateful nodes (and, in --once mode, recent events of every node) in parallel
    rm -f "$TMP"/f_* "$TMP"/l_*
    # Wait only for these probes: a bare `wait` would also block on the background log stream
    local n pids=()
    for n in "${stateful[@]}"; do
        probe_files "$n" "$(stage_of "$n")" > "$TMP/f_$n" &
        pids+=($!)
    done
    if [ "$ONCE" -eq 1 ]; then
        for n in "${running[@]}"; do
            probe_logs "$n" > "$TMP/l_$n" &
            pids+=($!)
        done
    fi
    if [ "${#pids[@]}" -gt 0 ]; then
        wait "${pids[@]}"
    fi
    cat "$TMP"/f_* > "$TMP/files" 2>/dev/null || : > "$TMP/files"
    if [ "$ONCE" -eq 1 ]; then
        cat "$TMP"/l_* > "$TMP/events" 2>/dev/null || : > "$TMP/events"
    else
        cp "$TMP/stream" "$TMP/events"
    fi

    local width
    width=$(tput cols 2>/dev/null || echo 120)
    if [ "$width" -lt 80 ]; then width=120; fi
    : > "$TMP/newpeaks"
    awk -v width="$width" -v once="$ONCE" -v now="$(date +%H:%M:%S)" -v nodes="${#running[@]}" \
        -v maxev="$MAX_EVENTS" -v stateful="$STATEFUL_STAGES" -v abortstages="$ABORT_STAGES" \
        -v newpeaks="$TMP/newpeaks" \
        "$RENDER_AWK" "$TMP/aliases" "$TMP/cstatus" "$TMP/peaks" "$TMP/files" "$TMP/events"
    cat "$TMP/newpeaks" >> "$TMP/peaks"
}

if [ "$ONCE" -eq 1 ]; then
    render_frame
    exit 0
fi

printf '\033[2J\033[H\033[?25l'
while true; do
    start=$(date +%s%N)
    render_frame
    elapsed_ms=$(( ($(date +%s%N) - start) / 1000000 ))
    sleep "$(awk -v i="$INTERVAL" -v e="$elapsed_ms" 'BEGIN { s = i * 1000 - e; if (s < 50) s = 50; printf "%.3f", s / 1000 }')"
done
