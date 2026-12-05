#!/usr/bin/env bash
# Live, cluster-grouped, color-coded container status monitor.
#
# Usage: scripts/watch_ps.sh [-i|--interval SECONDS] [--once]
#   -i, --interval  refresh period in seconds (default: 1)
#   --once          render a single frame and exit

set -u

INTERVAL=1
ONCE=0
while [ $# -gt 0 ]; do
    case "$1" in
        -i|--interval) INTERVAL="$2"; shift 2 ;;
        --once)        ONCE=1; shift ;;
        -h|--help)     sed -n '2,7p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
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

TMP=$(mktemp -d)
cleanup() {
    rm -rf "${TMP:?}"
    if [ "$ONCE" -eq 0 ]; then
        printf '\033[?25h\033[0m'
    fi
}
trap cleanup EXIT
trap 'exit 0' INT TERM

# Prints "name|role|leader_id" from the latest leadership-related event in the watchdog logs
probe_watchdog() {
    local name="$1" self="$2"
    docker logs --tail 200 "$name" 2>&1 | awk -v name="$name" -v self="$self" '
        function leader_from(key,   s) {
            if (!match($0, key "=[0-9]+")) return -1
            s = substr($0, RSTART, RLENGTH)
            sub(/^[^=]*=/, "", s)
            return s + 0
        }
        function set(r, l) { role = r; lid = l }
        BEGIN { role = "unknown"; lid = 0 }
        /event=WD_LEADER_CHANGED([^A-Z_]|$)/ {
            l = leader_from("new_leader")
            if (l >= 0) { set(l == self ? "leader" : "follower", l) }
            next
        }
        /event=WD_LEADERSHIP_ASSUMED([^A-Z_]|$)/ { set("leader", self); next }
        /event=WD_COORDINATOR_ANNOUNCED([^A-Z_]|$)/ {
            l = leader_from("leader_id")
            if (l >= 0) { set(l == self ? "leader" : "follower", l) }
            next
        }
        /event=(WD_ELECTION_STARTED|WD_ELECTION_OK_RECV)([^A-Z_]|$)/ { set("election", 0); next }
        /event=WD_REJOIN_OBSERVER([^A-Z_]|$)/ { set("observer", 0); next }
        /event=(WD_NODE_SUSPECTED|WD_NODE_DOWN|WD_NODE_STALLED|WD_RESTART_EXECUTED|WD_NODE_UP|WD_TARGET_BACKOFF|WD_TARGET_ELIGIBLE)([^A-Z_]|$)/ { set("leader", self); next }
        /event=WD_STARTED([^A-Z_]|$)/ { set("observer", 0); next }
        END { print name "|" role "|" lid }
    '
}

RENDER_AWK='
function style(s) {
    if (s ~ /^Exited \(0\)/)                                     { color = CYN; tag = "DONE "; return "done" }
    if (s ~ /^(Exited|Dead|Removal)/ || s ~ /unhealthy/)         { color = RED; tag = "DOWN "; return "down" }
    if (s ~ /^Created/)                                          { color = BLU; tag = "AWAIT"; return "await" }
    if (s ~ /^(Restarting|Paused)/ || s ~ /health: starting/)    { color = YEL; tag = "INIT "; return "init" }
    if (s ~ /^Up (Less than a second|[1-9] seconds?|1[0-5] seconds?)/) { color = CYN; tag = "NEW  "; return "new" }
    if (s ~ /^Up /)                                              { color = GRN; tag = "UP   "; return "up" }
    color = WHT; tag = "-----"; return "other"
}
function compact_units(s) {
    gsub(/Less than a second/, "<1s", s)
    gsub(/About a minute/, "~1 minute", s)
    gsub(/About an hour/, "~1 hour", s)
    gsub(/ seconds?/, "s", s)
    gsub(/ minutes?/, "m", s)
    gsub(/ hours?/, "h", s)
    return s
}
function short_status(s) {
    if (s ~ /^Created/) return "awaiting deps"
    gsub(/ \(health: starting\)/, " (starting)", s)
    return compact_units(s)
}
function uptime(s) { sub(/ \(.*$/, "", s); return compact_units(s) }
function rep(ch, n,   out) { out = ""; while (n-- > 0) out = out ch; return out }
function addline(c, t, v) { bcount[c]++; btext[c, bcount[c]] = t; bvis[c, bcount[c]] = v }

BEGIN {
    E = sprintf("%c", 27)
    RST = E "[0m"; BOLD = E "[1m"; DIM = E "[2m"; RED = E "[31m"; GRN = E "[32m"
    YEL = E "[33m"; BLU = E "[34m"; MAG = E "[35m"; CYN = E "[36m"; WHT = E "[37m"; EL = E "[K"
    norder = split("rabbitmq watchdog client gateway router chaos_monkey parser results_q1 images_downloader results_q2 tokenizer split_words words_shared sum_q4 top20_reducer top20_joiner count_words sum_q5 avg_joiner filter_q5", order, " ")
    for (i = 1; i <= norder; i++) rank[order[i]] = i - 1
    n = 0; leader = 0; election = 0
}

FILENAME == ARGV[1] { role[$1] = $2; rlead[$1] = $3 + 0; next }

$1 != "" {
    name = $1; status = $2
    if (match(name, /_[0-9]+$/)) {
        cl = substr(name, 1, RSTART - 1); num = substr(name, RSTART + 1) + 0; lbl = "#" num
    } else {
        cl = name; num = 0; lbl = "*"
    }
    kind = style(status)
    st = short_status(status)
    if (name in role) {
        r = role[name]
        if (r == "leader") {
            leader = num; color = BOLD MAG; tag = "LDR  "; st = uptime(status) " * LEADER"
        } else if (r == "election") {
            election = 1; color = BOLD YEL; tag = "ELEC "; st = "UNDERGOING ELECTION"
        } else if (r == "observer") {
            color = CYN; tag = "OBS  "; st = uptime(status) " (observer)"
        } else if (r == "follower") {
            if (leader == 0 && rlead[name] > 0) leader = rlead[name]
            st = uptime(status) " (follower -> #" rlead[name] ")"
        }
    } else if (cl == "chaos_monkey" && (kind == "up" || kind == "new")) {
        color = BOLD YEL; tag = "CHAOS"; st = uptime(status) " (active)"
    }
    n++
    rk = (cl in rank) ? rank[cl] : 999
    key[n] = sprintf("%03d|%s|%06d|%s", rk, cl, num, name)
    icl[n] = cl; ilbl[n] = lbl; ist[n] = st; icolor[n] = color; itag[n] = tag
    cnt[kind]++
}

END {
    # Sort items by cluster rank, cluster, node number, name (insertion sort on index array)
    for (i = 1; i <= n; i++) idx[i] = i
    for (i = 2; i <= n; i++) {
        v = idx[i]; j = i - 1
        while (j >= 1 && key[idx[j]] > key[v]) { idx[j + 1] = idx[j]; j-- }
        idx[j + 1] = v
    }

    statW = 26
    colW = 15 + statW

    # Build one block of lines per cluster
    nb = 0; prev = ""
    for (k = 1; k <= n; k++) {
        i = idx[k]; cl = icl[i]
        if (cl != prev) {
            nb++; blen[nb] = 0; prev = cl
            tplain = cl; ttext = BOLD WHT cl RST
            if (cl == "watchdog") {
                if (election) { tplain = cl " (election)"; ttext = BOLD WHT cl RST " " BOLD YEL "(election)" RST }
                else if (leader > 0) { tplain = cl " (leader: #" leader ")"; ttext = BOLD WHT cl RST " " MAG "(leader: #" leader ")" RST }
            }
            blen[nb]++; ltext[nb, blen[nb]] = ttext; lvis[nb, blen[nb]] = length(tplain)
        }
        s = ist[i]
        if (length(s) > statW) s = substr(s, 1, statW - 1) "~"
        row = "  " DIM sprintf("%-3s", ilbl[i]) RST "  " icolor[i] "[" itag[i] "]" RST " " icolor[i] s RST
        blen[nb]++; ltext[nb, blen[nb]] = row; lvis[nb, blen[nb]] = 2 + 3 + 2 + 7 + 1 + length(s)
    }

    cols = int((width + 3) / (colW + 3))
    if (cols < 1) cols = 1
    if (cols > 3) cols = 3
    if (nb <= 4) cols = 1

    # Pack whole cluster blocks sequentially into columns without ever splitting a cluster
    totalLines = 0
    for (b = 1; b <= nb; b++) totalLines += blen[b] + 1
    target = int((totalLines + cols - 1) / cols)
    for (c = 1; c <= cols; c++) bcount[c] = 0
    cur = 1
    for (b = 1; b <= nb; b++) {
        if (cur < cols && bcount[cur] > 0 && bcount[cur] + 1 + blen[b] > target) cur++
        if (bcount[cur] > 0) addline(cur, "", 0)
        for (j = 1; j <= blen[b]; j++) addline(cur, ltext[b, j], lvis[b, j])
    }
    while (cols > 1 && bcount[cols] == 0) cols--

    sepW = cols * colW + (cols - 1) * 3
    if (sepW > width - 1) sepW = width - 1

    badge = ""
    if (election) badge = "  |  " BOLD YEL "wd: UNDERGOING ELECTION" RST
    else if (leader > 0) badge = "  |  " BOLD MAG "wd leader: #" leader RST
    doneSeg = (cnt["done"] > 0) ? "  " CYN "done: " cnt["done"] RST : ""

    out = once ? "" : E "[H"
    out = out BOLD "containers" RST "  " DIM now RST "  |  total: " BOLD n RST \
        "  " GRN "up: " (cnt["up"] + 0) RST "  " CYN "new: " (cnt["new"] + 0) RST \
        "  " BLU "await: " (cnt["await"] + 0) RST "  " YEL "init: " (cnt["init"] + 0) RST doneSeg \
        "  " RED "down: " (cnt["down"] + 0) RST badge "  " DIM "(ctrl+c)" RST EL "\n"
    out = out DIM rep("-", sepW) RST EL "\n"
    if (n == 0) {
        out = out DIM "no containers running." RST EL "\n"
    } else {
        maxRows = 0
        for (c = 1; c <= cols; c++) if (bcount[c] > maxRows) maxRows = bcount[c]
        for (r = 1; r <= maxRows; r++) {
            line = ""
            for (c = 1; c <= cols; c++) {
                has = (r <= bcount[c])
                if (c < cols) {
                    pad = colW - (has ? bvis[c, r] : 0)
                    line = line (has ? btext[c, r] : "") rep(" ", pad < 0 ? 0 : pad) " " DIM "|" RST " "
                } else if (has) {
                    line = line btext[c, r]
                }
            }
            out = out line EL "\n"
        }
    }
    if (!once) out = out E "[J"
    printf "%s", out
}
'

render_frame() {
    docker ps -a "${PROJECT_FILTER[@]}" --format '{{.Names}}|{{.Status}}' > "$TMP/ps" 2>/dev/null
    : > "$TMP/roles"
    local name status
    while IFS='|' read -r name status; do
        if [[ "$name" =~ ^watchdog_([0-9]+)$ ]] && [[ "$status" == Up* ]]; then
            probe_watchdog "$name" "${BASH_REMATCH[1]}" > "$TMP/wd_$name" &
        fi
    done < "$TMP/ps"
    wait
    cat "$TMP"/wd_* > "$TMP/roles" 2>/dev/null
    rm -f "$TMP"/wd_*

    local width
    width=$(tput cols 2>/dev/null || echo 120)
    if [ "$width" -lt 60 ]; then width=120; fi
    awk -F'|' -v width="$width" -v once="$ONCE" -v now="$(date +%H:%M:%S)" \
        "$RENDER_AWK" "$TMP/roles" "$TMP/ps"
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
    sleep_ms=$(awk -v i="$INTERVAL" -v e="$elapsed_ms" 'BEGIN { s = i * 1000 - e; if (s < 50) s = 50; print s }')
    sleep "$(awk -v s="$sleep_ms" 'BEGIN { printf "%.3f", s / 1000 }')"
done
