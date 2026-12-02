<#
.SYNOPSIS
    Live monitor of per-client state files (/var/lib/tp-state) and ClientAbort propagation across pipeline stages.
.EXAMPLE
    .\scripts\watch_abort.ps1
    .\scripts\watch_abort.ps1 -Interval 1
    .\scripts\watch_abort.ps1 -Once
#>
param(
    [double]$Interval = 1,
    [switch]$Once,
    [int]$MaxEvents = 30
)

$esc = [char]27
$RST  = "$esc[0m"
$BOLD = "$esc[1m"
$DIM  = "$esc[2m"
$RED  = "$esc[31m"
$GRN  = "$esc[32m"
$YEL  = "$esc[33m"
$MAG  = "$esc[35m"
$CYN  = "$esc[36m"
$WHT  = "$esc[37m"

# Stateful stages in pipeline propagation order
$STATEFUL_STAGES = @(
    'gateway',
    'parser',
    'results_q1',
    'results_q2',
    'words_shared',
    'top20_reducer',
    'top20_joiner',
    'sum_q5',
    'avg_joiner',
    'filter_q5'
)

# All stages participating in ClientAbort propagation (stateful + stateless forwarders)
$ABORT_STAGES = @(
    'gateway',
    'parser',
    'results_q1',
    'images_downloader',
    'results_q2',
    'tokenizer',
    'split_words',
    'words_shared',
    'sum_q4',
    'top20_reducer',
    'top20_joiner',
    'count_words',
    'sum_q5',
    'avg_joiner',
    'filter_q5'
)

function ConvertFrom-HexString {
    param([string]$Hex)
    if (-not $Hex -or ($Hex.Length % 2) -ne 0) { return $null }
    try {
        $bytes = New-Object byte[] ($Hex.Length / 2)
        for ($i = 0; $i -lt $bytes.Length; $i++) {
            $bytes[$i] = [Convert]::ToByte($Hex.Substring($i * 2, 2), 16)
        }
        return [System.Text.Encoding]::UTF8.GetString($bytes)
    } catch {
        return $null
    }
}

function Get-StageOfContainer {
    param([string]$Name)
    if ($Name -match '^(.+)_\d+$') { return $Matches[1] }
    return $Name
}

function Short-ClientId {
    param([string]$Cid)
    if ($Cid -match '^gateway_(\d+):(.+)$') {
        return "gw$($Matches[1]):$($Matches[2])"
    }
    return $Cid
}

# Persistent map of clientID -> friendly name (e.g. client_1) and known clients across ticks
$script:ClientAlias   = @{}
$script:KnownClients  = [System.Collections.Generic.List[string]]::new()
$script:AbortedSet    = [System.Collections.Generic.HashSet[string]]::new()
$script:PeakByStage   = @{}

# Reusable parallel runspace pool for fast container inspection (~250ms across 40 containers)
$script:Pool = [RunspaceFactory]::CreateRunspacePool(1, 16)
$script:Pool.Open()

$script:ProbeScript = {
    param([string]$Container, [bool]$CheckFiles)
    $files = @()
    if ($CheckFiles) {
        $out = docker exec $Container sh -c "find /var/lib/tp-state -type f 2>/dev/null" 2>$null
        if ($out) {
            $files = @($out | ForEach-Object { ([string]$_).Trim() } | Where-Object { $_ -ne '' })
        }
    }
    $logs = @(docker logs --tail 80 $Container 2>&1 | ForEach-Object { [string]$_ } | Where-Object {
        $_ -match 'event=(CLIENT_ABORT_STARTED|CLIENT_ABORT_PROPAGATED|CLIENT_ABORT_APPLIED|CLIENT_STATE_DELETED)\b'
    })
    return [PSCustomObject]@{
        Container = $Container
        Files     = $files
        Logs      = $logs
    }
}

function Refresh-ClientAliases {
    param([string[]]$ClientContainers)
    foreach ($cc in $ClientContainers) {
        $logs = @(docker logs --tail 25 $cc 2>&1)
        foreach ($line in $logs) {
            $s = [string]$line
            if ($s -match 'Assigned ID:\s*([^\)\s]+)') {
                $cid = $Matches[1].Trim()
                $script:ClientAlias[$cid] = $cc
                if (-not $script:KnownClients.Contains($cid)) {
                    $script:KnownClients.Add($cid)
                }
                break
            }
        }
    }
}

function Parse-EventLine {
    param(
        [string]$Container,
        [string]$Line
    )
    $ts = ''
    if ($Line -match 'time=\d{4}-\d{2}-\d{2}T(\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?)') {
        $ts = $Matches[1]
    } elseif ($Line -match '^(\d{4}/\d{2}/\d{2}\s+)?(\d{2}:\d{2}:\d{2})') {
        $ts = $Matches[2] + '.000'
    }
    $ev = ''
    if ($Line -match 'event=([A-Z_]+)') { $ev = $Matches[1] }
    $cid = ''
    if ($Line -match 'client=([^\s"]+)') { $cid = $Matches[1] }
    $targets = ''
    if ($Line -match 'targets=([^\s"]+)') { $targets = $Matches[1] }
    $file = ''
    if ($Line -match 'file=([^\s"]+)') { $file = $Matches[1] }

    if ($ev -eq '' -or $cid -eq '') { return $null }
    return [PSCustomObject]@{
        Time      = $ts
        Event     = $ev
        Container = $Container
        ClientId  = $cid
        Targets   = $targets
        File      = $file
    }
}

function Render-Frame {
    $rawPs = @(docker ps -a --format "{{.Names}}|{{.Status}}" 2>$null)
    $runningNodes = @()
    $clientContainers = @()
    $clientStatus = @{}

    foreach ($line in $rawPs) {
        $parts = $line -split '\|', 2
        if ($parts.Count -ne 2 -or -not $parts[0]) { continue }
        $name = $parts[0].Trim()
        $status = $parts[1].Trim()
        $stage = Get-StageOfContainer -Name $name
        if ($stage -eq 'client') {
            $clientContainers += $name
            if ($status -match '^(Exited|Dead)') {
                if ($status -match 'Exited \(0\)') {
                    $clientStatus[$name] = 'DONE'
                } else {
                    $clientStatus[$name] = 'KILLED'
                }
            } elseif ($status -match '^Up ') {
                $clientStatus[$name] = 'ACTIVE'
            } else {
                $clientStatus[$name] = 'WAIT'
            }
            continue
        }
        if ($status -match '^Up ' -and ($ABORT_STAGES -contains $stage)) {
            $runningNodes += $name
        }
    }

    if ($clientContainers.Count -gt 0) {
        Refresh-ClientAliases -ClientContainers $clientContainers
    }

    # Probe all running pipeline/gateway containers in parallel
    $handles = @()
    foreach ($n in $runningNodes) {
        $stage = Get-StageOfContainer -Name $n
        $checkFiles = ($STATEFUL_STAGES -contains $stage)
        $ps = [PowerShell]::Create()
        $ps.RunspacePool = $script:Pool
        [void]$ps.AddScript($script:ProbeScript).AddArgument($n).AddArgument($checkFiles)
        $handles += [PSCustomObject]@{ PS = $ps; Async = $ps.BeginInvoke() }
    }

    # stage -> clientId -> fileCount
    $counts = @{}
    foreach ($st in $STATEFUL_STAGES) { $counts[$st] = @{} }
    $deletedStages = [System.Collections.Generic.HashSet[string]]::new()
    $events = [System.Collections.Generic.List[object]]::new()
    $totalActiveFiles = 0

    foreach ($h in $handles) {
        try {
            $res = $h.PS.EndInvoke($h.Async)
            if ($res -and $res.Count -gt 0) {
                $r = $res[0]
                $stage = Get-StageOfContainer -Name $r.Container
                foreach ($f in $r.Files) {
                    $base = [System.IO.Path]::GetFileName($f)
                    $hex = $null
                    if ($base -match '^(?:state_|client_record_)([0-9a-fA-F]+)\.bin$') {
                        $hex = $Matches[1]
                    }
                    if ($hex) {
                        $cid = ConvertFrom-HexString -Hex $hex
                        if ($cid) {
                            if (-not $script:KnownClients.Contains($cid)) {
                                $script:KnownClients.Add($cid)
                            }
                            if (-not $counts[$stage].ContainsKey($cid)) {
                                $counts[$stage][$cid] = 0
                            }
                            $counts[$stage][$cid]++
                            $totalActiveFiles++
                            $pk = "$stage|$cid"
                            $script:PeakByStage[$pk] = $true
                        }
                    }
                }
                foreach ($l in $r.Logs) {
                    $evObj = Parse-EventLine -Container $r.Container -Line $l
                    if ($null -ne $evObj) {
                        $events.Add($evObj)
                        if (-not $script:KnownClients.Contains($evObj.ClientId)) {
                            $script:KnownClients.Add($evObj.ClientId)
                        }
                        if ($evObj.Event -in @('CLIENT_ABORT_STARTED', 'CLIENT_ABORT_PROPAGATED', 'CLIENT_ABORT_APPLIED')) {
                            [void]$script:AbortedSet.Add($evObj.ClientId)
                        } elseif ($evObj.Event -eq 'CLIENT_STATE_DELETED') {
                            [void]$deletedStages.Add("$stage|$($evObj.ClientId)")
                        }
                    }
                }
            }
        } finally {
            $h.PS.Dispose()
        }
    }

    # Order known clients by alias (client_1, client_2, ...) then clientId
    $orderedClients = @($script:KnownClients | Sort-Object {
        if ($script:ClientAlias.ContainsKey($_)) { $script:ClientAlias[$_] } else { "zzz_$_" }
    })

    try { $winWidth = [Console]::WindowWidth } catch { $winWidth = 120 }
    if ($winWidth -lt 80) { $winWidth = 120 }

    $sb = [System.Text.StringBuilder]::new()
    $now = Get-Date -Format 'HH:mm:ss'
    $sep = ('-' * [Math]::Min($winWidth - 1, 108))

    if (-not $Once) {
        [void]$sb.Append("$esc[H")
    }
    [void]$sb.AppendLine("${BOLD}client-abort & state files monitor${RST}  ${DIM}$now${RST}  |  nodes: ${BOLD}$($runningNodes.Count)${RST}  active_state_files: ${BOLD}$totalActiveFiles${RST}  aborted: ${RED}$($script:AbortedSet.Count)${RST}  ${DIM}(ctrl+c)${RST}$esc[K")
    [void]$sb.AppendLine("${DIM}$sep${RST}$esc[K")

    if ($runningNodes.Count -eq 0) {
        [void]$sb.AppendLine("${DIM}no pipeline/gateway containers running.${RST}$esc[K")
    } else {
        # Client legend bar
        if ($orderedClients.Count -eq 0) {
            [void]$sb.AppendLine("${DIM}waiting for clients / state files in /var/lib/tp-state...${RST}$esc[K")
        } else {
            $legend = "${BOLD}CLIENTS:${RST}"
            foreach ($cid in $orderedClients) {
                $alias = if ($script:ClientAlias.ContainsKey($cid)) { $script:ClientAlias[$cid] } else { Short-ClientId -Cid $cid }
                $short = Short-ClientId -Cid $cid
                $isAborted = $script:AbortedSet.Contains($cid)
                $cState = if ($script:ClientAlias.ContainsKey($cid) -and $clientStatus.ContainsKey($script:ClientAlias[$cid])) { $clientStatus[$script:ClientAlias[$cid]] } else { '' }
                if ($isAborted -or $cState -eq 'KILLED') {
                    $legend += "  ${BOLD}${RED}$alias${RST}${DIM}($short)${RST}${RED}[ABORTED]${RST}"
                } elseif ($cState -eq 'DONE') {
                    $legend += "  ${CYN}$alias${RST}${DIM}($short)${RST}${CYN}[DONE]${RST}"
                } else {
                    $legend += "  ${GRN}$alias${RST}${DIM}($short)${RST}${GRN}[ACTIVE]${RST}"
                }
            }
            [void]$sb.AppendLine("$legend$esc[K")
            [void]$sb.AppendLine("$esc[K")

            # Matrix of stateful stages x clients
            $stageW = 16
            $colW = 20
            $hdr = "${BOLD}" + ('STAGE'.PadRight($stageW)) + "${RST}"
            $rule = ('-' * $stageW)
            foreach ($cid in $orderedClients) {
                $alias = if ($script:ClientAlias.ContainsKey($cid)) { $script:ClientAlias[$cid] } else { Short-ClientId -Cid $cid }
                $isAborted = $script:AbortedSet.Contains($cid)
                $colHdr = if ($isAborted) { "$alias (ABORT)" } else { $alias }
                if ($colHdr.Length -gt $colW) { $colHdr = $colHdr.Substring(0, $colW - 1) + '~' }
                $colColor = if ($isAborted) { "${BOLD}${RED}" } else { "${BOLD}${WHT}" }
                $hdr += " ${DIM}|${RST} ${colColor}$($colHdr.PadRight($colW))${RST}"
                $rule += "-+-" + ('-' * $colW)
            }
            [void]$sb.AppendLine("$hdr$esc[K")
            [void]$sb.AppendLine("${DIM}$rule${RST}$esc[K")

            foreach ($st in $STATEFUL_STAGES) {
                $row = "${WHT}$($st.PadRight($stageW))${RST}"
                foreach ($cid in $orderedClients) {
                    $cnt = if ($counts[$st].ContainsKey($cid)) { $counts[$st][$cid] } else { 0 }
                    $isAborted = $script:AbortedSet.Contains($cid)
                    $hadFiles = $script:PeakByStage.ContainsKey("$st|$cid") -or $deletedStages.Contains("$st|$cid")

                    if ($cnt -gt 0) {
                        $label = if ($cnt -eq 1) { "1 file" } else { "$cnt files" }
                        if ($isAborted) {
                            $txt = "$label (cleaning)"
                            $color = "${BOLD}${YEL}"
                        } else {
                            $txt = $label
                            $color = $GRN
                        }
                    } else {
                        if ($isAborted -and $hadFiles) {
                            $txt = '0 files (DELETED)'
                            $color = $CYN
                        } elseif ($isAborted) {
                            $txt = '0 files (clean)'
                            $color = $DIM
                        } else {
                            $txt = '-'
                            $color = $DIM
                        }
                    }
                    if ($txt.Length -gt $colW) { $txt = $txt.Substring(0, $colW - 1) + '~' }
                    $row += " ${DIM}|${RST} ${color}$($txt.PadRight($colW))${RST}"
                }
                [void]$sb.AppendLine("$row$esc[K")
            }
        }

        [void]$sb.AppendLine("$esc[K")
        [void]$sb.AppendLine("${BOLD}CLIENT ABORT PROPAGATION & FILE DELETION FLOW${RST}  ${DIM}(per stage)${RST}$esc[K")
        [void]$sb.AppendLine("${DIM}$sep${RST}$esc[K")

        if ($events.Count -eq 0) {
            [void]$sb.AppendLine("${DIM}no ClientAbort events observed yet.${RST}$esc[K")
        } else {
            $filteredEvents = @($events | Where-Object {
                $_.Event -ne 'CLIENT_STATE_DELETED' -or $script:AbortedSet.Contains($_.ClientId)
            })
            if ($filteredEvents.Count -eq 0) {
                [void]$sb.AppendLine("${DIM}no ClientAbort events observed yet.${RST}$esc[K")
            } else {
                # Deduplicate fan-out repeats by (Stage, Event, ClientId), tracking earliest timestamp & unique replicas/files
                $grouped = @{}
                foreach ($ev in $filteredEvents) {
                    $stName = Get-StageOfContainer -Name $ev.Container
                    $gKey = "$stName|$($ev.Event)|$($ev.ClientId)"
                    if (-not $grouped.ContainsKey($gKey)) {
                        $grouped[$gKey] = [PSCustomObject]@{
                            Time       = $ev.Time
                            Stage      = $stName
                            StageRank  = [Array]::IndexOf($ABORT_STAGES, $stName)
                            Event      = $ev.Event
                            ClientId   = $ev.ClientId
                            Targets    = $ev.Targets
                            SampleFile = $ev.File
                            Nodes      = [System.Collections.Generic.HashSet[string]]::new()
                            Files      = [System.Collections.Generic.HashSet[string]]::new()
                        }
                    }
                    $entry = $grouped[$gKey]
                    if ($ev.Time) {
                        if (-not $entry.Time) {
                            $entry.Time = $ev.Time
                        } elseif ($ev.Event -eq 'CLIENT_STATE_DELETED') {
                            if ($ev.Time -gt $entry.Time) { $entry.Time = $ev.Time }
                        } elseif ($ev.Time -lt $entry.Time) {
                            $entry.Time = $ev.Time
                        }
                    }
                    [void]$entry.Nodes.Add($ev.Container)
                    if ($ev.File) {
                        [void]$entry.Files.Add("$($ev.Container)/$($ev.File)")
                    }
                }

                $evPriority = @{
                    'CLIENT_ABORT_STARTED'    = 0
                    'CLIENT_ABORT_PROPAGATED' = 1
                    'CLIENT_ABORT_APPLIED'    = 2
                    'CLIENT_STATE_DELETED'    = 3
                }
                $sorted = @($grouped.Values | Sort-Object @{Expression={$_.StageRank}}, @{Expression={$evPriority[$_.Event]}}, Time | Select-Object -First $MaxEvents)
                foreach ($ev in $sorted) {
                    $alias = if ($script:ClientAlias.ContainsKey($ev.ClientId)) { $script:ClientAlias[$ev.ClientId] } else { Short-ClientId -Cid $ev.ClientId }
                    $stagePad = $ev.Stage.PadRight(18)
                    $tsPad = $ev.Time.PadRight(12)
                    $nNodes = $ev.Nodes.Count
                    $nLabel = if ($nNodes -eq 1) { "(1 node) " } else { "($nNodes nodes)" }
                    switch ($ev.Event) {
                        'CLIENT_ABORT_STARTED' {
                            $badge = "${BOLD}${RED}[ABORT  ]${RST}"
                            $detail = "$nLabel -> $($ev.Targets)  (client=$alias)"
                            $dColor = $RED
                        }
                        'CLIENT_ABORT_PROPAGATED' {
                            $badge = "${YEL}[PROPAG ]${RST}"
                            $detail = "$nLabel -> $($ev.Targets)  (client=$alias)"
                            $dColor = $YEL
                        }
                        'CLIENT_ABORT_APPLIED' {
                            $badge = "${MAG}[APPLIED]${RST}"
                            $detail = "$nLabel dropped state  (client=$alias)"
                            $dColor = $MAG
                        }
                        'CLIENT_STATE_DELETED' {
                            $badge = "${CYN}[DELETED]${RST}"
                            $nFiles = $ev.Files.Count
                            $fLabel = if ($nFiles -eq 1) { "(1 file) " } else { "($nFiles files)" }
                            $shortFile = if ($ev.SampleFile.Length -gt 28) { $ev.SampleFile.Substring(0, 25) + '...' } else { $ev.SampleFile }
                            $detail = "$fLabel rm $shortFile  (client=$alias)"
                            $dColor = $CYN
                        }
                    }
                    [void]$sb.AppendLine("$badge ${DIM}$tsPad${RST} ${WHT}$stagePad${RST} ${dColor}$detail${RST}$esc[K")
                }
            }
        }
    }

    if (-not $Once) {
        [void]$sb.Append("$esc[J")
    }
    [Console]::Write($sb.ToString())
}

if ($Once) {
    try {
        Render-Frame
    } finally {
        $script:Pool.Close()
        $script:Pool.Dispose()
    }
    exit 0
}

Clear-Host
[Console]::Write("$esc[?25l")

try {
    while ($true) {
        Render-Frame
        Start-Sleep -Milliseconds ([int]($Interval * 1000))
    }
} finally {
    [Console]::Write("$esc[?25h$RST")
    $script:Pool.Close()
    $script:Pool.Dispose()
}
