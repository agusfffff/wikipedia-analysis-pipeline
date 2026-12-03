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
    [int]$MaxEvents = 45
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

# Persistent state across ticks (auto-reset when cluster tears down)
$script:ClientAlias              = @{}
$script:ResolvedClientByDockerId = @{}
$script:KnownClients             = [System.Collections.Generic.List[string]]::new()
$script:AbortedSet               = [System.Collections.Generic.HashSet[string]]::new()
$script:PeakByStage              = @{}
$script:DeletedStages            = [System.Collections.Generic.HashSet[string]]::new()
$script:StreamEvents             = [System.Collections.Generic.List[object]]::new()
$script:SeenEventLines           = [System.Collections.Generic.HashSet[string]]::new()
$script:LogQueue                 = [System.Collections.Concurrent.ConcurrentQueue[string]]::new()
$script:LogProc                  = $null
$script:LogReaderPS              = $null
$script:LogReaderRS              = $null
$script:HadCluster               = $false

# Reusable parallel runspace pool for fast stateful container file probes
$script:Pool = [RunspaceFactory]::CreateRunspacePool(1, 28)
$script:Pool.Open()

$script:FileProbeScript = {
    param([string]$Container)
    $files = @()
    $out = docker exec $Container find /var/lib/tp-state -type f 2>$null
    if ($out) {
        $files = @($out | ForEach-Object { ([string]$_).Trim() } | Where-Object { $_ -ne '' })
    }
    return [PSCustomObject]@{
        Container = $Container
        Files     = $files
    }
}

$script:OnceProbeScript = {
    param([string]$Container, [bool]$CheckFiles)
    $files = @()
    if ($CheckFiles) {
        $out = docker exec $Container find /var/lib/tp-state -type f 2>$null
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

function Stop-LogStream {
    if ($null -ne $script:LogProc) {
        try {
            if (-not $script:LogProc.HasExited) {
                $script:LogProc.Kill()
            }
        } catch {}
        try { $script:LogProc.Dispose() } catch {}
        $script:LogProc = $null
    }
    if ($null -ne $script:LogReaderPS) {
        try { $script:LogReaderPS.Stop() } catch {}
        try { $script:LogReaderPS.Dispose() } catch {}
        $script:LogReaderPS = $null
    }
    if ($null -ne $script:LogReaderRS) {
        try { $script:LogReaderRS.Close() } catch {}
        try { $script:LogReaderRS.Dispose() } catch {}
        $script:LogReaderRS = $null
    }
}

function Ensure-LogStream {
    if ($null -ne $script:LogProc -and -not $script:LogProc.HasExited) {
        return
    }
    Stop-LogStream
    $psi = [System.Diagnostics.ProcessStartInfo]::new()
    $psi.FileName = 'cmd.exe'
    $psi.Arguments = '/c docker compose logs -f --no-color --tail 80 2>nul'
    $psi.WorkingDirectory = (Get-Location).Path
    $psi.UseShellExecute = $false
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $false
    $psi.CreateNoWindow = $true

    $proc = [System.Diagnostics.Process]::new()
    $proc.StartInfo = $psi
    try {
        if (-not $proc.Start()) {
            $proc.Dispose()
            return
        }
        $script:LogProc = $proc
        $rs = [RunspaceFactory]::CreateRunspace()
        $rs.Open()
        $ps = [PowerShell]::Create()
        $ps.Runspace = $rs
        [void]$ps.AddScript({
            param($reader, $queue)
            try {
                while ($null -ne ($line = $reader.ReadLine())) {
                    if ($line -match 'event=(CLIENT_ABORT_STARTED|CLIENT_ABORT_PROPAGATED|CLIENT_ABORT_APPLIED|CLIENT_STATE_DELETED)\b' -or $line -match 'Assigned ID:') {
                        $queue.Enqueue($line)
                    }
                }
            } catch {}
        }).AddArgument($proc.StandardOutput).AddArgument($script:LogQueue)
        [void]$ps.BeginInvoke()
        $script:LogReaderRS = $rs
        $script:LogReaderPS = $ps
    } catch {
        Stop-LogStream
    }
}

function Reset-TrackingState {
    $script:ClientAlias = @{}
    $script:ResolvedClientByDockerId = @{}
    $script:KnownClients.Clear()
    $script:AbortedSet.Clear()
    $script:PeakByStage = @{}
    $script:DeletedStages.Clear()
    $script:StreamEvents.Clear()
    $script:SeenEventLines.Clear()
    $dummy = $null
    while ($script:LogQueue.TryDequeue([ref]$dummy)) {}
}

function Refresh-ClientAliases {
    param([object[]]$ClientContainers)
    foreach ($c in $ClientContainers) {
        if ($script:ResolvedClientByDockerId.ContainsKey($c.Id)) {
            continue
        }
        $logs = @(docker logs --tail 25 $c.Name 2>&1)
        foreach ($line in $logs) {
            $s = [string]$line
            if ($s -match 'Assigned ID:\s*([^\)\s]+)') {
                $cid = $Matches[1].Trim()
                $script:ClientAlias[$cid] = $c.Name
                $script:ResolvedClientByDockerId[$c.Id] = $cid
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
    $rawPs = @(docker ps -a --format "{{.ID}}|{{.Names}}|{{.Status}}" 2>$null)
    $runningNodes = @()
    $statefulNodes = @()
    $clientContainers = @()
    $clientStatus = @{}

    foreach ($line in $rawPs) {
        $parts = $line -split '\|', 3
        if ($parts.Count -ne 3 -or -not $parts[1]) { continue }
        $id = $parts[0].Trim()
        $name = $parts[1].Trim()
        $status = $parts[2].Trim()
        $stage = Get-StageOfContainer -Name $name
        if ($stage -eq 'client') {
            $clientContainers += [PSCustomObject]@{ Id = $id; Name = $name }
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
            if ($STATEFUL_STAGES -contains $stage) {
                $statefulNodes += $name
            }
        }
    }

    if ($runningNodes.Count -eq 0) {
        if ($script:HadCluster) {
            Stop-LogStream
            Reset-TrackingState
            $script:HadCluster = $false
        }
    } else {
        $script:HadCluster = $true
        if (-not $Once) {
            Ensure-LogStream
        }
    }

    if ($clientContainers.Count -gt 0) {
        Refresh-ClientAliases -ClientContainers $clientContainers
    }

    # stage -> clientId -> fileCount
    $counts = @{}
    foreach ($st in $STATEFUL_STAGES) { $counts[$st] = @{} }
    $totalActiveFiles = 0

    if ($Once) {
        # Standalone single-frame mode: probe files + logs directly in parallel
        $handles = @()
        foreach ($n in $runningNodes) {
            $stage = Get-StageOfContainer -Name $n
            $checkFiles = ($STATEFUL_STAGES -contains $stage)
            $ps = [PowerShell]::Create()
            $ps.RunspacePool = $script:Pool
            [void]$ps.AddScript($script:OnceProbeScript).AddArgument($n).AddArgument($checkFiles)
            $handles += [PSCustomObject]@{ PS = $ps; Async = $ps.BeginInvoke() }
        }
        foreach ($h in $handles) {
            try {
                $res = $h.PS.EndInvoke($h.Async)
                if ($res -and $res.Count -gt 0) {
                    $r = $res[0]
                    $stage = Get-StageOfContainer -Name $r.Container
                    foreach ($f in $r.Files) {
                        $base = [System.IO.Path]::GetFileName($f)
                        if ($base -match '^(?:state_|client_record_)([0-9a-fA-F]+)\.bin$') {
                            $cid = ConvertFrom-HexString -Hex $Matches[1]
                            if ($cid) {
                                if (-not $script:KnownClients.Contains($cid)) { $script:KnownClients.Add($cid) }
                                if (-not $counts[$stage].ContainsKey($cid)) { $counts[$stage][$cid] = 0 }
                                $counts[$stage][$cid]++
                                $totalActiveFiles++
                                $script:PeakByStage["$stage|$cid"] = $true
                            }
                        }
                    }
                    foreach ($l in $r.Logs) {
                        $evObj = Parse-EventLine -Container $r.Container -Line $l
                        if ($null -ne $evObj) {
                            $script:StreamEvents.Add($evObj)
                            if (-not $script:KnownClients.Contains($evObj.ClientId)) { $script:KnownClients.Add($evObj.ClientId) }
                            if ($evObj.Event -in @('CLIENT_ABORT_STARTED', 'CLIENT_ABORT_PROPAGATED', 'CLIENT_ABORT_APPLIED')) {
                                [void]$script:AbortedSet.Add($evObj.ClientId)
                            } elseif ($evObj.Event -eq 'CLIENT_STATE_DELETED') {
                                [void]$script:DeletedStages.Add("$stage|$($evObj.ClientId)")
                            }
                        }
                    }
                }
            } finally {
                $h.PS.Dispose()
            }
        }
    } else {
        # Live mode: drain streamed compose logs (0 docker logs calls) + probe only stateful containers for files
        $rawLine = $null
        while ($script:LogQueue.TryDequeue([ref]$rawLine)) {
            if ($rawLine -match '^\s*([^\s\|]+)\s*\|\s*(.*)$') {
                $cName = $Matches[1].Trim()
                $payload = $Matches[2]
                if ($payload -match 'Assigned ID:\s*([^\)\s]+)') {
                    $cid = $Matches[1].Trim()
                    $script:ClientAlias[$cid] = $cName
                    if (-not $script:KnownClients.Contains($cid)) { $script:KnownClients.Add($cid) }
                    continue
                }
                if ($script:SeenEventLines.Add($rawLine)) {
                    $evObj = Parse-EventLine -Container $cName -Line $payload
                    if ($null -ne $evObj) {
                        $script:StreamEvents.Add($evObj)
                        $stName = Get-StageOfContainer -Name $cName
                        if (-not $script:KnownClients.Contains($evObj.ClientId)) { $script:KnownClients.Add($evObj.ClientId) }
                        if ($evObj.Event -in @('CLIENT_ABORT_STARTED', 'CLIENT_ABORT_PROPAGATED', 'CLIENT_ABORT_APPLIED')) {
                            [void]$script:AbortedSet.Add($evObj.ClientId)
                        } elseif ($evObj.Event -eq 'CLIENT_STATE_DELETED') {
                            [void]$script:DeletedStages.Add("$stName|$($evObj.ClientId)")
                        }
                    }
                }
            }
        }

        $handles = @()
        foreach ($n in $statefulNodes) {
            $ps = [PowerShell]::Create()
            $ps.RunspacePool = $script:Pool
            [void]$ps.AddScript($script:FileProbeScript).AddArgument($n)
            $handles += [PSCustomObject]@{ PS = $ps; Async = $ps.BeginInvoke() }
        }
        foreach ($h in $handles) {
            try {
                $res = $h.PS.EndInvoke($h.Async)
                if ($res -and $res.Count -gt 0) {
                    $r = $res[0]
                    $stage = Get-StageOfContainer -Name $r.Container
                    foreach ($f in $r.Files) {
                        $base = [System.IO.Path]::GetFileName($f)
                        if ($base -match '^(?:state_|client_record_)([0-9a-fA-F]+)\.bin$') {
                            $cid = ConvertFrom-HexString -Hex $Matches[1]
                            if ($cid) {
                                if (-not $script:KnownClients.Contains($cid)) { $script:KnownClients.Add($cid) }
                                if (-not $counts[$stage].ContainsKey($cid)) { $counts[$stage][$cid] = 0 }
                                $counts[$stage][$cid]++
                                $totalActiveFiles++
                                $script:PeakByStage["$stage|$cid"] = $true
                            }
                        }
                    }
                }
            } finally {
                $h.PS.Dispose()
            }
        }
    }

    $events = $script:StreamEvents
    $deletedStages = $script:DeletedStages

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
                        } elseif ($hadFiles) {
                            $txt = '0 files (EOF-DEL)'
                            $color = $GRN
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

            # TOTAL row per client
            [void]$sb.AppendLine("${DIM}$rule${RST}$esc[K")
            $totRow = "${BOLD}" + ('TOTAL'.PadRight($stageW)) + "${RST}"
            foreach ($cid in $orderedClients) {
                $sum = 0
                foreach ($st in $STATEFUL_STAGES) {
                    if ($counts[$st].ContainsKey($cid)) { $sum += $counts[$st][$cid] }
                }
                $isAborted = $script:AbortedSet.Contains($cid)
                $lbl = if ($sum -eq 1) { '1 file' } else { "$sum files" }
                if ($sum -eq 0) {
                    $tColor = if ($isAborted) { "${BOLD}${CYN}" } else { "${BOLD}${GRN}" }
                } else {
                    $tColor = if ($isAborted) { "${BOLD}${YEL}" } else { "${BOLD}${WHT}" }
                }
                $totRow += " ${DIM}|${RST} ${tColor}$($lbl.PadRight($colW))${RST}"
            }
            [void]$sb.AppendLine("$totRow$esc[K")
        }

        [void]$sb.AppendLine("$esc[K")
        [void]$sb.AppendLine("${BOLD}CLIENT ABORT & EOF FILE DELETION FLOW${RST}  ${DIM}(per stage)${RST}$esc[K")
        [void]$sb.AppendLine("${DIM}$sep${RST}$esc[K")

        if ($events.Count -eq 0) {
            [void]$sb.AppendLine("${DIM}no abort or EOF deletion events observed yet.${RST}$esc[K")
        } else {
            # Show all ClientAbort events, plus CLIENT_STATE_DELETED for aborted clients
            # or for non-aborted clients once that stage has 0 active files left (ignores mid-run WAL compaction)
            $filteredEvents = @($events | Where-Object {
                if ($_.Event -ne 'CLIENT_STATE_DELETED') { return $true }
                if ($script:AbortedSet.Contains($_.ClientId)) { return $true }
                $stName = Get-StageOfContainer -Name $_.Container
                $rem = if ($counts.ContainsKey($stName) -and $counts[$stName].ContainsKey($_.ClientId)) { $counts[$stName][$_.ClientId] } else { 0 }
                return ($rem -eq 0)
            })
            if ($filteredEvents.Count -eq 0) {
                [void]$sb.AppendLine("${DIM}no abort or EOF deletion events observed yet.${RST}$esc[K")
            } else {
                # Deduplicate fan-out repeats by (Stage, Event, ClientId), tracking timestamp & unique replicas/files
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
                $sorted = @($grouped.Values | Sort-Object @{Expression={
                    if ($script:ClientAlias.ContainsKey($_.ClientId)) { $script:ClientAlias[$_.ClientId] } else { "zzz_$($_.ClientId)" }
                }}, @{Expression={$_.StageRank}}, @{Expression={$evPriority[$_.Event]}}, Time | Select-Object -First $MaxEvents)
                $prevClient = ''
                foreach ($ev in $sorted) {
                    $alias = if ($script:ClientAlias.ContainsKey($ev.ClientId)) { $script:ClientAlias[$ev.ClientId] } else { Short-ClientId -Cid $ev.ClientId }
                    if ($ev.ClientId -ne $prevClient) {
                        if ($prevClient -ne '') {
                            [void]$sb.AppendLine("$esc[K")
                        }
                        $hdrTag = if ($script:AbortedSet.Contains($ev.ClientId)) { "${BOLD}${RED}$alias (ABORTED)${RST}" } else { "${BOLD}${GRN}$alias (EOF)${RST}" }
                        [void]$sb.AppendLine("${DIM}--${RST} $hdrTag ${DIM}--${RST}$esc[K")
                        $prevClient = $ev.ClientId
                    }
                    $stagePad = $ev.Stage.PadRight(18)
                    $tsPad = $ev.Time.PadRight(12)
                    $nNodes = $ev.Nodes.Count
                    $nLabel = if ($nNodes -eq 1) { "(1 node) " } else { "($nNodes nodes)" }
                    switch ($ev.Event) {
                        'CLIENT_ABORT_STARTED' {
                            $badge = "${BOLD}${RED}[ABORT  ]${RST}"
                            $detail = "$nLabel -> $($ev.Targets)"
                            $dColor = $RED
                        }
                        'CLIENT_ABORT_PROPAGATED' {
                            $badge = "${YEL}[PROPAG ]${RST}"
                            $detail = "$nLabel -> $($ev.Targets)"
                            $dColor = $YEL
                        }
                        'CLIENT_ABORT_APPLIED' {
                            $badge = "${MAG}[APPLIED]${RST}"
                            $detail = "$nLabel dropped state"
                            $dColor = $MAG
                        }
                        'CLIENT_STATE_DELETED' {
                            $isAbortedEv = $script:AbortedSet.Contains($ev.ClientId)
                            $nFiles = $ev.Files.Count
                            $fLabel = if ($nFiles -eq 1) { "(1 file) " } else { "($nFiles files)" }
                            $shortFile = if ($ev.SampleFile.Length -gt 44) { $ev.SampleFile.Substring(0, 41) + '...' } else { $ev.SampleFile }
                            if ($isAbortedEv) {
                                $badge = "${CYN}[DELETED]${RST}"
                                $detail = "$fLabel rm $shortFile"
                                $dColor = $CYN
                            } else {
                                $badge = "${GRN}[EOF-DEL]${RST}"
                                $detail = "$fLabel rm $shortFile"
                                $dColor = $GRN
                            }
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
    $intervalMs = [int]($Interval * 1000)
    while ($true) {
        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        Render-Frame
        $sleepMs = $intervalMs - [int]$sw.ElapsedMilliseconds
        if ($sleepMs -lt 50) { $sleepMs = 50 }
        Start-Sleep -Milliseconds $sleepMs
    }
} finally {
    [Console]::Write("$esc[?25h$RST")
    Stop-LogStream
    $script:Pool.Close()
    $script:Pool.Dispose()
}
