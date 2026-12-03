<#
.SYNOPSIS
    Live, cluster-grouped, color-coded container status monitor for PowerShell.
.EXAMPLE
    .\scripts\watch_ps.ps1
    .\scripts\watch_ps.ps1 -Interval 0.5
    .\scripts\watch_ps.ps1 -Once
#>
param(
    [double]$Interval = 1,
    [switch]$Once
)

$esc = [char]27
$RST = "$esc[0m"
$BOLD = "$esc[1m"
$DIM = "$esc[2m"
$RED = "$esc[31m"
$GRN = "$esc[32m"
$YEL = "$esc[33m"
$BLU = "$esc[34m"
$MAG = "$esc[35m"
$CYN = "$esc[36m"
$WHT = "$esc[37m"

# Explicit cluster display order: broker -> watchdogs -> clients -> gateways -> router -> chaos -> pipeline
$CLUSTER_ORDER = @(
    'rabbitmq',
    'watchdog',
    'client',
    'gateway',
    'router',
    'chaos_monkey',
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

function Get-ClusterRank {
    param([string]$Cluster)
    $idx = [Array]::IndexOf($CLUSTER_ORDER, $Cluster)
    if ($idx -ge 0) { return $idx }
    return 999
}

function Split-ContainerName {
    param([string]$Name)
    if ($Name -match '^(.+)_(\d+)$') {
        return @{
            Cluster = $Matches[1]
            NodeNum = [int]$Matches[2]
            Label   = "#$($Matches[2])"
        }
    }
    return @{
        Cluster = $Name
        NodeNum = 0
        Label   = '*'
    }
}

function Get-StatusStyle {
    param([string]$Status)

    if ($Status -match '^Exited \(0\)') {
        return @{ Color = $CYN; Tag = 'DONE '; Kind = 'done' }
    }
    if ($Status -match '^(Exited|Dead|Removal)' -or $Status -match 'unhealthy') {
        return @{ Color = $RED; Tag = 'DOWN '; Kind = 'down' }
    }
    if ($Status -match '^Created') {
        return @{ Color = $BLU; Tag = 'AWAIT'; Kind = 'await' }
    }
    if ($Status -match '^(Restarting|Paused)' -or $Status -match 'health: starting') {
        return @{ Color = $YEL; Tag = 'INIT '; Kind = 'init' }
    }
    if ($Status -match '^Up (Less than a second|[1-9] seconds?|1[0-5] seconds?)') {
        return @{ Color = $CYN; Tag = 'NEW  '; Kind = 'new' }
    }
    if ($Status -match '^Up ') {
        return @{ Color = $GRN; Tag = 'UP   '; Kind = 'up' }
    }
    return @{ Color = $WHT; Tag = '-----'; Kind = 'other' }
}

function Format-ShortStatus {
    param([string]$Status)
    if ($Status -match '^Created') {
        return 'awaiting deps'
    }
    $s = $Status -replace ' \(health: starting\)', ' (starting)'
    $s = $s -replace ' \(healthy\)', ' (healthy)'
    $s = $s -replace ' \(unhealthy\)', ' (unhealthy)'
    $s = $s -replace 'Less than a second', '<1s'
    $s = $s -replace ' seconds?', 's'
    $s = $s -replace ' minutes?', 'm'
    $s = $s -replace ' hours?', 'h'
    return $s
}

function Format-CompactUptime {
    param([string]$Status)
    $s = $Status -replace ' \(.*$', ''
    $s = $s -replace 'Less than a second', '<1s'
    $s = $s -replace ' seconds?', 's'
    $s = $s -replace ' minutes?', 'm'
    $s = $s -replace ' hours?', 'h'
    return $s
}

$script:WdPool = [RunspaceFactory]::CreateRunspacePool(1, 4)
$script:WdPool.Open()

$script:WdProbeScript = {
    param([string]$ContainerName, [int]$SelfId)
    $logs = @(docker logs --tail 200 $ContainerName 2>&1)
    if ($logs.Count -eq 0) {
        return [PSCustomObject]@{ Name = $ContainerName; Role = 'unknown'; LeaderId = 0 }
    }
    for ($i = $logs.Count - 1; $i -ge 0; $i--) {
        $line = [string]$logs[$i]
        if ($line -match 'event=WD_LEADER_CHANGED\b' -and $line -match 'new_leader=(\d+)') {
            $lid = [int]$Matches[1]
            if ($lid -eq $SelfId) { return [PSCustomObject]@{ Name = $ContainerName; Role = 'leader'; LeaderId = $lid } }
            return [PSCustomObject]@{ Name = $ContainerName; Role = 'follower'; LeaderId = $lid }
        }
        if ($line -match 'event=WD_LEADERSHIP_ASSUMED\b') {
            return [PSCustomObject]@{ Name = $ContainerName; Role = 'leader'; LeaderId = $SelfId }
        }
        if ($line -match 'event=WD_COORDINATOR_ANNOUNCED\b' -and $line -match 'leader_id=(\d+)') {
            $lid = [int]$Matches[1]
            if ($lid -eq $SelfId) { return [PSCustomObject]@{ Name = $ContainerName; Role = 'leader'; LeaderId = $lid } }
            return [PSCustomObject]@{ Name = $ContainerName; Role = 'follower'; LeaderId = $lid }
        }
        if ($line -match 'event=(WD_ELECTION_STARTED|WD_ELECTION_OK_RECV)\b') {
            return [PSCustomObject]@{ Name = $ContainerName; Role = 'election'; LeaderId = 0 }
        }
        if ($line -match 'event=WD_REJOIN_OBSERVER\b') {
            return [PSCustomObject]@{ Name = $ContainerName; Role = 'observer'; LeaderId = 0 }
        }
        if ($line -match 'event=(WD_NODE_SUSPECTED|WD_NODE_DOWN|WD_NODE_STALLED|WD_RESTART_EXECUTED|WD_NODE_UP|WD_TARGET_BACKOFF|WD_TARGET_ELIGIBLE)\b') {
            return [PSCustomObject]@{ Name = $ContainerName; Role = 'leader'; LeaderId = $SelfId }
        }
        if ($line -match 'event=WD_STARTED\b') {
            return [PSCustomObject]@{ Name = $ContainerName; Role = 'observer'; LeaderId = 0 }
        }
    }
    return [PSCustomObject]@{ Name = $ContainerName; Role = 'unknown'; LeaderId = 0 }
}

function Get-AllWatchdogStates {
    param([object[]]$Watchdogs)
    $result = @{}
    if ($Watchdogs.Count -eq 0) { return $result }
    $handles = @()
    foreach ($w in $Watchdogs) {
        $ps = [PowerShell]::Create()
        $ps.RunspacePool = $script:WdPool
        [void]$ps.AddScript($script:WdProbeScript).AddArgument($w.Name).AddArgument($w.NodeNum)
        $handles += [PSCustomObject]@{ PS = $ps; Async = $ps.BeginInvoke() }
    }
    foreach ($h in $handles) {
        try {
            $out = $h.PS.EndInvoke($h.Async)
            if ($out -and $out.Count -gt 0) {
                $r = $out[0]
                $result[$r.Name] = @{ Role = $r.Role; LeaderId = $r.LeaderId }
            }
        } finally {
            $h.PS.Dispose()
        }
    }
    return $result
}

function New-RenderLine {
    param(
        [string]$Text,
        [int]$VisLen
    )
    return [PSCustomObject]@{
        Text   = $Text
        VisLen = $VisLen
    }
}

function Pad-RenderLine {
    param(
        [PSCustomObject]$Line,
        [int]$Width
    )
    if ($null -eq $Line) {
        return (' ' * $Width)
    }
    $pad = $Width - $Line.VisLen
    if ($pad -lt 0) { $pad = 0 }
    return $Line.Text + (' ' * $pad)
}

function Render-Frame {
    $raw = @(docker ps -a --format "{{.Names}}|{{.Status}}" 2>$null)
    $parsed = @()
    $runningWatchdogs = @()

    foreach ($line in $raw) {
        $parts = $line -split '\|', 2
        if ($parts.Count -eq 2 -and $parts[0]) {
            $name = $parts[0].Trim()
            $status = $parts[1].Trim()
            $meta = Split-ContainerName -Name $name
            $st = Get-StatusStyle -Status $status
            $parsed += [PSCustomObject]@{
                Name   = $name
                Status = $status
                Meta   = $meta
                Style  = $st
            }
            if ($meta.Cluster -eq 'watchdog' -and ($st.Kind -eq 'up' -or $st.Kind -eq 'new')) {
                $runningWatchdogs += [PSCustomObject]@{ Name = $name; NodeNum = $meta.NodeNum }
            }
        }
    }

    $wdStates = Get-AllWatchdogStates -Watchdogs $runningWatchdogs

    $items = @()
    $detectedLeader = 0
    $anyElection = $false

    foreach ($p in $parsed) {
        $name = $p.Name
        $status = $p.Status
        $meta = $p.Meta
        $st = $p.Style
        $shortStatus = Format-ShortStatus -Status $status
        $wdRole = ''

        if ($wdStates.ContainsKey($name)) {
            $wd = $wdStates[$name]
            $uptime = Format-CompactUptime -Status $status
            switch ($wd.Role) {
                'leader' {
                    $wdRole = 'leader'
                    $detectedLeader = $meta.NodeNum
                    $st = @{ Color = "${BOLD}${MAG}"; Tag = 'LDR  '; Kind = $st.Kind }
                    $shortStatus = "$uptime * LEADER"
                }
                'election' {
                    $wdRole = 'election'
                    $anyElection = $true
                    $st = @{ Color = "${BOLD}${YEL}"; Tag = 'ELEC '; Kind = $st.Kind }
                    $shortStatus = 'UNDERGOING ELECTION'
                }
                'observer' {
                    $wdRole = 'observer'
                    $st = @{ Color = $CYN; Tag = 'OBS  '; Kind = $st.Kind }
                    $shortStatus = "$uptime (observer)"
                }
                'follower' {
                    $wdRole = 'follower'
                    if ($detectedLeader -eq 0 -and $wd.LeaderId -gt 0) {
                        $detectedLeader = $wd.LeaderId
                    }
                    $shortStatus = "$uptime (follower -> #$($wd.LeaderId))"
                }
            }
        } elseif ($meta.Cluster -eq 'chaos_monkey' -and ($st.Kind -eq 'up' -or $st.Kind -eq 'new')) {
            $st = @{ Color = "${BOLD}${YEL}"; Tag = 'CHAOS'; Kind = $st.Kind }
            $shortStatus = (Format-CompactUptime -Status $status) + ' (active)'
        }

        $items += [PSCustomObject]@{
            Name        = $name
            Cluster     = $meta.Cluster
            ClusterRank = Get-ClusterRank -Cluster $meta.Cluster
            NodeNum     = $meta.NodeNum
            Label       = $meta.Label
            Status      = $status
            ShortStatus = $shortStatus
            Color       = $st.Color
            Tag         = $st.Tag
            Kind        = $st.Kind
            WdRole      = $wdRole
        }
    }

    $total = $items.Count
    $nUp    = @($items | Where-Object { $_.Kind -eq 'up' }).Count
    $nNew   = @($items | Where-Object { $_.Kind -eq 'new' }).Count
    $nAwait = @($items | Where-Object { $_.Kind -eq 'await' }).Count
    $nInit  = @($items | Where-Object { $_.Kind -eq 'init' }).Count
    $nDone  = @($items | Where-Object { $_.Kind -eq 'done' }).Count
    $nDown  = @($items | Where-Object { $_.Kind -eq 'down' }).Count

    try {
        $winWidth = [Console]::WindowWidth
    } catch {
        $winWidth = 120
    }
    if ($winWidth -lt 60) { $winWidth = 120 }

    $statWidth = 26
    # Row layout: "  #1   [TAG  ] status..." => 2 + 3 + 2 + 7 + 1 + statWidth = 15 + statWidth (41)
    $colWidth = 15 + $statWidth

    # Group items by cluster in explicit display order
    $clusterNames = @(
        $items |
        Sort-Object ClusterRank, Cluster |
        Select-Object -ExpandProperty Cluster -Unique
    )

    $blocks = @()
    foreach ($cl in $clusterNames) {
        $members = @($items | Where-Object { $_.Cluster -eq $cl } | Sort-Object NodeNum, Name)
        $blockLines = @()

        $titlePlain = $cl
        $titleText = "${BOLD}${WHT}$cl${RST}"
        if ($cl -eq 'watchdog') {
            if ($anyElection) {
                $titlePlain = "$cl (election)"
                $titleText = "${BOLD}${WHT}$cl${RST} ${BOLD}${YEL}(election)${RST}"
            } elseif ($detectedLeader -gt 0) {
                $titlePlain = "$cl (leader: #$detectedLeader)"
                $titleText = "${BOLD}${WHT}$cl${RST} ${MAG}(leader: #$detectedLeader)${RST}"
            }
        }
        $blockLines += New-RenderLine -Text $titleText -VisLen $titlePlain.Length

        foreach ($it in $members) {
            $lbl = $it.Label.PadRight(3)
            $stTxt = $it.ShortStatus
            if ($stTxt.Length -gt $statWidth) {
                $stTxt = $stTxt.Substring(0, $statWidth - 1) + '~'
            }
            $rowText = "  ${DIM}$lbl${RST}  $($it.Color)[$($it.Tag)]${RST} $($it.Color)$stTxt${RST}"
            $rowVis = 2 + 3 + 2 + 7 + 1 + $stTxt.Length
            $blockLines += New-RenderLine -Text $rowText -VisLen $rowVis
        }

        $blocks += [PSCustomObject]@{
            Cluster = $cl
            Lines   = $blockLines
        }
    }

    $cols = [Math]::Max(1, [Math]::Floor(($winWidth + 3) / ($colWidth + 3)))
    if ($cols -gt 3) { $cols = 3 }
    if ($blocks.Count -le 4) { $cols = 1 }

    # Pack whole cluster blocks sequentially into columns without ever splitting a cluster
    $totalLines = 0
    for ($b = 0; $b -lt $blocks.Count; $b++) {
        $totalLines += $blocks[$b].Lines.Count + 1
    }
    $targetHeight = [Math]::Ceiling($totalLines / $cols)

    $colBuckets = @()
    for ($c = 0; $c -lt $cols; $c++) {
        $colBuckets += ,@()
    }

    $curCol = 0
    for ($b = 0; $b -lt $blocks.Count; $b++) {
        $blk = $blocks[$b]
        $curLen = $colBuckets[$curCol].Count
        $blkLen = $blk.Lines.Count
        if ($curCol -lt ($cols - 1) -and $curLen -gt 0 -and ($curLen + 1 + $blkLen) -gt $targetHeight) {
            $curCol++
            $curLen = $colBuckets[$curCol].Count
        }
        if ($curLen -gt 0) {
            $colBuckets[$curCol] += New-RenderLine -Text '' -VisLen 0
        }
        foreach ($ln in $blk.Lines) {
            $colBuckets[$curCol] += $ln
        }
    }

    # Drop trailing empty columns if fewer columns were needed
    while ($cols -gt 1 -and $colBuckets[$cols - 1].Count -eq 0) {
        $cols--
    }

    $sb = [System.Text.StringBuilder]::new()
    $now = Get-Date -Format 'HH:mm:ss'
    $sepWidth = [Math]::Min($winWidth - 1, ($cols * $colWidth) + (($cols - 1) * 3))
    $sep = ('-' * $sepWidth)

    $wdBadge = ''
    if ($anyElection) {
        $wdBadge = "  |  ${BOLD}${YEL}wd: UNDERGOING ELECTION${RST}"
    } elseif ($detectedLeader -gt 0) {
        $wdBadge = "  |  ${BOLD}${MAG}wd leader: #$detectedLeader${RST}"
    }

    if (-not $Once) {
        [void]$sb.Append("$esc[H")
    }
    $doneSeg = if ($nDone -gt 0) { "  ${CYN}done: $nDone${RST}" } else { '' }
    [void]$sb.AppendLine("${BOLD}containers${RST}  ${DIM}$now${RST}  |  total: ${BOLD}$total${RST}  ${GRN}up: $nUp${RST}  ${CYN}new: $nNew${RST}  ${BLU}await: $nAwait${RST}  ${YEL}init: $nInit${RST}$doneSeg  ${RED}down: $nDown${RST}$wdBadge  ${DIM}(ctrl+c)${RST}$esc[K")
    [void]$sb.AppendLine("${DIM}$sep${RST}$esc[K")

    if ($total -eq 0) {
        [void]$sb.AppendLine("${DIM}no containers running.${RST}$esc[K")
    } else {
        $maxRows = 0
        for ($c = 0; $c -lt $cols; $c++) {
            if ($colBuckets[$c].Count -gt $maxRows) {
                $maxRows = $colBuckets[$c].Count
            }
        }

        for ($r = 0; $r -lt $maxRows; $r++) {
            $rowOut = ''
            for ($c = 0; $c -lt $cols; $c++) {
                $ln = $null
                if ($r -lt $colBuckets[$c].Count) {
                    $ln = $colBuckets[$c][$r]
                }
                if ($c -lt ($cols - 1)) {
                    $rowOut += (Pad-RenderLine -Line $ln -Width $colWidth) + " ${DIM}|${RST} "
                } elseif ($null -ne $ln) {
                    $rowOut += $ln.Text
                }
            }
            [void]$sb.AppendLine("$rowOut$esc[K")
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
        $script:WdPool.Close()
        $script:WdPool.Dispose()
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
    $script:WdPool.Close()
    $script:WdPool.Dispose()
}
