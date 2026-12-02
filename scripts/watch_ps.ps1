<#
.SYNOPSIS
    Live, multi-column, color-coded container status monitor for PowerShell.
.EXAMPLE
    .\scripts\watch_ps.ps1
    .\scripts\watch_ps.ps1 -Interval 0.5
#>
param(
    [double]$Interval = 1
)

$esc = [char]27
$RST = "$esc[0m"
$BOLD = "$esc[1m"
$DIM = "$esc[2m"
$RED = "$esc[31m"
$GRN = "$esc[32m"
$YEL = "$esc[33m"
$CYN = "$esc[36m"
$WHT = "$esc[37m"

function Get-StatusStyle {
    param([string]$Status)

    if ($Status -match '^(Exited|Dead|Removal)' -or $Status -match 'unhealthy') {
        return @{ Color = $RED; Tag = 'DOWN'; Kind = 'down' }
    }
    if ($Status -match '^(Restarting|Created|Paused)' -or $Status -match 'health: starting') {
        return @{ Color = $YEL; Tag = 'INIT'; Kind = 'init' }
    }
    if ($Status -match '^Up (Less than a second|[1-9] seconds?|1[0-5] seconds?)') {
        return @{ Color = $CYN; Tag = 'NEW '; Kind = 'new' }
    }
    if ($Status -match '^Up ') {
        return @{ Color = $GRN; Tag = 'UP  '; Kind = 'up' }
    }
    return @{ Color = $WHT; Tag = '----'; Kind = 'other' }
}

function Format-ShortStatus {
    param([string]$Status)
    $s = $Status -replace ' \(health: starting\)', ' (starting)'
    $s = $s -replace ' \(healthy\)', ' (healthy)'
    $s = $s -replace ' \(unhealthy\)', ' (unhealthy)'
    $s = $s -replace 'Less than a second', '<1s'
    $s = $s -replace ' seconds?', 's'
    $s = $s -replace ' minutes?', 'm'
    $s = $s -replace ' hours?', 'h'
    return $s
}

Clear-Host
[Console]::Write("$esc[?25l")

try {
    while ($true) {
        $raw = docker ps -a --format "{{.Names}}|{{.Status}}" 2>$null
        $items = @()
        if ($raw) {
            foreach ($line in $raw) {
                $parts = $line -split '\|', 2
                if ($parts.Count -eq 2 -and $parts[0]) {
                    $st = Get-StatusStyle -Status $parts[1]
                    $items += [PSCustomObject]@{
                        Name        = $parts[0]
                        Status      = $parts[1]
                        ShortStatus = Format-ShortStatus -Status $parts[1]
                        Color       = $st.Color
                        Tag         = $st.Tag
                        Kind        = $st.Kind
                    }
                }
            }
            $items = $items | Sort-Object Name
        }

        $total = $items.Count
        $nUp = ($items | Where-Object { $_.Kind -eq 'up' }).Count
        $nNew = ($items | Where-Object { $_.Kind -eq 'new' }).Count
        $nInit = ($items | Where-Object { $_.Kind -eq 'init' }).Count
        $nDown = ($items | Where-Object { $_.Kind -eq 'down' }).Count

        try {
            $winWidth = [Console]::WindowWidth
        } catch {
            $winWidth = 120
        }
        if ($winWidth -lt 60) { $winWidth = 120 }

        $nameWidth = 22
        $statWidth = 22
        if ($total -gt 0) {
            $maxName = ($items | ForEach-Object { $_.Name.Length } | Measure-Object -Maximum).Maximum
            if ($maxName -gt $nameWidth) { $nameWidth = [Math]::Min($maxName, 28) }
        }
        # Column layout: "[TAG] name  status" + " | " gap
        $colWidth = 7 + $nameWidth + 2 + $statWidth
        $cols = [Math]::Max(1, [Math]::Floor(($winWidth + 3) / ($colWidth + 3)))
        if ($cols -gt 3) { $cols = 3 }
        if ($total -le 15) { $cols = 1 }

        $sb = [System.Text.StringBuilder]::new()
        $now = Get-Date -Format 'HH:mm:ss'
        $sep = ('-' * [Math]::Min($winWidth - 1, ($cols * $colWidth) + (($cols - 1) * 3)))

        [void]$sb.Append("$esc[H")
        [void]$sb.AppendLine("${BOLD}containers${RST}  ${DIM}$now${RST}  |  total: ${BOLD}$total${RST}  ${GRN}up: $nUp${RST}  ${CYN}new: $nNew${RST}  ${YEL}init: $nInit${RST}  ${RED}down: $nDown${RST}  ${DIM}(ctrl+c)${RST}$esc[K")
        [void]$sb.AppendLine("${DIM}$sep${RST}$esc[K")

        if ($total -eq 0) {
            [void]$sb.AppendLine("${DIM}no containers running.${RST}$esc[K")
        } else {
            $rows = [Math]::Ceiling($total / $cols)
            for ($r = 0; $r -lt $rows; $r++) {
                $lineStr = ""
                for ($c = 0; $c -lt $cols; $c++) {
                    $idx = $c * $rows + $r
                    if ($idx -lt $total) {
                        $it = $items[$idx]
                        $nm = $it.Name
                        if ($nm.Length -gt $nameWidth) { $nm = $nm.Substring(0, $nameWidth - 1) + '~' }
                        $stTxt = $it.ShortStatus
                        if ($stTxt.Length -gt $statWidth) { $stTxt = $stTxt.Substring(0, $statWidth - 1) + '~' }

                        $cell = "$($it.Color)[$($it.Tag)]$RST $($nm.PadRight($nameWidth))  $($it.Color)$($stTxt.PadRight($statWidth))$RST"
                        if ($c -lt ($cols - 1)) {
                            $cell += " ${DIM}|${RST} "
                        }
                        $lineStr += $cell
                    }
                }
                [void]$sb.AppendLine("$lineStr$esc[K")
            }
        }

        [void]$sb.Append("$esc[J")
        [Console]::Write($sb.ToString())
        Start-Sleep -Milliseconds ([int]($Interval * 1000))
    }
} finally {
    [Console]::Write("$esc[?25h$RST")
}
