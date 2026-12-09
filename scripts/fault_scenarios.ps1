# PowerShell wrapper for scripts/fault_scenarios.sh (uses Git Bash on Windows)
$bash = "C:\Program Files\Git\bin\bash.exe"
if (-not (Test-Path $bash)) {
    $bash = "bash"
}
& $bash "$PSScriptRoot/fault_scenarios.sh" @args
exit $LASTEXITCODE
