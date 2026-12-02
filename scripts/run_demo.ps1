# PowerShell wrapper for scripts/run_demo.sh (uses Git Bash on Windows)
$bash = "C:\Program Files\Git\bin\bash.exe"
if (-not (Test-Path $bash)) {
    $bash = "bash"
}
& $bash "$PSScriptRoot/run_demo.sh" @args
exit $LASTEXITCODE
