# Start one unattended night of the main experiment (K-009). Resumable: run it again on the next night.
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\start_main_night.ps1 -Hours 8.5
# 1) removes the previous night's (exited) capstone-main container,
# 2) starts the plan in a detached container: 5 min settle time, then run_plan.py --max-hours <Hours>
#    (stops between seed blocks, so paired runs of one seed stay in one night),
# 3) starts night_watch.ps1 detached: keeps the PC awake, restores power settings and shuts down when done.
param(
    [double]$Hours = 8.5,
    [int]$SettleSeconds = 300,
    [string]$Container = "capstone-main"
)
$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo

$existing = docker ps -a --filter "name=^$Container$" --format "{{.Status}}"
if ($existing) {
    if ($existing -like "Up*") { throw "$Container is still running; not starting a second one" }
    docker rm $Container | Out-Null
}

docker compose up -d kafka | Out-Null
docker compose run -d --name $Container --service-ports runner `
    sh -c "sleep $SettleSeconds && python scripts/run_plan.py --phase main --max-hours $Hours"
if ($LASTEXITCODE -ne 0) { throw "could not start $Container" }

# watch limit: settle time + budget + one run of overshoot + margin; normally the container exits first
$maxHours = [math]::Ceiling($Hours + $SettleSeconds / 3600 + 1)
$watch = Join-Path $repo "scripts\night_watch.ps1"
$cmd = "powershell -NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File `"$watch`" -Container $Container -MaxHours $maxHours"
$r = Invoke-CimMethod Win32_Process -MethodName Create -Arguments @{ CommandLine = $cmd }
if ($r.ReturnValue -ne 0) { throw "night_watch did not start (code $($r.ReturnValue))" }
Write-Output "started $Container (budget $Hours h after $SettleSeconds s settle) and night_watch (pid $($r.ProcessId), max $maxHours h)"
Write-Output "progress: docker logs -f $Container   |   watch log: results\night_watch_$Container.log"
