# Unattended overnight run guard (Windows host).
# 1) Keeps the laptop awake on AC: no sleep, no hibernate, closing the lid does nothing.
#    (The screen may still turn off; that does not affect the containers.)
# 2) Waits until the experiment container exits (or MaxHours passes).
# 3) Restores the power settings, writes a log and shuts the PC down after a grace period
#    (cancel during the grace period with:  shutdown /a).
#
# Start it detached so it survives the terminal / Claude Code session, e.g.:
#   Invoke-CimMethod Win32_Process -MethodName Create -Arguments @{CommandLine =
#     'powershell -NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File "<repo>\scripts\night_watch.ps1" -Container capstone-pilot-b2'}
param(
    [Parameter(Mandatory = $true)][string]$Container,
    [double]$MaxHours = 10,
    [int]$GraceSeconds = 300,
    [switch]$NoShutdown
)

$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "results\night_watch_$Container.log"
function Write-Log($msg) { "$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')  $msg" | Out-File -FilePath $log -Append -Encoding utf8 }

# Values restored afterwards (this machine's settings on 2026-12-16: 20 min sleep / hibernate, lid = sleep).
$restoreStandbyMin = 20
$restoreHibernateMin = 20
$restoreLidAc = 1   # 0 = do nothing, 1 = sleep

Write-Log "watch started for container '$Container' (max $MaxHours h)"
powercfg /change standby-timeout-ac 0
powercfg /change hibernate-timeout-ac 0
powercfg /setacvalueindex SCHEME_CURRENT SUB_BUTTONS LIDACTION 0
powercfg /setactive SCHEME_CURRENT
Write-Log "power: AC sleep=never, hibernate=never, lid=do nothing"

$deadline = (Get-Date).AddHours($MaxHours)
$dockerFailures = 0
$reason = "container exited"
while ($true) {
    $state = docker inspect -f "{{.State.Running}}" $Container 2>$null
    if ($LASTEXITCODE -ne 0) {
        $dockerFailures++
        if ($dockerFailures -ge 10) { $reason = "docker unreachable / container missing for 10 min"; break }
    } else {
        $dockerFailures = 0
        if ($state -ne "true") { break }
    }
    if ((Get-Date) -gt $deadline) { $reason = "max time reached; container stopped"; docker stop $Container | Out-Null; break }
    Start-Sleep -Seconds 60
}

$exit = docker inspect -f "{{.State.ExitCode}}" $Container 2>$null
Write-Log "finished: $reason (exit code: $exit)"
docker logs --tail 15 $Container 2>&1 | ForEach-Object { Write-Log "  | $_" }

powercfg /change standby-timeout-ac $restoreStandbyMin
powercfg /change hibernate-timeout-ac $restoreHibernateMin
powercfg /setacvalueindex SCHEME_CURRENT SUB_BUTTONS LIDACTION $restoreLidAc
powercfg /setactive SCHEME_CURRENT
Write-Log "power settings restored"

if (-not $NoShutdown) {
    Write-Log "shutting down in $GraceSeconds s (cancel: shutdown /a)"
    shutdown /s /f /t $GraceSeconds /c "Experiment finished ($Container). Shutting down; cancel with: shutdown /a"
}
