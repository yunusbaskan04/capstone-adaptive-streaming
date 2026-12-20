# Unattended overnight run guard (Windows host).
# 1) Keeps the laptop awake on AC AND on battery: no sleep, no hibernate, closing the lid does nothing,
#    plus a SetThreadExecutionState "system required" request while it runs.
#    (2026-12-20: power was lost at 08:53, the laptop went to battery and slept after the 5 min DC timeout,
#    because only the AC settings had been changed.)
# 2) Waits until the experiment container exits (or MaxHours passes).
# 3) Power loss (-PlanHours > 0): runs on battery are not comparable (different CPU power policy), so the
#    container is stopped at once (the unfinished run writes no result row). When AC power has been back for
#    5 min and at least -MinResumeHours of the plan budget is left, the plan is restarted with the remaining
#    budget (start_main_night.ps1 -NoWatch; run_plan resumes where it stopped). Battery below
#    -MinBatteryPct -> finish now.
# 4) Restores the power settings, writes a log and shuts the PC down after a grace period
#    (cancel during the grace period with:  shutdown /a).
#
# Started detached by start_main_night.ps1; by hand:
#   Invoke-CimMethod Win32_Process -MethodName Create -Arguments @{CommandLine =
#     'powershell -NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File "<repo>\scripts\night_watch.ps1" -Container capstone-main'}
param(
    [Parameter(Mandatory = $true)][string]$Container,
    [double]$MaxHours = 10,
    [double]$PlanHours = 0,          # plan budget incl. settle time; 0 = never restart after a power loss
    [double]$MinResumeHours = 2,     # one seed block (20 runs) takes ~2 h
    [int]$MinBatteryPct = 15,
    [int]$GraceSeconds = 300,
    [switch]$NoShutdown
)

$repo = Split-Path -Parent $PSScriptRoot
$log = Join-Path $repo "results\night_watch_$Container.log"
function Write-Log($msg) { "$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')  $msg" | Out-File -FilePath $log -Append -Encoding utf8 }

Add-Type -AssemblyName System.Windows.Forms
function Test-OnAc { [System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus -ne "Offline" }
function Get-BatteryPct { [int]([System.Windows.Forms.SystemInformation]::PowerStatus.BatteryLifePercent * 100) }

Add-Type -Namespace Win32 -Name Power -MemberDefinition @'
[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint esFlags);
'@
$ES_CONTINUOUS = [uint32]"0x80000000"; $ES_SYSTEM_REQUIRED = [uint32]"0x00000001"

# Values restored afterwards (this machine on 2026-12-16/20: AC 20 min sleep / ~20 min hibernate, lid = sleep;
# DC 5 min sleep, hibernate never, lid = sleep).
$restore = @{ StandbyAc = 20; HibernateAc = 20; LidAc = 1; StandbyDc = 5; HibernateDc = 0; LidDc = 1 }

Write-Log "watch started for container '$Container' (max $MaxHours h, plan budget $PlanHours h)"
powercfg /change standby-timeout-ac 0
powercfg /change hibernate-timeout-ac 0
powercfg /change standby-timeout-dc 0
powercfg /change hibernate-timeout-dc 0
powercfg /setacvalueindex SCHEME_CURRENT SUB_BUTTONS LIDACTION 0
powercfg /setdcvalueindex SCHEME_CURRENT SUB_BUTTONS LIDACTION 0
powercfg /setactive SCHEME_CURRENT
[void][Win32.Power]::SetThreadExecutionState($ES_CONTINUOUS -bor $ES_SYSTEM_REQUIRED)
Write-Log "power: AC+DC sleep=never, hibernate=never, lid=do nothing, system-required request set"

$start = Get-Date
$deadline = $start.AddHours($MaxHours)
$planEnd = $start.AddHours($PlanHours)
$dockerFailures = 0
$stoppedForPower = $false
$acSince = $null
$reason = "container exited"
while ($true) {
    if (-not (Test-OnAc)) {
        $acSince = $null
        $running = docker inspect -f "{{.State.Running}}" $Container 2>$null
        if ($running -eq "true") {
            Write-Log "AC power lost (battery $(Get-BatteryPct)%): stopping $Container; the unfinished run is discarded"
            docker stop $Container | Out-Null
            $stoppedForPower = $true
        }
        if ((Get-BatteryPct) -lt $MinBatteryPct) { $reason = "power lost, battery below $MinBatteryPct%"; break }
        if (-not $stoppedForPower) { $stoppedForPower = $true }
    } elseif ($stoppedForPower) {
        if ($null -eq $acSince) { $acSince = Get-Date; Write-Log "AC power back; waiting 5 min before deciding" }
        elseif (((Get-Date) - $acSince).TotalMinutes -ge 5) {
            $left = ($planEnd - (Get-Date)).TotalHours
            if ($PlanHours -gt 0 -and $left -ge $MinResumeHours) {
                $h = [math]::Round($left - 300 / 3600, 2)
                Write-Log "resuming the plan with $h h left"
                & powershell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "start_main_night.ps1") `
                    -Hours $h -Container $Container -NoWatch 2>&1 | ForEach-Object { Write-Log "  | $_" }
                $stoppedForPower = $false
                $acSince = $null
            } else {
                $reason = "power was lost; only $([math]::Round($left, 2)) h of the plan budget left, not resuming"
                break
            }
        }
    } else {
        $state = docker inspect -f "{{.State.Running}}" $Container 2>$null
        if ($LASTEXITCODE -ne 0) {
            $dockerFailures++
            if ($dockerFailures -ge 20) { $reason = "docker unreachable / container missing for 10 min"; break }
        } else {
            $dockerFailures = 0
            if ($state -ne "true") { break }
        }
    }
    if ((Get-Date) -gt $deadline) { $reason = "max time reached; container stopped"; docker stop $Container | Out-Null; break }
    Start-Sleep -Seconds 30
}

$exit = docker inspect -f "{{.State.ExitCode}}" $Container 2>$null
Write-Log "finished: $reason (exit code: $exit)"
docker logs --tail 15 $Container 2>&1 | ForEach-Object { Write-Log "  | $_" }

powercfg /change standby-timeout-ac $restore.StandbyAc
powercfg /change hibernate-timeout-ac $restore.HibernateAc
powercfg /change standby-timeout-dc $restore.StandbyDc
powercfg /change hibernate-timeout-dc $restore.HibernateDc
powercfg /setacvalueindex SCHEME_CURRENT SUB_BUTTONS LIDACTION $restore.LidAc
powercfg /setdcvalueindex SCHEME_CURRENT SUB_BUTTONS LIDACTION $restore.LidDc
powercfg /setactive SCHEME_CURRENT
[void][Win32.Power]::SetThreadExecutionState($ES_CONTINUOUS)
Write-Log "power settings restored"

if (-not $NoShutdown) {
    Write-Log "shutting down in $GraceSeconds s (cancel: shutdown /a)"
    shutdown /s /f /t $GraceSeconds /c "Experiment finished ($Container). Shutting down; cancel with: shutdown /a"
}
