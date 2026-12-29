# Schedule run_and_sleep.bat every night, waking the PC for it and making up for
# missed nights. Run once, in PowerShell:
#
#   powershell -ExecutionPolicy Bypass -File scripts\install_task.ps1 [-At 04:00]
#
# If you scheduled the batch file by hand before, delete that task, or it runs twice.
param(
    [string]$At = "04:00",
    [string]$TaskName = "market_data nightly"
)

$repo = Split-Path -Parent $PSScriptRoot
$action = New-ScheduledTaskAction -Execute "cmd.exe" `
    -Argument "/c `"$repo\run_and_sleep.bat`"" -WorkingDirectory $repo
$trigger = New-ScheduledTaskTrigger -Daily -At $At
$settings = New-ScheduledTaskSettingsSet -WakeToRun -StartWhenAvailable `
    -RunOnlyIfNetworkAvailable -MultipleInstances IgnoreNew `
    -ExecutionTimeLimit (New-TimeSpan -Hours 12) `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger `
    -Settings $settings -Force | Out-Null
Get-ScheduledTask -TaskName $TaskName | Get-ScheduledTaskInfo |
    Select-Object TaskName, NextRunTime
