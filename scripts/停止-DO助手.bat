@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0"
if not exist "steam-core.exe" if exist "..\steam-core.exe" cd /d "%~dp0.."
set "ROOT=%CD%"
if "%ROOT:~-1%"=="\" set "ROOT=%ROOT:~0,-1%"

echo 正在精准停止本目录下的 DO 助手进程（不会关闭系统 Clash Verge 或其他软件）...
powershell -NoProfile -Command "$r = [regex]::Escape($env:ROOT); $procs = @(Get-CimInstance Win32_Process | Where-Object { $_.Name -match '^(steam-core|SteamBroker|worker-dko|Godot.*|verge-mihomo)\.exe$' -and ($_.ExecutablePath -match $r -or $_.CommandLine -match $r) }); if ($procs.Count -eq 0) { Write-Output '未发现运行中的本目录 DO 助手进程。' } else { foreach ($p in $procs) { Write-Output ('停止: ' + $p.Name + ' (PID=' + $p.ProcessId + ')'); Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue }; Start-Sleep -Seconds 1; Write-Output '已全部停止。' }"
pause
