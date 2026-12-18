@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0"
if not exist "steam-core.exe" if exist "..\steam-core.exe" cd /d "%~dp0.."

title Dungekon Online (DO) 挂机助手
set "PORT=18765"

if not exist "data\tmp" mkdir "data\tmp"
set "TEMP=%CD%\data\tmp"
set "TMP=%CD%\data\tmp"

set "DKO_GODOT_EXE=%CD%\oracle\Godot_v4.6.2-stable_win64_console.exe"
set "DKO_PCK_PATH=%CD%\oracle\DungekonOnline.pck"
set "DKO_SIM_SCRIPT=%CD%\plugins\dko\sim-oracle\dko_sim_service.gd"

if not exist "steam-core.exe" (
    echo [错误] 找不到 steam-core.exe，请先下载 Release 压缩包完整解压，或按 README 从源码编译！
    pause
    exit /b 1
)
if not exist "broker\SteamBroker.exe" (
    echo [错误] 找不到 broker\SteamBroker.exe，请确认 Release 已完整解压或已发布 native\steam-broker！
    pause
    exit /b 1
)
if not exist "%DKO_GODOT_EXE%" (
    echo [错误] 找不到 oracle\Godot_v4.6.2-stable_win64_console.exe！
    echo        请下载 Release 压缩包，或从 Godot 官网下载 4.6.2-stable win64 版解压到 oracle\ 目录。
    pause
    exit /b 1
)
if not exist "%DKO_PCK_PATH%" (
    echo [错误] 找不到 oracle\DungekonOnline.pck！
    echo        请先双击运行【复制游戏资源-PCK.bat】从您本机 Steam 游戏目录一键复制。
    pause
    exit /b 1
)

echo ========================================================
echo   Dungekon Online (DO) 独立纯净版 (v0.53.180)
echo   管理面板地址: http://127.0.0.1:%PORT%/
echo   数据保存目录: %CD%\data
echo   提示: 运行期间请勿关闭本窗口，停止请按 Ctrl+C 或双击 停止-DO助手.bat
echo ========================================================
echo.

start "" /b powershell -NoProfile -WindowStyle Hidden -Command "Start-Sleep -Seconds 3; Start-Process 'http://127.0.0.1:%PORT%/'"

"steam-core.exe" ^
    --port %PORT% ^
    --standalone-game dko ^
    --public-dir "app\public" ^
    --plugins-dir "plugins" ^
    --data-dir "data" ^
    --live-broker-exe "broker\SteamBroker.exe" ^
    --enable-live-session ^
    --enable-live-gameplay ^
    --enable-pool-runtime ^
    --enable-price-refresh ^
    --enable-proxy-self-heal ^
    --allow-free-license-claim ^
    --price-app-id 5639130 ^
    --price-currency 1 ^
    --price-refresh-interval-secs 300 ^
    --price-max-pages 15 ^
    --price-page-gap-ms 2000 ^
    --admin-session-file "data\admin-session.json"

echo.
echo [提示] DO 助手已退出（返回码: %ERRORLEVEL%）。
pause
