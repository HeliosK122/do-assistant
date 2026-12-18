@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0"
if not exist "plugins\dko" if exist "..\plugins\dko" cd /d "%~dp0.."

title 复制 Dungekon Online 游戏资源 (PCK)

echo ========================================================
echo   Dungekon Online (DO) 游戏资源一键复制工具
echo   说明: 本工具仅从您本机合法安装的 Steam 游戏目录复制
echo         DungekonOnline.pck 及运行所需的两个 DLL 到 oracle\
echo         （绝不修改、删除 Steam 原目录中的任何文件）
echo ========================================================
echo.

set "DEST=%CD%\oracle"
if not exist "%DEST%" mkdir "%DEST%"

powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "$ErrorActionPreference = 'Stop';" ^
  "$expectedHash = 'ec731d63ab5e2da2491b06ddfec470c05972f147d69d0c3ed3ceca1e9a052716';" ^
  "$dest = $env:DEST;" ^
  "$candidates = [System.Collections.Generic.List[string]]::new();" ^
  "foreach ($reg in @('HKCU:\Software\Valve\Steam','HKLM:\SOFTWARE\WOW6432Node\Valve\Steam','HKLM:\SOFTWARE\Valve\Steam')) {" ^
  "  if (Test-Path $reg) {" ^
  "    $p = (Get-ItemProperty $reg -ErrorAction SilentlyContinue).SteamPath;" ^
  "    if (-not $p) { $p = (Get-ItemProperty $reg -ErrorAction SilentlyContinue).InstallPath }" ^
  "    if ($p) {" ^
  "      $p = $p -replace '/','\';" ^
  "      $candidates.Add((Join-Path $p 'steamapps\common\Dungekon Online'));" ^
  "      $vdf = Join-Path $p 'steamapps\libraryfolders.vdf';" ^
  "      if (Test-Path $vdf) {" ^
  "        Select-String -Path $vdf -Pattern '\"path\"\s+\"([^\"]+)\"' -AllMatches | ForEach-Object {" ^
  "          foreach ($m in $_.Matches) {" ^
  "            $lib = $m.Groups[1].Value -replace '\\\\','\';" ^
  "            $candidates.Add((Join-Path $lib 'steamapps\common\Dungekon Online'));" ^
  "          }" ^
  "        }" ^
  "      }" ^
  "    }" ^
  "  }" ^
  "}" ^
  "foreach ($drv in @('C','D','E','F','G')) {" ^
  "  $candidates.Add(\"${drv}:\Steam\steamapps\common\Dungekon Online\");" ^
  "  $candidates.Add(\"${drv}:\SteamLibrary\steamapps\common\Dungekon Online\");" ^
  "  $candidates.Add(\"${drv}:\Program Files (x86)\Steam\steamapps\common\Dungekon Online\");" ^
  "}" ^
  "$found = $candidates | Select-Object -Unique | Where-Object { Test-Path (Join-Path $_ 'DungekonOnline.pck') } | Select-Object -First 1;" ^
  "if ($found) {" ^
  "  Write-Host \"[发现] 已自动定位游戏目录: $found\" -ForegroundColor Green;" ^
  "} else {" ^
  "  Write-Host '[提示] 未自动找到 Dungekon Online 安装目录。' -ForegroundColor Yellow;" ^
  "  $inputPath = Read-Host '请粘贴或拖入 Dungekon Online 游戏文件夹路径（或 DungekonOnline.pck 文件路径）';" ^
  "  $inputPath = $inputPath.Trim().Trim('\"');" ^
  "  if ((Test-Path $inputPath -PathType Leaf) -and (Split-Path $inputPath -Leaf) -ieq 'DungekonOnline.pck') {" ^
  "    $found = Split-Path $inputPath -Parent;" ^
  "  } else {" ^
  "    $found = $inputPath;" ^
  "  }" ^
  "  if (-not (Test-Path (Join-Path $found 'DungekonOnline.pck'))) {" ^
  "    Write-Host '[错误] 指定路径下找不到 DungekonOnline.pck！' -ForegroundColor Red;" ^
  "    exit 1;" ^
  "  }" ^
  "}" ^
  "$files = @('DungekonOnline.pck','libgodotsteam.windows.template_release.x86_64.dll','steam_api64.dll');" ^
  "foreach ($f in $files) {" ^
  "  $src = Join-Path $found $f;" ^
  "  $dst = Join-Path $dest $f;" ^
  "  if (Test-Path $src) {" ^
  "    Write-Host \"[复制] $f ...\";" ^
  "    Copy-Item -Force -LiteralPath $src -Destination $dst;" ^
  "  } else {" ^
  "    Write-Host \"[跳过] 未在游戏目录找到可选文件: $f\" -ForegroundColor Yellow;" ^
  "  }" ^
  "}" ^
  "$hash = (Get-FileHash -Algorithm SHA256 -LiteralPath (Join-Path $dest 'DungekonOnline.pck')).Hash.ToLowerInvariant();" ^
  "Write-Host \"[校验] DungekonOnline.pck SHA-256: $hash\";" ^
  "if ($hash -eq $expectedHash) {" ^
  "  Write-Host '[完成] 版本与 v0.53.180 完全匹配！现在可以运行 启动-DO助手.bat。' -ForegroundColor Green;" ^
  "} else {" ^
  "  Write-Host \"[注意] SHA-256 与 v0.53.180 ($expectedHash) 不一致。\" -ForegroundColor Yellow;" ^
  "  Write-Host '       如果游戏官方已发布新版本，请等待本仓库同步更新 worker-dko 版本常量。' -ForegroundColor Yellow;" ^
  "}"

echo.
pause
