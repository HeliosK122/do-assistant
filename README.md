# DO Assistant — Dungekon Online (DO) 独立纯净版助手

面向 Windows 的 **Dungekon Online**（Steam AppID `5639130`）专用轻量级多账号管理与自动化助手（当前适配游戏版本 **`v0.53.180`**）。

> **免责与版权声明**
> - 本项目为独立开源工具，仅包含助手源码与管理界面，**不包含**任何受版权保护的游戏资源（`DungekonOnline.pck`）、Valve Steamworks 专有 DLL（`steam_api64.dll`）、账号凭据或代理订阅。
> - 运行前需从您本机合法安装的 Steam `Dungekon Online` 目录复制 `DungekonOnline.pck` 等文件。
> - Godot 4.6.2 引擎本体基于 MIT 协议发布（见 [godotengine.org](https://godotengine.org/)）。
> - 使用本软件请自行遵守相关平台及游戏的服务条款，仅供学习与技术研究。

## 核心特性

- **单游戏纯净独立模式（`--standalone-game dko`）**：启动后自动加载 Dungekon Online 服务并锁定运行状态，移除多游戏切换与动态管理入口。
- **沙箱与安全隔离**：
  - 挂机进程运行在 Windows `CreateRestrictedToken` + 低完整性（`S-1-16-4096`）+ Job Object 沙箱内，仅允许访问官方 DKO 后端域名（`api.dungekon.com` 及官方 Railway 备用节点）。
  - 账号凭据（Refresh Token / Steam 令牌）通过 Windows **DPAPI** 绑定当前设备与系统用户加密存储，零明文落盘。
  - 管理端 HTTP 坚持零 Cookie 鉴权，严格校验 `Host` / `Origin` / `Sec-Fetch-Site` 与恒定时间令牌比对。
- **自动挂机与背包管理**：自动推图/刷层、自动分解低阶装备（保护传说及以上、可交易、Kon、底材、已锁定及强化装备），背包高压兜底防满包。
- **DO 游戏内交易行（纯手工定向，绝不自动上架）**：
  - 全池可交易物品检索、参考价查询、定向勾选上架与撤单/领款。
  - **散装材料打包**：支持将 `small_taz` 等散装材料通过 `mat_pack` 打包，并支持「打包后直接上架」（整包固定价或每 1,000 个单价）。
- **便携数据隔离**：所有数据与临时文件均保存在程序目录下的 `data\`，不污染 C 盘。

## 快速使用（推荐：下载 Release 绿色包）

### 环境要求
- Windows 10 / Windows 11（64 位）
- 本机已在 Steam 安装 **Dungekon Online**（仅用于首次复制 `DungekonOnline.pck` 与两个运行 DLL；平时挂机无需启动 Steam 客户端）

### 四步上手

1. **下载并解压**：在 [Releases](../../releases) 页面下载 `DO-Assistant-Standalone-v0.53.180-no-pck.zip`，完整解压到无空格的独立目录（例如 `D:\DO-Assistant\`）。
2. **复制游戏资源**：双击 **`复制游戏资源-PCK.bat`**，脚本会自动从 Steam 库目录查找并复制：
   - `DungekonOnline.pck`
   - `libgodotsteam.windows.template_release.x86_64.dll`
   - `steam_api64.dll`
   到 `oracle\` 目录，并校验 SHA-256。
3. **启动程序（二选一）**：
   - **推荐（多账号）**：准备 HTTP/SOCKS5 代理或 Clash 订阅，双击 **`启动-DO助手.bat`**。
   - **少量账号 / 临时测试**：若本机已开启 Clash/VPN 全局 TUN，双击 **`启动-DO助手-使用本机TUN.bat`**。
4. **打开面板并导入账号**：
   - 启动约 3 秒后自动打开 `http://127.0.0.1:18765/`。
   - 在左侧 **「账号管理」** 导入 Steam 账号（支持 Refresh Token / 账密 + maFile）。
   - 在左侧 **「系统设置 → 管理代理与节点」** 导入代理并绑定出口（TUN 模式可跳过）。
   - 首次导入后重启脚本即可自动开始挂机。安全停机请按 `Ctrl+C` 或双击 **`停止-DO助手.bat`**。

## DO 游戏内交易行用法

在左侧 **「Steam 市场」** 默认进入 **「DO 交易行」**：
- **全池物品与上架**：按账号、名称、代码或品类筛选，勾选后点 **「查参考价」** → 填币种与单价 → **「提交上架指令」**。
- **材料打包（散装）**：查看各号散装小塔兹（`small_taz`）余额，勾选 **「打包后直接上架」** 可一步完成打包与挂单（提交后请保持页面打开约 20–30 秒等待确认）。
- **账号在售与领款**：查询挂单、下架、领回货款/退回物品。
- **指令执行记录**：查看每条指令的实时状态与返回结果。

## 从源码编译

### 前置依赖
- Rust `1.90+`（Windows `x86_64-pc-windows-gnu` 或 MSVC 工具链）
- .NET 8 SDK（用于编译 `native/steam-broker`）
- [Godot Engine 4.6.2-stable (Windows 64-bit)](https://godotengine.org/download/archive/4.6.2-stable/)：解压 `Godot_v4.6.2-stable_win64.exe` 与 `Godot_v4.6.2-stable_win64_console.exe` 到 `oracle\` 目录

### 编译步骤

```powershell
# 1. 编译 Rust 核心与 DO Worker
cargo build --release --workspace

# 复制可执行文件到运行目录
Copy-Item target\release\steam-core.exe .\
Copy-Item target\release\worker-dko.exe .\plugins\dko\

# 更新 plugins\dko\worker.manifest.json 中的 sha256（需与 worker-dko.exe 一致）
(Get-FileHash -Algorithm SHA256 .\plugins\dko\worker-dko.exe).Hash.ToLowerInvariant()

# 2. 发布自包含 SteamBroker
dotnet publish native\steam-broker\SteamBroker.csproj -c Release -r win-x64 --self-contained true -o .\broker

# 3. 从本地 Steam 目录复制游戏资源
.\scripts\复制游戏资源-PCK.bat

# 4. 启动
.\scripts\启动-DO助手.bat
```

## 开源协议

本项目基于 [MIT License](LICENSE) 开源。
