# Changelog

All notable changes to `huma` are documented in this file.

## [v2.5.4] - 2026-12-18

<!-- lang:en -->
### Default New Agents to Backup-Only Mode

- **Backup-Only Default (`autoMirrorMode = "off"`)**: Newly detected or connected AI agents now default to backup-only mode (`off`) instead of automatically writing back sessions into local agent directories. Users can still opt in to same-tool or cross-agent write-back per agent at any time.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 新接入工具默认设为「仅备份」模式

- **默认关闭自动写回（`autoMirrorMode = "off"`）**：新检测或新接入的 AI 工具默认采用「仅备份」模式，不再自动把其他设备的会话写回本机工具历史目录；需要自动写回时仍可在「Agent」页按需手动开启「同工具」或「跨 Agent」模式。
<!-- /lang:zh-CN -->

## [v2.5.3] - 2026-12-18

<!-- lang:en -->
### Synced App Version Metadata & Streamlined ARM Mac + Linux Builds

- **Synced In-App Version**: Updated `Cargo.toml`, `package.json`, `apps/desktop/package.json`, and `tauri.conf.json` so the in-app version display matches the release version (`2.5.3`).
- **Streamlined Release Matrix**: Trimmed GitHub Actions release builds to macOS Apple Silicon (`arm64`) and Linux (`x64`) only for faster builds.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 同步应用内版本号与精简构建目标

- **同步应用内版本号**：同步更新 `Cargo.toml`、`package.json`、`apps/desktop/package.json` 与 `tauri.conf.json`，修复应用内显示版本号滞后于发布版本的问题（现统一显示 `2.5.3`）。
- **精简 Release 构建矩阵**：仅编译 macOS Apple Silicon（`arm64`）与 Linux（`x64` / Ubuntu）版本，大幅缩短构建耗时。
<!-- /lang:zh-CN -->

## [v2.5.2] - 2026-12-18

<!-- lang:en -->
### Real-Time Antigravity Project Names & Automatic Rename Sync

- **Read Authoritative `~/.gemini/config/projects/*.json`**: Prioritized `~/.gemini/config/projects/*.json` over `conversations_fts` when resolving Antigravity / `agy-cli` logical project names, so newly created projects (not yet indexed in FTS) and renamed projects immediately show their accurate display name instead of falling back to `Project <id>`.
- **Automatic Project Rename Propagation**: Updated ingestion and fast-skip checks so when an existing project's resolved name changes (e.g., from fallback `Project <id>` or an old name to the latest display name), Huma updates the local index and emits a `ProjectUpsert` WAL event to sync the rename across devices.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### Antigravity 实时项目名解析与改名自动同步

- **优先读取 `~/.gemini/config/projects/*.json`**：解析 Antigravity / `agy-cli` 逻辑项目名时改为优先读取权威配置目录 `~/.gemini/config/projects/*.json`（`conversations_fts` 仅作兜底），彻底解决新建项目尚未进入 FTS 索引时显示 `Project <id>` 以及项目改名后仍显示旧名称的问题。
- **项目改名自动刷新与多端同步**：当检测到已有项目名称发生变化时自动跳过 fast-skip，更新本地索引并通过 WAL `ProjectUpsert` 同步到其他设备。
<!-- /lang:zh-CN -->

## [v2.5.1] - 2026-12-18

<!-- lang:en -->
### Antigravity Native Project Grouping & Sessions Project Filter

- **Antigravity / `agy-cli` Logical Project Fallback**: When an Antigravity or `agy-cli` session has no dedicated local workspace directory (or resolves to `_global`), Huma now reads the native `project_id` and display name from `conversation_summaries.db` (`conversations_fts`) and groups sessions under deterministic virtual projects instead of lumping them into `Global Sessions`, while preserving Git/directory fingerprints for sessions bound to code repositories.
- **Automatic `_global` Session Upgrade**: Existing tracked sessions previously placed under `_global` automatically upgrade to their resolved native project on re-ingest and propagate cleanly across synced devices via WAL `SessionUpsert`.
- **Sessions Project Filter & Collapsible Grouped View**: Added a project filter dropdown (`All Projects`) and a persistent `Grouped` toggle in `SessionsView` so sessions can be filtered or browsed in collapsible per-project groups alongside the chronological list.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### Antigravity 原生项目分组与会话项目筛选视图

- **Antigravity / `agy-cli` 原生逻辑项目回退分组**：当 Antigravity 或 `agy-cli` 会话未绑定独立本地代码目录（或目录落入 `_global`）时，自动从 `conversation_summaries.db`（`conversations_fts`）读取原生 `project_id` 与中文项目名生成跨端一致的独立项目分组；已绑定独立代码仓库/目录的会话仍沿用原有 Git/目录指纹以兼容跨工具同步。
- **存量 `_global` 会话自动归位**：此前已入库在 `Global Sessions` 中的存量会话会在扫描时自动升级归类到对应原生项目，并通过 WAL `SessionUpsert` 同步到其他设备。
- **会话页项目筛选与按项目分组视图**：在「会话」顶部筛选栏新增「全部项目」下拉框与可记忆状态的「按项目」折叠分组切换按钮，支持按项目一键筛选或分组展开查看。
<!-- /lang:zh-CN -->

## [v2.5.0] - 2026-12-09

<!-- lang:en -->
### Built-In One-Click Tailscale Mesh Networking & Direct Peer-to-Peer Sync

- **Embedded Userspace Tailscale Node (`huma-tsnet`)**: Bundled a zero-CGo userspace Tailscale sidecar (`tailscale.com/tsnet`) across macOS, Windows, and Linux bundles — no system Tailscale installation, no TUN interface, no root privileges, and zero conflict with corporate VPNs or Clash/Surge proxies. Supports one-click Tailscale browser login as well as optional Headscale `ControlURL`, custom node hostnames, and Pre-Auth Keys.
- **Zero-Duplication Direct Peer-to-Peer Sync**: Added a read-only `HCBAT1` CAS batch + `HwalEvent` delta sync protocol over Tailscale WireGuard with strict `WhoIs` same-account verification. Huma nodes on the same tailnet auto-discover each other, exchange incremental sessions directly from `~/.huma/v2/` with zero duplicated vault copies, support transitive multi-device sync (`A ↔ B ↔ C`) and on-demand native mirror chunk hydration, and integrate seamlessly with background `SyncService` & auto-mirroring.
- **Built-In Tailnet Tunnel for Private Remotes**: Added an optional dynamic Tailnet forward proxy so existing `WebDAV` / `S3` / `MinIO` remotes targeting `*.ts.net` or `100.64.0.0/10` automatically tunnel through Huma's embedded Tailscale node even on machines without a system VPN.
- **New `Storage & History › Tailscale Mesh` View & Full E2E Gates**: Added a dedicated bilingual Tailscale mesh tab alongside `Cloud Remotes` (preserving all 7 Mode A providers) and `Version Timeline`, complete with live peer latency/connection badges (`Direct P2P` / `DERP Relay`), policy switches, P0 logout confirmation guard, and full Headless Chrome + multi-node Rust E2E coverage.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 内置开箱即用 Tailscale 组网与多设备直连同步

- **内置用户态 Tailscale 节点（`huma-tsnet`）**：三端安装包默认自带基于官方 `tailscale.com/tsnet` 的纯用户态节点，无需系统安装 Tailscale、无需 TUN 虚拟网卡或管理员权限，不与公司 VPN 及 Clash/Surge 系统代理冲突；支持一键浏览器授权登录，并在折叠高级选项中兼容自建 **Headscale** 地址、自定义节点名与 Pre-Auth Key。
- **零磁盘重复的多机直连同步**：新增基于 WireGuard 加密与 `WhoIs` 同账号强校验的只读增量同步协议（`HwalEvent` Delta + `HCBAT1` 批量 CAS 传输）。同账号下加入组网的 Huma 设备自动互相发现，直接基于本地 `~/.huma/v2/` 双向同步会话、支持三机传递式同步（`A ↔ B ↔ C`）与原生镜像分块按需水合，并与后台自动同步及自动镜像无缝联动。
- **内置内网云盘隧道**：开启策略开关后，现有 `WebDAV / S3 / MinIO` 远端指向 `*.ts.net` 或 `100.64.0.0/10` 私有地址时将自动经内置 Tailscale 节点直连，无系统 VPN 也能访问家里 NAS。
- **全新「存储与版本 › Tailscale 组网」视图与完整 E2E 门禁**：在保留「云端上游」7 家个人云盘不变的前提下新增平级 Tailscale 组网标签页，提供本机节点信息、直连 P2P / DERP 中继与延迟状态、一键设备同步、3 项组网策略开关、退出登录二次确认弹窗，并补充完整的 Headless Chrome 与 Rust 多节点 E2E 验收测试。
<!-- /lang:zh-CN -->

## [v2.4.2] - 2026-12-08

<!-- lang:en -->
### Clearer Core Workflows, Always-Visible Mirror Modes & Visual-First README

- **Always-Visible 3-Mode Agent Write-Back Switcher**: Replaced the hidden hover-only mirror switch in `AgentsView` with an always-visible 3-mode segmented control (`Backup` | `Same` | `Cross`) and aligned column headers (`Write-back`, `Action`, `Connect`), making same-tool device sync vs opt-in cross-agent mirroring unmistakable in one glance.
- **Conversation-First Sessions & 3-Card Restore Flow**: Switched `SessionsView` to open `Conversation & Artifacts` by default, promoted `Restore` to the primary detail header CTA, replaced the raw restore `<select>` dropdown with 3 visual mode cards (`Native Restore`, `Cross-Agent`, `Export HANDOFF.md`) plus clickable target-agent chips, and tightened multi-branch & DLP copy.
- **Overview & Cloud Remotes Guidance**: Added live write-back mode indicators (`cross-agent`, `same-tool`, `backup only`, `restart`) on Overview agent tiles, a compact single-row setup strip shown only until agents and cloud storage are configured (preserving the full activity heatmap and storage card), and concise multi-device guidance & provider badges in `RemotesView`.
- **Mirror/Restore Fidelity & Adapter Fixes**: Stripped stale token usage metadata during mirror/restore exports, normalized WorkBuddy cache tokens, deduplicated legacy migrated turns, and cleaned up `t3code` adapter clippy compatibility for Rust 1.95.
- **Visual-First READMEs**: Rebuilt `README.md` and `README.zh-CN.md` into concise showcase pages backed by real Retina product screenshots (`docs/screenshots/`) covering dark/light Overview, Agents, Sessions Restore, Cloud Remotes, and the Menubar Popover.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 核心功能全面显性化、3 模式镜像分段器与图优先 README

- **Agent 页常显 3 模式写回分段器**：彻底取消原来悬停才显示的镜像开关，改为每行常显「`仅备份 | 同工具 | 跨 Agent`」分段器并增加 `写回模式 · 操作 · 接入` 列头，一键直达任意模式；不支持跨工具写入的原生二进制工具（如 Antigravity）清晰灰显提示，彻底告别开关混淆。
- **会话页默认看对话 + 3 张可视化还原模式卡**：点开任意会话默认直接进入「对话与产物」视图，右上角主按钮提升为「还原 / 续聊」；「还原到本地」由下拉框升级为「原工具还原 / 跨工具接力 / 导出 HANDOFF.md」3 张直观模式卡片与带图标的目标工具直选芯片，并精简多端分支与脱敏提示文案。
- **总览与云端上游体验优化**：总览页「已接入 Agent」卡片直接展示各工具当前写回模式（`跨 Agent` / `同工具` / `仅备份` / `需重启`），未配完云盘时提供单行轻量引导（完整保留热力图与云端存储卡片）；云端上游向导补充多设备互通提示与推荐标签。
- **镜像还原数据修复与适配器改进**：镜像与还原导出时自动清理过期 token usage 元数据，规范化 WorkBuddy 缓存 token 字段，去重历史迁移轮次，并适配 Rust 1.95 `t3code` clippy 检查。
- **极简图优先双语 README**：大幅精简 `README.md` 与 `README.zh-CN.md` 文字冗余，内置 6 张深浅双主题真实桌面端与菜单栏产品截图（`docs/screenshots/`），10 秒看懂产品与安装方式。
<!-- /lang:zh-CN -->

## [v2.4.1] - 2026-12-07

<!-- lang:en -->
### Menubar Popover Alignment, macOS Header Polish & Fork-First Timeline

- **Menubar Popover Aligned with v2.4 Design System**: Replaced legacy blue-slate bevelled glass capsules, nested count badges, and bright-green idle progress bars with neutral `#121212` / `#ffffff` tonal surfaces, borderless pills, clean monochrome idle progress bars, opaque searchable `AgentSelect` menus, and subtle scrollbars while preserving native macOS docked concave-ear vibrancy.
- **macOS Traffic-Light Alignment, Enlarged Logo & Sidebar Status Icons**: Calibrated `trafficLightPosition` (`x: 20, y: 28`) to align pixel-for-pixel (`y = 30px`) with the floating-island sidebar header and collapsed title bar, enlarged the `HumaBirdMark` logo (`22px` expanded / `20px` collapsed), and upgraded the bottom-left sidebar sync dot to semantic `kubai-icons` (`IconRadio` for watching, `IconCloudCheck` for synced, spinning `IconSync` during transfers, and dedicated paused/pending/error icons).
- **Fork-First Single-Rail Version Timeline**: Replaced the multi-lane rainbow Git graph in `Storage & History › Version Timeline` (which pushed commit subjects off-screen in fork-heavy repos) with a compact fixed `24px` chronological timeline spine with opaque hollow merge rings, capped inline ref pills (`+N` overflow), and hover-revealed branch actions in the left rail.
- **Safer Update Default & Faster Release Pipeline**: Changed background update pre-download (`autoDownload`) to **off by default** (notify-only unless opted in), and pruned slow desktop business unit tests while retaining all core Rust library crate tests (`huma-core`, `huma-storage`, `huma-adapters`) and headless Chrome E2E verification.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 菜单栏 Popover 视觉对齐、macOS 顶栏细节打磨与单轨版本时间轴

- **菜单栏下拉 Popover 对齐 v2.4 设计语言**：移除旧版蓝灰底色、亮边高光胶囊、选择器内“胶囊套胶囊”及静默态粗绿进度条，统一为中性 `#121212` / `#ffffff` 无边框层级、黑白极简静默进度条与不透底下拉菜单，同时保留 macOS 顶部贴合双耳与原生毛玻璃穿透质感。
- **macOS 红绿灯水平对齐、Logo 放大与左下角语义图标**：将 `trafficLightPosition` 校准为 `{ x: 20, y: 28 }`，与 `8px` 浮岛外边距 + `44px` 顶栏精准对齐（展开态与折叠态均为 `y = 30px`）；侧栏 Logo 放大至 `22px`（折叠态 `20px`）；左下角同步状态由绿点升级为 `kubai-icons` 语义图标（监听中使用信号波图标、已同步使用云端对勾图标、同步中旋转图标等）。
- **适配 Fork 策略的单轨版本时间轴**：将 `存储与版本 › 版本时间轴` 中的多泳道彩虹竖线替换为固定 `24px` 宽度的单轨时间线（保留合并提交空心环），限制单行分支标签数量避免挤压提交标题，并将左侧分支栏操作按钮改为悬停/选中时显现。
- **更新预下载默认关闭与发版流水线提速**：将「后台自动预下载更新」默认设为关闭（仅提示新版本，按需开启）；清理耗时的桌面端业务单元测试，完整保留三大基础库（`huma-core`、`huma-storage`、`huma-adapters`）测试与 Headless Chrome UI E2E，显著加速发版构建。
<!-- /lang:zh-CN -->

## [v2.4.0] - 2026-12-07

<!-- lang:en -->
### Spotify-Inspired Desktop UI Redesign & `kubai-icons`

- **Borderless Tonal Hierarchy & Clean Two-Column Islands**: Replaced heavy wireframe borders and low-contrast glass layers with a crisp `#000` / `#121212` / `#181818` dark surface ladder and high-contrast `#e8ecf2` / `#ffffff` light islands, paired with monochrome primary CTAs, restrained surgical status greens, and animated `kubai-icons-react/line` iconography across the desktop app and menubar popover.
- **Content-First Navigation & Overview**: Streamlined navigation into 5 focused destinations (`Overview`, `Sessions`, `Agents`, `Storage & History`, `Settings`) with a single `⌘K` quick-search trigger, global shortcuts (`⌘1`–`⌘5`, `⌘R`, `⌘\`), and a quiet sidebar sync anchor; rebuilt `OverviewView` around `Recent Sessions` (2×3 quick-resume cards), compact connected Agent tiles, and a unified `Activity & Storage` card with roving-tabindex keyboard charts.
- **De-Cluttered Sessions, Safe Remotes & Accessible Settings**: Eliminated pill overload in `SessionsView` (borderless 850-row 60fps virtualized list, Title-First detail header, plain-language DLP reassurance, and keyboard navigation), folded the version DAG into `Storage & History`, added explicit confirmation modals for credential wipes, remote removals, and branch merges, added `Mirror All` in `AgentsView`, and fixed keyboard slider persistence and unified switches in `SettingsView`.

### Default Same-Harness Sync, Opt-In Cross-Agent Mirror & T3 Code Support

- **Default Same-Harness Device Sync & Opt-In Cross-Agent Mirror**: Separated automatic same-harness multi-device syncing (enabled by default for supported harnesses) from opt-in cross-agent mirroring with live per-agent mirror progress reporting.
- **T3 Code (`t3code`) Harness Support**: Added full Tier-2 adapter and desktop icon/registry support for T3 Code sessions.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 桌面端视觉重构（Spotify 极简设计规范）与 `kubai-icons`

- **无边框实色层级与干净两栏悬浮岛**：以 `#000` / `#121212` / `#181818` 深色亮度阶梯与高对比 `#e8ecf2` / `#ffffff` 浅色实心岛替代厚重线框与低对比玻璃叠层，采用黑白高对比主按钮与极克制功能点缀绿，并在桌面端与菜单栏 Popover 全站接入带微动效的 `kubai-icons-react/line` 线性图标。
- **内容优先导航与全新总览页**：左侧导航收敛为 5 个直观入口（`总览`、`会话`、`Agent`、`存储与版本`、`设置`），配备 `⌘K` 快捷检索、全局快捷键（`⌘1`–`⌘5`、`⌘R`、`⌘\`）与安静的左下同步状态锚点；`总览` 以 2×3「最近会话」居首，配合紧凑 Agent 卡片与统一「活跃与存储」脉搏区，并修复热力图/柱状图 206 步 Tab 焦点陷阱。
- **清爽会话列表、安全防误触与无障碍设置**：清退 `会话` 页冗余胶囊（无边框 850 行 60fps 虚拟列表、标题置顶详情、通俗 DLP 安全说明与方向键漫游）；将版本时间轴收拢进 `存储与版本`；为上游「清除凭据 / 移除上游」与分支合并新增具名二次确认弹窗；在 `Agent` 页新增「全部立即镜像」；修复 `设置` 页滑块键盘修改不保存问题并统一替换全部原生 checkbox。

### 默认同工具同步、按需跨 Agent 镜像与 T3 Code 支持

- **分离默认同工具同步与按需跨 Agent 镜像**：将受支持工具的跨设备同工具自动同步（默认开启）与按需跨 Agent 镜像清晰分离，并提供实时镜像进度反馈。
- **新增 T3 Code（`t3code`）接入支持**：完整接入 T3 Code Tier-2 适配器及桌面端图标与注册表支持。
<!-- /lang:zh-CN -->

## [v2.3.4] - 2026-12-05

<!-- lang:en -->
### Compact Stacked OverviewView Right Rail

- **Stacked Two-Band Hero Right Rail (`OverviewView`)**: Replaced the overly wide side-by-side Cloud Quota and Auto-Sync columns inside `OverviewView`'s fused Liquid Glass hero sheet (`44%` width) with a compact vertically stacked two-band right rail (`minmax(248px, 288px)`, `~31%` at `1200px`), giving the Sync Hero generous room so summary KPIs and action buttons align cleanly on one row and more of the activity insights and bottom lists stay visible above the fold.
- **Compacted Cloud Quota & Auto-Sync Bands**: Streamlined Band 1 (Cloud Quota) with an inline percentage and usage caption, smaller donut ring, and single-line provider/E2EE pills; streamlined Band 2 (Auto-Sync) with an inline daemon toggle button and full, untruncated last pull/upload timestamps.
- **Responsive Narrow Layout & Test Coverage**: Preserved the responsive horizontal 2-column strip below `960px` (`@media (max-width: 960px)`) and added width-ratio, vertical-stacking, and non-overlap assertions to unit tests and `bun run e2e`.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 总览页紧凑纵向堆叠右侧栏

- **双段纵向堆叠 Hero 右侧栏（`OverviewView`）**：将 `OverviewView` 融合式 Liquid Glass 液态玻璃 Hero 面板中过宽的并排“云端配额 / 自动同步”双列（占 `44%` 宽度）替换为紧凑的纵向双段右侧栏（`minmax(248px, 288px)`，`1200px` 下约 `31%`），为同步主区腾出充裕空间，使汇总 KPI 与操作按钮整齐排布于同一行，同时让更多活动洞察与底部列表保留在首屏可视区域内。
- **精简云端配额与自动同步分区**：精简第 1 段（云端配额），采用内联百分比与用量说明、更小巧的环形图以及单行服务商/E2EE 胶囊标签；精简第 2 段（自动同步），采用内联守护进程开关按钮与完整不截断的最近拉取/上传时间戳。
- **窄屏响应式布局与测试覆盖**：在 `960px` 以下（`@media (max-width: 960px)`）保留横向双列响应式条带布局，并在单元测试与 `bun run e2e` 中补充了宽度比例、纵向堆叠及防重叠断言。
<!-- /lang:zh-CN -->

## [v2.3.3] - 2026-12-05

<!-- lang:en -->
### Antigravity Stub Quarantine, Safe Mirror Cleanup & Clean Documentation

- **Antigravity `Untitled Conversation` & Empty CLI Stub Fix**: Expanded dual-mirror CLI overlap detection to quarantine all `agy-cli` + `antigravity` duplicate `.db` files (preventing re-clobbering to `Untitled Conversation` on restart while leaving genuine local CLI sessions untouched), filtered 0-user-turn `agy-cli` and 0-step `.db` stubs out of auto-mirroring (keeping encrypted `.pb` mirrors safe), stopped writing generic placeholder titles (`Antigravity[ CLI] Session <8hex>`) into `annotations/<id>.pbtxt`, `conversation_summaries.db`, and synthesized `raw_summary`, and added safe reconciler quarantine of existing 0-step empty mirrored `.db` stubs into `.huma-backups/empty-stub-quarantine/` with `conversation_summaries.db` and `agyhub_summaries_proto.pb` `f1`/`f2` pruning when `language_server` is stopped.
- **Safe Per-Agent Clean Mirrors Action (`AgentsView`)**: Retains the `Mirrored N` badge and calm hint even after turning Auto-Mirror off, and adds an inline two-step Liquid Glass `Clean Mirrors` control backed by `clear_harness_auto_mirrors` — removing only verified unmodified mirrored files (plus `brain/<id>/` cleanup to prevent echo re-ingestion, strict symlink/containment guards, atomic scoped binding deletion, and `antigravityRunning` protection) while preserving all native sessions and any mirrored session you continued.
- **Cleaner, Accurate Documentation**: Rewrote `README.md` and `README.zh-CN.md` cleanly as **Huma**, removing legacy `Huma v2` labels and inaccurate or defensive "zero Git / CLI / rclone / server" claims in favor of real user-facing capabilities and accurate `rclone` documentation.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### Antigravity 空存根隔离、安全清理镜像与文档重写

- **修复 Antigravity `Untitled Conversation` 与空 CLI 存根问题**：扩展双重镜像 CLI 重叠检测，隔离所有 `agy-cli` 与 `antigravity` 重复的 `.db` 文件（避免重启时被再次覆盖为 `Untitled Conversation`，同时保留真实本地 CLI 会话）；在自动镜像阶段过滤零用户轮次的 `agy-cli` 与 0 步 `.db` 空存根（确保加密 `.pb` 镜像不受影响）；停止向 `annotations/<id>.pbtxt`、`conversation_summaries.db` 及合成 `raw_summary` 写入通用占位标题（`Antigravity[ CLI] Session <8hex>`）；并在 `language_server` 停止时由对账器安全隔离既有 0 步空镜像 `.db` 存根至 `.huma-backups/empty-stub-quarantine/`，同步清理 `conversation_summaries.db` 与 `agyhub_summaries_proto.pb` 的 `f1`/`f2` 条目。
- **按 Agent 安全清理镜像（`AgentsView`）**：即使关闭自动镜像后仍保留 `已镜像 N` 徽标与温和提示，并新增内联两步确认 Liquid Glass `清理镜像` 控件（由 `clear_harness_auto_mirrors` 驱动）——仅删除经校验未修改的镜像文件（含 `brain/<id>/` 清理以防回声重新采集、严格符号链接与目录边界校验、原子化限定范围绑定删除及 `antigravityRunning` 运行态保护），完整保留所有原生会话与你继续过的镜像会话。
- **更简洁准确的文档**：以 **Huma** 身份全新重写 `README.md` 与 `README.zh-CN.md`，移除遗留的 `Huma v2` 标识及不准确/防御性的“零 Git / CLI / rclone / 服务端”表述，改为聚焦真实面向用户的能力与准确的 `rclone` 说明。
<!-- /lang:zh-CN -->

## [v2.3.2] - 2026-12-05

<!-- lang:en -->
### Menubar Popover & Native Tray One-Click Update Pill

- **Liquid Glass Menubar Popover Update Pill**: Added a `.pop-update-pill` capsule button in the Menubar Popover footer (across both normal and onboarding views, in Light, Dark, and System-Dark appearances) displaying live update phases (`available`/manual, `downloading`/`reconnecting`/`verifying`/`unpacking` progress, `readyToRestart`, and `error`), synchronized in real time via `update:state-changed` and sharing `update-helpers.ts` presentation logic with `TitleBar`.
- **One-Click GUI Update Modal Navigation**: Clicking the popover update pill (or the native tray menu update item) hides the popover when unpinned, brings the main GUI window to front, navigates to `Settings › Updates & About`, and automatically opens `UpdateModal` (`openUpdateModal: true`, also supporting `#settings?update=1` with deduplicated state synchronization).
- **Unit & Headless Chrome E2E Coverage**: Added unit tests (`bar-update-pill.test.ts` and Rust `build_navigate_event` coverage) alongside headless Chrome E2E checks verifying Dark/Light popover layout, live phase transitions, IPC payload contracts, and main-window `UpdateModal` rendering.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 菜单栏 Popover 与原生托盘一键更新胶囊

- **Liquid Glass 菜单栏 Popover 更新胶囊**：在菜单栏 Popover 底部新增 `.pop-update-pill` 胶囊按钮（覆盖常规与首次引导视图，适配浅色、深色与跟随系统深色外观），实时展示各更新阶段（`available`/手动更新、`downloading`/`reconnecting`/`verifying`/`unpacking` 进度、`readyToRestart` 及 `error`），通过 `update:state-changed` 实时同步并与 `TitleBar` 共享 `update-helpers.ts` 状态逻辑。
- **一键直达主窗口更新弹窗**：点击 Popover 更新胶囊（或原生托盘菜单更新项）后，若未固定则自动隐藏 Popover，将主 GUI 窗口置前，导航至「设置 › 更新与关于」，并自动打开 `UpdateModal`（`openUpdateModal: true`，同时支持 `#settings?update=1` 与去重状态同步）。
- **单元测试与无头 Chrome E2E 覆盖**：新增单元测试（`bar-update-pill.test.ts` 与 Rust `build_navigate_event` 覆盖）及无头 Chrome E2E 用例，验证深/浅色 Popover 布局、实时阶段切换、IPC 负载契约与主窗口 `UpdateModal` 渲染。
<!-- /lang:zh-CN -->

## [v2.3.1] - 2026-12-05

<!-- lang:en -->
### Auto-Mirror Deduplication, Antigravity CLI Clobber Healing & Title Hygiene

- **Prevent & Heal Antigravity CLI Auto-Import Clobber**: Restricted `agy-cli` auto-mirror strictly to `agy-cli` sessions (never duplicating Desktop `antigravity` sessions into `~/.gemini/antigravity-cli/conversations/`), ordered Desktop `antigravity` before `agy-cli` with SQL overlap exclusion, quarantined previously Huma-duplicated CLI copies into `.huma-backups/cli-clobber-quarantine/`, restored clobbered `conversation_summaries.db` rows (`source = ""`, real `title`, recovered `workspace_uris` & local `project_id`, stripped `f20=17`), and cleaned Desktop entries out of `agyhub_summaries_proto.pb` field 2.
- **Eliminate Duplicate Mirrored Snapshots & Spurious Echo-Forks**: Deduplicated auto-mirror candidate queries by `source_conversation_id` / `origin_conversation_id` (`ROW_NUMBER()` selecting the highest `turn_count` / newest head so legacy v1-migrated duplicate rows never clone into multiple UUIDv5 copies), and required at least one newly added non-empty `TurnRole::User` turn before creating an echo-fork (ignoring internal Antigravity LS checkpoint steps).
- **Fix Generic `Antigravity Session <8hex>` Titles & Subagent Pollution in Pi / Claude Code / Codex**: Filtered 0-user-turn swarm workers & subagents in SQL before `LIMIT 25` (preventing Top-25 starvation and keeping Pi, Claude Code, and Codex clean), closed the live v2 subagent `transcript.jsonl` ingestion race via streaming bounded `USER_INPUT` scanning, skipped empty 0-step `0001-01-01` stubs, added `conversation_summaries.db` `preview` title fallback, and omitted `session_info` in Pi (and empty title in Pi Desktop) for empty, generic placeholder, or first-user-message-prefix titles.
- **Personal DLP Binary-Mirror Backfill**: Under the `AllowWithWarning` personal default, automatically backfills previously `StripMirror`-redacted (`native_mirror_redacted = 1`) local Antigravity `.db`/`.pb` mirrors once without looping.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 自动镜像去重、Antigravity CLI 覆盖自愈与标题治理

- **防止并自动修复 Antigravity CLI 自动导入覆盖**：将 `agy-cli` 自动镜像严格限定为 `agy-cli` 来源会话（不再把 Desktop `antigravity` 会话重复写入 `~/.gemini/antigravity-cli/conversations/`）；按 Desktop `antigravity` 优先于 `agy-cli` 的顺序执行并增加 SQL 重叠排除；将此前由 Huma 重复写入的 CLI 副本隔离至 `.huma-backups/cli-clobber-quarantine/`；自动修复被覆盖的 `conversation_summaries.db` 记录（重置 `source = ""`、恢复真实 `title`、还原 `workspace_uris` 与本地 `project_id` 并移除 `f20=17`），同时清理 `agyhub_summaries_proto.pb` field 2 中残留的 Desktop 条目。
- **消除重复镜像快照与误触发 Echo-Fork**：在自动镜像候选查询中按 `source_conversation_id` / `origin_conversation_id` 去重（通过 `ROW_NUMBER()` 优先选取最大 `turn_count` / 最新 head，避免历史 v1 迁移遗留的重复行被克隆成多份 UUIDv5 副本）；仅在检测到至少一条新增的非空 `TurnRole::User` 轮次时才创建 echo-fork，忽略 Antigravity LS 内部 checkpoint 步骤。
- **修复通用 `Antigravity Session <8hex>` 标题与 Pi / Claude Code / Codex 子代理污染**：在 SQL `LIMIT 25` 之前过滤零用户轮次的 swarm worker 与子代理会话（消除 Top-25 饥饿并保持 Pi、Claude Code 与 Codex 列表整洁）；通过流式有界 `USER_INPUT` 扫描修复活跃 v2 子代理 `transcript.jsonl` 的采集竞态；跳过 0 步 `0001-01-01` 空占位存根；新增 `conversation_summaries.db` `preview` 标题回退；当标题为空、通用占位符或首条用户消息前缀时，在 Pi 中省略 `session_info`（并在 Pi Desktop 中省略空标题）。
- **个人默认 DLP 二进制镜像自动回填**：在个人默认 `AllowWithWarning` 策略下，对此前因 `StripMirror` 被脱敏标记（`native_mirror_redacted = 1`）的本地 Antigravity `.db`/`.pb` 镜像执行一次性自动回填且避免循环触发。
<!-- /lang:zh-CN -->

## [v2.3.0] - 2026-12-05

<!-- lang:en -->
### Antigravity Auto-Mirror End-to-End Reliability (RC1–RC6)

- **Batched `.hpak` Packfile Hydration & Singleflight Vault Verification**: Upgraded Mode A binary-mirror hydration to batch `.hpak` transfers via `get_many` (`rclone copy --files-from-raw` instead of 74× per-chunk `rclone cat --offset`), persisted hydrated chunks incrementally to the local CAS, and added singleflight `vault.json` verification to eliminate redundant remote probes.
- **Non-Blocking Per-Harness Mirror Locks & Live UI Progress**: Replaced coarse serialization with per-harness non-blocking auto-mirror locks and live UI progress reporting so mirroring never stalls unrelated agents or freezes background sync ticks.
- **Automatic `language_server` Exit Watcher & Proto/`project_id` Reconciler**: Added an automatic Antigravity `language_server` exit watcher paired with `agyhub_summaries_proto.pb` and `project_id` reconciliation so mirrored native binary conversations register cleanly without manual intervention.
- **SQL `has_native_mirror = 1` Filtering & Top-25 Starvation Fix**: Moved native-mirror candidate selection into SQL (`has_native_mirror = 1`), eliminating Top-25 candidate starvation when recent text-only sessions outnumber Antigravity binary mirrors.
- **Daemon Binary-Mirror Ingestion, Personal-Default DLP & Backup Hygiene**: Enabled automatic daemon binary-mirror ingestion (`HeadLatest`) with one-time local backfill, tuned personal-default DLP policy to `AllowWithWarning` for binary mirrors, and added rate-limited `.huma-backups/` cleanup hygiene.

### Liquid Glass UI Redesign (Menubar Popover & Main Desktop GUI)

- **Native macOS Vibrancy & Dual-Window `NSAppearance` Sync**: Applied native `UnderWindowBackground` vibrancy to the main desktop window alongside the Menubar Popover and synchronized `NSAppearance` across both windows, paired with luminous opaque surface fallbacks on Windows and Linux.
- **Fused Liquid Glass Surfaces & Scroll-Safe Compositing**: Dissolved boxed cards in both the Menubar Popover (`.pop-sync-card` / `.pop-heatmap-card` separated by fading optical hairlines and a capsule rail) and the Main Desktop GUI (fused 3-in-1 Overview hero glass sheet, translucent sidebar, panes, modals, and controls, flattened nested cards across Sessions/History/Remotes/Settings), keeping zero `backdrop-filter` on repeating rows and full `prefers-reduced-transparency` accessibility support.

### Personal-Only Focus (`huma-server` & Mode B Removed)

- **Breaking — Enterprise `huma-server` & Mode B Removal**: Removed `crates/huma-server/`, `crates/huma-storage/src/mode_b.rs`, and all Mode B SSE/sync/UI/build/release targets (trimming 5 server-only workspace dependencies and 4 server release artifacts) to focus exclusively on serverless personal sync.
- **7 Personal Mode A Remotes & Legacy Config Compatibility**: Retained all 7 personal serverless Mode A remotes (Cloudflare R2, Google Drive, S3/MinIO, Aliyun OSS, WebDAV with Basic + Bearer auth, Local folder, and `rclone`) with backwards-compatible loading for legacy configs and credentials.

### Repeatable Functional + Performance E2E Suite (`bun run e2e`)

- **Zero-Dependency Headless Chrome CDP + Rust Backend E2E Gate**: Added `bun run e2e` (`scripts/run-e2e.ts` and `apps/desktop/e2e/`) verifying Dark & Light themes across `400×520`, `1200×820`, and `880×820` viewports, hard 850-row scroll/performance budgets, and Mode A / Antigravity Rust backend E2E invariants — enforced in CI and documented in `AGENTS.md`.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### Antigravity 自动镜像端到端可靠性修复（RC1–RC6）

- **批量 `.hpak` Packfile 水合与 Singleflight `vault.json` 校验**：将 Mode A 二进制镜像水合升级为基于 `get_many` 的批量 `.hpak` 拉取（使用 `rclone copy --files-from-raw` 替代 74 次逐块 `rclone cat --offset`），支持增量持久化到本地 CAS，并引入 Singleflight `vault.json` 校验以消除重复远端探测。
- **按 Harness 非阻塞自动镜像锁与实时 UI 进度**：引入按 Harness 粒度的非阻塞自动镜像锁与实时进度上报，避免单个 Agent 镜像阻塞其他 Agent 或卡住后台同步节拍。
- **自动 `language_server` 退出监听与 Proto / `project_id` 对账器**：新增 Antigravity `language_server` 退出自动监听及 `agyhub_summaries_proto.pb` 与 `project_id` 自动对账修复，确保镜像后的原生二进制会话无需手动干预即可正确识别加载。
- **SQL `has_native_mirror = 1` 候选过滤（消除 Top-25 饥饿）**：将原生镜像候选筛选下推至 SQL（`has_native_mirror = 1`），彻底解决近期纯文本会话较多时 Antigravity 二进制镜像被挤出 Top-25 导致饥饿的问题。
- **守护进程自动二进制镜像采集、个人默认 DLP 与备份清理**：启用守护进程自动二进制镜像采集（`HeadLatest`）与一次性本地回填，将二进制镜像的个人默认 DLP 策略设为 `AllowWithWarning`，并增加限频 `.huma-backups/` 目录清理机制。

### Liquid Glass 液态玻璃界面重塑（菜单栏浮窗与桌面主窗口）

- **macOS 原生毛玻璃材质与双窗口 `NSAppearance` 同步**：为主窗口与菜单栏浮窗统一接入 macOS 原生 `UnderWindowBackground` 材质效果并实现双窗口 `NSAppearance` 主题同步，同时在 Windows 与 Linux 平台提供通透明亮的不透明回退表面。
- **融合式液态玻璃布局与高性能滚动合成**：消解菜单栏浮窗（`.pop-sync-card` / `.pop-heatmap-card` 配合渐隐光学细线与胶囊导轨）与桌面主窗口（融合式三合一总览 Hero 玻璃面板、半透明侧边栏/面板/弹窗/控件，以及会话/历史/远端/设置视图中的扁平化嵌套卡片）中的厚重框线；所有重复列表行均保持零 `backdrop-filter`，并完整支持 `prefers-reduced-transparency` 无障碍降级。

### 聚焦个人无服务器同步（移除企业版 `huma-server` 与 Mode B）

- **破坏性变更 — 移除企业版 `huma-server` 与 Mode B**：彻底删除 `crates/huma-server/`、`crates/huma-storage/src/mode_b.rs` 及所有 Mode B 的 SSE、同步、UI、构建与发布目标（精简 5 个仅服务端依赖 crate 及 4 个服务端发布产物），专注个人无服务器同步体验。
- **完整保留 7 款个人 Mode A 远端与旧配置兼容**：完整保留 Cloudflare R2、Google Drive、S3/MinIO、阿里云 OSS、WebDAV（支持 Basic + Bearer 鉴权）、本地目录与 `rclone` 共 7 款个人 Mode A 远端，并向下兼容既有配置文件与凭据。

### 可重复执行的功能 + 性能端到端验证套件（`bun run e2e`）

- **零依赖 Headless Chrome CDP + Rust 后端 E2E 门禁**：新增 `bun run e2e`（`scripts/run-e2e.ts` 与 `apps/desktop/e2e/`），覆盖深浅色主题及 `400×520` / `1200×820` / `880×820` 视口、850 行虚拟滚动硬性性能预算，以及 Mode A 与 Antigravity Rust 后端端到端不变量，已接入 CI 门禁并写入 `AGENTS.md`。
<!-- /lang:zh-CN -->

## [v2.2.1] - 2026-12-05

<!-- lang:en -->
### Sessions List Zero-Drift GPU Virtualization & Stability Fixes

- **GPU-Composited `VirtualizedSessionList` Replacing Flow Spacers**: Replaced flow-spacer flex virtualization in `SessionsView` with an isolated `React.memo` `VirtualizedSessionList` using a fixed-height relative canvas and GPU-composited `translate3d` absolute rows, eliminating the macOS WKWebView `overflow-anchor` feedback loop that caused runaway upward scrolling and 60fps UI freezes with free-spin mouse wheels.
- **Scroll Anchoring Lockout, Blank-Frame Elimination & Jump Sync**: Disabled CSS scroll anchoring (`overflow-anchor: none`) and contained overscroll (`overscroll-behavior: contain`) on `.sessions-list-pane`, raised overscan to 16 rows (~1,800px buffer), added synchronous window sync on extreme scrollbar-thumb jumps, and removed smooth-scroll state desync so fast wheel scrolling never flashes blank or re-renders the detail pane.
- **Canonical `sessionId` React Row Keys**: Fixed duplicate React keys when multiple sessions share the same `(projectFingerprint, displaySlug)` by keying rows on canonical `sessionId` (with deterministic deduplication fallback) while preserving deep-link lookup compatibility.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 会话列表零漂移 GPU 虚拟化与稳定性修复

- **以独立 `VirtualizedSessionList` 与 GPU `translate3d` 替换流式占位虚拟化**：将 `SessionsView` 中原有的流式 Spacer Flex 虚拟化重构为隔离的 `React.memo` `VirtualizedSessionList`，采用固定高度相对定位画布与 GPU 合成的 `translate3d` 绝对定位行渲染，彻底消除 macOS WKWebView 下 `overflow-anchor` 反馈循环引发的失控自动上滚以及高速自由滚轮下的 60fps 界面卡死。
- **禁用滚动锚定、消除快速滚动白屏与拖拽同步**：在 `.sessions-list-pane` 上禁用 CSS 滚动锚定（`overflow-anchor: none`）并限制过滚动传播（`overscroll-behavior: contain`），将预渲染缓冲区（overscan）提升至 16 行（约 1,800px），为滚动条滑块大幅拖拽跳转补充同步窗口校准，并移除平滑滚动导致的状态不同步，确保极速滚动时不闪白、不触发右侧详情面板无效重绘。
- **基于规范 `sessionId` 的唯一 React 列表键**：修复多个会话共享同一 `(projectFingerprint, displaySlug)` 时产生的 React 重复 Key 警告与复用错乱，改为以规范 `sessionId`（辅以确定性去重回退）作为行键，同时完整保留深链定位兼容性。
<!-- /lang:zh-CN -->

## [v2.2.0] - 2026-12-05

<!-- lang:en -->
### Per-Agent Auto-Mirroring & Native Session Synthesis

- **Opt-In Per-Agent Auto-Mirror (`harnesses.<slug>.autoMirror`)**: Added per-agent Auto-Mirroring (off by default) that automatically writes pulled sessions natively into enabled agents' local storage directories after every sync and pull cycle, so cross-device and cross-agent conversations appear directly inside your preferred AI coding tools.
- **Same-Family Native Binary Mirroring & 16-Agent Cross-Agent Synthesis**: Restores Antigravity and Antigravity CLI conversations via native same-family binary mirroring with on-demand artifact hydration and clear restart-to-load guidance (with zero stray `.md` handoff files), while synthesizing full native session files across 16 text-native agents (including Claude Code, Codex, Cursor, Pi, OpenCode, Kimi Code, and ZCode).

### Echo-Loop Prevention, Overwrite Safety & Agents UI

- **SQLite v4 `auto_mirror_records` & Echo/Overwrite Protection**: Introduced SQLite schema v4 (`auto_mirror_records`) to track mirrored heads, prevent `A -> B -> A` and `A -> B -> C` echo loops during subsequent scans, automatically create an explicit fork when you continue a mirrored session locally, and guard against clobbering locally edited files or racing transient agent file locks.
- **Per-Agent Auto-Mirror Controls in `AgentsView`**: Added per-agent **Auto-Mirror** toggles, explicit capability scope descriptions (same-family vs. cross-agent), mirrored-session count badges, and an on-demand **Mirror Now** trigger with live progress and toast feedback.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 按 Agent 自动镜像与原生会话落盘

- **按 Agent 按需开启的自动镜像（`harnesses.<slug>.autoMirror`）**：新增默认关闭的按 Agent 自动镜像能力，每次同步或拉取完成后，自动将拉取到的会话以目标工具原生格式写入已开启自动镜像的本地目录，让跨设备与跨工具会话直接出现在常用的 AI 编程助手中。
- **同源原生二进制镜像与 16 款文本原生 Agent 跨工具合成**：针对 Antigravity / Antigravity CLI 提供同源原生二进制镜像，支持按需补全 Artifact 与重启加载提示（零残留 `.md` 交接文件）；同时面向 16 款文本原生 Agent（包括 Claude Code、Codex、Cursor、Pi、OpenCode、Kimi Code、ZCode 等）提供跨 Agent 原生会话格式合成落盘。

### 回声环防护、本地覆写保护与 Agents 界面控制

- **SQLite v4 `auto_mirror_records` 状态追踪与回声/覆写保护**：新增 SQLite v4 表 `auto_mirror_records` 精确记录镜像状态，彻底阻断后续扫描中的 `A -> B -> A` 与 `A -> B -> C` 回声循环；当你在本地继续编辑已镜像会话时自动分叉为显式 Fork，并对本地修改与临时文件锁提供安全防覆写保护。
- **`AgentsView` 自动镜像控制体验**：在 **Agents** 视图中新增每个 Agent 的 **自动镜像** 独立开关、能力范围说明（同源原生落盘 vs. 跨 Agent 镜像）、已镜像会话数徽章，以及按需触发的 **立即镜像（Mirror Now）** 按钮与实时状态提示。
<!-- /lang:zh-CN -->

## [v2.1.9] - 2026-12-05

<!-- lang:en -->
### Minimalist Bidirectional Popover & Streaming Cold Pull

- **Minimalist 2-Section Menubar Popover**: Redesigned the Menubar Popover around two focused sections — a unified **Upload ↑ + Download ↓ Local ↔ Cloud** sync card paired with the **182-day Activity Heatmap** — removing redundant labels, duplicate histograms, and text truncation for an at-a-glance bidirectional sync view.
- **Streaming Wave-Checkpointed Mode A Cold Pull**: Replaced monolithic cold pulls with bounded **32-packfile / 32 MiB** streaming waves that commit imported sessions and `sync_cursors` live after every wave, keeping memory usage flat and supporting automatic resume after interruption. Exposed a dedicated `"pulling"` sync phase, live `PullProgressReport` telemetry, and `sync:pulled` events so the Desktop UI and Popover refresh continuously as sessions arrive.

### Cross-Device Session Visibility & Inline Remotes Edit

- **Cross-Device Session Visibility & Explicit Pull Controls**: Surfaced `originDeviceId` across the desktop app with **All Devices / This Device / Other Devices** filters and per-session device badges in **Sessions**, a clickable cross-device session count in **Overview**, and an explicit per-remote **Pull** button in **Remotes**.
- **Inline Remotes Edit Drawer & Direct Google Drive Config Save**: Moved remote editing into an inline drawer directly inside each remote card — eliminating the duplicate top editor box and 8-provider picker during edits — and allowed already-authorized Google Drive remotes to save configuration updates directly without forcing OAuth unless re-authorization is explicitly checked.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 极简双向同步浮窗与流式分波冷拉取

- **极简两段式菜单栏浮窗（Popover）**：将菜单栏浮窗重构为清晰的两段式布局——统一展示 **上传 ↑ + 下载 ↓ 本地 ↔ 云端** 状态的双向同步卡片与 **182 天活跃热力图**，移除冗余标签、重复柱状图与文字截断，让双向同步进度一目了然。
- **流式分波 Checkpoint Mode A 冷拉取与实时进度推送**：将整批冷拉取升级为有界 **32 个 Packfile / 32 MiB** 流式波次拉取，每一波实时提交会话与 `sync_cursors` 检查点，保持低内存占用并在中断后自动断点续拉；同时新增独立的 `"pulling"` 同步阶段、`PullProgressReport` 实时进度上报以及 `sync:pulled` 事件，让桌面端与菜单栏浮窗随波次即时刷新。

### 跨设备会话可见性与远端卡片内联编辑

- **跨设备会话可见性与单远端手动拉取**：全链路透出 `originDeviceId`，在 **会话（Sessions）** 中新增 **全部设备 / 本机 / 其他设备** 筛选与设备来源徽章，在 **总览（Overview）** 中提供可点击的跨设备会话计数，并在 **远端（Remotes）** 的每个远端卡片上增加独立的 **拉取（Pull）** 按钮。
- **远端卡片内联编辑抽屉与 Google Drive 免重复授权保存**：将远端配置编辑收归至各个远端卡片内部的内联抽屉（不再弹出顶部重复编辑框与 8 提供商选择器）；对于已完成授权的 Google Drive 远端，除非显式勾选重新授权，否则可直接保存配置而无需再次走 OAuth 流程。
<!-- /lang:zh-CN -->

## [v2.1.8] - 2026-12-05

<!-- lang:en -->
### Sync Reliability & Panic-Proof Engine

- **UTF-8 Char-Boundary Fix for Large CJK/Emoji Messages & Non-ASCII Repos**: Aligned newline search bounds in `disagg.rs` (`split_utf8_single_chunk_slices`) and suffix trimming in `fingerprint.rs` (`strip_git_suffix_ci`) strictly to valid UTF-8 character boundaries, eliminating sync panics when ingesting >64 KiB CJK/emoji messages or repository paths containing non-ASCII characters.
- **Panic-Proof `SyncService` & Per-Session Ingest Isolation**: Added RAII phase-reset guards so the UI can never stay stuck on "Syncing...", automatic `run_loop` self-healing on reload, write + read SQLite mutex poison recovery, per-session ingest error isolation so local ingest failures never block remote pull/push, and an instant 5 s cold-pull catch-up trigger when mounting a remote or enabling Auto-Sync.

### Batch Cloud Pull Performance

- **Single-Process `rclone` Batch Pulls & Mode A Batch WAL/Packfile Fetching**: Implemented `RcloneObjectStore::get_many` backed by single-process `rclone copy --files-from-raw` and wired Mode A WAL and text-packfile pulling to batch transfers — accelerating Google Drive cold pulls by 10–30× with a `<=4` fallback concurrency cap and graceful automatic fallback for older `rclone` binaries.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 同步稳定性与防崩溃引擎加固

- **修复超长 CJK/Emoji 消息与非 ASCII 仓库路径的 UTF-8 字符边界崩溃**：在 `disagg.rs`（`split_utf8_single_chunk_slices`）与 `fingerprint.rs`（`strip_git_suffix_ci`）中严格对齐 UTF-8 字符边界，彻底消除同步超过 64 KiB 的中英文/Emoji 混合消息或包含非 ASCII 字符的 Git 仓库路径时触发的 panic。
- **防崩溃 `SyncService` 与单会话采集隔离**：引入 RAII 阶段重置守卫，避免界面永久卡在“同步中（Syncing...）”状态；支持重载时 `run_loop` 自动自愈、SQLite 读写锁 Poison 恢复与单会话级本地采集错误隔离（单个会话异常绝不阻断远端拉取与推送），并在挂载新远端或开启自动同步时自动触发 5 秒快速冷拉取补齐。

### 云端批量拉取性能飞跃

- **单进程 `rclone` 批量拉取与 Mode A 批量 WAL / Packfile 获取**：新增基于单进程 `rclone copy --files-from-raw` 的 `RcloneObjectStore::get_many`，并接入 Mode A 的 WAL 与文本 Packfile 批量拉取路径——将 Google Drive 冷拉取速度提升 10–30 倍，同时具备 `<=4` 并发上限保护以及对旧版 `rclone` 的平滑自动降级。
<!-- /lang:zh-CN -->

## [v2.1.7] - 2026-12-05

<!-- lang:en -->
### Popover & Overview Polish

- **Searchable Agent Dropdown Selector (`AgentSelect`)**: Replaced the horizontal-scrolling and wrapping agent pill strips in both the Menubar Popover and Desktop **Overview** with a compact searchable `AgentSelect` dropdown that scales cleanly to 34+ agents with instant filtering, full keyboard navigation, and one-click return to **All**.
- **Edge-Safe Chart Tooltips & Balanced Vertical Rhythm**: Anchored heatmap and histogram tooltips safely within container bounds to eliminate left/right edge clipping in the 368×468 Popover and Desktop Overview, and rebalanced the vertical spacing between histogram bars and the `Daily / Weekly / Cumulative` mode pills.

### Linux Storage & OAuth Reliability

- **Retry `rclone` Subprocess Spawn on Linux `ETXTBSY`**: Added bounded retry handling for transient `ETXTBSY` (`Text file busy`) spawn errors in `rclone` storage and Google Drive OAuth flows, alongside serialized global OAuth test execution for deterministic CI runs.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 菜单栏浮窗与总览页体验优化

- **可搜索 Agent 下拉选择器（`AgentSelect`）**：将菜单栏浮窗与桌面端 **总览（Overview）** 中原本横向滚动或换行堆叠的 Agent 胶囊条统一替换为紧凑的可搜索 `AgentSelect` 下拉选择器，轻松适配 34+ Agent 规模，支持即时搜索过滤、完整键盘导航以及一键切回 **全部（All）**。
- **防裁切图表提示框与均衡垂直间距**：为热力图与柱状图提示框增加边缘安全定位逻辑，彻底消除 368×468 菜单栏浮窗及桌面总览页中的左右边缘裁切问题，并重新平衡了柱状图柱体与 `Daily / Weekly / Cumulative` 切换胶囊之间的垂直节奏。

### Linux 存储与 OAuth 稳定性加固

- **Linux `rclone` 子进程启动 `ETXTBSY` 重试**：在 `rclone` 云存储与 Google Drive OAuth 流程中为偶发的 Linux `ETXTBSY`（文本文件正忙）子进程启动错误加入有界重试保护，并串行化全局 OAuth 测试以提升 CI 稳定性。
<!-- /lang:zh-CN -->

## [v2.1.6] - 2026-12-05

<!-- lang:en -->
### Update Changelog Modal Rendering

- **Nested Inline Markdown Support (`RichInlineText`)**: Upgraded `tokenizeInlineMarkdown` and `RichInlineText` from a flat single-pass tokenizer to a depth-bounded recursive inline parser so `code` pills render cleanly inside **bold**, *italic*, ~~strikethrough~~, and verified `http(s)` links (including bold changelog headings containing inline `code` spans) instead of leaking literal `**` delimiters in the update changelog modal.
- **Zero-XSS Pure React Rendering & Safe Link Opening**: Kept every inline token strictly as pure React nodes with zero raw HTML or `dangerouslySetInnerHTML`, guarded *italic* parsing against math/glob/intra-word `*` false positives, added typography styling for nested bold `code` pills (`strong .inline-code-pill`) and links (`.inline-md-link`), and routed only verified `http://` / `https://` links through `humaApi.openExternalUrl` with `noopener,noreferrer`.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 更新日志弹窗排版修复

- **支持嵌套行内 Markdown 渲染（`RichInlineText`）**：将 `tokenizeInlineMarkdown` 与 `RichInlineText` 升级为带深度限制的递归行内解析器，完整支持在 **加粗**、*斜体*、~~删除线~~ 以及经过校验的 `http(s)` 链接内部嵌套渲染 `code` 代码胶囊（含包含行内代码的加粗更新标题），彻底修复应用内更新弹窗中露出原始 `**` 星号的问题。
- **零 XSS 纯 React 渲染与安全外链打开**：所有行内语法继续严格通过纯 React 节点渲染（零原生 HTML、零 `dangerouslySetInnerHTML`），针对 *斜体* 屏蔽数学表达式、通配符与词内 `*` 误判，补齐加粗内联代码（`strong .inline-code-pill`）与链接（`.inline-md-link`）样式，并仅放行经校验的 `http://` / `https://` 外链经由 `humaApi.openExternalUrl`（`noopener,noreferrer`）安全打开。
<!-- /lang:zh-CN -->

## [v2.1.5] - 2026-12-05

<!-- lang:en -->
### Google Drive OAuth & Automatic System Proxy Detection

- **Automatic System Proxy Resolution for OAuth, `rclone`, and Cloud Stores**: Added a shared proxy engine (`huma_storage::proxy`) with explicit override → environment variables (`HTTPS_PROXY`/`HTTP_PROXY`/`ALL_PROXY`/`NO_PROXY`) → OS system proxy discovery (macOS `scutil --proxy` and Windows `Internet Settings` registry), automatic `socks5h:// → socks5://` normalization for Go/`rclone`, loopback-safe `NO_PROXY` (`127.0.0.1,localhost,::1`), and credential redaction in user-facing diagnostics — eliminating Google Drive OAuth token-exchange hangs when Huma Desktop is launched from Finder/Spotlight behind a system proxy without inherited shell env vars.
- **Full-Lifecycle Interactive OAuth Cancellation & Cleanup**: Added single-flight OAuth attempt tracking (`GdriveOauthAttemptGuard`) and a `cancel_google_drive_oauth` IPC command wired into Remotes modal close/reopen/provider-switch/unmount and app quit (`WindowCloseAction::QuitApp` & `RunEvent::Exit`), ensuring hung `rclone` child processes (releasing port `53682`), idle loopback preconnect sockets, and in-flight PKCE HTTP exchanges terminate cleanly without persisting stale state.

### Unified Desktop Overview & Menubar Popover Experience

- **Shared Activity Heatmap, Histogram & Agent-Scoped Hero**: Redesigned the main Desktop **Overview** view to reuse the menubar Popover's `ActivityHeatmap` (182-day real IPC heatmap with per-harness SWR cache and local fallback synthesizer), `ActivityHistogram`, agent-scoped pill switcher, and honest cloud sync coverage hero metric (`resolvePopoverHeroMetric` / `computeHonestSyncCoverage`), replacing the legacy standalone trend chart with a cohesive Light/Dark experience across both surfaces.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### Google Drive OAuth 与系统代理自动探测

- **OAuth、`rclone` 与云端存储全链路自动继承系统代理**：新增共享代理探测与注入模块（`huma_storage::proxy`），按「显式配置 → 环境变量（`HTTPS_PROXY`/`HTTP_PROXY`/`ALL_PROXY`/`NO_PROXY`）→ 操作系统系统代理（macOS `scutil --proxy` 与 Windows 注册表）」顺序自动解析，针对 Go/`rclone` 子进程自动转换 `socks5h:// → socks5://`、始终注入回环免代理（`127.0.0.1,localhost,::1`）并在诊断提示中自动脱敏代理凭据，彻底解决从 Finder/Spotlight 启动的桌面端因未继承终端代理变量而导致 Google Drive 授权后 `oauth2.googleapis.com` 换取 Token 卡死的问题。
- **全生命周期 OAuth 授权取消与退出清理**：新增单飞行 OAuth 守卫（`GdriveOauthAttemptGuard`）与 `cancel_google_drive_oauth` IPC 命令，完整联动远端配置弹窗关闭/切换/卸载以及应用退出（`WindowCloseAction::QuitApp` 与 `RunEvent::Exit`），确保阻塞中的 `rclone` 子进程（即时释放 `53682` 端口）、空闲回环连接与在途 PKCE 请求均可秒级中止且绝不写入脏配置。

### 桌面端总览页与菜单栏浮窗视觉统一

- **复用菜单栏热力图、柱状图与按 Agent 筛选总览**：重构桌面端主窗口 **总览（Overview）** 页面，直接复用菜单栏浮窗的 `ActivityHeatmap`（182 天真实 IPC 热力图、按 Agent 的 SWR 缓存与本地回退聚合）、`ActivityHistogram` 柱状图、Agent 切换胶囊以及诚实云端同步覆盖率主指标（`resolvePopoverHeroMetric` / `computeHonestSyncCoverage`），移除旧版独立趋势图，实现亮/暗色模式下主窗口与菜单栏浮窗的高度一致体验。
<!-- /lang:zh-CN -->

## [v2.1.4] - 2026-12-05

<!-- lang:en -->
### Google Drive OAuth Reliability

- **Eliminate Google Drive Mount Hanging After Browser "Success"**: Hardened the `rclone` Google Drive OAuth path (`run_rclone_gdrive_oauth`) with explicit non-interactive flags (`config_is_local=true`, `config_change_team_drive=false`, `team_drive=`, and proper `drive.file` / `drive.appfolder` scope), closed `Stdio::null()` stdin, `kill_on_drop(true)`, deadline timeout, and sanitized error reporting so `rclone` never blocks indefinitely waiting on interactive Shared Drive prompts after browser sign-in succeeds.
- **Resilient Native PKCE Loopback Callback**: Upgraded the native Google Drive OAuth loopback server (`accept_oauth_loopback_callback`) to loop cleanly until the deadline — gracefully ignoring 0-byte browser speculative preconnects and `/favicon.ico` requests (`404`), returning explicit `Content-Length` + `Connection: close` responses, and applying a 10-second cap on best-effort account-email lookup.

### Full-Stack 100× Performance Engine Overhaul

- **SQLite v3 Covering Indexes, Lock-Free Concurrent WAL Reader & FTS5 Bloat Cap**: Added schema migration `0003_perf_indexes.sql` (`turns.content_bytes` + `idx_turns_created_session_bytes`, `idx_turns_pack_hash`, `idx_snapshots_pack_hash`, `idx_outbox_event_type_hlc`, `idx_sessions_origin_harness`, partial `idx_turns_session_synthesize`), tuned SQLite pragmas (`64 MiB` cache, `256 MiB` mmap, `wal_autocheckpoint=1000`), split out a dedicated lock-free WAL read-only connection so UI queries never block behind background sync writes, capped `fts_turns` indexing of giant raw tool outputs at 16 KiB (keeping `turns.content_text` 100% lossless), and added passive WAL checkpointing during local coalescing.
- **1,000× Faster Activity Heatmap & Zero N+1 Session Queries**: Verified via `EXPLAIN QUERY PLAN` that both activity heatmap queries execute as pure covering-index scans with zero heap reads plus a `write_generation()`-keyed in-memory cache (`~5.2 s → <2 ms` cold / `<0.05 ms` cached), replaced 4,500+ per-session N+1 queries in `list_sessions`, `list_projects_sync`, `ingest_sessions`, and `get_status` with 6 bulk SQL queries + cached project fingerprinting, parallelized all 34 harness `detect_all` and `list_live_sessions` probes via `tokio::task::JoinSet`, and offloaded sync SQLite/FTS5 phases onto `spawn_blocking`.
- **Faster Cloud Sync & 0 ms Frontend Interaction**: Parallelized Mode A `pull_events_detailed` (`v2/epochs/` + `v2/writers/` via `tokio::try_join!`), eliminated redundant per-writer `cursor.json` network GETs on idle incremental pulls, boosted `rclone copy` to `--transfers 8 --checkers 8 --no-check-dest`, added per-harness SWR caching and 30 s bootstrap/harness TTL reuse to `TrayPopoverApp` for instant 0 ms tray opens and agent tab switching, virtualized `SessionsView` with `React.memo` rows, and deduplicated concurrent frontend refresh storms.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### Google Drive OAuth 挂载卡死修复

- **彻底解决「浏览器提示成功但 Huma 一直等待」**：加固 `rclone` Google Drive 授权流程（`run_rclone_gdrive_oauth`），显式传入非交互参数（`config_is_local=true`、`config_change_team_drive=false`、`team_drive=` 及正确的 `drive.file` / `drive.appfolder` 作用域）、关闭 `stdin`（`Stdio::null()`）、启用 `kill_on_drop(true)` 与超时控制并透传精简错误日志，避免浏览器授权完成后 `rclone` 在后台等待 Shared Drive 命令行交互而永久阻塞。
- **加固原生 PKCE 回环回调**：升级原生 Google Drive 授权回环监听（`accept_oauth_loopback_callback`），改为截止时间内的多连接循环，自动跳过浏览器 0 字节预连接与 `/favicon.ico` 请求，响应附带明确 `Content-Length` 与 `Connection: close`，并对账号邮箱探测增加 10 秒超时保护。

### 全栈百倍级性能优化引擎

- **SQLite v3 覆盖索引、WAL 无锁读连接与 FTS5 防膨胀**：新增 `0003_perf_indexes.sql` 迁移（`turns.content_bytes` 及 6 张核心覆盖/局部索引），启用 `64 MiB` 页缓存、`256 MiB mmap` 与自动 WAL checkpoint；拆分出独立无锁 WAL 只读连接，UI 读取永不再被后台同步写入阻塞；对巨型工具原始输出限制 16 KiB FTS5 索引（对话正文 100% 无损保留）以遏制数据库体积膨胀。
- **热力图提速 1,000× 与清零 4,500+ 次 N+1 查询**：通过 `EXPLAIN QUERY PLAN` 锁定热力图双查询纯走覆盖索引（零堆页扫描）并引入按 `write_generation()` 自动失效的内存缓存（实测从 `~5.2 s` 降至 `<2 ms` 冷查询 / `<0.05 ms` 缓存命中）；将 `list_sessions`、`list_projects_sync`、`ingest_sessions`、`get_status` 全面切换为 6 条批量聚合 SQL + 项目指纹缓存；用 `tokio::task::JoinSet` 并发探测全部 34 个 Agent，并将同步数据库/FTS5 查询彻底卸载至 `spawn_blocking`。
- **云端拉取提速与前端 0 ms 瞬开体验**：Mode A 云端拉取改为 `tokio::try_join!` 并发列举 `v2/epochs/` 与 `v2/writers/`，空闲增量同步实现 0 次冗余 `cursor.json` 网络请求，`rclone copy` 升级为 `--transfers 8 --checkers 8 --no-check-dest`；菜单栏浮窗新增按 Agent 的 SWR 缓存与 30 秒引导/Agent 检测复用实现 0 ms 瞬切，`SessionsView` 升级虚拟滚动窗口化与 `React.memo` 行级复用，并在 `App.tsx` 合并并发刷新请求。
<!-- /lang:zh-CN -->

## [v2.1.3] - 2026-12-04

<!-- lang:en -->
### Sync Reliability & Lossless Self-Healing

- **Scoped `rclone lsjson --fast-list` Prefix Listing (30× Faster Pulls, Zero 90s Timeouts)**: Fixed `RcloneObjectStore::list_prefix` to target the exact requested remote subdirectory (such as `v2/writers`, `v2/epochs`, or `v2/packfiles`) instead of recursively scanning the entire remote root, enabled `--fast-list`, reconstructed root-relative object keys cleanly, handled missing directories (`exit 3`) as empty lists, and raised the prefix-listing timeout to `180s` (`RCLONE_LIST_TIMEOUT`) — cutting Google Drive sync-pull directory listings from `>90s` timeouts down to ~3 seconds.
- **TOCTOU-Safe Local Storage Coalescing & Maintenance Locking**: Eliminated a concurrency race where `coalesce_local_storage` could delete a brand-new `.hpack` or `.hchk` file written by an overlapping background ingest. Added a post-commit SQLite re-check of all live `turns`, `snapshots`, `snapshot_artifacts`, and `outbox_events` references before pruning CAS files, protected any file written after coalescing began or newer than a `120s` grace window (`DEFAULT_MIN_ORPHAN_AGE_SECS`), and serialized `V2Engine` CAS writers against local maintenance via `maintenance_lock` (`RwLock`).
- **Lossless Missing-Pack Auto-Repair**: Added `repair_missing_local_packs` in `huma-core` and wired it into both desktop startup auto-heal (`[auto-heal v2.1.3]`) and `ModeASyncEngine::push_pending`. If a pending outbox event ever references a missing local `.hpack` (e.g., affected by the `v2.1.1` startup race), Huma automatically reconstructs the valid `HPACK1` pack and any disaggregated `TurnBlob` chunks losslessly from SQLite `turns` + `snapshots` (or cleanly prunes unrecoverable zero-turn dangling rows), unblocking sync immediately with zero lost turns.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 同步稳定性修复与无损自愈

- **精准子目录 `rclone lsjson --fast-list`（拉取提速约 30 倍，彻底告别 90s 超时）**：修复 `RcloneObjectStore::list_prefix` 之前忽略目录前缀、误从远端根目录全量递归且未启用 `--fast-list` 的问题；改为直接定位最窄目标子目录（如 `v2/writers`、`v2/epochs`、`v2/packfiles`）并开启 `--fast-list`、还原完整对象路径、将尚未创建的目录（退出码 `3`）安全视为空列表，同时将列表查询超时放宽至 `180s`（`RCLONE_LIST_TIMEOUT`），Google Drive 同步拉取耗时从 `>90s` 超时降至 ~3 秒。
- **消除本地空间整理并发误删竞态（TOCTOU）**：修复 `coalesce_local_storage` 在与后台监听写入重叠时可能误删刚落盘的 `.hpack` / `.hchk` 文件的并发缺陷——删除孤儿文件前强制执行 SQLite 二次全量引用复核，为所有新近写入文件增加 `120s` 保护窗口（`DEFAULT_MIN_ORPHAN_AGE_SECS`）与启动时间戳兜底，并在 `V2Engine` 引入读写互斥锁（`maintenance_lock`）隔离实时写入与本地整理。
- **缺失对话包无损自动自愈**：新增 `repair_missing_local_packs` 并接入桌面端启动自检（`[auto-heal v2.1.3]`）与 `ModeASyncEngine::push_pending` 推送前置流程。若待同步队列中存在本地缺失的 `.hpack`（例如受 `v2.1.1` 启动并发影响导致的 `object not found` 报错），将自动从 SQLite 完整对话与快照中无损重建 `.hpack` 及大代码块分块（或安全清理无对话的悬空记录），零数据丢失自动解卡恢复同步。
<!-- /lang:zh-CN -->

## [v2.1.2] - 2026-12-04

<!-- lang:en -->
### Compact Menubar Popover & Monotonic Sync Coverage

- **36% Smaller Compact Popover (`368 × 468`) with Zero Right-Edge Clipping**: Compacted the macOS menubar dropdown popover from `448 × 596` down to a refined `368 × 468` footprint (`348 × 452` shell with `10pt` concave shoulder fillets and a `16pt` transparent shadow apron, matching `736 × 936` Retina `NSVisualEffectView` mask), enforced `box-sizing: border-box` and tight proportional spacing across all 6 rows, and right-aligned trailing heatmap month labels so the rightmost column and `Dec` label never clip.
- **Strictly Monotonic Cloud Sync Coverage**: Anchored the popover's primary **Sync Coverage** percentage exclusively to cloud-synced sessions (`cloudSyncedSessions / totalSessions`) instead of replacing it mid-upload with resetting per-run object counters (`0/remaining`), and refreshed `pendingUploadSessions` / `pendingUploadCommits` live after every committed upload wave so the percentage climbs smoothly without jumping back and forth.

### Sync Timeout Resilience & Faster Release CI/CD

- **Eliminate 90s Timeouts on Single-Packfile `rclone` Waves**: Routed single large objects (`>= 256 KiB`, such as solo `HPAK1` `text-*.hpak` waves) in `RcloneObjectStore::put_many` through staged `rclone copy` (`600s` timeout, `--drive-chunk-size 8M`, automatic rate-limit retries) and extended direct large `put()` timeouts to `600s`, preventing `rclone rcat timed out after 90s` failures over slower or proxied uplinks.
- **Parallelized Release Pipeline & Consolidated Platform Builders**: Parallelized `test` alongside all platform builds in `.github/workflows/release.yml` (gating `publish-release` on both), consolidated `huma-server` builds into the matching macOS and Linux desktop runners (cutting simultaneous macOS runners from 4 to 2 and reusing compiled workspace crates), shared `workspace-test` Rust caches across `ci.yml` and `release.yml`, and eliminated duplicate `v2` push CI triggers.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 紧凑菜单栏浮窗与单调递增同步率

- **占屏比缩小 36% 的紧凑浮窗（`368 × 468`）与零右侧裁切**：将 macOS 菜单栏下拉浮窗由 `448 × 596` 精简为更克制精致的 `368 × 468`（主壳体 `348 × 452`、`10pt` 柔和凹角、`16pt` 透明投影余量及 `736 × 936` Retina 原生磨砂遮罩），统一加固 `box-sizing: border-box` 并按比例压缩 6 行排布，同时对热力图末尾月份标签做右对齐防溢出处理，彻底消除右侧热力图列与 `12月` 贴边裁切。
- **单调递增的云端同步覆盖率（告别忽高忽低）**：主视觉大号 **同步覆盖率** 永久锁定「已上云会话 / 总会话」单一口径，不再在上传波次启动时被会反复清零的「当前轮次剩余对象进度」覆盖，并在每提交一波后实时刷新 SQLite 待传会话数与配额缓存，确保百分比只平滑上升不倒退跳变，同时在副标题、云端卡片与底栏清晰展示实时对象上传进度。

### 单大包超时修复与并行化 CI/CD 提速

- **修复单大包波次触发 `rclone rcat` 90 秒超时**：`RcloneObjectStore::put_many` 针对单个 `>= 256 KiB` 的大对象（如仅含单个 `HPAK1` `text-*.hpak` 的波次）不再降级到 `90s` 超时的 `rclone rcat`，而是统一走 `600s` 超时、`--drive-chunk-size 8M` 与 403 限流退避重试的 `rclone copy`，同时对大文件直写 `put()` 放宽至 `600s` 超时。
- **CI/CD 发版流水线并行加速与构建机合并**：移除构建任务对 `test` 的串行等待（改为由 `publish-release` 统一把关），将 `darwin-arm64/x64` 与 `linux-x64` 的 `huma-server` 合并至同平台桌面端构建机复用编译缓存（macOS 并发机从 4 台减半为 2 台），打通 `ci.yml` 与 `release.yml` 的 `workspace-test` 共享缓存并消除 `v2` 分支重复 CI 触发。
<!-- /lang:zh-CN -->

## [v2.1.1] - 2026-12-04

<!-- lang:en -->
### Native macOS Translucent Glass Popover

- **Real Behind-Window macOS Vibrancy & Concave Retina Mask**: Upgraded the macOS menubar popover from an opaque CSS dark backplate to native `NSVisualEffectView` (`BehindWindow`, `Popover`, `Active`) clipped with a 4×4 supersampled Retina concave-ear silhouette mask (`generate_concave_mask_png`) and automatic appearance synchronization (`set_popover_appearance`) so the panel harmonizes naturally with colored translucent macOS menu bars and wallpapers.
- **Clean Downward-Only Glass Shadow**: Replaced outer SVG drop-shadow filters with a masked downward-only shadow strictly below the top concave shoulders (`y >= shoulder + 2`) and punched out over the glass interior, completely eliminating dark smudging around the top ears while preserving crisp WCAG-compliant typography over light and dark backdrops.

### Cloud Sync Speed, Rate-Limit Resilience & Honest Progress

- **Purge Superseded & Dangling Outbox Dead Packs (`v2.1.1` Auto-Heal)**: Fixed `coalesce_local_storage` to prune zero-turn pending `head_advance` outbox rows referencing deleted snapshots, overwritten `pack_hash`es, or duplicate `(snapshot_hash, pack_hash)` rows and reclaim their orphaned `.hpack` files automatically on first launch (`~/.huma/v2/.coalesced-v211`), eliminating hundreds of megabytes of wasted legacy uploads with zero loss of conversation turns.
- **Google Drive 403 Rate-Limit Backoff & Proxy-Safe Wave Sizing**: Added bounded exponential retry (`2s → 5s → 10s`) on transient `StorageError::QuotaOrRateLimit` responses in `RcloneObjectStore` (reusing staged temp directories across retries while failing permanent auth errors immediately), tuned `rclone copy` with `--drive-pacer-min-sleep 100ms --drive-chunk-size 8M --retries 5 --retries-sleep 3s --low-level-retries 10` and a 600s batch timeout, and calibrated Plan C `HPAK1` waves to proxy-friendly `12 MiB` / `1024` objects.
- **Accurate Startup Backlog, 5s Catch-Up Push & Live Quota Refresh**: Seeded `pendingUploadCommits` and `pendingUploadSessions` from SQLite immediately on startup via fast SQL (`count_pending_outbox`), scheduled an automatic 5-second startup catch-up push when pending cloud backlog exists, invalidated `quota-cache.json` and emitted `quota:invalidated` on every completed or partial upload wave, and updated the Popover and Overview views so cloud sync coverage never falsely reports `100%` while uploads remain pending.

### Simplified Plain-Language Cloud Storage Controls

- **Zero-Jargon Storage Quota Drawer & Automatic Background Optimization**: Replaced the technical `Explicit Storage Maintenance (Compact & 7-Day GC)` controls (`.hwal`, `.hepoch`, `FastCDC`, `Dry-Run`, grace-day inputs) with automatic best-effort background storage consolidation (at most once per 24 hours, respecting the 7-day safety window) plus a clean **Storage Quota** drawer with a single **Optimize Now** button and human-readable storage breakdown.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### macOS 原生通透毛玻璃菜单栏下拉面板

- **真实窗口后方磨砂（`NSVisualEffectView`）与 Retina 凹角遮罩**：将 macOS 菜单栏下拉面板由高不透明 CSS 黑底升级为原生 `NSVisualEffectView`（`BehindWindow` + `Popover` 材质 + 4×4 超采样 Retina 凹角轮廓遮罩 `generate_concave_mask_png`），并与应用深浅主题联动（`set_popover_appearance`），让面板与彩色半透明 macOS 菜单栏及桌面壁纸自然融合。
- **零脏边向下投影与通透烟熏玻璃层**：用严格裁切在顶部凹角下方（`y >= shoulder + 2`）且镂空内部区域的独立柔和阴影层替代外溢的 SVG 滤镜，彻底消除顶部左右凹角周围的阴影晕染，同时在深浅背景下均保持高对比度清晰可读。

### 云端同步提速、403 限流自愈与真实进度展示

- **清理失效/被覆盖的僵尸出站大包（`v2.1.1` 启动自动清理）**：修复 `coalesce_local_storage` 遗漏已删除快照、已被覆盖 `pack_hash` 及重复 `(snapshot_hash, pack_hash)` 待上传出站事件的问题，并在升级至 `v2.1.1` 首次启动时自动触发一次性安全清理（`~/.huma/v2/.coalesced-v211`），无损清除旧版遗留的数百 MB 无效重复包并完整保留所有对话轮次。
- **Google Drive 403 限流指数退避重试与代理友好分波**：在 `RcloneObjectStore` 全操作加入针对瞬时 `QuotaOrRateLimit`（如共享 `client_id` 403 每分钟查询限流）的指数退避重试（`2s → 5s → 10s`，复用暂存目录不重打包、永久鉴权错误立即失败），优化 `rclone copy` 参数（`--drive-pacer-min-sleep 100ms --drive-chunk-size 8M --retries 5 --retries-sleep 3s --low-level-retries 10`）并将批上传超时提升至 `600s`，同时将 `HPAK1` 单波上限校准为对代理带宽更稳健的 `12 MiB` / `1024` 对象。
- **启动即时统计待传队列、5 秒自动续传与配额缓存自动刷新**：启动 `SyncService` 时通过轻量 SQL（`count_pending_outbox`）立即初始化 `pendingUploadCommits` 与 `pendingUploadSessions`，存在积压时 5 秒后自动启动续传而不再静默空等 3–5 分钟；每完成完整或部分上传波次立即失效 `quota-cache.json` 并推送 `quota:invalidated` 事件刷新用量；同步修复浮窗与总览页在仍有云端待传数据时误显示 `100% 已同步` 的问题。

### 极简化云端存储控制体验

- **移除晦涩底层维护术语并内置后台自动整理**：下线面向普通用户的 `显式存储维护（Compact / WAL / Epoch / FastCDC / Dry-Run / GC 宽限期）` 复杂表单，改为后台安全自动整理（每 24 小时最多执行一次，严格遵守 7 天安全宽限期）；远端抽屉精简为 **容量设置**，仅保留容量预设与通俗的 **一键整理空间** 按钮，并隐藏底层的 WAL / Epoch 零值明细。
<!-- /lang:zh-CN -->

## [v2.1.0] - 2026-12-04

<!-- lang:en -->
### Plan C Semantic Content & Packfile Storage Engine

- **`HPAK1` Append-Only Packfile Containers (100–200× Fewer Cloud Files)**: Replaced thousands of loose per-snapshot `.hpack` / `.hchk` cloud objects with dual-class `HPAK1` append-only packfiles — 4–8 MiB solid Zstd `Text` packs for session metadata, turns, and disaggregated text blobs plus 16–32 MiB byte-range-addressable `Mirror` packs for native binary mirrors (supporting whole-container and per-chunk `HUMAENC2` encryption) — reducing typical cloud upload file counts by 100–200× and accelerating Google Drive / `rclone` / S3 / R2 / OSS / WebDAV sync dramatically.
- **HTTP `Range` Lazy Hydration Across All 6 Storage Backends**: Implemented true zero-full-download byte-range reads (`ObjectStore::get_range`) across S3, Cloudflare R2, OSS, WebDAV, Google Drive REST API v3, `rclone` (`rclone cat --offset --count`), and local folders so on-demand hydration fetches only exact requested `Mirror` chunks without downloading entire packfiles, while automatically preserving seamless backward compatibility with legacy `v2.0.x` loose objects.
- **Semantic Turn Content Blob Disaggregation (`>= 4 KiB`) & Global Deduplication**: Automatically extracts large conversation turn payloads (`>= 4 KiB`, such as embedded tool outputs, stack traces, and file dumps) into globally deduplicated content-addressed `TurnBlob` chunks (`<<HUMA_BLOB:...>>` wire tokens) while keeping full rehydrated text locally in SQLite and FTS5 for instant search.
- **LSM L0 → L1 Packfile Compaction, 7-Day GC & Packfile Quota Breakdown**: Extended explicit remote **Compact** to merge small L0 `Text` packfiles into consolidated L1 packfiles (`v2/packfiles/l1/`) and extended 7-day grace-period **GC** to reclaim unreferenced packfiles safely, surfaced alongside live `packfilesBytes` / `packfileCount` metrics in remote storage quota reports.
- **Zero-Noop Ingest Fix, One-Click Local Storage Optimization & First-Boot Auto-Heal**: Fixed unchanged session polling to short-circuit before creating `.hpack` / `snapshots` / `outbox_events` rows (permanently eliminating phantom repeated Auto snapshots), added lossless **Optimize Local Storage** (`compact_local_storage`) with Dry-Run Preview in `Settings › General` (zero conversation turns or checkpoints ever removed), and added a safe one-time first-boot auto-heal (`~/.huma/v2/.coalesced-v210`) that automatically cleans existing `v2.0.x` databases before their first `HPAK1` cloud push.

### Notch-Style Menubar Popover Redesign

- **Seamless Concave-Flared Menu Bar Docking & Pin Toggle**: Redesigned the macOS Menu Bar Popover (`448 × 596`, transparent glass) with precision concave top shoulder curves docked flush (`gap = 0`) against the bottom edge of the macOS menu bar, plus an interactive **Pin** button (`set_popover_pinned`) that keeps the popover open across focus changes while tray-click and collapse controls continue to dismiss it cleanly.
- **Per-Agent Filter Pills, Frosted Status Cards, 24-Day Bar Chart & 6-Month Activity Heatmap**: Added live per-agent filter pills, a dual-column hero sync coverage & frosted cloud remote status card, a 24-day monochrome vertical activity histogram, and an interactive 7 × 26 rounded-square activity heatmap (`Daily / Weekly / Cumulative`) powered by sub-10ms live SQLite aggregation (`get_activity_heatmap`).

### Overview & Quota Polish

- **Overflow-Safe Overview & Popover Cloud Quota Cards**: Rebalanced the Overview hero bento grid and enforced truncation guards on quota subtitles and concise provider pills so multi-terabyte Google Drive (`32.99 TB`) and R2 capacities never clip or wrap awkwardly.
- **Semantic Contextual Activity Delta Captions**: Replaced bare numeric activity deltas with clear localized comparison captions (`-4 vs yesterday`, `+2 vs last week`, `Same as yesterday`) and exact comparison tooltips.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### Plan C 语义内容分块与 Packfile 大包存储引擎

- **`HPAK1` 追加写 Packfile 大包容器（云端文件数骤降 100–200×）**：以双类型 `HPAK1` 追加写大包容器取代成千上万个零散 `.hpack` / `.hchk` 云端对象——4–8 MiB 整包 Zstd 固实压缩的 `Text` 大包用于会话元数据、轮次与拆离文本块，16–32 MiB 支持字节范围寻址的 `Mirror` 大包用于原生二进制镜像（完整支持整包与逐块 `HUMAENC2` 端到端加密）——将云端上传文件数量压缩 100–200 倍，大幅提升 Google Drive、`rclone`、S3、Cloudflare R2、OSS 与 WebDAV 同步速度。
- **全 6 大存储后端 HTTP `Range` 字节范围按需懒加载**：在 S3、Cloudflare R2、OSS、WebDAV、Google Drive REST API v3、`rclone`（`rclone cat --offset --count`）及本地目录存储全面实现真字节范围读取（`ObjectStore::get_range`），按需懒加载仅精准拉取所需 `Mirror` 块区间而无需下载整份大包，同时 100% 向后兼容 `v2.0.x` 旧版零散对象。
- **语义级 Turn 长正文自动拆离（`>= 4 KiB`）与全局去重**：自动将单轮超过 `4 KiB` 的大段工具输出、日志堆栈与代码转储拆离为全局内容寻址去重的 `TurnBlob` 块（传输层使用 `<<HUMA_BLOB:...>>` 令牌），本地 SQLite 与 FTS5 仍完整保留还原正文以维持毫秒级全文检索。
- **LSM L0 → L1 大包压缩、7 天宽限期 GC 与大包配额明细**：远端 **压缩（Compact）** 支持将多个小型 L0 `Text` 大包合并为紧致 L1 大包（`v2/packfiles/l1/`），7 天宽限期 **垃圾回收（GC）** 自动安全回收无引用旧大包；云端存储配额面板同步展示大包容器数量与体积（`packfileCount` / `packfilesBytes`）。
- **零空转摄取修复、一键本地冗余快照整理与首次启动无损自愈**：修复会话内容无变更时仍重复生成空 `Auto` 快照与出站事件的问题；在「设置 › 常规」新增支持预览的 **本地冗余快照整理**（`compact_local_storage`，严格保证零对话轮次与零检查点丢失）；并在升级至 `v2.1.0` 首次启动时执行一次性安全自愈（由 `~/.huma/v2/.coalesced-v210` 标记保护），在首次 `HPAK1` 大包上传前自动清理旧版冗余快照与过期出站事件。

### 灵动岛风格菜单栏下拉浮窗重塑

- **贴合菜单栏的凹角双耳无缝停靠与固定（Pin）开关**：重构 macOS 菜单栏下拉浮窗（`448 × 596`，通透磨砂玻璃质感），采用零缝隙（`gap = 0`）顶部凹角双耳曲线直接与 macOS 菜单栏底边无缝融合；新增 **固定（Pin）** 开关（`set_popover_pinned`），开启后失焦不会自动收起，再次点击托盘图标或收起按钮仍可随时关闭。
- **按 Agent 切换胶囊、磨砂状态双栏、24 天柱状图与 6 个月活跃热力图**：新增按 AI 工具即时筛选胶囊、同步覆盖率与云端远端磨砂状态双栏卡片、24 天单色竖向活跃柱状图，以及由亚 10ms 实时 SQLite 聚合驱动（`get_activity_heatmap`）的 7 × 26 圆角方块活跃热力图（支持 **每天 / 每周 / 累计** 三态切换）。

### 概览与云端配额体验打磨

- **零截断的概览与浮窗云端配额卡片**：重新平衡概览页顶部便当网格比例并加固副标题与精炼服务商胶囊的溢出保护，彻底解决 Google Drive `32.99 TB` 等超大容量显示截断与换行挤压问题。
- **语义化活跃度环比文案**：为趋势图图例补充清晰直观的本地化对比说明（`较昨日 -4`、`较上周 +2`、`较昨日持平`）与完整周期对比悬浮提示。
<!-- /lang:zh-CN -->

## [v2.0.1] - 2026-12-04

<!-- lang:en -->
### Performance & Sync Reliability

- **Batch `rclone copy` Uploads & Wave-by-Wave Durable Checkpointing**: Replaced per-object `rclone rcat` subprocess loops with staged batch `rclone copy` (`put_many`) transfers and bounded durable upload waves committed to SQLite after every wave, dramatically speeding up Google Drive / `rclone` backups while ensuring interrupted syncs resume cleanly from the next uncommitted wave without re-uploading.
- **Per-Remote Single-Flight Sync Lock & Real-Time Upload Progress**: Added an RAII per-remote single-flight guard (`RemoteSyncGuard`) shared across background auto-sync and manual **Sync Now** triggers so concurrent clicks on the same remote immediately return `alreadyInProgress` instead of spawning competing upload storms; wired live wave/object/byte progress (`uploadProgress` / `activeRemote`) into both the sidebar upload card and remote cards.
- **Instant Zero-Reload Remote Quota Cache**: Added a persistent 10-minute backend quota cache (`~/.huma/v2/quota-cache.json`) paired with instant frontend caching so switching tabs never triggers redundant `rclone` or network quota probes, automatically invalidating after sync, compaction, garbage collection, or remote configuration edits while preserving manual **Refresh** (`forceRefresh`).

### Visual & UX Fixes

- **Guaranteed White-Bg / Black-Huma macOS Dock Icon & Theme-Adaptive In-App Logo**: Applied an immediate runtime macOS Dock tile override (`NSApplication::setApplicationIconImage`) on launch plus a one-time `v2:` LaunchServices + `com.apple.dock.iconcache` cache bust so upgraded macOS installations drop stale dark `v0.3.x` Dock icons immediately, while restoring crisp Light/Dark theme-adaptive in-app logo contrast.
- **Responsive Manual Sync & Clean Human-Readable Error Reporting**: Eliminated silent/stalled **Sync Now** feedback with instant sync state transitions, non-blocking progress feedback, and concise human-readable error extraction from verbose `rclone` diagnostics for both toasts and inline remote error cards.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 性能与同步可靠性

- **批量 `rclone copy` 上传与逐波持久化检查点**：将逐对象启动 `rclone rcat` 子进程的上传方式升级为本地暂存 + 批量 `rclone copy`（`put_many`）分波传输，每完成一波即刻向 SQLite 提交持久化检查点，大幅提升 Google Drive / `rclone` 备份速度，并在网络中断后从下一未提交波次无损断点续传、零重复上传。
- **单远端防并发单飞锁与实时上传进度**：新增跨后台自动同步与手动 **立即同步** 共享的 RAII 单远端单飞锁（`RemoteSyncGuard`），同一远端正在同步时再次点击会立即返回 `alreadyInProgress` 而不再触发并发 `rclone` 风暴；同时将按波次、对象数与字节数实时更新的 `uploadProgress` / `activeRemote` 贯通至侧边栏上传状态卡片与云端存储卡片。
- **零重载远端存储配额持久化缓存**：新增 10 分钟持久化的后端配额缓存（`~/.huma/v2/quota-cache.json`）并与前端瞬时缓存联动，切换页面时实现 0 ms 展示且不再重复发起 `rclone` 或网络探测；在同步、压缩、垃圾回收与远端配置变更后自动失效，同时支持手动点击强制刷新（`forceRefresh`）。

### 视觉与交互修复

- **macOS 白底黑鸟 Dock 图标强制生效与主题自适应应用内标识**：应用启动时在主线程即时调用 `NSApplication::setApplicationIconImage` 覆盖运行中的 macOS Dock 图标，并配合一次性 `v2:` LaunchServices 与 `com.apple.dock.iconcache` 缓存清理，彻底告别旧版深色 Dock 残留图标；同时应用内标识恢复浅色 / 深色主题高对比度自适应显示。
- **即时响应的手动同步与清晰可读的错误提示**：修复点击 **立即同步** 无响应或报错被静默吞掉的问题，提供即时状态反馈与精炼易读的 `rclone` 真实错误摘要，准确呈现在弹窗通知与远端卡片内联错误区域。
<!-- /lang:zh-CN -->

## [v2.0.0] - 2026-12-03

<!-- lang:en -->
### Features

- **Pure-Rust In-Process Desktop Engine & Seamless `v0.3.4 -> v2.0.0` Auto-Update**: Replaced all external `huma` CLI, `git`, `wrangler`, and `rclone` subprocess dependencies with a single native pure-Rust engine (`huma-core`, `huma-storage`, `huma-adapters`) running directly inside Huma Desktop alongside an in-process Tokio tray sync service with TCC-safe `notify` filesystem watching, `eco / balanced / fast` pacing, and seamless in-app GUI auto-updating from `v0.3.4` (`schemaVersion: 1` manifest compatibility preserved).
- **Multi-Head Fork-First DAG & Explicit Synthesize**: Eliminated multi-device sync conflicts via deterministic `SessionHead` forks (`device_id:harness:branch`), an interactive Desktop branch tree switcher, explicit non-destructive **Synthesize** merging, deterministic UUIDv5 anti-overwrite native restores across machines, and single-file multi-head JSONL tree restoration for Pi-family sessions.
- **SQLite WAL + Trigram FTS5, FastCDC Chunking & On-Demand Lazy Hydration**: Upgraded local session indexing to bundled SQLite WAL with Trigram FTS5 for sub-millisecond session listing and instant English/CJK full-text search; paired with FastCDC content-addressed chunking (`HPACK1` / `HWAL1`) delivering >92% cloud transfer savings on incremental `.db` / native binary mirrors and one-click On-Demand Lazy Hydration for remote artifacts.
- **Pure-Rust Mode A Multi-Cloud Storage, Per-Writer Partitioned WAL & Explicit Compact/GC**: Implemented zero-binary native Rust object stores for `s3://`, `cf-r2://`, `oss://`, `webdav://`, `gdrive://` (Google Drive REST API v3 with loopback PKCE OAuth and live 30 TB / Unlimited quota probing), `local://`, and optional `rclone://`, backed by conflict-free Per-Writer Partitioned WAL logs (`wal/<device_id>/`) plus explicit remote **Compact** and 7-day grace-period **Garbage Collection**.
- **33/33 Pure-Rust AI Coding Harness Adapters**: Ported all 33 AI coding tool adapters (Antigravity, Antigravity CLI, Claude Code, Claude Desktop, Codex CLI, Gemini CLI, OpenCode, Cursor, Kimi CLI, Pi, Pi Desktop, Oh My Pi, ZCode, WorkBuddy, WorkBuddy AI, CodeBuddy, Cline, Droid, Grok Build, Qoder, Qoder CN, DeepSeek Harness, Hermes Agent, Devin CLI, MiniMax Code, StepCode, Raft, Cindy, CatPaw, LiveAgent, Alma, OpenMausBot, and Dim) to pure Rust with permanent, pure-lexical zero-syscall macOS TCC protection across `~/Desktop`, `~/Documents`, `~/Downloads`, and `~/Library/Mobile Documents`.
- **Self-Hosted Single-Binary Enterprise `huma-server` (Mode B)**: Shipped standalone cross-platform `huma-server` binaries (`linux-x64`, `linux-arm64`, `darwin-arm64`, `darwin-x64`) offering SQLite and PostgreSQL MVCC catalog storage, SigV4 presigned direct object transfer (zero data-plane proxying), project-scoped RBAC with strict grant revocation checks, enterprise KMS key rotation and offboarding revocation, real-time Server-Sent Events (SSE) push sync, server-side Enterprise KMS search, and an immutable cryptographic audit hash chain.
- **Non-Destructive `v1 -> v2` Migration Wizard & Git Layout Export**: Added a guided Desktop migration wizard that imports legacy `~/.huma/repo/` v1 Git repositories directly into `~/.huma/v2/index.db` + CAS without requiring `git` or deleting `~/.huma/repo/`, alongside one-click **Export Git Layout** for portable Markdown/JSON archives.

### Security & Encryption

- **Layered DLP & `HUMAENC2` Dual-Tier Encryption**: Added built-in multi-layer Data Loss Prevention (Aho-Corasick + regex + Shannon entropy redaction with persistent DLP audit log and policy stripping for sensitive binary mirrors) and `HUMAENC2` authenticated encryption supporting both **Zero-Knowledge E2EE** (Argon2id + X25519/AES-256-GCM with cross-device passphrase vault sync and zero plaintext search leakage) and **Enterprise KMS** envelope encryption.

### Visual & Storage Fixes

- **Locked High-Contrast Huma Brand Mark & macOS Icon Cache Auto-Refresh**: Locked the Huma application logo to a crisp white-background / black-Huma mark across both Light and Dark modes, and added fingerprint-gated macOS LaunchServices (`lsregister`) and Dock/Finder icon cache auto-refresh on upgrade.
- **Live Google Drive Quota Probing (30 TB / Unlimited)**: Fixed Google Drive storage quota reporting to probe actual Drive `about.storageQuota` (and `rclone about` when using `rclone://huma-gdrive`), accurately displaying 30 TB / paid Workspace / Unlimited plans instead of falling back to the 15 GB free-tier default.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 新功能

- **纯 Rust 进程内桌面引擎与 `v0.3.4 -> v2.0.0` 无缝自动更新**：彻底移除对外部 `huma` CLI、`git`、`wrangler` 与 `rclone` 子进程的强依赖，将全部核心引擎（`huma-core`、`huma-storage`、`huma-adapters`）与进程内 Tokio 托盘后台同步服务直接内嵌至 Huma Desktop；配备 TCC 安全的 `notify` 文件系统监听与 `eco / balanced / fast` 资源节流调度，并完整保留 `schemaVersion: 1` 更新清单格式，支持从 `v0.3.4` 一键平滑自动升级至 `v2.0.0`。
- **多头分叉优先 DAG 与显式 Synthesize 合并**：引入基于 `device_id:harness:branch` 的确定性 `SessionHead` 多头分叉模型，彻底消除多设备并发同步冲突；桌面端新增分支树切换器与显式无损 **Synthesize** 合并，支持跨机 UUIDv5 防覆盖原生会话恢复以及 Pi 系列单文件多头 JSONL 树状恢复。
- **SQLite WAL + Trigram FTS5 全文检索、FastCDC 内容寻址分块与按需懒加载**：本地索引全面升级为内置 SQLite WAL + Trigram FTS5，实现亚毫秒级会话列表与中英文高速全文搜索；搭配 FastCDC 内容寻址分块（`HPACK1` / `HWAL1`）对增量 `.db` 与原生二进制镜像实现超过 92% 的云端传输节省，并提供远端产物一键 **按需懒加载（Lazy Hydration）**。
- **纯 Rust Mode A 多云存储、按写入端分片 WAL 与显式 Compact / 7 天 GC**：内置零外部二进制依赖的纯 Rust 对象存储后端，全面覆盖 `s3://`、`cf-r2://`、`oss://`、`webdav://`、`gdrive://`（Google Drive REST API v3，支持本地回环 PKCE OAuth 与真实 30 TB / 无上限配额探测）、`local://` 及可选 `rclone://`；采用无冲突的按设备分片 WAL 日志（`wal/<device_id>/`）并提供显式远端 **压缩（Compact）** 与 7 天宽限期 **垃圾回收（GC）**。
- **33/33 纯 Rust AI 编程工具适配器全覆盖**：将全部 33 款主流 AI 编程工具适配器（Antigravity、Antigravity CLI、Claude Code、Claude Desktop、Codex CLI、Gemini CLI、OpenCode、Cursor、Kimi CLI、Pi、Pi Desktop、Oh My Pi、ZCode、WorkBuddy、WorkBuddy AI、CodeBuddy、Cline、Droid、Grok Build、Qoder、Qoder CN、DeepSeek Harness、Hermes Agent、Devin CLI、MiniMax Code、StepCode、Raft、Cindy、CatPaw、LiveAgent、Alma、OpenMausBot 与 Dim）全量重写为纯 Rust，并在全部路径解析入口强制实施零系统调用的永久 macOS TCC 词法防护（绝不触碰 `~/Desktop`、`~/Documents`、`~/Downloads` 与 `~/Library/Mobile Documents`）。
- **自托管单二进制企业级同步服务 `huma-server`（Mode B）**：随版本发布全平台单二进制 `huma-server`（`linux-x64`、`linux-arm64`、`darwin-arm64`、`darwin-x64`），支持 SQLite / PostgreSQL MVCC 元数据目录、SigV4 预签名对象直传（数据面零中转）、项目级 RBAC 与撤销权限拦截、企业 KMS 密钥轮换与员工离职吊销、SSE 实时推送同步、企业 KMS 全局搜索以及防篡改加密审计哈希链。
- **无损 `v1 -> v2` 迁移向导与 Git 目录布局导出**：内置可视化桌面迁移向导，无需 `git` 即可将旧版 `~/.huma/repo/` 仓库无损导入 `~/.huma/v2/index.db` 与 CAS 存储（默认完整保留原 v1 目录），同时提供一键 **导出 Git 布局** 生成便携的 Markdown / JSON 归档。

### 安全与加密

- **分层 DLP 防泄漏与 `HUMAENC2` 双轨加密体系**：内置多层敏感信息防泄漏引擎（Aho-Corasick + 正则 + 香农熵检测，含持久化 DLP 审计日志及敏感二进制镜像策略剥离），并升级至 `HUMAENC2` 认证加密信封，同时支持 **零知识端到端加密（Zero-Knowledge E2EE）**（Argon2id + X25519 / AES-256-GCM，支持跨设备口令同步且绝不向服务端泄露检索明文）与 **企业托管 KMS** 信封加密。

### 视觉与存储修复

- **锁定白底黑鸟高对比度 Huma 图标与 macOS 图标缓存自动刷新**：将应用内外 Huma 标识统一锁定为浅色与深色模式下均清晰锐利的白底黑鸟形态，并新增基于图标指纹的 macOS LaunchServices（`lsregister`）与 Dock / 访达图标缓存升级自动刷新机制。
- **Google Drive 真实存储配额实时探测（30 TB / 无上限）**：修复 Google Drive 存储空间展示，改为实时探测 Drive `about.storageQuota`（及 `rclone://huma-gdrive` 下的 `rclone about`），准确显示 30 TB、企业付费 Workspace 与无上限配额方案，不再错误回退至 15 GB 免费版默认值。
<!-- /lang:zh-CN -->

## [v0.3.4] - 2026-12-03

<!-- lang:en -->
### Features

- **1-Click Zero-Form Google Drive OAuth & Symmetrical 3×2 Brand-Colored Storage Grid**: Simplified `huma remote mount-gdrive` and the Huma Desktop Google Drive modal into a single-click browser sign-in powered by `rclone` (`rclone://huma-gdrive/...`, including proper `root_folder_id=appDataFolder` alignment for `--app-data` vaults) requiring zero Google Cloud Client ID or Secret, while keeping custom native PKCE OAuth and manual token configuration cleanly tucked inside a collapsed **Advanced** disclosure. Redesigned **Upload Destinations** into a symmetrical 3×2 bento grid with authentic brand-colored SVG icons across all 6 storage providers (unifying **Cloudflare R2** into one card with an internal Browser OAuth / API Key toggle, alongside **Google Drive**, **S3 / MinIO / OSS**, **WebDAV / NAS**, **Local Folder**, and **rclone**) and removed Git repository cloud upload remotes (while continuing to list and remove any legacy entries gracefully).
- **Low-Impact Paced Background Scanning & Uploading (`Eco / Balanced / Fast` Resource Profiles)**: Added a persisted `resourceProfile` preference (`Settings › General` and `huma config profile eco|balanced|fast`, defaulting to `balanced`) that runs background sync at low OS QoS priority (macOS `taskpolicy` efficiency-core scheduling + throttled disk I/O, Linux `renice` + `ionice`, Windows `BELOW_NORMAL_PRIORITY_CLASS`) with staggered startup delays, round-robin harness pacing, bounded active-user deferral while you are typing or clicking, cooperative inter-item yields, and paced background upload waves.
- **Complete CLI & Desktop Uninstall (`huma uninstall`, `scripts/uninstall.sh`, and Desktop Self-Uninstall)**: Added safe, allowlisted uninstallation across three entry points: `huma uninstall [--cli-only | --desktop-only] [--purge] [--dry-run] [--yes] [--json]`, standalone POSIX `scripts/uninstall.sh` (published alongside every GitHub Release), and a confirmation modal in `Settings › General` that stops the daemon, disables autostart, unregisters `Huma.app` via `lsregister`, cleans Desktop caches and optional CLI binaries via a detached injection-free cleanup helper, and preserves `~/.huma/` by default unless `--purge` / delete local data is explicitly chosen.

### Improvements

- **90× Faster Metadata-Only `listSessions`, Sub-20ms Pure-Rust Native Repo Reader & Progressive Desktop UI**: Refactored `HumaRepository.listSessions()` to count turns, artifacts, and merges directly from directory entries and peek only the single newest turn timestamp (with numeric sequence comparison past 9,999 turns); added pure-Rust `list_sessions_repo_fast_sync` and `get_status_repo_fast_sync` IPC fast paths (zero Node/Bun subprocesses, direct `.git/HEAD` resolution and lightweight `list_projects_sync` counting); and updated Huma Desktop and the Menu Bar Popover to paint cached local sessions immediately without blocking on slow live harness probes.
- **Compact Overview Connected Agents Card & Pixel-Exact macOS Traffic Light Alignment**: Condensed the Overview Connected Agents bento card to display the top 6 most active agents with a clean collapsible toggle for additional agents, and calibrated `trafficLightPosition.y = 20` in `tauri.conf.json` for pixel-exact vertical centering alongside the frameless sidebar header.

### Bug Fixes & Security

- **Permanent macOS TCC Protection (Zero `Documents` Popup on Startup or Reinstall)**: Added pure-lexical, zero-syscall `isMacOsTccProtectedPath` guards in `resolveProjectIdentity` (`@huma/core`), `repository.ts`, `adapters/src/sync.ts`, and all 10 adapter `canonicalizePath` call sites so Huma never runs `existsSync`, `realpathSync`, or `git -C` inside `~/Desktop`, `~/Documents`, `~/Downloads`, or `~/Library/Mobile Documents` (including `/System/Volumes/Data` and case/symlink variants), permanently eliminating surprise macOS `Documents` permission prompts on launch and reinstall.
- **Hardened Uninstall & OAuth Readiness Guards**: Enforced strict refusal of `/`, `$HOME`, ancestors of `$HOME`, `/Applications`, macOS TCC folders, symlinks, and non-`huma` binaries across CLI, shell, and Rust self-uninstall paths with positional-argument-only detached helpers (zero shell interpolation), added compile-time `option_env!("HUMA_DEFAULT_GDRIVE_CLIENT_ID")` fallback in `check_tool_availability`, fixed `rclone://huma-gdrive/...` edit URL parsing, and preserved continuation wave targets across overlapping daemon cycles.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 新功能

- **一键零表单 Google Drive OAuth 登录与 3×2 对称彩色存储目标网格**：将 `huma remote mount-gdrive` 与 Huma Desktop 的 Google Drive 挂载弹窗精简为基于 `rclone` 的一键浏览器授权流程（`rclone://huma-gdrive/...`，并在 `--app-data` 模式下严格对齐 `root_folder_id=appDataFolder`），无需填写任何 Google Cloud Client ID 或 Secret；自定义原生 PKCE OAuth 与手动令牌则收纳于折叠的「高级选项」中。将 **云端存储目标** 重构为对称的 3×2 便当卡片网格，全部 6 款存储提供方均配备官方品牌彩色矢量图标（将 **Cloudflare R2** 合并为单张卡片并内置浏览器 OAuth / API Key 切换，并列展示 **Google Drive**、**S3 / MinIO / OSS**、**WebDAV / NAS**、**本地文件夹** 与 **rclone**），同时移除 Git 仓库云端上传目标（保留已有历史条目的展示与安全移除能力）。
- **低占用的节流后台扫描与分波上传（节能 / 均衡 / 快速 性能模式）**：新增可持久化的 `resourceProfile` 性能模式配置（「设置 › 常规」与 `huma config profile eco|balanced|fast`，默认 `balanced`），结合操作系统低优先级调度（macOS `taskpolicy` 能效核与磁盘 I/O 限流、Linux `renice` + `ionice`、Windows `BELOW_NORMAL_PRIORITY_CLASS`）、启动错峰延迟、多 Agent 轮询分片、用户活跃操作退让、条目间协作让步与分波上传节流，显著降低后台同步对日常编码的影响。
- **全套 CLI 与桌面端安全卸载（`huma uninstall`、`scripts/uninstall.sh` 与桌面端自卸载）**：在三大入口提供统一的白名单安全卸载体验：`huma uninstall [--cli-only | --desktop-only] [--purge] [--dry-run] [--yes] [--json]`、随每个 GitHub Release 发布的独立 POSIX 脚本 `scripts/uninstall.sh`，以及「设置 › 常规」中的可视化卸载确认弹窗；卸载时自动停止守护进程、取消开机自启、通过 `lsregister` 注销 `Huma.app`、使用无 Shell 注入的独立后台清理助手移除应用与缓存及可选 CLI，并默认保留 `~/.huma/` 本地会话仓库与凭据（仅在显式勾选删除数据或传入 `--purge` 时清理）。

### 改进与优化

- **90 倍提速的纯元数据 `listSessions`、亚 20ms 纯 Rust 仓库直读与桌面端渐进无阻塞加载**：重构 `HumaRepository.listSessions()` 仅扫描目录项统计轮次、产物与合并数，并仅读取最新单条轮次时间戳（支持超过 9,999 轮的数值前缀排序）；在 Tauri 后端新增零子进程纯 Rust 直读路径 `list_sessions_repo_fast_sync` 与 `get_status_repo_fast_sync`（直接解析 `.git/HEAD` 并通过轻量 `list_projects_sync` 计数）；桌面主窗口与菜单栏下拉浮窗首屏立即渲染本地已追踪会话，不再被慢速实时 Agent 探测阻塞。
- **紧凑版概览已连接 Agent 卡片与 macOS 交通灯像素级居中对齐**：将概览页已连接 Agent 卡片优化为默认展示最活跃的前 6 款工具并提供其余工具折叠展开开关；在 `tauri.conf.json` 中校准 `trafficLightPosition.y = 20`，令无边框侧栏顶部的 macOS 交通灯实现像素级垂直居中。

### 问题修复与安全增强

- **永久性 macOS TCC 目录防护（彻底消除启动或重装时的「文稿」权限弹窗）**：在 `@huma/core` 的 `resolveProjectIdentity`、`repository.ts`、`adapters/src/sync.ts` 及全部 10 处适配器 `canonicalizePath` 入口前置纯词法、零系统调用的 `isMacOsTccProtectedPath` 防护，确保 Huma 绝不对 `~/Desktop`、`~/Documents`、`~/Downloads` 与 `~/Library/Mobile Documents`（含 `/System/Volumes/Data` 及大小写变体）发起 `existsSync`、`realpathSync` 或 `git -C` 调用，永久根治启动与重装时的系统弹窗。
- **卸载路径安全护栏与 OAuth 状态校验加固**：在 CLI、POSIX 卸载脚本与 Rust 自卸载路径中统一强制拦截 `/`、`$HOME` 及祖先目录、`/Applications`、macOS TCC 文件夹、符号链接与非 `huma` 二进制，独立清理脚本严格通过位置参数传递目标（零 Shell 插值）；为 `check_tool_availability` 补充编译期 `option_env!("HUMA_DEFAULT_GDRIVE_CLIENT_ID")` 回退；修复编辑 `rclone://huma-gdrive/...` 远端时的目录解析；确保守护进程重叠周期中分波续扫目标不丢失。
<!-- /lang:zh-CN -->

## [v0.3.3] - 2026-12-03

<!-- lang:en -->
### Features

- **Native Google Drive (`gdrive://`) Remote & PKCE Browser OAuth**: Added a first-class, zero-binary Google Drive REST API v3 storage backend supporting visible My Drive folders (`gdrive://HumaSync`), explicit folder IDs (`gdrive://folder/<id>`), and hidden `gdrive://appDataFolder` vaults. Includes a loopback (`127.0.0.1:0`) OAuth 2.0 PKCE `S256` browser mount flow (`huma remote mount-gdrive` and Huma Desktop guided wizard with Google Cloud OAuth Desktop JSON paste helper), automatic 401 token refresh with single-flight mutex and atomic `0600` credential persistence, resumable `>5 MiB` chunked uploads with HTTP `308` `Range` tracking, client-side AES-256-GCM encryption + parallel lossless compression + incremental Git bundles, Google Drive 15 GB free-tier quota accounting (`--preset gdrive-free` with `14 GB` safe cap), and crash-safe 3-stage storage rotation.
- **Menu Bar Dropdown Popover (`Alabaster Editorial Bento` & `Matte Obsidian Bento`)**: Added a compact, instant-launch System Tray / Menu Bar popover window featuring real-data Day/Week activity curves (with previous-period comparison and dashed forecast), a circular cloud quota donut ring (supporting Cloudflare R2 10 GB and Google Drive 15 GB free tiers), a live idle-aware daemon status card with quick Sync/Pause/Resume controls, a subtle isometric wireframe illustration, and seamless one-click handoff into the full Huma Desktop window.
- **Magpie-Style Top-Level `Agents` View with Core/Daemon Opt-In Enforcement**: Promoted agent management to a dedicated top-level **Agents** sidebar view displaying clean `Connected / Not connected` switches for every detected AI coding tool. Disabling an agent is now enforced end-to-end across `@huma/core`, CLI ingest/commit/sync, and the background `huma daemon` tick loop so disconnected agents are strictly skipped.

### Improvements

- **Full Desktop GUI Alabaster / Obsidian Editorial Bento Redesign**: Redesigned Overview, Agents, Sessions, Git Commit History, Upload Destinations, Onboarding, and Settings around a calm editorial bento card architecture with calibrated Light (`Alabaster`) and Dark (`Matte Obsidian`) surface hierarchies, a frameless full-height left/right split layout with vertically centered macOS traffic lights and zero horizontal topbar chrome, a minimalist single-icon top-right Sync action (moving Appearance and Language switches cleanly to `Settings › General`), tighter typographic rhythm, and unified status/quota pills.
- **Authentic Official Bare Agent Icons & macOS Dock Icon Cache Refresh**: Replaced boxed placeholder agent badges with authentic, bare, crisp official brand icons (MIT-licensed from `yetone/magpie` and `lobehub/icons`), paired with a theme-adaptive internal Huma mark that cleanly adapts between light and dark surfaces. Added macOS LaunchServices (`lsregister`) and Dock icon cache refresh in `install-desktop.sh` so the high-contrast white-background / black-Huma external app icon updates immediately on upgrade.

### Security

- **Google Drive OAuth, Transport & Cross-Platform Hardening**: Replaced `cmd /c start` on Windows with `rundll32 url.dll,FileProtocolHandler` after strict `http(s)://` URL validation so `&` query separators in Google OAuth URLs can never be interpreted by `cmd.exe`; added `Cache-Control: no-store`, `Referrer-Policy: no-referrer`, `X-Content-Type-Options: nosniff`, and strict CSP headers plus unref'd keep-alive socket cleanup on the local OAuth callback server; enforced Path B advisory locking (`supportsConditionalWrite = false`) and paginated `nextPageToken` duplicate deletion in `GoogleDriveObjectStore`; cleared stale `accessToken` / `clientSecret` / `refreshToken` entries across CLI, storage manager, and Rust IPC whenever `refreshToken` or `clientId` changes; and tightened `folder/<id>` validation to ASCII `[a-zA-Z0-9._-]`.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 新功能

- **原生 Google Drive（`gdrive://`）云端存储与 PKCE 浏览器 OAuth 一键挂载**：新增零外部二进制依赖的 Google Drive REST API v3 原生存储后端，全面支持可见的我的云端硬盘目录（`gdrive://HumaSync`）、指定目录 ID（`gdrive://folder/<id>`）以及隐藏应用空间（`gdrive://appDataFolder`）。内置本地回环（`127.0.0.1:0`）OAuth 2.0 PKCE `S256` 浏览器授权流程（支持 `huma remote mount-gdrive` 与桌面端可视化向导及 Google Cloud OAuth JSON 一键粘贴解析）、带单飞互斥锁的 401 自动令牌刷新与 `0600` 原子凭据回写、支持 HTTP `308` `Range` 断点续传的 `>5 MiB` 分片上传、客户端 AES-256-GCM 端到端加密 + 并行无损压缩 + 增量 Git Bundle、Google Drive 15 GB 免费额度计量（`--preset gdrive-free` 默认 `14 GB` 安全上限），以及崩溃安全三阶段存储轮转。
- **菜单栏下拉浮窗（Alabaster 浅色编辑便当 / Matte Obsidian 哑光黑曜石便当）**：新增点击系统托盘/菜单栏即时展开的精致下拉浮窗，集成本地真实数据的日/周活跃趋势曲线（含上周期对比与虚线预测）、圆形云端配额环形图（适配 Cloudflare R2 10 GB 与 Google Drive 15 GB 免费额度）、实时后台守护进程卡片（快捷同步/暂停/恢复）、等距线框插画，以及一键无缝切换至 Huma Desktop 主窗口。
- **Magpie 风格独立顶级 `Agent` 视图与内核/守护进程级开关强制生效**：将 AI 工具管理提升为独立顶级侧边栏视图，为每款本机检测到的 AI 编程工具提供清晰的 `已连接 / 未连接` 开关。关闭任意 Agent 后，`@huma/core`、CLI 摄取/提交/同步以及后台 `huma daemon` 轮询将严格跳过该工具，确保真正按需追踪。

### 改进与优化

- **Huma Desktop 全界面 Alabaster / Obsidian Editorial Bento 视觉重塑**：统一重构概览、Agent、会话、提交历史、上游挂载、首次引导与设置中心，采用克制的编辑风便当卡片层级与精心校准的浅色（Alabaster）/深色（Matte Obsidian）表面对比度；升级为通顶左右分栏无边界布局（顶部取消独立横栏，macOS 交通灯与侧栏图标水平齐平）、右上角精简为单图标同步按钮（明暗主题与语言切换统一收纳至「设置 › 常规」顶部），排版节奏与状态/配额胶囊全面统一。
- **官方原版裸图标与 macOS 图标缓存刷新**：采用来自 MIT 协议 `yetone/magpie` 与 `lobehub/icons` 的高清官方原版裸图标取代旧版带框徽章，应用内 Huma 标识升级为自适应浅色/深色主题形态；并在 `install-desktop.sh` 中增加 macOS LaunchServices（`lsregister`）与 Dock 图标缓存刷新逻辑，确保白底黑鸟外部应用图标在升级后即时生效。

### 安全增强

- **Google Drive OAuth、传输层与跨平台安全加固**：Windows 浏览器拉起由 `cmd /c start` 改为严格校验 `http(s)://` 后的 `rundll32 url.dll,FileProtocolHandler`，彻底杜绝 OAuth URL 中 `&` 参数被 `cmd.exe` 解析截断的风险；为本地 OAuth 回调响应补充 `Cache-Control: no-store`、`Referrer-Policy: no-referrer`、`X-Content-Type-Options: nosniff` 与严格 CSP 头，并对长连接套接字执行 unref + 定时强关防止退出阻塞；在 `GoogleDriveObjectStore` 启用 Path B 租约锁（`supportsConditionalWrite = false`）与跟随 `nextPageToken` 的全分页重复文件清理；在 CLI、存储管理器与 Rust IPC 中统一处理 `refreshToken` 或 `clientId` 切换时的旧令牌与旧密钥清理，并将 `folder/<id>` 校验收紧至 ASCII `[a-zA-Z0-9._-]`。
<!-- /lang:zh-CN -->

## [v0.3.2] - 2026-12-03

<!-- lang:en -->
### Features

- **Full 33-Agent Session Parity (Magpie Alignment)**: Expanded `@huma/core`, `@huma/adapters`, CLI, Tauri detection/permissions, and Huma Desktop to support all 33 session-backed AI coding agents (plus `manual`): Antigravity (including dual-channel `antigravity-insiders` deduplication), Antigravity CLI, Claude Code, Claude Desktop, Codex CLI, Gemini CLI (full `.json`/`.jsonl` session ingestion with non-false-positive detection), OpenCode (v2 SQLite + legacy JSON storage), Cursor, Kimi CLI, Kimi Code, ZCode, Pi, Pi Desktop, Oh My Pi (`omp`), WorkBuddy, WorkBuddy AI, CodeBuddy, Cline, Droid, Grok Build, Qoder, Qoder CN, DeepSeek Harness (`dsh`), Hermes Agent, Devin CLI, MiniMax Code, StepCode, CatPaw, Amp, OpenFang, LiveAgent, Alma, OpenMausBot, and Dim. All SQLite readers run strictly read-only with WAL snapshot fallback.
- **Custom Harmonized 34-Agent Vector Icons**: Crafted 34 distinct vector SVG icons (`badge` tinted emblem boxes and `bare` inline glyphs) paired with 10 WCAG-verified Light/Dark harmonized color token pairs, replacing plain colored agent dots across Overview, Sessions, History Semantic Diff, Onboarding, and Settings.
- **Calm Sessions Dropdown Filter (`AgentSelect`)**: Replaced overflowing horizontal agent filter pills with a single-row, keyboard-accessible popover dropdown displaying only detected/session-backed agents with custom icons and tabular session counts, dynamically aligned so it never clips on narrow viewports.

### Improvements

- **Inverted High-Contrast White-Background / Black-Huma App Icon**: Refreshed all desktop application icon assets (`32x32`, `128x128`, `128x128@2x`, `icon.png`, 10-size macOS `icon.icns`, 6-size Windows `icon.ico`) and in-app brand tiles to a crisp black Huma mark on a clean white squircle while preserving the monochrome menu bar tray icon.
- **Cleaner Agent Views & Zero UI-Chrome Horizontal Scrollbars**: Hid uninstalled agents by default across Overview, Onboarding, Sessions, and Settings (with collapsible disclosure rows in Settings for the full 33-agent catalog and not-found directories), moved raw filesystem paths into `~`-shortened tooltips, dynamically populated Cross-Import targets with detected installed agents, and eliminated horizontal scrollbars across UI chrome.

### Bug Fixes

- **Fixed Cloudflare R2 (`cf-r2`) `/.wrangler/cache` Failure on macOS Finder Launch & Inherited System Proxy**: Enforced guaranteed writable non-root working directories for both Tauri child processes (`resolve_writable_cwd`) and TypeScript `wrangler` invocations (`resolveWranglerWorkDir` honoring `--home` / `HUMA_HOME`), eliminating `Missing file or directory: /.wrangler/cache` errors when Huma Desktop launches from Finder with `cwd = "/"`. Added cached macOS `scutil --proxy` inheritance for child CLI/Git processes (injecting `ALL_PROXY`-only for SOCKS proxies so Node `undici` inside `wrangler` never fails on SOCKS `HTTP_PROXY`), forced `NO_COLOR=1` / `FORCE_COLOR=0`, and stripped ANSI CSI/OSC escape sequences across storage, Rust IPC, and Desktop error views.

### Security

- **Proxy URL Sanitization & Adapter Path Traversal Hardening**: Added strict proxy URL validation rejecting NUL bytes, CR/LF, control characters, whitespace, and non-allowlisted schemes (`http`, `https`, `socks5`, `socks5h`, `socks4`, `socks4a`) with IPv6 bracketing for `scutil --proxy`; hardened legacy OpenCode storage and Antigravity conversation ID resolution against `../` path traversal and literal `null` JSON/JSONL records; and aligned Windows path root checks and Rust TCC audit directories across all 33 agents.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 新功能

- **33 款 AI Agent 全量会话支持（完整对齐 Magpie 目录）**：全面扩展 `@huma/core`、`@huma/adapters`、CLI、Tauri 探测/权限审计与 Huma Desktop 前端，完整覆盖 33 款主流 AI 编程工具（加 `manual` 共 34 项）：Antigravity（含 `antigravity-insiders` 双通道去重与最新时间戳优先）、Antigravity CLI、Claude Code、Claude Desktop、Codex CLI、Gemini CLI（完整 `.json`/`.jsonl` 会话摄取与防误报探测）、OpenCode（v2 SQLite 与旧版 JSON 存储）、Cursor、Kimi CLI、Kimi Code、ZCode、Pi、Pi Desktop、Oh My Pi（`omp`）、WorkBuddy、WorkBuddy AI、CodeBuddy、Cline、Droid、Grok Build、Qoder、Qoder CN、DeepSeek Harness（`dsh`）、Hermes Agent、Devin CLI、MiniMax Code、StepCode、CatPaw、Amp、OpenFang、LiveAgent、Alma、OpenMausBot 与 Dim；所有 SQLite 读取严格采用只读模式并支持 WAL 快照回退。
- **34 款 AI Agent 专属矢量图标与和谐色彩体系**：为全部 34 个标识定制专属矢量 SVG 图标（支持 26px 徽章底框与 14px 内联字形双形态）并配套 10 组通过 WCAG 对比度校验的浅色/深色和谐色板，彻底替换概览、会话、历史语义 Diff、首次引导与设置页中的纯色圆点。
- **清爽会话 Agent 下拉筛选器（`AgentSelect`）**：以单行键盘可达的弹出式下拉菜单取代容易溢出的横向 Agent 胶囊条，仅展示本机已检测或含会话的 Agent 及其图标与会话计数，并自动适配边界对齐防止窄屏裁切。

### 改进与优化

- **全新白底黑鸟高对比 Huma 应用图标**：重绘并打包全部桌面端应用图标（`32x32`、`128x128`、`128x128@2x`、`icon.png`、10 尺寸 macOS `icon.icns`、6 尺寸 Windows `icon.ico`）及应用内品牌徽标，采用纯白圆角底衬搭配锐利纯黑 Huma 飞鸟剪影，同时完整保留单色系统托盘图标。
- **精简 Agent 展示界面与全界面零横向滚动条**：在概览、首次引导、会话列表与设置页默认隐藏未安装的 Agent（设置页提供可展开折叠栏查看其余支持列表与未找到目录），将原始路径收纳为 `~` 缩写悬停提示，跨工具导入目标自动置顶本机已安装 Agent，并消除所有 UI 外壳区域的横向滚动条。

### 问题修复

- **修复 macOS Finder 启动下 Cloudflare R2（`cf-r2`）`/.wrangler/cache` 报错并支持系统代理继承**：为 Tauri 子进程（`resolve_writable_cwd`）与 TypeScript `wrangler` 调用（`resolveWranglerWorkDir`，支持 `--home` / `HUMA_HOME`）强制绑定可写非根目录作为工作目录，彻底解决从 Finder 启动 `.app`（继承 `cwd = "/"`）时触发 `Missing file or directory: /.wrangler/cache` 的故障；新增带缓存的 macOS `scutil --proxy` 系统代理继承（SOCKS 代理仅注入 `ALL_PROXY`/`all_proxy` 以兼容 `wrangler` 内置 Node `undici`），并全链路强制 `NO_COLOR=1` / `FORCE_COLOR=0` 与 ANSI 色彩转义序列清洗。

### 安全增强

- **代理 URL 严格校验与适配器路径穿越防护**：新增严格代理 URL 校验，拦截 NUL 字节、CR/LF、控制字符、空白符与白名单之外协议，并为 `scutil --proxy` 自动补全 IPv6 方括号；加固旧版 OpenCode 存储与 Antigravity 会话 ID 解析，阻断 `../` 路径穿越并安全跳过 `null` JSON/JSONL 行；同步完善 Windows 盘符根目录判定与 33 款 Agent 的 Rust TCC 权限审计目录。
<!-- /lang:zh-CN -->

## [v0.3.1] - 2026-12-03

<!-- lang:en -->
### Features

- **Cloudflare R2 free-tier storage quota estimation & hard capacity caps**: Added zero-overhead manifest-based storage accounting (`huma remote quota`, `huma remote quota set`) tracking exact bundles, blobs, manifest size, and Cloudflare R2 10 GB/month free-tier headroom (`--preset r2-free` defaults to a safe `9.5 GB` cap with `80%` warning threshold and automatic rotation; supports `--preset custom` / `--max-gb` / `--max-mb`, `--preset unlimited`, and `--on-exceed rotate|block|warn`). Pre-upload enforcement evaluates exact compressed and encrypted wire sizes before writing any object, ensuring `--on-exceed block` never writes over-cap objects.
- **Crash-safe 3-stage remote storage rotation (`huma remote rotate`)**: Added `huma remote rotate [--dry-run] [--compact-bundles|--no-compact-bundles] [--prune-orphans|--no-prune-orphans] [--evict-oldest-blobs|--no-evict-oldest-blobs] [--keep-bundles <n>] [--max-age-days <n>] [--target-percent <n>]` implementing (1) zero-loss delta bundle chain compaction honoring `keepRecentBundles`, (2) conservative orphan blob pruning that automatically skips and pins unfetched remote branches, and (3) opt-in FIFO oldest-blob eviction down to `targetPercent` while preserving every Git ref and text conversation turn.
- **Desktop quota meter, rotation drawer & Overview capacity pill**: Added live storage usage bars, Cloudflare R2 10 GB free-tier badges, expandable policy editor and dry-run/rotate drawer in **Upload Destinations** (supporting Cloudflare R2, S3, WebDAV, and rclone), plus a compact Overview header capacity pill and unfetched-branch conservation notices.
- **Compliant macOS 3-step onboarding & `Settings › Permissions & Privacy` center**: Added a guided first-run onboarding flow (Welcome & Language -> Permissions & Preferences -> Agent Detection & Selection) that gates startup scans, background daemon auto-start, and tray `Sync Now` until onboarding completes; added silent, zero-popup Full Disk Access detection, strict allowlisted System Settings deep links (`fullDiskAccess`, `loginItems`, `privacySecurity`), per-agent directory access audits, and a dedicated **Permissions & Privacy** settings tab.

### Improvements

- **Least-privilege macOS `Info.plist` & inside-out code signing**: Bundled `apps/desktop/src-tauri/Info.plist` declaring only the four least-privilege folder usage descriptions (`NSDesktopFolderUsageDescription`, `NSDocumentsFolderUsageDescription`, `NSDownloadsFolderUsageDescription`, `NSRemovableVolumesUsageDescription`) with zero camera, microphone, screen recording, or AppleEvents permissions; removed deprecated `--deep` from ad-hoc signing in `scripts/build-desktop.ts` in favor of inside-out signing, and added Developer ID DMG signing before Apple `notarytool` submission.
- **Accurate incremental bundle accounting & manifest blob indexing**: Updated `computeRemoteQuotaFromManifest` to classify required base bundles in active delta chains via `collectRequiredBundleKeys` (eliminating inflated reclaimable estimates), recorded re-uploaded blobs in `manifest.blobs` on up-to-date `push()` paths, and aligned integer percentage schemas across Zod, CLI, and Rust (with backward-compatible rounded deserialization for legacy floats).

### Security

- **Commit-before-delete rotation & multi-hop TCC symlink hardening**: Inverted `rotateStorage()` strictly to **Upload compacted bundle -> verify ETag / `manifest.generation` CAS -> Commit `manifest.json` -> Release advisory lock -> Delete superseded objects (with retries)** so crashes or concurrent pushes never brick live manifests or clobber updates; applied onboarding harness `enabled: false` overrides atomically before spawning the daemon; and hardened `audit_agent_directories` with a bounded (16-hop) component-by-component symlink walker that checks every ancestor and intermediate target and fails closed on loops or errors.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 新功能

- **Cloudflare R2 免费额度估算与容量硬上限控制**：新增基于 `manifest.json` 单次读取的远端存储计量与策略管理（`huma remote quota`、`huma remote quota set`），精确统计增量包、大文件 Blob、清单开销与 Cloudflare R2 每月 10 GB 免费额度水位（`--preset r2-free` 默认设置 `9.5 GB` 安全上限、`80%` 预警水位与超额自动轮转，亦支持 `--preset custom` / `--max-gb` / `--max-mb`、`--preset unlimited` 及 `--on-exceed rotate|block|warn`）。上传前基于实际压缩与加密后的线缆字节数执行准入判定，`--on-exceed block` 在超额时零写入阻断。
- **崩溃安全的三阶段远端存储轮转（`huma remote rotate`）**：新增 `huma remote rotate [--dry-run] [--compact-bundles|--no-compact-bundles] [--prune-orphans|--no-prune-orphans] [--evict-oldest-blobs|--no-evict-oldest-blobs] [--keep-bundles <n>] [--max-age-days <n>] [--target-percent <n>]`，依次支持（1）严格遵循 `keepRecentBundles` 阈值的零损增量包链合并、（2）自动保护本地未拉取远端分支的保守孤立大文件清理，以及（3）可选的 FIFO 最旧大文件淘汰至 `targetPercent`（完整保留所有 Git 引用与文本对话轮次）。
- **桌面端容量进度条、轮转配置抽屉与概览容量胶囊**：在 **云端存储目标（Remotes）** 新增实时存储用量条、Cloudflare R2 10 GB 免费额度标识、可展开配额策略编辑器与 Dry-run 演练/一键轮转面板（完整覆盖 Cloudflare R2、S3、WebDAV 与 rclone），并在概览页顶栏展示紧凑容量胶囊及未拉取分支保守提示。
- **合规 macOS 三步首次引导与「设置 › 权限与隐私」中心**：新增首次启动三步引导（欢迎与语言 → 权限与偏好 → AI 工具探测与选择），在完成引导前严格拦截启动冷扫描、后台守护进程自启与系统托盘「立即同步」；提供静默零弹窗完全磁盘访问权限检测、严格白名单 System Settings 深度跳转（`fullDiskAccess`、`loginItems`、`privacySecurity`）、各 Agent 目录可读性审计，以及独立的 **权限与隐私** 设置标签页。

### 改进与优化

- **最小权限 macOS `Info.plist` 与由内向外代码签名**：新增 `apps/desktop/src-tauri/Info.plist`，仅声明四项最小化目录访问说明（桌面、文稿、下载、可移动卷），零相机、麦克风、录屏与 AppleEvents 权限；移除 `scripts/build-desktop.ts` 临时签名中已废弃的 `--deep` 参数改为由内向外签名，并在配置 Developer ID 时于 `notarytool` 公证提交前对 `.dmg` 执行签名校验。
- **精确增量包链统计与 `manifest.blobs` 索引同步**：升级 `computeRemoteQuotaFromManifest` 通过 `collectRequiredBundleKeys` 准确识别活跃增量链必需的基础包（避免虚高估算可释放空间）；修复分支已同步时补传 Blob 未同步更新 `manifest.blobs` 的问题；统一 Zod、CLI 与 Rust 侧百分比整数字段契约，并在 Rust 侧兼容旧版配置浮点数的四舍五入反序列化。

### 安全增强

- **先提交后删除原子轮转与多跳符号链接 TCC 防护**：将 `rotateStorage()` 严格重构为 **上传合并包 → 校验 ETag / `manifest.generation` CAS → 提交 `manifest.json` → 释放租约锁 → 带重试删除过期对象**，确保中途崩溃或并发推送绝不破坏现役清单或覆盖他人提交；在首次引导完成时先原子写入用户取消勾选的 Agent `enabled: false` 再启动后台守护进程，消除隐私竞态；加固 `audit_agent_directories` 为最多 16 跳的逐级组件符号链接追踪器，覆盖祖先目录与多跳链接并在环路或异常时 fail-closed。
<!-- /lang:zh-CN -->

## [v0.3.0] - 2026-12-02

<!-- lang:en -->
### Features

- **Cross-platform Huma Desktop GUI (Tauri v2 + React 19 for macOS, Windows, and Linux)**: Unified and replaced the legacy macOS-only Swift menu bar companion with a full native cross-platform desktop application shipping `.dmg` / `.zip` (macOS arm64 & x64), NSIS `.exe` (Windows x64), and `.AppImage` / `.deb` (Linux x64) installers, complete with bundled `huma` CLI and System Tray integration.
- **Five visual desktop workspaces**:
  - **Overview**: Real-time repository status, idle-aware background daemon telemetry and controls (`Start` / `Pause` / `Resume` / `Sync Now`), live session summary, and quick actions.
  - **Sessions**: Browse tracked and live sessions grouped by AI harness, inspect turn history, artifacts, and `context.md`, view chronological multi-device snapshot and merge timelines, and restore or hand off sessions natively or across harnesses.
  - **Git Commit History**: Interactive multi-lane SVG commit DAG graph, branch and checkpoint management, one-click structural 3-way merge, and dual **Semantic Diff** / **Raw Git Diff** inspection with direct session jump links.
  - **Upload Destinations**: Visual configuration and verification for 7 storage presets (**Cloudflare R2 Browser OAuth**, **Cloudflare R2 S3**, **S3 / MinIO / OSS**, **WebDAV**, **Native Git**, **Local Folder**, and **rclone**) with isolated `0600` credential storage and client-side AES-256-GCM encryption passphrases.
  - **Settings & System Tray**: Four-tab preferences (General, Sync & Daemon, AI Agents, Updates) with live bilingual (`en` / `zh-CN`) and Light/Dark/System switching, Login Autostart, Close-to-Tray, persisted idle delay and poll interval sliders, and tray quick-controls.
- **Multi-version aggregated in-app & CLI updater**: Upgraded `latest.json` to carry structured bilingual `recentReleases`, allowing both Huma Desktop (with a persistent Header Update Pill and Magpie-inspired Update Modal) and `huma update --check` to stack, deduplicate, and categorize all intermediate release notes between the installed version and the latest release (`Features`, `Improvements`, `Bug Fixes`, `Security`) tagged with originating version badges.
- **One-line quarantine-free desktop installer (`install-desktop.sh`)**: Added `curl -fsSL https://github.com/langchou/huma/releases/latest/download/install-desktop.sh | sh` for macOS and Linux, supporting automatic OS/arch and Rosetta arm64 detection, canonical `SHA256SUMS` verification, macOS `codesign` verification and quarantine removal, atomic replacement, and bundled CLI installation to `~/.local/bin/huma`.

### Improvements

- **Unified cross-platform release pipeline**: Added `scripts/build-desktop.ts` (`bun run build:desktop`) and upgraded `.github/workflows/ci.yml` and `.github/workflows/release.yml` to build, verify, and publish all 18 CLI and Desktop artifacts across macOS (`arm64` & `x64`), Windows (`x64`), and Linux (`x64`) with SLSA build provenance attestations.
- **Cross-platform updater and daemon hardening**: Added detached wait-for-PID AppImage relaunch and parent-directory writability checks on Linux, silent `/S` NSIS installation on explicit quit on Windows, and exact CSV PID matching (`tasklist /FO CSV /NH`) with `taskkill` fallback for Windows daemon control.

### Security

- **End-to-end updater, installer, and IPC hardening**: Enforced canonical GitHub host allowlists on every redirect hop for `latest.json` and `SHA256SUMS`, enforced `--proto '=https' --tlsv1.2` and symlink guards in `install-desktop.sh`, hardened CLI/Git argument validation against leading-`-` option injection (including `--` separators in `GitEngine` remote operations), canonicalized file manager reveal targets, and prevented auto-initializing bare Git repositories inside non-empty directories.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 新功能

- **跨平台 Huma Desktop 桌面端（Tauri v2 + React 19，支持 macOS / Windows / Linux）**：以全新跨平台桌面应用统一并取代旧版仅支持 macOS 的 Swift 菜单栏程序，提供 macOS（arm64 / x64 `.dmg` 与 `.zip`）、Windows（x64 NSIS `.exe`）和 Linux（x64 `.AppImage` 与 `.deb`）全平台安装包，内置 `huma` CLI 与原生系统托盘常驻能力。
- **五大可视化功能模块**：
  - **概览（Overview）**：实时展示仓库状态、空闲感知后台守护进程遥测与控制（启动 / 暂停 / 恢复 / 立即同步）、活跃会话统计与快捷操作。
  - **会话（Sessions）**：按 AI Agent 分类浏览已追踪与实时会话，查看对话轮次、产物与 `context.md`，完整呈现跨设备快照与合并时间线，并支持本机原生还原与跨工具接力。
  - **Git 提交历史（History）**：交互式多泳道 SVG 提交 DAG 图谱、分支与里程碑管理、一键结构化三方合并，以及 **语义 Diff** / **原始 Git Diff** 双视图与会话直达跳转。
  - **云端存储目标（Remotes）**：可视化配置与连通性校验 7 种存储后端（**Cloudflare R2 浏览器 OAuth**、**Cloudflare R2 S3**、**通用 S3 / MinIO / OSS**、**WebDAV**、**原生 Git**、**本地文件夹**与 **rclone**），凭据与客户端 AES-256-GCM 端到端加密口令严格写入 `0600` 权限本地文件。
  - **设置与系统托盘（Settings）**：四标签页设置中心（通用、同步与守护进程、AI 工具管理、更新与版本），支持中英双语与浅色/深色/跟随系统实时切换、开机自启、关闭窗口最小化至托盘、持久化空闲上传延迟与轮询间隔调节，以及托盘快捷菜单。
- **多版本跨代聚合更新体验（桌面端与 CLI）**：升级 `latest.json` 携带最近多个版本的双语 `recentReleases`，Huma Desktop（顶栏常驻更新胶囊 + 独立更新弹窗）与 `huma update --check` 可自动聚合、去重并按「新功能 / 改进与优化 / 问题修复 / 安全增强」分类展示当前版本至最新版本之间的全部跨代变更，并标注每条变更所属版本号。
- **一键免隔离桌面端安装脚本（`install-desktop.sh`）**：新增 `curl -fsSL https://github.com/langchou/huma/releases/latest/download/install-desktop.sh | sh`，自动识别 macOS/Linux 系统与架构（含 Rosetta 下自动选择原生 arm64）、强制校验官方 `SHA256SUMS` 与 macOS `codesign` 签名、自动清除隔离属性、原子替换应用并同步安装内置 `huma` CLI 至 `~/.local/bin/huma`。

### 改进与优化

- **统一跨平台构建与发布流水线**：新增 `scripts/build-desktop.ts`（`bun run build:desktop`），升级 `.github/workflows/ci.yml` 与 `.github/workflows/release.yml`，一站式构建、校验并原子发布覆盖 macOS（arm64 / x64）、Windows（x64）与 Linux（x64）的 18 个 CLI 与桌面端产物，并附带 SLSA 构建溯源证明。
- **跨平台自更新与守护进程体验优化**：在 Linux 上新增等待旧进程退出再拉起新 AppImage 的独立会话重启器与父目录可写性检测；在 Windows 上支持退出时通过 NSIS `/S` 静默安装更新，并将守护进程 PID 探测升级为 `tasklist /FO CSV /NH` 精确列匹配及 `taskkill` 回退停止。

### 安全增强

- **更新链路、安装脚本与 IPC 全方位安全加固**：在 `latest.json` 与 `SHA256SUMS` 的每一跳重定向中强制校验官方 GitHub 域名白名单；在 `install-desktop.sh` 中强制启用 `--proto '=https' --tlsv1.2`、签名校验与符号链接防护；全面拦截以 `-` 开头的 CLI/Git 参数注入（含 `GitEngine` 远端操作补充 `--` 分隔符），对文件管理器定位路径执行规范化解析，并拒绝在非空目录自动执行 `git init --bare`。
<!-- /lang:zh-CN -->

## [v0.2.7] - 2026-12-02

<!-- lang:en -->
### What's New

- **One-click native in-app self-update for macOS (`Huma.app`)**: Added a dedicated Swift/AppKit Update Window displaying bilingual What's New release notes, live download progress and rolling transfer speed, background staging, quit-time silent installation, 3-day snooze and skip-version controls, configurable auto-check / auto-download / mirror preferences persisted in `~/.huma/config.json`, automatic CLI sync (`~/.local/bin/huma`), clean daemon handoff, fail-closed `SHA256SUMS` and `codesign --verify --deep --strict` validation, detached `posix_spawn` atomic bundle swapping with retire-not-delete cleanup, and Rosetta arm64 upgrade detection.
- **Resilient `huma update` networking and download engine**: Added macOS system proxy auto-discovery via `scutil --proxy` (HTTP, HTTPS, SOCKS5, and bypass rules), transparent `/usr/bin/curl` fallback for SOCKS5 proxies and network resets, rate-limit-free `latest.json` manifest discovery with seamless GitHub Releases API fallback, HTTP `Range` (`206 Partial Content`) resume with `416` recovery and 30-second idle-stall watchdog, live TTY/non-TTY download progress, and optional HTTPS mirror/proxy preferences with automatic direct-GitHub failover while keeping integrity metadata (`latest.json` and `SHA256SUMS`) pinned strictly to canonical GitHub.
- **Atomic draft-then-publish release pipeline with SLSA provenance**: Upgraded `.github/workflows/release.yml` to build all CLI and macOS app artifacts before creating a draft release, publish unified `SHA256SUMS` and `latest.json` manifests alongside legacy checksums, attach SLSA build provenance attestations, and promote `Latest` strictly by SemVer precedence.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 更新内容

- **macOS 原生应用内一键自更新（`Huma.app`）**：新增独立 Swift/AppKit 更新窗口，内置双语更新说明展示、实时下载进度与滑动传输速率、后台静默暂存、退出时无感安装、3 天稍后提醒与跳过版本、自动检查/自动下载/镜像地址偏好设置（持久化至 `~/.huma/config.json`）、同步升级 `~/.local/bin/huma` CLI、守护进程平滑交接、严格失败关闭的 `SHA256SUMS` 与 `codesign --verify --deep --strict` 校验、基于 `posix_spawn` 独立会话的原子替换与旧包退役清理，以及 Rosetta 下自动迁移至原生 arm64 安装包。
- **高可靠 `huma update` 网络与断点续传引擎**：新增基于 macOS `scutil --proxy` 的系统代理自动发现（支持 HTTP、HTTPS、SOCKS5 与绕过列表）、面向 SOCKS5 与断连恢复的 `/usr/bin/curl` 透明回退、免 API 限流的 `latest.json` 静态清单优先探测（无缝回退 GitHub Releases API）、HTTP `Range`（`206 Partial Content`）断点续传与 30 秒空闲停滞看门狗、实时 TTY/非 TTY 进度显示，以及可选 HTTPS 镜像与代理配置（支持自动回退直连 GitHub，同时强制清单与校验文件直连官方 GitHub 以防止镜像篡改）。
- **原子草稿发布流水线与 SLSA 构建溯源**：升级 `.github/workflows/release.yml`，全部 CLI 与 macOS 安装包构建校验完成后再原子发布正式 Release，统一生成 `SHA256SUMS` 与 `latest.json`（保留旧版校验文件兼容），附带 SLSA 构建溯源证明，并按 SemVer 优先级安全维护 `Latest` 标记。
<!-- /lang:zh-CN -->

## [v0.2.6] - 2026-12-02

<!-- lang:en -->
### What's New

- **Official Huma bird logo across docs and macOS app**: Added crisp transparent RGBA logo assets (`assets/logo.png` for light mode and `assets/logo-dark.png` with `#F5F7FA` strokes for dark mode) and embedded the adaptive `<picture>` emblem at the top of `README.md` and `README.zh-CN.md`.
- **Redesigned macOS `AppIcon.icns` and native Menu Bar template icon**: Updated `apps/menubar-macos/scripts/generate-icon.swift` and `scripts/build-macos-app.ts` to render the macOS squircle `AppIcon.icns` (dark slate/obsidian gradient with subtle inner rim and centered white Huma bird glyph) plus `MenuBarIcon{,@2x,@3x}.png` monochrome template icons directly from `assets/logo.png` into `Huma.app/Contents/Resources/`.
- **Adaptive Menu Bar status indicators**: Updated `Huma.app` (`apps/menubar-macos/Sources/HumaBar/main.swift`) to display the Huma bird template icon in the macOS menu bar with automatic Light/Dark adaptation, clean dimmed appearance when paused or stopped, subtle activity and warning badges for syncing and error states, and graceful SF Symbol fallback outside app bundles.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 更新内容

- **全面启用 Huma 专属鸟形 Logo**：新增高清透明 RGBA 标志资产（浅色模式 `assets/logo.png` 与深色模式 `#F5F7FA` 描边 `assets/logo-dark.png`），并在 `README.md` 与 `README.zh-CN.md` 顶部集成自适应明暗主题的 `<picture>` Logo。
- **全新 macOS 应用图标（`AppIcon.icns`）与原生菜单栏模板图标**：升级 `apps/menubar-macos/scripts/generate-icon.swift` 与 `scripts/build-macos-app.ts`，基于 `assets/logo.png` 自动生成深岩灰渐变圆角矩形 `AppIcon.icns` 以及 `MenuBarIcon{,@2x,@3x}.png` 单色模板图标，并在签名前统一打包至 `Huma.app/Contents/Resources/`。
- **菜单栏自适应状态指示**：更新 `Huma.app`（`apps/menubar-macos/Sources/HumaBar/main.swift`）使用 Huma 鸟形模板图标作为菜单栏主图标，自动适配 macOS 明暗主题，并在暂停/停止时呈现原生灰显效果、在同步中或异常时叠加简洁微角标，脱离 `.app` 包运行时自动回退至 SF Symbols。
<!-- /lang:zh-CN -->

## [v0.2.5] - 2026-12-02

<!-- lang:en -->
### What's New

- **Standalone macOS Menu Bar app (`Huma.app`) with DMG & ZIP installers**: Moved the native Swift/AppKit Menu Bar companion out of the CLI into a dedicated `apps/menubar-macos/` bundle packaged as `Huma-darwin-arm64.dmg` / `Huma-darwin-x64.dmg` (and `.zip` archives with `checksums-macos-app.txt`) on GitHub Releases. `Huma.app` bundles the standalone `huma` CLI inside the app (with one-click atomic install to `~/.local/bin/huma`), enforces native single-instance launch, auto-starts the idle-aware sync daemon, adds prominent one-click Cloudflare R2 setup (`huma mount cloudflare`), manages self-contained Login Autostart (`~/Library/LaunchAgents/dev.huma.menubar.plist`), and ships a native macOS `AppIcon.icns`. Removed `huma bar`, `huma menubar`, and `--menubar` from the CLI so the CLI and desktop companion stay cleanly decoupled.
- **Automatic lossless structural 3-way conflict merge (`pull`, `sync`, `daemon`)**: Added `reconcileBranches` in `@huma/core` so concurrent edits across multiple machines merge cleanly without conflict markers or unnecessary `device/*` forks across both `ObjectBundleTransport` (Cloudflare R2 / WebDAV / S3 / rclone) and `GitStorageTransport`. Deterministically merges `huma.json`, `project.yaml`, `meta.yaml`, `context.md` (with `<!-- merged-from -->` provenance), turns, and artifacts while preserving inline vs `.huma-blob.json` exclusivity, records validated JSON `MergeRecord` entries under `merges/`, rolls back cleanly on any mid-merge error, and automatically folds fetched remote `device/*` branches whose blobs are locally cached back into `main`.
- **Manual `huma merge <ref>` CLI command and `--no-auto-merge` control**: Added `huma merge <ref> [--message "..."] [--dry-run]` with full `en` and `zh-CN` output formatting for manual branch, remote ref, commit, or checkpoint reconciliation, plus `--no-auto-merge` on `huma pull` and `huma sync` when strict fast-forward behavior and `device/<id>/<branch>` auto-forking are preferred.
- **Automated macOS installer release pipeline**: Added a `build-macos-app` job on `macos-15` in `.github/workflows/release.yml` (and `bun run build:macos-app`) that builds, ad-hoc signs (`codesign --verify --deep --strict`), verifies (`hdiutil verify`), and attaches both Apple Silicon (`arm64`) and Intel (`x64`) `.dmg` / `.zip` bundles alongside CLI binaries and the `huma-git` npm package.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 更新内容

- **独立 macOS 菜单栏应用（`Huma.app`）与 DMG / ZIP 安装包**：将原生 Swift/AppKit 菜单栏伴侣从 CLI 中独立至 `apps/menubar-macos/`，并在 GitHub Releases 提供 `Huma-darwin-arm64.dmg` / `Huma-darwin-x64.dmg`（以及 `.zip` 与 `checksums-macos-app.txt`），拖入 `/Applications` 即可使用。`Huma.app` 内置独立 `huma` CLI（支持一键原子安装至 `~/.local/bin/huma`）、原生单实例保护、启动自动拉起空闲感知守护进程、一键挂载 Cloudflare R2（`huma mount cloudflare`）、独立开机自启（`~/Library/LaunchAgents/dev.huma.menubar.plist`）与原生 `AppIcon.icns` 图标；同时从 CLI 中彻底移除 `huma bar`、`huma menubar` 与 `--menubar` 参数，实现 CLI 与桌面应用完全解耦。
- **客户端自动无损结构化三方冲突合并（`pull`、`sync`、`daemon`）**：在 `@huma/core` 新增 `reconcileBranches` 引擎，在 `ObjectBundleTransport`（Cloudflare R2 / WebDAV / S3 / rclone）与 `GitStorageTransport` 下自动合并多设备并发修改且不产生任何冲突标记，避免不必要的 `device/*` 分叉；确定性合并 `huma.json`、`project.yaml`、`meta.yaml`、`context.md`（保留 `<!-- merged-from -->` 来源注释）、对话轮次与产物，严格维护内联文件与 `.huma-blob.json` 指针的互斥不变量，在 `merges/` 目录写入校验通过的 JSON `MergeRecord`，遇到异常时完整原子回滚，并在拉取时自动将本地 Blob 就绪的远端 `device/*` 分支合拢回 `main`。
- **新增 `huma merge <ref>` 命令与 `--no-auto-merge` 开关**：新增 `huma merge <ref> [--message "..."] [--dry-run]` 手动合并任意分支、远端追踪分支、提交或里程碑（支持完整中英文输出与无副作用演练预览），并在 `huma pull` 与 `huma sync` 上提供 `--no-auto-merge` 以按需保持严格快进与 `device/<id>/<branch>` 自动分叉策略。
- **自动化 macOS 安装包发布流水线**：在 `.github/workflows/release.yml` 新增基于 `macos-15` 的 `build-macos-app` 任务（及本地 `bun run build:macos-app` 脚本），自动构建、临时签名校验（`codesign --verify --deep --strict`）、镜像校验（`hdiutil verify`）并上传 Apple Silicon（`arm64`）与 Intel（`x64`）双架构 `.dmg` / `.zip` 安装包。
<!-- /lang:zh-CN -->

## [v0.2.4] - 2026-12-02

<!-- lang:en -->
### What's New

- **True cross-machine Antigravity Desktop and `agy-cli` native restore**: Added a zero-dependency lossless protobuf wire helper (`proto-wire.ts`) to upsert restored sessions directly into `agyhub_summaries_proto.pb` (Desktop sidebar index) and `jetbox_summaries_proto.pb` (`agy-cli`) while preserving existing conversations on the target machine. Upgraded `conversation_summaries.db` creation and migration to the full 21-column Antigravity 2.36 schema with `app_data_dir` and non-NULL `raw_summary` (preventing `language_server` `corrupt_on_open` wipes on fresh machines), wire-safely remaps `trajectory_metadata_blob` and `raw_summary` workspace URIs and target-machine `projectId` (resolved from `~/.gemini/config/projects/*.json` with safe fallback to `"outside-of-project"` or `"default-cli-project"`), syncs and restores `annotations/<id>.pbtxt`, synthesizes valid summaries for legacy v0.2.3 commits, updates CLI `cache/conversation_metadata.json`, and warns when Antigravity Desktop's `language_server` is currently running.
- **Artifact deduplication, faster session discovery, and cleaner capture**: `HumaRepository.writeArtifact` now removes the stale opposite inline or `.huma-blob.json` file when an artifact crosses the 1 MiB blob threshold, and `readArtifact` / `getSessionAtRef` deduplicate legacy dual-file commits in favor of `.huma-blob.json`. Added an O(N) `listSessionIndex` path to speed up `huma list` and live discovery, filtered mirrored `CORTEX_TRAJECTORY_SOURCE_CLI` phantom rows out of the Desktop adapter, and enabled capturing native-store-only (`.db` / `.pb`) conversations even when `transcript.jsonl` is absent.
- **Diverged multi-machine blob sync and on-demand checkout fetch**: Deduplicated unchanged diverged `device/<id>/<branch>` pushes and switched subsequent diverged pushes to incremental bundles anchored at the previous device branch tip, expanded `huma pull` to download blobs for all fetched remote branches (including `refs/heads/device/*`), added automatic on-demand missing blob download during `huma checkout`, and surfaced `missingLocalBlobs` / `missingRemoteBlobs` warnings clearly in sync output.
- **Daemon auto-restart on self-update and compact `checkout --json` output**: `huma update` now automatically restarts any running `huma daemon` and `huma bar` processes with the updated binary so stale background daemons never linger, and `huma checkout --json` replaces raw binary `Uint8Array` artifact payloads with compact metadata (`sizeBytes`, `pointer`, `missingBlob`) to prevent multi-MB stdout bloat.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 更新内容

- **真正可用的跨机 Antigravity Desktop 与 `agy-cli` 原生恢复**：新增零依赖无损 Protobuf 线协议工具（`proto-wire.ts`），写回时将恢复会话增量合并至 `agyhub_summaries_proto.pb`（Desktop 侧边栏索引）与 `jetbox_summaries_proto.pb`（`agy-cli`）并完整保留目标机器既有会话；将 `conversation_summaries.db` 建表与迁移升级为完整的 21 列 Antigravity 2.36 结构并填充 `app_data_dir` 与非空 `raw_summary`（彻底消除新机器上 `language_server` 的 `corrupt_on_open` 清库问题）；线协议安全地将 `conversations/<id>.db` 内 `trajectory_metadata_blob` 与 `raw_summary` 的工作区 URI 及目标机 `projectId`（从 `~/.gemini/config/projects/*.json` 自动解析，缺失时安全回退为 `"outside-of-project"` 或 `"default-cli-project"`）重映射至目标机器；同步恢复 `annotations/<id>.pbtxt`、兼容旧版 v0.2.3 历史提交的摘要合成、同步更新 CLI `cache/conversation_metadata.json`，并在检测到 Antigravity Desktop `language_server` 正在运行时给出清晰提醒。
- **大文件阈值去重、会话发现提速与更干净的捕获**：产物跨越 1 MiB Blob 阈值时，`HumaRepository.writeArtifact` 自动清理对侧残留的内联或 `.huma-blob.json` 文件，并在 `readArtifact` / `getSessionAtRef` 中对历史双文件提交优先读取 `.huma-blob.json`；新增 O(N) 轻量索引 `listSessionIndex` 显著加速 `huma list` 与实时会话发现；Desktop 适配器自动过滤镜像的 `CORTEX_TRAJECTORY_SOURCE_CLI` 幽灵行，并支持在缺少 `transcript.jsonl` 时捕获仅含原生 `.db` / `.pb` 的会话。
- **多机分叉分支 Blob 同步与 `checkout` 按需拉取**：消除未变更分叉分支 `device/<id>/<branch>` 的重复整包上传，后续提交改为基于上一次设备分支尖端生成增量包；`huma pull` 现会为所有拉取到的远端分支（含 `refs/heads/device/*`）同步下载 Blob；`huma checkout` 遇到缺失 Blob 时自动按需从远端补拉；同步输出清晰提示 `missingLocalBlobs` / `missingRemoteBlobs` 警告。
- **自更新自动重启守护进程与 `checkout --json` 输出精简**：`huma update` 完成升级后自动重启正在运行的 `huma daemon` 与 `huma bar` 进程，避免旧版本后台驻留；`huma checkout --json` 不再将原始二进制 `Uint8Array` 产物字节直接序列化到标准输出，改为输出精简元数据（`sizeBytes`、`pointer`、`missingBlob`），彻底消除大 `.db` 恢复时的 JSON 膨胀与卡顿。
<!-- /lang:zh-CN -->

## [v0.2.3] - 2026-12-01

<!-- lang:en -->
### What's New

- **Antigravity Desktop and `agy-cli` SQLite WAL `.db` native mirror support**: Captures modern per-conversation `conversations/<id>.db` (+ `-wal`/`-shm`) safely in an isolated temporary snapshot via `VACUUM INTO` (with `wal_checkpoint(TRUNCATE)` fallback) without touching live files, restores cleanly with automatic `.huma-backups/` pre-write backups, WAL-aware `--force` collision protection, and stale `-wal`/`-shm` cleanup, populates `last_user_input_time` for modern `conversation_summaries.db` schemas, keeps full backward compatibility with legacy `.pb` mirrors and bidirectional cross-surface portability (`antigravity` <-> `agy-cli`), and matches already-tracked sessions when a local project directory is renamed.
- **Parallel multi-core compression, upload, and smart content triage**: Indexes uploaded blobs in `manifest.json` (`manifest.blobs`) to eliminate redundant remote existence checks, runs async multi-core gzip (`level: 4`) and scrypt/AES-256-GCM framing with magic-byte raw bypass for incompressible binaries (`HUMACMP1` `0x00`), executes 6-way parallel transfers (`HUMA_SYNC_CONCURRENCY`), filters non-essential cache/media/oversized artifacts (`HUMA_MAX_ARTIFACT_BYTES`, `HUMA_SYNC_FULL_TRANSCRIPT`), and fast-skips provably unchanged live sessions.
- **Idle-aware incremental daemon and native macOS Menu Bar (`huma bar`)**: Upgraded `huma daemon` to a two-phase idle-aware workflow combining real-time `fs.watch` local snapshots with macOS `HIDIdleTime` / harness-quiet deferred cloud uploads (`--idle-seconds`), live control commands (`pause`, `resume`, `sync-now`), macOS LaunchAgent login autostart (`huma daemon autostart`), and a native Swift/AppKit macOS Menu Bar companion (`huma bar start` / `huma daemon start --menubar`).
- **Short version flag (`huma -v`)**: Added `-v` alongside `-V` and `--version` at the root CLI while preserving `huma update --version <tag>`.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 更新内容

- **Antigravity Desktop 与 `agy-cli` 原生 SQLite WAL（`.db`）镜像支持**：优先捕获新版单会话 `conversations/<id>.db`（含 `-wal`/`-shm`），在隔离临时目录通过 `VACUUM INTO`（及 `wal_checkpoint(TRUNCATE)` 回退）安全压缩而不触碰活跃源库；写回时自动执行 `.huma-backups/` 备份、WAL 感知的 `--force` 冲突检查与过期 `-wal`/`-shm` 清理，补全真实 `conversation_summaries.db` 所需的 `last_user_input_time` 字段，完全兼容旧版 `.pb` 镜像与 `antigravity` / `agy-cli` 双向跨端互迁，并支持本地项目目录重命名后复用既有追踪会话。
- **多核并行压缩上传与智能内容分拣**：在 `manifest.json` 中建立 `manifest.blobs` 索引以彻底消除重复的远端存在性探测，引入异步多核 gzip（`level: 4`）与 scrypt/AES-256-GCM 帧编码（对 PNG/JPEG/ZIP/MP4 等不可压缩二进制按魔数直通 `HUMACMP1` `0x00` 零膨胀），支持默认 6 路并发传输（`HUMA_SYNC_CONCURRENCY`），内置产物分拣过滤冗余缓存/大媒体/超大文件（`HUMA_MAX_ARTIFACT_BYTES`、`HUMA_SYNC_FULL_TRANSCRIPT`），并对确认未变更的实时会话执行快速跳过。
- **空闲感知增量守护进程与原生 macOS 菜单栏（`huma bar`）**：升级 `huma daemon` 为双阶段空闲感知架构，结合 `fs.watch` 实时本地快照与 macOS `HIDIdleTime` / 静默期延迟云端上传（`--idle-seconds`），新增热控制命令（`pause`、`resume`、`sync-now`）、macOS LaunchAgent 开机自启动（`huma daemon autostart`），以及原生 Swift/AppKit 菜单栏常驻应用（`huma bar start` / `huma daemon start --menubar`）。
- **新增短版本参数（`huma -v`）**：根命令同时支持 `-v`、`-V` 与 `--version`，并完整兼容 `huma update --version <tag>`。
<!-- /lang:zh-CN -->

## [v0.2.2] - 2026-12-01

<!-- lang:en -->
### What's New

- **Built-in self-updater (`huma update` / `huma upgrade`)**: Check for updates (`--check`), install a specific release (`--version <tag>`), run checksum verification without modifying files (`--dry-run`), or force reinstall (`--force`). Verifies SHA-256 against `checksums.txt`, performs atomic same-directory binary replacement, and automatically handles standalone binaries, npm/Bun global installs, and source checkouts.
- **In-CLI release notes and 24-hour update reminder**: Displays localized release notes directly during `huma update` and shows a non-intrusive cached 24-hour update notice with top changelog highlights on `stderr` (automatically suppressed for `--json`, `CI`, non-TTY, and `HUMA_NO_UPDATE_CHECK=1`).
- **CLI internationalization (`en` and `zh-CN`)**: Zero-dependency bilingual CLI support resolved via `--lang <en|zh-CN>`, `HUMA_LANG`, persisted `huma lang` / `huma config lang` (`config.language`), and system locale detection, covering command output, update notices, and localized release notes.
- **Automated bilingual GitHub Release notes**: Added `CHANGELOG.md` and release-workflow note extraction so every GitHub Release automatically publishes English and Simplified Chinese release notes.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 更新内容

- **内置自更新命令（`huma update` / `huma upgrade`）**：支持检查更新（`--check`）、安装指定版本（`--version <tag>`）、仅校验不替换（`--dry-run`）与强制重装（`--force`）；严格校验 `checksums.txt` 的 SHA-256 哈希，采用同目录原子替换，并自动适配独立二进制、npm/Bun 全局安装与源码运行环境。
- **CLI 更新说明展示与 24 小时非侵入更新提醒**：执行 `huma update` 时直接呈现当前语言的更新说明；日常命令基于 24 小时本地缓存向 `stderr` 输出简洁的新版本提醒与核心变更摘要（在 `--json`、`CI`、非 TTY 及 `HUMA_NO_UPDATE_CHECK=1` 环境下自动静默）。
- **CLI 国际化支持（`en` 与 `zh-CN`）**：零依赖中英文界面，支持 `huma lang` / `huma config lang` 持久化设置，并按 `--lang <en|zh-CN>`、`HUMA_LANG`、`config.language` 与系统区域优先级解析，覆盖主要命令输出、更新提醒与双语更新说明。
- **自动化双语 Release Notes**：新增 `CHANGELOG.md` 与发版提取脚本，每次 GitHub Release 自动携带中英文更新说明，供 `huma update` 直接读取展示。
<!-- /lang:zh-CN -->

## [v0.2.1] - 2026-12-01

<!-- lang:en -->
### What's New

- **Zero-server architecture cleanup**: Removed the Huma Host server stack (Cloudflare Worker host, Docker deployment, and server endpoints) in favor of zero-server Cloudflare R2 browser OAuth (`huma mount cloudflare`) and bring-your-own storage backends.
- **Built-in lossless compression and client-side E2E encryption**: Added automatic gzip framing (`HUMACMP1`) and optional `AES-256-GCM` encryption (`HUMAENC1` with `scrypt` key derivation and key verification) via `--passphrase`, `HUMA_PASSPHRASE`, or `HUMA_ENCRYPTION_KEY`, with full backward compatibility for existing uncompressed objects.
- **Six new bidirectional harness adapters**: Added native ingestion and resumable writeback for Antigravity CLI (`agy-cli`), Kimi CLI (`kimi`), ZCode (`zcode`), Pi Coding Agent (`pi`), Pi Desktop (`pi-desktop`), and WorkBuddy (`workbuddy`), expanding native bidirectional support to 9 AI coding harnesses.
- **Security and reliability fixes**: Hardened session ID sanitization against shell injection in writeback launch hints and added SQLite backup safety before writeback.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 更新内容

- **零服务端架构精简**：全面移除 Huma Host 服务端栈（Cloudflare Worker、Docker 与托管接口），聚焦零服务端 Cloudflare R2 浏览器 OAuth 挂载（`huma mount cloudflare`）与自有存储后端。
- **内置无损压缩与客户端端到端加密**：新增默认 gzip 无损帧压缩（`HUMACMP1`）及可选 `AES-256-GCM` 端到端加密（`HUMAENC1`，`scrypt` 密钥派生与密钥指纹校验），支持 `--passphrase`、`HUMA_PASSPHRASE` 和 `HUMA_ENCRYPTION_KEY`，完全向后兼容历史未压缩对象。
- **新增 6 款双向 AI Harness 适配器**：原生支持 Antigravity CLI（`agy-cli`）、Kimi CLI（`kimi`）、ZCode（`zcode`）、Pi Coding Agent（`pi`）、Pi Desktop（`pi-desktop`）和 WorkBuddy（`workbuddy`）的双向摄取与原生可回翻写回，累计支持 9 款主流 AI 编程工具。
- **安全与稳定性加固**：加固写回启动提示中的会话 ID 净化以防止 Shell 注入，并完善 SQLite 写回前自动备份机制。
<!-- /lang:zh-CN -->

## [v0.2.0] - 2026-12-01

<!-- lang:en -->
### What's New

- **Renamed to `huma`**: Rebranded the CLI and npm package (`huma-git`) with isolated `~/.huma/` storage.
- **Zero-server Cloudflare R2 browser OAuth mount**: Added `huma mount cloudflare` to authenticate via browser OAuth, provision or reuse an R2 bucket, bind `cf-r2://`, and auto-pull existing sessions on new machines.
- **Claude Code, Codex CLI, and Antigravity enhancements**: Added native bidirectional adapters for Claude Code (`claude-code`) and Codex CLI (`codex`), experimental Antigravity Desktop native `.pb` + SQLite mirror restore (`--mode native`), and `huma setup antigravity` skill installation.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 更新内容

- **项目更名为 `huma`**：启用 `huma` 命令与 `huma-git` npm 包名，并将本地隔离目录统一迁移至 `~/.huma/`。
- **零服务端 Cloudflare R2 浏览器一键挂载**：新增 `huma mount cloudflare`，通过浏览器 OAuth 登录授权自动创建或复用 R2 存储桶，绑定 `cf-r2://` 并在新设备自动拉取历史会话。
- **Claude Code、Codex CLI 与 Antigravity 增强**：新增 Claude Code（`claude-code`）与 Codex CLI（`codex`）双向原生适配器、Antigravity Desktop 实验性 `.pb` + SQLite 镜像恢复（`--mode native`）及 `huma setup antigravity` Skill 安装命令。
<!-- /lang:zh-CN -->

## [v0.1.1] - 2026-12-01

<!-- lang:en -->
### What's New

- **Single-command second-device onboarding**: Added the `clone` command and automatic remote history adoption so new machines can join an existing session repository in one step.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 更新内容

- **第二台设备一键接入**：新增 `clone` 命令与远端历史自动接管能力，新电脑只需一条命令即可同步既有会话仓库。
<!-- /lang:zh-CN -->

## [v0.1.0] - 2026-12-01

<!-- lang:en -->
### What's New

- **Core Git-native session IR engine and CLI**: Canonical session IR (Zod), cross-machine Git project fingerprinting, isolated session repository, semantic diff, checkpoints, branches, log, and Antigravity adapter.
- **Multi-backend storage and background daemon**: Native Git, zero-dependency WebDAV (`ETag` CAS), native S3/R2 (`Bun.S3Client`), and `rclone://` backends with content-addressed large-file blob storage and auto-sync daemon.
- **Packaging and release distribution**: Cross-compiled standalone binaries (`darwin-arm64`, `darwin-x64`, `linux-x64`, `linux-arm64`), `install.sh` installer with SHA-256 verification, and npm distribution.
<!-- /lang:en -->

---

<!-- lang:zh-CN -->
### 更新内容

- **Git 原生会话 IR 引擎与 CLI**：内置规范会话中间表示（Zod）、跨机器 Git 项目指纹、独立会话仓库、语义 Diff、里程碑、分支、日志及 Antigravity 适配器。
- **多存储后端与后台守护进程**：支持原生 Git、零依赖 WebDAV（`ETag` 原子锁）、原生 S3/R2（`Bun.S3Client`）和 `rclone://` 存储后端，内置内容寻址大文件 Blob 存储与后台自动同步守护进程。
- **跨平台分发与安装**：支持四平台独立单文件二进制交叉编译（`darwin-arm64`、`darwin-x64`、`linux-x64`、`linux-arm64`）、带 SHA-256 校验的 `install.sh` 一键安装脚本及 npm 包发布。
<!-- /lang:zh-CN -->
