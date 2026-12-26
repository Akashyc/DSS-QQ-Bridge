# DSS-QQ-Bridge

本仓提供 [07 QQ桥接](../DSS-Soul-Docs/02-业务模块/07-QQ桥接/架构设计.md)的独立原型。按 [Nexus 整合设计](../DSS-Soul-Docs/01-主系统/系统架构.md#07-至-09-如何协作)，账号、会话和投递管理界面将在探索鲸影终端内重做。整合版[沿用已接入的宿主配置](../DSS-Soul-Docs/01-主系统/操作终端/双宿主操作终端.md#每套宿主配置只接一次-nexus)，启用模块即提供 QQ 工具和会话适配。下文的独立控制台、DSH 插件安装和 MCP 配置仅用于当前原型。

**设计原则：一切以宿主里的 Agent 为中心。**
- 桥内**不选模型、不碰模型 API Key、不直连语音室或艺术工坊**，也不自动连接外部服务。
- 桥负责把 QQ 消息（含多模态原图、引用原图、语音转写、合并转发、系统表情）送进宿主真实工作区与会话，保护本人权限与群隔离，并向 Agent 提供标准 [11 个 QQ stdio MCP 工具](src/mcp/qq-mcp-server.ts)。

## 核心能力

1. **双协议 QQ 接入与断线重连**
   - **外部 OneBot v11 正向 WebSocket**（`src/adapters/onebot-v11.ts`）：`get_login_info` 账号核验、`get_friend_list`/`get_group_list` 通讯录同步、QQ 系统小黄脸双向转换、自定义表情包采集与发送、入站语音转写（`fetch_ptt_text` / `get_record` / 可选 ASR 兜底）、入站图片与纯图引用缓存（16 MiB 限额）、合并转发解析（`get_forward_msg`）、撤回更正（`group_recall`/`friend_recall`）、贴表情回应（`set_msg_emoji_like`）、指数退避自动重连。
   - **腾讯官方 QQ 机器人 SDK 接入器**（`src/adapters/official-qq.ts`）：`AppID` / `AppSecret` 鉴权与 Gateway 自动重连。
2. **多宿主驱动与工作区直绑**
   - **DSH Desktop 会话接入器**（`dsh-connector/` `v0.2.4` + `src/drivers/dsh-connector-driver.ts`）：直接拉取 DSH Desktop 真实工作区与真实会话名称、SSE 流式多步骤实时先发过渡句（`/turn-stream`）、原生多模态图片直喂、原生回合中断（`/cancel`）。
   - **Codex App Server 驱动**（`src/drivers/codex-app-server-driver.ts`）与 **DSH CLI 备用驱动**（`src/drivers/dsh-headless-driver.ts`）。
3. **Agent 专属 QQ MCP 工具集（`src/mcp/qq-mcp-server.ts`）**
   - `qq_list_open_sessions`、`qq_send_voice`、`qq_send_image`、`qq_send_video`、`qq_send_poke`、`qq_react_emoji`、`qq_collect_sticker`、`qq_discover_stickers`、`qq_search_stickers`、`qq_send_sticker`、`qq_manage_sticker`。
4. **群聊稳定性与数据安全**
   - 同会话严格串行队列（防同群并发串台）、本人称呼隔离（绝不把 QQ 网名当名字误导 Agent）、仅本人生效斜杠命令（`/new`、`/status`、`/bind`、`/stop`、`/close`、`/isbot`、`/notbot`、`/help`）。
   - 凭据独立存于本地 `data/credentials.local.json`，24 小时去重与回执存于 `data/dedupe-receipts.json`（均已在 `.gitignore` 中排除）。
5. **5 入口明/暗双主题工作台（`public/index.html`）**
   - 概览与向导、账号与工作区、会话与规则（支持备注/分组/星标收藏/批量勾选与规则试算）、QQ 工具与表情、实时流与日志（纯只读）。

## 快速启动

```powershell
cd C:\Workspace\DSS-Soul-System\DSS-QQ-Bridge
pnpm install
pnpm run build
pnpm start
```

浏览器打开 `http://127.0.0.1:3789`。

### 安装 DSH Desktop 轻量接入插件

```powershell
dsh plugin --profile desktop add file:C:/Workspace/DSS-Soul-System/DSS-QQ-Bridge/dsh-connector
```

安装后彻底退出并重开 DSH Desktop，即可在工作台拉取真实工作区与会话名称。
