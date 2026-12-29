# DSS-QQ-Bridge

本仓提供 [07 QQ桥接](../DSS-Soul-Docs/02-业务模块/07-QQ桥接/架构设计.md)的独立原型。按 [Nexus 整合设计](../DSS-Soul-Docs/01-主系统/系统架构.md#07-至-09-如何协作)，账号、会话和投递管理界面将在探索鲸影终端内重做。整合版[沿用已接入的宿主配置](../DSS-Soul-Docs/01-主系统/操作终端/双宿主操作终端.md#每套宿主配置只接一次-nexus)，启用模块即提供 QQ 工具和会话适配。下文的独立控制台、DSH 插件安装和 MCP 配置仅用于当前原型。

**设计原则：一切以宿主里的 Agent 为中心。**
- 桥内**不选模型、不碰模型 API Key、不直连语音室或艺术工坊**，也不自动连接外部服务。
- 桥负责把 QQ 消息（含多模态原图、引用原图、语音转写、合并转发、系统表情）送进宿主真实工作区与会话，保护本人权限与群隔离，并向 Agent 提供 [12 个 QQ stdio MCP 工具](src/mcp/qq-mcp-server.ts)。

## 核心能力

1. **双协议 QQ 接入与断线重连**
   - **外部 OneBot v11 正向 WebSocket**（`src/adapters/onebot-v11.ts`）：`get_login_info` 账号核验、`get_friend_list`/`get_group_list` 通讯录同步、QQ 系统小黄脸双向转换、自定义表情包采集与发送、入站语音转写（`fetch_ptt_text` / `get_record` / 可选 ASR 兜底）、入站图片与纯图引用缓存（16 MiB 限额）、合并转发解析（`get_forward_msg`）、撤回更正（`group_recall`/`friend_recall`）、贴表情回应（`set_msg_emoji_like`）、指数退避自动重连。
   - **腾讯官方 QQ 机器人 SDK 接入器**（`src/adapters/official-qq.ts`）：`AppID` / `AppSecret` 鉴权与 Gateway 自动重连。
2. **多宿主驱动与工作区直绑**
   - **DSH Desktop 会话接入器**（`dsh-connector/` `v0.2.4` + `src/drivers/dsh-connector-driver.ts`）：直接拉取 DSH Desktop 真实工作区与真实会话名称、SSE 流式多步骤实时先发过渡句（`/turn-stream`）、原生多模态图片直喂、原生回合中断（`/cancel`）。
   - **Codex App Server 驱动**（`src/drivers/codex-app-server-driver.ts`）与 **DSH CLI 备用驱动**（`src/drivers/dsh-headless-driver.ts`）。
3. **Agent 专属 QQ MCP 工具集（`src/mcp/qq-mcp-server.ts`）**
   - `qq_list_open_sessions`、`qq_send_text`、`qq_send_voice`、`qq_send_image`、`qq_send_video`、`qq_send_poke`、`qq_react_emoji`、`qq_collect_sticker`、`qq_discover_stickers`、`qq_search_stickers`、`qq_send_sticker`、`qq_manage_sticker`。
4. **群聊稳定性与数据安全**
   - 同会话严格串行队列（防同群并发串台）、本人称呼隔离（绝不把 QQ 网名当名字误导 Agent）、仅本人生效斜杠命令（`/new`、`/status`、`/bind`、`/stop`、`/close`、`/isbot`、`/notbot`、`/help`）。
   - 凭据独立存于本地 `data/credentials.local.json`，24 小时去重与回执存于 `data/dedupe-receipts.json`（均已在 `.gitignore` 中排除）。
5. **5 入口明/暗双主题工作台（`public/index.html`）**
   - 概览与向导、账号与工作区、会话与规则（支持备注/分组/星标收藏/批量勾选与规则试算）、QQ 工具与表情、实时流与日志（含作品投递状态和停止投递）。

## 群权限和作品投递

- 同一群和同一私聊对象按机器人账号分开。旧配置中明确保存的空名单沿用全群范围，非空名单沿用仅选定成员。选中「仅选定成员」后移除最后一人会暂停普通接话，切回全群需明确确认。旧短会话编号只在唯一匹配时可用，无法确认账号的绑定不复用。
- 在账号默认设置登记宿主已获准的生图或视频工作流，在目标会话开启对应的本人请求及后台派发。只有已核实的本人可发起，群内作品对全群可见。工作流名称由本机配置，实际提供方和子代理运行情况仍取决于宿主。
- 桥在把请求交给宿主之前登记任务。发送工具使用原会话 `sessionId` 和本轮或该任务的 `deliveryId`。这些编号由宿主适配器交给 Agent，用户无需填写。查到已开放会话不会获得发送权限。共享进程不能仅凭会话号发送。旧调用方在单任务独享的 stdio 进程内，可由宿主同时设置 `DSS_QQ_SESSION_ID` 与 `DSS_QQ_DELIVERY_ID`，只允许交付该会话的原任务，其他会话和已失效编号均被拒绝。
- 在 QQ 引用原请求说「别发了」，或在「实时流与日志」停止投递。尚未交给接入端的结果会被拦下，生成的作品留在本机。已交出的结果据实显示接口接受、失败或未知。接入端上报撤回时，清理桥内的相关上下文并拦下依赖该消息的待发结果，已交给宿主的历史不会自动删除。
- 桥只保存必要的任务关联和回执，不保存创作正文。重启后旧任务不会重派。重连时仅对有原消息编号且能确认机器人和通道的 OneBot 回执作只读核对，不能确认的仍显示未知，不自动补发。沙盒计时器仅用于模拟，不向 QQ 发送作品。

## 多轮预演和任务操作

- 在「会话与规则」选中目标会话，使用「单轮试算」或「追加一轮」。虚构不同成员、消息间隔、同群机器人及引用行号，一次最多 40 轮。勾选 @ 只点名当前机器人，取消后可用共同唤醒词观察冲突。预演只读取规则，记录在本页内存，不读真实私聊、调用模型或接入 QQ。
- 桥按发言人、明确的 `#话题#` 和已配置关注词区分跟聊与上下文。引用单独处理，创作时只取核实过的同会话原文。当前按显式标识判断话题，无法辨识所有没有标记的语义转折，宿主已持有的历史也不会自动删除。
- 使用原会话中本人发出的命令，或在「实时流与日志」选择具体作品。编号取自 `/tasks`，与群内其他人的身份无关。任务状态和投递状态分别显示。多件作品同时匹配时先暂停候选，选中一件后其余仍需明确恢复。

| 本人命令 | 结果 |
| --- | --- |
| `/tasks` | 查询原账号、原会话、本人的最近 10 件任务 |
| `/edit 编号 完整请求` | 仅修改尚未交给宿主的同类请求，引用和目标保持原样 |
| `/hold 编号` | 停止投递。未派发的任务直接移出队列，已提交的允许继续生成 |
| `/cancel 编号` | 先停投。若仍可定位到原宿主执行回合，再发出中断请求。子代理已独立执行时不打断下一轮，不声称工坊已停 |
| `/resume 编号` | 继续处理选择待定的候选，重新核实原许可。已停投的作品不会复活，先前被拦下的成品不自动重发 |

## 媒体交付条件

影像室导出的带独立字幕轨 MP4 会被拦下并说明原因。需要交付无字幕版本时，在原视频上仅选择配音，另存并核实这一版后再选用。表情 PNG 也需要按原会话和本次任务选定，试镜时的本地导出不代表允许发送。

- 由提供方将明确选中的成品放入 `<输出根>/<deliveryId>/` 下，使用原回合或后台任务各自的编号，保留工坊原件。输出根默认是本机状态目录旁的 `delivery-output` 子目录，例如 `data/delivery-output`，可用 `DSS_QQ_OUTPUT_ROOT` 指定。桥不会扫描其他工程。外部工坊的正式作业登记和版本联动仍待实现。
- `qq_send_voice`、`qq_send_image`、`qq_send_video` 使用明确的文件名或专属输出目录下的绝对路径。可带入已选版本的 `selectedVersion`（文件 SHA-256 小写十六进制）。目录外文件、链接、类型错误、截断、超限或版本不符会被拦下。当前回合的语音和图片自动补发同样检查来源，遇到多个候选不会猜测版本。收到的表情、发现的素材也受原会话和回合约束。
- 语音和图片各限 16 MiB，视频限 32 MiB，原件和副本均检查。普通静态 PNG 和 16 位 PCM WAV 使用本机校验器。其他受支持的文件需要 `ffmpeg` 和 `ffprobe`，可放在 PATH 中或由 `DSS_QQ_FFMPEG_DIR` 指向两者所在目录。工具缺失或媒体不可解码时拦下，不自动安装依赖。
- 图像支持 PNG、JPEG、WebP 和 GIF，语音支持 WAV、MP3、OGG、Opus、M4A 和 AMR，视频支持 MP4 和 MOV。视频允许原本无声或单音轨，转为 H.264 MP4，复核帧数、时长及音轨。外发副本清除文件元数据和私人生成参数，无法去除画面、文字水印或声音中已有的信息。远端接入使用副本数据，本机路径模式只把临时副本交给同机 OneBot，结束后清理副本。
- 运行自动回归时，若没有配置 FFmpeg 且 PATH 中也不可用，转码用例会明确标为跳过。要验证完整媒体链路，请在测试进程中设置上述工具目录。

使用 `pnpm run test` 和 `pnpm run build` 验证独立工程。自动用例使用模拟宿主和本机回环网关，真实账号、实际创作及长期断线场景仍需独立联调。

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
