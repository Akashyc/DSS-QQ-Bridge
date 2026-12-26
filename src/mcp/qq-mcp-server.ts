/**
 * DSS-QQ-Bridge 标准 stdio MCP Server（零外部依赖，纯 JSON-RPC 2.0）
 *
 * 以 Agent 为中心调度：
 * - Agent 自己调用语音室（dss_tts）或艺术工坊（dss_art_studio）生成本地音频/图片/视频文件
 * - 再由 Agent 主动调用本 MCP 提供的 qq_send_voice / qq_send_image / qq_send_video / qq_send_poke
 *   将结果投递到指定的已开放 QQ 会话。
 *
 * 宿主 MCP 配置示例（DSH / Codex 通用）：
 *   command: "node"
 *   args: ["C:/Workspace/DSS-Soul-System/DSS-QQ-Bridge/dist/src/mcp/qq-mcp-server.js"]
 */

const BRIDGE_BASE = (process.env.DSS_QQ_BRIDGE_URL || 'http://127.0.0.1:3789').replace(/\/+$/, '');

interface JsonRpcRequest {
  jsonrpc?: string;
  id?: string | number | null;
  method: string;
  params?: Record<string, unknown>;
}

const TOOLS = [
  {
    name: 'qq_list_open_sessions',
    description: '查看当前 DSS-QQ-Bridge 中已开放收发的 QQ 会话列表及其 sessionId（如 private:100000001、group:200000001）。',
    inputSchema: {
      type: 'object',
      properties: {},
      additionalProperties: false,
    },
  },
  {
    name: 'qq_send_voice',
    description: '将本机已生成的音频文件（如语音室 dss_tts 生成的 WAV/MP3/OGG/SILK）作为真正的 QQ 语音条发送到指定已开放会话。',
    inputSchema: {
      type: 'object',
      properties: {
        sessionId: { type: 'string', description: '目标 QQ 会话 ID，例如 private:100000001 或 group:200000001' },
        filePath: { type: 'string', description: '本机音频文件绝对路径（如 C:/Workspace/.../DSS-xxx.wav）' },
      },
      required: ['sessionId', 'filePath'],
      additionalProperties: false,
    },
  },
  {
    name: 'qq_send_text',
    description: '向指定已开放 QQ 会话发送一条文字消息（特别适合后台创作子代理在完成画图/视频后，搭配 qq_send_image / qq_send_video 主动汇报成品，无需阻塞主聊天会话）。',
    inputSchema: {
      type: 'object',
      properties: {
        sessionId: { type: 'string', description: '目标 QQ 会话 ID，例如 private:100000001 或 group:200000001' },
        text: { type: 'string', description: '要发送到 QQ 的自然口语文字内容（禁止包含本机磁盘绝对路径）' },
      },
      required: ['sessionId', 'text'],
      additionalProperties: false,
    },
  },
  {
    name: 'qq_send_image',
    description: '将本机图片文件（PNG/JPG/WEBP/GIF）发送到指定已开放 QQ 会话（支持后台创作子代理画完图后直接投递成品，无需占用主会话）。',
    inputSchema: {
      type: 'object',
      properties: {
        sessionId: { type: 'string', description: '目标 QQ 会话 ID' },
        filePath: { type: 'string', description: '本机图片文件绝对路径' },
      },
      required: ['sessionId', 'filePath'],
      additionalProperties: false,
    },
  },
  {
    name: 'qq_send_video',
    description: '将本机视频文件（MP4 等）作为独立消息发送到指定已开放 QQ 会话（支持后台创作子代理渲染完视频后直接投递，无需占用主会话）。',
    inputSchema: {
      type: 'object',
      properties: {
        sessionId: { type: 'string', description: '目标 QQ 会话 ID' },
        filePath: { type: 'string', description: '本机视频文件绝对路径' },
      },
      required: ['sessionId', 'filePath'],
      additionalProperties: false,
    },
  },
  {
    name: 'qq_send_poke',
    description: '在指定已开放 QQ 会话中戳一戳目标用户（OneBot 通道支持时）。',
    inputSchema: {
      type: 'object',
      properties: {
        sessionId: { type: 'string', description: '目标 QQ 会话 ID' },
        userId: { type: 'string', description: '要戳的目标 QQ 号（私聊可省略，默认对方）' },
      },
      required: ['sessionId'],
      additionalProperties: false,
    },
  },
  {
    name: 'qq_collect_sticker',
    description: '自主收藏自定义 QQ 表情包到本地个人表情库（自动按内容去重并保存真实图片/动图）。不需要等用户提醒：聊天中看到有趣、可爱或贴合自己性格的表情包、搜到的新表情、或自己用艺术工坊画的专属表情，均可主动调用收藏。不传 imageUrlOrPath 时自动收藏当前 sessionId 刚收到的自定义表情。',
    inputSchema: {
      type: 'object',
      properties: {
        sessionId: { type: 'string', description: '来源 QQ 会话 ID（留空时需提供 imageUrlOrPath）' },
        name: { type: 'string', description: '给这个自定义表情起的名字，例如「抱礼盒跑路」「委屈猫猫」' },
        emotion: { type: 'string', description: '情绪标签，例如 开心 / 委屈 / 搞怪 / 安慰 / 摆烂' },
        character: { type: 'string', description: '可选：画面中的角色名' },
        tags: { type: 'array', items: { type: 'string' }, description: '可选：补充检索标签列表' },
        imageUrlOrPath: { type: 'string', description: '可选：图片 URL（如 qq_discover_stickers 返回）或本机图片绝对路径；省略则自动取本会话刚收到的图' },
      },
      required: ['name'],
      additionalProperties: false,
    },
  },
  {
    name: 'qq_discover_stickers',
    description: '主动发现/挑选新的 QQ 表情包入库（零第三方小站依赖）：source="qq-favorites" 拉取机器人 QQ 收藏夹里的自定义表情；source="local-folder" 按文件名关键词扫描用户配置的本机表情包目录；source="custom" 检索用户自建的表情包 JSON 接口。拿到喜欢的路径或 URL 后可调 qq_collect_sticker 收藏。',
    inputSchema: {
      type: 'object',
      properties: {
        query: { type: 'string', description: '可选：按文件名/标签筛选关键词（如「摆烂」「开心」「猫猫」）' },
        source: { type: 'string', enum: ['qq-favorites', 'local-folder', 'custom'], description: 'qq-favorites=机器人QQ收藏夹，local-folder=本机表情包文件夹，custom=自建JSON接口' },
        limit: { type: 'number', description: '最多返回多少张（默认 12，上限 24）' },
      },
      additionalProperties: false,
    },
  },
  {
    name: 'qq_search_stickers',
    description: '按关键词或情绪检索已收藏的自定义 QQ 表情包，返回表情 ID、名称、情绪和标签。',
    inputSchema: {
      type: 'object',
      properties: {
        query: { type: 'string', description: '可选：关键词（匹配名称、角色或标签）' },
        emotion: { type: 'string', description: '可选：按情绪筛选' },
      },
      additionalProperties: false,
    },
  },
  {
    name: 'qq_send_sticker',
    description: '从已收藏的自定义 QQ 表情包库中挑选一张，作为真正的 QQ 表情图片发送到指定已开放会话。',
    inputSchema: {
      type: 'object',
      properties: {
        sessionId: { type: 'string', description: '目标 QQ 会话 ID' },
        stickerIdOrName: { type: 'string', description: '已收藏表情的 ID（如 stk_xxx）或名称/关键词' },
      },
      required: ['sessionId', 'stickerIdOrName'],
      additionalProperties: false,
    },
  },
  {
    name: 'qq_manage_sticker',
    description: '纠偏自定义 QQ 表情包的名称/情绪/标签，或删除不合适的自定义表情。',
    inputSchema: {
      type: 'object',
      properties: {
        action: { type: 'string', enum: ['update', 'delete'], description: 'update=修改标注，delete=删除表情' },
        stickerId: { type: 'string', description: '目标表情 ID（如 stk_xxx）' },
        name: { type: 'string', description: 'update 时的新名称' },
        emotion: { type: 'string', description: 'update 时的新情绪' },
        tags: { type: 'array', items: { type: 'string' }, description: 'update 时的新标签列表' },
      },
      required: ['action', 'stickerId'],
      additionalProperties: false,
    },
  },
  {
    name: 'qq_react_emoji',
    description: '给指定 QQ 会话中的某条消息贴表情回应（OneBot set_msg_emoji_like，如 emojiId="76" 点赞 / "66" 爱心）。',
    inputSchema: {
      type: 'object',
      properties: {
        sessionId: { type: 'string', description: '目标 QQ 会话 ID' },
        messageId: { type: 'string', description: '要贴表情的原消息 ID' },
        emojiId: { type: 'string', description: 'QQ 表情 ID（数字字符串，例如 "76" 点赞、"66" 爱心）' },
      },
      required: ['sessionId', 'messageId', 'emojiId'],
      additionalProperties: false,
    },
  },
];

function writeMessage(msg: Record<string, unknown>): void {
  process.stdout.write(`${JSON.stringify({ jsonrpc: '2.0', ...msg })}\n`);
}

async function handleToolCall(name: string, args: Record<string, unknown>): Promise<{ text: string; isError?: boolean }> {
  try {
    if (name === 'qq_list_open_sessions') {
      const res = await fetch(`${BRIDGE_BASE}/api/tools/sessions`, { signal: AbortSignal.timeout(8000) });
      const data = (await res.json()) as { ok?: boolean; sessions?: unknown[] };
      return { text: JSON.stringify(data.sessions ?? [], null, 2) };
    }

    if (name === 'qq_collect_sticker') {
      const res = await fetch(`${BRIDGE_BASE}/api/tools/collect-sticker`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(args),
        signal: AbortSignal.timeout(20_000),
      });
      const data = (await res.json()) as { ok?: boolean; detail?: string; sticker?: unknown };
      return {
        text: data.ok ? `${data.detail}\n${JSON.stringify(data.sticker)}` : data.detail || '收藏失败',
        isError: !data.ok,
      };
    }

    if (name === 'qq_search_stickers') {
      const res = await fetch(`${BRIDGE_BASE}/api/tools/search-stickers`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(args),
        signal: AbortSignal.timeout(8000),
      });
      const data = (await res.json()) as { ok?: boolean; stickers?: unknown[] };
      return { text: JSON.stringify(data.stickers ?? [], null, 2) };
    }

    if (name === 'qq_discover_stickers') {
      const res = await fetch(`${BRIDGE_BASE}/api/tools/discover-stickers`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(args),
        signal: AbortSignal.timeout(15_000),
      });
      const data = (await res.json()) as { ok?: boolean; items?: unknown[]; detail?: string };
      return {
        text: data.ok ? `${data.detail}\n${JSON.stringify(data.items ?? [], null, 2)}` : data.detail || '搜索表情包失败',
        isError: !data.ok,
      };
    }

    if (name === 'qq_send_sticker') {
      const res = await fetch(`${BRIDGE_BASE}/api/tools/send-sticker`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(args),
        signal: AbortSignal.timeout(20_000),
      });
      const data = (await res.json()) as { ok?: boolean; detail?: string };
      return { text: data.detail || (data.ok ? '自定义表情已发送' : '发送失败'), isError: !data.ok };
    }

    if (name === 'qq_react_emoji') {
      const res = await fetch(`${BRIDGE_BASE}/api/tools/react-emoji`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(args),
        signal: AbortSignal.timeout(8000),
      });
      const data = (await res.json()) as { ok?: boolean; detail?: string };
      return { text: data.detail || (data.ok ? '已贴表情' : '贴表情失败'), isError: !data.ok };
    }

    if (name === 'qq_send_text') {
      const res = await fetch(`${BRIDGE_BASE}/api/tools/send-text`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          sessionId: String(args.sessionId || ''),
          text: String(args.text || ''),
        }),
        signal: AbortSignal.timeout(15_000),
      });
      const data = (await res.json()) as { ok?: boolean; detail?: string };
      return { text: data.detail || (data.ok ? '文字消息已发送' : '发送失败'), isError: !data.ok };
    }

    if (name === 'qq_manage_sticker') {
      const res = await fetch(`${BRIDGE_BASE}/api/tools/manage-sticker`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(args),
        signal: AbortSignal.timeout(8000),
      });
      const data = (await res.json()) as { ok?: boolean; detail?: string };
      return { text: data.detail || (data.ok ? '操作成功' : '操作失败'), isError: !data.ok };
    }

    const kindMap: Record<string, 'voice' | 'image' | 'video' | 'poke'> = {
      qq_send_voice: 'voice',
      qq_send_image: 'image',
      qq_send_video: 'video',
      qq_send_poke: 'poke',
    };
    const kind = kindMap[name];
    if (!kind) {
      return { text: `未知工具：${name}`, isError: true };
    }

    const res = await fetch(`${BRIDGE_BASE}/api/tools/send-media`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        sessionId: String(args.sessionId || ''),
        kind,
        filePath: args.filePath ? String(args.filePath) : undefined,
        targetUserId: args.userId ? String(args.userId) : undefined,
      }),
      signal: AbortSignal.timeout(30_000),
    });
    const data = (await res.json()) as { ok?: boolean; detail?: string; messageId?: string };
    return {
      text: data.detail || (data.ok ? '发送成功' : '发送失败'),
      isError: !data.ok,
    };
  } catch (err) {
    return {
      text: `调用 DSS-QQ-Bridge (${BRIDGE_BASE}) 失败，请确认桥接服务正在运行：${err instanceof Error ? err.message : String(err)}`,
      isError: true,
    };
  }
}

let buf = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (chunk: string) => {
  buf += chunk;
  const lines = buf.split(/\r?\n/);
  buf = lines.pop() ?? '';
  for (const raw of lines) {
    const line = raw.trim();
    if (!line) continue;
    void processLine(line);
  }
});

async function processLine(line: string): Promise<void> {
  let req: JsonRpcRequest;
  try {
    req = JSON.parse(line) as JsonRpcRequest;
  } catch {
    return;
  }

  if (req.id === undefined || req.id === null) {
    // notification (如 notifications/initialized) 无需回复
    return;
  }

  if (req.method === 'initialize') {
    writeMessage({
      id: req.id,
      result: {
        protocolVersion: '2024-11-05',
        capabilities: { tools: {} },
        serverInfo: { name: 'dss-qq-bridge', version: '0.1.0' },
      },
    });
    return;
  }

  if (req.method === 'tools/list') {
    writeMessage({ id: req.id, result: { tools: TOOLS } });
    return;
  }

  if (req.method === 'tools/call') {
    const params = (req.params ?? {}) as { name?: string; arguments?: Record<string, unknown> };
    const out = await handleToolCall(String(params.name || ''), params.arguments ?? {});
    writeMessage({
      id: req.id,
      result: {
        content: [{ type: 'text', text: out.text }],
        isError: Boolean(out.isError),
      },
    });
    return;
  }

  writeMessage({
    id: req.id,
    error: { code: -32601, message: `Method not found: ${req.method}` },
  });
}
