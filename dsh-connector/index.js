import http from 'node:http';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

export const name = 'dss-qq-bridge-dsh-connector';
// Cordis 4 要求数组形式声明必需依赖；workspaceRegistry 按需动态探测，避免缺服务时挂起插件启动
export const inject = ['sessionController'];

function getService(ctx, serviceName) {
  try {
    if (typeof ctx?.get === 'function') {
      const value = ctx.get(serviceName);
      if (value !== undefined) return value;
    }
  } catch {
    // ignore
  }
  try {
    return ctx?.[serviceName];
  } catch {
    return undefined;
  }
}

function readJson(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      try {
        const raw = Buffer.concat(chunks).toString('utf8').trim();
        resolve(raw ? JSON.parse(raw) : {});
      } catch (err) {
        reject(err);
      }
    });
    req.on('error', reject);
  });
}

function sendJson(res, status, data) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(data));
}

function extractTextFromContent(content) {
  if (typeof content === 'string') return content.trim();
  if (!Array.isArray(content)) return '';
  const parts = [];
  for (const block of content) {
    if (!block || typeof block !== 'object') continue;
    if (block.type === 'thinking' || block.type === 'reasoning' || block.type === 'tool_use' || block.type === 'tool_result') {
      continue;
    }
    if ((block.type === 'text' || block.type === 'output_text') && typeof block.text === 'string' && block.text.trim()) {
      parts.push(block.text.trim());
    }
  }
  return parts.join('\n').trim();
}

function extractTextFromAssistantOutput(output) {
  if (!output) return '';
  const rawList = Array.isArray(output.records)
    ? [...output.records].reverse()
    : Array.isArray(output.messages)
      ? output.messages
      : Array.isArray(output)
        ? output
        : [];

  const parts = [];
  for (const item of rawList) {
    const ev = item?.type === 'event' ? item.event : item;
    if (!ev || typeof ev !== 'object') continue;
    const candidates = [
      ev?.data?.message?.content,
      ev?.data?.content,
      ev?.message?.content,
      ev?.content,
      ev?.data?.text,
      ev?.text,
    ];
    for (const c of candidates) {
      const txt = extractTextFromContent(c);
      if (txt) {
        parts.push(txt);
        break;
      }
    }
  }
  return parts.join('\n\n').trim();
}

function extractAssistantStepFromEvent(ev) {
  if (!ev || typeof ev !== 'object') return '';
  const msg = ev?.data?.message || ev?.message;
  if (msg && typeof msg === 'object') {
    if (msg.role && msg.role !== 'assistant') return '';
    if (msg.source?.kind && msg.source.kind !== 'model') return '';
    return extractTextFromContent(msg.content);
  }
  if (typeof ev.type === 'string' && ev.type.includes('assistant')) {
    return extractTextFromContent(ev?.data?.content ?? ev?.content ?? ev?.data?.text ?? ev?.text);
  }
  return '';
}

// DSH 的 state.cursor 是已提交的最后一项，Session.seq 和 readEvents 的右端都是下一项。
function followAssistantSteps(session, checkSession, afterSeq, requestId, sendStep) {
  if (typeof session?.readEvents !== 'function') {
    // 兼容只公开同步事件数组的旧宿主。
    return async (waited) => {
      checkSession();
      const events = session?.events;
      if (Array.isArray(events)) {
        for (const ev of events) {
          if (typeof ev?.seq === 'number' && ev.seq <= afterSeq) continue;
          sendStep(ev);
        }
      }
      return waited?.output;
    };
  }

  let next = afterSeq + 1;
  let turn;
  let mine = false;
  const replies = new Set();
  return async (waited) => {
    checkSession();
    const end = Number.isSafeInteger(waited?.state?.cursor) ? waited.state.cursor + 1 : session.seq;
    const events = end > next ? await session.readEvents(next, end) : [];
    checkSession();
    for (const ev of events) {
      if (ev.seq !== next) throw new Error('DSH 会话事件不连续。');
      next++;
      if (!session.isOwnSeq(ev.seq)) continue;
      const { type, data } = ev;
      if (type === 'turn/start') {
        turn = data.turn;
        mine = false;
      } else if (type === 'turn/end') {
        turn = undefined;
      } else if (type === 'user/message' && ev.surfaceOp === 'append' && data.source?.kind === 'user') {
        // 同一会话还可能在处理别的请求。只接本次 prompt，混入其他用户输入时停止转发。
        if (data.source.rpcId === requestId) mine = true;
        else turn = undefined;
      } else if (type === 'assistant/message' && mine && turn !== undefined && data.turn === turn) {
        const msg = data.message;
        if (ev.surfaceOp !== 'append' || data.interrupted || msg?.role !== 'assistant' || msg.source?.kind !== 'model') continue;
        replies.add(ev.seq);
        // 只有工具调用前的可见文字是过渡句，终稿留给 done。
        if (Array.isArray(msg.content) && msg.content.some((part) => part.type === 'tool-call')) sendStep(ev);
      }
    }
    const output = waited?.output;
    if (!Array.isArray(output?.records)) return output;
    return { ...output, records: output.records.filter((row) => replies.has((row.type === 'event' ? row.event : row).seq)) };
  };
}

function extractRemainingAssistantText(output, sentSeqs, sentTexts) {
  if (!output) return '';
  const rawList = Array.isArray(output.records)
    ? [...output.records].reverse()
    : Array.isArray(output.messages)
      ? output.messages
      : Array.isArray(output)
        ? output
        : [];

  const parts = [];
  for (const item of rawList) {
    const ev = item?.type === 'event' ? item.event : item;
    if (!ev || typeof ev !== 'object') continue;
    if (typeof ev.seq === 'number' && sentSeqs.has(ev.seq)) continue;
    const candidates = [
      ev?.data?.message?.content,
      ev?.data?.content,
      ev?.message?.content,
      ev?.content,
      ev?.data?.text,
      ev?.text,
    ];
    for (const c of candidates) {
      const txt = extractTextFromContent(c);
      if (txt) {
        if (!sentTexts.has(txt)) {
          sentTexts.add(txt);
          parts.push(txt);
        }
        break;
      }
    }
  }
  return parts.join('\n\n').trim();
}

const AUDIO_EXT_RE = /\.(?:wav|mp3|ogg|opus|m4a|silk|amr)$/i;
const IMAGE_EXT_RE = /\.(?:png|jpe?g|webp|gif)$/i;
const GENERATED_IMG_HINT_RE = /(?:[\\/]|^)(?:outputs?|generated|art[-_]?studio|gallery|renders?|exports?)[\\/]/i;
const EXCLUDED_BRIDGE_DIR_RE = /(?:[\\/])data[\\/](?:media-cache|stickers)(?:[\\/]|$)/i;

function normalizeLocalMediaPath(raw) {
  if (typeof raw !== 'string') return '';
  let s = raw.trim().replace(/^<+|>+$/g, '').replace(/^['"]|['"]$/g, '').trim();
  if (!s || /^https?:\/\//i.test(s) || /^data:/i.test(s)) return '';
  if (/^file:\/\//i.test(s)) {
    s = s.replace(/^file:\/\//i, '');
    if (/^\/[A-Za-z]:[\\/]/.test(s)) s = s.slice(1);
  }
  try {
    if (/%[0-9a-fA-F]{2}/.test(s)) s = decodeURIComponent(s);
  } catch {
    // 保留原始路径
  }
  if (!/^(?:[A-Za-z]:[\\/]|\/)/.test(s)) return '';
  if (EXCLUDED_BRIDGE_DIR_RE.test(s)) return '';
  try {
    const resolved = path.resolve(s);
    if (!fs.existsSync(resolved)) return '';
    const stat = fs.statSync(resolved);
    if (!stat.isFile() || stat.size <= 0 || stat.size > 32 * 1024 * 1024) return '';
    return resolved;
  } catch {
    return '';
  }
}

function collectMediaFromText(text, outMap, options = {}) {
  if (typeof text !== 'string' || !text.trim()) return;
  const allowMarkdownImages = Boolean(options.allowMarkdownImages);
  const allowGeneratedImages = Boolean(options.allowGeneratedImages);

  const pushCandidate = (rawPath, fromMarkdown) => {
    const resolved = normalizeLocalMediaPath(rawPath);
    if (!resolved) return;
    const key = resolved.toLowerCase();
    if (outMap.has(key)) return;
    if (AUDIO_EXT_RE.test(resolved)) {
      outMap.set(key, { kind: 'voice', localPath: resolved });
    } else if (IMAGE_EXT_RE.test(resolved)) {
      if ((fromMarkdown && allowMarkdownImages) || (allowGeneratedImages && GENERATED_IMG_HINT_RE.test(resolved))) {
        outMap.set(key, { kind: 'image', localPath: resolved });
      }
    }
  };

  // 1. Markdown 本地文件链接：[语音文件 WAV](C:/.../DSS-xxx.wav) 或 [图](<C:/.../a.png>)
  const mdRe = /\[[^\]]*\]\((<?([^)\r\n<>"]+)>?)\)/g;
  let m;
  while ((m = mdRe.exec(text)) !== null) {
    pushCandidate(m[2], true);
  }

  // 2. JSON / 纯文本里的本机音频路径（如语音室 MCP 返回结构）
  const bareAudioRe = /(?:file:\/\/\/)?[A-Za-z]:[\\/][^\s"'<>)\]]+\.(?:wav|mp3|ogg|opus|m4a|silk|amr)/gi;
  while ((m = bareAudioRe.exec(text)) !== null) {
    pushCandidate(m[0], false);
  }

  if (allowGeneratedImages) {
    const bareImgRe = /(?:file:\/\/\/)?[A-Za-z]:[\\/][^\s"'<>)\]]+\.(?:png|jpe?g|webp|gif)/gi;
    while ((m = bareImgRe.exec(text)) !== null) {
      pushCandidate(m[0], false);
    }
  }
}

function collectMediaFromUnknown(value, outMap, options, depth = 0) {
  if (value == null || depth > 5) return;
  if (typeof value === 'string') {
    collectMediaFromText(value, outMap, options);
    return;
  }
  if (Array.isArray(value)) {
    for (const item of value) collectMediaFromUnknown(item, outMap, options, depth + 1);
    return;
  }
  if (typeof value === 'object') {
    for (const [k, v] of Object.entries(value)) {
      if (k === 'data' && typeof v === 'string' && v.length > 1024) continue; // 跳过 base64 二进制块
      collectMediaFromUnknown(v, outMap, options, depth + 1);
    }
  }
}

/**
 * 扫描本轮（seq > afterSeq）的工具返回结果与助手输出，拾取新生成的本机音频/成品图片路径。
 * 严格跳过普通用户入站文本，绝不回声用户发来的入站图或表情库文件。
 */
function extractTurnGeneratedMedia(liveEvents, waitedOutput, afterSeq) {
  const found = new Map();
  const eventsToScan = [];

  if (Array.isArray(liveEvents)) {
    for (const ev of liveEvents) {
      if (!ev || typeof ev !== 'object') continue;
      if (typeof ev.seq === 'number' && ev.seq <= afterSeq) continue;
      eventsToScan.push(ev);
    }
  }

  const rawList = Array.isArray(waitedOutput?.records)
    ? waitedOutput.records
    : Array.isArray(waitedOutput?.messages)
      ? waitedOutput.messages
      : [];
  for (const item of rawList) {
    const ev = item?.type === 'event' ? item.event : item;
    if (ev && typeof ev === 'object') eventsToScan.push(ev);
  }

  for (const ev of eventsToScan) {
    const msg = ev?.data?.message || ev?.message;
    const evType = typeof ev?.type === 'string' ? ev.type.toLowerCase() : '';

    if (msg && typeof msg === 'object') {
      const role = String(msg.role || '').toLowerCase();
      if (role === 'tool' || evType.includes('tool')) {
        collectMediaFromUnknown(msg.content, found, { allowMarkdownImages: true, allowGeneratedImages: true });
      } else if (role === 'user') {
        // 仅检查挂在 user 消息里的 tool_result 块，严格跳过用户的入站 text
        if (Array.isArray(msg.content)) {
          for (const block of msg.content) {
            if (block && typeof block === 'object' && block.type === 'tool_result') {
              collectMediaFromUnknown(block.content ?? block.output ?? block.result, found, {
                allowMarkdownImages: true,
                allowGeneratedImages: true,
              });
            }
          }
        }
      } else if (role === 'assistant') {
        const txt = extractTextFromContent(msg.content);
        collectMediaFromText(txt, found, { allowMarkdownImages: true, allowGeneratedImages: false });
      }
      continue;
    }

    if (evType.includes('tool')) {
      collectMediaFromUnknown(ev?.data ?? ev?.result ?? ev?.output ?? ev?.content, found, {
        allowMarkdownImages: true,
        allowGeneratedImages: true,
      });
    }
  }

  return Array.from(found.values());
}

function buildPromptContent(text, images) {
  const blocks = [{ type: 'text', text }];
  if (!Array.isArray(images) || images.length === 0) return blocks;
  const maxBytes = 16 * 1024 * 1024;
  for (const img of images.slice(0, 4)) {
    const p = typeof img?.localPath === 'string' ? img.localPath.trim() : '';
    if (!p || !fs.existsSync(p)) continue;
    try {
      const stat = fs.statSync(p);
      if (!stat.isFile() || stat.size <= 0 || stat.size > maxBytes) continue;
      const b64 = fs.readFileSync(p).toString('base64');
      const mediaType = typeof img.mimeType === 'string' && img.mimeType.startsWith('image/')
        ? img.mimeType
        : p.toLowerCase().endsWith('.png')
          ? 'image/png'
          : p.toLowerCase().endsWith('.webp')
            ? 'image/webp'
            : p.toLowerCase().endsWith('.gif')
              ? 'image/gif'
              : 'image/jpeg';
      blocks.push({
        type: 'image',
        source: {
          type: 'base64',
          media_type: mediaType,
          data: b64,
        },
      });
    } catch {
      // 单张图片读取失败不影响文字消息送出
    }
  }
  return blocks;
}

async function promptWithImageFallback(controller, sessionId, requestId, text, images, signal) {
  const content = buildPromptContent(text, images);
  try {
    await controller.prompt({ sessionId, requestId, content }, signal);
    return requestId;
  } catch (err) {
    if (content.length > 1) {
      // 若当前模型或宿主版本不接受 image block，自动回退纯文本（内含本地图片路径）
      const fallbackId = `${requestId}_txt`;
      await controller.prompt(
        { sessionId, requestId: fallbackId, content: [{ type: 'text', text }] },
        signal,
      );
      return fallbackId;
    }
    throw err;
  }
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function workspaceMemberIds(entity) {
  if (!entity || typeof entity !== 'object') return [];
  if (Array.isArray(entity.record?.sessionIds)) return entity.record.sessionIds.map(String);
  if (Array.isArray(entity.sessionIds)) return entity.sessionIds.map(String);
  if (typeof entity.sessionIds === 'function') {
    try {
      const val = entity.sessionIds();
      if (Array.isArray(val)) return val.map(String);
    } catch {
      // ignore
    }
  }
  return [];
}

function readWorkspaces(ctx) {
  const reg = getService(ctx, 'workspaceRegistry');
  if (!reg || typeof reg.list !== 'function') return [];
  const envs = reg.environments;
  let list = [];
  try {
    list = reg.list() || [];
  } catch {
    return [];
  }
  return list.map((w) => {
    let dirPath = typeof w.path === 'string' ? w.path : '';
    if (!dirPath) {
      try {
        dirPath = envs?.mainDirectory?.(w.defaultEnvironmentId) || '';
      } catch {
        dirPath = '';
      }
    }
    return {
      workspaceId: String(w.id),
      title: String(w.title || w.name || dirPath || w.id),
      path: String(dirPath),
      sessionIds: workspaceMemberIds(w),
    };
  });
}

export function apply(ctx, config = {}) {
  const port = Number(config.port || process.env.DSS_QQ_DSH_PORT || 3790);
  const host = '127.0.0.1';
  const authToken = config.token || process.env.DSS_QQ_DSH_TOKEN || '';

  const server = http.createServer(async (req, res) => {
    try {
      if (authToken && req.headers.authorization !== `Bearer ${authToken}`) {
        return sendJson(res, 401, { ok: false, error: 'Unauthorized' });
      }

      const url = new URL(req.url || '/', `http://${host}:${port}`);
      const pathname = url.pathname;
      const method = req.method || 'GET';
      const controller = getService(ctx, 'sessionController');

      if (method === 'GET' && pathname === '/health') {
        return sendJson(res, 200, {
          ok: true,
          host: 'dsh-desktop',
          plugin: name,
          version: '0.2.4',
          sessionControllerReady: Boolean(controller),
          workspaceRegistryReady: Boolean(getService(ctx, 'workspaceRegistry')),
          sessionProjectionsReady: Boolean(getService(ctx, 'sessionProjections')),
          supportsTurnStream: true,
          supportsMultimodalImages: true,
        });
      }

      if (!controller) {
        return sendJson(res, 503, { ok: false, error: 'DSH sessionController 尚未就绪' });
      }

      // 0. 拉取 DSH Desktop 中真实存在的工作区列表（名称、主目录、旗下会话 ID）
      if (method === 'GET' && pathname === '/workspaces') {
        const items = readWorkspaces(ctx);
        return sendJson(res, 200, { ok: true, items });
      }

      // 1. 拉取 DSH Desktop 中真实存在的会话列表（解析真实标题、过滤子智能体与空白会话、附带所属工作区名称）
      if (method === 'GET' && pathname === '/sessions') {
        const ac = new AbortController();
        const result = await controller.list({}, ac.signal);
        const workspaces = readWorkspaces(ctx);
        const sessToWs = new Map();
        for (const ws of workspaces) {
          for (const sid of ws.sessionIds) {
            sessToWs.set(sid, ws);
          }
        }

        const reg = getService(ctx, 'workspaceRegistry');
        const sessionsSvc = getService(ctx, 'sessions');
        const projections = getService(ctx, 'sessionProjections');
        const projCache = getService(ctx, 'sessionProjectionCache');
        const sessionQuery = getService(ctx, 'sessionQuery');

        const headerById = new Map();
        try {
          const cachedHeaders = reg?.headers;
          if (typeof cachedHeaders?.forEach === 'function') {
            cachedHeaders.forEach((h, k) => {
              if (h && typeof h === 'object') headerById.set(String(h.id || k), h);
            });
          }
        } catch {
          // ignore
        }
        try {
          const liveList = sessionsSvc?.list?.();
          if (Array.isArray(liveList)) {
            for (const s of liveList) {
              if (s?.header?.id) headerById.set(String(s.header.id), s.header);
            }
          }
        } catch {
          // ignore
        }
        if (typeof sessionQuery?.listSessions === 'function') {
          try {
            const rows = await sessionQuery.listSessions(ac.signal);
            if (Array.isArray(rows)) {
              for (const row of rows) {
                if (row?.header?.id) headerById.set(String(row.header.id), row.header);
              }
            }
          } catch {
            // ignore
          }
        }

        const projKeys = ['title', 'sessionListMetadata'];
        const items = [];
        for (const item of result?.items || []) {
          const sid = String(item.sessionId || item.id);
          const header = headerById.get(sid);
          // 过滤子智能体 / 侧边临时会话
          if (header?.origin === 'subagent' || header?.origin === 'side') continue;

          const ws = sessToWs.get(sid);
          let title = typeof item.title === 'string' && item.title.trim()
            ? item.title.trim()
            : typeof item.name === 'string' && item.name.trim()
              ? item.name.trim()
              : '';
          let isBlank = false;

          // 1) 优先读活会话投影
          try {
            const live = sessionsSvc?.get?.(sid);
            if (live && typeof projections?.snapshot === 'function') {
              const snap = projections.snapshot(live, projKeys);
              const vals = snap?.values;
              if (!title && typeof vals?.title === 'string' && vals.title.trim()) {
                title = vals.title.trim();
              }
              if (vals?.sessionListMetadata?.blank === true) isBlank = true;
            }
          } catch {
            // ignore
          }

          // 2) 其次读投影缓存（瞬间返回，不打开磁盘日志）
          if ((!title || !isBlank) && header) {
            try {
              const cached = projections?.getProjectionsFromCache?.(header, projKeys)?.values;
              if (!title && typeof cached?.title === 'string' && cached.title.trim()) {
                title = cached.title.trim();
              }
              if (cached?.sessionListMetadata?.blank === true) isBlank = true;
            } catch {
              // ignore
            }
          }

          // 3) 兼容旧投影缓存接口
          if (!title && header && typeof projCache?.cachedSnapshot === 'function') {
            try {
              const snap = projCache.cachedSnapshot(header);
              if (typeof snap?.values?.title === 'string' && snap.values.title.trim()) {
                title = snap.values.title.trim();
              }
              if (snap?.values?.sessionListMetadata?.blank === true) isBlank = true;
            } catch {
              // ignore
            }
          }

          // 过滤既无标题又标记为空白、且不属于任何工作区的幽灵会话
          if (isBlank && !title) continue;
          if (!ws && !title) continue;

          items.push({
            hostSessionId: sid,
            title: title || `未命名会话 (${sid.slice(-4)})`,
            workspaceId: ws?.workspaceId,
            workspaceTitle: ws?.title,
            updatedAt: item.updatedAt ? Number(new Date(item.updatedAt)) : undefined,
            cwd: item.cwd ? String(item.cwd) : ws?.path,
          });
        }
        return sendJson(res, 200, { ok: true, items });
      }

      // 2. 在指定 DSH 工作区下新建隔离会话
      if (method === 'POST' && pathname === '/sessions') {
        const body = await readJson(req);
        let targetCwd = body.cwd || '';
        if (!targetCwd && body.workspaceId) {
          const ws = readWorkspaces(ctx).find((w) => w.workspaceId === body.workspaceId);
          if (ws?.path) targetCwd = ws.path;
        }
        const created = await controller.create({
          cwd: targetCwd || process.cwd(),
          ...(body.agentPreset ? { agentPreset: body.agentPreset } : {}),
        });
        const sessionId = String(created?.sessionId || created?.id);
        if (body.title && typeof controller.rename === 'function') {
          try {
            await controller.rename({ sessionId, title: String(body.title) });
          } catch {
            // 忽略改名失败
          }
        }
        return sendJson(res, 200, {
          ok: true,
          hostSessionId: sessionId,
          title: body.title || sessionId,
        });
      }

      // 3. 向指定 DSH 会话发送一轮消息并等待本轮回复
      const turnMatch = pathname.match(/^\/sessions\/([^/]+)\/turn$/);
      if (method === 'POST' && turnMatch) {
        const sessionId = decodeURIComponent(turnMatch[1]);
        const body = await readJson(req);
        const text = String(body.text || '').trim();
        if (!text) return sendJson(res, 400, { ok: false, error: 'text 不能为空' });

        const ac = new AbortController();
        const timeoutMs = Number(body.timeoutMs || 120_000);
        let afterSeq = -1;
        try {
          const st = await controller.state({ sessionId }, ac.signal);
          if (typeof st?.cursor === 'number') afterSeq = st.cursor;
        } catch {
          // 首次或冷会话允许从 -1 起读
        }

        const requestId = `qq_${crypto.randomBytes(6).toString('hex')}`;
        await promptWithImageFallback(controller, sessionId, requestId, text, body.images, ac.signal);

        let waited = await controller.wait(
          {
            sessionId,
            afterSeq,
            timeoutMs,
            maxMessages: 20,
          },
          ac.signal,
        );
        let replyText = extractTextFromAssistantOutput(waited?.output);

        if (!replyText && waited?.reason === 'idle') {
          await sleep(450);
          waited = await controller.wait(
            {
              sessionId,
              afterSeq,
              timeoutMs,
              maxMessages: 20,
            },
            ac.signal,
          );
          replyText = extractTextFromAssistantOutput(waited?.output);
        }

        const sessionsSvc = getService(ctx, 'sessions');
        const liveEvents = sessionsSvc?.get?.(sessionId)?.events;
        const mediaFiles = extractTurnGeneratedMedia(liveEvents, waited?.output, afterSeq);

        return sendJson(res, 200, {
          ok: true,
          sessionId,
          reason: waited?.reason || 'idle',
          recordCount: waited?.output?.records?.length ?? 0,
          replyText,
          mediaFiles,
        });
      }

      // 3b. 流式多步骤对话（SSE）：Agent 每完成一个小步骤立刻推送过渡句，不再等到整轮画图/查资料全部结束才发
      const streamMatch = pathname.match(/^\/sessions\/([^/]+)\/turn-stream$/);
      if (method === 'POST' && streamMatch) {
        const sessionId = decodeURIComponent(streamMatch[1]);
        const body = await readJson(req);
        const text = String(body.text || '').trim();
        if (!text) return sendJson(res, 400, { ok: false, error: 'text 不能为空' });

        res.writeHead(200, {
          'Content-Type': 'text/event-stream; charset=utf-8',
          'Cache-Control': 'no-cache, no-transform',
          Connection: 'keep-alive',
        });

        let closed = false;
        const ac = new AbortController();
        const writeSse = (payload) => {
          if (closed || res.writableEnded) return;
          res.write(`data: ${JSON.stringify(payload)}\n\n`);
        };
        req.on('close', () => {
          closed = true;
          ac.abort();
        });

        const sessionsSvc = getService(ctx, 'sessions');
        const timeoutMs = Number(body.timeoutMs || 300_000);
        let afterSeq = -1;
        try {
          const st = await controller.state({ sessionId }, ac.signal);
          if (typeof st?.cursor === 'number') afterSeq = st.cursor;
        } catch {
          // 首次或冷会话允许从 -1 起读
        }
        const sentSeqs = new Set();
        const sentTexts = new Set();
        const sendStep = (ev) => {
          if (closed || res.writableEnded || sentSeqs.has(ev?.seq)) return;
          const stepText = extractAssistantStepFromEvent(ev);
          if (!stepText) return;
          if (typeof ev?.seq === 'number') sentSeqs.add(ev.seq);
          if (sentTexts.has(stepText)) return;
          sentTexts.add(stepText);
          writeSse({ type: 'step', seq: ev?.seq, text: stepText });
        };

        let pollTimer;
        const pingTimer = setInterval(() => {
          if (!closed && !res.writableEnded) res.write(': ping\n\n');
        }, 15_000);

        try {
          const current = () => sessionsSvc?.get?.(sessionId);
          const before = current();
          if (Number.isSafeInteger(before?.seq)) afterSeq = Math.max(afterSeq, before.seq - 1);
          else if (Array.isArray(before?.events) && Number.isSafeInteger(before.events.at(-1)?.seq)) {
            afterSeq = Math.max(afterSeq, before.events.at(-1).seq);
          }
          const requestId = `qq_${crypto.randomBytes(6).toString('hex')}`;
          const accepted = await promptWithImageFallback(controller, sessionId, requestId, text, body.images, ac.signal);
          const session = before ?? current();
          const checkSession = () => {
            if (current() !== session) throw new Error('DSH 会话已切换，停止转发。');
          };
          const scan = followAssistantSteps(session, checkSession, afterSeq, accepted, sendStep);
          let reading;
          pollTimer = setInterval(() => {
            if (closed || reading) return;
            // 读失败时保留游标重试。收尾等待正在读取的这一页，再核对到 wait 返回的位置。
            reading = scan().catch(() => {}).finally(() => {
              reading = undefined;
            });
          }, 350);

          let waited = await controller.wait(
            {
              sessionId,
              afterSeq,
              timeoutMs,
              maxMessages: 30,
            },
            ac.signal,
          );
          clearInterval(pollTimer);
          await reading;
          let output = await scan(waited);
          let remaining = extractRemainingAssistantText(output, sentSeqs, sentTexts);

          if (!remaining && sentSeqs.size === 0 && waited?.reason === 'idle') {
            await sleep(450);
            waited = await controller.wait(
              {
                sessionId,
                afterSeq,
                timeoutMs,
                maxMessages: 30,
              },
              ac.signal,
            );
            output = await scan(waited);
            remaining = extractRemainingAssistantText(output, sentSeqs, sentTexts);
          }

          checkSession();
          const legacyEvents = typeof session?.readEvents === 'function' ? undefined : session?.events;
          const mediaFiles = extractTurnGeneratedMedia(legacyEvents, output, afterSeq);

          writeSse({
            type: 'done',
            sessionId,
            reason: waited?.reason || 'idle',
            replyText: remaining,
            streamedCount: sentSeqs.size,
            mediaFiles,
          });
        } catch (err) {
          writeSse({
            type: 'error',
            error: err instanceof Error ? err.message : String(err),
          });
        } finally {
          clearInterval(pollTimer);
          clearInterval(pingTimer);
          if (!res.writableEnded) res.end();
        }
        return;
      }

      // 4. 原生中断正在生成的回合
      const cancelMatch = pathname.match(/^\/sessions\/([^/]+)\/cancel$/);
      if (method === 'POST' && cancelMatch) {
        const sessionId = decodeURIComponent(cancelMatch[1]);
        await controller.cancel({ sessionId });
        return sendJson(res, 200, { ok: true, sessionId });
      }

      sendJson(res, 404, { ok: false, error: 'Not Found' });
    } catch (err) {
      sendJson(res, 500, { ok: false, error: err instanceof Error ? err.message : String(err) });
    }
  });

  server.on('error', (err) => {
    ctx.logger?.error?.(`[${name}] HTTP server error: ${err instanceof Error ? err.message : String(err)}`);
  });

  server.listen(port, host, () => {
    ctx.logger?.info?.(`[${name}] v0.2.6 listening on http://${host}:${port}`);
  });

  ctx.effect(() => () => {
    server.close();
  });
}
