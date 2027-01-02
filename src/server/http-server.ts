import { spawn } from 'node:child_process';
import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from 'ws';
import type { DSSQQBridgeEngine } from '../core/bridge-engine.js';
import type { IncomingMessageEvent, TemplateId } from '../types/protocol.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

async function readJsonBody<T>(req: http.IncomingMessage): Promise<T> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  const raw = Buffer.concat(chunks).toString('utf8').trim();
  return (raw ? JSON.parse(raw) : {}) as T;
}

function sendJson(res: http.ServerResponse, status: number, body: unknown): void {
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  res.end(JSON.stringify(body));
}

export function createBridgeHttpServer(engine: DSSQQBridgeEngine) {
  const publicDir = path.resolve(__dirname, '../../../public');

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url || '/', `http://${req.headers.host || '127.0.0.1'}`);
    const pathname = url.pathname;
    const method = req.method || 'GET';

    try {
      // --- 静态页面 ---
      if (method === 'GET' && ['/', '/index.html', '/nexus.js', '/bridge.js', '/bridge.css'].includes(pathname)) {
        const file = pathname === '/' ? 'index.html' : pathname.slice(1);
        const type = file.endsWith('.js') ? 'text/javascript' : file.endsWith('.css') ? 'text/css' : 'text/html';
        const content = fs.readFileSync(path.join(publicDir, file));
        res.writeHead(200, { 'Content-Type': `${type}; charset=utf-8`, 'Cache-Control': 'no-cache' });
        res.end(content);
        return;
      }

      // --- 全量状态快照 ---
      if (method === 'GET' && pathname === '/api/state') {
        return sendJson(res, 200, engine.getSnapshot());
      }

      // --- 统一 DSS 风格的 MCP 连接配置生成（动态读取本机 node.exe 与工程绝对路径） ---
      if (method === 'GET' && pathname === '/api/mcp-config') {
        const projectRoot = path.resolve(__dirname, '../../..');
        const entryScript = path.join(projectRoot, 'dist', 'src', 'mcp', 'qq-mcp-server.js');
        const bridgeUrl = `http://${req.headers.host || '127.0.0.1:3789'}`;
        const serverConfig = {
          command: process.execPath,
          args: [entryScript],
          cwd: projectRoot,
          env: {
            DSS_QQ_BRIDGE_URL: bridgeUrl,
          },
        };
        const genericJson = JSON.stringify(
          {
            mcpServers: {
              dss_qq_bridge: serverConfig,
            },
          },
          null,
          2,
        );
        const codexCli = `codex mcp add dss_qq_bridge --env DSS_QQ_BRIDGE_URL=${bridgeUrl} -- "${process.execPath}" "${entryScript}"`;
        return sendJson(res, 200, {
          ok: true,
          bridgeUrl,
          entryScript,
          projectRoot,
          nodePath: process.execPath,
          genericJson,
          codexCli,
        });
      }

      // --- 自定义表情包图片缩略图直出 ---
      const stickerFileMatch = pathname.match(/^\/api\/stickers\/file\/([^/]+)$/);
      if (method === 'GET' && stickerFileMatch) {
        const sid = decodeURIComponent(stickerFileMatch[1]);
        const item = engine.getSnapshot().stickers.find((s) => s.id === sid);
        if (!item?.filePath || !fs.existsSync(item.filePath)) {
          res.writeHead(404);
          res.end('Not Found');
          return;
        }
        const ext = path.extname(item.filePath).toLowerCase();
        const mime = ext === '.png' ? 'image/png' : ext === '.gif' ? 'image/gif' : ext === '.webp' ? 'image/webp' : 'image/jpeg';
        res.writeHead(200, { 'Content-Type': mime, 'Cache-Control': 'max-age=3600' });
        res.end(fs.readFileSync(item.filePath));
        return;
      }

      // --- 全局开关 / 时区 / 实时流开关 ---
      if (method === 'POST' && pathname === '/api/global-switch') {
        const body = await readJsonBody<{ enabled: boolean }>(req);
        engine.setGlobalEnabled(Boolean(body.enabled));
        return sendJson(res, 200, { ok: true, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/timezone') {
        const body = await readJsonBody<{ timezone: string }>(req);
        if (body.timezone) engine.setTimezone(body.timezone);
        return sendJson(res, 200, { ok: true, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/live-stream-toggle') {
        const body = await readJsonBody<{ enabled: boolean }>(req);
        engine.setLiveStreamEnabled(Boolean(body.enabled));
        return sendJson(res, 200, { ok: true, state: engine.getSnapshot() });
      }

      // --- 沙盒发送消息 ---
      if (method === 'POST' && pathname === '/api/sandbox/send') {
        const body = await readJsonBody<Partial<IncomingMessageEvent>>(req);
        if (!body.accountId || !body.channelId || !body.senderId) {
          return sendJson(res, 400, { ok: false, error: '请先选择账号、会话并填写发言人 ID' });
        }
        const event: IncomingMessageEvent = {
          eventId: `sbx_${Date.now()}_${Math.random().toString(16).slice(2, 6)}`,
          accountId: body.accountId,
          adapterKind: 'sandbox',
          channelType: body.channelType || 'group',
          channelId: body.channelId,
          channelName: body.channelName || body.channelId,
          senderId: body.senderId,
          senderName: body.senderName || body.senderId,
          senderIsBotHint: body.senderIsBotHint,
          text: body.text ?? '',
          mentionsBot: Boolean(body.mentionsBot),
          repliesToBot: Boolean(body.repliesToBot),
          isPoke: Boolean(body.isPoke),
          mediaType: body.mediaType,
          mediaDescription: body.mediaDescription,
          quotedMessage: body.quotedMessage,
          timestamp: Date.now(),
        };
        const result = await engine.ingestMessage(event);
        return sendJson(res, 200, { ok: true, result, state: engine.getSnapshot() });
      }

      // --- 本人 QQ 绑定 / 解除 & 一次性绑定码 ---
      if (method === 'POST' && pathname === '/api/account/owner-bind') {
        const body = await readJsonBody<{ accountId: string; scope?: string; userId: string; ownerDisplayName?: string }>(req);
        if (!body.accountId || !body.userId) return sendJson(res, 400, { ok: false, error: '缺少 accountId 或 QQ 号' });
        const acc = engine.setOwnerBinding(body.accountId, body.scope || 'private', body.userId, body.ownerDisplayName);
        return sendJson(res, 200, { ok: Boolean(acc), state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/account/owner-unbind') {
        const body = await readJsonBody<{ accountId: string; scope: string }>(req);
        if (!body.accountId || !body.scope) return sendJson(res, 400, { ok: false });
        const acc = engine.removeOwnerBinding(body.accountId, body.scope);
        return sendJson(res, 200, { ok: Boolean(acc), state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/account/bind-code') {
        const body = await readJsonBody<{ accountId?: string }>(req);
        if (!body.accountId) return sendJson(res, 400, { ok: false, error: '缺少 accountId' });
        const challenge = engine.createOwnerBindChallenge(body.accountId);
        return sendJson(res, 200, { ok: true, challenge, state: engine.getSnapshot() });
      }

      // --- 多宿主迁移预览与执行 ---
      if (method === 'POST' && pathname === '/api/account/migrate-preview') {
        const body = await readJsonBody<{ accountId?: string; toDriverId: string }>(req);
        if (!body.accountId) return sendJson(res, 400, { ok: false, error: '缺少 accountId' });
        const diff = engine.previewHostMigration(body.accountId, body.toDriverId);
        return sendJson(res, 200, { ok: Boolean(diff), diff });
      }

      if (method === 'POST' && pathname === '/api/account/migrate-confirm') {
        const body = await readJsonBody<{ accountId?: string; toDriverId: string }>(req);
        if (!body.accountId) return sendJson(res, 400, { ok: false, error: '缺少 accountId' });
        const resSwitch = engine.switchAccountHostDriver(body.accountId, body.toDriverId);
        return sendJson(res, 200, { ...resSwitch, state: engine.getSnapshot() });
      }

      // --- 真实宿主驱动探测与参数配置 ---
      if (method === 'POST' && pathname === '/api/drivers/probe') {
        const body = await readJsonBody<{ driverId: string }>(req);
        const result = await engine.probeDriver(body.driverId);
        return sendJson(res, 200, { ok: true, result, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/drivers/config') {
        const body = await readJsonBody<{
          target: 'dshConnector' | 'dsh' | 'codex';
          endpointUrl?: string;
          token?: string;
          command?: string;
          profile?: string;
          cwd?: string;
        }>(req);
        engine.updateRealDriverConfig(body.target, body);
        return sendJson(res, 200, { ok: true, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/drivers/workspaces') {
        const body = await readJsonBody<{ accountId?: string }>(req);
        if (!body.accountId) return sendJson(res, 400, { ok: false, items: [], detail: '请先添加并选中一个机器人账号' });
        const resWs = await engine.listRemoteHostWorkspaces(body.accountId);
        return sendJson(res, 200, resWs);
      }

      if (method === 'POST' && pathname === '/api/drivers/sessions') {
        const body = await readJsonBody<{ accountId?: string; driverId?: string }>(req);
        if (!body.accountId) return sendJson(res, 400, { ok: false, items: [], detail: '请先添加并选中一个机器人账号' });
        const resList = await engine.listRemoteHostSessions(body.accountId, body.driverId);
        return sendJson(res, 200, resList);
      }

      // --- 官方 QQ 机器人连接 / 断开 / 同步通讯录 ---
      if (method === 'POST' && pathname === '/api/account/connect-official') {
        const body = await readJsonBody<{
          accountId?: string;
          appId: string;
          appSecret: string;
          sandboxMode?: boolean;
        }>(req);
        if (!body.accountId) return sendJson(res, 400, { ok: false, detail: '请先添加并选中一个机器人账号' });
        const resConn = await engine.connectOfficialQQ({
          accountId: body.accountId,
          appId: body.appId,
          appSecret: body.appSecret,
          sandboxMode: body.sandboxMode,
        });
        return sendJson(res, 200, { ...resConn, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/account/reconnect') {
        const body = await readJsonBody<{ accountId?: string }>(req);
        if (!body.accountId) return sendJson(res, 400, { ok: false, detail: '缺少 accountId' });
        const resRec = await engine.reconnectSavedAccount(body.accountId);
        return sendJson(res, 200, { ...resRec, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/asr-fallback/config') {
        const body = await readJsonBody<{ enabled?: boolean; endpointUrl?: string; model?: string; apiKey?: string }>(req);
        engine.updateAsrFallbackConfig(body);
        return sendJson(res, 200, { ok: true, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/sticker-search/config') {
        const body = await readJsonBody<{ localFolderPath?: string; customEndpointUrl?: string }>(req);
        engine.updateStickerSearchConfig(body);
        return sendJson(res, 200, { ok: true, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/stickers/import-folder') {
        const body = await readJsonBody<{
          folderPath: string;
          defaultCharacter?: string;
          defaultEmotion?: string;
          recursive?: boolean;
          saveAsLocalFolder?: boolean;
        }>(req);
        const resImp = engine.importStickersFromFolder(body);
        return sendJson(res, resImp.ok ? 200 : 400, { ...resImp, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/stickers/import-files') {
        const body = await readJsonBody<{
          files: Array<{ filename: string; dataBase64: string; subfolder?: string }>;
          defaultCharacter?: string;
          defaultEmotion?: string;
        }>(req);
        const resImp = engine.importStickersFromBuffers(body);
        return sendJson(res, 200, { ...resImp, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/stickers/batch-manage') {
        const body = await readJsonBody<{ action: 'delete' | 'emotion'; ids: string[]; emotion?: string }>(req);
        let affected = 0;
        for (const id of body.ids || []) {
          if (body.action === 'delete') {
            if (engine.deleteSticker(id)) affected++;
          } else if (body.action === 'emotion' && body.emotion?.trim()) {
            if (engine.updateSticker(id, { emotion: body.emotion.trim() })) affected++;
          }
        }
        return sendJson(res, 200, { ok: true, affected, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/stickers/auto-group') {
        const body = await readJsonBody<{ scope?: 'default-only' | 'all' }>(req);
        const resGroup = engine.autoGroupStickers(body.scope === 'all' ? 'all' : 'default-only');
        return sendJson(res, 200, { ...resGroup, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/stickers/open-folder') {
        const dir = engine.getStickersDir();
        try {
          if (process.platform === 'win32') {
            const child = spawn('explorer.exe', [dir], { detached: true, stdio: 'ignore' });
            child.unref();
          } else if (process.platform === 'darwin') {
            const child = spawn('open', [dir], { detached: true, stdio: 'ignore' });
            child.unref();
          } else {
            const child = spawn('xdg-open', [dir], { detached: true, stdio: 'ignore' });
            child.unref();
          }
          return sendJson(res, 200, { ok: true, path: dir, detail: `已打开表情库文件夹：${dir}` });
        } catch (err) {
          return sendJson(res, 500, {
            ok: false,
            path: dir,
            detail: `打开文件夹失败：${err instanceof Error ? err.message : String(err)}`,
          });
        }
      }

      if (method === 'POST' && pathname === '/api/account/disconnect') {
        const body = await readJsonBody<{ accountId?: string }>(req);
        if (!body.accountId) return sendJson(res, 400, { ok: false });
        const resDisc = await engine.disconnectAccountAdapter(body.accountId);
        return sendJson(res, 200, { ...resDisc, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/account/sync-roster') {
        const body = await readJsonBody<{ accountId?: string }>(req);
        if (!body.accountId) return sendJson(res, 400, { ok: false, detail: '缺少 accountId' });
        const resSync = await engine.syncAccountRoster(body.accountId);
        return sendJson(res, 200, { ...resSync, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/account/remote-contacts') {
        const body = await readJsonBody<{ accountId?: string }>(req);
        if (!body.accountId) return sendJson(res, 400, { ok: false, detail: '缺少 accountId' });
        const resContacts = await engine.fetchRemoteContacts(body.accountId);
        return sendJson(res, 200, resContacts);
      }

      // --- 外部 OneBot v11 正向 WS 接入 ---
      if (method === 'POST' && pathname === '/api/account/connect-onebot') {
        const body = await readJsonBody<{
          accountId?: string;
          wsUrl: string;
          accessToken?: string;
          expectedBotId: string;
          mediaDeliveryMode: 'local-path' | 'upload-base64';
        }>(req);
        if (!body.accountId) return sendJson(res, 400, { ok: false, detail: '请先添加并选中一个机器人账号' });
        const resConn = await engine.connectExternalOneBot({
          accountId: body.accountId,
          wsUrl: body.wsUrl,
          accessToken: body.accessToken,
          expectedBotId: body.expectedBotId,
          mediaDeliveryMode: body.mediaDeliveryMode || 'upload-base64',
        });
        return sendJson(res, 200, { ...resConn, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/session/create') {
        const body = await readJsonBody<{
          accountId: string;
          channelType: 'private' | 'group';
          channelId: string;
          name: string;
        }>(req);
        const created = engine.createManualSession(body);
        return sendJson(res, 200, { ok: Boolean(created), session: created, state: engine.getSnapshot() });
      }

      // --- 更新会话配置（备注/分组/收藏 / 模板 / 例外 / 恢复跟随 / 白名单/黑名单/机器人标记） ---
      if (method === 'POST' && pathname === '/api/session/update') {
        const body = await readJsonBody<{
          sessionId: string;
          remark?: string;
          groupTag?: string;
          favorite?: boolean;
          driverId?: string | null;
          open?: boolean;
          paused?: boolean;
          templateId?: TemplateId | null;
          overrides?: Record<string, unknown>;
          clearOverrideKeys?: string[];
          clearAllOverrides?: boolean;
          allowedMembers?: string[];
          blockedMembers?: string[];
          botMembers?: string[];
        }>(req);
        const updated = engine.updateSession(body.sessionId, body as never);
        return sendJson(res, 200, { ok: Boolean(updated), state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/session/batch-update') {
        const body = await readJsonBody<{
          sessionIds: string[];
          open?: boolean;
          templateId?: TemplateId | null;
          groupTag?: string;
          clearAllOverrides?: boolean;
        }>(req);
        for (const sid of body.sessionIds || []) {
          engine.updateSession(sid, {
            open: body.open,
            templateId: body.templateId,
            groupTag: body.groupTag,
            clearAllOverrides: body.clearAllOverrides,
          });
        }
        return sendJson(res, 200, { ok: true, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/session/batch-delete') {
        const body = await readJsonBody<{ sessionIds?: string[] }>(req);
        const resDel = engine.deleteSessions(body.sessionIds || []);
        return sendJson(res, 200, { ok: true, ...resDel, state: engine.getSnapshot() });
      }

      // --- 群内快捷申请桌面批复 ---
      if (method === 'POST' && pathname === '/api/approvals/decide') {
        const body = await readJsonBody<{ requestId: string; approve: boolean; templateId?: TemplateId }>(req);
        const ok = body.approve
          ? engine.approveGroupRequest(body.requestId, body.templateId || 'close-group')
          : engine.rejectGroupRequest(body.requestId);
        return sendJson(res, 200, { ok, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/tasks/operate') {
        const body = await readJsonBody<{ sessionId: string; taskId: string; action: 'stop'|'cancel'|'edit'|'resume'; text?: string }>(req);
        if (!body.sessionId || !body.taskId || !['stop', 'cancel', 'edit', 'resume'].includes(body.action))
          return sendJson(res, 400, { ok: false, detail: '请明确选择任务和操作' });
        const result = await engine.operateTask(body.sessionId, body.taskId, body.action, body.text);
        return sendJson(res, 200, result);
      }

      // --- 任务停止投递 ---
      if (method === 'POST' && pathname === '/api/tasks/cancel') {
        const body = await readJsonBody<{ taskId: string }>(req);
        const task = engine.cancelTask(body.taskId);
        return sendJson(res, 200, { ok: task?.deliveryStatus === 'cancelled', task, state: engine.getSnapshot() });
      }

      // --- Agent MCP 工具后端接口（发语音条 / 发图片 / 发视频 / 戳一戳 / 查开放会话） ---
      if (method === 'GET' && pathname === '/api/tools/sessions') {
        return sendJson(res, 200, { ok: true, sessions: engine.listOpenSessionsForTools() });
      }

      if (method === 'POST' && pathname === '/api/tools/send-media') {
        const body = await readJsonBody<{
          sessionId: string;
          deliveryId: string;
          kind: 'voice' | 'image' | 'video' | 'poke';
          filePath?: string;
          base64?: string;
          selectedVersion?: string;
          isSticker?: boolean;
          targetUserId?: string;
        }>(req);
        if (!body.sessionId || !body.deliveryId || !body.kind || body.isSticker) {
          return sendJson(res, 400, { ok: false, detail: '需要原会话、投递编号及媒体类型，表情包请使用专用工具' });
        }
        const resSend = await engine.sendToolMediaToSession(body);
        return sendJson(res, resSend.ok ? 200 : 400, resSend);
      }

      if (method === 'POST' && pathname === '/api/tools/send-text') {
        const body = await readJsonBody<{ sessionId: string; deliveryId: string; text: string }>(req);
        if (!body.sessionId || !body.deliveryId || !body.text?.trim()) {
          return sendJson(res, 400, { ok: false, detail: '缺少会话、投递编号或正文' });
        }
        const resSend = await engine.sendToolTextToSession(body.sessionId, body.text, body.deliveryId);
        return sendJson(res, resSend.ok ? 200 : 400, resSend);
      }

      if (method === 'POST' && pathname === '/api/tools/collect-sticker') {
        const body = await readJsonBody<{
          sessionId: string;
          deliveryId: string;
          name: string;
          character?: string;
          emotion?: string;
          tags?: string[];
          imageUrlOrPath?: string;
        }>(req);
        const resCol = await engine.collectToolSticker(body);
        return sendJson(res, resCol.ok ? 200 : 400, resCol);
      }

      if (method === 'POST' && pathname === '/api/tools/search-stickers') {
        const body = await readJsonBody<{ query?: string; emotion?: string; sessionId?: string; deliveryId?: string }>(req);
        return sendJson(res, 200, { ok: true, stickers: engine.searchToolStickers(body.query, body.emotion, body.sessionId, body.deliveryId) });
      }

      if (method === 'POST' && pathname === '/api/tools/discover-stickers') {
        const body = await readJsonBody<{ sessionId: string; deliveryId: string; query?: string; source?: 'qq-favorites' | 'local-folder' | 'custom'; limit?: number; accountId?: string }>(req);
        const resDisc = await engine.discoverToolStickers(body);
        return sendJson(res, resDisc.ok ? 200 : 400, resDisc);
      }

      if (method === 'POST' && pathname === '/api/tools/send-sticker') {
        const body = await readJsonBody<{ sessionId: string; deliveryId: string; stickerIdOrName: string }>(req);
        if (!body.sessionId || !body.deliveryId || !body.stickerIdOrName) {
          return sendJson(res, 400, { ok: false, detail: '缺少 sessionId 或 stickerIdOrName' });
        }
        const resSend = await engine.sendStickerToSession(body.sessionId, body.stickerIdOrName, body.deliveryId);
        return sendJson(res, resSend.ok ? 200 : 400, resSend);
      }

      if (method === 'POST' && pathname === '/api/tools/react-emoji') {
        const body = await readJsonBody<{ sessionId: string; deliveryId: string; messageId: string; emojiId: string }>(req);
        if (!body.sessionId || !body.deliveryId || !body.messageId || !body.emojiId) {
          return sendJson(res, 400, { ok: false, detail: '缺少 sessionId / messageId / emojiId' });
        }
        const resReact = await engine.reactEmojiToMessage(body.sessionId, body.messageId, body.emojiId, body.deliveryId);
        return sendJson(res, resReact.ok ? 200 : 400, resReact);
      }

      if (method === 'POST' && pathname === '/api/tools/manage-sticker') {
        const body = await readJsonBody<{
          action: 'update' | 'delete';
          stickerId: string;
          name?: string;
          emotion?: string;
          tags?: string[];
        }>(req);
        if (body.action === 'delete') {
          const ok = engine.deleteSticker(body.stickerId);
          return sendJson(res, ok ? 200 : 404, { ok, detail: ok ? '已删除自定义表情' : '未找到该表情' });
        }
        const updated = engine.updateSticker(body.stickerId, body);
        return sendJson(res, updated ? 200 : 404, {
          ok: Boolean(updated),
          sticker: updated,
          detail: updated ? `已更新表情「${updated.name}」` : '未找到该表情',
        });
      }

      // --- 多账号管理 ---
      if (method === 'POST' && pathname === '/api/accounts/add') {
        const body = await readJsonBody<Record<string, unknown>>(req);
        const created = engine.addAccount(body as never);
        return sendJson(res, 200, { ok: true, account: created, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/accounts/update') {
        const body = await readJsonBody<{ accountId: string } & Record<string, unknown>>(req);
        const updated = engine.updateAccount(body.accountId, body as never);
        return sendJson(res, 200, { ok: Boolean(updated), state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/accounts/remove') {
        const body = await readJsonBody<{ accountId: string }>(req);
        const ok = engine.removeAccount(body.accountId);
        return sendJson(res, 200, { ok, state: engine.getSnapshot() });
      }

      // --- 宿主会话绑定 / 解绑重置 / 批量套模板 / 规则预览 ---
      if (method === 'POST' && pathname === '/api/session/bind-host') {
        const body = await readJsonBody<{
          sessionId: string;
          hostSessionId?: string;
          hostSessionTitle?: string;
          note?: string;
        }>(req);
        const resBind = await engine.bindHostSession(
          body.sessionId,
          body.hostSessionId,
          body.note,
          body.hostSessionTitle,
        );
        return sendJson(res, 200, { ...resBind, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/session/reset-host') {
        const body = await readJsonBody<{ sessionId: string }>(req);
        const binding = engine.resetHostSession(body.sessionId);
        return sendJson(res, 200, { ok: Boolean(binding), binding, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/session/batch-template') {
        const body = await readJsonBody<{ sessionIds: string[]; templateId: TemplateId | null }>(req);
        const updatedCount = engine.batchApplyTemplate(body.sessionIds || [], body.templateId ?? null);
        return sendJson(res, 200, { ok: true, updatedCount, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/session/simulate') {
        const body = await readJsonBody<Record<string, unknown>>(req);
        if (Array.isArray(body.steps)) {
          const rounds = engine.simulateConversation(String(body.sessionId || ''), body.steps, body.compareBots === true);
          return sendJson(res, 200, { ok: rounds.length > 0, rounds });
        }
        const role = body.senderRole ?? body.speakerRole;
        const result = engine.simulateRule({ ...body, senderRole: role === 'member' ? 'friend' : role } as never);
        return sendJson(res, 200, { ok: true, result });
      }

      // --- 轻表情包增删改 ---
      if (method === 'POST' && pathname === '/api/stickers/add') {
        const body = await readJsonBody<{ name: string; character: string; emotion: string; tags: string[]; emojiPreview: string }>(req);
        const item = engine.addSticker(body);
        return sendJson(res, 200, { ok: true, item, state: engine.getSnapshot() });
      }

      if (method === 'POST' && pathname === '/api/stickers/delete') {
        const body = await readJsonBody<{ id: string }>(req);
        const ok = engine.deleteSticker(body.id);
        return sendJson(res, 200, { ok, state: engine.getSnapshot() });
      }

      // --- 轻表情包标注纠偏 ---
      if (method === 'POST' && pathname === '/api/stickers/update') {
        const body = await readJsonBody<{ id: string; name?: string; emotion?: string; tags?: string[] }>(req);
        const updated = engine.updateSticker(body.id, body);
        return sendJson(res, 200, { ok: Boolean(updated), state: engine.getSnapshot() });
      }

      // --- AI 辅助行为诊断 ---
      if (method === 'POST' && pathname === '/api/diagnostics/ask') {
        const body = await readJsonBody<{ question: string }>(req);
        const diagnosis = engine.diagnoseNaturalLanguage(body.question || '');
        return sendJson(res, 200, diagnosis);
      }

      sendJson(res, 404, { error: 'Not Found' });
    } catch (err) {
      sendJson(res, 500, { error: err instanceof Error ? err.message : String(err) });
    }
  });

  // WebSocket 实时推送服务
  const wss = new WebSocketServer({ server, path: '/ws' });
  const unsubscribe = engine.subscribe((event) => {
    const raw = JSON.stringify(event);
    for (const client of wss.clients) {
      if (client.readyState === 1) {
        client.send(raw);
      }
    }
  });

  wss.on('connection', (socket) => {
    socket.send(JSON.stringify({ type: 'state', data: engine.getSnapshot() }));
  });

  server.on('close', () => {
    unsubscribe();
    wss.close();
  });

  return server;
}
