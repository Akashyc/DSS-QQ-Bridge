import fs from 'node:fs';
import path from 'node:path';
import WebSocket from 'ws';
import type { IncomingMessageEvent } from '../types/protocol.js';
import type { OutboundMessagePayload, QQAdapter, SendReceipt } from './adapter.js';

export interface OfficialQQOptions {
  accountId: string;
  appId: string;
  appSecret: string;
  sandboxMode?: boolean;
  autoReconnect?: boolean;
  mediaCacheDir?: string;
  maxMediaMb?: number;
  asrFallback?: (audioPathOrUrl: string) => Promise<string | null>;
  /** 仅用于本地回环协议测试覆盖官方域名 */
  apiBaseOverride?: string;
  tokenUrlOverride?: string;
}

/**
 * 腾讯官方 QQ 机器人开放平台适配器（纯原生协议实现，零冗余第三方依赖）
 * - 绝不自动连接，仅在用户填写 AppID / AppSecret 并手动点击「连接」时启动
 * - 使用官方接口换取 AppAccessToken，获取 /gateway/bot 并建立 WebSocket 心跳连接
 * - 接收 C2C_MESSAGE_CREATE (私聊) 与 GROUP_AT_MESSAGE_CREATE (群 @)
 * - 被动回复严格绑定原事件 msg_id，绝不越权改为未授权主动消息
 */
export class OfficialQQAdapter implements QQAdapter {
  readonly kind = 'official-sdk' as const;
  private ws: WebSocket | null = null;
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private accessToken: string | null = null;
  private tokenExpiresAt = 0;
  private lastSeq: number | null = null;
  private botUserId: string | null = null;
  private verifiedBotId?: string;
  private manualDisconnect = false;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private reconnectAttempts = 0;
  private incomingHandler: ((event: IncomingMessageEvent) => void) | null = null;
  private statusHandler: ((connected: boolean, detail?: string) => void) | null = null;

  constructor(private readonly options: OfficialQQOptions) {}

  private get apiBase(): string {
    if (this.options.apiBaseOverride) return this.options.apiBaseOverride.replace(/\/+$/, '');
    return this.options.sandboxMode
      ? 'https://sandbox.api.sgroup.qq.com'
      : 'https://api.sgroup.qq.com';
  }

  private get tokenUrl(): string {
    return this.options.tokenUrlOverride || 'https://bots.qq.com/app/getAppAccessToken';
  }

  onIncoming(handler: (event: IncomingMessageEvent) => void): void {
    this.incomingHandler = handler;
  }

  onStatusChange(handler: (connected: boolean, detail?: string) => void): void {
    this.statusHandler = handler;
  }

  isConnected(): boolean {
    return Boolean(this.ws && this.ws.readyState === WebSocket.OPEN && this.accessToken);
  }

  private async ensureAccessToken(): Promise<string> {
    if (this.accessToken && Date.now() < this.tokenExpiresAt - 60_000) {
      return this.accessToken;
    }
    const res = await fetch(this.tokenUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ appId: this.options.appId, clientSecret: this.options.appSecret }),
    });
    if (!res.ok) {
      throw new Error(`换取官方 AccessToken 失败 (HTTP ${res.status})`);
    }
    const data = (await res.json()) as { access_token?: string; expires_in?: number | string };
    if (!data.access_token) {
      throw new Error('官方鉴权接口未返回 access_token，请核对 AppID 与 AppSecret');
    }
    this.accessToken = data.access_token;
    const ttlSec = Number(data.expires_in ?? 7200);
    this.tokenExpiresAt = Date.now() + ttlSec * 1000;
    return this.accessToken;
  }

  async connect(): Promise<{ ok: boolean; botSelfId?: string; botNickname?: string; detail?: string }> {
    this.manualDisconnect = false;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    await this.closeSocketOnly();
    try {
      const token = await this.ensureAccessToken();
      const gwRes = await fetch(`${this.apiBase}/gateway/bot`, {
        headers: { Authorization: `QQBot ${token}` },
      });
      if (!gwRes.ok) {
        return { ok: false, detail: `获取官方 Gateway 失败 (HTTP ${gwRes.status})` };
      }
      const gw = (await gwRes.json()) as { url?: string };
      if (!gw.url) return { ok: false, detail: '官方未返回有效 Gateway WebSocket 地址' };

      return await new Promise((resolve) => {
        let settled = false;
        const ws = new WebSocket(gw.url!);
        this.ws = ws;

        const fail = (detail: string) => {
          if (settled) return;
          settled = true;
          ws.terminate();
          this.ws = null;
          this.statusHandler?.(false, detail);
          resolve({ ok: false, detail });
        };

        ws.once('error', (err) => fail(`官方 Gateway 连接失败：${err.message}`));
        ws.on('close', () => {
          if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
          this.heartbeatTimer = null;
          this.ws = null;
          if (!this.manualDisconnect) {
            this.statusHandler?.(false, '官方 QQ Gateway 意外断开');
            this.scheduleReconnect();
          }
        });

        ws.on('message', (raw) => {
          try {
            const payload = JSON.parse(raw.toString()) as {
              op: number;
              s?: number;
              t?: string;
              d?: Record<string, unknown>;
            };
            if (typeof payload.s === 'number') this.lastSeq = payload.s;

            // OP 10: Hello -> 发送 Identify (Intent: GROUP_AND_C2C_EVENT = 1 << 25)
            if (payload.op === 10) {
              const interval = Number(payload.d?.heartbeat_interval ?? 45000);
              ws.send(
                JSON.stringify({
                  op: 2,
                  d: {
                    token: `QQBot ${token}`,
                    intents: 1 << 25,
                    shard: [0, 1],
                  },
                }),
              );
              this.heartbeatTimer = setInterval(() => {
                if (ws.readyState === WebSocket.OPEN) {
                  ws.send(JSON.stringify({ op: 1, d: this.lastSeq }));
                }
              }, interval);
            } else if (payload.op === 0 && payload.t === 'READY') {
              const user = (payload.d?.user ?? {}) as Record<string, unknown>;
              const botId = String(user.id ?? this.options.appId);
              if (this.verifiedBotId && botId !== this.verifiedBotId) return fail('重新连接的机器人身份不一致');
              this.botUserId = this.verifiedBotId = botId;
              const username = String(user.username ?? '官方 QQ 机器人');
              if (!settled) {
                settled = true;
                this.reconnectAttempts = 0;
                this.statusHandler?.(true, `官方机器人已就绪：${username}`);
                resolve({ ok: true, botSelfId: this.botUserId, botNickname: username });
              }
            } else if (payload.op === 0 && (payload.t === 'C2C_MESSAGE_CREATE' || payload.t === 'GROUP_AT_MESSAGE_CREATE')) {
              void this.handleDispatch(payload.t, payload.d ?? {});
            }
          } catch {
            // 忽略异常帧
          }
        });
      });
    } catch (err) {
      return { ok: false, detail: err instanceof Error ? err.message : String(err) };
    }
  }

  private scheduleReconnect(): void {
    if (this.manualDisconnect || !this.options.autoReconnect || this.reconnectTimer) return;
    const delays = [2000, 5000, 15000, 30000];
    const waitMs = delays[Math.min(this.reconnectAttempts, delays.length - 1)];
    this.reconnectAttempts++;
    this.statusHandler?.(false, `官方 QQ Gateway 已断开，将在 ${waitMs / 1000}s 后自动重连…`);
    this.reconnectTimer = setTimeout(async () => {
      this.reconnectTimer = null;
      if (this.manualDisconnect) return;
      const res = await this.connect();
      if (!res.ok && !this.manualDisconnect) this.scheduleReconnect();
    }, waitMs);
  }

  private async closeSocketOnly(): Promise<void> {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.ws) {
      this.ws.removeAllListeners();
      this.ws.close();
      this.ws = null;
    }
  }

  async disconnect(): Promise<void> {
    this.manualDisconnect = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    await this.closeSocketOnly();
    this.statusHandler?.(false, '已手动断开官方连接');
  }

  private async uploadRichMedia(
    token: string,
    channelType: 'private' | 'group',
    channelId: string,
    fileType: 1 | 2 | 3,
    fileDataBase64: string,
  ): Promise<{ ok: boolean; fileInfo?: string; detail?: string }> {
    const uploadEndpoint =
      channelType === 'group'
        ? `${this.apiBase}/v2/groups/${encodeURIComponent(channelId)}/files`
        : `${this.apiBase}/v2/users/${encodeURIComponent(channelId)}/files`;
    const res = await fetch(uploadEndpoint, {
      method: 'POST',
      headers: {
        Authorization: `QQBot ${token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        file_type: fileType,
        file_data: fileDataBase64,
        srv_send_msg: false,
      }),
    });
    if (!res.ok) {
      const errText = await res.text().catch(() => '');
      return { ok: false, detail: `官方富媒体上传失败 (HTTP ${res.status}): ${errText.slice(0, 120)}` };
    }
    const data = (await res.json()) as { file_info?: string };
    if (!data.file_info) return { ok: false, detail: '官方富媒体上传未返回 file_info' };
    return { ok: true, fileInfo: data.file_info };
  }

  private resolveMediaBase64(localPath?: string, rawBase64?: string): string | null {
    if (rawBase64) return rawBase64.replace(/^data:[^;]+;base64,/, '');
    if (localPath && fs.existsSync(localPath)) {
      return fs.readFileSync(localPath).toString('base64');
    }
    return null;
  }

  async sendMessage(payload: OutboundMessagePayload): Promise<SendReceipt> {
    if (!payload.replyToEventId) return { accepted: false, status: 'failed', detail: '缺少原消息编号，不改成主动发送' };
    try {
      const token = await this.ensureAccessToken();
      const endpoint =
        payload.channelType === 'group'
          ? `${this.apiBase}/v2/groups/${encodeURIComponent(payload.channelId)}/messages`
          : `${this.apiBase}/v2/users/${encodeURIComponent(payload.channelId)}/messages`;

      // 检测是否需要上传富媒体（1=图片, 2=视频, 3=语音）
      let mediaFileType: 1 | 2 | 3 | null = null;
      let mediaB64: string | null = null;
      if (payload.imageLocalPath || payload.imageBase64) {
        mediaFileType = 1;
        mediaB64 = this.resolveMediaBase64(payload.imageLocalPath, payload.imageBase64);
      } else if (payload.videoLocalPath || payload.videoBase64) {
        mediaFileType = 2;
        mediaB64 = this.resolveMediaBase64(payload.videoLocalPath, payload.videoBase64);
      } else if (payload.voiceLocalPath || payload.voiceBase64) {
        mediaFileType = 3;
        mediaB64 = this.resolveMediaBase64(payload.voiceLocalPath, payload.voiceBase64);
      }

      const body: Record<string, unknown> = {
        msg_seq: Math.floor(Math.random() * 10000),
      };
      if (payload.replyToEventId) {
        body.msg_id = payload.replyToEventId;
      }

      if (mediaFileType && !mediaB64) return { accepted: false, status: 'failed', detail: '无法读取富媒体文件' };
      if (mediaFileType && mediaB64) {
        const up = await this.uploadRichMedia(token, payload.channelType, payload.channelId, mediaFileType, mediaB64);
        if (!up.ok || !up.fileInfo) {
          return { accepted: false, status: 'failed', detail: up.detail || '官方富媒体上传失败' };
        }
        body.msg_type = 7;
        body.media = { file_info: up.fileInfo };
        body.content = payload.text || ' ';
      } else {
        body.content = payload.text;
        body.msg_type = payload.useNativeMarkdown ? 2 : 0;
      }

      const res = await fetch(endpoint, {
        method: 'POST',
        headers: {
          Authorization: `QQBot ${token}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify(body),
      });
      if (!res.ok) {
        const errText = await res.text();
        return { accepted: false, status: 'failed', detail: `HTTP ${res.status}: ${errText.slice(0, 120)}` };
      }
      const data = (await res.json()) as { id?: string };
      if (!data.id?.trim()) return { accepted: false, status: 'unknown', detail: '官方接口未返回消息编号' };
      return { accepted: true, status: 'accepted', messageId: data.id };
    } catch (err) {
      return {
        accepted: false,
        status: 'unknown',
        detail: `官方发送回执未知（绝不自动重发）：${err instanceof Error ? err.message : String(err)}`,
      };
    }
  }

  private async cacheOfficialImage(
    eventId: string,
    url: string,
    contentType?: string,
  ): Promise<{ localPath?: string; mimeType?: string; sizeBytes?: number; oversized?: boolean } | null> {
    if (!/^https?:\/\//i.test(url) || !this.options.mediaCacheDir) return null;
    const maxBytes = (this.options.maxMediaMb ?? 16) * 1024 * 1024;
    try {
      const res = await fetch(url, { signal: AbortSignal.timeout(12_000) });
      if (!res.ok) return null;
      const cl = Number(res.headers.get('content-length') || '0');
      if (cl > maxBytes) return { sizeBytes: cl, oversized: true };
      const buf = Buffer.from(await res.arrayBuffer());
      if (buf.length > maxBytes) return { sizeBytes: buf.length, oversized: true };
      const ct = (contentType || res.headers.get('content-type') || 'image/jpeg').split(';')[0].trim().toLowerCase();
      const ext = ct.includes('png') ? '.png' : ct.includes('webp') ? '.webp' : ct.includes('gif') ? '.gif' : '.jpg';
      if (!fs.existsSync(this.options.mediaCacheDir)) fs.mkdirSync(this.options.mediaCacheDir, { recursive: true });
      const safeId = eventId.replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 48);
      const outPath = path.join(this.options.mediaCacheDir, `off_${safeId}_${Date.now()}${ext}`);
      fs.writeFileSync(outPath, buf);
      return { localPath: outPath, mimeType: ct.startsWith('image/') ? ct : 'image/jpeg', sizeBytes: buf.length };
    } catch {
      return null;
    }
  }

  private async handleDispatch(type: string, d: Record<string, unknown>): Promise<void> {
    const isGroup = type === 'GROUP_AT_MESSAGE_CREATE';
    const author = (d.author ?? {}) as Record<string, unknown>;
    const senderId = String(isGroup ? (author.member_openid ?? author.id ?? '') : (author.user_openid ?? author.id ?? ''));
    const channelId = isGroup ? String(d.group_openid ?? '') : senderId;
    if (!senderId || !channelId) return;

    const eventId = String(d.id ?? '').trim();
    if (!eventId) return;
    let mediaType: 'image' | 'voice' | undefined;
    let mediaDescription: string | undefined;
    let mediaUrl: string | undefined;
    let mediaLocalPath: string | undefined;
    let mediaMimeType: string | undefined;
    let mediaSizeBytes: number | undefined;

    const attachments = Array.isArray(d.attachments) ? (d.attachments as Array<Record<string, unknown>>) : [];
    for (const att of attachments) {
      const ct = String(att.content_type ?? '').toLowerCase();
      const rawUrl = String(att.url ?? '').trim();
      const url = rawUrl.startsWith('//') ? `https:${rawUrl}` : rawUrl;
      const size = typeof att.size === 'number' ? att.size : undefined;
      if (ct.startsWith('image/') || /\.(png|jpe?g|webp|gif)(\?|$)/i.test(url)) {
        mediaType = 'image';
        mediaUrl = url || undefined;
        mediaSizeBytes = size;
        const cached = url ? await this.cacheOfficialImage(eventId, url, ct) : null;
        if (cached) {
          mediaLocalPath = cached.localPath;
          mediaMimeType = cached.mimeType;
          mediaSizeBytes = cached.sizeBytes ?? size;
        }
        mediaDescription = cached?.oversized
          ? `[收到官方图片，但超过 ${this.options.maxMediaMb ?? 16}MiB 上限已跳过]`
          : `[收到图片：${mediaLocalPath || url || String(att.filename || 'image')}]`;
        break;
      } else if (ct.startsWith('audio/') || /\.(silk|amr|wav|mp3|ogg)(\?|$)/i.test(url)) {
        mediaType = 'voice';
        mediaUrl = url || undefined;
        mediaSizeBytes = size;
        let transcript = '';
        if (url && this.options.asrFallback) {
          try {
            transcript = (await this.options.asrFallback(url)) || '';
          } catch {
            // ignore
          }
        }
        mediaDescription = transcript
          ? `[收到语音条，转写内容：「${transcript}」]`
          : `[收到语音条${url ? `（链接：${url}）` : ''}，未获取到转写]`;
        break;
      }
    }

    this.incomingHandler?.({
      eventId,
      accountId: this.options.accountId,
      adapterKind: 'official-sdk',
      channelType: isGroup ? 'group' : 'private',
      channelId,
      channelName: isGroup ? `官方群 ${channelId.slice(0, 8)}` : `官方私聊 ${senderId.slice(0, 8)}`,
      senderId,
      senderName: senderId.slice(0, 10),
      text: String(d.content ?? '').trim(),
      mentionsBot: isGroup, // 官方 GROUP_AT_MESSAGE_CREATE 天生带 @
      repliesToBot: false,
      mediaType,
      mediaSizeBytes,
      mediaDescription,
      mediaUrl,
      mediaLocalPath,
      mediaMimeType,
      timestamp: d.timestamp ? Date.parse(String(d.timestamp)) || Date.now() : Date.now(),
    });
  }
}
