import crypto from 'node:crypto';
import WebSocket from 'ws';
import type { IncomingMessageEvent } from '../types/protocol.js';
import type { OutboundMessagePayload, QQAdapter, SendReceipt } from './adapter.js';

export interface OfficialQQOptions {
  accountId: string;
  appId: string;
  appSecret: string;
  sandboxMode?: boolean;
  autoReconnect?: boolean;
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
  private manualDisconnect = false;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private reconnectAttempts = 0;
  private incomingHandler: ((event: IncomingMessageEvent) => void) | null = null;
  private statusHandler: ((connected: boolean, detail?: string) => void) | null = null;

  constructor(private readonly options: OfficialQQOptions) {}

  private get apiBase(): string {
    return this.options.sandboxMode
      ? 'https://sandbox.api.sgroup.qq.com'
      : 'https://api.sgroup.qq.com';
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
    const res = await fetch('https://bots.qq.com/app/getAppAccessToken', {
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
              this.botUserId = String(user.id ?? this.options.appId);
              const username = String(user.username ?? '官方 QQ 机器人');
              if (!settled) {
                settled = true;
                this.reconnectAttempts = 0;
                this.statusHandler?.(true, `官方机器人已就绪：${username}`);
                resolve({ ok: true, botSelfId: this.botUserId, botNickname: username });
              }
            } else if (payload.op === 0 && (payload.t === 'C2C_MESSAGE_CREATE' || payload.t === 'GROUP_AT_MESSAGE_CREATE')) {
              this.handleDispatch(payload.t, payload.d ?? {});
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

  async sendMessage(payload: OutboundMessagePayload): Promise<SendReceipt> {
    try {
      const token = await this.ensureAccessToken();
      const endpoint =
        payload.channelType === 'group'
          ? `${this.apiBase}/v2/groups/${encodeURIComponent(payload.channelId)}/messages`
          : `${this.apiBase}/v2/users/${encodeURIComponent(payload.channelId)}/messages`;

      const body: Record<string, unknown> = {
        content: payload.text,
        msg_type: payload.useNativeMarkdown ? 2 : 0,
        msg_seq: Math.floor(Math.random() * 10000),
      };
      if (payload.replyToEventId) {
        body.msg_id = payload.replyToEventId;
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
      return { accepted: true, status: 'accepted', messageId: data.id };
    } catch (err) {
      return {
        accepted: false,
        status: 'unknown',
        detail: `官方发送回执未知（绝不自动重发）：${err instanceof Error ? err.message : String(err)}`,
      };
    }
  }

  private handleDispatch(type: string, d: Record<string, unknown>): void {
    const isGroup = type === 'GROUP_AT_MESSAGE_CREATE';
    const author = (d.author ?? {}) as Record<string, unknown>;
    const senderId = String(isGroup ? (author.member_openid ?? author.id ?? '') : (author.user_openid ?? author.id ?? ''));
    const channelId = isGroup ? String(d.group_openid ?? '') : senderId;
    if (!senderId || !channelId) return;

    this.incomingHandler?.({
      eventId: String(d.id ?? crypto.randomUUID()),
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
      timestamp: d.timestamp ? Date.parse(String(d.timestamp)) || Date.now() : Date.now(),
    });
  }
}
