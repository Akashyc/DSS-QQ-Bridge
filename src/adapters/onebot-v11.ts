import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import WebSocket from 'ws';
import type { IncomingMessageEvent, MediaDeliveryMode } from '../types/protocol.js';
import type { OutboundMessagePayload, QQAdapter, RosterEntry, SendReceipt } from './adapter.js';
import { formatIncomingQQFace, parseTextWithQQFaces } from './qq-faces.js';

export interface OneBotV11Options {
  accountId: string;
  wsUrl: string;
  accessToken?: string;
  expectedBotId?: string;
  mediaDeliveryMode: MediaDeliveryMode;
  autoReconnect?: boolean;
  /** 本地临时媒体缓存目录（用于把收到的 QQ 图片落盘供宿主原生多模态/工具读取） */
  mediaCacheDir?: string;
  /** 单文件大小上限（MiB），默认 16 */
  maxMediaMb?: number;
  /** 可选本地/云端 ASR 兜底转写函数（当平台 fetch_ptt_text 不可用时启用） */
  asrFallback?: (audioPath: string) => Promise<string | null>;
}

interface PendingEcho {
  resolve: (data: Record<string, unknown>) => void;
  reject: (err: Error) => void;
  timer: NodeJS.Timeout;
}

interface RecentGroupMessage {
  messageId: string;
  senderId: string;
  senderName: string;
  text: string;
  channelId: string;
  mediaLocalPath?: string;
  mediaMimeType?: string;
  mediaUrl?: string;
}

/**
 * 外部 OneBot v11 正向 WebSocket 通用适配器
 * - 绝不自动连接，仅由用户手动触发 connect()
 * - 每次连接用 get_login_info 核对实际账号（如填了预期账号且不符立即断开）
 * - 支持 fetchRoster() 拉取真实 QQ 好友列表 (get_friend_list) 与群列表 (get_group_list)
 * - 完整解析 text / at / reply / image / record 消息段及 poke 戳一戳通知
 * - 支持 local-path 与 upload-base64 两种媒体投递方式，支持独立 echo 回执匹配
 */
export class OneBotV11Adapter implements QQAdapter {
  readonly kind = 'onebot-v11' as const;
  private ws: WebSocket | null = null;
  private readonly pendingEchoes = new Map<string, PendingEcho>();
  private readonly recentMessages = new Map<string, RecentGroupMessage>();
  private readonly revoked = new Set<string>();
  private readonly userNameCache = new Map<string, string>();
  private readonly groupNameCache = new Map<string, string>();
  private incomingHandler: ((event: IncomingMessageEvent) => void) | null = null;
  private recallHandler: ((sessionId: string, messageId: string) => void) | null = null;
  private statusHandler: ((connected: boolean, detail?: string) => void) | null = null;
  private verifiedSelfId: string | null = null;
  private manualDisconnect = false;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private reconnectAttempts = 0;

  constructor(private readonly options: OneBotV11Options) {}

  onIncoming(handler: (event: IncomingMessageEvent) => void): void {
    this.incomingHandler = handler;
  }

  onRecall(handler: (sessionId: string, messageId: string) => void): void {
    this.recallHandler = handler;
  }

  onStatusChange(handler: (connected: boolean, detail?: string) => void): void {
    this.statusHandler = handler;
  }

  isConnected(): boolean {
    return Boolean(this.ws && this.ws.readyState === WebSocket.OPEN && this.verifiedSelfId);
  }

  async connect(): Promise<{ ok: boolean; botSelfId?: string; botNickname?: string; detail?: string }> {
    this.manualDisconnect = false;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    await this.closeSocketOnly();

    const headers: Record<string, string> = {};
    if (this.options.accessToken) {
      headers.Authorization = `Bearer ${this.options.accessToken}`;
    }

    return new Promise((resolve) => {
      let settled = false;
      const ws = new WebSocket(this.options.wsUrl, { headers, handshakeTimeout: 6000 });
      this.ws = ws;

      const fail = (detail: string) => {
        if (settled) return;
        settled = true;
        ws.terminate();
        this.ws = null;
        this.verifiedSelfId = null;
        this.statusHandler?.(false, detail);
        resolve({ ok: false, detail });
      };

      ws.once('error', (err) => fail(`WebSocket 连接失败：${err.message}`));

      ws.on('close', () => {
        if (this.ws !== ws) return;
        const wasConnected = Boolean(this.verifiedSelfId);
        this.ws = null;
        this.verifiedSelfId = null;
        for (const p of this.pendingEchoes.values()) {
          clearTimeout(p.timer);
          p.reject(new Error('连接中断，未取得回执'));
        }
        this.pendingEchoes.clear();
        if (wasConnected && !this.manualDisconnect) {
          this.statusHandler?.(false, 'OneBot WebSocket 意外断开');
          this.scheduleReconnect();
        }
      });

      ws.on('message', (raw) => {
        try {
          const parsed = JSON.parse(raw.toString()) as Record<string, unknown>;
          if (typeof parsed.echo === 'string' && this.pendingEchoes.has(parsed.echo)) {
            const pending = this.pendingEchoes.get(parsed.echo)!;
            this.pendingEchoes.delete(parsed.echo);
            clearTimeout(pending.timer);
            pending.resolve(parsed);
            return;
          }
            if (this.verifiedSelfId && (parsed.self_id == null || String(parsed.self_id) === this.verifiedSelfId)) {
              void this.handleIncomingFrame(parsed);
            }
        } catch {
          // 忽略无法解析的异常帧
        }
      });

      ws.once('open', async () => {
        try {
          const info = await this.callAction('get_login_info', {});
          const data = (info.data ?? {}) as Record<string, unknown>;
          const actualId = String(data.user_id ?? '');
          const nickname = String(data.nickname ?? 'OneBot 机器人');

          if (!actualId) {
            return fail('get_login_info 未返回有效账号 ID');
          }
          if (this.options.expectedBotId && actualId !== this.options.expectedBotId) {
            return fail(`账号核验不符：预期 ${this.options.expectedBotId}，实际登录 ${actualId}，已立即停止`);
          }

          this.options.expectedBotId ||= actualId;
          this.verifiedSelfId = actualId;
          this.reconnectAttempts = 0;
          settled = true;
          this.statusHandler?.(true, `已连接 ${nickname} (${actualId})`);
          resolve({ ok: true, botSelfId: actualId, botNickname: nickname });
        } catch (err) {
          fail(`核验登录账号失败：${err instanceof Error ? err.message : String(err)}`);
        }
      });
    });
  }

  private scheduleReconnect(): void {
    if (this.manualDisconnect || !this.options.autoReconnect || this.reconnectTimer) return;
    const delays = [2000, 5000, 15000, 30000];
    const waitMs = delays[Math.min(this.reconnectAttempts, delays.length - 1)];
    this.reconnectAttempts++;
    this.statusHandler?.(false, `OneBot 已断开，将在 ${waitMs / 1000}s 后第 ${this.reconnectAttempts} 次自动重连…`);
    this.reconnectTimer = setTimeout(async () => {
      this.reconnectTimer = null;
      if (this.manualDisconnect) return;
      const res = await this.connect();
      if (!res.ok && !this.manualDisconnect) {
        this.scheduleReconnect();
      }
    }, waitMs);
  }

  private async closeSocketOnly(): Promise<void> {
    for (const [, p] of this.pendingEchoes) {
      clearTimeout(p.timer);
      p.reject(new Error('连接已关闭'));
    }
    this.pendingEchoes.clear();
    if (this.ws) {
      this.ws.removeAllListeners();
      this.ws.close();
      this.ws = null;
    }
    this.verifiedSelfId = null;
  }

  async disconnect(): Promise<void> {
    this.manualDisconnect = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    await this.closeSocketOnly();
    this.statusHandler?.(false, '已手动断开连接');
  }

  async reactEmoji(messageId: string, emojiId: string): Promise<SendReceipt> {
    if (!this.isConnected()) return { accepted: false, status: 'failed', detail: 'OneBot 未连接' };
    try {
      const resp = await this.callAction('set_msg_emoji_like', {
        message_id: Number(messageId) || messageId,
        emoji_id: String(emojiId),
      });
      return resp.retcode === 0
        ? { accepted: true, status: 'accepted' }
        : { accepted: false, status: 'failed', detail: `set_msg_emoji_like retcode=${String(resp.retcode)}` };
    } catch (err) {
      return { accepted: false, status: 'unknown', detail: err instanceof Error ? err.message : String(err) };
    }
  }

  /** 拉取机器人 QQ 收藏夹里已有的自定义表情图片 URL（NapCat / LLOneBot 扩展 API fetch_custom_face） */
  async fetchCustomFaces(count = 48): Promise<string[]> {
    if (!this.isConnected()) return [];
    try {
      const resp = await this.callAction('fetch_custom_face', { count });
      const raw = resp.data;
      if (!Array.isArray(raw)) return [];
      const urls: string[] = [];
      for (const item of raw) {
        if (typeof item === 'string' && item.trim()) urls.push(item.trim());
        else if (item && typeof item === 'object') {
          const u = String((item as Record<string, unknown>).url ?? (item as Record<string, unknown>).file ?? '').trim();
          if (u) urls.push(u);
        }
      }
      return Array.from(new Set(urls));
    } catch {
      return [];
    }
  }

  /** 拉取真实 QQ 好友列表与群列表（不会自动开放任何会话） */
  async fetchRoster(): Promise<{ ok: boolean; friends: RosterEntry[]; groups: RosterEntry[]; detail?: string }> {
    if (!this.isConnected()) {
      return { ok: false, friends: [], groups: [], detail: 'OneBot 尚未连接' };
    }

    const friends: RosterEntry[] = [];
    const groups: RosterEntry[] = [];
    const warnings: string[] = [];

    try {
      const fResp = await this.callAction('get_friend_list', {});
      if (fResp.retcode === 0 && Array.isArray(fResp.data)) {
        for (const item of fResp.data as Array<Record<string, unknown>>) {
          const uid = String(item.user_id ?? '');
          if (!uid || uid === this.verifiedSelfId) continue;
          const displayName = String(item.remark || item.nickname || '').trim() || uid;
          if (displayName !== uid) this.userNameCache.set(uid, displayName);
          friends.push({
            channelType: 'private',
            channelId: uid,
            name: displayName,
          });
        }
      }
    } catch (err) {
      warnings.push(`好友列表拉取受限：${err instanceof Error ? err.message : String(err)}`);
    }

    try {
      const gResp = await this.callAction('get_group_list', {});
      if (gResp.retcode === 0 && Array.isArray(gResp.data)) {
        for (const item of gResp.data as Array<Record<string, unknown>>) {
          const gid = String(item.group_id ?? '');
          if (!gid) continue;
          const gName = String(item.group_name || '').trim() || `QQ群 ${gid}`;
          this.groupNameCache.set(gid, gName);
          groups.push({
            channelType: 'group',
            channelId: gid,
            name: gName,
            memberCount: typeof item.member_count === 'number' ? item.member_count : undefined,
          });
        }
      }
    } catch (err) {
      warnings.push(`群列表拉取受限：${err instanceof Error ? err.message : String(err)}`);
    }

    return {
      ok: true,
      friends,
      groups,
      detail: warnings.length ? warnings.join('；') : `已同步 ${friends.length} 位好友、${groups.length} 个群`,
    };
  }

  async sendMessage(payload: OutboundMessagePayload): Promise<SendReceipt> {
    if (!this.isConnected()) {
      return { accepted: false, status: 'failed', detail: 'OneBot WebSocket 未连接' };
    }

    // 独立回戳动作
    if (payload.pokeTargetUserId) {
      try {
        const params =
          payload.channelType === 'group'
            ? { group_id: Number(payload.channelId) || payload.channelId, user_id: Number(payload.pokeTargetUserId) || payload.pokeTargetUserId }
            : { user_id: Number(payload.pokeTargetUserId) || payload.pokeTargetUserId };
        const resp = await this.callAction('send_poke', params);
        return resp.retcode === 0
          ? { accepted: true, status: 'accepted' }
          : { accepted: false, status: 'failed', detail: `send_poke retcode=${String(resp.retcode)}` };
      } catch (err) {
        return { accepted: false, status: 'unknown', detail: err instanceof Error ? err.message : String(err) };
      }
    }

    const segments: Array<{ type: string; data: Record<string, string> }> = [];
    const voiceFile = this.resolveMediaFile(payload.voiceLocalPath, payload.voiceBase64);
    const videoFile = this.resolveMediaFile(payload.videoLocalPath, payload.videoBase64);

    if (voiceFile) {
      // OneBot v11 规范：语音条（record）须作为独立消息发送，不能与文字/引用混在同条消息中
      segments.push({ type: 'record', data: { file: voiceFile } });
    } else if (videoFile) {
      // 视频同样须作为独立消息发送
      segments.push({ type: 'video', data: { file: videoFile } });
    } else {
      if (payload.quoteMessageId) {
        segments.push({ type: 'reply', data: { id: payload.quoteMessageId } });
      }
      if (payload.atUserId && payload.channelType === 'group') {
        segments.push({ type: 'at', data: { qq: payload.atUserId } });
        segments.push({ type: 'text', data: { text: ' ' } });
      }
      if (payload.text) {
        segments.push(...parseTextWithQQFaces(payload.text));
      }
      const imgFile = this.resolveMediaFile(payload.imageLocalPath, payload.imageBase64);
      if (imgFile) {
        const imgData: Record<string, string> = { file: imgFile };
        if (payload.isSticker) imgData.sub_type = '1';
        segments.push({ type: 'image', data: imgData });
      }
    }

    if (segments.length === 0) {
      return { accepted: false, status: 'failed', detail: '空消息段或本地媒体文件不可读，已跳过发送' };
    }

    const action = payload.channelType === 'group' ? 'send_group_msg' : 'send_private_msg';
    const params =
      payload.channelType === 'group'
        ? { group_id: Number(payload.channelId) || payload.channelId, message: segments }
        : { user_id: Number(payload.channelId) || payload.channelId, message: segments };

    try {
      const resp = await this.callAction(action, params);
      if (resp.status === 'async' || resp.retcode === 1 || (resp.retcode == null && resp.status !== 'failed')) {
        return { accepted: false, status: 'unknown', detail: '异步动作尚无最终回执' };
      }
      if (resp.retcode === 0 && resp.status !== 'failed') {
        const id = (resp.data as { message_id?: unknown } | undefined)?.message_id;
        const messageId = typeof id === 'number' || typeof id === 'string' ? String(id).trim() : '';
        if (resp.status === 'ok' && messageId) return { accepted: true, status: 'accepted', messageId };
        return { accepted: false, status: 'unknown', messageId: messageId || undefined, detail: '接入端未返回完整的消息编号和成功状态' };
      }
      return { accepted: false, status: 'failed', detail: `retcode=${String(resp.retcode)}` };
    } catch (err) {
      return {
        accepted: false,
        status: 'unknown',
        detail: `发送回执未知（绝不自动重发）：${err instanceof Error ? err.message : String(err)}`,
      };
    }
  }

  async verifyReceipt(type: 'group' | 'private', channelId: string, messageId: string): Promise<boolean> {
    if (!this.isConnected() || !messageId) return false;
    const r = await this.callAction('get_msg', { message_id: Number(messageId) || messageId });
    const data = r.data as Record<string, unknown> | undefined;
    const sender = data?.sender as Record<string, unknown> | undefined;
    return r.status === 'ok' && r.retcode === 0 && data?.message_type === type &&
      String(data.message_id) === messageId && String(sender?.user_id) === this.verifiedSelfId &&
      String(type === 'group' ? data.group_id : data.target_id) === channelId;
  }

  private resolveMediaFile(localPath?: string, inlineBase64?: string): string | null {
    if (inlineBase64) return inlineBase64.startsWith('base64://') ? inlineBase64 : `base64://${inlineBase64}`;
    if (!localPath) return null;
    if (this.options.mediaDeliveryMode === 'upload-base64') {
      try {
        const buf = fs.readFileSync(localPath);
        return `base64://${buf.toString('base64')}`;
      } catch {
        return null;
      }
    }
    return `file:///${localPath.replace(/\\/g, '/')}`;
  }

  private callAction(action: string, params: Record<string, unknown>, timeoutMs = 8000): Promise<Record<string, unknown>> {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
      return Promise.reject(new Error('OneBot WebSocket 未连接'));
    }
    const echo = `dss_${crypto.randomBytes(6).toString('hex')}`;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingEchoes.delete(echo);
        reject(new Error(`动作 ${action} 等待回执超时`));
      }, timeoutMs);
      timer.unref();

      this.pendingEchoes.set(echo, { resolve, reject, timer });
      this.ws!.send(JSON.stringify({ action, params, echo }));
    });
  }

  private async handleIncomingFrame(frame: Record<string, unknown>): Promise<void> {
    if (frame.neronet_backfill === true || frame.is_backfill === true) return;

    // 0. 撤回消息通知（group_recall / friend_recall）：立刻从连发缓冲中剔除
    if (frame.post_type === 'notice' && (frame.notice_type === 'group_recall' || frame.notice_type === 'friend_recall')) {
      const msgId = String(frame.message_id ?? '');
      const isGroup = frame.notice_type === 'group_recall';
      const channelId = isGroup ? String(frame.group_id ?? '') : String(frame.user_id ?? '');
      if (msgId && channelId) {
        if (isGroup) {
          const key = JSON.stringify([channelId, msgId]);
          this.recentMessages.delete(key);
          this.revoked.add(key);
          if (this.revoked.size > 1000) this.revoked.delete(this.revoked.values().next().value!);
        }
        this.recallHandler?.(`${isGroup ? 'group' : 'private'}:${channelId}`, msgId);
      }
      return;
    }

    // 1. 戳一戳通知
    if (frame.post_type === 'notice' && frame.notice_type === 'notify' && frame.sub_type === 'poke') {
      const targetId = String(frame.target_id ?? '');
      const senderId = String(frame.user_id ?? '');
      if (!senderId || senderId === this.verifiedSelfId || targetId !== this.verifiedSelfId) return;
      const isGroup = Boolean(frame.group_id);
      const channelId = isGroup ? String(frame.group_id) : senderId;
      this.incomingHandler?.({
        eventId: `poke_${Date.now()}_${senderId}`,
        accountId: this.options.accountId,
        adapterKind: 'onebot-v11',
        channelType: isGroup ? 'group' : 'private',
        channelId,
        channelName: isGroup ? `QQ群 ${channelId}` : senderId,
        senderId,
        senderName: senderId,
        text: '',
        mentionsBot: false,
        repliesToBot: false,
        isPoke: true,
        timestamp: typeof frame.time === 'number' ? frame.time * 1000 : Date.now(),
      });
      return;
    }

    if (frame.post_type !== 'message') return;

    const senderId = String(frame.user_id ?? '');
    if (!senderId || (this.verifiedSelfId && senderId === this.verifiedSelfId)) return;

    const isGroup = frame.message_type === 'group';
    const channelId = isGroup ? String(frame.group_id ?? '') : senderId;
    const senderObj = (frame.sender ?? {}) as Record<string, unknown>;
    let senderName = String(senderObj.card || senderObj.nickname || '').trim();
    if (!senderName || senderName === senderId) {
      senderName = await this.resolveUserName(senderId);
    } else if (!isGroup) {
      this.userNameCache.set(senderId, senderName);
    }
    const channelName = isGroup ? (this.groupNameCache.get(channelId) || `QQ群 ${channelId}`) : senderName;
    const messageId = String(frame.message_id ?? crypto.randomUUID());

    let text = '';
    let mentionsBot = false;
    let mentionsOtherUser = false;
    let replyId: string | null = null;
    let mediaType: 'image' | 'voice' | undefined;
    let mediaDescription: string | undefined;
    let mediaUrl: string | undefined;
    let mediaFile: string | undefined;
    let mediaLocalPath: string | undefined;
    let mediaMimeType: string | undefined;
    let mediaSizeBytes: number | undefined;
    let isStickerHint = false;

    if (Array.isArray(frame.message)) {
      for (const seg of frame.message as Array<{ type?: string; data?: Record<string, unknown> }>) {
        if (seg.type === 'text') text += String(seg.data?.text ?? '');
        else if (seg.type === 'face' && seg.data?.id !== undefined) text += formatIncomingQQFace(String(seg.data.id));
        else if (seg.type === 'at') {
          const atTarget = String(seg.data?.qq ?? '');
          if (atTarget === this.verifiedSelfId) mentionsBot = true;
          else if (atTarget && atTarget !== 'all') mentionsOtherUser = true;
        } else if (seg.type === 'reply' && seg.data?.id) replyId = String(seg.data.id);
        else if (seg.type === 'image') {
          mediaType = 'image';
          isStickerHint = String(seg.data?.sub_type ?? '') === '1' || String(seg.data?.summary || '').includes('动画表情');
          const imgSummary = String(seg.data?.summary || '').trim();
          mediaUrl = String(seg.data?.url || '').trim() || undefined;
          mediaFile = String(seg.data?.file || '').trim() || undefined;
          const localCandidate = String(seg.data?.path || '').trim() || (mediaFile && fs.existsSync(mediaFile) ? mediaFile : '');
          const cachedImg = await this.cacheIncomingImage(messageId, localCandidate, mediaUrl);
          if (cachedImg) {
            mediaLocalPath = cachedImg.localPath;
            mediaMimeType = cachedImg.mimeType;
            mediaSizeBytes = cachedImg.sizeBytes;
          }
          const imgRef = mediaLocalPath || mediaUrl || mediaFile || '';
          const kindLabel = isStickerHint ? '自定义表情图片' : '图片';
          mediaDescription = cachedImg?.oversized
            ? `[收到${kindLabel}，但超过 ${this.options.maxMediaMb ?? 16}MiB 上限已跳过读取]`
            : `[收到${kindLabel}${imgSummary ? ` ${imgSummary}` : ''}${imgRef ? `：${imgRef}` : ''}]`;
        } else if (seg.type === 'forward' && seg.data?.id) {
          const summary = await this.describeForwardMessage(String(seg.data.id));
          if (summary) text += (text ? '\n' : '') + summary;
        } else if (seg.type === 'record') {
          mediaType = 'voice';
          const file = String(seg.data?.file || '').trim();
          const url = String(seg.data?.url || '').trim();
          const localPath = String(seg.data?.path || '').trim();
          mediaFile = file || undefined;
          mediaUrl = url || undefined;
          const voiceInfo = await this.describeIncomingVoice(messageId, file, localPath, url);
          mediaDescription = voiceInfo.description;
          if (voiceInfo.localPath) mediaLocalPath = voiceInfo.localPath;
        }
      }
    } else if (typeof frame.raw_message === 'string') {
      text = frame.raw_message;
    }

    const trimmed = text.trim();

    // 缓存近期同群消息（含纯图片/语音消息！方便后续引用纯图时完整解析原图）
    const cacheKey = JSON.stringify([channelId, messageId]);
    if (isGroup && this.revoked.has(cacheKey)) return;
    if (isGroup && (trimmed || mediaDescription)) {
      this.recentMessages.set(cacheKey, {
        messageId,
        senderId,
        senderName,
        text: trimmed || mediaDescription || '[媒体消息]',
        channelId,
        mediaLocalPath,
        mediaMimeType,
        mediaUrl,
      });
      if (this.recentMessages.size > 500) {
        const oldest = this.recentMessages.keys().next().value;
        if (oldest) this.recentMessages.delete(oldest);
      }
    }

    // 引用消息核验（仅认可本机同群缓存或同群核实过的单条原文与原图）
    let quotedMessage: IncomingMessageEvent['quotedMessage'];
    let repliesToBot = false;
    let repliesToOtherUser = false;
    if (replyId && !(isGroup && this.revoked.has(JSON.stringify([channelId, replyId])))) {
      const cached = isGroup ? this.recentMessages.get(JSON.stringify([channelId, replyId])) : undefined;
      if (cached && cached.channelId === channelId) {
        quotedMessage = cached;
        if (cached.senderId === this.verifiedSelfId) repliesToBot = true;
        else if (cached.senderId && cached.senderId !== senderId) repliesToOtherUser = true;
      } else {
        try {
          const msgResp = await this.callAction('get_msg', { message_id: Number(replyId) || replyId });
          const d = (msgResp.data ?? {}) as Record<string, unknown>;
          const qSender = (d.sender ?? {}) as Record<string, unknown>;
          const qSenderId = String(qSender.user_id ?? d.user_id ?? '');
          const qGroupId = d.group_id !== undefined ? String(d.group_id) : '';
          const sameChannel = isGroup ? d.message_type === 'group' && qGroupId === channelId :
            d.message_type === 'private' && !qGroupId &&
              (qSenderId === channelId || (qSenderId === this.verifiedSelfId && String(d.target_id) === channelId));
          if (sameChannel && qSenderId && msgResp.retcode === 0 && String(d.message_id) === replyId) {
            if (qSenderId === this.verifiedSelfId) repliesToBot = true;
            else if (qSenderId && qSenderId !== senderId) repliesToOtherUser = true;
            let qLocalPath: string | undefined;
            let qMime: string | undefined;
            let qUrl: string | undefined;
            let qText = String(d.raw_message ?? '');
            if (Array.isArray(d.message)) {
              const txtParts: string[] = [];
              for (const seg of d.message as Array<{ type?: string; data?: Record<string, unknown> }>) {
                if (seg.type === 'text') txtParts.push(String(seg.data?.text ?? ''));
                else if (seg.type === 'image') {
                  qUrl = String(seg.data?.url || '').trim() || undefined;
                  const qFile = String(seg.data?.path || seg.data?.file || '').trim();
                  const qCached = await this.cacheIncomingImage(`q_${replyId}`, qFile && fs.existsSync(qFile) ? qFile : '', qUrl);
                  if (qCached && !qCached.oversized) {
                    qLocalPath = qCached.localPath;
                    qMime = qCached.mimeType;
                  }
                  txtParts.push(`[图片${qLocalPath ? `：${qLocalPath}` : qUrl ? `：${qUrl}` : ''}]`);
                }
              }
              if (txtParts.length) qText = txtParts.join(' ').trim();
            }
            quotedMessage = {
              messageId: replyId,
              senderId: qSenderId,
              senderName: String(qSender.card || qSender.nickname || qSenderId),
              text: qText,
              channelId: isGroup ? qGroupId : channelId,
              mediaLocalPath: qLocalPath,
              mediaMimeType: qMime,
              mediaUrl: qUrl,
            };
          }
        } catch {
          // 无法核实来源时不补猜
        }
      }
    }

    this.incomingHandler?.({
      eventId: messageId,
      accountId: this.options.accountId,
      adapterKind: 'onebot-v11',
      channelType: isGroup ? 'group' : 'private',
      channelId,
      channelName,
      senderId,
      senderName,
      text: trimmed,
      mentionsBot,
      repliesToBot,
      mentionsOtherUser,
      repliesToOtherUser,
      mediaType,
      mediaSizeBytes,
      mediaDescription,
      mediaUrl,
      mediaFile,
      mediaLocalPath,
      mediaMimeType,
      isStickerHint,
      quoteRequested: !!replyId,
      quotedMessage: quotedMessage ? { ...quotedMessage, accountId: this.options.accountId, channelType: isGroup ? 'group' : 'private' } : undefined,
      timestamp: typeof frame.time === 'number' ? frame.time * 1000 : Date.now(),
    });
  }

  /** 将入站 QQ 图片缓存到本机临时目录（严格校验单文件大小上限，便于宿主原生多模态直读） */
  private async cacheIncomingImage(
    messageId: string,
    localPath: string,
    url?: string,
  ): Promise<{ localPath?: string; mimeType?: string; sizeBytes?: number; oversized?: boolean } | null> {
    const maxBytes = (this.options.maxMediaMb ?? 16) * 1024 * 1024;
    if (localPath && fs.existsSync(localPath)) {
      try {
        const st = fs.statSync(localPath);
        if (st.size > maxBytes) return { sizeBytes: st.size, oversized: true };
        const ext = path.extname(localPath).toLowerCase();
        const mime = ext === '.png' ? 'image/png' : ext === '.webp' ? 'image/webp' : ext === '.gif' ? 'image/gif' : 'image/jpeg';
        return { localPath, mimeType: mime, sizeBytes: st.size };
      } catch {
        return null;
      }
    }
    if (!url || !/^https?:\/\//i.test(url) || !this.options.mediaCacheDir) return null;
    try {
      const res = await fetch(url, { signal: AbortSignal.timeout(12_000) });
      if (!res.ok) return null;
      const contentLength = Number(res.headers.get('content-length') || '0');
      if (contentLength > maxBytes) return { sizeBytes: contentLength, oversized: true };
      const buf = Buffer.from(await res.arrayBuffer());
      if (buf.length > maxBytes) return { sizeBytes: buf.length, oversized: true };
      const ct = (res.headers.get('content-type') || 'image/jpeg').split(';')[0].trim().toLowerCase();
      const ext = ct.includes('png') ? '.png' : ct.includes('webp') ? '.webp' : ct.includes('gif') ? '.gif' : '.jpg';
      if (!fs.existsSync(this.options.mediaCacheDir)) fs.mkdirSync(this.options.mediaCacheDir, { recursive: true });
      const safeId = messageId.replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 48);
      const outPath = path.join(this.options.mediaCacheDir, `qq_${safeId}_${crypto.randomUUID()}${ext}`);
      fs.writeFileSync(outPath, buf);
      return { localPath: outPath, mimeType: ct.startsWith('image/') ? ct : 'image/jpeg', sizeBytes: buf.length };
    } catch {
      return null;
    }
  }

  /** 解析入站 QQ 语音条：兼容 NapCat(voice_msg_to_text) / LLOneBot(fetch_ptt_text) / get_record(本地或base64落盘) + ASR 兜底 */
  private async describeIncomingVoice(
    messageId: string,
    file: string,
    localPath: string,
    url: string,
  ): Promise<{ description: string; localPath?: string; transcript?: string }> {
    let transcript = '';
    let resolvedFile = localPath && fs.existsSync(localPath) ? localPath : '';
    const msgIdArg = Number(messageId) || messageId;

    // 1. 并发探测 NapCat(voice_msg_to_text) 与 LLOneBot/Lagrange(fetch_ptt_text) 语音转文字，谁先返回有效文字立刻采用，零等待浪费
    const extractPttText = (resp: Record<string, unknown>): string => {
      if (resp.retcode !== 0 && resp.status !== 'ok') return '';
      const d = resp.data;
      if (typeof d === 'string' && d.trim()) return d.trim();
      if (d && typeof d === 'object') {
        const obj = d as Record<string, unknown>;
        return String(obj.text || obj.result || obj.content || '').trim();
      }
      return '';
    };
    try {
      transcript = await Promise.any(
        (['voice_msg_to_text', 'fetch_ptt_text'] as const).map(async (actionName) => {
          const resp = await this.callAction(actionName, { message_id: msgIdArg }, 2500);
          const txt = extractPttText(resp);
          if (!txt) throw new Error('empty');
          return txt;
        }),
      );
    } catch {
      // 两个原生转写接口均未返回有效文字时继续走 get_record + ASR 兜底
    }

    // 2. 若还没有可访问的本机音频路径，调用 get_record 获取 wav/mp3 或 base64 并缓存到本机 media-cache
    if (!resolvedFile && file) {
      for (const fmt of ['wav', 'mp3'] as const) {
        if (resolvedFile) break;
        try {
          const recResp = await this.callAction('get_record', { file, out_format: fmt }, 2500);
          if (recResp.retcode !== 0 && recResp.status !== 'ok') continue;
          const d = (recResp.data ?? {}) as Record<string, unknown>;
          const f = String(d.file || d.path || '').trim();
          if (f && fs.existsSync(f)) {
            resolvedFile = f;
            break;
          }
          const b64 = String(d.base64 || '').trim();
          if (b64 && this.options.mediaCacheDir) {
            fs.mkdirSync(this.options.mediaCacheDir, { recursive: true });
            const safeId = messageId.replace(/[^a-zA-Z0-9_-]/g, '_');
            const outPath = path.join(this.options.mediaCacheDir, `voice-${safeId}.${fmt}`);
            const buf = Buffer.from(b64.replace(/^data:[^;]+;base64,/, ''), 'base64');
            if (buf.length > 0 && buf.length <= (this.options.maxMediaMb ?? 16) * 1024 * 1024) {
              fs.writeFileSync(outPath, buf);
              resolvedFile = outPath;
              break;
            }
          }
          const recUrl = String(d.url || '').trim();
          if (recUrl && !url) url = recUrl;
        } catch {
          // 继续尝试下一种格式
        }
      }
    }

    // 3. 若平台原生未返回文字，但拿到了本地音频路径或远程 URL 且配置了 ASR 兜底，则调用兜底转写
    const asrTarget = resolvedFile || url;
    if (!transcript && asrTarget && this.options.asrFallback) {
      try {
        const fallbackText = await this.options.asrFallback(asrTarget);
        if (fallbackText) transcript = fallbackText.trim();
      } catch {
        // 兜底失败安静回退
      }
    }

    const parts: string[] = [];
    if (transcript) parts.push(`语音转写：「${transcript}」`);
    else parts.push('发来一条QQ语音条（QQ网关未返回转写，且未启用 ASR 兜底）');
    const ref = resolvedFile || url || file;
    if (ref) parts.push(`音频=${ref}`);
    return {
      description: `[${parts.join('，')}]`,
      localPath: resolvedFile || undefined,
      transcript: transcript || undefined,
    };
  }

  /** 解析合并转发聊天记录（最多取前 12 条，防上下文撑爆） */
  private async describeForwardMessage(forwardId: string): Promise<string> {
    try {
      const resp = await this.callAction('get_forward_msg', { id: forwardId });
      const data = (resp.data ?? {}) as Record<string, unknown>;
      const list = Array.isArray(data.messages) ? data.messages : Array.isArray(data.message) ? data.message : [];
      if (!list.length) return `[合并转发记录 #${forwardId}]`;
      const lines: string[] = [];
      for (const item of list.slice(0, 12) as Array<Record<string, unknown>>) {
        const sender = (item.sender ?? {}) as Record<string, unknown>;
        const who = String(sender.nickname || sender.card || item.user_id || '某成员');
        let content = '';
        if (typeof item.raw_message === 'string') {
          content = item.raw_message;
        } else if (Array.isArray(item.content)) {
          content = (item.content as Array<{ type?: string; data?: Record<string, unknown> }>)
            .map((s) => (s.type === 'text' ? String(s.data?.text ?? '') : `[${s.type}]`))
            .join('');
        } else if (typeof item.content === 'string') {
          content = item.content;
        }
        if (content.trim()) lines.push(`  ${who}：${content.trim().slice(0, 120)}`);
      }
      return lines.length ? `[合并转发记录（共 ${list.length} 条）]\n${lines.join('\n')}` : `[合并转发记录 #${forwardId}]`;
    } catch {
      return `[合并转发记录 #${forwardId}]`;
    }
  }

  /** 三级昵称解析：好友列表缓存 → get_stranger_info 补查 → 回退 QQ 号 */
  private async resolveUserName(userId: string): Promise<string> {
    const cached = this.userNameCache.get(userId);
    if (cached) return cached;
    try {
      const resp = await this.callAction('get_stranger_info', { user_id: Number(userId) || userId });
      const data = (resp.data ?? {}) as Record<string, unknown>;
      const nick = String(data.remark || data.nick || data.nickname || '').trim();
      if (nick && nick !== userId) {
        this.userNameCache.set(userId, nick);
        return nick;
      }
    } catch {
      // 接口受限时安静回退
    }
    return userId;
  }
}
