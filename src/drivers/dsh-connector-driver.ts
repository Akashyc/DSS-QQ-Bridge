import crypto from 'node:crypto';
import type {
  HostCapabilityManifest,
  HostProbeResult,
  HostTurnInput,
  HostTurnResult,
} from '../types/protocol.js';
import type { HostDriver, HostRemoteSessionSummary, HostRemoteWorkspaceSummary } from './host-driver.js';
import { formatEmojiPolicyHint, formatNaturalAmbientPrompt } from '../adapters/qq-faces.js';

export interface DshConnectorDriverOptions {
  /** DSH Desktop 内置接入插件地址，默认 http://127.0.0.1:3790（绝不自动连接） */
  endpointUrl?: string;
  token?: string;
  timeoutMs?: number;
}

/**
 * 真实 DeepSeek Harness Desktop 驱动（通过 dsh-connector 插件接入）
 * - 桥内完全不选模型、不碰模型 API Key，全部复用 DSH Desktop 自身配置
 * - 支持 listHostSessions() 拉取 DSH Desktop 中的真实会话列表供用户点选绑定
 * - 支持 createHostSession() 直接在 DSH Desktop 中新建隔离会话
 * - 支持原生在途取消 (/sessions/:id/cancel)
 */
export class DshConnectorDriver implements HostDriver {
  readonly id = 'dsh-desktop-connector';
  readonly capabilities: HostCapabilityManifest = {
    driverId: 'dsh-desktop-connector',
    hostType: 'dsh',
    displayName: '真实 DSH Desktop (会话接入器)',
    runtimeKind: 'persistent',
    supportsIntermediateSteps: true,
    supportsNativeCancel: true,
    supportsNativeMultimodal: true,
    toolExecutionMode: 'host-mcp',
    notes: '直连 DSH Desktop 内的 dsh-connector 插件：桥内零模型配置，支持多步骤实时过渡句、原生多模态图片直喂、原生中断回合与工作区直绑。',
  };

  private endpointUrl: string;
  private token: string;
  private timeoutMs: number;
  private readonly boundSessions = new Map<string, string>();
  private readonly activeTurnSession = new Map<string, string>();
  private readonly faceHintSent = new Set<string>();
  private readonly lastEmojiPolicySent = new Map<string, string>();

  constructor(options: DshConnectorDriverOptions = {}) {
    this.endpointUrl = (options.endpointUrl || 'http://127.0.0.1:3790').replace(/\/+$/, '');
    this.token = options.token || '';
    this.timeoutMs = options.timeoutMs ?? 300_000;
  }

  getConfig(): { endpointUrl: string; hasToken: boolean } {
    return { endpointUrl: this.endpointUrl, hasToken: Boolean(this.token) };
  }

  updateConfig(patch: { endpointUrl?: string; token?: string }): void {
    if (patch.endpointUrl) this.endpointUrl = patch.endpointUrl.trim().replace(/\/+$/, '');
    if (patch.token !== undefined) this.token = patch.token.trim();
  }

  private headers(): Record<string, string> {
    const h: Record<string, string> = { 'Content-Type': 'application/json' };
    if (this.token) h.Authorization = `Bearer ${this.token}`;
    return h;
  }

  async probe(_agentName: string, _soulId: string | null): Promise<HostProbeResult> {
    try {
      const res = await fetch(`${this.endpointUrl}/health`, {
        headers: this.headers(),
        signal: AbortSignal.timeout(4000),
      });
      if (!res.ok) {
        return {
          online: false,
          authenticated: false,
          agentReady: false,
          soulReady: false,
          capabilities: this.capabilities,
          reason: `DSH 接入器响应异常 (HTTP ${res.status})`,
        };
      }
      const data = (await res.json()) as { ok?: boolean; sessionControllerReady?: boolean };
      const ok = Boolean(data.ok && data.sessionControllerReady);
      return {
        online: ok,
        authenticated: ok,
        agentReady: ok,
        soulReady: ok,
        capabilities: this.capabilities,
        reason: ok
          ? `已连通 DSH Desktop 接入器 (${this.endpointUrl})，可直接拉取并绑定真实 DSH 会话`
          : 'DSH 接入器在线，但 sessionController 尚未就绪',
      };
    } catch (err) {
      return {
        online: false,
        authenticated: false,
        agentReady: false,
        soulReady: false,
        capabilities: this.capabilities,
        reason: `未检测到运行中的 DSH 接入器 (${this.endpointUrl})：请先在 DSH Desktop 安装并启用 dsh-connector 插件后再点探测（${err instanceof Error ? err.message : String(err)}）`,
      };
    }
  }

  async listHostWorkspaces(): Promise<HostRemoteWorkspaceSummary[]> {
    const res = await fetch(`${this.endpointUrl}/workspaces`, {
      headers: this.headers(),
      signal: AbortSignal.timeout(6000),
    });
    if (!res.ok) {
      throw new Error(`拉取 DSH 工作区列表失败 (HTTP ${res.status})，请确认已将 dsh-connector 更新至 0.2.0`);
    }
    const data = (await res.json()) as { ok?: boolean; items?: HostRemoteWorkspaceSummary[]; error?: string };
    if (!data.ok) throw new Error(data.error || '拉取 DSH 工作区列表失败');
    return data.items ?? [];
  }

  async listHostSessions(): Promise<HostRemoteSessionSummary[]> {
    const res = await fetch(`${this.endpointUrl}/sessions`, {
      headers: this.headers(),
      signal: AbortSignal.timeout(6000),
    });
    if (!res.ok) {
      throw new Error(`拉取 DSH 会话列表失败 (HTTP ${res.status})`);
    }
    const data = (await res.json()) as { ok?: boolean; items?: HostRemoteSessionSummary[]; error?: string };
    if (!data.ok) throw new Error(data.error || '拉取 DSH 会话列表失败');
    return data.items ?? [];
  }

  async createHostSession(title?: string, cwd?: string, workspaceId?: string): Promise<{ hostSessionId: string; title?: string }> {
    const res = await fetch(`${this.endpointUrl}/sessions`, {
      method: 'POST',
      headers: this.headers(),
      body: JSON.stringify({
        title,
        ...(workspaceId ? { workspaceId } : {}),
        ...(cwd ? { cwd } : {}),
      }),
      signal: AbortSignal.timeout(10_000),
    });
    if (!res.ok) {
      throw new Error(`在 DSH 新建隔离会话失败 (HTTP ${res.status})`);
    }
    const data = (await res.json()) as { ok?: boolean; hostSessionId?: string; title?: string; error?: string };
    if (!data.ok || !data.hostSessionId) throw new Error(data.error || 'DSH 未返回新会话 ID');
    return { hostSessionId: data.hostSessionId, title: data.title };
  }

  async ensureSession(
    sessionKey: string,
    _soulId: string | null,
    cwd?: string,
    workspaceId?: string,
    title?: string,
  ): Promise<{ hostSessionId: string; isolated: boolean }> {
    let existing = this.boundSessions.get(sessionKey);
    if (!existing) {
      const created = await this.createHostSession(title || `QQ · ${sessionKey}`, cwd, workspaceId);
      existing = created.hostSessionId;
      this.boundSessions.set(sessionKey, existing);
    }
    return { hostSessionId: existing, isolated: true };
  }

  getBoundSessionId(sessionKey: string): string | null {
    return this.boundSessions.get(sessionKey) ?? null;
  }

  setBoundSessionId(sessionKey: string, hostSessionId: string | null): void {
    if (hostSessionId) {
      this.boundSessions.set(sessionKey, hostSessionId);
    } else {
      this.boundSessions.delete(sessionKey);
    }
  }

  buildContextHint(channelType: 'private' | 'group', soulId: string | null): string {
    const role = soulId ? `角色=${soulId}，` : '';
    return channelType === 'group'
      ? `[QQ群聊公开上下文 · ${role}禁止泄露私聊事实与本机路径]`
      : `[QQ本人私聊 · ${role}陪伴优先]`;
  }

  describeTools(): { mode: 'host-mcp' | 'bridge-structured'; exposedTools: string[] } {
    return { mode: 'host-mcp', exposedTools: ['dsh-native-session-tools'] };
  }

  async cancelTurn(turnId: string): Promise<boolean> {
    const sessionId = this.activeTurnSession.get(turnId);
    if (!sessionId) return false;
    return this.cancelByHostSessionId(sessionId);
  }

  async cancelSessionTurn(sessionKey: string): Promise<boolean> {
    const hostSessionId = this.boundSessions.get(sessionKey);
    if (!hostSessionId) return false;
    return this.cancelByHostSessionId(hostSessionId);
  }

  private async cancelByHostSessionId(hostSessionId: string): Promise<boolean> {
    try {
      const res = await fetch(`${this.endpointUrl}/sessions/${encodeURIComponent(hostSessionId)}/cancel`, {
        method: 'POST',
        headers: this.headers(),
        signal: AbortSignal.timeout(5000),
      });
      return res.ok;
    } catch {
      return false;
    }
  }

  async runTurn(input: HostTurnInput): Promise<HostTurnResult> {
    const turnId = `dshc_${crypto.randomBytes(4).toString('hex')}`;
    try {
      const { hostSessionId } = await this.ensureSession(input.sessionKey, input.soulId ?? null);
      this.activeTurnSession.set(turnId, hostSessionId);

      const contextBlocks: string[] = [];
      const lines: string[] = [];
      const currentSessionId = input.sessionKey;
      const emojiHint = formatEmojiPolicyHint(input.emojiPolicy);
      if (!this.faceHintSent.has(hostSessionId)) {
        this.faceHintSent.add(hostSessionId);
        contextBlocks.push('[QQ桥提示] ① 主会话普通文字回复请直接写在回复正文中由桥自动同步到 QQ，切勿调用 qq_send_text（该工具仅限后台创作子代理在确定失败时携带 taskId 调用）；② 表情使用须遵守当前会话的「表情策略」；③ 自定义表情包由你自主经营，看到有趣/贴合人设的表情图片可调 qq_collect_sticker 收藏，也可调 qq_discover_stickers 从收藏夹或本机表情目录挑选入库；④ 发语音/图/视频/戳一戳/贴表情请调对应 QQ MCP 工具并传入 sessionId，严禁把本机磁盘绝对路径贴进 QQ 群聊正文；⑤ 仅在本轮有桥登记的任务编号和创作许可时派发后台创作。');
      }
      const policyCacheKey = `${hostSessionId}::${currentSessionId}`;
      if (emojiHint.fullRule && this.lastEmojiPolicySent.get(policyCacheKey) !== emojiHint.fullRule) {
        this.lastEmojiPolicySent.set(policyCacheKey, emojiHint.fullRule);
        contextBlocks.push(`[当前会话表情策略] ${emojiHint.fullRule}`);
      }
      const compactEmojiSuffix = emojiHint.compactTag ? ` ${emojiHint.compactTag}` : '';
      const noticeHeader =
        input.channelType === 'group'
          ? `【QQ群 · ${input.channelName}】(${input.channelId} · sessionId=${currentSessionId}${compactEmojiSuffix})`
          : `【QQ私聊】(sessionId=${currentSessionId}${compactEmojiSuffix})`;
      lines.push(noticeHeader);
      // 本人发言绝不传 QQ 网名误导 Agent：若配置了本人称呼则直接用该称呼，否则提示 Agent 沿用平时对本人的称呼
      const speakerLabel = input.isOwner
        ? input.ownerDisplayName
          ? `用户本人「${input.ownerDisplayName}」(QQ:${input.speakerId})`
          : `用户本人(即与你对话的本人用户，请沿用你平时对用户的称呼，勿用QQ网名；QQ:${input.speakerId})`
        : `${input.channelType === 'group' ? '群友' : '好友'}「${input.speakerDisplayName}」(QQ:${input.speakerId})`;
      if (input.recentContext && input.recentContext.length > 0) {
        const ctxLines = ['[本群近期公开对话（供理解前情，包含群友消息与语音转写）]'];
        for (const ctxMsg of input.recentContext) {
          ctxLines.push(`- ${ctxMsg.isBot ? '你(刚才说)' : ctxMsg.senderName}：${ctxMsg.text}`);
        }
        contextBlocks.push(ctxLines.join('\n'));
      }
      if (input.quotedMessage) {
        lines.push(`[引用 ${input.quotedMessage.senderName}：「${input.quotedMessage.text}」]`);
      }
      for (const m of input.messages) {
        lines.push(`${speakerLabel}：${m.text}`);
      }
      if (input.isNaturalChimeIn) {
        lines.push(formatNaturalAmbientPrompt(input.naturalMeta, currentSessionId));
      }
      if (input.deliveryId) {
        lines.push(
          `本轮 QQ 媒体/互动工具参数 sessionId=${input.sessionKey} deliveryId=${input.deliveryId}（普通文字直接回复正文即可，勿调 qq_send_text，勿把编号发到聊天中）。`,
        );
      }
      if (input.creativeSubagentHint) {
        lines.push(input.creativeSubagentHint);
      }

      const payloadText = lines.join('\n');
      const contextPayload = contextBlocks.length > 0 ? contextBlocks : undefined;

      const imagesPayload = input.images && input.images.length > 0 ? input.images : undefined;

      // 优先走 SSE 流式接口（v0.2.3+）：多步骤时每步过渡句实时发回 QQ，不再等 1 分钟后一坨发出
      if (input.allowIntermediateSteps && input.onIntermediateStep) {
        const streamRes = await fetch(`${this.endpointUrl}/sessions/${encodeURIComponent(hostSessionId)}/turn-stream`, {
          method: 'POST',
          headers: this.headers(),
          body: JSON.stringify({
            text: payloadText,
            contextBlocks: contextPayload,
            images: imagesPayload,
            timeoutMs: this.timeoutMs,
          }),
          signal: AbortSignal.timeout(this.timeoutMs + 10_000),
        });

        if (streamRes.ok && streamRes.body) {
          const reader = streamRes.body.getReader();
          const decoder = new TextDecoder('utf-8');
          let buf = '';
          let finalReply: string | undefined;
          let finalMediaFiles: Array<{ kind: 'voice' | 'image' | 'video'; localPath?: string }> | undefined;
          let streamErr: string | undefined;

          while (true) {
            const { value, done } = await reader.read();
            if (done) break;
            buf += decoder.decode(value, { stream: true });
            let idx = buf.indexOf('\n');
            while (idx >= 0) {
              const rawLine = buf.slice(0, idx).trim();
              buf = buf.slice(idx + 1);
              if (rawLine.startsWith('data:')) {
                try {
                  const evt = JSON.parse(rawLine.slice(5).trim()) as {
                    type?: string;
                    text?: string;
                    replyText?: string;
                    mediaFiles?: Array<{ kind: 'voice' | 'image' | 'video'; localPath?: string }>;
                    error?: string;
                  };
                  if (evt.type === 'step' && evt.text) {
                    input.onIntermediateStep(evt.text);
                  } else if (evt.type === 'done') {
                    finalReply = evt.replyText || undefined;
                    if (Array.isArray(evt.mediaFiles) && evt.mediaFiles.length > 0) {
                      finalMediaFiles = evt.mediaFiles;
                    }
                  } else if (evt.type === 'error') {
                    streamErr = evt.error || 'DSH 流式对话失败';
                  }
                } catch {
                  // 忽略心跳或非 JSON 行
                }
              }
              idx = buf.indexOf('\n');
            }
          }

          if (streamErr) {
            return { turnId, status: 'failed', error: streamErr };
          }
          return {
            turnId,
            status: 'completed',
            replyText: finalReply,
            mediaFiles: finalMediaFiles,
          };
        }
        // 若旧版 dsh-connector 返回 404，平滑回退到 /turn
        if (streamRes.status !== 404) {
          const errBody = await streamRes.text().catch(() => '');
          return { turnId, status: 'failed', error: errBody || `DSH 接入器调用失败 (HTTP ${streamRes.status})` };
        }
      }

      const res = await fetch(`${this.endpointUrl}/sessions/${encodeURIComponent(hostSessionId)}/turn`, {
        method: 'POST',
        headers: this.headers(),
        body: JSON.stringify({
          text: payloadText,
          contextBlocks: contextPayload,
          images: imagesPayload,
          timeoutMs: this.timeoutMs,
        }),
        signal: AbortSignal.timeout(this.timeoutMs + 5000),
      });

      const data = (await res.json()) as {
        ok?: boolean;
        replyText?: string;
        mediaFiles?: Array<{ kind: 'voice' | 'image' | 'video'; localPath?: string }>;
        error?: string;
      };
      if (!res.ok || !data.ok) {
        return { turnId, status: 'failed', error: data.error || `DSH 接入器调用失败 (HTTP ${res.status})` };
      }
      return {
        turnId,
        status: 'completed',
        replyText: data.replyText || undefined,
        mediaFiles: Array.isArray(data.mediaFiles) && data.mediaFiles.length > 0 ? data.mediaFiles : undefined,
      };
    } catch (err) {
      return {
        turnId,
        status: 'failed',
        error: `无法调用 DSH Desktop 接入器：${err instanceof Error ? err.message : String(err)}`,
      };
    } finally {
      this.activeTurnSession.delete(turnId);
    }
  }
}
