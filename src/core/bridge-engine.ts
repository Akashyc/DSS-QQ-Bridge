import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import type {
  AccountConfig,
  AdapterKind,
  CreativeTask,
  DiagnosticRecord,
  HostMigrationDiff,
  HostSessionBinding,
  IncomingMessageEvent,
  LiveStreamItem,
  OwnerBindChallenge,
  PendingGroupApproval,
  ResolvedSessionPreferences,
  RuleSimulationInput,
  RuleSimulationResult,
  RuleSimulationRound,
  SessionConfig,
  SessionPreferenceOverrides,
  StickerItem,
  StreamDecisionTag,
  TemplateId,
} from '../types/protocol.js';
import { LocalStateStore, scanLocalDshProfiles, type LocalCredentialsMap, type PersistedDedupeReceipts } from '../storage/state-store.js';
import { DEFAULT_GROUP_PREFERENCES, DEFAULT_PRIVATE_PREFERENCES, SESSION_TEMPLATES } from '../config/templates.js';
import { resolveSessionPreferences } from '../config/resolver.js';
import { computeHostMigrationDiff, type HostDriver, type HostRemoteSessionSummary, type HostRemoteWorkspaceSummary } from '../drivers/host-driver.js';
import { splitTextSemantically } from './text-splitter.js';
import { createBuiltinDrivers } from '../drivers/mock-drivers.js';
import { DshConnectorDriver } from '../drivers/dsh-connector-driver.js';
import { DshHeadlessDriver } from '../drivers/dsh-headless-driver.js';
import { CodexAppServerDriver } from '../drivers/codex-app-server-driver.js';
import type { QQAdapter, OutboundMessagePayload, SendReceipt } from '../adapters/adapter.js';
import { OneBotV11Adapter } from '../adapters/onebot-v11.js';
import { OfficialQQAdapter } from '../adapters/official-qq.js';
import {
  detectCreativeDelegationIntent,
  formatCreativeSubagentDirective,
  stripQQFaceTags,
} from '../adapters/qq-faces.js';
import { AdaptivePacingEngine } from './pacing.js';
import { prepareMedia, MediaRejected } from './media-delivery.js';
import { topicKey, rehearseConversation, stopPosting, cancelGeneration, videoRequest } from './group-conversation.js';
import { CreativeTaskManager } from './task-manager.js';

interface MergeBuffer {
  sessionId: string;
  senderId: string;
  firstTimestamp: number;
  isNatural: boolean;
  events: IncomingMessageEvent[];
  timer: NodeJS.Timeout | null;
}

interface FollowUpState {
  speakerId: string;
  expiresAt: number;
  remainingTurns: number;
  topic: string;
}

interface GroupContextEntry {
  eventId: string;
  senderId: string;
  senderName: string;
  text: string;
  timestamp: number;
  topic: string;
  originalText: string;
  quoted?: boolean;
  isBot?: boolean;
}

interface DeliveryContext {
  sessionId: string;
  revision: number;
  driverId: string;
  hostSessionId: string;
  botSelfId: string;
  initiatorId: string;
  isOwner: boolean;
  replyToEventId: string;
  sourceEventIds: string[];
  task?: CreativeTask;
  outputDir: string;
  preparingMedia?: boolean;
  stickerSources?: Map<string, string>;
  backgroundOnly?: boolean;
  stopped?: boolean;
  uncertain?: boolean;
}

function channelKey(accountId: string, type: SessionConfig['channelType'], id: string): string {
  return `${accountId}:${type}:${encodeURIComponent(id).replaceAll("'", '%27')}`;
}

function memberAllowed(sess: SessionConfig, userId: string, isOwner: boolean): boolean {
  if (sess.blockedMembers.includes(userId)) return false;
  if (sess.channelType !== 'group' || sess.memberScope === 'all') return true;
  return sess.allowedMembers.length > 0 && (isOwner || sess.allowedMembers.includes(userId));
}

export interface BridgeEngineOptions {
  /** 测试加速系数（正常运行时为 1，单元测试可设为 0.02 避免久等） */
  pacingTimeScale?: number;
  taskRunDurationMs?: number;
  /** 本地状态持久化文件路径（测试环境留空则纯内存运行） */
  stateFilePath?: string;
  /** 仅限单元测试使用：是否注入测试夹具与模拟驱动（生产/运行态默认 false，绝不造假数据） */
  enableTestFixtures?: boolean;
}

export class DSSQQBridgeEngine {
  private globalEnabled = true;
  private timezone = Intl.DateTimeFormat().resolvedOptions().timeZone || 'Asia/Shanghai';
  private liveStreamEnabled = true;
  private readonly liveStreamMaxItems = 250;
  private asrFallbackConfig = { enabled: false, endpointUrl: '', model: 'FunAudioLLM/SenseVoiceSmall' };
  private stickerSearchConfig = { localFolderPath: '', customEndpointUrl: '' };
  private credentials: LocalCredentialsMap = { onebotTokens: {}, officialSecrets: {} };

  private readonly dshConnectorDriver = new DshConnectorDriver();
  private readonly dshRealDriver = new DshHeadlessDriver();
  private readonly codexRealDriver = new CodexAppServerDriver();
  private readonly drivers = new Map<string, HostDriver>();
  private readonly liveAdapters = new Map<string, QQAdapter>();
  private readonly accounts = new Map<string, AccountConfig>();
  private readonly sessions = new Map<string, SessionConfig>();
  private readonly hostBindings = new Map<string, HostSessionBinding>();
  private readonly pendingApprovals = new Map<string, PendingGroupApproval>();
  private readonly bindChallenges = new Map<string, OwnerBindChallenge>();
  private readonly stateStore: LocalStateStore | null;

  private readonly seenEvents = new Map<string, number>();
  private deliveryReceipts: PersistedDedupeReceipts['receipts'] = [];
  private readonly mediaCacheDir: string;
  private readonly outputRoot: string;
  private readonly mergeBuffers = new Map<string, MergeBuffer>();
  private readonly emptyAtWindows = new Map<string, number>();
  private readonly naturalBuffers = new Map<string, Array<{ eventId: string; senderName: string; text: string; timestamp: number }>>();
  private readonly naturalLastCheck = new Map<string, number>();
  /** 自然参与热聊升温 / 冷场降温状态：热聊窗口允许多位群友连续接梗，连续冷场自动指数拉长冷却 */
  private readonly naturalEngagement = new Map<
    string,
    { lastNaturalReplyAt: number; unansweredStreak: number; hotUntil: number; hotRemainingTurns: number }
  >();
  /** 自然参与静音防抖波次：等群里把一小波 2~4 句说完停顿后再统一看完整语境插话 */
  private readonly naturalDebounceWaves = new Map<
    string,
    { timer: NodeJS.Timeout; firstAt: number; events: IncomingMessageEvent[]; isOwner: boolean }
  >();
  /** 同群近期公开上下文缓存（含未点名群友发言与语音转写，严格按群隔离，最多 12 条 / 10 分钟） */
  private readonly recentGroupContext = new Map<string, GroupContextEntry[]>();
  /** 按 QQ 会话串行化宿主对话轮次，杜绝同群长任务未完时下一条消息抢读旧输出导致串台 */
  private readonly sessionTurnQueues = new Map<string, Promise<void>>();
  private readonly queuedRequests = new Map<string, { event: IncomingMessageEvent; resume?: () => void }>();
  private readonly activeGeneration = new Map<string, DeliveryContext>();
  private readonly followedUp = new WeakSet<IncomingMessageEvent>();
  private readonly followUps = new Map<string, FollowUpState>();
  private readonly rateBuckets = new Map<string, number[]>();
  private readonly recentSessionImages = new Map<string, Array<{ eventId: string; url?: string; file?: string; timestamp: number }>>();
  private readonly withdrawn = new Map<string, number>();
  private readonly sessionRevision = new Map<string, number>();
  private readonly deliveryContexts = new Map<string, DeliveryContext>();
  /** 近 5 分钟已通过 MCP/兜底发送过的本机媒体路径，防重复发两条语音/图片 */
  private readonly recentMediaSent = new Map<string, number>();
  /** 单会话最近一次成功发送 QQ 语音条的时间戳，用于避免发了语音又重复发同一句文字 */
  private readonly lastVoiceSentAt = new Map<string, number>();
  /** 单会话本轮通过工具发出的文字记录，用于兜底防重 */
  private readonly lastToolTextSent = new Map<string, { at: number; texts: string[] }>();
  /** 短期出站纯文本防重缓存（同会话 + 同回复目标 + 规范化正文 10 秒内不重复发两遍） */
  private readonly recentOutboundTexts = new Map<string, number>();
  /** 单会话上次发送自定义表情时间戳，用于 stickerCooldownSec 防刷屏冷却 */
  private readonly lastStickerSentAt = new Map<string, number>();
  private readonly stickersDir: string;
  private readonly liveStream: LiveStreamItem[] = [];
  private readonly diagnostics: DiagnosticRecord[] = [];
  private readonly stickers: StickerItem[] = [];

  private readonly pacing = new AdaptivePacingEngine();
  private readonly pacingTimeScale: number;
  private readonly taskManager: CreativeTaskManager;
  private readonly subscribers = new Set<(payload: { type: string; data: unknown }) => void>();

  constructor(options: BridgeEngineOptions = {}) {
    this.pacingTimeScale = options.pacingTimeScale ?? 1;
    this.stateStore = options.stateFilePath ? new LocalStateStore(options.stateFilePath) : null;
    this.stickersDir = options.stateFilePath
      ? path.join(path.dirname(options.stateFilePath), 'stickers')
      : path.join(process.cwd(), 'data', 'stickers');
    this.mediaCacheDir = options.stateFilePath
      ? path.join(path.dirname(options.stateFilePath), 'media-cache')
      : path.join(process.cwd(), 'data', 'media-cache');
    this.outputRoot = path.resolve(process.env.DSS_QQ_OUTPUT_ROOT || path.join(path.dirname(this.mediaCacheDir), 'delivery-output'));
    if (this.stateStore) this.pruneOldMediaCache();
    // 默认仅注册两大桌面端宿主驱动（DSH Desktop 与 Codex Desktop，不注册 CLI 驱动）；模拟驱动仅在单元测试夹具模式下加载
    this.drivers.set(this.dshConnectorDriver.id, this.dshConnectorDriver);
    this.drivers.set(this.codexRealDriver.id, this.codexRealDriver);
    if (options.enableTestFixtures) {
      for (const [id, drv] of createBuiltinDrivers()) {
        this.drivers.set(id, drv);
      }
    }
    this.taskManager = new CreativeTaskManager({
      taskRunDurationMs: options.taskRunDurationMs ?? 3800,
      onUpdate: task => {
        if (task.deliveryStatus !== 'pending' && task.deliveryStatus !== 'paused-ambiguous') this.deliveryContexts.delete(task.taskId);
        if (task.progress !== 'queued') this.queuedRequests.delete(task.taskId);
        if (task.origin === 'delegated') this.persistDedupeReceipts();
        this.emit('task', task);
      },
      onReadyToDeliver: async (task) => this.handleTaskDelivery(task),
    });

    if (this.stateStore) {
      this.credentials = this.stateStore.loadCredentials();
      if (this.credentials.dshConnectorToken) {
        this.dshConnectorDriver.updateConfig({ token: this.credentials.dshConnectorToken });
      }
    }
    const loaded = this.stateStore?.load();
    if (loaded) {
      this.hydrateFromPersisted(loaded);
    } else if (options.enableTestFixtures) {
      this.seedTestFixtures();
    }
    if (this.stateStore) {
      const dedupe = this.stateStore.loadDedupeReceipts();
      for (const [k, ts] of Object.entries(dedupe.seenEvents)) {
        this.seenEvents.set(k, ts);
      }
      for (const [key, until] of Object.entries(dedupe.withdrawn ?? {})) {
        if (until > Date.now()) this.withdrawn.set(key, until);
      }
      this.deliveryReceipts = dedupe.receipts.map(r => r.status === 'sending' ? { ...r, status: 'unknown' } : r);
      for (const t of dedupe.tasks ?? []) {
        if (this.sessions.get(t.sessionId)?.accountId === t.accountId) this.taskManager.restore(t);
      }
    }
  }

  async restoreSavedConnections(): Promise<void> {
    if (!this.globalEnabled) return;
    for (const acc of this.accounts.values()) {
      if (acc.paused || acc.adapterKind === 'sandbox' || !acc.autoReconnect) continue;
      await this.reconnectSavedAccount(acc.accountId);
    }
  }

  private hydrateFromPersisted(saved: NonNullable<ReturnType<LocalStateStore['load']>>): void {
    this.globalEnabled = saved.globalEnabled;
    this.timezone = saved.timezone || this.timezone;
    this.liveStreamEnabled = saved.liveStreamEnabled;
    if (saved.asrFallbackConfig) {
      this.asrFallbackConfig = { ...this.asrFallbackConfig, ...saved.asrFallbackConfig };
    }
    if (saved.stickerSearchConfig) {
      this.stickerSearchConfig = { ...this.stickerSearchConfig, ...saved.stickerSearchConfig };
    }
    if (saved.realDriverConfigs?.dshConnector?.endpointUrl) {
      this.dshConnectorDriver.updateConfig({ endpointUrl: saved.realDriverConfigs.dshConnector.endpointUrl });
    }
    if (saved.realDriverConfigs?.dsh) this.dshRealDriver.updateConfig(saved.realDriverConfigs.dsh);
    if (saved.realDriverConfigs?.codex) this.codexRealDriver.updateConfig(saved.realDriverConfigs.codex);

    this.accounts.clear();
    for (const a of saved.accounts) {
      // 补齐新增默认字段；若旧配置指向已下线的 CLI 驱动，自动迁移至 DSH Desktop
      if (a.driverId === 'dsh-real-headless') {
        a.driverId = 'dsh-desktop-connector';
      }
      a.workspaceDir = a.workspaceDir || process.cwd();
      a.defaults.private = { ...DEFAULT_PRIVATE_PREFERENCES, ...a.defaults.private };
      a.defaults.group = { ...DEFAULT_GROUP_PREFERENCES, ...a.defaults.group };
      // 若账号群聊默认仍停留在旧版过严的 60秒/6条/5分钟 默认三元组，平滑升级到更自然的 180秒/10条/1分钟
      if (
        a.defaults.group.naturalWindowSec === 60 &&
        a.defaults.group.naturalMaxMsgs === 6 &&
        a.defaults.group.naturalIntervalMin === 5
      ) {
        a.defaults.group.naturalWindowSec = 180;
        a.defaults.group.naturalMaxMsgs = 10;
        a.defaults.group.naturalIntervalMin = 1;
      }
      if (a.adapterKind !== 'sandbox') {
        a.connected = false;
      }
      this.accounts.set(a.accountId, a);
    }

    this.sessions.clear();
    for (const s of saved.sessions) {
      if (!this.accounts.has(s.accountId) || !s.channelId) continue;
      const key = channelKey(s.accountId, s.channelType, s.channelId);
      if (s.sessionId !== key && s.sessionId !== `${s.channelType}:${s.channelId}`) continue;
      s.sessionId = key;
      // 旧版本明确约定空数组表示全群。缺失、损坏或冲突的记录不扩大授权。
      if (s.memberScope !== 'all' && s.memberScope !== 'selected') {
        s.memberScope = s.memberScope == null && Array.isArray(s.allowedMembers) && !s.allowedMembers.length ? 'all' : 'selected';
      }
      if (!Array.isArray(s.allowedMembers)) s.allowedMembers = [];
      if (this.sessions.has(key)) {
        this.sessions.get(key)!.open = false;
        continue;
      }
      this.sessions.set(key, s);
    }

    this.hostBindings.clear();
    const hostUse = new Map<string, number>();
    for (const b of saved.hostBindings ?? []) {
      if (!b.hostSessionId || !b.accountId) continue;
      const key = JSON.stringify([b.driverId, b.hostSessionId]);
      hostUse.set(key, (hostUse.get(key) ?? 0) + 1);
    }
    for (const b of saved.hostBindings ?? []) {
      const s = this.findSession(b.sessionId, b.accountId);
      if (!s || !b.accountId || b.accountId !== s.accountId || b.driverId !== (s.driverId || this.accounts.get(s.accountId)?.driverId)) continue;
      b.sessionId = s.sessionId;
      if (b.hostSessionId && hostUse.get(JSON.stringify([b.driverId, b.hostSessionId])) !== 1) continue;
      this.hostBindings.set(b.sessionId, b);
      const drv = this.drivers.get(b.driverId);
      if (drv?.setBoundSessionId && b.hostSessionId) {
        drv.setBoundSessionId(b.sessionId, b.hostSessionId);
      }
    }

    if (Array.isArray(saved.stickers) && saved.stickers.length > 0) {
      this.stickers.length = 0;
      this.stickers.push(...saved.stickers);
    }
  }

  /** 只兼容可以唯一定位的旧会话编号，绝不按当前窗口或列表顺序猜账号。 */
  private findSession(id: string, accountId?: string): SessionConfig | undefined {
    const exact = this.sessions.get(id);
    if (exact) return !accountId || exact.accountId === accountId ? exact : undefined;
    if (!/^(group|private):/.test(id)) return undefined;
    const candidates = [...this.sessions.values()].filter(s =>
      (!accountId || s.accountId === accountId) && `${s.channelType}:${s.channelId}` === id);
    return candidates.length === 1 ? candidates[0] : undefined;
  }

  private isHostBoundElsewhere(sessionId: string, driverId: string, hostSessionId: string): boolean {
    return [...this.hostBindings.values()].some(b =>
      b.sessionId !== sessionId && b.driverId === driverId && b.hostSessionId === hostSessionId);
  }

  private persistState(): void {
    if (!this.stateStore) return;
    this.stateStore.save({
      version: 1,
      globalEnabled: this.globalEnabled,
      timezone: this.timezone,
      liveStreamEnabled: this.liveStreamEnabled,
      asrFallbackConfig: this.asrFallbackConfig,
      stickerSearchConfig: this.stickerSearchConfig,
      realDriverConfigs: {
        dshConnector: this.dshConnectorDriver.getConfig(),
        dsh: this.dshRealDriver.getConfig(),
        codex: this.codexRealDriver.getConfig(),
      },
      accounts: Array.from(this.accounts.values()),
      sessions: Array.from(this.sessions.values()),
      hostBindings: Array.from(this.hostBindings.values()),
      stickers: this.stickers,
    });
  }

  /** 仅限单元测试使用：构造隔离内存测试夹具（真实运行态永不调用） */
  private seedTestFixtures(): void {
    this.stickers.push({
      id: 'stk_happy_star',
      name: '接住星星',
      character: '测试角色',
      emotion: '开心',
      tags: ['星星', '开心'],
      emojiPreview: '🌟',
    });
    const acc: AccountConfig = {
      accountId: 'bot_estrella_main',
      remark: '艾斯特拉 · 沙盒主号',
      adapterKind: 'sandbox',
      botSelfId: '100001',
      botDisplayName: '艾斯特拉',
      connected: true,
      paused: false,
      driverId: 'dsh-desktop',
      workspaceDir: process.cwd(),
      agentName: 'Estrella-Main',
      soulId: 'estrella',
      ownerBindings: {
        private: '100000001',
        '10001': '100000001',
      },
      defaults: {
        private: structuredClone(DEFAULT_PRIVATE_PREFERENCES),
        group: structuredClone(DEFAULT_GROUP_PREFERENCES),
      },
      capabilities: {
        canReceivePlainGroupMsg: true,
        canSendVoice: true,
        canSendImage: true,
        canSendVideo: true,
        supportsNativeMarkdown: true,
        supportsPoke: true,
        approvedVoiceName: '艾斯特拉 · 温润日常声线',
        approvedImageWorkflow: 'ComfyUI · Flux-Anime-Local',
        approvedVideoWorkflow: 'ComfyUI · Wan2.1-4s-Local',
      },
    };
    this.accounts.set(acc.accountId, acc);

    // 预置 3 个典型会话：本人私聊、星空观测社（文档同款示例）、未开放测试群
    const privateSess: SessionConfig = {
      sessionId: channelKey(acc.accountId, 'private', '100000001'),
      accountId: acc.accountId,
      channelType: 'private',
      channelId: '100000001',
      name: '测试本人私聊',
      open: true,
      paused: false,
      templateId: 'private-companion',
      overrides: {
        imageGenEnabled: true,
        videoGenEnabled: true,
        asrAutoTranscribe: true,
        visionAutoUnderstand: true,
      },
      memberScope: 'all',
      allowedMembers: ['100000001'],
      blockedMembers: [],
      botMembers: [],
      permissions: {
        voice: 'owner-only',
        imagePicker: 'owner-only',
        webSearch: 'owner-only',
        imageGen: 'owner-only',
        videoGen: 'owner-only',
      },
    };

    const starGroup: SessionConfig = {
      sessionId: channelKey(acc.accountId, 'group', '10001'),
      accountId: acc.accountId,
      channelType: 'group',
      channelId: '10001',
      name: '星空观测社',
      open: true,
      paused: false,
      templateId: 'close-group',
      overrides: {
        triggers: { atBot: true, replyBot: true, wakeWords: true, poke: true },
        wakeWordList: ['艾斯特拉', '小艾'],
        imageGenEnabled: true,
        videoGenEnabled: false,
      },
      memberScope: 'all',
      allowedMembers: [],
      blockedMembers: [],
      botMembers: ['999001'],
      permissions: {
        voice: 'allowed-members',
        imagePicker: 'allowed-members',
        webSearch: 'allowed-members',
        imageGen: 'owner-only',
        videoGen: 'owner-only',
      },
    };

    const closedGroup: SessionConfig = {
      sessionId: channelKey(acc.accountId, 'group', '20002'),
      accountId: acc.accountId,
      channelType: 'group',
      channelId: '20002',
      name: '未开放的新群（可测群内快捷申请）',
      open: false,
      paused: false,
      templateId: null,
      overrides: {},
      memberScope: 'all',
      allowedMembers: [],
      blockedMembers: [],
      botMembers: [],
      permissions: {
        voice: 'owner-only',
        imagePicker: 'owner-only',
        webSearch: 'owner-only',
        imageGen: 'owner-only',
        videoGen: 'owner-only',
      },
    };

    this.sessions.set(privateSess.sessionId, privateSess);
    this.sessions.set(starGroup.sessionId, starGroup);
    this.sessions.set(closedGroup.sessionId, closedGroup);

    // 预置宿主会话绑定状态（明确展示一人一私聊、一群一会话）
    this.hostBindings.set(privateSess.sessionId, {
      sessionId: privateSess.sessionId,
      accountId: acc.accountId,
      driverId: acc.driverId,
      hostSessionId: 'dsh_sess_private_animus',
      isolated: true,
      boundAt: Date.now() - 3600_000,
      lastTurnAt: null,
      turnCount: 0,
      status: 'bound',
      note: '本人私聊隔离会话',
    });
    this.hostBindings.set(starGroup.sessionId, {
      sessionId: starGroup.sessionId,
      accountId: acc.accountId,
      driverId: acc.driverId,
      hostSessionId: 'dsh_sess_group_10001',
      isolated: true,
      boundAt: Date.now() - 1800_000,
      lastTurnAt: null,
      turnCount: 0,
      status: 'bound',
      note: '星空观测社群聊隔离会话',
    });
    this.hostBindings.set(closedGroup.sessionId, {
      sessionId: closedGroup.sessionId,
      accountId: acc.accountId,
      driverId: acc.driverId,
      hostSessionId: null,
      isolated: true,
      boundAt: null,
      lastTurnAt: null,
      turnCount: 0,
      status: 'unbound',
      note: '群尚未开放，开放后首次接话时自动创建隔离会话',
    });
  }

  subscribe(fn: (payload: { type: string; data: unknown }) => void): () => void {
    this.subscribers.add(fn);
    return () => this.subscribers.delete(fn);
  }

  private emit(type: string, data: unknown): void {
    for (const fn of this.subscribers) {
      try {
        fn({ type, data });
      } catch {
        // 忽略单个订阅者异常
      }
    }
  }

  getSnapshot() {
    const accounts = Array.from(this.accounts.values());
    const drivers = Array.from(this.drivers.values()).map((d) => d.capabilities);
    const sessions = Array.from(this.sessions.values())
      .filter((s) => this.accounts.has(s.accountId))
      .map((s) => {
        const acc = this.accounts.get(s.accountId)!;
        const effectiveDriverId = s.driverId || acc.driverId;
        const drv = this.drivers.get(effectiveDriverId) ?? this.drivers.get(acc.driverId) ?? this.dshConnectorDriver;
        const binding = this.hostBindings.get(s.sessionId) ?? {
          sessionId: s.sessionId,
          accountId: s.accountId,
          driverId: drv.id,
          hostSessionId: null,
          isolated: true,
          boundAt: null,
          lastTurnAt: null,
          turnCount: 0,
          status: 'unbound' as const,
        };
        return {
          ...s,
          hostBinding: binding,
          resolved: resolveSessionPreferences(acc, s, drv.capabilities),
        };
      });

    return {
      globalEnabled: this.globalEnabled,
      timezone: this.timezone,
      liveStreamEnabled: this.liveStreamEnabled,
      asrFallbackConfig: {
        ...this.asrFallbackConfig,
        hasApiKey: Boolean(this.credentials.asrApiKey),
      },
      stickerSearchConfig: {
        ...this.stickerSearchConfig,
      },
      localDshProfiles: scanLocalDshProfiles(),
      drivers,
      realDriverConfigs: {
        dshConnector: this.dshConnectorDriver.getConfig(),
        dsh: this.dshRealDriver.getConfig(),
        codex: this.codexRealDriver.getConfig(),
      },
      accounts,
      templates: Object.values(SESSION_TEMPLATES),
      sessions,
      pendingApprovals: Array.from(this.pendingApprovals.values()).filter((p) => p.status === 'pending'),
      activeBindChallenges: Array.from(this.bindChallenges.values()).filter(
        (c) => !c.used && c.expiresAt > Date.now(),
      ),
      tasks: this.taskManager.listTasks(),
      receipts: this.deliveryReceipts.filter(r => r.accountId && this.sessions.get(r.sessionId)?.accountId === r.accountId).slice(-100),
      liveStream: this.liveStream.slice(-120),
      diagnostics: this.diagnostics.slice(-80).reverse(),
      stickers: this.stickers,
    };
  }

  // ==================== 全局与环境配置 ====================

  private pruneOldMediaCache(ttlMs = 86_400_000): void {
    try {
      if (!fs.existsSync(this.mediaCacheDir)) return;
      const cutoff = Date.now() - ttlMs;
      for (const name of fs.readdirSync(this.mediaCacheDir)) {
        const full = path.join(this.mediaCacheDir, name);
        try {
          const st = fs.statSync(full);
          if (st.isFile() && st.mtimeMs < cutoff) fs.unlinkSync(full);
        } catch {
          // ignore
        }
      }
    } catch {
      // ignore
    }
  }

  private persistDedupeReceipts(): boolean {
    if (!this.stateStore) return true;
    const seenObj: Record<string, number> = {};
    for (const [k, ts] of this.seenEvents) {
      seenObj[k] = ts;
    }
    return this.stateStore.saveDedupeReceipts({
      seenEvents: seenObj,
      withdrawn: Object.fromEntries(this.withdrawn),
      receipts: this.deliveryReceipts,
      tasks: this.taskManager.listTasks().filter(t => t.origin === 'delegated').reverse()
        .map(({ prompt: _prompt, outputSummary: _summary, ...metadata }) => metadata),
    });
  }

  private isWithdrawn(sessionId: string, messageId: string): boolean {
    return (this.withdrawn.get(JSON.stringify([sessionId, messageId])) ?? 0) > Date.now();
  }

  /** 变更后再恢复原值也不会令旧回合、旧作品重新获准。 */
  private invalidateSession(sessionId: string, reason: string): void {
    this.sessionRevision.set(sessionId, (this.sessionRevision.get(sessionId) ?? 0) + 1);
    for (const [key, buf] of this.mergeBuffers) {
      if (buf.sessionId !== sessionId) continue;
      if (buf.timer) clearTimeout(buf.timer);
      this.mergeBuffers.delete(key);
    }
    const wave = this.naturalDebounceWaves.get(sessionId);
    if (wave) clearTimeout(wave.timer);
    this.naturalDebounceWaves.delete(sessionId);
    this.recentGroupContext.delete(sessionId);
    this.recentSessionImages.delete(sessionId);
    this.naturalBuffers.delete(sessionId);
    this.naturalEngagement.delete(sessionId);
    this.followUps.delete(sessionId);
    for (const k of this.emptyAtWindows.keys()) if (k.startsWith(sessionId + '::')) this.emptyAtWindows.delete(k);
    this.taskManager.invalidatePending(t => t.sessionId === sessionId, reason);
    for (const [id, ctx] of this.deliveryContexts) if (ctx.sessionId === sessionId) this.deliveryContexts.delete(id);
  }

  private invalidateAccount(accountId: string, reason: string): void {
    for (const s of this.sessions.values()) if (s.accountId === accountId) this.invalidateSession(s.sessionId, reason);
  }

  private clearHostBinding(sessionId: string): void {
    this.hostBindings.delete(sessionId);
    for (const driver of this.drivers.values()) driver.setBoundSessionId?.(sessionId, null);
  }

  private invalidateOwnerScope(accountId: string, scope: string): void {
    if (scope === 'private') this.invalidateAccount(accountId, '本人绑定变更');
    else this.invalidateSession(channelKey(accountId, 'group', scope), '本群本人绑定变更');
  }

  private deliveryAllowed(ctx: DeliveryContext, allowPaused = false): boolean {
    const sess = this.sessions.get(ctx.sessionId);
    const acc = sess && this.accounts.get(sess.accountId);
    if (ctx.stopped || ctx.uncertain || !this.globalEnabled || !sess?.open || sess.paused || !acc || acc.paused || acc.botSelfId !== ctx.botSelfId ||
        (this.sessionRevision.get(ctx.sessionId) ?? 0) !== ctx.revision ||
        ctx.sourceEventIds.some(id => this.isWithdrawn(ctx.sessionId, id)) ||
        !memberAllowed(sess, ctx.initiatorId, ctx.isOwner) ||
        (ctx.isOwner && !this.isVerifiedOwner(acc, sess.channelType, sess.channelId, ctx.initiatorId))) return false;
    const driver = this.drivers.get(sess.driverId || acc.driverId);
    if (!driver || driver.id !== ctx.driverId || (ctx.hostSessionId && driver.getBoundSessionId &&
        driver.getBoundSessionId(ctx.sessionId) !== ctx.hostSessionId)) return false;
    const prefs = resolveSessionPreferences(acc, sess, driver.capabilities);
    if (prefs.participationMode.effectiveValue === 'silent' ||
       (prefs.dndEnabled.effectiveValue && this.isInDndWindow(prefs.dndStart.effectiveValue, prefs.dndEnd.effectiveValue))) return false;
    if (!ctx.task) return true;
    return ctx.isOwner && (ctx.task.deliveryStatus === 'pending' || (allowPaused && ctx.task.deliveryStatus === 'paused-ambiguous')) && prefs.offloadCreativeToSubagent.effectiveValue &&
      (ctx.task.type === 'video-gen' ? prefs.videoGenEnabled.effectiveValue : prefs.imageGenEnabled.effectiveValue);
  }

  setGlobalEnabled(enabled: boolean): void {
    this.globalEnabled = enabled;
    if (!enabled) {
      for (const sid of this.sessions.keys()) this.invalidateSession(sid, '全局急停');
      for (const [sid, binding] of this.hostBindings) {
        const drv = this.drivers.get(binding.driverId);
        if (drv?.cancelSessionTurn) {
          void drv.cancelSessionTurn(sid);
        }
      }
      for (const [, adapter] of this.liveAdapters) {
        void adapter.disconnect();
      }
      this.pushDiagnostic({
        accountId: 'global',
        sessionId: 'global',
        stage: 'gate',
        outcome: 'blocked',
        reasonCode: 'GLOBAL_EMERGENCY_STOP',
        summary: '全局总开关已关闭：已向在途宿主发送取消信号、断开所有收发并停止待发任务投递',
      });
    } else {
      this.pushDiagnostic({
        accountId: 'global',
        sessionId: 'global',
        stage: 'gate',
        outcome: 'passed',
        reasonCode: 'GLOBAL_RESUMED',
        summary: '全局总开关已恢复，按各账号原设置继续收发',
      });
    }
    this.persistState();
    this.emit('state', this.getSnapshot());
  }

  setTimezone(tz: string): void {
    this.timezone = tz;
    this.persistState();
    this.emit('state', this.getSnapshot());
  }

  setLiveStreamEnabled(enabled: boolean): void {
    this.liveStreamEnabled = enabled;
    if (!enabled) {
      this.liveStream.length = 0;
    }
    this.persistState();
    this.emit('state', this.getSnapshot());
  }

  // ==================== 多账号管理 & 宿主会话绑定 ====================

  addAccount(params: {
    remark: string;
    adapterKind: AdapterKind;
    botSelfId: string;
    botDisplayName: string;
    driverId: string;
    workspaceId?: string;
    workspaceName?: string;
    workspaceDir?: string;
    autoReconnect?: boolean;
    agentName: string;
    soulId: string | null;
    officialAppId?: string;
    onebotWsUrl?: string;
    mediaDeliveryMode?: 'local-path' | 'upload-base64';
  }): AccountConfig {
    const accountId = `bot_${crypto.randomBytes(3).toString('hex')}`;
    const isOfficial = params.adapterKind === 'official-sdk';
    const acc: AccountConfig = {
      accountId,
      remark: params.remark || params.botDisplayName || accountId,
      adapterKind: params.adapterKind,
      botSelfId: params.botSelfId || String(Math.floor(100000 + Math.random() * 899999)),
      botDisplayName: params.botDisplayName || '新机器人',
      connected: params.adapterKind === 'sandbox',
      paused: false,
      driverId: this.drivers.has(params.driverId) ? params.driverId : 'dsh-desktop-connector',
      workspaceId: params.workspaceId,
      workspaceName: params.workspaceName,
      workspaceDir: params.workspaceDir?.trim() || process.cwd(),
      autoReconnect: params.autoReconnect ?? true,
      agentName: params.agentName || 'Default-Agent',
      soulId: params.soulId || null,
      ownerBindings: {},
      officialSdkConfig: isOfficial
        ? { appId: params.officialAppId || '102000000', hasSecret: true, sandboxMode: true }
        : undefined,
      onebotConfig:
        params.adapterKind === 'onebot-v11'
          ? {
              wsUrl: params.onebotWsUrl || 'ws://127.0.0.1:3001',
              expectedBotId: params.botSelfId,
              mediaDeliveryMode: params.mediaDeliveryMode || 'upload-base64',
            }
          : undefined,
      defaults: {
        private: structuredClone(DEFAULT_PRIVATE_PREFERENCES),
        group: structuredClone(DEFAULT_GROUP_PREFERENCES),
      },
      capabilities: {
        canReceivePlainGroupMsg: !isOfficial, // 官方机器人默认仅上报 @，除非特批
        canSendVoice: true,
        canSendImage: true,
        canSendVideo: !isOfficial,
        supportsNativeMarkdown: isOfficial,
        supportsPoke: !isOfficial,
        approvedVoiceName: null,
        approvedImageWorkflow: null,
        approvedVideoWorkflow: null,
      },
    };
    this.accounts.set(accountId, acc);
    this.persistState();
    this.emit('state', this.getSnapshot());
    return acc;
  }

  updateAccount(
    accountId: string,
    patch: {
      remark?: string;
      paused?: boolean;
      workspaceId?: string;
      workspaceName?: string;
      workspaceDir?: string;
      autoReconnect?: boolean;
      agentName?: string;
      soulId?: string | null;
      ownerDisplayName?: string;
      capabilities?: Partial<AccountConfig['capabilities']>;
      privateDefaults?: Partial<AccountConfig['defaults']['private']>;
      groupDefaults?: Partial<AccountConfig['defaults']['group']>;
    },
  ): AccountConfig | null {
    const acc = this.accounts.get(accountId);
    if (!acc) return null;
    const changedHost = (patch.workspaceId !== undefined && patch.workspaceId !== acc.workspaceId) ||
        (patch.workspaceDir && patch.workspaceDir.trim() !== acc.workspaceDir) ||
        (patch.agentName !== undefined && patch.agentName !== acc.agentName) ||
        (patch.soulId !== undefined && patch.soulId !== acc.soulId);
    if ((patch.paused && !acc.paused) || changedHost || patch.capabilities) {
      this.invalidateAccount(accountId, '账号、宿主或能力配置变更');
    }
    for (const s of this.sessions.values()) {
      if (s.accountId !== accountId) continue;
      if (changedHost) this.clearHostBinding(s.sessionId);
      const changes = s.channelType === 'group' ? patch.groupDefaults : patch.privateDefaults;
      if (changes && (['imageGenEnabled', 'videoGenEnabled', 'offloadCreativeToSubagent', 'participationMode',
          'dndEnabled', 'dndStart', 'dndEnd', 'voiceReply', 'imageReply'] as const)
          .some(k => k in changes && changes[k] !== acc.defaults[s.channelType][k])) {
        this.invalidateSession(s.sessionId, '账号默认权限变更');
      }
    }
    if (patch.remark !== undefined) acc.remark = patch.remark;
    if (typeof patch.paused === 'boolean') acc.paused = patch.paused;
    if (patch.workspaceId !== undefined) acc.workspaceId = patch.workspaceId;
    if (patch.workspaceName !== undefined) acc.workspaceName = patch.workspaceName;
    if (patch.workspaceDir !== undefined && patch.workspaceDir.trim()) {
      acc.workspaceDir = patch.workspaceDir.trim();
    }
    if (typeof patch.autoReconnect === 'boolean') acc.autoReconnect = patch.autoReconnect;
    if (patch.agentName !== undefined) acc.agentName = patch.agentName;
    if (patch.soulId !== undefined) acc.soulId = patch.soulId;
    if (patch.ownerDisplayName !== undefined) acc.ownerDisplayName = patch.ownerDisplayName.trim() || undefined;
    if (patch.capabilities) {
      acc.capabilities = { ...acc.capabilities, ...patch.capabilities };
    }
    if (patch.privateDefaults) {
      acc.defaults.private = { ...acc.defaults.private, ...patch.privateDefaults };
    }
    if (patch.groupDefaults) {
      acc.defaults.group = { ...acc.defaults.group, ...patch.groupDefaults };
    }
    this.persistState();
    this.emit('state', this.getSnapshot());
    return acc;
  }

  removeAccount(accountId: string): boolean {
    this.invalidateAccount(accountId, '账号移除');
    const adapter = this.liveAdapters.get(accountId);
    if (adapter) {
      void adapter.disconnect();
      this.liveAdapters.delete(accountId);
    }
    const ok = this.accounts.delete(accountId);
    if (!ok) return false;
    for (const [sid, s] of this.sessions) {
      if (s.accountId === accountId) {
        this.sessions.delete(sid);
        this.hostBindings.delete(sid);
      }
    }
    this.persistState();
    this.emit('state', this.getSnapshot());
    return true;
  }

  /** 为沙盒账号手动新建一条测试会话（真实 QQ 账号通过接入端同步产生） */
  createManualSession(params: {
    accountId: string;
    channelType: 'private' | 'group';
    channelId: string;
    name: string;
  }): SessionConfig | null {
    const acc = this.accounts.get(params.accountId);
    if (!acc || !params.channelId.trim()) return null;
    const cid = params.channelId.trim();
    const sessionId = channelKey(acc.accountId, params.channelType, cid);
    if (this.sessions.has(sessionId)) return this.sessions.get(sessionId)!;

    const sess: SessionConfig = {
      sessionId,
      accountId: acc.accountId,
      channelType: params.channelType,
      channelId: cid,
      name: params.name.trim() || sessionId,
      open: false,
      paused: false,
      templateId: null,
      overrides: {},
      memberScope: 'all',
      allowedMembers: [],
      blockedMembers: [],
      botMembers: [],
      permissions: {
        voice: 'owner-only',
        imagePicker: 'owner-only',
        webSearch: 'owner-only',
        imageGen: 'owner-only',
        videoGen: 'owner-only',
      },
    };
    this.sessions.set(sessionId, sess);
    this.hostBindings.set(sessionId, {
      sessionId,
      accountId: acc.accountId,
      driverId: acc.driverId,
      hostSessionId: null,
      isolated: true,
      boundAt: null,
      lastTurnAt: null,
      turnCount: 0,
      status: 'unbound',
      note: '手动登记会话（默认未开放）',
    });
    this.persistState();
    this.emit('state', this.getSnapshot());
    return sess;
  }

  /** 手动绑定已有宿主会话 ID，或在真实宿主（如 DSH Desktop）中新建隔离会话 */
  async bindHostSession(
    sessionId: string,
    hostSessionId?: string,
    note?: string,
    hostSessionTitle?: string,
  ): Promise<{ ok: boolean; binding?: HostSessionBinding; error?: string }> {
    const sess = this.findSession(sessionId);
    if (sess) sessionId = sess.sessionId;
    if (!sess) return { ok: false, error: '目标 QQ 会话不存在' };
    const acc = this.accounts.get(sess.accountId);
    if (!acc) return { ok: false, error: '所属账号不存在' };
    const effectiveDriverId = sess.driverId || acc.driverId;
    const drv = this.drivers.get(effectiveDriverId) ?? this.drivers.get(acc.driverId);
    if (!drv) return { ok: false, error: '当前宿主驱动不存在' };

    let finalId = hostSessionId?.trim() || '';
    let finalTitle = hostSessionTitle?.trim() || '';
    let finalNote = note || '';

    if (!finalId) {
      if (drv.createHostSession) {
        try {
          const created = await drv.createHostSession(
            `QQ · ${sess.name}`,
            acc.workspaceDir || undefined,
            acc.workspaceId || undefined,
          );
          finalId = created.hostSessionId;
          finalTitle = created.title || `QQ · ${sess.name}`;
          finalNote = `已在工作区「${acc.workspaceName || acc.workspaceDir}」创建隔离会话`;
        } catch (err) {
          return {
            ok: false,
            error: `未能从宿主新建会话：${err instanceof Error ? err.message : String(err)}`,
          };
        }
      } else if (drv.id.includes('-real-')) {
        return {
          ok: false,
          error: `当前真实驱动「${drv.capabilities.displayName}」由宿主在首轮消息自动创建会话 ID；如需绑定已有会话请粘贴真实的 session/thread ID`,
        };
      } else {
        finalId = `${drv.capabilities.hostType}_sim_${crypto.randomBytes(4).toString('hex')}`;
        finalTitle = `QQ · ${sess.name}`;
        finalNote = '模拟驱动隔离会话';
      }
    } else if (!finalNote) {
      finalNote = '手动绑定已有宿主会话';
    }

    if (this.isHostBoundElsewhere(sessionId, drv.id, finalId)) return { ok: false, error: '该宿主会话已绑定其他 QQ 会话' };
    this.invalidateSession(sessionId, '宿主会话换绑');
    const binding: HostSessionBinding = {
      sessionId,
      accountId: acc.accountId,
      driverId: drv.id,
      hostSessionId: finalId,
      hostSessionTitle: finalTitle || finalId,
      isolated: true,
      boundAt: Date.now(),
      lastTurnAt: this.hostBindings.get(sessionId)?.lastTurnAt ?? null,
      turnCount: this.hostBindings.get(sessionId)?.turnCount ?? 0,
      status: 'bound',
      note: finalNote,
    };
    this.hostBindings.set(sessionId, binding);
    drv.setBoundSessionId?.(sessionId, finalId);

    this.pushDiagnostic({
      accountId: acc.accountId,
      sessionId,
      stage: 'host',
      outcome: 'passed',
      reasonCode: 'SESSION_BOUND',
      summary: `已绑定宿主会话：${sess.name} → ${binding.hostSessionTitle}`,
    });
    this.persistState();
    this.emit('state', this.getSnapshot());
    return { ok: true, binding };
  }

  async listRemoteHostWorkspaces(
    accountId: string,
  ): Promise<{ ok: boolean; items: HostRemoteWorkspaceSummary[]; detail?: string }> {
    const acc = this.accounts.get(accountId);
    if (!acc) return { ok: false, items: [], detail: '账号不存在' };
    const drv = this.drivers.get(acc.driverId);
    if (!drv || !drv.listHostWorkspaces) {
      return {
        ok: false,
        items: [],
        detail: `当前驱动不支持拉取宿主工作区列表，请在下方手填目录或切至「真实 DSH Desktop (会话接入器)」`,
      };
    }
    try {
      const items = await drv.listHostWorkspaces();
      return { ok: true, items, detail: `已拉取 ${items.length} 个宿主工作区` };
    } catch (err) {
      return { ok: false, items: [], detail: err instanceof Error ? err.message : String(err) };
    }
  }

  /** 拉取当前账号（或单会话覆盖宿主）对应的桌面端真实会话列表（DSH Desktop / Codex Desktop） */
  async listRemoteHostSessions(
    accountId: string,
    overrideDriverId?: string,
  ): Promise<{ ok: boolean; items: HostRemoteSessionSummary[]; detail?: string }> {
    const acc = this.accounts.get(accountId);
    if (!acc) return { ok: false, items: [], detail: '账号不存在' };
    const drv = this.drivers.get(overrideDriverId || acc.driverId) ?? this.drivers.get(acc.driverId);
    if (!drv) return { ok: false, items: [], detail: '宿主驱动不存在' };
    if (!drv.listHostSessions) {
      return {
        ok: false,
        items: [],
        detail: `当前驱动「${drv.capabilities.displayName}」不支持主动列举宿主会话；切至「真实 DSH Desktop (会话接入器)」即可直接拉取 DSH 会话列表`,
      };
    }
    try {
      const items = await drv.listHostSessions();
      return { ok: true, items, detail: `已拉取 ${items.length} 条宿主真实会话` };
    } catch (err) {
      return { ok: false, items: [], detail: err instanceof Error ? err.message : String(err) };
    }
  }

  /** 解除/重置 QQ 会话的宿主绑定（下一次接话将创建全新隔离会话） */
  resetHostSession(sessionId: string): HostSessionBinding | null {
    const sess = this.findSession(sessionId);
    if (sess) sessionId = sess.sessionId;
    if (!sess) return null;
    const acc = this.accounts.get(sess.accountId);
    if (!acc) return null;
    const drv = this.drivers.get(sess.driverId || acc.driverId);
    this.invalidateSession(sessionId, '宿主会话解绑');
    drv?.setBoundSessionId?.(sessionId, null);

    const binding: HostSessionBinding = {
      sessionId,
      accountId: acc.accountId,
      driverId: acc.driverId,
      hostSessionId: null,
      isolated: true,
      boundAt: null,
      lastTurnAt: null,
      turnCount: 0,
      status: 'unbound',
      note: '已重置解绑，下一轮新消息将创建全新隔离宿主会话',
    };
    this.hostBindings.set(sessionId, binding);
    this.pushDiagnostic({
      accountId: acc.accountId,
      sessionId,
      stage: 'host',
      outcome: 'passed',
      reasonCode: 'SESSION_UNBOUND',
      summary: `已解除 ${sessionId} 的旧宿主会话绑定`,
    });
    this.persistState();
    this.emit('state', this.getSnapshot());
    return binding;
  }

  /** 批量套用会话模板 */
  batchApplyTemplate(sessionIds: string[], templateId: TemplateId | null): number {
    let count = 0;
    for (const sid of sessionIds) {
      const s = this.findSession(sid);
      if (!s) continue;
      if (templateId && !SESSION_TEMPLATES[templateId].applicableTo.includes(s.channelType)) continue;
      if (s.templateId !== templateId) this.invalidateSession(s.sessionId, '模板变更');
      s.templateId = templateId;
      count++;
    }
    this.persistState();
    this.emit('state', this.getSnapshot());
    return count;
  }

  /** 批量删除本地桥会话规则与宿主绑定（不删除宿主里的历史对话记录） */
  deleteSessions(sessionIds: string[]): { deletedCount: number; deletedIds: string[] } {
    const deletedIds: string[] = [];
    for (const rawId of sessionIds) {
      const sess = this.findSession(rawId);
      const sid = sess?.sessionId ?? rawId;
      if (!this.sessions.has(sid)) continue;
      this.invalidateSession(sid, '删除会话');
      this.clearHostBinding(sid);
      const pendingWave = this.naturalDebounceWaves.get(sid);
      if (pendingWave) {
        clearTimeout(pendingWave.timer);
        this.naturalDebounceWaves.delete(sid);
      }
      this.recentGroupContext.delete(sid);
      this.followUps.delete(sid);
      this.naturalEngagement.delete(sid);
      this.lastVoiceSentAt.delete(sid);
      this.lastToolTextSent.delete(sid);
      this.sessions.delete(sid);
      deletedIds.push(sid);
    }
    if (deletedIds.length > 0) {
      this.persistState();
      this.emit('state', this.getSnapshot());
    }
    return { deletedCount: deletedIds.length, deletedIds };
  }

  simulateConversation(sessionId: string, steps: RuleSimulationInput[], compareBots = false): RuleSimulationRound[] {
    const primary = this.findSession(sessionId);
    if (!primary || !Array.isArray(steps) || !steps.length || steps.length > 40 ||
        steps.some(s => !s || typeof s.text !== 'string' || s.text.length > 2000)) return [];
    const sessions = [primary];
    if (compareBots && primary.channelType === 'group') {
      for (const s of this.sessions.values()) {
        if (s.channelType === 'group' && s.channelId === primary.channelId && s.accountId !== primary.accountId) sessions.push(s);
      }
    }
    const targets = sessions.flatMap(session => {
      const a = this.accounts.get(session.accountId)!;
      const driver = this.drivers.get(session.driverId || a.driverId);
      return driver ? [{ session, name: a.botDisplayName, prefs: resolveSessionPreferences(a, session, driver.capabilities),
        plainMessages: a.capabilities.canReceivePlainGroupMsg }] : [];
    });
    return rehearseConversation(targets, steps, input => this.simulateRule(input));
  }

  /** 规则预览模拟器（纯模拟，不调用宿主、不发 QQ） */
  simulateRule(input: RuleSimulationInput): RuleSimulationResult {
    const sess = this.findSession(input.sessionId);
    if (!sess) {
      return {
        bridgeDecision: { allowed: false, tag: '未找到会话', reason: '目标会话不存在' },
        hostPayloadPreview: '不调用宿主',
        taskAndDeliveryPreview: '无变化',
      };
    }
    const acc = this.accounts.get(sess.accountId)!;
    const drv = this.drivers.get(sess.driverId || acc.driverId)!;
    const simAcc: AccountConfig =
      typeof input.onlyAtEvents === 'boolean'
        ? { ...acc, capabilities: { ...acc.capabilities, canReceivePlainGroupMsg: !input.onlyAtEvents } }
        : acc;
    const resolved = resolveSessionPreferences(simAcc, sess, drv.capabilities);
    const isOwner = input.senderRole === 'owner';

    if (!this.globalEnabled || acc.paused) {
      return { bridgeDecision: { allowed: false, tag: '已急停拦截', reason: '总开关已关闭或账号暂停' },
        hostPayloadPreview: '不调用宿主', taskAndDeliveryPreview: '无变化' };
    }

    // 模拟只上报 @ 且本消息不带 @
    if (sess.channelType === 'group' && !simAcc.capabilities.canReceivePlainGroupMsg && !input.mentionsBot) {
      return {
        bridgeDecision: { allowed: false, tag: '接入端不上报', reason: '当前接入仅上报 @ 消息，这条不带 @ 的消息不会到达桥' },
        hostPayloadPreview: '不调用宿主',
        taskAndDeliveryPreview: /别发了/.test(input.text)
          ? '待发任务不会改变！请重新 @机器人 或到本机「任务」页停止投递'
          : '无变化',
      };
    }

    if (isOwner && !input.mentionsOtherUser && (stopPosting.test(input.text) || cancelGeneration.test(input.text))) {
      return {
        bridgeDecision: { allowed: true, tag: '本人叫停投递', reason: '已核实本人身份与原会话，优先于合并与限频立即拦截' },
        hostPayloadPreview: '不调用宿主（由桥直接处理撤销）',
        taskAndDeliveryPreview: '立即撤销原会话待发作品的投递许可',
      };
    }

    if (!sess.open || sess.paused) {
      return {
        bridgeDecision: { allowed: false, tag: '未开放跳过', reason: !sess.open ? '本会话尚未开放' : '本会话已暂停' },
        hostPayloadPreview: '不调用宿主',
        taskAndDeliveryPreview: '无变化',
      };
    }
    if (sess.channelType === 'group' && sess.memberScope === 'selected' && !sess.allowedMembers.length) {
      return {
        bridgeDecision: { allowed: false, tag: '仅选定成员', reason: '仅选定成员的名单为空，暂停普通接话' },
        hostPayloadPreview: '不调用宿主',
        taskAndDeliveryPreview: '无变化',
      };
    }
    if (input.senderRole === 'blocked') {
      return {
        bridgeDecision: { allowed: false, tag: '屏蔽名单拦截', reason: '发言人在屏蔽名单中（屏蔽优先于允许）' },
        hostPayloadPreview: '不调用宿主',
        taskAndDeliveryPreview: '无变化',
      };
    }
    if (input.senderRole === 'bot' && !input.mentionsBot && !input.repliesToBot) {
      return {
        bridgeDecision: { allowed: false, tag: '机器人降权', reason: '发言人标记为 is_bot，非直接 @ 已降权跳过防互刷' },
        hostPayloadPreview: '不调用宿主',
        taskAndDeliveryPreview: '无变化',
      };
    }

    const mode = resolved.participationMode.effectiveValue;
    if (mode === 'silent') {
      return {
        bridgeDecision: { allowed: false, tag: '完全静默', reason: '当前模式为静默' },
        hostPayloadPreview: '不调用宿主',
        taskAndDeliveryPreview: '无变化',
      };
    }

    if (resolved.dndEnabled.effectiveValue && this.isInDndWindow(resolved.dndStart.effectiveValue, resolved.dndEnd.effectiveValue)) {
      return { bridgeDecision: { allowed: false, tag: '免打扰拦截', reason: '当前处于免打扰时段' },
        hostPayloadPreview: '不调用宿主', taskAndDeliveryPreview: '无变化' };
    }
    if (input.mentionsOtherUser && !input.mentionsBot && !input.repliesToBot) {
      return { bridgeDecision: { allowed: false, tag: '避让', reason: '明确点名其他成员或机器人' },
        hostPayloadPreview: '不调用宿主', taskAndDeliveryPreview: '无变化' };
    }
    let triggered = sess.channelType === 'private';
    let triggerReason = '私聊直接回应';
    if (!triggered) {
      const tr = resolved.triggers.effectiveValue;
      const textHit = this.matchTextAtOrWakeWord(input.text, simAcc, resolved);
      if (input.mentionsBot && tr.atBot) {
        triggered = true;
        triggerReason = '@ 机器人触发';
      } else if (input.repliesToBot && tr.replyBot) {
        triggered = true;
        triggerReason = '回复机器人触发';
      } else if (textHit) {
        triggered = true;
        triggerReason = textHit;
      } else if (isOwner && input.hasSameGroupQuote && detectCreativeDelegationIntent(input.text)) {
        triggered = true;
        triggerReason = '本人引用本群原文发起创作（免点名）';
      } else if (input.inFollowUpWindow && (mode === 'continuous' || mode === 'natural')) {
        triggered = true;
        triggerReason = '同一人处于连续交流跟聊窗口内';
      } else if (mode === 'natural' && input.text.trim()) {
        const topics = (resolved.naturalTopics.effectiveValue ?? []).map((t) => t.trim().toLowerCase()).filter(Boolean);
        const lower = input.text.trim().toLowerCase();
        const hitTopic = topics.length > 0 ? topics.find((t) => lower.includes(t)) : undefined;
        const hitCue =
          topics.length === 0 &&
          input.text.trim().length > 1 &&
          /[？?吗呢吧嘛呀啊哈草笑死乐绝了救命呜呜！!~]|hhh|大家|觉得|推荐|怎么|为什么|手滑|真假|有没有|看看|出来|一起|刚才|今天|晚上/i.test(
            input.text,
          );
        if (hitTopic) {
          triggered = true;
          triggerReason = `自然参与命中关注话题词「${hitTopic}」（冷却外放行）`;
        } else if (hitCue) {
          triggered = true;
          triggerReason = '自然参与命中群聊互动语气（冷却外放行，Agent 可自主选 [保持安静]）';
        }
      }
    }

    if (!triggered) {
      return {
        bridgeDecision: { allowed: false, tag: '未点名跳过', reason: '未命中 @、回复、唤醒词或本人跟聊窗口' },
        hostPayloadPreview: '不调用宿主',
        taskAndDeliveryPreview: '无变化',
      };
    }

    const creative = detectCreativeDelegationIntent(input.text);
    const wantsVideo = creative && videoRequest.test(input.text);
    const wantsDraw = creative && !wantsVideo;
    let taskPreview = '普通回复交回原会话';
    if (wantsVideo) {
      taskPreview =
        isOwner && resolved.videoGenEnabled.effectiveValue
          ? '可排队执行视频任务，完成后复核并交回原会话'
          : isOwner
            ? '视频权限未开放或缺少工作流，仅文字沟通'
            : '视频硬性限定「仅本人」，群友仅能讨论不能开工';
    } else if (wantsDraw) {
      taskPreview =
        isOwner && resolved.imageGenEnabled.effectiveValue
          ? '可排队执行生图任务，完成后复核并交回原会话'
          : isOwner
            ? '生图权限未开放或缺少工作流，仅文字沟通'
            : '生图硬性限定「仅本人」，群友仅能讨论不能开工';
    }

    return {
      bridgeDecision: { allowed: true, tag: '允许进入宿主', reason: triggerReason },
      hostPayloadPreview: `送入宿主「${drv.capabilities.displayName}」隔离会话${input.hasSameGroupQuote ? ' + 附一条同群核实引用' : ''}`,
      taskAndDeliveryPreview: taskPreview,
    };
  }

  addSticker(params: { name: string; character: string; emotion: string; tags: string[]; emojiPreview: string }): StickerItem {
    const item: StickerItem = {
      id: `stk_${crypto.randomBytes(3).toString('hex')}`,
      name: params.name,
      character: params.character || '通用',
      emotion: params.emotion || '日常',
      tags: params.tags.length ? params.tags : [params.name],
      emojiPreview: params.emojiPreview || '✨',
    };
    this.stickers.push(item);
    this.persistState();
    this.emit('state', this.getSnapshot());
    return item;
  }

  deleteSticker(id: string): boolean {
    const idx = this.stickers.findIndex((s) => s.id === id);
    if (idx < 0) return false;
    const [removed] = this.stickers.splice(idx, 1);
    if (removed?.filePath && removed.filePath.startsWith(this.stickersDir)) {
      try {
        fs.unlinkSync(removed.filePath);
      } catch {
        // 忽略清理失败
      }
    }
    this.persistState();
    this.emit('state', this.getSnapshot());
    return true;
  }

  /**
   * 供 Agent 通过 MCP 收藏自定义 QQ 表情包：
   * - 支持直接收藏本会话刚刚收到的图片/动画表情（自动下载或复制至 data/stickers/）
   * - 也支持传入明确的图片 URL 或本机图片绝对路径
   */
  async collectSticker(params: {
    sessionId?: string;
    name: string;
    character?: string;
    emotion?: string;
    tags?: string[];
    imageUrlOrPath?: string;
  }): Promise<{ ok: boolean; sticker?: StickerItem; detail: string }> {
    const cleanName = params.name.trim();
    if (!cleanName) return { ok: false, detail: '表情名称不能为空' };

    let source = params.imageUrlOrPath?.trim() || '';
    if (!source && params.sessionId) {
      const recent = this.recentSessionImages.get(this.findSession(params.sessionId)?.sessionId ?? '') ?? [];
      const latest = recent[recent.length - 1];
      source = latest?.url || latest?.file || '';
    }
    if (!source) {
      return { ok: false, detail: '未找到可收藏的图片来源：请传入 imageUrlOrPath，或让对方先在本会话发送一张自定义表情图片' };
    }

    const id = `stk_${crypto.randomBytes(4).toString('hex')}`;
    fs.mkdirSync(this.stickersDir, { recursive: true });

    let savedPath = '';
    let contentHash = '';
    try {
      let buf: Buffer;
      let ext = '.png';
      if (/^https?:\/\//i.test(source)) {
        const res = await fetch(source, { signal: AbortSignal.timeout(15_000) });
        if (!res.ok) return { ok: false, detail: `下载表情图片失败 (HTTP ${res.status})` };
        const ct = (res.headers.get('content-type') || '').toLowerCase();
        ext = ct.includes('gif') ? '.gif' : ct.includes('webp') ? '.webp' : ct.includes('jpeg') || ct.includes('jpg') ? '.jpg' : '.png';
        buf = Buffer.from(await res.arrayBuffer());
        if (buf.length === 0) return { ok: false, detail: '下载的表情图片为空' };
      } else {
        const cleanedLocal = source.replace(/^file:\/+/i, '');
        if (!fs.existsSync(cleanedLocal)) {
          return { ok: false, detail: `本机图片文件不存在：${cleanedLocal}` };
        }
        ext = path.extname(cleanedLocal).toLowerCase() || '.png';
        buf = fs.readFileSync(cleanedLocal);
      }

      // 按内容 SHA-256 去重：Agent 自主收藏时遇到同一张图不会重复存多份
      contentHash = crypto.createHash('sha256').update(buf).digest('hex');
      const existingDup = this.stickers.find((s) => {
        if (!s.filePath || !fs.existsSync(s.filePath)) return false;
        try {
          const h = crypto.createHash('sha256').update(fs.readFileSync(s.filePath)).digest('hex');
          return h === contentHash;
        } catch {
          return false;
        }
      });
      if (existingDup) {
        return { ok: true, sticker: existingDup, detail: `该表情已在本地库中（「${existingDup.name}」id=${existingDup.id}），已自动去重` };
      }

      savedPath = path.join(this.stickersDir, `${id}${ext}`);
      fs.writeFileSync(savedPath, buf);
    } catch (err) {
      return { ok: false, detail: `保存自定义表情失败：${err instanceof Error ? err.message : String(err)}` };
    }

    const item: StickerItem = {
      id,
      name: cleanName,
      character: params.character?.trim() || '自定义',
      emotion: params.emotion?.trim() || '日常',
      tags: Array.from(new Set([cleanName, ...(params.tags ?? []).map((t) => t.trim()).filter(Boolean)])),
      emojiPreview: '🖼️',
      filePath: savedPath,
      sourceSessionId: params.sessionId ? this.findSession(params.sessionId)?.sessionId ?? params.sessionId : undefined,
      createdAt: Date.now(),
    };
    this.stickers.push(item);
    this.persistState();
    this.emit('state', this.getSnapshot());
    return { ok: true, sticker: item, detail: `已收藏自定义表情「${item.name}」(id=${item.id})` };
  }

  updateStickerSearchConfig(patch: { localFolderPath?: string; customEndpointUrl?: string }): void {
    if (patch.localFolderPath !== undefined) this.stickerSearchConfig.localFolderPath = patch.localFolderPath.trim();
    if (patch.customEndpointUrl !== undefined) this.stickerSearchConfig.customEndpointUrl = patch.customEndpointUrl.trim();
    this.persistState();
    this.emit('state', this.getSnapshot());
  }

  /** 构建当前表情库的 SHA-256 集合，用于批量导入快速去重 */
  private buildExistingStickerHashes(): Set<string> {
    const hashes = new Set<string>();
    for (const s of this.stickers) {
      if (!s.filePath || !fs.existsSync(s.filePath)) continue;
      try {
        hashes.add(crypto.createHash('sha256').update(fs.readFileSync(s.filePath)).digest('hex'));
      } catch {
        // ignore
      }
    }
    return hashes;
  }

  /** 批量导入本机上传的图片/动图文件到自定义表情包库（自动按内容 SHA-256 去重） */
  importStickersFromBuffers(params: {
    files: Array<{ filename: string; dataBase64: string; subfolder?: string }>;
    defaultCharacter?: string;
    defaultEmotion?: string;
  }): { ok: boolean; added: number; skippedDup: number; skippedInvalid: number; detail: string } {
    const allowedExt = new Set(['.png', '.jpg', '.jpeg', '.gif', '.webp']);
    const maxBytes = 16 * 1024 * 1024;
    fs.mkdirSync(this.stickersDir, { recursive: true });

    const existingHashes = this.buildExistingStickerHashes();
    let added = 0;
    let skippedDup = 0;
    let skippedInvalid = 0;

    for (const f of params.files || []) {
      const ext = path.extname(f.filename || '').toLowerCase() || '.png';
      if (!allowedExt.has(ext)) {
        skippedInvalid++;
        continue;
      }
      const rawB64 = (f.dataBase64 || '').replace(/^data:[^;]+;base64,/, '').trim();
      if (!rawB64) {
        skippedInvalid++;
        continue;
      }
      const buf = Buffer.from(rawB64, 'base64');
      if (buf.length === 0 || buf.length > maxBytes) {
        skippedInvalid++;
        continue;
      }
      const hash = crypto.createHash('sha256').update(buf).digest('hex');
      if (existingHashes.has(hash)) {
        skippedDup++;
        continue;
      }
      existingHashes.add(hash);

      const id = `stk_${crypto.randomBytes(4).toString('hex')}`;
      const savedPath = path.join(this.stickersDir, `${id}${ext}`);
      fs.writeFileSync(savedPath, buf);

      const baseName = path.basename(f.filename, ext).trim() || id;
      const folderTag = f.subfolder?.trim() || '';
      const cleanLabel = this.extractStickerCleanLabel(baseName);
      const emotion = params.defaultEmotion?.trim() || this.inferStickerEmotion(baseName, folderTag);
      const character = params.defaultCharacter?.trim() || '自定义';
      this.stickers.push({
        id,
        name: baseName,
        character,
        emotion,
        tags: Array.from(new Set([baseName, cleanLabel, emotion, folderTag].filter(Boolean))),
        emojiPreview: '🖼️',
        filePath: savedPath,
        createdAt: Date.now(),
      });
      added++;
    }

    if (added > 0) {
      this.persistState();
      this.emit('state', this.getSnapshot());
    }
    return {
      ok: true,
      added,
      skippedDup,
      skippedInvalid,
      detail: `批量导入完成：新增 ${added} 张${skippedDup ? `，自动去重跳过 ${skippedDup} 张` : ''}${skippedInvalid ? `，忽略无效/超限文件 ${skippedInvalid} 个` : ''}`,
    };
  }

  /** 扫描本机表情包文件夹批量导入（支持子目录按文件夹名自动打标签，自动按 SHA-256 去重） */
  importStickersFromFolder(params: {
    folderPath: string;
    defaultCharacter?: string;
    defaultEmotion?: string;
    recursive?: boolean;
    saveAsLocalFolder?: boolean;
  }): { ok: boolean; added: number; skippedDup: number; skippedInvalid: number; detail: string } {
    const cleanDir = params.folderPath?.trim();
    if (!cleanDir || !fs.existsSync(cleanDir)) {
      return { ok: false, added: 0, skippedDup: 0, skippedInvalid: 0, detail: `本机文件夹不存在：${cleanDir || '（空路径）'}` };
    }
    const stat = fs.statSync(cleanDir);
    if (!stat.isDirectory()) {
      return { ok: false, added: 0, skippedDup: 0, skippedInvalid: 0, detail: `路径不是文件夹：${cleanDir}` };
    }

    if (params.saveAsLocalFolder) {
      this.stickerSearchConfig.localFolderPath = cleanDir;
    }

    const allowedExt = new Set(['.png', '.jpg', '.jpeg', '.gif', '.webp']);
    const maxBytes = 16 * 1024 * 1024;
    const maxFiles = 1000;
    const collected: Array<{ fullPath: string; subfolder: string }> = [];

    const scan = (dir: string, depth: number, subName: string) => {
      if (collected.length >= maxFiles) return;
      for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
        if (collected.length >= maxFiles) break;
        const full = path.join(dir, entry.name);
        if (entry.isDirectory()) {
          if (params.recursive !== false && depth < 2) {
            scan(full, depth + 1, entry.name);
          }
        } else if (entry.isFile()) {
          const ext = path.extname(entry.name).toLowerCase();
          if (allowedExt.has(ext)) {
            collected.push({ fullPath: full, subfolder: subName });
          }
        }
      }
    };
    scan(cleanDir, 0, '');

    if (collected.length === 0) {
      return { ok: false, added: 0, skippedDup: 0, skippedInvalid: 0, detail: `文件夹里未找到支持的图片（png/jpg/gif/webp）：${cleanDir}` };
    }

    fs.mkdirSync(this.stickersDir, { recursive: true });
    const existingHashes = this.buildExistingStickerHashes();
    let added = 0;
    let skippedDup = 0;
    let skippedInvalid = 0;

    for (const item of collected) {
      try {
        const st = fs.statSync(item.fullPath);
        if (st.size <= 0 || st.size > maxBytes) {
          skippedInvalid++;
          continue;
        }
        const buf = fs.readFileSync(item.fullPath);
        const hash = crypto.createHash('sha256').update(buf).digest('hex');
        if (existingHashes.has(hash)) {
          skippedDup++;
          continue;
        }
        existingHashes.add(hash);

        const ext = path.extname(item.fullPath).toLowerCase();
        const id = `stk_${crypto.randomBytes(4).toString('hex')}`;
        const savedPath = path.join(this.stickersDir, `${id}${ext}`);
        fs.writeFileSync(savedPath, buf);

        const baseName = path.basename(item.fullPath, ext).trim() || id;
        const cleanLabel = this.extractStickerCleanLabel(baseName);
        const emotion = params.defaultEmotion?.trim() || this.inferStickerEmotion(baseName, item.subfolder);
        const character = params.defaultCharacter?.trim() || '自定义';
        this.stickers.push({
          id,
          name: baseName,
          character,
          emotion,
          tags: Array.from(new Set([baseName, cleanLabel, emotion, item.subfolder].filter(Boolean))),
          emojiPreview: '🖼️',
          filePath: savedPath,
          createdAt: Date.now(),
        });
        added++;
      } catch {
        skippedInvalid++;
      }
    }

    this.persistState();
    this.emit('state', this.getSnapshot());
    return {
      ok: true,
      added,
      skippedDup,
      skippedInvalid,
      detail: `已扫描「${cleanDir}」：新增 ${added} 张${skippedDup ? `，去重跳过 ${skippedDup} 张` : ''}${skippedInvalid ? `，忽略超限/损坏 ${skippedInvalid} 张` : ''}`,
    };
  }

  /** 返回本机表情包存储目录绝对路径（不存在则自动创建） */
  getStickersDir(): string {
    fs.mkdirSync(this.stickersDir, { recursive: true });
    return path.resolve(this.stickersDir);
  }

  /** 剥离类似 "10N01_" / "001-" 的编号前缀，提炼更干净的表情含义标签 */
  private extractStickerCleanLabel(name: string): string {
    return name.replace(/^[0-9A-Za-z]{1,8}[_\-\s]+/, '').trim() || name.trim();
  }

  /** 按子文件夹名 + 文件名/标签语义关键词自动推断表情包分组（100% 本地即时） */
  inferStickerEmotion(name: string, subfolder?: string, extraTags?: string[]): string {
    const genericFolders = new Set([
      '',
      '日常',
      '表情',
      '表情包',
      '自定义',
      '未分类',
      '默认',
      '全部',
      '新建文件夹',
      '下载',
      '图片',
      'sticker',
      'stickers',
      'emoji',
      'emojis',
      'images',
      'img',
      'pics',
      'downloads',
      'default',
      'all',
    ]);
    const cleanFolder = (subfolder || '').trim();
    if (cleanFolder && !genericFolders.has(cleanFolder.toLowerCase()) && !/^\d+$/.test(cleanFolder)) {
      return cleanFolder;
    }

    const text = [name, this.extractStickerCleanLabel(name), ...(extraTags || [])].join(' ').toLowerCase();
    const rules: Array<{ group: string; re: RegExp }> = [
      {
        group: '生气/硬核',
        re: /生气|发火|暴躁|气死|气哭|怒|上膛|迫击炮|大炮|开炮|火炮|炮轰|开火|核平|爆炸|炸|禁止|警告|拿刀|持刀|刀|砍|枪|拳|打你|敲打|砸烂|揍|滚|退下|闭嘴|抓狂|哼|凶|盯着|watching|盯|黑化|杀|灭|审判|逮捕|处决|制裁|愤怒|angry|mad/i,
      },
      {
        group: '委屈/伤心',
        re: /委屈|大哭|爆哭|哭|泪|呜呜|难过|伤心|心碎|悲伤|惨|可怜|求安慰|抱抱|emo|沮丧|失落|心痛|破防|抽泣|打喷嚏|感冒|生病|发烧|发抖|好冷|孤单|寂寞|求求|呜|cry|sad/i,
      },
      {
        group: '疑惑/问号',
        re: /问号|怎么个事|什么情况|大调查|调查|疑惑|迷惑|懵|愣|啥|啊这|为什么|思考|沉思|琢磨|研究|奇怪|不对劲|怀疑|审视|不懂|看不懂|摸不着头脑|什么|嗯\?|what|huh|\?/i,
      },
      {
        group: '无语/头疼',
        re: /头疼|头痛|无语|汗|擦汗|裂开|砸晕|晕|窒息|麻了|寄|摆烂|躺平|生无可恋|叹气|救命|累|困|睡觉|打哈欠|熬夜|下班|不想动|邪门|噫|嫌弃|翻白眼|尴尬|社死|慌|吓|惊|石化|呆|瘫|完蛋|崩|tired|sigh/i,
      },
      {
        group: '开心/庆祝',
        re: /开心|哈哈|大笑|笑死|笑|乐|好耶|耶|拉炮|庆祝|撒花|鼓掌|欢呼|赞|棒|厉害|优秀|比心|喜欢|爱你|美滋滋|嘿嘿|嘻嘻|偷笑|冲鸭|加油|胜利|赢|干杯|生日|快乐|happy|lol|haha/i,
      },
      {
        group: '吃瓜/吃喝',
        re: /吃瓜|吃饺子|饺子|干饭|吃饭|吃|奶茶|喝茶|喝|恰饭|夜宵|零食|火锅|烧烤|咖啡|记下怪话|记下|小本本|记仇|看戏|围观|暗中观察|偷看|嗑/i,
      },
      {
        group: '可爱/贴贴',
        re: /贴贴|蹭蹭|摸头|揉|搓手|搓搓|猫猫|猪猪|乖巧|卖萌|害羞|脸红|苏醒|早安|晚安|被窝|亲亲|啾咪|抱|乖|萌|可爱|眨眼|wink|撒娇|求夸|期待|星星眼|起床|cute/i,
      },
      {
        group: '搞怪/抽象',
        re: /滚筒|好多猫|杂技|鼓捣|抽象|整活|滑稽|狗头|离谱|沙雕|跳舞|蹦迪|跑路|溜了|起飞|转圈|变身|魔法|大佬|膜拜|磕头|谢谢|拜拜|再见|告辞|在吗|出来玩|收到|好的|ok/i,
      },
    ];
    for (const rule of rules) {
      if (rule.re.test(text)) return rule.group;
    }
    return '日常';
  }

  /** 一键对库内已有表情包自动按语义重新分组 */
  autoGroupStickers(scope: 'default-only' | 'all' = 'default-only'): {
    ok: boolean;
    updated: number;
    total: number;
    groups: Record<string, number>;
    detail: string;
  } {
    let updated = 0;
    const groups: Record<string, number> = {};
    for (const s of this.stickers) {
      const shouldClassify = scope === 'all' || !s.emotion || s.emotion === '日常' || s.emotion === '未分类';
      if (shouldClassify) {
        const cleanLabel = this.extractStickerCleanLabel(s.name);
        const nextEmotion = this.inferStickerEmotion(s.name, undefined, s.tags);
        if (nextEmotion !== s.emotion) {
          s.emotion = nextEmotion;
          updated++;
        }
        s.tags = Array.from(new Set([...(s.tags || []), s.name, cleanLabel, s.emotion].filter(Boolean)));
      }
      groups[s.emotion || '日常'] = (groups[s.emotion || '日常'] || 0) + 1;
    }
    if (updated > 0) {
      this.persistState();
      this.emit('state', this.getSnapshot());
    }
    const summary = Object.entries(groups)
      .sort((a, b) => b[1] - a[1])
      .map(([g, n]) => `${g} ${n}`)
      .join(' · ');
    return {
      ok: true,
      updated,
      total: this.stickers.length,
      groups,
      detail:
        updated > 0
          ? `自动分组完成：更新了 ${updated} 张（共 ${this.stickers.length} 张）｜${summary}`
          : `所有表情已归类完毕（共 ${this.stickers.length} 张）｜${summary}`,
    };
  }

  /**
   * 供 Agent 主动发现新表情包（100% 本地/原生优先，零第三方小站依赖）：
   * - source="qq-favorites"：通过 OneBot fetch_custom_face 拉取机器人 QQ 收藏夹里已有的表情
   * - source="local-folder"：扫描用户配置的本机表情包文件夹，按关键词匹配文件名返回本地路径供 Agent 挑选收藏
   * - source="custom"：若用户自行配置了自建表情包搜索 JSON 接口，则按关键词检索
   */
  async discoverStickers(params: {
    query?: string;
    source?: 'qq-favorites' | 'local-folder' | 'custom';
    limit?: number;
    accountId?: string;
  }): Promise<{ ok: boolean; source: string; items: Array<{ url: string; title: string }>; detail: string }> {
    const limit = Math.min(24, Math.max(1, Number(params.limit || 12)));
    const q = (params.query || '').trim().toLowerCase();
    const source =
      params.source ||
      (this.stickerSearchConfig.localFolderPath ? 'local-folder' : this.stickerSearchConfig.customEndpointUrl ? 'custom' : 'qq-favorites');

    if (source === 'qq-favorites') {
      const targetAcc = params.accountId
        ? this.accounts.get(params.accountId)
        : Array.from(this.accounts.values()).find((a) => this.liveAdapters.get(a.accountId)?.isConnected());
      const adapter = targetAcc ? this.liveAdapters.get(targetAcc.accountId) : undefined;
      if (!adapter || !adapter.isConnected() || !adapter.fetchCustomFaces) {
        return { ok: false, source, items: [], detail: '当前没有支持 fetch_custom_face 的已连接 OneBot 账号' };
      }
      const urls = await adapter.fetchCustomFaces(limit);
      const items = urls.slice(0, limit).map((url, idx) => ({ url, title: `QQ收藏表情 #${idx + 1}` }));
      return {
        ok: true,
        source,
        items,
        detail: items.length ? `已从机器人 QQ 收藏夹拉取 ${items.length} 张自定义表情，可挑选喜欢的调用 qq_collect_sticker 入库` : '机器人 QQ 收藏夹里暂无自定义表情',
      };
    }

    if (source === 'local-folder') {
      const dir = this.stickerSearchConfig.localFolderPath;
      if (!dir || !fs.existsSync(dir)) {
        return { ok: false, source, items: [], detail: '尚未配置有效的本机表情包文件夹，可在「QQ 工具与表情」页设置并一键导入' };
      }
      const allowedExt = new Set(['.png', '.jpg', '.jpeg', '.gif', '.webp']);
      const matched: Array<{ url: string; title: string }> = [];
      const walk = (cur: string, depth: number) => {
        if (matched.length >= limit) return;
        for (const entry of fs.readdirSync(cur, { withFileTypes: true })) {
          if (matched.length >= limit) break;
          const full = path.join(cur, entry.name);
          if (entry.isDirectory() && depth < 2) {
            walk(full, depth + 1);
          } else if (entry.isFile() && allowedExt.has(path.extname(entry.name).toLowerCase())) {
            const title = path.basename(entry.name, path.extname(entry.name));
            if (!q || full.toLowerCase().includes(q)) {
              matched.push({ url: full, title });
            }
          }
        }
      };
      walk(dir, 0);
      return {
        ok: true,
        source,
        items: matched,
        detail: matched.length
          ? `已从本机表情包目录找到 ${matched.length} 张图片，可将路径传给 qq_collect_sticker 入库或 qq_send_image 发送`
          : `本机表情包目录中未找到匹配「${params.query || '*'}」的图片`,
      };
    }

    // source === 'custom'：用户自建的 JSON 检索接口
    const base = this.stickerSearchConfig.customEndpointUrl;
    if (!base) {
      return { ok: false, source, items: [], detail: '尚未配置自建表情搜索 JSON 接口，可改用 source="qq-favorites" 或 source="local-folder"' };
    }
    try {
      const reqUrl = base.includes('{query}')
        ? base.replaceAll('{query}', encodeURIComponent(params.query || ''))
        : `${base}${base.includes('?') ? '&' : '?'}keyword=${encodeURIComponent(params.query || '')}&limit=${limit}`;
      const res = await fetch(reqUrl, { signal: AbortSignal.timeout(10_000) });
      if (!res.ok) return { ok: false, source, items: [], detail: `自建表情搜索接口返回 HTTP ${res.status}` };
      const raw = (await res.json()) as Record<string, unknown>;
      const items: Array<{ url: string; title: string }> = [];
      const pushUrl = (u: unknown, t?: unknown) => {
        const s = typeof u === 'string' ? u.trim() : '';
        if (s && !items.some((x) => x.url === s)) {
          items.push({ url: s, title: typeof t === 'string' && t.trim() ? t.trim() : params.query || '表情包' });
        }
      };
      if (Array.isArray(raw.items)) {
        for (const it of raw.items as Array<Record<string, unknown>>) pushUrl(it?.url ?? it?.image_url ?? it?.pic, it?.title ?? it?.name);
      } else if (Array.isArray(raw.res)) {
        for (const it of raw.res) pushUrl(it);
      }
      return {
        ok: items.length > 0,
        source,
        items: items.slice(0, limit),
        detail: items.length ? `已从自建接口找到 ${items.length} 张表情` : '自建接口未返回匹配表情',
      };
    } catch (err) {
      return { ok: false, source, items: [], detail: `自建表情接口请求失败：${err instanceof Error ? err.message : String(err)}` };
    }
  }

  /** 发现结果仅在原回合内有效。不给 Agent 返回磁盘路径或带授权参数的下载地址。 */
  async discoverToolStickers(params: Parameters<DSSQQBridgeEngine['discoverStickers']>[0] & { sessionId: string; deliveryId: string }) {
    const ctx = this.getDeliveryContext(params.sessionId, params.deliveryId);
    if (!ctx || ctx.task) return { ok: false, items: [], detail: '需要有效的当前会话和回合' };
    const session = this.sessions.get(ctx.sessionId)!;
    const result = await this.discoverStickers({ ...params, accountId: session.accountId });
    const items: Array<{ url: string; title: string }> = [];
    if (result.ok && this.getDeliveryContext(params.sessionId, params.deliveryId) === ctx) {
      ctx.stickerSources ??= new Map();
      for (const item of result.items) {
        if (result.source !== 'local-folder' && !/^https?:\/\//i.test(item.url)) continue;
        const ref = 'sticker_' + crypto.randomUUID();
        ctx.stickerSources.set(ref, item.url);
        items.push({ url: ref, title: item.title });
      }
    }
    return { ok: !!items.length, items, detail: items.length ? '已找到当前回合可收藏的表情。' : '没有可用表情。' };
  }

  async collectToolSticker(params: Parameters<DSSQQBridgeEngine['collectSticker']>[0] & { sessionId: string; deliveryId: string }) {
    const ctx = this.getDeliveryContext(params.sessionId, params.deliveryId);
    if (!ctx || ctx.task) return { ok: false, detail: '当前回合无效，未收藏。' };
    const image = this.recentSessionImages.get(ctx.sessionId)?.find(i => i.eventId === ctx.replyToEventId);
    const source = params.imageUrlOrPath ? ctx.stickerSources?.get(params.imageUrlOrPath) : image?.url || image?.file;
    if (!source) return { ok: false, detail: '仅可收藏本轮来图或本轮已发现的素材。' };
    const result = await this.collectSticker({ ...params, sessionId: ctx.sessionId, imageUrlOrPath: source });
    if (!result.sticker || (result.sticker.sourceSessionId && this.findSession(result.sticker.sourceSessionId)?.sessionId !== ctx.sessionId))
      return { ok: false, detail: '素材未获准在本会话使用。' };
    return { ok: true, sticker: { id: result.sticker.id, name: result.sticker.name }, detail: '已收藏到原会话。' };
  }

  searchToolStickers(query?: string, emotion?: string, sessionId?: string, deliveryId?: string) {
    const ctx = sessionId && deliveryId ? this.getDeliveryContext(sessionId, deliveryId) : undefined;
    const available = this.stickers.filter(
      (s) => !s.sourceSessionId || (!!ctx && this.findSession(s.sourceSessionId)?.sessionId === ctx.sessionId),
    );
    if (available.length === 0) return [];

    const mapItem = ({ id, name, tags, emotion: emo, character }: StickerItem) => ({
      id,
      name,
      tags,
      emotion: emo,
      character,
    });

    const q = (query || '').trim().toLowerCase();
    const e = (emotion || '').trim().toLowerCase();

    // 1) 精确子串匹配
    const exact = available.filter((s) => {
      if (e && !s.emotion.toLowerCase().includes(e) && !s.tags.some((t) => t.toLowerCase().includes(e))) {
        return false;
      }
      if (!q) return true;
      return (
        s.id.toLowerCase() === q ||
        s.name.toLowerCase().includes(q) ||
        s.character.toLowerCase().includes(q) ||
        s.emotion.toLowerCase().includes(q) ||
        s.tags.some((t) => t.toLowerCase().includes(q))
      );
    });
    if (exact.length > 0) return exact.slice(0, 24).map(mapItem);

    // 2) 中文情绪/意图同义词模糊匹配（防止“打招呼/问候/活泼”搜不到“可爱/贴贴/开心/日常”）
    const combinedQuery = `${q} ${e}`.trim();
    const synonymGroups: Array<[RegExp, string[]]> = [
      [/打招呼|问候|你好|早安|晚安|嗨|hi|hello|活泼|元气|卖萌|可爱|贴贴|撒娇|抱|亲/, ['可爱/贴贴', '开心/庆祝', '日常']],
      [/笑|哈哈|开心|高兴|乐|赞|棒|庆祝|干杯|耶/, ['开心/庆祝', '可爱/贴贴', '日常']],
      [/搞怪|抽象|整活|沙雕|离谱|乐子|滑稽|鬼畜/, ['搞怪/抽象', '开心/庆祝']],
      [/吃瓜|围观|喝|吃|摸鱼|躺|睡|困|醒/, ['吃瓜/喝', '吃瓜/吃喝', '日常']],
      [/生气|怒|打|拳|盯|凶|硬核|刀|炸/, ['生气/硬核']],
      [/委屈|伤心|难过|哭|泪|呜|抱屈|喷嚏/, ['委屈/伤心']],
      [/无语|头疼|晕|汗|麻|沉默|裂开|砸/, ['无语/头疼']],
      [/疑惑|问号|啥|什么|迷惑|思考|调查|呆|懵/, ['疑惑/问号', '困惑']],
    ];
    const targetEmotions = new Set<string>();
    for (const [re, emos] of synonymGroups) {
      if (re.test(combinedQuery)) {
        for (const em of emos) targetEmotions.add(em);
      }
    }
    if (targetEmotions.size > 0) {
      const fuzzy = available.filter(
        (s) => targetEmotions.has(s.emotion) || s.tags.some((t) => targetEmotions.has(t)),
      );
      if (fuzzy.length > 0) return fuzzy.slice(0, 24).map(mapItem);
    }

    // 3) 兜底：只要库里有可用表情，按不同情绪分组抽样返回最多 12 张，绝不误报空列表
    const picked: StickerItem[] = [];
    const seenIds = new Set<string>();
    const byEmotion = new Map<string, StickerItem[]>();
    for (const s of available) {
      const list = byEmotion.get(s.emotion) ?? [];
      list.push(s);
      byEmotion.set(s.emotion, list);
    }
    for (const list of byEmotion.values()) {
      for (const item of list.slice(0, 3)) {
        if (!seenIds.has(item.id)) {
          seenIds.add(item.id);
          picked.push(item);
        }
        if (picked.length >= 12) break;
      }
      if (picked.length >= 12) break;
    }
    return picked.map(mapItem);
  }

  /** 按关键词或情绪检索已收藏的自定义 QQ 表情包 */
  searchStickers(query?: string, emotion?: string): StickerItem[] {
    const q = (query || '').trim().toLowerCase();
    const e = (emotion || '').trim().toLowerCase();
    return this.stickers.filter((s) => {
      if (e && !s.emotion.toLowerCase().includes(e) && !s.tags.some((t) => t.toLowerCase().includes(e))) {
        return false;
      }
      if (!q) return true;
      return (
        s.id.toLowerCase() === q ||
        s.name.toLowerCase().includes(q) ||
        s.character.toLowerCase().includes(q) ||
        s.emotion.toLowerCase().includes(q) ||
        s.tags.some((t) => t.toLowerCase().includes(q))
      );
    });
  }

  /** 将已收藏的自定义 QQ 表情包发送到指定已开放会话（OneBot sub_type=1） */
  async sendStickerToSession(
    sessionId: string,
    stickerIdOrName: string,
    deliveryId?: string,
  ): Promise<{ ok: boolean; status: string; messageId?: string; detail: string }> {
    const sess = this.findSession(sessionId);
    if (sess) sessionId = sess.sessionId;
    if (sess) {
      const acc = this.accounts.get(sess.accountId);
      if (acc) {
        const drv = this.drivers.get(sess.driverId || acc.driverId) ?? this.drivers.get(acc.driverId);
        if (drv) {
          const resolved = resolveSessionPreferences(acc, sess, drv.capabilities);
          const style = resolved.emojiStyle.effectiveValue;
          const freq = resolved.emojiFrequency.effectiveValue;
          if (style === 'official-only' || style === 'off' || freq === 'off') {
            const detail =
              style === 'official-only'
                ? '本会话已设置为「仅使用 QQ 官方小黄脸」，已拦截自定义表情包发送'
                : '本会话已关闭表情发送（或频率为关闭），已拦截自定义表情包';
            this.pushDiagnostic({
              accountId: acc.accountId,
              sessionId,
              stage: 'delivery',
              outcome: 'blocked',
              reasonCode: 'STICKER_BLOCKED_BY_POLICY',
              summary: detail,
            });
            return { ok: false, status: 'blocked', detail };
          }
          const cooldownSec = resolved.stickerCooldownSec.effectiveValue;
          if (cooldownSec > 0) {
            const lastTs = this.lastStickerSentAt.get(sessionId) ?? 0;
            const elapsedMs = Date.now() - lastTs;
            if (lastTs > 0 && elapsedMs < cooldownSec * 1000) {
              const remainSec = Math.ceil((cooldownSec * 1000 - elapsedMs) / 1000);
              const detail = `本会话自定义表情冷却中（还剩 ${remainSec} 秒，设置间隔 ${cooldownSec} 秒），请先发文字`;
              this.pushDiagnostic({
                accountId: acc.accountId,
                sessionId,
                stage: 'delivery',
                outcome: 'blocked',
                reasonCode: 'STICKER_COOLDOWN_BLOCKED',
                summary: detail,
              });
              return { ok: false, status: 'blocked', detail };
            }
          }
        }
      }
    }

    const target = stickerIdOrName.trim().toLowerCase();
    const eligibleStickers = this.stickers.filter(s => !s.sourceSessionId || this.findSession(s.sourceSessionId)?.sessionId === sessionId);
    const found =
      eligibleStickers.find(s => s.id.toLowerCase() === target) ||
      eligibleStickers.find(s => s.name.toLowerCase() === target) ||
      eligibleStickers.find(s => s.name.toLowerCase().includes(target) || s.tags.some(t => t.toLowerCase().includes(target)));

    if (!found) {
      return { ok: false, status: 'failed', detail: `未找到名为「${stickerIdOrName}」的已收藏自定义表情` };
    }
    if (!found.filePath || !fs.existsSync(found.filePath)) {
      return { ok: false, status: 'failed', detail: `自定义表情「${found.name}」缺少本地图片文件` };
    }

    const res = await this.sendToolMediaToSession({
      sessionId, deliveryId,
      kind: 'image',
      filePath: found.filePath,
      isSticker: true,
    });
    if (res.ok) {
      this.lastStickerSentAt.set(sessionId, Date.now());
    }
    return res;
  }

  // ==================== 账号、一次性绑定码与多宿主切换 ====================

  /** 手动登记或解除本人 QQ 号绑定（用于私聊与群聊识别本人身份） */
  setOwnerBinding(accountId: string, scope: string, userId: string, ownerDisplayName?: string): AccountConfig | null {
    const acc = this.accounts.get(accountId);
    if (!acc || !userId.trim()) return null;
    const key = scope.trim() || 'private';
    if (acc.ownerBindings[key] !== userId.trim()) this.invalidateOwnerScope(accountId, key);
    acc.ownerBindings[key] = userId.trim();
    if (ownerDisplayName !== undefined) {
      acc.ownerDisplayName = ownerDisplayName.trim() || undefined;
    }
    this.pushDiagnostic({
      accountId,
      sessionId: key === 'private' ? 'owner-binding' : channelKey(accountId, 'group', key),
      stage: 'gate',
      outcome: 'passed',
      reasonCode: 'OWNER_BOUND_MANUAL',
      summary: `已核实并绑定本人 QQ 号：范围「${key === 'private' ? '本账号通用（私聊+群聊）' : '群 ' + key}」→ ${userId.trim()}`,
    });
    this.persistState();
    this.emit('state', this.getSnapshot());
    return acc;
  }

  removeOwnerBinding(accountId: string, scope: string): AccountConfig | null {
    const acc = this.accounts.get(accountId);
    if (!acc) return null;
    if (acc.ownerBindings[scope]) this.invalidateOwnerScope(accountId, scope);
    delete acc.ownerBindings[scope];
    this.persistState();
    this.emit('state', this.getSnapshot());
    return acc;
  }

  createOwnerBindChallenge(accountId: string): OwnerBindChallenge {
    const code = `DSS-${crypto.randomBytes(3).toString('hex').toUpperCase()}`;
    const challenge: OwnerBindChallenge = {
      code,
      accountId,
      expiresAt: Date.now() + 5 * 60 * 1000,
      used: false,
    };
    this.bindChallenges.set(code, challenge);
    this.emit('state', this.getSnapshot());
    return challenge;
  }

  previewHostMigration(accountId: string, toDriverId: string): HostMigrationDiff | null {
    const acc = this.accounts.get(accountId);
    if (!acc) return null;
    const fromDrv = this.drivers.get(acc.driverId);
    const toDrv = this.drivers.get(toDriverId);
    if (!fromDrv || !toDrv) return null;

    const sessionCount = Array.from(this.sessions.values()).filter((s) => s.accountId === accountId).length;
    return computeHostMigrationDiff(fromDrv.capabilities, toDrv.capabilities, sessionCount);
  }

  switchAccountHostDriver(accountId: string, toDriverId: string): { ok: boolean; reason?: string } {
    const acc = this.accounts.get(accountId);
    const toDrv = this.drivers.get(toDriverId);
    if (!acc || !toDrv) return { ok: false, reason: '账号或目标宿主驱动不存在' };

    const oldDriverId = acc.driverId;
    this.invalidateAccount(accountId, '账号更换宿主');
    acc.driverId = toDriverId;
    // 切换宿主时清空旧宿主会话映射并作废旧待发任务（原会话不自动转交）
    for (const [sid, s] of this.sessions) {
      if (s.accountId === accountId && !s.driverId) {
        this.clearHostBinding(sid);
        this.hostBindings.set(sid, {
          sessionId: sid,
          accountId,
          driverId: toDriverId,
          hostSessionId: null,
          isolated: true,
          boundAt: null,
          lastTurnAt: null,
          turnCount: 0,
          status: 'unbound',
          note: `已换绑至 ${toDrv.capabilities.displayName}，下一轮新消息将建立新隔离会话`,
        });
      }
    }
    this.pushDiagnostic({
      accountId,
      sessionId: 'account',
      stage: 'host',
      outcome: 'passed',
      reasonCode: 'HOST_MIGRATED',
      summary: `已完成宿主交接：${oldDriverId} → ${toDrv.capabilities.displayName}`,
    });
    this.persistState();
    this.emit('state', this.getSnapshot());
    return { ok: true };
  }

  async probeDriver(driverId: string) {
    const drv = this.drivers.get(driverId);
    if (!drv) return { online: false, reason: '未知驱动' };
    const acc = Array.from(this.accounts.values())[0];
    const res = await drv.probe(acc?.agentName || 'Default', acc?.soulId ?? null);
    this.pushDiagnostic({
      accountId: acc?.accountId || 'global',
      sessionId: 'driver-probe',
      stage: 'host',
      outcome: res.online ? 'passed' : 'failed',
      reasonCode: res.online ? 'DRIVER_PROBE_OK' : 'DRIVER_PROBE_FAILED',
      summary: res.reason || `${drv.capabilities.displayName} 探测${res.online ? '在线' : '离线'}`,
    });
    return res;
  }

  updateRealDriverConfig(
    target: 'dshConnector' | 'dsh' | 'codex',
    patch: { endpointUrl?: string; token?: string; command?: string; profile?: string; cwd?: string },
  ): void {
    const driver = target === 'dshConnector' ? this.dshConnectorDriver : target === 'codex' ? this.codexRealDriver : this.dshRealDriver;
    for (const sess of this.sessions.values()) {
      if ((sess.driverId || this.accounts.get(sess.accountId)?.driverId) === driver.id) {
        this.invalidateSession(sess.sessionId, '宿主连接配置变更');
      }
    }
    if (target === 'dshConnector') {
      this.dshConnectorDriver.updateConfig({ endpointUrl: patch.endpointUrl, token: patch.token });
      if (patch.token !== undefined) {
        this.credentials.dshConnectorToken = patch.token.trim() || undefined;
        this.stateStore?.saveCredentials(this.credentials);
      }
    } else if (target === 'dsh') {
      this.dshRealDriver.updateConfig(patch);
    } else {
      this.codexRealDriver.updateConfig(patch);
    }
    this.persistState();
    this.emit('state', this.getSnapshot());
  }

  updateAsrFallbackConfig(patch: { enabled?: boolean; endpointUrl?: string; model?: string; apiKey?: string }): void {
    if (typeof patch.enabled === 'boolean') this.asrFallbackConfig.enabled = patch.enabled;
    if (patch.endpointUrl !== undefined) this.asrFallbackConfig.endpointUrl = patch.endpointUrl.trim();
    if (patch.model !== undefined) this.asrFallbackConfig.model = patch.model.trim() || 'FunAudioLLM/SenseVoiceSmall';
    if (patch.apiKey !== undefined) {
      this.credentials.asrApiKey = patch.apiKey.trim() || undefined;
      this.stateStore?.saveCredentials(this.credentials);
    }
    this.persistState();
    this.emit('state', this.getSnapshot());
  }

  private async runAsrFallback(audioPathOrUrl: string): Promise<string | null> {
    if (!this.asrFallbackConfig.enabled || !this.asrFallbackConfig.endpointUrl || !audioPathOrUrl) {
      return null;
    }
    let localFile = audioPathOrUrl;
    if (/^https?:\/\//i.test(audioPathOrUrl)) {
      try {
        const dl = await fetch(audioPathOrUrl, { signal: AbortSignal.timeout(15_000) });
        if (!dl.ok) return null;
        const maxBytes = 16 * 1024 * 1024;
        const cl = Number(dl.headers.get('content-length') || '0');
        if (cl > maxBytes) return null;
        const arr = Buffer.from(await dl.arrayBuffer());
        if (arr.length === 0 || arr.length > maxBytes) return null;
        const ct = (dl.headers.get('content-type') || '').toLowerCase();
        const ext = ct.includes('wav') ? '.wav' : ct.includes('mp3') || ct.includes('mpeg') ? '.mp3' : ct.includes('ogg') ? '.ogg' : '.amr';
        if (!fs.existsSync(this.mediaCacheDir)) fs.mkdirSync(this.mediaCacheDir, { recursive: true });
        localFile = path.join(this.mediaCacheDir, `asr_${Date.now()}_${crypto.randomBytes(3).toString('hex')}${ext}`);
        fs.writeFileSync(localFile, arr);
      } catch {
        return null;
      }
    }
    if (!fs.existsSync(localFile)) return null;

    const form = new FormData();
    const buf = fs.readFileSync(localFile);
    form.append('file', new Blob([buf]), path.basename(localFile));
    form.append('model', this.asrFallbackConfig.model);
    const headers: Record<string, string> = {};
    if (this.credentials.asrApiKey) headers.Authorization = `Bearer ${this.credentials.asrApiKey}`;
    const res = await fetch(this.asrFallbackConfig.endpointUrl, {
      method: 'POST',
      headers,
      body: form,
      signal: AbortSignal.timeout(20_000),
    });
    if (!res.ok) return null;
    const data = (await res.json()) as { text?: string };
    return data.text?.trim() || null;
  }

  async reconnectSavedAccount(accountId: string): Promise<{ ok: boolean; detail?: string }> {
    const acc = this.accounts.get(accountId);
    if (!acc) return { ok: false, detail: '账号不存在' };
    if (acc.adapterKind === 'onebot-v11' && acc.onebotConfig?.wsUrl) {
      return this.connectExternalOneBot({
        accountId,
        wsUrl: acc.onebotConfig.wsUrl,
        accessToken: this.credentials.onebotTokens[accountId],
        expectedBotId: acc.onebotConfig.expectedBotId || '',
        mediaDeliveryMode: acc.onebotConfig.mediaDeliveryMode || 'upload-base64',
        autoReconnect: acc.autoReconnect ?? true,
      });
    }
    if (acc.adapterKind === 'official-sdk' && acc.officialSdkConfig?.appId) {
      const secret = this.credentials.officialSecrets[accountId];
      if (!secret) return { ok: false, detail: '未找到已保存的官方 AppSecret，请重新填写连接' };
      return this.connectOfficialQQ({
        accountId,
        appId: acc.officialSdkConfig.appId,
        appSecret: secret,
        sandboxMode: acc.officialSdkConfig.sandboxMode,
        autoReconnect: acc.autoReconnect ?? true,
      });
    }
    return { ok: false, detail: '该账号尚未保存过外部连接配置' };
  }

  async connectExternalOneBot(params: {
    accountId: string;
    wsUrl: string;
    accessToken?: string;
    expectedBotId: string;
    mediaDeliveryMode: 'local-path' | 'upload-base64';
    autoReconnect?: boolean;
  }): Promise<{ ok: boolean; detail?: string; botSelfId?: string; botNickname?: string; syncedSessions?: number }> {
    const acc = this.accounts.get(params.accountId);
    if (!acc) return { ok: false, detail: '账号不存在' };

    const previousId = acc.onebotConfig?.expectedBotId;
    if (previousId && params.expectedBotId && previousId !== params.expectedBotId) {
      return { ok: false, detail: '原账号与目标机器人不符，请单独登记新账号' };
    }
    const resolvedToken = params.accessToken?.trim() || this.credentials.onebotTokens[params.accountId];
    if (params.accessToken?.trim()) {
      this.credentials.onebotTokens[params.accountId] = params.accessToken.trim();
      this.stateStore?.saveCredentials(this.credentials);
    }

    const existing = this.liveAdapters.get(params.accountId);
    if (existing) await existing.disconnect();

    const autoReconnect = params.autoReconnect ?? acc.autoReconnect ?? true;
    const adapter = new OneBotV11Adapter({
      ...params,
      expectedBotId: previousId || params.expectedBotId,
      accessToken: resolvedToken,
      autoReconnect,
      mediaCacheDir: this.mediaCacheDir,
      maxMediaMb: 16,
      asrFallback: (p) => this.runAsrFallback(p),
    });
    adapter.onIncoming(ev => {
      if (this.liveAdapters.get(acc.accountId) === adapter) void this.ingestMessage(ev);
    });
    adapter.onRecall((sid, mid) => {
      if (this.liveAdapters.get(acc.accountId) === adapter) this.handleMessageRecall(sid, mid, params.accountId);
    });
    adapter.onStatusChange((connected, detail) => {
      acc.connected = connected;
      if (this.liveAdapters.get(acc.accountId) === adapter) {
        if (connected) void this.reconcileReceipts(acc, adapter);
        else this.invalidateAccount(acc.accountId, '连接中断，旧投递许可失效');
      }
      this.pushDiagnostic({
        accountId: acc.accountId,
        sessionId: 'account',
        stage: 'ingest',
        outcome: connected ? 'passed' : 'blocked',
        reasonCode: connected ? 'ONEBOT_ONLINE' : 'ONEBOT_DISCONNECTED',
        summary: detail || (connected ? 'OneBot 已上线' : 'OneBot 已断开'),
      });
      this.emit('state', this.getSnapshot());
    });

    const result = await adapter.connect();

    if (result.ok) {
      this.liveAdapters.set(params.accountId, adapter);
      acc.adapterKind = 'onebot-v11';
      acc.connected = true;
      acc.autoReconnect = autoReconnect;
      acc.botSelfId = result.botSelfId || params.expectedBotId;
      acc.botDisplayName = result.botNickname || acc.botDisplayName;
      acc.onebotConfig = {
        wsUrl: params.wsUrl,
        accessToken: resolvedToken ? '***' : undefined,
        expectedBotId: acc.botSelfId,
        mediaDeliveryMode: params.mediaDeliveryMode,
      };
      await this.reconcileReceipts(acc, adapter);
      const sync = await this.syncAccountRoster(acc.accountId);
      this.persistState();
      this.emit('state', this.getSnapshot());
      return { ...result, syncedSessions: sync.added + sync.updated, detail: sync.detail };
    }
    return result;
  }

  async connectOfficialQQ(params: {
    accountId: string;
    appId: string;
    appSecret?: string;
    sandboxMode?: boolean;
    autoReconnect?: boolean;
  }): Promise<{ ok: boolean; detail?: string; botSelfId?: string; botNickname?: string }> {
    const acc = this.accounts.get(params.accountId);
    if (!acc) return { ok: false, detail: '账号不存在' };

    if (acc.officialSdkConfig?.appId && acc.officialSdkConfig.appId !== params.appId &&
        [...this.sessions.values()].some(s => s.accountId === acc.accountId)) {
      return { ok: false, detail: '该账号已登记其他官方应用，请独立登记新应用' };
    }
    const resolvedSecret = params.appSecret?.trim() || this.credentials.officialSecrets[params.accountId];
    if (!resolvedSecret) return { ok: false, detail: '请填写官方 AppSecret' };
    if (params.appSecret?.trim()) {
      this.credentials.officialSecrets[params.accountId] = params.appSecret.trim();
      this.stateStore?.saveCredentials(this.credentials);
    }

    const existing = this.liveAdapters.get(params.accountId);
    if (existing) await existing.disconnect();

    const autoReconnect = params.autoReconnect ?? acc.autoReconnect ?? true;
    const adapter = new OfficialQQAdapter({
      accountId: params.accountId,
      appId: params.appId,
      appSecret: resolvedSecret,
      sandboxMode: params.sandboxMode,
      autoReconnect,
      mediaCacheDir: this.mediaCacheDir,
      maxMediaMb: 16,
      asrFallback: (p) => this.runAsrFallback(p),
    });
    adapter.onIncoming(ev => {
      if (this.liveAdapters.get(acc.accountId) === adapter) void this.ingestMessage(ev);
    });
    adapter.onStatusChange((connected, detail) => {
      acc.connected = connected;
      if (this.liveAdapters.get(acc.accountId) === adapter) {
        if (connected) void this.reconcileReceipts(acc, adapter);
        else this.invalidateAccount(acc.accountId, '连接中断，旧投递许可失效');
      }
      this.pushDiagnostic({
        accountId: acc.accountId,
        sessionId: 'account',
        stage: 'ingest',
        outcome: connected ? 'passed' : 'blocked',
        reasonCode: connected ? 'OFFICIAL_QQ_ONLINE' : 'OFFICIAL_QQ_DISCONNECTED',
        summary: detail || (connected ? '官方 QQ 机器人已上线' : '官方 QQ 机器人已断开'),
      });
      this.emit('state', this.getSnapshot());
    });

    const result = await adapter.connect();
    if (result.ok) {
      this.liveAdapters.set(params.accountId, adapter);
      acc.adapterKind = 'official-sdk';
      acc.connected = true;
      acc.autoReconnect = autoReconnect;
      acc.botSelfId = result.botSelfId || params.appId;
      acc.botDisplayName = result.botNickname || acc.botDisplayName;
      acc.officialSdkConfig = {
        appId: params.appId,
        hasSecret: true,
        sandboxMode: Boolean(params.sandboxMode),
      };
      this.persistState();
      this.emit('state', this.getSnapshot());
    }
    return result;
  }

  async disconnectAccountAdapter(accountId: string): Promise<{ ok: boolean }> {
    const acc = this.accounts.get(accountId);
    const existing = this.liveAdapters.get(accountId);
    if (existing) {
      await existing.disconnect();
      this.liveAdapters.delete(accountId);
    }
    if (acc && acc.adapterKind !== 'sandbox') {
      acc.connected = false;
    }
    this.persistState();
    this.emit('state', this.getSnapshot());
    return { ok: true };
  }

  /** 只读拉取指定账号在 QQ 端的真实好友与群列表，不自动写入本地会话 */
  async fetchRemoteContacts(accountId: string): Promise<{
    ok: boolean;
    friends: Array<{ channelId: string; name: string; alreadyAdded: boolean }>;
    groups: Array<{ channelId: string; name: string; alreadyAdded: boolean }>;
    detail: string;
  }> {
    const acc = this.accounts.get(accountId);
    const adapter = this.liveAdapters.get(accountId);
    if (!acc || !adapter || !adapter.fetchRoster) {
      return {
        ok: false,
        friends: [],
        groups: [],
        detail: '当前账号未连接支持通讯录拉取的接入端（如 OneBot v11）',
      };
    }
    const roster = await adapter.fetchRoster();
    if (!roster.ok) {
      return { ok: false, friends: [], groups: [], detail: roster.detail || '拉取远端好友与群失败' };
    }
    const friends = roster.friends.map((f) => ({
      channelId: f.channelId,
      name: f.name,
      alreadyAdded: this.sessions.has(channelKey(acc.accountId, 'private', f.channelId)),
    }));
    const groups = roster.groups.map((g) => ({
      channelId: g.channelId,
      name: g.name,
      alreadyAdded: this.sessions.has(channelKey(acc.accountId, 'group', g.channelId)),
    }));
    return {
      ok: true,
      friends,
      groups,
      detail: `已拉取 ${groups.length} 个群聊、${friends.length} 位好友`,
    };
  }

  async syncAccountRoster(accountId: string): Promise<{ ok: boolean; added: number; updated: number; detail: string }> {
    const acc = this.accounts.get(accountId);
    const adapter = this.liveAdapters.get(accountId);
    if (!acc || !adapter || !adapter.fetchRoster) {
      return { ok: false, added: 0, updated: 0, detail: '当前账号未连接支持通讯录拉取的接入端（如 OneBot v11）' };
    }
    const roster = await adapter.fetchRoster();
    if (!roster.ok) {
      return { ok: false, added: 0, updated: 0, detail: roster.detail || '同步通讯录失败' };
    }

    let added = 0;
    let updated = 0;
    const allEntries = [...roster.friends, ...roster.groups];
    for (const entry of allEntries) {
      const sessionId = channelKey(acc.accountId, entry.channelType, entry.channelId);
      const existing = this.sessions.get(sessionId);
      if (existing) {
        existing.name = entry.name;
        updated++;
      } else {
        this.sessions.set(sessionId, {
          sessionId,
          accountId,
          channelType: entry.channelType,
          channelId: entry.channelId,
          name: entry.name,
          open: false,
          paused: false,
          templateId: null,
          overrides: {},
          memberScope: 'all',
          allowedMembers: [],
          blockedMembers: [],
          botMembers: [],
          permissions: {
            voice: 'owner-only',
            imagePicker: 'owner-only',
            webSearch: 'owner-only',
            imageGen: 'owner-only',
            videoGen: 'owner-only',
          },
        });
        this.hostBindings.set(sessionId, {
          sessionId,
          accountId,
          driverId: acc.driverId,
          hostSessionId: null,
          isolated: true,
          boundAt: null,
          lastTurnAt: null,
          turnCount: 0,
          status: 'unbound',
          note: '从真实 QQ 通讯录同步（默认未开放）',
        });
        added++;
      }
    }

    this.persistState();
    this.emit('state', this.getSnapshot());
    return { ok: true, added, updated, detail: roster.detail || `新增 ${added} 条、更新 ${updated} 条真实 QQ 会话` };
  }

  // ==================== 会话、模板、例外与群审批 ====================

  updateSession(
    sessionId: string,
    patch: {
      remark?: string;
      groupTag?: string;
      favorite?: boolean;
      driverId?: string | null;
      open?: boolean;
      paused?: boolean;
      templateId?: TemplateId | null;
      overrides?: SessionPreferenceOverrides;
      clearOverrideKeys?: Array<keyof SessionPreferenceOverrides>;
      clearAllOverrides?: boolean;
      memberScope?: SessionConfig['memberScope'];
      allowedMembers?: string[];
      botMembers?: string[];
      blockedMembers?: string[];
      permissions?: Partial<Pick<SessionConfig['permissions'], 'voice' | 'imagePicker' | 'webSearch'>>;
    },
  ): SessionConfig | null {
    const sess = this.findSession(sessionId);
    if (sess) sessionId = sess.sessionId;
    if (!sess) return null;

    if (patch.open === false || patch.paused === true || patch.driverId !== undefined ||
        patch.memberScope || patch.allowedMembers || patch.blockedMembers || patch.permissions ||
        patch.templateId !== undefined || patch.clearAllOverrides || patch.clearOverrideKeys?.length ||
        (patch.overrides && ['imageGenEnabled', 'videoGenEnabled', 'offloadCreativeToSubagent', 'participationMode',
          'dndEnabled', 'dndStart', 'dndEnd', 'voiceReply', 'imageReply'].some(k => k in patch.overrides!))) {
      this.invalidateSession(sessionId, '会话授权或绑定变更');
    }
    if (patch.remark !== undefined) sess.remark = patch.remark.trim() || undefined;
    if (patch.groupTag !== undefined) sess.groupTag = patch.groupTag.trim() || undefined;
    if (typeof patch.favorite === 'boolean') sess.favorite = patch.favorite;
    if (patch.driverId !== undefined) {
      const nextDriverId = patch.driverId ? patch.driverId.trim() : undefined;
      if (nextDriverId !== sess.driverId) {
        sess.driverId = nextDriverId && this.drivers.has(nextDriverId) ? nextDriverId : undefined;
        // 切换单会话宿主时清理旧绑定，避免把旧宿主 sessionId 错送给新宿主
          this.clearHostBinding(sessionId);
      }
    }
    if (typeof patch.open === 'boolean') {
      sess.open = patch.open;
      if (!patch.open) this.clearHostBinding(sessionId);
    }
    if (typeof patch.paused === 'boolean') sess.paused = patch.paused;
    if (patch.templateId !== undefined) sess.templateId = patch.templateId;
    if (patch.clearAllOverrides) {
      sess.overrides = {};
    }
    if (patch.overrides) {
      sess.overrides = { ...sess.overrides, ...patch.overrides };
    }
    if (patch.clearOverrideKeys) {
      for (const k of patch.clearOverrideKeys) {
        delete sess.overrides[k];
      }
    }
    if (patch.memberScope === 'all' || patch.memberScope === 'selected') sess.memberScope = patch.memberScope;
    if (patch.allowedMembers) {
      if (!patch.memberScope && patch.allowedMembers.length > 0) sess.memberScope = 'selected';
      sess.allowedMembers = Array.from(new Set(patch.allowedMembers.filter(Boolean)));
    }
    if (patch.botMembers) {
      sess.botMembers = Array.from(new Set(patch.botMembers.filter(Boolean)));
    }
    if (patch.blockedMembers) {
      sess.blockedMembers = Array.from(new Set(patch.blockedMembers.filter(Boolean)));
    }
    if (patch.permissions) {
      sess.permissions = {
        ...sess.permissions,
        ...patch.permissions,
        imageGen: 'owner-only',
        videoGen: 'owner-only',
      };
    }

    this.persistState();
    this.emit('state', this.getSnapshot());
    return sess;
  }

  approveGroupRequest(requestId: string, templateId: TemplateId = 'close-group'): boolean {
    const req = this.pendingApprovals.get(requestId);
    if (!req || req.status !== 'pending') return false;

    req.status = 'approved';
    const sessionId = channelKey(req.accountId, 'group', req.channelId);
    let sess = this.sessions.get(sessionId);
    if (!sess) {
      sess = {
        sessionId,
        accountId: req.accountId,
        channelType: 'group',
        channelId: req.channelId,
        name: req.groupName,
        open: true,
        paused: false,
        templateId,
        overrides: {},
        memberScope: 'all',
        allowedMembers: [],
        blockedMembers: [],
        botMembers: [],
        permissions: {
          voice: 'owner-only',
          imagePicker: 'owner-only',
          webSearch: 'allowed-members',
          imageGen: 'owner-only',
          videoGen: 'owner-only',
        },
      };
      this.sessions.set(sessionId, sess);
    } else {
      sess.open = true;
      sess.templateId = templateId;
    }

    this.pushStream({
      accountId: req.accountId,
      sessionId,
      direction: 'system',
      senderId: 'system',
      senderName: '桌面审批',
      text: `已同意开放「${req.groupName}」并套用模板「${SESSION_TEMPLATES[templateId].name}」`,
      tag: '群放行申请',
    });
    this.emit('state', this.getSnapshot());
    return true;
  }

  rejectGroupRequest(requestId: string): boolean {
    const req = this.pendingApprovals.get(requestId);
    if (!req || req.status !== 'pending') return false;
    req.status = 'rejected';
    this.emit('state', this.getSnapshot());
    return true;
  }

  /** 本机与 QQ 使用同一份任务状态。关联编号只用于缩小同一会话内的候选。 */
  async operateTask(sessionId: string, taskId: string, action: 'stop' | 'cancel' | 'edit' | 'resume', text = '') {
    const sess = this.findSession(sessionId);
    const acc = sess && this.accounts.get(sess.accountId);
    const task = this.taskManager.get(taskId);
    const fail = (detail: string) => ({ ok: false, detail });
    if (!task || !sess || !acc || task.sessionId !== sess.sessionId || task.accountId !== acc.accountId ||
        !this.isVerifiedOwner(acc, sess.channelType, sess.channelId, task.initiatorId)) return fail('未找到本人的原会话任务。');
    if (task.deliveryStatus !== 'pending' && task.deliveryStatus !== 'paused-ambiguous' &&
        !(task.deliveryStatus === 'cancelled' && action === 'cancel' && ['submitted', 'running'].includes(task.progress))) {
      return fail(this.describeDelivery(task));
    }
    const queued = this.queuedRequests.get(taskId);
    if (action === 'stop' || action === 'cancel') {
      const unstarted = task.progress === 'queued';
      this.taskManager.cancelTaskById(taskId, action === 'stop' ? '已停止投递' : '已停止投递并处理取消生成请求');
      if (unstarted) return { ok: true, detail: '已从队列移除，未派发。' };
      if (action === 'stop') return { ok: true, detail: '已停止投递，生成的作品保留在本机。' };
      if (task.origin === 'simulation' && task.progress === 'running') {
        task.progress = 'cancelled';
        this.taskManager.changed(task);
        return { ok: true, detail: '模拟生成已取消，不投递。' };
      }
      // 只能中断这个任务仍在运行的宿主回合。子代理离开原回合后不可误伤新一轮。
      const active = this.activeGeneration.get(taskId);
      const driver = active && this.drivers.get(active.driverId);
      let requested = false;
      if (active && this.deliveryAllowed(active) && driver?.capabilities.supportsNativeCancel && driver.cancelSessionTurn) {
        active.stopped = true;
        try { requested = await driver.cancelSessionTurn(sess.sessionId); } catch { /* 未收到中断确认 */ }
      }
      if (requested) task.progress = 'cancel-requested';
      task.cancelGenerationDetail = requested
        ? '已请求中断原宿主回合，工坊是否停止尚未确认。'
        : '没有可核实的生成端取消通道，作品可能继续生成。';
      this.taskManager.changed(task);
      return { ok: true, detail: '已停止投递。' + task.cancelGenerationDetail };
    }
    const context = this.deliveryContexts.get(task.taskId);
    if (!this.globalEnabled || acc.paused || !sess.open || sess.paused || !memberAllowed(sess, task.initiatorId, true) ||
        (task.origin === 'delegated' && !queued && (!context || !this.deliveryAllowed(context, true)))) {
      return fail('原许可已失效，不执行操作。');
    }
    if (action === 'edit') {
      const next = text.trim();
      if (task.progress !== 'queued' || (!queued && task.origin !== 'simulation')) return fail('已提交的请求无法修改。');
      if (!next || next.length > 2000 || !detectCreativeDelegationIntent(next) ||
          videoRequest.test(next) !== (task.type === 'video-gen') || stopPosting.test(next) || cancelGeneration.test(next)) {
        return fail('请填写同一作品类型的完整创作请求。');
      }
      if (queued) queued.event.text = next;
      else task.prompt = next;
      this.taskManager.changed(task);
      return { ok: true, detail: '已修改尚未派发的请求，原引用和投递目标保持不变。' };
    }
    if (action !== 'resume' || !this.taskManager.resume(task)) return fail('仅可恢复等待选择的候选。');
    queued?.resume?.();
    return { ok: true, detail: '已选择继续，发送时还会复核原许可，不自动补发。' };
  }

  private describeDelivery(t: CreativeTask) {
    switch (t.deliveryStatus) {
      case 'accepted': return 'QQ 接口已经接受这条消息，未执行撤回。';
      case 'failed': return '这条消息发送失败，没有重发。';
      case 'sending': return '已交给接入端，正在等待回执。';
      case 'unknown': return '发送结果未确定，不会自动重发。';
      case 'paused-ambiguous': return '暂停等待选择';
      case 'cancelled': return '已停止投递。';
      case 'simulated': return '模拟已完成。';
      case 'pending': return '待投递';
    }
  }

  private async taskCommand(acc: AccountConfig, sess: SessionConfig, event: IncomingMessageEvent) {
    const [cmd, ref, ...parts] = event.text.trim().split(/\s+/);
    const tasks = this.taskManager.listTasks().filter(t => t.accountId === acc.accountId && t.sessionId === sess.sessionId &&
      t.initiatorId === event.senderId && (!event.quotedMessage || event.quotedMessage.messageId === t.replyToEventId));
    if (cmd === '/tasks') {
      const progress = { queued: '排队中', submitted: '已交宿主', running: '生成中', completed: '已完成',
        failed: '未生成', cancelled: '已取消', 'cancel-requested': '请求中断，待核实' };
      return tasks.slice(0, 10).map(t => t.taskId.slice(-8) + ' ' + (t.type === 'video-gen' ? '视频' : '图片') +
        ' · ' + progress[t.progress] + ' · ' + this.describeDelivery(t)).join('\n') || '本会话暂无本人的创作任务。';
    }
    const selected = tasks.filter(t => ref && (t.taskId === ref || t.taskId.slice(-8) === ref));
    if (selected.length !== 1) return '请用 /tasks 查询，再指定原会话内唯一的作品编号。';
    const action = cmd === '/cancel' ? 'cancel' : cmd === '/edit' ? 'edit' : cmd === '/resume' ? 'resume' : 'stop';
    return (await this.operateTask(sess.sessionId, selected[0].taskId, action, parts.join(' '))).detail;
  }

  private async stopDelivery(acc: AccountConfig, sess: SessionConfig, event: IncomingMessageEvent): Promise<string> {
    const sessionId = sess.sessionId;
    const result = this.taskManager.stopByOwnerInSession({
      accountId: acc.accountId, sessionId, initiatorId: event.senderId,
      quoteEventId: event.quotedMessage?.messageId,
      typeHint: /视频/.test(event.text) ? 'video-gen' : /图|画/.test(event.text) ? 'image-gen' : undefined,
    });
    if (result.outcome === 'cancelled-one') {
      const task = result.affected[0];
      if (task.progress === 'cancelled') return '已拦下未派发的创作请求。';
      if (cancelGeneration.test(event.text)) return (await this.operateTask(sessionId, task.taskId, 'cancel')).detail;
      return '已停止这件作品的投递，生成的作品保留在本机。';
    }
    if (result.outcome === 'paused-multiple') return '已暂停 ' + result.affected.length +
      ' 件候选。请引用具体请求，或用 /tasks 查询后指定作品。其他候选需明确恢复。';
    if (result.outcome === 'handed-off') return this.describeDelivery(result.affected[0]);
    if (event.quotedMessage) return '没有找到这条引用对应的待发作品。';
    const active = [...this.deliveryContexts.values()].find(c => c.sessionId === sessionId && !c.task);
    if (!active || active.initiatorId !== event.senderId) return '没有找到本人的待投递任务。';
    active.stopped = true;
    const driver = this.drivers.get(sess.driverId || acc.driverId);
    const cancelled = await driver?.cancelSessionTurn?.(sessionId);
    return cancelled ? '已向宿主发送中断信号。' : '已停止本轮未交出的回复。';
  }

  cancelTask(taskId: string): CreativeTask | null {
    const res = this.taskManager.cancelTaskById(taskId);
    this.emit('state', this.getSnapshot());
    return res;
  }

  // ==================== 自定义表情包管理 ====================

  updateSticker(id: string, patch: Partial<Pick<StickerItem, 'name' | 'emotion' | 'tags'>>): StickerItem | null {
    const found = this.stickers.find((s) => s.id === id);
    if (!found) return null;
    if (patch.name) found.name = patch.name;
    if (patch.emotion) found.emotion = patch.emotion;
    if (patch.tags) found.tags = patch.tags;
    this.emit('state', this.getSnapshot());
    return found;
  }

  // ==================== 核心消息处理管线 ====================

  async ingestMessage(event: IncomingMessageEvent): Promise<{ accepted: boolean; tag: StreamDecisionTag; detail: string }> {
    const acc = this.accounts.get(event.accountId);
    if (event.adapterKind === 'sandbox' && acc?.adapterKind !== 'sandbox')
      return { accepted: false, tag: '未开放跳过', detail: '预演消息不能进入真实账号' };
    if (!acc) return { accepted: false, tag: '未开放跳过', detail: '未知机器人账号' };

    const sessionId = channelKey(acc.accountId, event.channelType, event.channelId);

    // 0. 过滤离线补推与回声去重
    if (event.isBackfill || event.senderId === acc.botSelfId) {
      return { accepted: false, tag: '未开放跳过', detail: '已忽略离线补推或机器人自身回声' };
    }
    const dedupKey = sessionId + ":" + event.eventId;
    const prevSeen = this.seenEvents.get(dedupKey);
    if (prevSeen && Date.now() - prevSeen < 86_400_000) {
      return { accepted: false, tag: '未开放跳过', detail: '24 小时内重复事件已去重' };
    }
    this.seenEvents.set(dedupKey, Date.now());
    if (!this.persistDedupeReceipts()) {
      this.seenEvents.delete(dedupKey);
      return { accepted: false, tag: '未开放跳过', detail: '无法登记入站消息，已停止处理' };
    }
    if (this.isWithdrawn(sessionId, event.eventId)) {
      return { accepted: false, tag: '未开放跳过', detail: '消息已被撤回' };
    }
    if (event.quotedMessage) {
      const q = event.quotedMessage;
      const previous = this.recentGroupContext.get(sessionId)?.find(m => m.eventId === q.messageId);
      const verified = q.channelId === event.channelId && q.senderId && q.messageId &&
        (!q.accountId || q.accountId === acc.accountId) && (!q.channelType || q.channelType === event.channelType) &&
        !this.isWithdrawn(sessionId, q.messageId) && (!previous || previous.senderId === q.senderId) &&
        (acc.adapterKind === 'sandbox' || !!previous || (q.accountId === acc.accountId && q.channelType === event.channelType));
      event = { ...event, quoteRequested: true, repliesToBot: !!verified && q.senderId === acc.botSelfId,
        quotedMessage: verified ? { ...q, text: previous?.text ?? q.text, senderName: previous?.senderName ?? q.senderName } : undefined };
    }

    // 1. 全局总开关（急停）拦截
    if (!this.globalEnabled || acc.paused) {
      const reason = !this.globalEnabled ? '全局总开关已关闭（急停）' : '该账号已暂停';
      this.pushStream({
        accountId: acc.accountId,
        sessionId,
        direction: 'in',
        senderId: event.senderId,
        senderName: event.senderName,
        text: event.text,
        tag: '已急停拦截',
        detail: reason,
      });
      this.pushDiagnostic({
        accountId: acc.accountId,
        sessionId,
        stage: 'gate',
        outcome: 'blocked',
        reasonCode: 'EMERGENCY_STOP',
        summary: reason,
      });
      return { accepted: false, tag: '已急停拦截', detail: reason };
    }

    // 2. 私聊一次性绑定码核验（5 分钟有效）
    if (event.channelType === 'private') {
      const trimmed = event.text.trim();
      const challenge = this.bindChallenges.get(trimmed);
      if (challenge && challenge.accountId === acc.accountId && !challenge.used && challenge.expiresAt > Date.now()) {
        challenge.used = true;
        if (acc.ownerBindings.private !== event.senderId) this.invalidateAccount(acc.accountId, '本人绑定变更');
        acc.ownerBindings.private = event.senderId;
        this.pushStream({
          accountId: acc.accountId,
          sessionId,
          direction: 'in',
          senderId: event.senderId,
          senderName: event.senderName,
          text: trimmed,
          tag: '本人绑定核验',
          detail: `绑定码核验通过，已将 ${event.senderId} 设为本账号私聊本人`,
        });
        await this.deliverOutbound(acc, sessionId, event.channelType, event.channelId, `身份核验成功！已将你绑定为「${acc.botDisplayName}」的本人账号。`, '本人绑定核验', undefined, { replyToEventId: event.eventId });
        this.emit('state', this.getSnapshot());
        return { accepted: true, tag: '本人绑定核验', detail: '本人身份绑定成功' };
      }
    }

    // 获取或初始化会话记录
    let sess = this.sessions.get(sessionId);
    if (!sess) {
      sess = {
        sessionId,
        accountId: acc.accountId,
        channelType: event.channelType,
        channelId: event.channelId,
        name: event.channelName || sessionId,
        open: false,
        paused: false,
        templateId: null,
        overrides: {},
        memberScope: 'all',
        allowedMembers: [],
        blockedMembers: [],
        botMembers: [],
        permissions: {
          voice: 'owner-only',
          imagePicker: 'owner-only',
          webSearch: 'owner-only',
          imageGen: 'owner-only',
          videoGen: 'owner-only',
        },
      };
      this.sessions.set(sessionId, sess);
    }

    const isOwner = this.isVerifiedOwner(acc, event.channelType, event.channelId, event.senderId);

    if (event.quotedMessage && event.quotedMessage.senderId !== acc.botSelfId &&
        !memberAllowed(sess, event.quotedMessage.senderId, this.isVerifiedOwner(acc, sess.channelType, sess.channelId, event.quotedMessage.senderId))) {
      event = { ...event, quotedMessage: undefined, repliesToBot: false };
    }
    if (event.mentionsOtherUser && !event.mentionsBot && !event.repliesToBot) {
      return this.skipWithReason(acc, sessionId, event, '未点名跳过', 'ADDRESSED_PEER', '明确点名了其他成员或机器人');
    }
    const emptyReference = event.quotedMessage && detectCreativeDelegationIntent(event.text) &&
      !(this.recentGroupContext.get(sessionId)?.find(m => m.eventId === event.quotedMessage?.messageId)?.originalText ?? event.quotedMessage.text).trim();
    if (event.quoteRequested && (!event.quotedMessage || emptyReference) && (detectCreativeDelegationIntent(event.text) ||
        stopPosting.test(event.text) || cancelGeneration.test(event.text) || /^\/(?:stop|中断|cancel|edit|resume)\b/i.test(event.text))) {
      const detail = '未核实原会话引用，请在这里重新发送原文或指定任务编号。';
      if (sess.open && !sess.paused && memberAllowed(sess, event.senderId, isOwner))
        await this.deliverOutbound(acc, sessionId, event.channelType, event.channelId, detail, '未点名跳过', undefined, { replyToEventId: event.eventId });
      return { accepted: false, tag: '未点名跳过', detail };
    }

    // 2.5 仅限已核实本人可用的斜杠命令（/new /status /stop /bind /close /isbot /notbot /help）
    // 严格校验 isOwner === true，非本人发送斜杠命令直接拦截不生效
    const cmdText = event.text.trim();
    if (/^\/(new|新会话|status|状态|stop|中断|bind|close|isbot|notbot|help|命令)(\s|$)/i.test(cmdText)) {
      const cmdRes = await this.handleSlashCommand(acc, sess, event, isOwner, cmdText);
      if (cmdRes) return cmdRes;
    }

    // 3. 群内快捷申请放行（仅已核实本人 + @机器人 + 指令，走桌面审批不直接开放）
    if (event.channelType === 'group' && isOwner && event.mentionsBot && /申请开放本群|将此群添加至白名单/.test(event.text)) {
      if (sess.open) {
        await this.deliverOutbound(acc, sessionId, 'group', event.channelId, '这个群已经处于开放状态啦，无需重复申请。', '群放行申请', undefined, { replyToEventId: event.eventId });
        return { accepted: true, tag: '群放行申请', detail: '该群已开放' };
      }
      const req: PendingGroupApproval = {
        requestId: `apr_${crypto.randomBytes(3).toString('hex')}`,
        accountId: acc.accountId,
        channelId: event.channelId,
        groupName: sess.name,
        requestedBy: event.senderName,
        requestedAt: Date.now(),
        status: 'pending',
      };
      this.pendingApprovals.set(req.requestId, req);
      this.pushStream({
        accountId: acc.accountId,
        sessionId,
        direction: 'in',
        senderId: event.senderId,
        senderName: event.senderName,
        text: event.text,
        tag: '群放行申请',
        detail: '已生成桌面待批复卡片（不绕过桌面审批）',
      });
      await this.deliverOutbound(
        acc,
        sessionId,
        'group',
        event.channelId,
        '已收到你的开放申请，请在电脑端「QQ桥接 → 概览/会话」点击同意并选择模板。',
        '群放行申请', undefined, { replyToEventId: event.eventId },
      );
      this.emit('state', this.getSnapshot());
      return { accepted: true, tag: '群放行申请', detail: '已发送至桌面审批' };
    }

    const effectiveDriverId = sess.driverId || acc.driverId;
    const driver = this.drivers.get(effectiveDriverId) ?? this.drivers.get(acc.driverId)!;
    const resolved = resolveSessionPreferences(acc, sess, driver.capabilities);
    const mayRespond = sess.open && !sess.paused && memberAllowed(sess, event.senderId, isOwner) &&
      resolved.participationMode.effectiveValue !== 'silent' &&
      !(resolved.dndEnabled.effectiveValue && this.isInDndWindow(resolved.dndStart.effectiveValue, resolved.dndEnd.effectiveValue));

    // 4. 本人叫停投递与在途生成（最高优先级，优先于合并、限频、静默与免打扰）
    if (/^\/(?:tasks|edit|cancel|resume|hold)(?:\s|$)/.test(event.text.trim())) {
      if (!isOwner || !sess.open || sess.paused || !memberAllowed(sess, event.senderId, true)) {
        return this.skipWithReason(acc, sessionId, event, '非本人命令拦截', 'TASK_NOT_OWNER', '仅限原会话已核实本人');
      }
      if (!mayRespond && !/^\/(?:cancel|hold)(?:\s|$)/.test(event.text.trim()))
        return this.skipWithReason(acc, sessionId, event, '免打扰拦截', 'TASK_SILENT', '静默期间只处理叫停');
      const detail = await this.taskCommand(acc, sess, event);
      if (mayRespond) await this.deliverOutbound(acc, sessionId, event.channelType, event.channelId, detail, '本人命令执行', undefined, { replyToEventId: event.eventId });
      return { accepted: true, tag: '本人命令执行', detail };
    }
    if (isOwner && (stopPosting.test(event.text) || cancelGeneration.test(event.text))) {
      const replyMsg = await this.stopDelivery(acc, sess, event);
      this.pushStream({ accountId: acc.accountId, sessionId, direction: 'in', senderId: event.senderId,
        senderName: event.senderName, text: event.text, tag: '本人叫停投递', detail: replyMsg });
      if (mayRespond) {
        await this.deliverOutbound(acc, sessionId, event.channelType, event.channelId, replyMsg, '本人叫停投递', undefined, { replyToEventId: event.eventId });
      }
      return { accepted: true, tag: '本人叫停投递', detail: replyMsg };
    }

    // 5. 会话开放、屏蔽名单与仅选定成员（白名单）检查
    if (!sess.open || sess.paused || !memberAllowed(sess, event.senderId, isOwner)) {
      const detail = !sess.open
        ? '会话未开放'
        : sess.paused
          ? '会话已暂停'
          : sess.blockedMembers.includes(event.senderId)
            ? '发言人在屏蔽名单中'
            : '本群已开启「仅选定成员」，发言人不在允许名单中';
      this.pushStream({
        accountId: acc.accountId,
        sessionId,
        direction: 'in',
        senderId: event.senderId,
        senderName: event.senderName,
        text: event.text,
        tag: '未开放跳过',
        detail,
      });
      this.pushDiagnostic({
        accountId: acc.accountId,
        sessionId,
        stage: 'gate',
        outcome: 'skipped',
        reasonCode: 'SESSION_CLOSED_OR_BLOCKED',
        summary: detail,
      });
      return { accepted: false, tag: '未开放跳过', detail };
    }

    if (event.mediaType === 'image' && (event.mediaUrl || event.mediaFile)) {
      const list = this.recentSessionImages.get(sessionId) ?? [];
      list.push({ eventId: event.eventId, url: event.mediaUrl, file: event.mediaFile, timestamp: event.timestamp });
      if (list.length > 10) list.shift();
      this.recentSessionImages.set(sessionId, list);
    }
    // 5b. 将开放群聊里的公开消息（含语音转写与图片描述）收入本群近期短期上下文，避免 Agent 听不到刚才群友的话或语音
    // 严格过滤机器人/Agent 自己发出的消息，避免在上下文里复读「你(刚才说)」
    if (event.channelType === 'group' && event.senderId !== acc.botSelfId) {
      const ctxText = [event.text, event.mediaDescription].filter(Boolean).join(' ').trim();
      if (ctxText) {
        const who = isOwner ? acc.ownerDisplayName?.trim() || '用户本人' : event.senderName;
        this.recordGroupContext(sessionId, {
          eventId: event.eventId,
          senderId: event.senderId,
          topic: topicKey(event.text, resolved),
          originalText: event.text,
          quoted: Boolean(event.quoteRequested || event.quotedMessage || detectCreativeDelegationIntent(event.text)),
          senderName: who,
          text: ctxText,
          timestamp: event.timestamp,
          isBot: !!event.senderIsBotHint || sess.botMembers.includes(event.senderId),
        });
      }
    }

    // 6. 静默模式与免打扰检查
    if (resolved.participationMode.effectiveValue === 'silent') {
      return this.skipWithReason(acc, sessionId, event, '未点名跳过', 'SILENT_MODE', '会话处于完全静默模式');
    }
    if (resolved.dndEnabled.effectiveValue && this.isInDndWindow(resolved.dndStart.effectiveValue, resolved.dndEnd.effectiveValue)) {
      return this.skipWithReason(acc, sessionId, event, '免打扰拦截', 'DND_ACTIVE', `当前处于免打扰时段（${resolved.dndStart.effectiveValue}-${resolved.dndEnd.effectiveValue}，时区 ${this.timezone}）`);
    }

    // 7. 机器人账号标记（is_bot）降权，防止机器人互刷
    const isMarkedBot = Boolean(event.senderIsBotHint || sess.botMembers.includes(event.senderId));
    if (isMarkedBot && !event.mentionsBot && !event.repliesToBot) {
      return this.skipWithReason(
        acc,
        sessionId,
        event,
        '机器人降权',
        'BOT_SPEAKER_DOWNWEIGHTED',
        `发言人 ${event.senderName}(${event.senderId}) 标记为机器人，非直接 @ 已降权跳过`,
      );
    }

    if (event.channelType === 'group' && event.mentionsBot && !event.text.trim() && !event.mediaType) {
      const waitSec = resolved.emptyAtWaitSec.effectiveValue;
      if (waitSec > 0) {
        this.emptyAtWindows.set(`${sessionId}::${event.senderId}`, Date.now() + waitSec * 1000);
        return this.skipWithReason(
          acc,
          sessionId,
          event,
          '等待连发',
          'EMPTY_AT_WAITING',
          `收到空 @，将在 ${waitSec} 秒内等待同一人补发下一句`,
        );
      }
    }

    const standalone = !!event.quoteRequested || detectCreativeDelegationIntent(event.text);
    const topic = topicKey(event.text, resolved);
    // 一旦换人、换话题或出现独立引用，上一批普通短句立即封口。
    for (const [key, prior] of this.mergeBuffers) {
      if (prior.sessionId !== sessionId || (!standalone && prior.senderId === event.senderId &&
          topicKey(prior.events[0].text, resolved) === topic)) continue;
      if (prior.timer) clearTimeout(prior.timer);
      this.mergeBuffers.delete(key);
      void this.executeTurn(acc, sess, driver, resolved, prior.events,
        this.isVerifiedOwner(acc, sess.channelType, sess.channelId, prior.senderId), prior.isNatural);
    }
    const triggerCheck = this.checkTrigger(event, acc, sess, resolved, isOwner);
    let triggeredByNatural = false;
    let naturalTopicHit = false;
    let naturalInHotWindow = false;
    let naturalReason = '';
    if (triggerCheck.triggered) {
      // 被明确点名/回复时：重置冷场退避计数，并取消尚未发出的自然插话防抖避免重复
      const eng = this.naturalEngagement.get(sessionId);
      if (eng) eng.unansweredStreak = 0;
      const pendingWave = this.naturalDebounceWaves.get(sessionId);
      if (pendingWave) {
        clearTimeout(pendingWave.timer);
        this.naturalDebounceWaves.delete(sessionId);
      }
    } else {
      const hasNaturalContent = Boolean(event.text.trim() || event.mediaDescription?.trim());
      if (
        event.channelType === 'group' &&
        resolved.participationMode.effectiveValue === 'natural' &&
        hasNaturalContent &&
        !isMarkedBot
      ) {
        // 若当前本群已在自然参与静音防抖中，把新来的一句并入同一波，并顺延防抖等待（上限 15 秒）
        const activeWave = this.naturalDebounceWaves.get(sessionId);
        if (activeWave && (standalone || topicKey(activeWave.events[0].text, resolved) !== topic)) {
          clearTimeout(activeWave.timer);
          this.naturalDebounceWaves.delete(sessionId);
        } else if (activeWave && !(resolved.naturalAvoidPeerChat.effectiveValue && (event.mentionsOtherUser || event.repliesToOtherUser))) {
          activeWave.events.push(event);
          activeWave.isOwner = activeWave.isOwner && isOwner;
          clearTimeout(activeWave.timer);
          const debounceMs = Math.round(resolved.naturalDebounceSec.effectiveValue * 1000 * this.pacingTimeScale);
          const maxRemain = Math.max(200, Math.round(15_000 * this.pacingTimeScale) - (Date.now() - activeWave.firstAt));
          const nextWait = Math.min(debounceMs, maxRemain);
          activeWave.timer = setTimeout(() => {
            const ready = this.naturalDebounceWaves.get(sessionId);
            if (!ready) return;
            this.naturalDebounceWaves.delete(sessionId);
            void this.executeTurn(acc, sess, driver, resolved, ready.events, ready.isOwner, true);
          }, nextWait);
          return { accepted: true, tag: '等待连发', detail: `自然参与防抖合并中（已收 ${activeWave.events.length} 条，等群聊停顿后再插话）` };
        }

        const nat = this.collectAndMaybeTriggerNatural(sess, resolved, event);
        if (!nat.triggered) {
          return this.skipWithReason(
            acc,
            sessionId,
            event,
            '未点名跳过',
            nat.avoidedPeer ? 'NATURAL_AVOID_PEER_CHAT' : 'NATURAL_BUFFERED',
            nat.reason,
          );
        }
        triggeredByNatural = true;
        naturalTopicHit = Boolean(nat.isTopicHit);
        naturalInHotWindow = Boolean(nat.inHotWindow);
        naturalReason = nat.reason;
      } else {
        return this.skipWithReason(acc, sessionId, event, '未点名跳过', 'NOT_TRIGGERED', triggerCheck.reason);
      }
    }

    // 9. 限频检查
    const rateLimit = resolved.rateLimitPerMinute.effectiveValue;
    if (rateLimit > 0) {
      const now = Date.now();
      const bucketKey = `${sessionId}:${event.senderId}`;
      const hits = (this.rateBuckets.get(bucketKey) ?? []).filter((t) => now - t < 60_000);
      if (hits.length >= rateLimit) {
        return this.skipWithReason(
          acc,
          sessionId,
          event,
          '限频拦截',
          'RATE_LIMITED',
          `已达每分钟 ${rateLimit} 轮上限`,
        );
      }
      hits.push(now);
      this.rateBuckets.set(bucketKey, hits);
    }

    // 9a. 收到戳一戳且开启自动回戳时，顺手回戳一次
    if (event.isPoke && resolved.pokeBack.effectiveValue) {
      const liveAdapter = this.liveAdapters.get(acc.accountId);
      if (liveAdapter?.isConnected()) {
        void liveAdapter.sendMessage({
          accountId: acc.accountId,
          channelType: event.channelType,
          channelId: event.channelId,
          text: '',
          pokeTargetUserId: event.senderId,
        });
      }
    }

    // 9b. 收到触发消息时立刻贴一个 QQ 表情确认收到（轻量化自然插话默认不贴「收到」避免客服味；话题词命中与点名照常贴）
    const suppressReactionForAmbient =
      triggeredByNatural && resolved.naturalLightStyle.effectiveValue && !naturalTopicHit;
    if (resolved.reactionOnMention.effectiveValue && !event.isPoke && !suppressReactionForAmbient) {
      const liveAdapter = this.liveAdapters.get(acc.accountId);
      if (liveAdapter?.isConnected() && liveAdapter.reactEmoji) {
        void liveAdapter.reactEmoji(event.eventId, resolved.reactionEmojiId.effectiveValue || '128064');
      }
    }

    // 9c. 自然参与静音防抖（等大家聊完一小波停顿 4~6 秒后再统一看完整语境插话）
    if (!standalone && triggeredByNatural && !naturalInHotWindow && resolved.naturalDebounceSec.effectiveValue > 0) {
      const debounceMs = Math.round(resolved.naturalDebounceSec.effectiveValue * 1000 * this.pacingTimeScale);
      if (debounceMs > 0) {
        const wave = {
          firstAt: Date.now(),
          events: [event],
          isOwner,
          timer: setTimeout(() => {
            const ready = this.naturalDebounceWaves.get(sessionId);
            if (!ready) return;
            this.naturalDebounceWaves.delete(sessionId);
            void this.executeTurn(acc, sess, driver, resolved, ready.events, ready.isOwner, true);
          }, debounceMs),
        };
        this.naturalDebounceWaves.set(sessionId, wave);
        const mediaBadge = event.mediaType === 'voice' ? '🎤 语音' : event.mediaType === 'image' ? '🖼️ 图片' : undefined;
        this.pushStream({
          accountId: acc.accountId,
          sessionId,
          direction: 'in',
          senderId: event.senderId,
          senderName: event.senderName,
          text: event.text || event.mediaDescription || '（媒体消息）',
          tag: '等待连发',
          detail: `${naturalReason} · 防抖等待 ${resolved.naturalDebounceSec.effectiveValue} 秒看完整小波`,
          mediaBadge,
        });
        return { accepted: true, tag: '等待连发', detail: `自然参与防抖 ${resolved.naturalDebounceSec.effectiveValue} 秒` };
      }
    }

    // 10. 自适应语速与连发合并
    this.pacing.recordMessage(sessionId, event.senderId, event.timestamp);
    const bufKey = `${sessionId}::${event.senderId}`;
    let buffer = this.mergeBuffers.get(bufKey);
    if (!buffer) {
      buffer = {
        sessionId,
        senderId: event.senderId,
        firstTimestamp: event.timestamp,
        isNatural: triggeredByNatural,
        events: [],
        timer: null,
      };
      this.mergeBuffers.set(bufKey, buffer);
    }
    buffer.events.push(event);
    if (buffer.timer) clearTimeout(buffer.timer);

    const pacingDecision = this.pacing.computeWait({
      sessionId,
      event,
      waitMode: standalone ? 'immediate' : resolved.waitMode.effectiveValue,
      baseWaitSec: resolved.baseWaitSec.effectiveValue,
      incompleteExtraWaitSec: resolved.incompleteExtraWaitSec.effectiveValue,
      maxMergeWaitSec: resolved.maxMergeWaitSec.effectiveValue,
      firstMessageTimestamp: buffer.firstTimestamp,
      scaleForDemo: this.pacingTimeScale,
    });

    const mediaBadge = event.mediaType === 'voice' ? '🎤 语音' : event.mediaType === 'image' ? '🖼️ 图片' : undefined;
    this.pushStream({
      accountId: acc.accountId,
      sessionId,
      direction: 'in',
      senderId: event.senderId,
      senderName: event.senderName,
      text: event.text || event.mediaDescription || (event.isPoke ? '（戳了戳机器人）' : '（媒体消息）'),
      tag: pacingDecision.waitMs > 0 ? '等待连发' : '已接话',
      detail: `${triggeredByNatural ? '自然参与插话' : triggerCheck.reason} · ${pacingDecision.reason}`,
      mediaBadge,
    });

    if (pacingDecision.waitMs <= 0) {
      this.mergeBuffers.delete(bufKey);
      await this.executeTurn(acc, sess, driver, resolved, buffer.events, isOwner, triggeredByNatural);
    } else {
      buffer.timer = setTimeout(() => {
        const ready = this.mergeBuffers.get(bufKey);
        if (!ready) return;
        this.mergeBuffers.delete(bufKey);
        void this.executeTurn(acc, sess, driver, resolved, ready.events, isOwner, triggeredByNatural);
      }, pacingDecision.waitMs);
    }

    return { accepted: true, tag: pacingDecision.waitMs > 0 ? '等待连发' : '已接话', detail: pacingDecision.reason };
  }

  private enqueueSessionTurn(sessionId: string, job: () => Promise<void>): Promise<void> {
    const prev = this.sessionTurnQueues.get(sessionId) ?? Promise.resolve();
    const next = prev
      .catch(() => {})
      .then(job)
      .finally(() => {
        if (this.sessionTurnQueues.get(sessionId) === next) {
          this.sessionTurnQueues.delete(sessionId);
        }
      });
    this.sessionTurnQueues.set(sessionId, next);
    return next;
  }

  private async executeTurn(
    acc: AccountConfig,
    sess: SessionConfig,
    driver: HostDriver,
    resolved: ResolvedSessionPreferences,
    events: IncomingMessageEvent[],
    isOwner: boolean,
    isNaturalChimeIn = false,
  ): Promise<void> {
    const revision = this.sessionRevision.get(sess.sessionId) ?? 0;
    const original = events[0];
    const video = videoRequest.test(original.text);
    const eligible = events.length === 1 && isOwner && !isNaturalChimeIn &&
      detectCreativeDelegationIntent(original.text) && resolved.offloadCreativeToSubagent.effectiveValue &&
      (video ? resolved.videoGenEnabled.effectiveValue : resolved.imageGenEnabled.effectiveValue) &&
      acc.adapterKind !== 'sandbox' && (driver === this.dshConnectorDriver || driver === this.codexRealDriver);
    const task = eligible ? this.taskManager.registerDelegated({
      accountId: acc.accountId, sessionId: sess.sessionId, channelType: sess.channelType, channelId: sess.channelId,
      initiatorId: original.senderId, type: video ? 'video-gen' : 'image-gen', replyToEventId: original.eventId,
      quoteEventId: original.quotedMessage?.messageId, sourceEventIds: original.quotedMessage ?
        [original.eventId, original.quotedMessage.messageId] : [original.eventId],
    }) : undefined;
    if (task) this.queuedRequests.set(task.taskId, { event: original });
    const dispatch = (): Promise<void> => this.enqueueSessionTurn(sess.sessionId, async () => {
      if (task && task.deliveryStatus !== 'pending') {
        const pending = this.queuedRequests.get(task.taskId);
        if (pending && task.deliveryStatus === 'paused-ambiguous') pending.resume = () => void dispatch();
        return;
      }
      if ((this.sessionRevision.get(sess.sessionId) ?? 0) !== revision) return;
      const valid = events.filter(e => !this.isWithdrawn(sess.sessionId, e.eventId) &&
        !(e.quotedMessage && this.isWithdrawn(sess.sessionId, e.quotedMessage.messageId)));
      if (!valid.length) return;
      const owner = isOwner && valid.every(e => e.senderId === valid[0].senderId &&
        this.isVerifiedOwner(acc, sess.channelType, sess.channelId, e.senderId));
      if (task && !owner) return;
      await this.runSessionTurnSerialized(acc, sess, driver, resolved, valid, owner, isNaturalChimeIn, task);
    }).finally(() => {
      if (!task || task.progress !== 'queued') return;
      const pending = this.queuedRequests.get(task.taskId);
      if (pending && task.deliveryStatus === 'paused-ambiguous') pending.resume = () => void dispatch();
      else this.taskManager.cancelTaskById(task.taskId, '派发前核验未通过');
    });
    return dispatch();
  }

  private async runSessionTurnSerialized(
    acc: AccountConfig,
    sess: SessionConfig,
    driver: HostDriver,
    resolved: ResolvedSessionPreferences,
    events: IncomingMessageEvent[],
    isOwner: boolean,
    isNaturalChimeIn = false,
    task?: CreativeTask,
  ): Promise<void> {
    if (!this.globalEnabled || acc.paused || !sess.open || sess.paused) return;

    const lastEvent = events[events.length - 1];
    const startMs = Date.now();
    const sessionKey = sess.sessionId;
    const existingBinding = this.hostBindings.get(sess.sessionId);
    if (existingBinding?.hostSessionId && driver.setBoundSessionId && !driver.getBoundSessionId?.(sessionKey)) {
      driver.setBoundSessionId(sessionKey, existingBinding.hostSessionId);
    }
    const revision = this.sessionRevision.get(sessionKey) ?? 0;
    const { hostSessionId } = await driver.ensureSession(
      sessionKey,
      acc.soulId,
      acc.workspaceDir || undefined,
      acc.workspaceId || undefined,
      `QQ · ${sess.name}`,
    );
    if (task && task.deliveryStatus !== 'pending') return;
    if (this.isHostBoundElsewhere(sessionKey, driver.id, hostSessionId)) {
      driver.setBoundSessionId?.(sessionKey, null);
      this.pushDiagnostic({ accountId: acc.accountId, sessionId: sessionKey, stage: 'host', outcome: 'blocked',
        reasonCode: 'HOST_SESSION_CONFLICT', summary: '宿主会话已被其他账号或通道占用，未发送上下文' });
      return;
    }
    const deliveryId = 'turn_' + crypto.randomUUID();
    const ctx: DeliveryContext = {
      outputDir: path.join(this.outputRoot, deliveryId),
      sessionId: sessionKey, revision, driverId: driver.id, hostSessionId, botSelfId: acc.botSelfId,
      isOwner, initiatorId: lastEvent.senderId, replyToEventId: lastEvent.eventId,
      sourceEventIds: events.flatMap(e => e.quotedMessage ? [e.eventId, e.quotedMessage.messageId] : [e.eventId]),
    };
    if (!this.deliveryAllowed(ctx)) return;

    // 在交给宿主前占用绑定，防止另一账号的并发首轮拿到同一个远端会话。
    if (hostSessionId && !existingBinding?.hostSessionId) {
      this.hostBindings.set(sessionKey, { sessionId: sessionKey, accountId: acc.accountId,
        driverId: driver.id, hostSessionId, isolated: true, boundAt: Date.now(),
        lastTurnAt: null, turnCount: 0, status: 'bound' });
      this.persistState();
    }

    // 附件透传与大小校验（单文件上限 16 MiB）：即使未开启自动转写，也绝不把语音/图片消息变成空字符串丢给宿主
    const maxMediaMb = 16;
    const maxMediaBytes = maxMediaMb * 1024 * 1024;
    const multimodalImages: Array<{ localPath?: string; url?: string; mimeType?: string }> = [];
    const normalizedMessages = events.map((ev) => {
      let transcriptOrCaption: string | undefined;
      const oversized = typeof ev.mediaSizeBytes === 'number' && ev.mediaSizeBytes > maxMediaBytes;
      if (ev.mediaType === 'voice') {
        transcriptOrCaption = oversized
          ? `[收到QQ语音条，但超过 ${maxMediaMb}MiB 上限已跳过]`
          : ev.mediaDescription || '[发来一条QQ语音条]';
      } else if (ev.mediaType === 'image') {
        transcriptOrCaption = oversized
          ? `[收到QQ图片，但超过 ${maxMediaMb}MiB 上限已跳过]`
          : ev.mediaDescription || '[发来一张QQ图片]';
        if (!oversized && resolved.visionAutoUnderstand.effectiveValue && (ev.mediaLocalPath || ev.mediaUrl)) {
          multimodalImages.push({
            localPath: ev.mediaLocalPath,
            url: ev.mediaUrl,
            mimeType: ev.mediaMimeType,
          });
        }
      }
      const combinedText = [ev.text, transcriptOrCaption].filter(Boolean).join(' ').trim();
      return {
        messageId: ev.eventId,
        text: combinedText || (ev.isPoke ? '[戳了戳你]' : '[空消息]'),
        timestamp: ev.timestamp,
        mediaType: ev.mediaType,
        transcriptOrCaption,
        mediaLocalPath: oversized ? undefined : ev.mediaLocalPath,
        mediaMimeType: ev.mediaMimeType,
        mediaUrl: ev.mediaUrl,
      };
    });

    // 核验引用是否来自同群（含被引用纯图的本地缓存路径）
    const directCreative = detectCreativeDelegationIntent(lastEvent.text);
    // 创作引用只使用经确认的一条文字，不能把图片描述、转写路径或上下文当作授权。
    const quoteSource = lastEvent.quotedMessage && this.recentGroupContext.get(sessionKey)?.find(
      item => item.eventId === lastEvent.quotedMessage?.messageId);
    const quoted = lastEvent.quotedMessage
      ? {
          messageId: lastEvent.quotedMessage.messageId,
          senderName: lastEvent.quotedMessage.senderName,
          text: directCreative ? quoteSource?.originalText ?? lastEvent.quotedMessage.text : lastEvent.quotedMessage.text,
          verifiedSameGroup: lastEvent.quotedMessage.channelId === sess.channelId,
          mediaLocalPath: directCreative ? undefined : lastEvent.quotedMessage.mediaLocalPath,
          mediaMimeType: directCreative ? undefined : lastEvent.quotedMessage.mediaMimeType,
          mediaUrl: directCreative ? undefined : lastEvent.quotedMessage.mediaUrl,
        }
      : undefined;
    if (quoted?.verifiedSameGroup && resolved.visionAutoUnderstand.effectiveValue && (quoted.mediaLocalPath || quoted.mediaUrl)) {
      multimodalImages.push({
        localPath: quoted.mediaLocalPath,
        url: quoted.mediaUrl,
        mimeType: quoted.mediaMimeType,
      });
    }

    const canUseFeature = (aud: 'owner-only' | 'selected' | 'allowed-members') =>
      isOwner || aud === 'allowed-members' || (aud === 'selected' && sess.allowedMembers.includes(lastEvent.senderId));

    let firstQuotedSent = false;
    let streamedStepCount = 0;
    let outboundFailed = false;
    let intermediateChain = Promise.resolve();
    const sentTurnTexts = new Set<string>();
    const normTurnText = (txt: string) => txt.trim().replace(/(?<![.。…])。$/, '').trim();
    const turnExtractedMedia: Array<{ kind: 'voice' | 'image'; localPath: string }> = [];

    // 整理本群近期公开上下文（排除本轮正在处理的这几条，且严格过滤 Agent/机器人自己说过的话，最多保留最近 8 条）
    const currentEventIds = new Set(events.map((e) => e.eventId));
    const topic = topicKey(lastEvent.text, resolved);
    const recentContext =
      sess.channelType === 'group' && !directCreative && !lastEvent.quoteRequested
        ? (this.recentGroupContext.get(sess.sessionId) ?? [])
            .filter(item => !item.isBot && !item.quoted && item.topic === topic && !currentEventIds.has(item.eventId) &&
              item.timestamp <= lastEvent.timestamp && lastEvent.timestamp - item.timestamp <= 600_000 &&
              (item.senderId === lastEvent.senderId || (isNaturalChimeIn && (!!topic || (!!item.senderName && lastEvent.text.includes(item.senderName))))))
            .slice(-8)
            .map(({ senderName, text, timestamp, isBot, eventId }) => {
              if (eventId) ctx.sourceEventIds.push(eventId);
              return { senderName, text, timestamp, isBot };
            })
        : undefined;

    const isSilentMarker = (txt: string) => /^[\s\[【]*(?:保持安静|SILENT|NO_REPLY)[\]】\s。！!.]*$/i.test(txt.trim());
    const wasVoiceSentThisTurn = () => (this.lastVoiceSentAt.get(sess.sessionId) ?? 0) >= startMs;
    const voiceTextPolicy = resolved.voiceWithText.effectiveValue;
    const shouldSuppressTextAfterVoice = (txt: string): boolean => {
      if (voiceTextPolicy === 'both') return false;
      if (voiceTextPolicy === 'voice-only') return true;
      // auto（默认推荐）：短句口语与语音同义，不重复发文字；若含代码块、链接、列表或超过 120 字长文则保留文字
      if (/```|https?:\/\//i.test(txt)) return false;
      if (/(?:^|\n)\s*(?:[-*•]|\d+\.)\s/.test(txt)) return false;
      return txt.trim().length <= 120;
    };

    const combinedUserText = events.map(e => e.text).join('\n');
    const isCreative = detectCreativeDelegationIntent(combinedUserText);
    const isVideo = /视频|短片/.test(combinedUserText);
    if (task && !this.taskManager.submit(task)) return;
    ctx.backgroundOnly = isCreative && resolved.offloadCreativeToSubagent.effectiveValue;
    if (task && !this.persistDedupeReceipts()) {
      this.taskManager.cancelTaskById(task.taskId, '无法登记后台作业，未派发');
      this.pushDiagnostic({ accountId: acc.accountId, sessionId: sessionKey, stage: 'task',
        outcome: 'failed', reasonCode: 'TASK_NOT_REGISTERED', summary: '任务登记失败，未交给宿主' });
      return;
    }
    this.deliveryContexts.set(deliveryId, ctx);
    if (task) {
      this.deliveryContexts.set(task.taskId, { ...ctx, task, outputDir: path.join(this.outputRoot, task.taskId) });
      this.activeGeneration.set(task.taskId, ctx);
    }
    const workflow = isVideo ? acc.capabilities.approvedVideoWorkflow : acc.capabilities.approvedImageWorkflow;
    const creativeSubagentHint = task ? formatCreativeSubagentDirective(sessionKey, task.taskId) +
      '\n本次仅可使用已授权工作流 ' + JSON.stringify(workflow) + '。如不可用请报告失败，不更换其他工作流。'
      : ctx.backgroundOnly ? '本轮未取得后台创作许可，只回复文字，不生成或发送作品。' : undefined;

    const turnResult = await driver.runTurn({
      sessionKey, deliveryId,
      channelType: sess.channelType,
      channelId: sess.channelId,
      channelName: sess.name,
      speakerId: lastEvent.senderId,
      speakerDisplayName:
        isOwner && acc.ownerDisplayName?.trim()
          ? acc.ownerDisplayName.trim()
          : lastEvent.senderName && lastEvent.senderName !== lastEvent.senderId
            ? lastEvent.senderName
            : sess.channelType === 'private' && sess.name && sess.name !== lastEvent.senderId
              ? sess.name
              : lastEvent.senderName,
      ownerDisplayName: acc.ownerDisplayName?.trim() || undefined,
      isOwner,
      messages: normalizedMessages,
      images: multimodalImages.length > 0 ? multimodalImages : undefined,
      quotedMessage: quoted,
      recentContext: recentContext && recentContext.length > 0 ? recentContext : undefined,
      isNaturalChimeIn,
      naturalMeta: isNaturalChimeIn
        ? {
            activityLevel: resolved.naturalActivityLevel.effectiveValue,
            lightStyle: resolved.naturalLightStyle.effectiveValue,
            latestMessageId: lastEvent.eventId,
          }
        : undefined,
      creativeSubagentHint,
      allowedCapabilities: {
        voice: resolved.voiceReply.effectiveValue !== 'off' && canUseFeature(sess.permissions.voice),
        imagePicker: resolved.imageReply.effectiveValue !== 'off' && canUseFeature(sess.permissions.imagePicker),
        webSearch: resolved.webSearchEnabled.effectiveValue && canUseFeature(sess.permissions.webSearch),
        imageGen: isOwner && resolved.imageGenEnabled.effectiveValue,
        videoGen: isOwner && resolved.videoGenEnabled.effectiveValue,
      },
      emojiPolicy: {
        style: resolved.emojiStyle.effectiveValue,
        frequency: resolved.emojiFrequency.effectiveValue,
        stickerCooldownSec: resolved.stickerCooldownSec.effectiveValue,
      },
      soulId: acc.soulId ?? undefined,
      allowIntermediateSteps: resolved.multiStepReply.effectiveValue && !isNaturalChimeIn,
      onIntermediateStep: (transitionText) => {
        if (!this.deliveryAllowed(ctx)) return;
        if (!transitionText.trim()) return;
        if (isSilentMarker(transitionText)) return;
        const parsed = this.extractAndStripLocalMediaLinks(transitionText);
        for (const item of parsed.extractedMedia) turnExtractedMedia.push(item);
        if (!parsed.cleanedText) return;
        if (wasVoiceSentThisTurn() && shouldSuppressTextAfterVoice(parsed.cleanedText)) {
          this.pushDiagnostic({
            accountId: acc.accountId,
            sessionId: sess.sessionId,
            stage: 'delivery',
            outcome: 'skipped',
            reasonCode: 'VOICE_DUPLICATE_TEXT_SUPPRESSED',
            summary: '本轮已发送 QQ 语音条，自动跳过重复的短句文案（过渡句）',
          });
          return;
        }
        streamedStepCount++;
        const stepKey = normTurnText(parsed.cleanedText);
        if (stepKey && sentTurnTexts.has(stepKey)) return;
        if (stepKey) sentTurnTexts.add(stepKey);
        const shouldQuote = !firstQuotedSent;
        firstQuotedSent = true;
        intermediateChain = intermediateChain.then(async () => {
          if (outboundFailed || !this.deliveryAllowed(ctx)) return;
          const sent = await this.deliverOutbound(
            acc,
            sess.sessionId,
            sess.channelType,
            sess.channelId,
            parsed.cleanedText,
            '过渡句已发',
            undefined,
            shouldQuote
              ? {
                  replyToEventId: lastEvent.eventId,
                  quoteMessageId: resolved.quoteOriginal.effectiveValue ? lastEvent.eventId : undefined,
                  atUserId: resolved.atSender.effectiveValue && sess.channelType === 'group' ? lastEvent.senderId : undefined,
                }
              : { replyToEventId: lastEvent.eventId },
            ctx,
          );
          if (!sent.accepted && acc.adapterKind !== 'sandbox') outboundFailed = true;
        });
      },
    }).catch(() => ({ status: 'failed' as const, turnId: deliveryId, error: '宿主未完成本轮' } as import('../types/protocol.js').HostTurnResult))
      .finally(() => {
        this.deliveryContexts.delete(deliveryId);
        if (task) this.activeGeneration.delete(task.taskId);
      });

    // 确保所有流式过渡句都按顺序发完，再发最终段
    await intermediateChain;
    if (task && turnResult.status !== 'completed' && task.deliveryStatus === 'pending') {
      task.progress = turnResult.status === 'failed' ? 'failed' : 'cancelled';
      this.taskManager.cancelTaskById(task.taskId, '派发未完成');
    }
    if (!this.deliveryAllowed(ctx) || outboundFailed || (task && task.deliveryStatus !== 'pending')) return;

    // 同步本轮后驱动实际分配或续聊的真实 hostSessionId 并持久化
    const actualHostSessionId = driver.getBoundSessionId?.(sessionKey) ?? existingBinding?.hostSessionId ?? null;
    if (actualHostSessionId) {
      this.hostBindings.set(sess.sessionId, {
        sessionId: sess.sessionId,
        accountId: acc.accountId,
        driverId: driver.id,
        hostSessionId: actualHostSessionId,
        isolated: true,
        boundAt: existingBinding?.boundAt ?? Date.now(),
        lastTurnAt: Date.now(),
        turnCount: (existingBinding?.turnCount ?? 0) + (turnResult.status === 'completed' ? 1 : 0),
        status: 'bound',
        note: existingBinding?.note || '运行中自动登记并持久化',
      });
      this.persistState();
    }

    if (turnResult.status !== 'completed' || turnResult.staySilent || (turnResult.replyText && isSilentMarker(turnResult.replyText))) {
      const choseSilent = Boolean(turnResult.staySilent || (turnResult.replyText && isSilentMarker(turnResult.replyText)));
      const errMsg = choseSilent ? '模型判断本句无需打扰，已保持安静' : turnResult.error || '本轮未产出回复';
      this.pushDiagnostic({
        accountId: acc.accountId,
        sessionId: sess.sessionId,
        stage: 'host',
        outcome: choseSilent ? 'skipped' : turnResult.status === 'cancelled' ? 'cancelled' : 'failed',
        reasonCode: choseSilent ? 'NATURAL_CHOSE_SILENT' : turnResult.status === 'cancelled' ? 'TURN_CANCELLED' : 'HOST_FAILED',
        summary: errMsg,
        latencyMs: Date.now() - startMs,
      });
      if (turnResult.status === 'failed') {
        this.pushStream({
          accountId: acc.accountId,
          sessionId: sess.sessionId,
          direction: 'system',
          senderId: driver.id,
          senderName: driver.capabilities.displayName,
          text: `宿主执行失败（不会向 QQ 发送半截内容）：${errMsg}`,
          tag: '已急停拦截',
        });
      }
      return;
    }

    const useLightAmbientStyle = Boolean(isNaturalChimeIn && resolved.naturalLightStyle.effectiveValue);
    const parsedReply = turnResult.replyText ? this.extractAndStripLocalMediaLinks(turnResult.replyText) : null;
    if (parsedReply) {
      for (const item of parsedReply.extractedMedia) turnExtractedMedia.push(item);
    }

    // 1. 先执行兜底自动投递（合并宿主本轮工具产物第 1 层 + 回复文本抽出的本地媒体链接第 2 层），
    //    这样在发文字前即可准确判断本轮是否已发语音条，避免「发了语音又重复发一遍文案」。
    const autoMediaCandidates: Array<{ kind: 'voice' | 'image'; localPath: string }> = [];
    for (const m of turnResult.mediaFiles ?? []) {
      if ((m.kind === 'voice' || m.kind === 'image') && m.localPath) {
        autoMediaCandidates.push({ kind: m.kind, localPath: m.localPath });
      }
    }
    for (const m of turnExtractedMedia) {
      autoMediaCandidates.push(m);
    }
    // 仅允许同一回合、同类唯一且明确的作品。多版本须经工具指明，不能逐份补发。
    const candidates = autoMediaCandidates.filter(item => path.relative(ctx.outputDir, path.dirname(item.localPath)) === '');
    const seenAutoPaths = new Set<string>();
    for (const item of candidates) {
      if (candidates.some(other => other.kind === item.kind && path.resolve(other.localPath) !== path.resolve(item.localPath))) continue;
      if (!this.deliveryAllowed(ctx)) return;
      if (ctx.backgroundOnly && item.kind === 'image') continue;
      const normKey = path.resolve(item.localPath).toLowerCase();
      if (seenAutoPaths.has(normKey)) continue;
      seenAutoPaths.add(normKey);
      if (this.wasMediaRecentlySent(sess.sessionId, item.localPath)) continue;
      if (!fs.existsSync(item.localPath)) continue;

      const allowed =
        item.kind === 'voice'
          ? resolved.voiceReply.effectiveValue !== 'off' && canUseFeature(sess.permissions.voice)
          : (resolved.imageReply.effectiveValue !== 'off' && canUseFeature(sess.permissions.imagePicker)) ||
            (isOwner && resolved.imageGenEnabled.effectiveValue);

      if (!allowed) {
        this.pushDiagnostic({
          accountId: acc.accountId,
          sessionId: sess.sessionId,
          stage: 'delivery',
          outcome: 'blocked',
          reasonCode: 'AUTO_MEDIA_FALLBACK_BLOCKED',
          summary: `检测到本轮本地${item.kind === 'voice' ? '语音' : '图片'}产物，但当前会话未开放对应权限，已拦截不发`,
        });
        continue;
      }

      const resAuto = await this.sendToolMediaToSession({
        sessionId: sess.sessionId,
        kind: item.kind,
        filePath: item.localPath,
      }, ctx);
      this.pushDiagnostic({
        accountId: acc.accountId,
        sessionId: sess.sessionId,
        stage: 'delivery',
        outcome: resAuto.ok ? 'delivered' : resAuto.status === 'unknown' ? 'unknown' : 'failed',
        reasonCode: resAuto.ok ? 'AUTO_MEDIA_FALLBACK_SENT' : 'AUTO_MEDIA_FALLBACK_FAILED',
        summary: `自动闭环兜底发送${item.kind === 'voice' ? '语音条' : '图片'}：${resAuto.detail}`,
      });
      if (resAuto.status === 'unknown') return;
    }

    // 2. 再决定是否发送文字回复：若本轮已发出语音条且正文是重复短句，按 voiceWithText 策略自动去重不重发；若工具已发过相同正文也跳过防重
    const voiceSentThisTurn = wasVoiceSentThisTurn();
    const toolTextEntry = this.lastToolTextSent.get(sess.sessionId);
    const toolTextSentThisTurn = Boolean(
      parsedReply?.cleanedText &&
      toolTextEntry &&
      toolTextEntry.at >= startMs &&
      toolTextEntry.texts.includes(parsedReply.cleanedText.trim()),
    );
    if (parsedReply?.cleanedText) {
      if (toolTextSentThisTurn) {
        this.pushDiagnostic({
          accountId: acc.accountId,
          sessionId: sess.sessionId,
          stage: 'delivery',
          outcome: 'skipped',
          reasonCode: 'TOOL_TEXT_DUPLICATE_SUPPRESSED',
          summary: '本轮已通过工具发送过相同文字，自动跳过正文重复发送',
        });
      } else if (voiceSentThisTurn && shouldSuppressTextAfterVoice(parsedReply.cleanedText)) {
        this.pushDiagnostic({
          accountId: acc.accountId,
          sessionId: sess.sessionId,
          stage: 'delivery',
          outcome: 'skipped',
          reasonCode: 'VOICE_DUPLICATE_TEXT_SUPPRESSED',
          summary: `本轮已发送 QQ 语音条，按「${voiceTextPolicy}」策略跳过重复短句文案`,
        });
      } else {
        let segments: string[];
        if (useLightAmbientStyle && parsedReply.cleanedText.length <= 160 && !/```|https?:\/\//i.test(parsedReply.cleanedText)) {
          // 轻量化自然插话：按换行拆成最多 2 条自然短气泡，并去掉句末生硬的单个句号（保留问号/感叹号/波浪号/省略号）
          segments = parsedReply.cleanedText
            .split(/\r?\n+/)
            .map((line) => line.trim().replace(/(?<![.。…])。$/, ''))
            .filter(Boolean)
            .slice(0, 2);
          if (segments.length === 0) segments = [parsedReply.cleanedText];
        } else {
          segments =
            resolved.longText.effectiveValue === 'segmented'
              ? splitTextSemantically(parsedReply.cleanedText, 220)
              : [parsedReply.cleanedText];
        }

        for (let i = 0; i < segments.length; i++) {
          if (i > 0) {
            const gapMs = useLightAmbientStyle ? 850 : 1500;
            await new Promise((r) => setTimeout(r, Math.round(gapMs * this.pacingTimeScale)));
          }
          if (!this.deliveryAllowed(ctx)) return;
          const segKey = normTurnText(segments[i]);
          if (segKey && sentTurnTexts.has(segKey)) {
            this.pushDiagnostic({
              accountId: acc.accountId,
              sessionId: sess.sessionId,
              stage: 'delivery',
              outcome: 'skipped',
              reasonCode: 'DUPLICATE_TURN_TEXT_SUPPRESSED',
              summary: '本轮过渡句已发送过相同文本，自动跳过重复段落',
            });
            continue;
          }
          if (segKey) sentTurnTexts.add(segKey);
          const sent = await this.deliverOutbound(
            acc,
            sess.sessionId,
            sess.channelType,
            sess.channelId,
            segments[i],
            '回复已发',
            segments.length > 1 ? `📄 分段 ${i + 1}/${segments.length}` : undefined,
            !firstQuotedSent && i === 0 && !useLightAmbientStyle
              ? {
                  replyToEventId: lastEvent.eventId,
                  quoteMessageId: resolved.quoteOriginal.effectiveValue ? lastEvent.eventId : undefined,
                  atUserId: resolved.atSender.effectiveValue && sess.channelType === 'group' ? lastEvent.senderId : undefined,
                }
              : { replyToEventId: lastEvent.eventId },
            ctx,
          );
          if (!sent.accepted && acc.adapterKind !== 'sandbox') return;
          firstQuotedSent = true;
        }
      }
    }

    // 自然参与热聊升温 + 冷场退避登记：实际发了文字或语音回复后开启短暂多人续聊窗口，同时累加未回应计数（若有人接话或点名会立即清零）
    if (isNaturalChimeIn && (voiceSentThisTurn || turnResult.replyText || streamedStepCount > 0)) {
      const nowEng = Date.now();
      const actLevel = resolved.naturalActivityLevel.effectiveValue;
      const hotSec = Math.min(60, Math.max(30, resolved.followUpWindowSec.effectiveValue));
      const hotTurns = actLevel === 'lively' ? 3 : actLevel === 'lurker' ? 1 : 2;
      const prev = this.naturalEngagement.get(sess.sessionId);
      this.naturalEngagement.set(sess.sessionId, {
        lastNaturalReplyAt: nowEng,
        unansweredStreak: (prev?.unansweredStreak ?? 0) + 1,
        hotUntil: nowEng + hotSec * 1000,
        hotRemainingTurns: hotTurns,
      });
    }

    if (!this.followedUp.has(lastEvent) && (turnResult.replyText || streamedStepCount > 0) && sess.channelType === 'group' && (resolved.participationMode.effectiveValue === 'continuous' || resolved.participationMode.effectiveValue === 'natural')) {
      this.followUps.set(sess.sessionId, {
        speakerId: lastEvent.senderId,
        topic: topicKey(lastEvent.text, resolved),
        expiresAt: Date.now() + resolved.followUpWindowSec.effectiveValue * 1000,
        remainingTurns: resolved.followUpMaxTurns.effectiveValue,
      });
    }

    // 2. 二次权限核验后，将重任务（生图/视频）交给独立排队引擎
    if (acc.adapterKind === 'sandbox' && turnResult.actionRequest && (turnResult.actionRequest.type === 'image-gen' || turnResult.actionRequest.type === 'video-gen')) {
      const isVideo = turnResult.actionRequest.type === 'video-gen';
      const featureOk = isVideo ? resolved.videoGenEnabled.effectiveValue : resolved.imageGenEnabled.effectiveValue;
      if (isOwner && featureOk) {
        const job = this.taskManager.enqueue({
          accountId: acc.accountId,
          sessionId: sess.sessionId,
          channelType: sess.channelType,
          channelId: sess.channelId,
          initiatorId: lastEvent.senderId,
          type: turnResult.actionRequest.type,
          prompt: turnResult.actionRequest.prompt, replyToEventId: lastEvent.eventId,
        });
        this.pushStream({
          accountId: acc.accountId,
          sessionId: sess.sessionId,
          direction: 'system',
          senderId: 'task-queue',
          senderName: '创作队列',
          text: `已排上 ${isVideo ? '视频' : '生图'}任务 ${job.taskId}（完成后自动复核并交回原会话；期间可说「别发了」叫停）`,
          tag: '重任务排队',
        });
      }
    }

    this.pushDiagnostic({
      accountId: acc.accountId,
      sessionId: sess.sessionId,
      stage: 'host',
      outcome: 'passed',
      reasonCode: 'TURN_COMPLETED',
      summary: `宿主 ${driver.capabilities.displayName} 完成回复（合并 ${events.length} 条消息）`,
      latencyMs: Date.now() - startMs,
    });
  }

  private async handleTaskDelivery(task: CreativeTask): Promise<{ allowed: boolean; reason?: string }> {
    const acc = this.accounts.get(task.accountId);
    const sess = this.sessions.get(task.sessionId);
    if (!this.globalEnabled) return { allowed: false, reason: '全局总开关已关闭' };
    if (!acc || acc.paused) return { allowed: false, reason: '账号已暂停' };
    if (!sess || !sess.open || sess.paused) return { allowed: false, reason: '原会话已关闭或暂停' };

    if (task.origin !== 'simulation' || acc.adapterKind !== 'sandbox') return { allowed: false, reason: '模拟任务不得发往真实账号' };
    this.pushStream({ accountId: acc.accountId, sessionId: task.sessionId, direction: 'system',
      senderId: 'simulation', senderName: '模拟创作', text: '仅模拟完成，未发送作品', tag: '重任务排队' });
    return { allowed: true };
  }

  private getDeliveryContext(sessionId: string, deliveryId: string): DeliveryContext | undefined {
    const ctx = this.deliveryContexts.get(deliveryId);
    return ctx?.sessionId === sessionId && this.deliveryAllowed(ctx) ? ctx : undefined;
  }

  /** 供后台创作子代理或 Agent 通过 qq_send_text MCP 工具主动发送文字消息（受全局急停、开放边界与路径脱敏保护） */
  async sendToolTextToSession(
    sessionId: string,
    text: string,
    deliveryId?: string,
  ): Promise<{ ok: boolean; status: string; messageId?: string; detail: string }> {
    if (!this.globalEnabled) {
      return { ok: false, status: 'blocked', detail: '全局总开关已关闭（急停），拒绝外发' };
    }
    const sess = this.findSession(sessionId);
    if (sess) sessionId = sess.sessionId;
    if (!sess) return { ok: false, status: 'failed', detail: `未找到会话 ${sessionId}` };
    if (!sess.open || sess.paused) {
      return { ok: false, status: 'blocked', detail: `会话 ${sessionId} 未开放或已暂停，禁止发送` };
    }
    const acc = this.accounts.get(sess.accountId);
    if (!acc || acc.paused) {
      return { ok: false, status: 'blocked', detail: '所属机器人账号不存在或已暂停' };
    }
    const adapter = this.liveAdapters.get(acc.accountId);
    if (!adapter || !adapter.isConnected()) {
      return { ok: false, status: 'failed', detail: '当前账号尚未连接 QQ 接入端（OneBot / 官方 SDK）' };
    }

    const parsed = this.extractAndStripLocalMediaLinks(text);
    const cleaned = parsed.cleanedText.trim();
    if (!cleaned) {
      return { ok: false, status: 'failed', detail: '过滤本地路径后无可发送文字内容' };
    }
    const ctx = deliveryId && this.getDeliveryContext(sessionId, deliveryId);
    if (!ctx) return { ok: false, status: 'blocked', detail: '本轮或任务投递许可已失效' };
    if (!ctx.task) {
      return {
        ok: false,
        status: 'blocked',
        detail: '主会话普通文字回复请直接写在回复正文中由桥自动同步到 QQ，禁止调用 qq_send_text（该工具仅限后台创作子代理在任务确定失败时携带 taskId 调用）',
      };
    }
    const receipt = await this.deliverOutbound(acc, sess.sessionId, sess.channelType, sess.channelId, cleaned, '回复已发', undefined,
      { replyToEventId: ctx.replyToEventId }, ctx);
    if (receipt.accepted) {
      const prev = this.lastToolTextSent.get(sess.sessionId);
      const now = Date.now();
      const texts = prev && now - prev.at < 60_000 ? [...prev.texts, cleaned] : [cleaned];
      this.lastToolTextSent.set(sess.sessionId, { at: now, texts });
    }
    return { ok: receipt.accepted, status: receipt.status, messageId: receipt.messageId, detail: receipt.detail || receipt.status };
  }

  /**
   * 供 Agent 通过 QQ 桥接 MCP 工具主动发送媒体（语音条 / 图片 / 视频 / 戳一戳）
   * 桥只负责核验总开关、会话开放状态与真实 QQ 发送，不替 Agent 决策是否生成媒体。
   */
  async sendToolMediaToSession(params: {
    sessionId: string;
    deliveryId?: string;
    kind: 'voice' | 'image' | 'video' | 'poke';
    filePath?: string;
    base64?: string;
    selectedVersion?: string;
    isSticker?: boolean;
    targetUserId?: string;
  }, internalContext?: DeliveryContext): Promise<{ ok: boolean; status: string; messageId?: string; detail: string }> {
    if (!this.globalEnabled) {
      return { ok: false, status: 'blocked', detail: '全局总开关已关闭（急停），拒绝外发' };
    }
    const sess = this.findSession(params.sessionId);
    if (!sess) return { ok: false, status: 'failed', detail: `未找到会话 ${params.sessionId}` };
    if (!sess.open || sess.paused) {
      return { ok: false, status: 'blocked', detail: `会话 ${params.sessionId} 未开放或已暂停，禁止发送` };
    }
    const acc = this.accounts.get(sess.accountId);
    if (!acc || acc.paused) {
      return { ok: false, status: 'blocked', detail: '所属机器人账号不存在或已暂停' };
    }
    const adapter = this.liveAdapters.get(acc.accountId);
    if (!adapter || !adapter.isConnected()) {
      return { ok: false, status: 'failed', detail: '当前账号尚未连接 QQ 接入端（OneBot / 官方 SDK）' };
    }

    const ctx = internalContext || (params.deliveryId ? this.getDeliveryContext(sess.sessionId, params.deliveryId) : undefined);
    const librarySticker = params.isSticker && params.kind === 'image' &&
      this.stickers.some(s => s.filePath && s.filePath === params.filePath && (!s.sourceSessionId || this.findSession(s.sourceSessionId)?.sessionId === sess.sessionId));
    if ((!ctx && (params.deliveryId !== undefined || !librarySticker)) || (params.isSticker && !librarySticker)) {
      return { ok: false, status: 'blocked', detail: '本轮或任务投递许可已失效' };
    }
    if (ctx?.task && (params.kind !== (ctx.task.type === 'image-gen' ? 'image' : 'video') || !params.filePath || params.isSticker)) {
      return { ok: false, status: 'blocked', detail: '该作品与登记的任务类型不符' };
    }
    if (ctx && !ctx.task) {
      const driver = this.drivers.get(ctx.driverId)!;
      const prefs = resolveSessionPreferences(acc, sess, driver.capabilities);
      const canUse = (aud: SessionConfig['permissions']['voice']) =>
        ctx.isOwner || aud === 'allowed-members' || (aud === 'selected' && sess.allowedMembers.includes(ctx.initiatorId));
      const allowed = params.kind === 'voice' ? prefs.voiceReply.effectiveValue !== 'off' && canUse(sess.permissions.voice) :
        params.kind === 'poke' ? acc.capabilities.supportsPoke :
        params.isSticker ? params.kind === 'image' && prefs.emojiStyle.effectiveValue !== 'off' && prefs.emojiStyle.effectiveValue !== 'official-only' :
        !ctx.backgroundOnly && (params.kind === 'video' ? ctx.isOwner && prefs.videoGenEnabled.effectiveValue :
          (ctx.isOwner && prefs.imageGenEnabled.effectiveValue) || (prefs.imageReply.effectiveValue !== 'off' && canUse(sess.permissions.imagePicker)));
      if (!allowed) return { ok: false, status: 'blocked', detail: '本轮未授权此类媒体' };
    }
    let media: Awaited<ReturnType<typeof prepareMedia>> | undefined;
    if (params.kind !== 'poke') {
      if (!params.filePath || params.base64 || !['image', 'voice', 'video'].includes(params.kind) ||
          (params.selectedVersion && !/^[a-f0-9]{64}$/.test(params.selectedVersion))) {
        return { ok: false, status: 'blocked', detail: '请选择本次许可的一份明确作品。' };
      }
      if (ctx?.preparingMedia) return { ok: false, status: 'blocked', detail: '正在核验本次交付，不重复投递。' };
      if (ctx) ctx.preparingMedia = true;
      try {
        media = await prepareMedia({
          kind: params.kind, filePath: path.basename(params.filePath) === params.filePath && ctx && !librarySticker ?
            path.join(ctx.outputDir, params.filePath) : params.filePath, directory: librarySticker ? this.stickersDir : ctx!.outputDir,
          expectedVersion: ctx?.task?.selectedVersion || params.selectedVersion,
          asFile: acc.adapterKind === 'onebot-v11' && acc.onebotConfig?.mediaDeliveryMode === 'local-path',
        });
      } catch (err) {
        const detail = err instanceof MediaRejected ? err.message : '文件核验失败，未外发';
        this.pushDiagnostic({ accountId: acc.accountId, sessionId: sess.sessionId, stage: 'delivery',
          outcome: 'blocked', reasonCode: 'MEDIA_REJECTED', summary: detail });
        return { ok: false, status: 'blocked', detail };
      } finally {
        if (ctx) ctx.preparingMedia = false;
      }
      if (adapter !== this.liveAdapters.get(acc.accountId) || !sess.open || sess.paused ||
          (ctx && (!this.deliveryAllowed(ctx) || (params.deliveryId && this.deliveryContexts.get(params.deliveryId) !== ctx)))) {
        media.cleanup();
        return { ok: false, status: 'blocked', detail: '核验期间原会话或许可已变化，未投递。' };
      }
      if (ctx?.task) ctx.task.selectedVersion = media.version;
    }
    const receipt = await this.sendTracked(acc, sess.sessionId, {
      accountId: acc.accountId,
      replyToEventId: ctx?.replyToEventId,
      channelType: sess.channelType,
      channelId: sess.channelId,
      text: '',
      voiceLocalPath: params.kind === 'voice' ? media?.localPath : undefined,
      voiceBase64: params.kind === 'voice' ? media?.base64 : undefined,
      imageLocalPath: params.kind === 'image' ? media?.localPath : undefined,
      imageBase64: params.kind === 'image' ? media?.base64 : undefined,
      isSticker: params.isSticker,
      videoLocalPath: params.kind === 'video' ? media?.localPath : undefined,
      videoBase64: params.kind === 'video' ? media?.base64 : undefined,
      pokeTargetUserId: params.kind === 'poke' ? (params.targetUserId || sess.channelId) : undefined,
    }, ctx).finally(() => {
      try { media?.cleanup(); } catch {
        this.pushDiagnostic({ accountId: acc.accountId, sessionId: sess.sessionId, stage: 'delivery',
          outcome: 'failed', reasonCode: 'MEDIA_TEMP_BUSY', summary: '外发副本被占用，未能清理。' });
      }
    });

    const labelMap = {
      voice: '🔊 语音条',
      image: params.isSticker ? '🖼️ 自定义表情' : '🖼️ 图片',
      video: '🎬 视频',
      poke: '👉 戳一戳',
    };
    const summary = receipt.accepted
      ? labelMap[params.kind] + '已获接口接受' + (receipt.messageId ? '，编号 ' + receipt.messageId : '')
      : labelMap[params.kind] + (receipt.status === 'unknown' ? '回执未知，不重发。' : '发送失败。') + (receipt.detail || '');

    this.pushStream({
      accountId: acc.accountId,
      sessionId: sess.sessionId,
      direction: 'out',
      senderId: acc.botSelfId,
      senderName: acc.botDisplayName,
      text: labelMap[params.kind],
      tag: receipt.accepted ? '回复已发' : receipt.status === 'unknown' ? '回执未知' : '发送失败',
      detail: summary,
      mediaBadge: labelMap[params.kind],
    });
    this.pushDiagnostic({
      accountId: acc.accountId,
      sessionId: sess.sessionId,
      stage: 'delivery',
      outcome: receipt.accepted ? 'delivered' : receipt.status === 'unknown' ? 'unknown' : 'failed',
      reasonCode: 'TOOL_' + params.kind.toUpperCase() + '_' + (receipt.accepted ? 'SENT' : receipt.status.toUpperCase()),
      summary,
    });

    if (receipt.accepted || receipt.status === 'unknown') {
      if (params.filePath) this.markMediaSent(sess.sessionId, params.filePath);
      if (params.kind === 'voice') this.lastVoiceSentAt.set(sess.sessionId, Date.now());
    }

    return {
      ok: receipt.accepted,
      status: receipt.status,
      messageId: receipt.messageId,
      detail: summary,
    };
  }

  private markMediaSent(sessionId: string, filePath: string): void {
    const now = Date.now();
    const key = `${sessionId}::${path.resolve(filePath).toLowerCase()}`;
    this.recentMediaSent.set(key, now);
    if (this.recentMediaSent.size > 500) {
      const cutoff = now - 5 * 60_000;
      for (const [k, ts] of this.recentMediaSent) {
        if (ts < cutoff) this.recentMediaSent.delete(k);
      }
    }
  }

  private wasMediaRecentlySent(sessionId: string, filePath: string): boolean {
    const key = `${sessionId}::${path.resolve(filePath).toLowerCase()}`;
    const ts = this.recentMediaSent.get(key);
    if (!ts) return false;
    if (Date.now() - ts > 5 * 60_000) {
      this.recentMediaSent.delete(key);
      return false;
    }
    return true;
  }

  /**
   * 抽出文本里的本机音频/图片链接（例如语音室的 [语音文件 WAV](<C:/.../DSS-xxx.wav>)），
   * 自动转为待发送的原生 QQ 媒体，并从发往 QQ 的正文中剥离本机磁盘路径以防隐私泄露。
   */
  extractAndStripLocalMediaLinks(text: string): {
    cleanedText: string;
    extractedMedia: Array<{ kind: 'voice' | 'image'; localPath: string }>;
  } {
    const extractedMedia: Array<{ kind: 'voice' | 'image'; localPath: string }> = [];
    const seen = new Set<string>();
    const audioExtRe = /\.(?:wav|mp3|ogg|opus|m4a|silk|amr)$/i;
    const excludedDirRe = /(?:[\\/])data[\\/](?:media-cache|stickers)(?:[\\/]|$)/i;

    const tryRecord = (rawPath: string) => {
      let s = rawPath.trim().replace(/^<+|>+$/g, '').trim();
      if (!s || /^https?:\/\//i.test(s)) return;
      if (/^file:\/\//i.test(s)) {
        s = s.replace(/^file:\/\//i, '');
        if (/^\/[A-Za-z]:[\\/]/.test(s)) s = s.slice(1);
      }
      try {
        if (/%[0-9a-fA-F]{2}/.test(s)) s = decodeURIComponent(s);
      } catch {
        // ignore invalid percent encoding
      }
      if (excludedDirRe.test(s)) return;
      try {
        const resolved = path.resolve(s);
        const key = resolved.toLowerCase();
        if (seen.has(key)) return;
        if (path.isAbsolute(resolved)) {
          seen.add(key);
          extractedMedia.push({
            kind: audioExtRe.test(resolved) ? 'voice' : 'image',
            localPath: resolved,
          });
        }
      } catch {
        // ignore invalid path
      }
    };

    const mdLocalMediaRe =
      /\[[^\]]*\]\(\s*<?((?:file:\/\/\/)?(?:[A-Za-z]:[\\/]|\/)[^)\r\n<>"]+\.(?:wav|mp3|ogg|opus|m4a|silk|amr|png|jpe?g|webp|gif))>?\s*\)/gi;
    const bareLocalMediaRe =
      /(?:<((?:file:\/\/\/)?(?:[A-Za-z]:[\\/])[^>\r\n"]+\.(?:wav|mp3|ogg|opus|m4a|silk|amr|png|jpe?g|webp|gif))>|(file:\/\/\/(?:[A-Za-z]:[\\/]|\/)[^\s"'<>)\]]+\.(?:wav|mp3|ogg|opus|m4a|silk|amr|png|jpe?g|webp|gif)))/gi;

    let cleaned = text.replace(mdLocalMediaRe, (_match, rawPath: string) => {
      tryRecord(rawPath);
      return '';
    });
    cleaned = cleaned.replace(bareLocalMediaRe, (_match, p1?: string, p2?: string) => {
      tryRecord(p1 || p2 || '');
      return '';
    });
    cleaned = cleaned.replace(/[ \t]+\n/g, '\n').replace(/\n{3,}/g, '\n\n').trim();

    return { cleanedText: cleaned, extractedMedia };
  }

  handleMessageRecall(sessionId: string, messageId: string, accountId?: string): boolean {
    const session = this.findSession(sessionId, accountId);
    if (!session && accountId && /^(group|private):/.test(sessionId)) {
      const type = sessionId.startsWith('group:') ? 'group' : 'private';
      sessionId = channelKey(accountId, type, sessionId.slice(type.length + 1));
    } else if (!session) return false;
    else sessionId = session.sessionId;
    const now = Date.now();
    for (const [key, until] of this.withdrawn) if (until < now) this.withdrawn.delete(key);
    this.withdrawn.set(JSON.stringify([sessionId, messageId]), now + 86_400_000);
    const keep = (e: IncomingMessageEvent) => e.eventId !== messageId && e.quotedMessage?.messageId !== messageId;
    for (const [key, buf] of this.mergeBuffers) {
      if (buf.sessionId !== sessionId) continue;
      buf.events = buf.events.filter(keep);
      if (!buf.events.length) {
        if (buf.timer) clearTimeout(buf.timer);
        this.mergeBuffers.delete(key);
      }
    }
    const wave = this.naturalDebounceWaves.get(sessionId);
    if (wave) {
      wave.events = wave.events.filter(keep);
      if (!wave.events.length) {
        clearTimeout(wave.timer);
        this.naturalDebounceWaves.delete(sessionId);
      }
    }
    const retain = (m: { eventId?: string }) => m.eventId !== messageId;
    this.recentGroupContext.set(sessionId, (this.recentGroupContext.get(sessionId) ?? []).filter(retain));
    this.recentSessionImages.set(sessionId, (this.recentSessionImages.get(sessionId) ?? []).filter(retain));
    this.naturalBuffers.set(sessionId, (this.naturalBuffers.get(sessionId) ?? []).filter(retain));
    this.taskManager.invalidatePending(t => t.sessionId === sessionId && t.sourceEventIds.includes(messageId), '依赖的原消息已撤回');
    this.persistDedupeReceipts();
    this.pushDiagnostic({ accountId: session?.accountId || accountId!, sessionId, stage: 'pacing',
      outcome: 'cancelled', reasonCode: 'MESSAGE_RECALLED_IN_BUFFER', summary: '已清理撤回消息，拦截依赖它的待发结果' });
    return true;
  }

  private recordGroupContext(
    sessionId: string,
    entry: GroupContextEntry,
  ): void {
    if (entry.isBot) return;
    const now = Date.now();
    const ttlMs = 10 * 60_000;
    const list = (this.recentGroupContext.get(sessionId) ?? []).filter((m) => now - m.timestamp <= ttlMs);
    list.push(entry);
    while (list.length > 12) list.shift();
    this.recentGroupContext.set(sessionId, list);
  }

  private collectAndMaybeTriggerNatural(
    sess: SessionConfig,
    resolved: ResolvedSessionPreferences,
    event: IncomingMessageEvent,
  ): { triggered: boolean; reason: string; isTopicHit?: boolean; avoidedPeer?: boolean; inHotWindow?: boolean } {
    const now = Date.now();
    const windowMs = Math.max(30, resolved.naturalWindowSec.effectiveValue) * 1000;
    const maxMsgs = Math.max(2, resolved.naturalMaxMsgs.effectiveValue);
    const baseCooldownMs = Math.max(0, resolved.naturalIntervalMin.effectiveValue) * 60_000;
    const activityLevel = resolved.naturalActivityLevel.effectiveValue;
    const content = [event.text, event.mediaDescription].filter(Boolean).join(' ').trim();
    if (!content) return { triggered: false, reason: '消息无有效文本或媒体描述' };

    const list = (this.naturalBuffers.get(sess.sessionId) ?? []).filter((m) => now - m.timestamp <= windowMs);
    list.push({ eventId: event.eventId, senderName: event.senderName, text: content, timestamp: now });
    while (list.length > maxMsgs) list.shift();
    this.naturalBuffers.set(sess.sessionId, list);

    const topics = (resolved.naturalTopics.effectiveValue ?? []).map((t) => t.trim().toLowerCase()).filter(Boolean);
    const matchedTopic = topics.length > 0 ? topics.find((t) => content.toLowerCase().includes(t)) : undefined;

    // 1. 读空气避让：群友正在互相 @、回复别人，或明显在称呼群主/管理/老大等第三方时，默认不抢话（除非明确命中了关注话题词）
    const accForNat = this.accounts.get(sess.accountId);
    const addressingOther = accForNat
      ? this.isAddressingThirdParty(event, accForNat, resolved)
      : Boolean(event.mentionsOtherUser || event.repliesToOtherUser);
    if (
      resolved.naturalAvoidPeerChat.effectiveValue &&
      addressingOther &&
      !matchedTopic
    ) {
      return {
        triggered: false,
        avoidedPeer: true,
        reason: '群友正在互相 @、一对一回复或称呼其他群友/群主，自动避让不抢话（已收进上下文）',
      };
    }

    // 2. 热聊升温窗口：机器人刚自然插话后，若群里任意成员在窗口内继续聊，允许自然续聊并清零冷场计数
    const eng = this.naturalEngagement.get(sess.sessionId);
    if (eng && eng.hotUntil > now && eng.hotRemainingTurns > 0) {
      if (!event.mediaType && content.length <= 1) {
        return { triggered: false, reason: '单字符短噪音，暂不续聊' };
      }
      eng.hotRemainingTurns -= 1;
      eng.unansweredStreak = 0;
      this.naturalLastCheck.set(sess.sessionId, now);
      return {
        triggered: true,
        inHotWindow: true,
        reason: `热聊续接窗口命中（剩余 ${eng.hotRemainingTurns} 轮）`,
      };
    }

    // 3. 动态冷却（按活跃度人格 + 连续无人接话的指数退避降温）
    let effectiveCooldownMs = baseCooldownMs;
    if (baseCooldownMs > 0) {
      if (activityLevel === 'lurker') effectiveCooldownMs = Math.max(3 * 60_000, baseCooldownMs * 2);
      else if (activityLevel === 'lively') effectiveCooldownMs = Math.round(baseCooldownMs * 0.5);
      const streak = eng?.unansweredStreak ?? 0;
      if (streak >= 2) {
        effectiveCooldownMs = effectiveCooldownMs * Math.min(8, 2 ** (streak - 1));
      }
    }

    const lastCheck = this.naturalLastCheck.get(sess.sessionId) ?? 0;
    if (effectiveCooldownMs > 0 && lastCheck > 0 && now - lastCheck < effectiveCooldownMs) {
      const remainSec = Math.ceil((effectiveCooldownMs - (now - lastCheck)) / 1000);
      return {
        triggered: false,
        reason: `自然参与冷却中（还剩 ${remainSec} 秒${(eng?.unansweredStreak ?? 0) >= 2 ? '，因连续冷场已自动降温' : ''}）`,
      };
    }

    // 4. 话题词白名单模式
    if (topics.length > 0) {
      if (matchedTopic) {
        this.naturalLastCheck.set(sess.sessionId, now);
        return { triggered: true, isTopicHit: true, reason: `自然参与命中关注话题词「${matchedTopic}」` };
      }
      return { triggered: false, reason: '未命中关注话题词，已收进上下文' };
    }

    // 5. 过滤单字符无意义标点噪音（如 "." / "1"）
    if (!event.mediaType && content.length <= 1) {
      return { triggered: false, reason: '单字符短消息，保持安静' };
    }

    // 6. 按活跃度人格判断是否值得自然插话
    const strongCue = /[？?吗呢吧！!]|大家|觉得|推荐|怎么|为什么|手滑|真假|有没有|笑死|救命|绝了|语音转写/i.test(content);
    const mildCue = /[嘛呀啊哈草乐呜呜~]|hhh|看看|出来|一起|刚才|今天|晚上|好看|不错|挺好|牛|厉害/i.test(content);
    const recentBotActivity = this.followUps.get(sess.sessionId);
    const groupJustSpokeWithBot = Boolean(recentBotActivity && recentBotActivity.expiresAt > now);

    let hit = false;
    if (activityLevel === 'lurker') {
      hit = strongCue || (list.length >= 4 && mildCue);
    } else if (activityLevel === 'lively') {
      hit = strongCue || mildCue || list.length >= 2 || content.length >= 4 || Boolean(event.mediaType) || groupJustSpokeWithBot;
    } else {
      // casual（熟人群友·推荐）
      hit = strongCue || mildCue || list.length >= 2 || groupJustSpokeWithBot;
    }

    if (hit) {
      this.naturalLastCheck.set(sess.sessionId, now);
      return { triggered: true, reason: `自然参与触发（${activityLevel === 'lively' ? '气氛担当' : activityLevel === 'lurker' ? '潜水观察' : '熟人群友'}）` };
    }
    return { triggered: false, reason: '已收入群聊上下文与自然参与窗口，暂保持安静' };
  }

  async reactEmojiToMessage(
    sessionId: string,
    messageId: string,
    emojiId: string,
    deliveryId?: string,
  ): Promise<{ ok: boolean; status: string; detail: string }> {
    const sess = this.findSession(sessionId);
    if (sess) sessionId = sess.sessionId;
    if (!sess || !sess.open || sess.paused) {
      return { ok: false, status: 'blocked', detail: `会话 ${sessionId} 未开放或已暂停` };
    }
    const adapter = this.liveAdapters.get(sess.accountId);
    if (!adapter || !adapter.isConnected() || !adapter.reactEmoji) {
      return { ok: false, status: 'failed', detail: '当前账号接入端不支持贴表情回应或未连接' };
    }
    const ctx = deliveryId && this.getDeliveryContext(sessionId, deliveryId);
    if (this.isWithdrawn(sessionId, messageId) || (deliveryId !== undefined && (!ctx || ctx.task || !ctx.sourceEventIds.includes(messageId)))) {
      return { ok: false, status: 'blocked', detail: '不是本轮可回应的消息' };
    }
    const receipt = await adapter.reactEmoji(messageId, emojiId);
    return {
      ok: receipt.accepted,
      status: receipt.status,
      detail: receipt.accepted ? `已给消息 ${messageId} 贴上表情 ${emojiId}` : receipt.detail || '贴表情失败',
    };
  }

  /** 列出当前所有已开放的 QQ 会话，供 Agent MCP 工具查询目标 sessionId */
  listOpenSessionsForTools() {
    return Array.from(this.sessions.values())
      .filter((s) => s.open && !s.paused)
      .map((s) => ({
        sessionId: s.sessionId,
        channelType: s.channelType,
        channelId: s.channelId,
        name: s.name,
        accountId: s.accountId,
      }));
  }

  /** 仅核对本机器人和原会话，未拿到平台编号的未知记录不能靠猜测恢复。 */
  private async reconcileReceipts(acc: AccountConfig, adapter: QQAdapter): Promise<void> {
    if (!adapter.verifyReceipt) return;
    for (const row of this.deliveryReceipts) {
      if (row.status !== 'unknown' || !row.messageId || row.accountId !== acc.accountId ||
          row.botSelfId !== acc.botSelfId || row.adapterKind !== acc.adapterKind) continue;
      const sess = this.sessions.get(row.sessionId);
      if (!sess || sess.accountId !== acc.accountId || this.liveAdapters.get(acc.accountId) !== adapter || !adapter.isConnected()) continue;
      const verified = await adapter.verifyReceipt(sess.channelType, sess.channelId, row.messageId).catch(() => false);
      if (!verified || this.liveAdapters.get(acc.accountId) !== adapter || row.botSelfId !== acc.botSelfId) continue;
      row.status = 'accepted';
      const task = row.taskId && this.taskManager.get(row.taskId);
      if (task) this.taskManager.finish(task, 'accepted', row.messageId);
      this.persistDedupeReceipts();
      this.pushDiagnostic({ accountId: acc.accountId, sessionId: sess.sessionId, stage: 'delivery', outcome: 'delivered',
        reasonCode: 'QQ_RECEIPT_RECONCILED', summary: '重连核对到原消息编号，平台已接受，未重复发送' });
    }
  }

  /** 文字与媒体共用一次登记。交给接入端后只等原回执，绝不因断线重发。 */
  private async sendTracked(acc: AccountConfig, sessionId: string, payload: OutboundMessagePayload, ctx?: DeliveryContext): Promise<SendReceipt> {
    const adapter = this.liveAdapters.get(acc.accountId);
    const fail = (detail: string): SendReceipt => ({ accepted: false, status: 'failed', detail });
    if (!this.globalEnabled || acc.paused || !adapter?.isConnected()) return fail('接入端未连接或已暂停');
    if (sessionId !== channelKey(acc.accountId, payload.channelType, payload.channelId) ||
        (ctx && (sessionId !== ctx.sessionId || !this.deliveryAllowed(ctx)))) return fail('原会话或投递许可已失效');
    if (payload.replyToEventId && this.isWithdrawn(sessionId, payload.replyToEventId)) return fail('原消息已经撤回');
    if (acc.adapterKind === 'official-sdk' && !payload.replyToEventId) return fail('缺少官方被动回复依据，已阻止主动消息');
    if (ctx?.task && !this.taskManager.claim(ctx.task, !!(payload.imageBase64 || payload.imageLocalPath || payload.videoLocalPath || payload.videoBase64))) return fail('此作品已停止投递或已交给接入端');
    const row: PersistedDedupeReceipts['receipts'][number] = {
      accountId: acc.accountId, botSelfId: acc.botSelfId, adapterKind: acc.adapterKind,
      sessionId, taskId: ctx?.task?.taskId, attemptId: crypto.randomUUID(), status: 'sending', timestamp: Date.now(),
    };
    this.deliveryReceipts.push(row);
    if (this.deliveryReceipts.length > 500) this.deliveryReceipts.shift();
    if (!this.persistDedupeReceipts()) {
      row.status = 'failed';
      if (ctx?.task) this.taskManager.finish(ctx.task, 'failed');
      return fail('无法登记发件状态，已阻止发送');
    }
    let receipt: SendReceipt;
    try {
      const pending = adapter.sendMessage(payload);
      if (ctx?.task) this.emit('task', ctx.task);
      receipt = await pending;
      if (receipt.accepted && !receipt.messageId && !payload.pokeTargetUserId) {
        receipt = { accepted: false, status: 'unknown', detail: '接入端未返回消息编号' };
      }
    } catch {
      receipt = { accepted: false, status: 'unknown', detail: '接入端未返回回执，不自动重发' };
    }
    row.status = receipt.status;
    row.messageId = receipt.messageId;
    if (ctx && receipt.status === 'unknown') ctx.uncertain = true;
    if (ctx?.task) this.taskManager.finish(ctx.task, receipt.status, receipt.messageId);
    this.persistDedupeReceipts();
    return receipt;
  }

  private async deliverOutbound(
    acc: AccountConfig,
    sessionId: string,
    channelType: 'private' | 'group',
    channelId: string,
    text: string,
    tag: StreamDecisionTag,
    mediaBadge?: string,
    opts?: { replyToEventId?: string; quoteMessageId?: string; atUserId?: string },
    ctx?: DeliveryContext,
  ): Promise<SendReceipt> {
    const filtered: SendReceipt = { accepted: false, status: 'failed', detail: '内容已被过滤，未发送' };
    // 兜底硬拦：绝不把静默控制标记（[保持安静] / SILENT / NO_REPLY）原样发到 QQ
    let finalText = text.replace(/(?<![a-z])(?:file:\/\/\/)?[a-z]:[\\/][^\r\n<>"]+|(?:^|\s)\/(?:home|Users|tmp|mnt|var)\/[^\r\n<>"]+/gim, '').trim();
    if (!finalText) return filtered;
    if (/^[\s\[【]*(?:保持安静|SILENT|NO_REPLY)[\]】\s。！!.]*$/i.test(finalText.trim())) {
      return filtered;
    }
    const sessForFilter = this.sessions.get(sessionId);
    if (sessForFilter) {
      const drvForFilter = this.drivers.get(sessForFilter.driverId || acc.driverId) ?? this.drivers.get(acc.driverId);
      if (drvForFilter) {
        const resPrefs = resolveSessionPreferences(acc, sessForFilter, drvForFilter.capabilities);
        const eStyle = resPrefs.emojiStyle.effectiveValue;
        const eFreq = resPrefs.emojiFrequency.effectiveValue;
        if (eStyle === 'custom-only' || eStyle === 'off' || eFreq === 'off') {
          finalText = stripQQFaceTags(finalText);
          if (!finalText) return filtered;
        }
      }
    }

    const nowMs = Date.now();
    const normOut = finalText.trim().replace(/(?<![.。…])。$/, '').trim();
    const dedupeOutKey = `${sessionId}::${opts?.replyToEventId || ''}::${normOut}`;
    const prevOutAt = this.recentOutboundTexts.get(dedupeOutKey);
    if (prevOutAt && nowMs - prevOutAt < 10_000) {
      this.pushDiagnostic({
        accountId: acc.accountId,
        sessionId,
        stage: 'delivery',
        outcome: 'skipped',
        reasonCode: 'DUPLICATE_OUTBOUND_TEXT_SUPPRESSED',
        summary: '10 秒内针对同一消息的重复纯文本外发已拦截',
      });
      return { accepted: true, status: 'accepted', detail: '10 秒内相同文本已发过，自动去重跳过' };
    }
    if (this.recentOutboundTexts.size > 200) {
      for (const [k, t] of this.recentOutboundTexts) {
        if (nowMs - t >= 10_000) this.recentOutboundTexts.delete(k);
      }
    }
    this.recentOutboundTexts.set(dedupeOutKey, nowMs);

    const simulated = acc.adapterKind === 'sandbox';
    const receipt = simulated
      ? { accepted: false, status: 'failed' as const, detail: '沙盒模拟，未向 QQ 发送', messageId: undefined }
      : await this.sendTracked(acc, sessionId, { accountId: acc.accountId, channelType, channelId, text: finalText, ...opts }, ctx);
    const note = receipt.accepted ? 'QQ 接口已接受，消息编号 ' + receipt.messageId :
      simulated ? receipt.detail! : (receipt.status === 'unknown' ? '回执未知，未重发。' : '发送失败。') + (receipt.detail || '');
    if (!simulated && !receipt.accepted) {
      this.pushDiagnostic({ accountId: acc.accountId, sessionId, stage: 'delivery', outcome: receipt.status === 'unknown' ? 'unknown' : 'failed',
        reasonCode: receipt.status === 'unknown' ? 'QQ_SEND_UNKNOWN' : 'QQ_SEND_FAILED', summary: note });
    }
    this.pushStream({
      accountId: acc.accountId, sessionId, direction: 'out', senderId: acc.botSelfId,
      senderName: acc.botDisplayName, text: finalText, mediaBadge, detail: note,
      tag: simulated || receipt.accepted ? tag : receipt.status === 'unknown' ? '回执未知' : '发送失败',
    });
    return { ...receipt, detail: note };
  }

  /** AI 辅助行为诊断：仅抽取最近脱敏状态记录归纳“为什么没回” */
  diagnoseNaturalLanguage(question: string): { answer: string; matchedRecords: DiagnosticRecord[] } {
    const q = question.trim().toLowerCase();
    const matched = this.diagnostics
      .filter((r) => {
        if (!q) return true;
        return (
          r.sessionId.toLowerCase().includes(q) ||
          r.summary.toLowerCase().includes(q) ||
          r.reasonCode.toLowerCase().includes(q) ||
          r.outcome !== 'delivered'
        );
      })
      .slice(-9)
      .reverse();

    if (matched.length === 0) {
      return {
        answer: '最近没有匹配到异常或跳过记录（无匹配片段时不调用模型）。如果仍觉得没收到回复，请先确认实时消息流里有没有收到入站事件。',
        matchedRecords: [],
      };
    }

    const top = matched[0];
    const reasons = Array.from(new Set(matched.map((m) => `「${m.reasonCode}」${m.summary}`))).slice(0, 3);
    const answer = `根据最近 ${matched.length} 条脱敏运行状态（不含聊天正文与凭据）：最直接的原因是 ${top.summary}。相关轨迹：${reasons.join('；')}。`;
    return { answer, matchedRecords: matched };
  }

  // ==================== 辅助判定 ====================

  /** 处理仅限已核实本人可用的 QQ 斜杠命令 */
  private async handleSlashCommand(
    acc: AccountConfig,
    sess: SessionConfig,
    event: IncomingMessageEvent,
    isOwner: boolean,
    cmdText: string,
  ): Promise<{ accepted: boolean; tag: StreamDecisionTag; detail: string } | null> {
    const parts = cmdText.split(/\s+/);
    const cmd = parts[0].toLowerCase();
    const arg = parts.slice(1).join(' ').trim();

    if (!isOwner) {
      const reason = `斜杠命令「${cmd}」仅限已核实本人使用，已忽略 ${event.senderName}(${event.senderId}) 的触发`;
      this.pushStream({
        accountId: acc.accountId,
        sessionId: sess.sessionId,
        direction: 'in',
        senderId: event.senderId,
        senderName: event.senderName,
        text: cmdText,
        tag: '非本人命令拦截',
        detail: reason,
      });
      this.pushDiagnostic({
        accountId: acc.accountId,
        sessionId: sess.sessionId,
        stage: 'gate',
        outcome: 'blocked',
        reasonCode: 'OWNER_COMMAND_DENIED',
        summary: reason,
      });
      return { accepted: false, tag: '非本人命令拦截', detail: reason };
    }

    let reply = '';
    if (cmd === '/new' || cmd === '/新会话') {
      this.resetHostSession(sess.sessionId);
      const drv = this.drivers.get(acc.driverId);
      if (drv?.createHostSession) {
        const res = await this.bindHostSession(sess.sessionId);
        reply = res.ok
          ? `已为你开启全新隔离会话！\n工作区：${acc.workspaceDir}\n新会话 ID：${res.binding?.hostSessionId}`
          : `已重置旧会话绑定（将在你下一句话自动建新会话；即时创建提示：${res.error}）`;
      } else {
        reply = `已重置当前会话的旧绑定，下一句将在工作区（${acc.workspaceDir}）自动开启全新隔离会话。`;
      }
    } else if (cmd === '/status' || cmd === '/状态') {
      const binding = this.hostBindings.get(sess.sessionId);
      const drv = this.drivers.get(acc.driverId);
      reply = [
        `当前会话：${sess.name} (${sess.sessionId})`,
        `开放状态：${sess.open ? '已开放' : '未开放'}`,
        `宿主驱动：${drv?.capabilities.displayName ?? acc.driverId}`,
        `绑定工作区：${acc.workspaceDir}`,
        `绑定宿主会话：${binding?.hostSessionId ?? '未分配（首句自动建）'}`,
        `已聊轮次：${binding?.turnCount ?? 0} 轮`,
      ].join('\n');
    } else if (cmd === '/stop' || cmd === '/中断') {
      reply = await this.stopDelivery(acc, sess, event);
    } else if (cmd === '/bind') {
      if (!arg) {
        reply = '用法：/bind <宿主会话ID>（例如 /bind session-xxxx）';
      } else {
        const res = await this.bindHostSession(sess.sessionId, arg, '本人在 QQ 通过 /bind 手动切换');
        reply = res.ok ? `已将当前会话切换绑定至：${res.binding?.hostSessionId}` : `绑定失败：${res.error}`;
      }
    } else if (cmd === '/close') {
      this.updateSession(sess.sessionId, { open: false });
      reply = `已关闭当前会话「${sess.name}」的开放权限，后续普通消息不再响应。`;
    } else if (cmd === '/isbot' && arg) {
      const qq = arg.replace(/\D/g, '') || arg;
      this.updateSession(sess.sessionId, { botMembers: [...sess.botMembers, qq] });
      reply = `已将 ${qq} 标记为本群机器人（is_bot 降权，防互刷）。`;
    } else if (cmd === '/notbot' && arg) {
      const qq = arg.replace(/\D/g, '') || arg;
      this.updateSession(sess.sessionId, { botMembers: sess.botMembers.filter((id) => id !== qq) });
      reply = `已取消 ${qq} 的机器人标记，恢复正常成员权重。`;
    } else {
      reply = [
        '【本人专属 QQ 命令】',
        '/new - 在绑定工作区下新开一条隔离会话',
        '/status - 查看当前宿主、工作区与会话绑定',
        '/bind <会话ID> - 切换到指定的已有宿主会话',
        '/stop - 中断/停止本会话待发任务',
        '/tasks - 查看本人的原会话作品编号和进度',
        '/edit 编号 完整请求 - 修改未提交作品',
        '/hold 编号 - 停止投递，排队中的作品不再提交',
        '/cancel 编号 - 取消生成并停止投递',
        '/resume 编号 - 继续处理暂停待选的作品',
        '/close - 关闭当前会话开放状态',
        '/isbot <QQ号> / /notbot <QQ号> - 标记或恢复机器人降权',
      ].join('\n');
    }

    this.pushStream({
      accountId: acc.accountId,
      sessionId: sess.sessionId,
      direction: 'in',
      senderId: event.senderId,
      senderName: event.senderName,
      text: cmdText,
      tag: '本人命令执行',
      detail: `已核实本人身份，执行 ${cmd}`,
    });
    this.pushDiagnostic({
      accountId: acc.accountId,
      sessionId: sess.sessionId,
      stage: 'gate',
      outcome: 'passed',
      reasonCode: 'OWNER_COMMAND_OK',
      summary: `本人执行命令 ${cmd}`,
    });
    await this.deliverOutbound(acc, sess.sessionId, event.channelType, event.channelId, reply, '本人命令执行', undefined, {
      replyToEventId: event.eventId,
    });
    return { accepted: true, tag: '本人命令执行', detail: reply };
  }

  private isVerifiedOwner(acc: AccountConfig, channelType: 'private' | 'group', channelId: string, senderId: string): boolean {
    if (channelType === 'private') {
      return acc.ownerBindings.private === senderId;
    }
    const groupOwner = acc.ownerBindings[channelId];
    return groupOwner ? groupOwner === senderId : acc.adapterKind !== 'official-sdk' && acc.ownerBindings.private === senderId;
  }

  /** 统一匹配纯文本句首 `@机器人名`（手打 @ 未选弹窗时）及句首唤醒词（自动剥离句首 @/＠ 并忽略大小写） */
  private matchTextAtOrWakeWord(
    text: string,
    acc: AccountConfig,
    resolved: ResolvedSessionPreferences,
  ): string | null {
    const trimmed = text.trim();
    if (!trimmed) return null;
    const triggers = resolved.triggers.effectiveValue;
    const hasLeadingAt = /^[@＠]/.test(trimmed);
    const stripped = trimmed.replace(/^[@＠\s]+/, '');
    const strippedLower = stripped.toLowerCase();

    if (hasLeadingAt && triggers.atBot && acc.botDisplayName?.trim()) {
      const botName = acc.botDisplayName.trim();
      if (strippedLower.startsWith(botName.toLowerCase())) {
        return `文本 @机器人名「${botName}」触发`;
      }
    }

    if (triggers.wakeWords) {
      const wakeList = resolved.wakeWordList.effectiveValue;
      const matchedWake = wakeList.find((w) => w && w.trim() && strippedLower.startsWith(w.trim().toLowerCase()));
      if (matchedWake) {
        return hasLeadingAt ? `文本 @唤醒词「${matchedWake}」触发` : `句首唤醒词「${matchedWake}」触发`;
      }
    }
    return null;
  }

  private checkTrigger(
    event: IncomingMessageEvent,
    acc: AccountConfig,
    sess: SessionConfig,
    resolved: ResolvedSessionPreferences,
    isOwner: boolean,
  ): { triggered: boolean; reason: string } {
    if (event.channelType === 'private') {
      return { triggered: true, reason: '私聊直接回应' };
    }

    const triggers = resolved.triggers.effectiveValue;
    if (event.mentionsBot && triggers.atBot) return { triggered: true, reason: '@ 点名触发' };
    if (event.repliesToBot && triggers.replyBot) return { triggered: true, reason: '回复机器人触发' };
    if (event.isPoke && triggers.poke) return { triggered: true, reason: '戳一戳触发' };

    const emptyKey = `${sess.sessionId}::${event.senderId}`;
    const emptyUntil = this.emptyAtWindows.get(emptyKey);
    if (emptyUntil && emptyUntil > Date.now()) {
      this.emptyAtWindows.delete(emptyKey);
      return { triggered: true, reason: '空 @ 后的同一人补句命中' };
    }

    const textHit = this.matchTextAtOrWakeWord(event.text, acc, resolved);
    if (textHit) {
      return { triggered: true, reason: textHit };
    }

    // 本人引用本群文字明确要求创作可免点名
    if (isOwner && event.quotedMessage && event.quotedMessage.channelId === sess.channelId && detectCreativeDelegationIntent(event.text)) {
      return { triggered: true, reason: '本人引用本群原文发起创作（免点名）' };
    }

    // 连续交流跟聊窗口（仅限刚刚得到回复的同一人；若对方明显转去 @ 别人、回复别人或称呼群主/老大等第三方，立刻避让不抢话）
    const mode = resolved.participationMode.effectiveValue;
    if (mode === 'continuous' || mode === 'natural') {
      const follow = this.followUps.get(sess.sessionId);
      if (follow && follow.speakerId === event.senderId && !event.quoteRequested && !event.quotedMessage &&
          follow.topic === topicKey(event.text, resolved) && follow.expiresAt > Date.now() && follow.remainingTurns > 0) {
        if (this.isAddressingThirdParty(event, acc, resolved)) {
          return { triggered: false, reason: '对方正在 @/回复其他人或称呼第三方（如老大/群主），跟聊窗口自动避让' };
        }
        this.followedUp.add(event);
        follow.remainingTurns -= 1;
        return { triggered: true, reason: `连续交流跟聊窗口命中（剩余 ${follow.remainingTurns} 轮）` };
      }
    }

    return { triggered: false, reason: '群聊未命中 @、回复、唤醒词或本人跟聊窗口' };
  }

  private isAddressingThirdParty(
    event: IncomingMessageEvent,
    acc: AccountConfig,
    resolved: ResolvedSessionPreferences,
  ): boolean {
    if (event.mentionsBot || event.repliesToBot) return false;
    if (event.mentionsOtherUser || event.repliesToOtherUser) return true;
    const text = (event.text || '').trim();
    if (!text) return false;
    // 若明确点了机器人的名字或唤醒词，不算第三方
    if (this.matchTextAtOrWakeWord(text, acc, resolved)) return false;
    // 文本里手打 @其他人（例如 "@爀曦hylight. ..."）
    if (/^@[^\s@]{1,24}/.test(text)) return true;
    // 明显在称呼群主 / 管理 / 老大 / 大佬等第三方角色（且不在机器人唤醒词里）
    if (/(?:不好意思|抱歉|谢谢|感谢|问下|请教|辛苦|收到|好的|明白|对不起|打扰了?)\s*(?:老大|群主|管理(?:员)?|大佬|版主|群管)|(?:^|[，,。！？!\s])(?:老大|群主|管理员|群管)(?:[，,。！？!~\s]|$)/.test(text)) {
      return true;
    }
    return false;
  }

  private isInDndWindow(startHHMM: string, endHHMM: string): boolean {
    const formatter = new Intl.DateTimeFormat('en-GB', {
      timeZone: this.timezone,
      hour: '2-digit',
      minute: '2-digit',
      hour12: false,
    });
    const current = formatter.format(new Date());
    if (startHHMM <= endHHMM) {
      return current >= startHHMM && current < endHHMM;
    }
    return current >= startHHMM || current < endHHMM;
  }

  private skipWithReason(
    acc: AccountConfig,
    sessionId: string,
    event: IncomingMessageEvent,
    tag: StreamDecisionTag,
    reasonCode: string,
    detail: string,
  ): { accepted: false; tag: StreamDecisionTag; detail: string } {
    this.pushStream({
      accountId: acc.accountId,
      sessionId,
      direction: 'in',
      senderId: event.senderId,
      senderName: event.senderName,
      text: event.text,
      tag,
      detail,
    });
    this.pushDiagnostic({
      accountId: acc.accountId,
      sessionId,
      stage: 'gate',
      outcome: 'skipped',
      reasonCode,
      summary: detail,
    });
    return { accepted: false, tag, detail };
  }

  private pushStream(item: Omit<LiveStreamItem, 'id' | 'timestamp'>): void {
    if (!this.liveStreamEnabled) return;
    const entry: LiveStreamItem = {
      id: `msg_${crypto.randomBytes(4).toString('hex')}`,
      timestamp: Date.now(),
      ...item,
    };
    this.liveStream.push(entry);
    if (this.liveStream.length > this.liveStreamMaxItems) {
      this.liveStream.shift();
    }
    this.emit('stream', entry);
  }

  private pushDiagnostic(rec: Omit<DiagnosticRecord, 'id' | 'timestamp'>): void {
    const entry: DiagnosticRecord = {
      id: `diag_${crypto.randomBytes(4).toString('hex')}`,
      timestamp: Date.now(),
      ...rec,
    };
    this.diagnostics.push(entry);
    if (this.diagnostics.length > 400) {
      this.diagnostics.shift();
    }
    this.emit('diagnostic', entry);
  }
}
