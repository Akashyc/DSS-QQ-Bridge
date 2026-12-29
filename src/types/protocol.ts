/**
 * DSS-QQ-Bridge 核心协议与数据结构
 * 严格对应 DSS-Soul-Docs/02-业务模块/07-QQ桥接/架构设计.md
 */

export type AdapterKind = 'sandbox' | 'onebot-v11' | 'official-sdk';
export type MediaDeliveryMode = 'local-path' | 'upload-base64';
export type ChannelType = 'private' | 'group';
export type GroupParticipationMode = 'silent' | 'mention' | 'continuous' | 'natural';
export type NaturalActivityLevel = 'lurker' | 'casual' | 'lively';
export type WaitMode = 'adaptive' | 'fixed' | 'immediate';
export type VoiceReplyPolicy = 'off' | 'explicit' | 'short-auto';
export type VoiceWithTextPolicy = 'auto' | 'voice-only' | 'both';
export type ImageReplyPolicy = 'off' | 'explicit' | 'auto';
export type EmojiStylePolicy = 'both' | 'custom-only' | 'official-only' | 'off';
export type EmojiFrequencyPolicy = 'off' | 'rare' | 'normal' | 'frequent' | 'always';
export type LongTextPolicy = 'single' | 'segmented';
export type PermissionAudience = 'owner-only' | 'selected' | 'allowed-members';
export type TemplateId =
  | 'private-companion'
  | 'close-group'
  | 'normal-group'
  | 'work-assistant'
  | 'fully-silent';

/** 宿主驱动能力声明矩阵 */
export interface HostCapabilityManifest {
  driverId: string;
  hostType: 'dsh' | 'codex' | 'cli-generic';
  displayName: string;
  runtimeKind: 'persistent' | 'ephemeral-cli';
  supportsIntermediateSteps: boolean;
  supportsNativeCancel: boolean;
  supportsNativeMultimodal: boolean;
  toolExecutionMode: 'host-mcp' | 'bridge-structured';
  notes: string;
}

/** 宿主驱动 5 个最小接口的标准结构 */
export interface HostProbeResult {
  online: boolean;
  authenticated: boolean;
  agentReady: boolean;
  soulReady: boolean;
  capabilities: HostCapabilityManifest;
  reason?: string;
}

export interface HostTurnInput {
  sessionKey: string;
  /** 本轮关联编号，不携带身份和权限。桥根据登记记录复核真实来源。 */
  deliveryId?: string;
  channelType: ChannelType;
  channelId: string;
  channelName: string;
  speakerId: string;
  speakerDisplayName: string;
  /** 本人自定义称呼（可选，如「阿尼姆斯」）；留空时本人不传 QQ 网名，交给宿主按默认称呼回应 */
  ownerDisplayName?: string;
  isOwner: boolean;
  messages: Array<{
    messageId: string;
    text: string;
    timestamp: number;
    mediaType?: 'image' | 'voice';
    transcriptOrCaption?: string;
    mediaLocalPath?: string;
    mediaMimeType?: string;
    mediaUrl?: string;
  }>;
  /** 已获准且在大小上限内的入站图片（支持宿主原生多模态直喂） */
  images?: Array<{
    localPath?: string;
    url?: string;
    mimeType?: string;
  }>;
  quotedMessage?: {
    messageId: string;
    senderName: string;
    text: string;
    verifiedSameGroup: boolean;
    mediaLocalPath?: string;
    mediaMimeType?: string;
    mediaUrl?: string;
  };
  /** 同群近期公开上下文（供 Agent 理解前几句群友聊天与语音转写，严格同群隔离） */
  recentContext?: Array<{
    senderName: string;
    text: string;
    timestamp: number;
    isBot?: boolean;
  }>;
  /** 是否为「自然参与」无点名插话机会（允许 Agent 自主判断回复 [保持安静]） */
  isNaturalChimeIn?: boolean;
  /** 自然参与元数据（活跃度档位、轻互动风格与最新消息 ID，供只贴表情/只发表情包使用） */
  naturalMeta?: {
    activityLevel: NaturalActivityLevel;
    lightStyle: boolean;
    latestMessageId?: string;
  };
  /** 检测到画图/改图/视频等重创作委托时，要求主会话派发给后台子代理执行的强约束指令 */
  creativeSubagentHint?: string;
  allowedCapabilities: {
    voice: boolean;
    imagePicker: boolean;
    webSearch: boolean;
    imageGen: boolean;
    videoGen: boolean;
  };
  /** 当前会话生效的表情类型与频率策略（传给宿主按会话动态生效） */
  emojiPolicy?: {
    style: EmojiStylePolicy;
    frequency: EmojiFrequencyPolicy;
    stickerCooldownSec: number;
  };
  soulId?: string;
  allowIntermediateSteps: boolean;
  onIntermediateStep?: (transitionText: string) => void;
}

export interface HostActionRequest {
  type: 'web-search' | 'image-gen' | 'video-gen' | 'send-sticker';
  prompt: string;
  assetTag?: string;
}

export interface HostMediaAttachment {
  kind: 'voice' | 'image' | 'video';
  localPath?: string;
  base64?: string;
}

export interface HostTurnResult {
  turnId: string;
  status: 'completed' | 'cancelled' | 'failed';
  replyText?: string;
  voiceShortLine?: string;
  stickerId?: string;
  mediaFiles?: HostMediaAttachment[];
  actionRequest?: HostActionRequest;
  staySilent?: boolean;
  error?: string;
}

/** 会话可继承偏好（4 组核心流畅度配置） */
export interface SessionPreferences {
  // 2. 对话节奏
  participationMode: GroupParticipationMode;
  triggers: {
    atBot: boolean;
    replyBot: boolean;
    wakeWords: boolean;
    poke: boolean;
  };
  wakeWordList: string[];
  emptyAtWaitSec: number;
  waitMode: WaitMode;
  baseWaitSec: number;
  incompleteExtraWaitSec: number;
  maxMergeWaitSec: number;
  followUpWindowSec: number;
  followUpMaxTurns: number;
  naturalWindowSec: number;
  naturalMaxMsgs: number;
  naturalIntervalMin: number;
  /** 自然参与关注话题词白名单（非空时命中任一话题词才顺嘴搭话；留空按疑问/互动语气轻判断） */
  naturalTopics: string[];
  /** 自然参与活跃度人格档位：潜水观察 / 熟人群友 / 气氛担当 */
  naturalActivityLevel: NaturalActivityLevel;
  /** 群友互相 @ 或一对一回复他人时自动避让不抢话 */
  naturalAvoidPeerChat: boolean;
  /** 自然插话静音防抖秒数（等大家聊完一小波停顿后再看完整上下文插话，0=不防抖） */
  naturalDebounceSec: number;
  /** 自然插话轻量化风格（不贴「收到」、不强引用、允许只发表情包/贴表情、短气泡去句末硬句号） */
  naturalLightStyle: boolean;
  /** 触发接话时立刻给原消息贴一个 QQ 表情确认收到（如 👀 / ✨） */
  reactionOnMention: boolean;
  reactionEmojiId: string;
  multiStepReply: boolean;

  // 3. 表达与理解
  quoteOriginal: boolean;
  atSender: boolean;
  longText: LongTextPolicy;
  /** 允许使用的表情类型：全部 / 仅自定义表情库 / 仅 QQ 官方小黄脸 / 关闭 */
  emojiStyle: EmojiStylePolicy;
  /** 发送表情频率档位：关闭 / 偶尔 / 适中 / 高频 / 每轮都带 */
  emojiFrequency: EmojiFrequencyPolicy;
  /** 自定义表情包最短冷却间隔秒数（0 表示不限冷却，用于防止连续斗图刷屏） */
  stickerCooldownSec: number;
  voiceReply: VoiceReplyPolicy;
  /** 本轮已发送 QQ 语音条时是否同时发送文字：auto=短句去重只留语音(长文/代码保留文字) / voice-only=仅发语音 / both=语音文字同发 */
  voiceWithText: VoiceWithTextPolicy;
  voiceShortMaxChars: number;
  imageReply: ImageReplyPolicy;
  asrAutoTranscribe: boolean;
  visionAutoUnderstand: boolean;
  nativeMarkdown: boolean;
  pokeBack: boolean;
  /** 遇到画图、改图、超分、做视频等重创作请求时，要求主会话立刻派发给后台子代理执行，避免堵塞主聊天会话 */
  offloadCreativeToSubagent: boolean;

  // 4. 边界与环境
  webSearchEnabled: boolean;
  imageGenEnabled: boolean;
  videoGenEnabled: boolean;
  dndEnabled: boolean;
  dndStart: string; // HH:mm
  dndEnd: string; // HH:mm
  rateLimitPerMinute: number; // 0 = 不附加本地限制
}

/** 单会话例外覆盖：undefined 表示“跟随上层” */
export type SessionPreferenceOverrides = Partial<{
  [K in keyof SessionPreferences]: SessionPreferences[K] | undefined;
}>;

export type ConfigSource = 'session-override' | 'template' | 'account-default';

export interface ResolvedField<T> {
  value: T;
  source: ConfigSource;
  sourceLabel: string;
  effectiveValue: T;
  degradedReason?: string;
}

export type ResolvedSessionPreferences = {
  [K in keyof SessionPreferences]: ResolvedField<SessionPreferences[K]>;
};

export interface HostSessionBinding {
  sessionId: string; // e.g. "group:10001"
  accountId: string;
  driverId: string;
  hostSessionId: string | null;
  /** 宿主会话的可读标题（如「QQ 私聊」「QQ 群聊」），界面优先展示名称而非 ID */
  hostSessionTitle?: string;
  isolated: boolean;
  boundAt: number | null;
  lastTurnAt: number | null;
  turnCount: number;
  status: 'bound' | 'pending-first-turn' | 'unbound';
  note?: string;
}

export interface LocalDshProfileInfo {
  name: string;
  path: string;
  exists: boolean;
}

export interface RuleSimulationInput {
  sessionId: string;
  senderRole: 'owner' | 'friend' | 'bot' | 'blocked';
  text: string;
  mentionsBot: boolean;
  repliesToBot: boolean;
  inFollowUpWindow: boolean;
  hasSameGroupQuote: boolean;
  onlyAtEvents?: boolean;
  /** 虚构成员与消息顺序仅用于本次预演。引用按从 1 开始的行号选择。 */
  senderKey?: string;
  elapsedSec?: number;
  quoteStep?: number;
  targetSessionId?: string;
  mentionsOtherUser?: boolean;
}

export interface RuleSimulationRound {
  step: number;
  conflict: string;
  results: Array<RuleSimulationResult & { sessionId: string; botName: string }>;
}

export interface RuleSimulationResult {
  bridgeDecision: { allowed: boolean; tag: string; reason: string };
  hostPayloadPreview: string;
  taskAndDeliveryPreview: string;
}

export interface SessionConfig {
  sessionId: string; // accountId:channelType:channelId
  accountId: string;
  channelType: ChannelType;
  channelId: string;
  name: string;
  /** 本机备注名（仅用于查找与展示，不改 QQ 名片） */
  remark?: string;
  /** 本机分组标签（如 常用群 / 好友 / 测试） */
  groupTag?: string;
  /** 是否置顶收藏 */
  favorite?: boolean;
  /** 可选：为当前会话单独指定宿主驱动（留空表示跟随账号默认宿主，实现同一 QQ 号不同群连不同宿主） */
  driverId?: string;
  open: boolean;
  paused: boolean;
  templateId: TemplateId | null;
  overrides: SessionPreferenceOverrides;
  memberScope: 'all' | 'selected';
  allowedMembers: string[];
  blockedMembers: string[];
  botMembers: string[]; // is_bot 降权名单
  permissions: {
    voice: PermissionAudience;
    imagePicker: PermissionAudience;
    webSearch: PermissionAudience;
    // 生图与视频硬性限定仅本人，不可放宽
    imageGen: 'owner-only';
    videoGen: 'owner-only';
  };
}

export interface PendingGroupApproval {
  requestId: string;
  accountId: string;
  channelId: string;
  groupName: string;
  requestedBy: string;
  requestedAt: number;
  status: 'pending' | 'approved' | 'rejected';
}

export interface OwnerBindChallenge {
  code: string;
  accountId: string;
  expiresAt: number;
  used: boolean;
}

export interface AccountConfig {
  accountId: string;
  remark: string;
  adapterKind: AdapterKind;
  botSelfId: string;
  botDisplayName: string;
  connected: boolean;
  paused: boolean;
  driverId: string;
  /** 绑定的宿主工作区 ID（来自宿主工作区列表）与展示名称 */
  workspaceId?: string;
  workspaceName?: string;
  /** 绑定的宿主工作区绝对路径：自动建会话与 /new 命令将在此工作区下创建隔离会话 */
  workspaceDir: string;
  /** 重启或掉线后是否自动按已保存配置重连 */
  autoReconnect?: boolean;
  agentName: string;
  soulId: string | null;
  /** 本人称呼（可选，如「阿尼姆斯」）；留空时本人发消息不带 QQ 网名，让 Agent 沿用对你的习惯称呼 */
  ownerDisplayName?: string;
  ownerBindings: Record<string, string>; // key: "private" or groupId -> owner userId
  officialSdkConfig?: {
    appId: string;
    hasSecret: boolean;
    sandboxMode: boolean;
  };
  onebotConfig?: {
    wsUrl: string;
    accessToken?: string;
    expectedBotId: string;
    mediaDeliveryMode: MediaDeliveryMode;
  };
  defaults: {
    private: SessionPreferences;
    group: SessionPreferences;
  };
  capabilities: {
    canReceivePlainGroupMsg: boolean;
    canSendVoice: boolean;
    canSendImage: boolean;
    canSendVideo: boolean;
    supportsNativeMarkdown: boolean;
    supportsPoke: boolean;
    approvedVoiceName: string | null;
    approvedImageWorkflow: string | null;
    approvedVideoWorkflow: string | null;
  };
}

export interface IncomingMessageEvent {
  eventId: string;
  accountId: string;
  adapterKind: AdapterKind;
  channelType: ChannelType;
  channelId: string;
  channelName: string;
  senderId: string;
  senderName: string;
  senderIsBotHint?: boolean;
  text: string;
  mentionsBot: boolean;
  repliesToBot: boolean;
  /** 本条消息是否 @ 了群内其他成员（非机器人、非 @全体），用于自然参与避让不抢话 */
  mentionsOtherUser?: boolean;
  /** 本条消息是否回复了群内其他成员（非机器人），用于自然参与避让不抢话 */
  repliesToOtherUser?: boolean;
  isPoke?: boolean;
  mediaType?: 'image' | 'voice';
  mediaSizeBytes?: number;
  mediaDescription?: string;
  mediaUrl?: string;
  mediaFile?: string;
  mediaLocalPath?: string;
  mediaMimeType?: string;
  isStickerHint?: boolean;
  quotedMessage?: {
    accountId?: string;
    channelType?: ChannelType;
    messageId: string;
    senderId: string;
    senderName: string;
    text: string;
    channelId: string;
    mediaLocalPath?: string;
    mediaMimeType?: string;
    mediaUrl?: string;
  };
  /** QQ 确实带有引用段，即使接入端无法核实原消息也要保留这个事实。 */
  quoteRequested?: boolean;
  timestamp: number;
  isBackfill?: boolean;
}

export type StreamDecisionTag =
  | '已接话'
  | '等待连发'
  | '未开放跳过'
  | '未点名跳过'
  | '机器人降权'
  | '免打扰拦截'
  | '限频拦截'
  | '已急停拦截'
  | '本人绑定核验'
  | '本人命令执行'
  | '非本人命令拦截'
  | '群放行申请'
  | '本人叫停投递'
  | '过渡句已发'
  | '回复已发'
  | '发送失败'
  | '回执未知'
  | '重任务排队';

export interface LiveStreamItem {
  id: string;
  timestamp: number;
  accountId: string;
  sessionId: string;
  direction: 'in' | 'out' | 'system';
  senderId: string;
  senderName: string;
  text: string;
  tag: StreamDecisionTag;
  detail?: string;
  mediaBadge?: string;
}

export interface DiagnosticRecord {
  id: string;
  timestamp: number;
  accountId: string;
  sessionId: string;
  stage: 'ingest' | 'gate' | 'pacing' | 'host' | 'task' | 'delivery';
  outcome: 'passed' | 'skipped' | 'blocked' | 'delivered' | 'failed' | 'cancelled' | 'unknown';
  reasonCode: string;
  summary: string;
  latencyMs?: number;
}

export type CreativeTaskType = 'image-gen' | 'video-gen';
export type CreativeTaskProgress = 'queued' | 'submitted' | 'running' | 'completed' | 'failed' | 'cancelled' | 'cancel-requested';
export type DeliveryStatus = 'pending' | 'paused-ambiguous' | 'cancelled' | 'sending' | 'accepted' | 'failed' | 'simulated' | 'unknown';

export interface CreativeTask {
  taskId: string;
  origin: 'simulation' | 'delegated';
  sourceEventIds: string[];
  replyToEventId?: string;
  quoteEventId?: string;
  messageId?: string;
  accountId: string;
  sessionId: string;
  channelType: ChannelType;
  channelId: string;
  initiatorId: string;
  type: CreativeTaskType;
  prompt: string;
  progress: CreativeTaskProgress;
  deliveryStatus: DeliveryStatus;
  createdAt: number;
  updatedAt: number;
  outputSummary?: string;
  cancelReason?: string;
  cancelGenerationDetail?: string;
  selectedVersion?: string;
}

export interface StickerItem {
  id: string;
  name: string;
  character: string;
  emotion: string;
  tags: string[];
  emojiPreview: string;
  /** 本机保存的真实自定义表情图片路径（.png / .jpg / .gif / .webp） */
  filePath?: string;
  sourceSessionId?: string;
  createdAt?: number;
}

export interface HostMigrationDiff {
  fromDriver: HostCapabilityManifest;
  toDriver: HostCapabilityManifest;
  preservedSessionsCount: number;
  degradedFeatures: Array<{ feature: string; reason: string }>;
  unlockedFeatures: Array<{ feature: string; note: string }>;
  requiresReconfirm: string[];
}
