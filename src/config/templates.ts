import type { SessionPreferences, TemplateId } from '../types/protocol.js';

export interface SessionTemplateDefinition {
  id: TemplateId;
  name: string;
  description: string;
  applicableTo: Array<'private' | 'group'>;
  values: Partial<SessionPreferences>;
}

/** 账号级默认偏好（私聊） */
export const DEFAULT_PRIVATE_PREFERENCES: SessionPreferences = {
  participationMode: 'continuous',
  triggers: {
    atBot: true,
    replyBot: true,
    wakeWords: false,
    poke: true,
  },
  wakeWordList: [],
  emptyAtWaitSec: 10,
  waitMode: 'adaptive',
  baseWaitSec: 3,
  incompleteExtraWaitSec: 8,
  maxMergeWaitSec: 30,
  followUpWindowSec: 90,
  followUpMaxTurns: 2,
  naturalWindowSec: 180,
  naturalMaxMsgs: 10,
  naturalIntervalMin: 1,
  naturalTopics: [],
  naturalActivityLevel: 'casual',
  naturalAvoidPeerChat: true,
  naturalDebounceSec: 5,
  naturalLightStyle: true,
  reactionOnMention: false,
  reactionEmojiId: '128064',
  multiStepReply: true,

  quoteOriginal: false,
  atSender: false,
  longText: 'single',
  emojiStyle: 'both',
  emojiFrequency: 'normal',
  stickerCooldownSec: 0,
  voiceReply: 'off',
  voiceWithText: 'auto',
  voiceShortMaxChars: 45,
  imageReply: 'off',
  asrAutoTranscribe: false,
  visionAutoUnderstand: false,
  nativeMarkdown: true,
  pokeBack: true,
  offloadCreativeToSubagent: true,

  webSearchEnabled: true,
  imageGenEnabled: false,
  videoGenEnabled: false,
  dndEnabled: false,
  dndStart: '23:00',
  dndEnd: '07:00',
  rateLimitPerMinute: 0,
};

/** 账号级默认偏好（群聊） */
export const DEFAULT_GROUP_PREFERENCES: SessionPreferences = {
  ...DEFAULT_PRIVATE_PREFERENCES,
  participationMode: 'continuous',
  quoteOriginal: true,
  atSender: false,
  waitMode: 'adaptive',
  baseWaitSec: 3,
  incompleteExtraWaitSec: 10,
  maxMergeWaitSec: 40,
  reactionOnMention: true,
};

/** 五种预设会话模板（对应架构设计文档） */
export const SESSION_TEMPLATES: Record<TemplateId, SessionTemplateDefinition> = {
  'private-companion': {
    id: 'private-companion',
    name: '私人陪伴',
    description: '本人私聊直接回应，支持短句语音、随回复配图与公开检索',
    applicableTo: ['private'],
    values: {
      participationMode: 'continuous',
      emojiStyle: 'both',
      emojiFrequency: 'frequent',
      voiceReply: 'short-auto',
      imageReply: 'auto',
      webSearchEnabled: true,
      longText: 'single',
      quoteOriginal: false,
      multiStepReply: true,
    },
  },
  'close-group': {
    id: 'close-group',
    name: '熟人群聊',
    description: '连续交流，明确要求时可发语音和已有配图，公开检索开启',
    applicableTo: ['group'],
    values: {
      participationMode: 'continuous',
      voiceReply: 'explicit',
      imageReply: 'explicit',
      webSearchEnabled: true,
      longText: 'single',
      quoteOriginal: true,
      multiStepReply: true,
    },
  },
  'normal-group': {
    id: 'normal-group',
    name: '普通群聊',
    description: '连续交流，语音与配图关闭，仅保留文字与公开检索',
    applicableTo: ['group'],
    values: {
      participationMode: 'continuous',
      voiceReply: 'off',
      imageReply: 'off',
      webSearchEnabled: true,
      longText: 'single',
      quoteOriginal: true,
    },
  },
  'work-assistant': {
    id: 'work-assistant',
    name: '工作助手',
    description: '群里仅点名回应，长文按语义分段，关闭语音与娱乐配图',
    applicableTo: ['private', 'group'],
    values: {
      participationMode: 'mention',
      emojiStyle: 'official-only',
      emojiFrequency: 'rare',
      voiceReply: 'off',
      imageReply: 'off',
      webSearchEnabled: true,
      longText: 'segmented',
      multiStepReply: true,
    },
  },
  'fully-silent': {
    id: 'fully-silent',
    name: '完全静默',
    description: '不提交聊天、不发消息、不启动新任务（本人叫停仍生效）',
    applicableTo: ['private', 'group'],
    values: {
      participationMode: 'silent',
      emojiStyle: 'off',
      emojiFrequency: 'off',
      voiceReply: 'off',
      imageReply: 'off',
      webSearchEnabled: false,
      multiStepReply: false,
    },
  },
};
