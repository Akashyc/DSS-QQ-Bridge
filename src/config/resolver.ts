import type {
  AccountConfig,
  ConfigSource,
  HostCapabilityManifest,
  ResolvedField,
  ResolvedSessionPreferences,
  SessionConfig,
  SessionPreferences,
} from '../types/protocol.js';
import { SESSION_TEMPLATES } from './templates.js';

/**
 * 三层配置继承解析器：单会话例外 → 会话模板 → 账号默认值
 * 同时叠加上下文能力核验（宿主能力矩阵 + 平台接入能力 + 账号资源许可），
 * 为 UI 提供「本群选择 / 来源 / 当前实际效果与降级原因」三栏展示。
 */
export function resolveSessionPreferences(
  account: AccountConfig,
  session: SessionConfig,
  hostCaps: HostCapabilityManifest,
): ResolvedSessionPreferences {
  const accountDefaults =
    session.channelType === 'private' ? account.defaults.private : account.defaults.group;
  const template = session.templateId ? SESSION_TEMPLATES[session.templateId] : undefined;

  const resolveField = <K extends keyof SessionPreferences>(key: K): ResolvedField<SessionPreferences[K]> => {
    const overrideVal = session.overrides[key];
    let value: SessionPreferences[K];
    let source: ConfigSource;
    let sourceLabel: string;

    if (overrideVal !== undefined) {
      value = overrideVal as SessionPreferences[K];
      source = 'session-override';
      sourceLabel = '本会话单独设置';
    } else if (template && template.values[key] !== undefined) {
      value = template.values[key] as SessionPreferences[K];
      source = 'template';
      sourceLabel = `来自模板「${template.name}」`;
    } else {
      value = accountDefaults[key];
      source = 'account-default';
      sourceLabel = session.channelType === 'private' ? '账号私聊默认' : '账号群聊默认';
    }

    return {
      value,
      source,
      sourceLabel,
      effectiveValue: value,
    };
  };

  const resolved: ResolvedSessionPreferences = {
    participationMode: resolveField('participationMode'),
    triggers: resolveField('triggers'),
    wakeWordList: resolveField('wakeWordList'),
    emptyAtWaitSec: resolveField('emptyAtWaitSec'),
    waitMode: resolveField('waitMode'),
    baseWaitSec: resolveField('baseWaitSec'),
    incompleteExtraWaitSec: resolveField('incompleteExtraWaitSec'),
    maxMergeWaitSec: resolveField('maxMergeWaitSec'),
    followUpWindowSec: resolveField('followUpWindowSec'),
    followUpMaxTurns: resolveField('followUpMaxTurns'),
    naturalWindowSec: resolveField('naturalWindowSec'),
    naturalMaxMsgs: resolveField('naturalMaxMsgs'),
    naturalIntervalMin: resolveField('naturalIntervalMin'),
    naturalTopics: resolveField('naturalTopics'),
    naturalActivityLevel: resolveField('naturalActivityLevel'),
    naturalAvoidPeerChat: resolveField('naturalAvoidPeerChat'),
    naturalDebounceSec: resolveField('naturalDebounceSec'),
    naturalLightStyle: resolveField('naturalLightStyle'),
    reactionOnMention: resolveField('reactionOnMention'),
    reactionEmojiId: resolveField('reactionEmojiId'),
    multiStepReply: resolveField('multiStepReply'),

    quoteOriginal: resolveField('quoteOriginal'),
    atSender: resolveField('atSender'),
    longText: resolveField('longText'),
    emojiStyle: resolveField('emojiStyle'),
    emojiFrequency: resolveField('emojiFrequency'),
    stickerCooldownSec: resolveField('stickerCooldownSec'),
    voiceReply: resolveField('voiceReply'),
    voiceWithText: resolveField('voiceWithText'),
    voiceShortMaxChars: resolveField('voiceShortMaxChars'),
    imageReply: resolveField('imageReply'),
    asrAutoTranscribe: resolveField('asrAutoTranscribe'),
    visionAutoUnderstand: resolveField('visionAutoUnderstand'),
    nativeMarkdown: resolveField('nativeMarkdown'),
    pokeBack: resolveField('pokeBack'),
    offloadCreativeToSubagent: resolveField('offloadCreativeToSubagent'),

    webSearchEnabled: resolveField('webSearchEnabled'),
    imageGenEnabled: resolveField('imageGenEnabled'),
    videoGenEnabled: resolveField('videoGenEnabled'),
    dndEnabled: resolveField('dndEnabled'),
    dndStart: resolveField('dndStart'),
    dndEnd: resolveField('dndEnd'),
    rateLimitPerMinute: resolveField('rateLimitPerMinute'),
  };

  // --- 叠加宿主驱动能力与接入端能力核验（保留原选择，明确标注实际效果与降级原因） ---

  if (resolved.multiStepReply.value && !hostCaps.supportsIntermediateSteps) {
    resolved.multiStepReply.effectiveValue = false;
    resolved.multiStepReply.degradedReason = `当前宿主「${hostCaps.displayName}」不支持中间过程事件，自动降级为完整后回复`;
  }

  if (
    session.channelType === 'group' &&
    resolved.participationMode.value === 'natural' &&
    !account.capabilities.canReceivePlainGroupMsg
  ) {
    resolved.participationMode.effectiveValue = 'mention';
    resolved.participationMode.degradedReason = '当前接入仅上报 @ 事件，自然参与不可用，降级为点名回应';
  }

  if (resolved.voiceReply.value !== 'off') {
    if (!account.capabilities.canSendVoice) {
      resolved.voiceReply.effectiveValue = 'off';
      resolved.voiceReply.degradedReason = '当前接入通道不支持发语音，暂回文字';
    }
  }

  if (resolved.nativeMarkdown.value && !account.capabilities.supportsNativeMarkdown) {
    resolved.nativeMarkdown.effectiveValue = false;
    resolved.nativeMarkdown.degradedReason = '当前账号未获准原生 Markdown，自动降级纯文本';
  }

  if (resolved.pokeBack.value && !account.capabilities.supportsPoke) {
    resolved.pokeBack.effectiveValue = false;
    resolved.pokeBack.degradedReason = '当前接入通道不支持戳一戳动作';
  }

  if (resolved.reactionOnMention.value && account.adapterKind === 'official-sdk') {
    resolved.reactionOnMention.effectiveValue = false;
    resolved.reactionOnMention.degradedReason = '腾讯官方 QQ 机器人暂不支持给群消息贴表情回应';
  }

  if (
    (resolved.emojiStyle.value === 'custom-only' || resolved.emojiStyle.value === 'both') &&
    !account.capabilities.canSendImage
  ) {
    resolved.emojiStyle.effectiveValue = resolved.emojiStyle.value === 'both' ? 'official-only' : 'off';
    resolved.emojiStyle.degradedReason = '当前接入通道不支持发图，已自动关闭自定义表情包';
  }

  if (resolved.emojiStyle.effectiveValue === 'off' && resolved.emojiFrequency.value !== 'off') {
    resolved.emojiFrequency.effectiveValue = 'off';
    resolved.emojiFrequency.degradedReason = '已关闭本会话所有表情，频率自动降为关闭';
  }

  if (resolved.imageGenEnabled.value) {
    if (!account.capabilities.approvedImageWorkflow) {
      resolved.imageGenEnabled.effectiveValue = false;
      resolved.imageGenEnabled.degradedReason = '未绑定本机获准生图工作流';
    } else if (!account.capabilities.canSendImage) {
      resolved.imageGenEnabled.effectiveValue = false;
      resolved.imageGenEnabled.degradedReason = '当前接入通道不支持发图';
    }
  }

  if (resolved.videoGenEnabled.value) {
    if (!account.capabilities.approvedVideoWorkflow) {
      resolved.videoGenEnabled.effectiveValue = false;
      resolved.videoGenEnabled.degradedReason = '未绑定本机获准视频工作流';
    } else if (!account.capabilities.canSendVideo) {
      resolved.videoGenEnabled.effectiveValue = false;
      resolved.videoGenEnabled.degradedReason = '当前接入通道不支持发视频';
    }
  }

  return resolved;
}
