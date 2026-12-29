import type { ChannelType, IncomingMessageEvent } from '../types/protocol.js';

export interface OutboundMessagePayload {
  accountId: string;
  channelType: ChannelType;
  channelId: string;
  text: string;
  quoteMessageId?: string;
  atUserId?: string;
  replyToEventId?: string; // 官方 QQ 被动回复依据 msg_id
  imageLocalPath?: string;
  imageBase64?: string;
  /** 标记为自定义表情包发送（OneBot 附加 sub_type=1） */
  isSticker?: boolean;
  voiceLocalPath?: string;
  voiceBase64?: string;
  videoLocalPath?: string;
  videoBase64?: string;
  useNativeMarkdown?: boolean;
  pokeTargetUserId?: string;
}

export interface SendReceipt {
  accepted: boolean;
  messageId?: string;
  status: 'accepted' | 'failed' | 'unknown';
  detail?: string;
}

export interface RosterEntry {
  channelType: ChannelType;
  channelId: string;
  name: string;
  memberCount?: number;
}

export interface QQAdapter {
  readonly kind: 'sandbox' | 'onebot-v11' | 'official-sdk';
  connect(): Promise<{ ok: boolean; botSelfId?: string; botNickname?: string; detail?: string }>;
  disconnect(): Promise<void>;
  isConnected(): boolean;
  fetchRoster?(): Promise<{ ok: boolean; friends: RosterEntry[]; groups: RosterEntry[]; detail?: string }>;
  /** 拉取机器人 QQ 号已收藏的自定义表情列表（OneBot 扩展 fetch_custom_face） */
  fetchCustomFaces?(count?: number): Promise<string[]>;
  sendMessage(payload: OutboundMessagePayload): Promise<SendReceipt>;
  /** 只核对原编号，不重新发送。接入端无法证实原账号及原会话时返回 false。 */
  verifyReceipt?(type: ChannelType, channelId: string, messageId: string): Promise<boolean>;
  reactEmoji?(messageId: string, emojiId: string): Promise<SendReceipt>;
  onIncoming(handler: (event: IncomingMessageEvent) => void): void;
  onRecall?(handler: (sessionId: string, messageId: string) => void): void;
  onStatusChange?(handler: (connected: boolean, detail?: string) => void): void;
}
