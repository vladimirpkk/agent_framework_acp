import type { GatewayEvent } from "../core/types.js";

export interface OutboundMessage {
  chatId: string;
  anchor?: string;
  rootId?: string;
  quoteId?: string;
  replyMode?: "plain" | "quote" | "thread";
  format?: "text" | "markdown";
  text: string;
  mentions?: Array<{ userId: string; name?: string }>;
  imagePath?: string;
  filePath?: string;
  idempotencyKey: string;
  markAgentSent?: boolean;
}

export interface OutboundSendResult {
  delivered: boolean;
  msgId?: string;
  /** True ONLY when the gateway explicitly confirmed the message was NOT delivered (safe to retry). */
  notDelivered?: boolean;
  errorCode?: string;
}

export interface ContextQuery {
  chatId: string;
  anchor?: string;
  cursor?: string;
  messageId?: string;
  limit?: number;
}

export interface ContextMessageItem {
  msgId: string;
  senderId: string;
  senderName?: string;
  timestampMs: number;
  text: string;
  rootId?: string;
  parentId?: string;
}

export interface ContextPage {
  messages: ContextMessageItem[];
  nextCursor?: string;
  complete: boolean;
}

export interface ChatMeta {
  chatId: string;
  name?: string;
  exists: boolean;
  isExternal: boolean;
  isSelfChat: boolean;
}

export interface OwnerNotification {
  kind: "draft_approval" | "permission_approval" | "whisper" | "alert";
  title: string;
  body: string;
  traceId: string;
  jumpUrl?: string;
  draftId?: string;
  permissionRequestId?: string;
  actions?: Array<{ id: string; label: string; style?: "primary" | "danger" | "default" }>;
}

/**
 * Transport-neutral gateway contract implemented by LarkGatewayAdapter (or test mocks).
 * Core framework NEVER imports Feishu SDK or web protobuf code.
 */
export interface ChannelGatewayPort {
  readonly provider: string;
  start(onEvent: (event: GatewayEvent) => void | Promise<void>): Promise<void>;
  stop(): Promise<void>;
  ackEvent?(seq: number): Promise<void>;
  sendMessage(msg: OutboundMessage, signal?: AbortSignal): Promise<OutboundSendResult>;
  addReaction?(msgId: string, emoji: string): Promise<void>;
  removeReaction?(msgId: string, emoji: string): Promise<void>;
  getMessageLink?(chatId: string, msgId: string): Promise<string | undefined>;
  queryContext?(query: ContextQuery, signal?: AbortSignal): Promise<ContextPage>;
  getChatMeta?(chatId: string): Promise<ChatMeta>;
}

/**
 * Out-of-band owner control channel (e.g. OwnerBot long-connection cards).
 */
export interface OwnerNotifyPort {
  notify(notification: OwnerNotification): Promise<{ cardMsgId?: string }>;
  updateCard?(cardMsgId: string, statusText: string): Promise<void>;
}
