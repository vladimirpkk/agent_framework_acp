export type ChatType = "self" | "p2p" | "group" | "topic_group";

export type TriggerKind =
  | "command"
  | "mention"
  | "topic_presence"
  | "dm"
  | "observation"
  | "schedule";

export type ExecutionMode = "interactive" | "observation" | "scheduled";

export type ChatLane = "interactive" | "observe" | "schedule";

export type OutputPort =
  | "direct_reply"
  | "submit_draft"
  | "whisper_owner"
  | "record_state"
  | "silent";

export type MemoryScope = "personal" | "shared";

export type BrowserPolicy = "none" | "readonly" | "full";

export interface PersonalPrincipal {
  accountId: string;
  actorId: string;
  actorName?: string;
  isOwner: boolean;
  isSelfChat: boolean;
  isExternalActor: boolean;
  isExternalChat: boolean;
  chatType: ChatType;
  trigger: TriggerKind;
}

export interface AttachmentRef {
  kind: "image" | "file" | "audio" | "media" | "sticker";
  resourceKey: string;
  name?: string;
  mime?: string;
  localPath?: string;
}

export interface InboundMessageEvent {
  type: "message.received";
  seq: number;
  traceId: string;
  source: "live" | "catchup";
  accountId: string;
  eventTimeMs: number;
  message: {
    msgId: string;
    chatId: string;
    chatType: ChatType;
    scope: "chat" | "topic";
    anchor: string;
    rootId?: string;
    parentId?: string;
    position?: number;
    msgType: string;
    content: string;
    contentData?: Record<string, unknown>;
    attachments?: AttachmentRef[];
  };
  sender: {
    id: string;
    name?: string;
    isSelfAccount: boolean;
    isBot: boolean;
    isExternal: boolean;
  };
  conversation: {
    name?: string;
    isExternal: boolean;
    isSelfChat: boolean;
  };
  flags: {
    atMe: boolean;
    isGatewayEcho: boolean;
  };
}

export interface OwnerActivityEvent {
  type: "owner.activity";
  seq: number;
  traceId: string;
  accountId: string;
  eventTimeMs: number;
  chatId: string;
  anchor: string;
  msgId?: string;
  content?: string;
}

export interface ControlActionEvent {
  type: "control.action";
  seq: number;
  traceId: string;
  accountId: string;
  eventTimeMs: number;
  action:
    | "draft.approve"
    | "draft.reject"
    | "draft.edit_and_send"
    | "permission.respond"
    | "escalation.respond"
    | "turn.break";
  payload: Record<string, unknown>;
}

export type GatewayEvent = InboundMessageEvent | OwnerActivityEvent | ControlActionEvent;

export interface TurnGrant {
  verdict: "allow" | "ignore" | "deny";
  ruleName: string;
  executionMode: ExecutionMode;
  lane: ChatLane;
  agent: string;
  /** Allowed candidate worker IDs when `agent === "auto"`. */
  candidateAgents?: string[];
  /** Default worker ID when `agent === "auto"` and router fails/times out. */
  fallbackAgent?: string;
  /** Keep last routed worker on follow-up turns in the same thread (default true). */
  stickyRouting?: boolean;
  /** Specialist worker targets allowed via `delegate_to_worker` MCP tool. */
  delegateTargets?: string[];
  model?: string;
  agentMode?: string;
  systemPrompt?: string;
  profile: string;
  policyRevision: string;
  stealth: boolean;
  requireReply: boolean;
  allowedOutputPorts: OutputPort[];
  memoryScopes: MemoryScope[];
  browser: BrowserPolicy;
  activateTopicOnly: boolean;
  /** Optional owner-absent delay in ms before dispatching an interactive reply (cancelled on OwnerYield or instant command). */
  replyDelayMs?: number;
  /** True when produced by a `passiveRules` side-channel rule (always stealth, never direct_reply). */
  isPassive?: boolean;
  command?: string;
  strippedText?: string;
}

export type TurnDisposition =
  | "answered"
  | "drafted"
  | "whispered"
  | "recorded"
  | "silent"
  | "fallback"
  | "fallback_suppressed"
  | "observe_failed"
  | "cancelled"
  | "policy_stale";

export interface TurnSummary {
  traceId: string;
  sessionKey: string;
  sessionUuid: string;
  agent: string;
  acpSessionId?: string;
  executionMode: ExecutionMode;
  disposition: TurnDisposition;
  sentCount: number;
  draftIds: string[];
  whisperCount: number;
  durationMs: number;
  error?: string;
}

// -------------------- Channel & OwnerNotify Ports --------------------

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

export interface ChatMemberItem {
  userId: string;
  name: string;
  isBot?: boolean;
}

export interface DirectorySearchItem {
  kind: "user" | "group";
  id: string;
  name: string;
  summary?: string;
}

export interface ForwardMessagesRequest {
  messageIds: string[];
  targetChatId?: string;
  targetUserId?: string;
  merge?: boolean;
  idempotencyKey: string;
}

export interface ForwardMessagesResult {
  delivered: boolean;
  targetChatId?: string;
  msgIds?: string[];
  notDelivered?: boolean;
  errorCode?: string;
}

export interface OwnerNotification {
  kind: "draft_approval" | "permission_approval" | "escalation" | "whisper" | "alert";
  title: string;
  body: string;
  traceId: string;
  jumpUrl?: string;
  draftId?: string;
  permissionRequestId?: string;
  escalationId?: string;
  actions?: Array<{ id: string; label: string; style?: "primary" | "danger" | "default" }>;
}

export interface ChannelGatewayPort {
  readonly provider: string;
  start(onEvent: (event: GatewayEvent) => void | Promise<void>): Promise<void>;
  stop(): Promise<void>;
  ackEvent?(seq: number): Promise<void>;
  sendMessage(msg: OutboundMessage, signal?: AbortSignal): Promise<OutboundSendResult>;
  forwardMessages?(
    req: ForwardMessagesRequest,
    signal?: AbortSignal
  ): Promise<ForwardMessagesResult>;
  addReaction?(msgId: string, emoji: string): Promise<void>;
  removeReaction?(msgId: string, emoji: string): Promise<void>;
  getMessageLink?(chatId: string, msgId: string): Promise<string | undefined>;
  queryContext?(query: ContextQuery, signal?: AbortSignal): Promise<ContextPage>;
  getChatMeta?(chatId: string): Promise<ChatMeta>;
  listChatMembers?(chatId: string, query?: string, limit?: number): Promise<ChatMemberItem[]>;
  searchDirectory?(query: string, limit?: number): Promise<DirectorySearchItem[]>;
}

export interface OwnerNotifyPort {
  notify(notification: OwnerNotification): Promise<{ cardMsgId?: string }>;
  updateCard?(cardMsgId: string, statusText: string): Promise<void>;
}

export interface ChatSessionKeyParts {
  accountId: string;
  chatId: string;
  anchor: string;
  mode: ExecutionMode;
  profile: string;
  agent: string;
  policyRevision: string;
  /** Isolates side-channel passive rule sessions from primary sessions. */
  passiveRuleName?: string;
  occurrenceId?: string;
}

/**
 * Canonical session key builder for the Chat Proxy preset.
 * Changing mode, profile, agent, or policyRevision produces a fresh isolated kernel Session.
 */
export function buildChatSessionKey(parts: ChatSessionKeyParts): string {
  const segs = [
    parts.passiveRuleName ? `passive:${encodeURIComponent(parts.passiveRuleName)}` : "chat",
    encodeURIComponent(parts.accountId),
    encodeURIComponent(parts.chatId),
    encodeURIComponent(parts.anchor || "main"),
    encodeURIComponent(parts.mode),
    encodeURIComponent(parts.profile),
    encodeURIComponent(parts.agent),
    encodeURIComponent(parts.policyRevision),
  ];
  if (parts.occurrenceId) {
    segs.push(`occ:${encodeURIComponent(parts.occurrenceId)}`);
  }
  return segs.join(":");
}
