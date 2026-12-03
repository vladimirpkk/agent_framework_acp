export type ChatType = "self" | "p2p" | "group" | "topic_group";

export type TriggerKind =
  | "command"
  | "mention"
  | "topic_presence"
  | "dm"
  | "observation"
  | "schedule";

export type ExecutionMode = "interactive" | "observation" | "scheduled";

export type SchedulerLane = "interactive" | "observe" | "schedule";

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
  /** True ONLY for the owner's self-chat ("Saved Messages"), never for DMs with others. */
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
  action: "draft.approve" | "draft.reject" | "draft.edit_and_send" | "permission.respond" | "turn.break";
  payload: Record<string, unknown>;
}

export type GatewayEvent = InboundMessageEvent | OwnerActivityEvent | ControlActionEvent;

export interface TurnGrant {
  verdict: "allow" | "ignore" | "deny";
  ruleName: string;
  executionMode: ExecutionMode;
  lane: SchedulerLane;
  agent: string;
  model?: string;
  agentMode?: string;
  profile: string;
  policyRevision: string;
  /** When true (always in observation), framework forbids reactions, mark_read, and error replies to source chat. */
  stealth: boolean;
  requireReply: boolean;
  allowedOutputPorts: OutputPort[];
  memoryScopes: MemoryScope[];
  browser: BrowserPolicy;
  activateTopicOnly: boolean;
  /** Stripped command text if triggered by a command like `/o` or `/g`. */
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

export type NormalizedAgentEvent =
  | {
      kind: "message_chunk";
      traceId: string;
      sessionKey: string;
      agent: string;
      text: string;
      ts: number;
    }
  | {
      kind: "thought_chunk";
      traceId: string;
      sessionKey: string;
      agent: string;
      text: string;
      ts: number;
    }
  | {
      kind: "tool_start";
      traceId: string;
      sessionKey: string;
      agent: string;
      toolCallId?: string;
      title: string;
      toolKind?: string;
      ts: number;
    }
  | {
      kind: "tool_update";
      traceId: string;
      sessionKey: string;
      agent: string;
      toolCallId?: string;
      status: string;
      title?: string;
      ts: number;
    }
  | {
      kind: "usage";
      traceId: string;
      sessionKey: string;
      agent: string;
      used?: number;
      size?: number;
      ts: number;
    }
  | {
      kind: "permission_requested";
      traceId: string;
      sessionKey: string;
      agent: string;
      requestId: string;
      title: string;
      decision: "auto_allow" | "auto_deny" | "ask_owner";
      ts: number;
    }
  | {
      kind: "turn_lifecycle";
      traceId: string;
      sessionKey: string;
      agent: string;
      phase: "queued" | "started" | "completed" | "cancelled" | "failed";
      detail?: Record<string, unknown>;
      ts: number;
    };
