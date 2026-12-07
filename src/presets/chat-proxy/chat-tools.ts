import type { HumanEscalationNotifier } from "../../kernel/human-escalation.js";
import { mcpError, mcpOkJson } from "../../kernel/mcp-hub.js";
import { isDestructiveToolCall } from "../../kernel/permission-broker.js";
import type {
  ApprovalNotifier,
  PermissionEvaluator,
  SessionTool,
} from "../../kernel/types.js";
import type {
  ChatMemberItem,
  ContextPage,
  DirectorySearchItem,
  ForwardMessagesResult,
  OutboundMessage,
  OwnerNotifyPort,
  TurnGrant,
} from "./types.js";

export function containsMarkdownSyntax(text: string): boolean {
  if (!text) return false;
  return (
    /^```/m.test(text) ||
    /^#{1,6}\s+\S/m.test(text) ||
    /^>\s+\S/m.test(text) ||
    /^\s*[-*+]\s+\S/m.test(text) ||
    /^\s*\d{1,9}[.)]\s+\S/m.test(text) ||
    /\*\*[^\n*]+\*\*/.test(text) ||
    /`[^`\n]+`/.test(text) ||
    /\[[^\]\n]+\]\(https?:\/\/[^\s)]+\)/.test(text)
  );
}

export function resolveOutboundFormat(
  text: string,
  requested?: OutboundMessage["format"]
): "text" | "markdown" {
  if (requested === "markdown") return "markdown";
  if (requested === "text") return "text";
  return containsMarkdownSyntax(text) ? "markdown" : "text";
}

export interface ChatToolHandlers {
  grant: TurnGrant;
  /** Optional list of additional allowlisted internal chatIds that `send_message` / `list_chat_members` may target cross-chat. */
  allowedCrossChatTargetIds?: string[];
  onSendMessage: (args: {
    text: string;
    targetChatId?: string;
    replyMode?: OutboundMessage["replyMode"];
    format?: OutboundMessage["format"];
    quoteMsgId?: string;
    mentions?: Array<{ userId: string; name?: string }>;
    imagePath?: string;
    filePath?: string;
  }) => Promise<{ ok: boolean; msgId?: string; skippedReason?: string; error?: string }>;
  onSubmitDraft: (args: {
    text: string;
    reason?: string;
    replyToMsgId?: string;
  }) => Promise<{ ok: boolean; draftId?: string; error?: string }>;
  onWhisperOwner: (args: {
    title?: string;
    text: string;
    urgency?: "low" | "normal" | "high";
  }) => Promise<{ ok: boolean; error?: string }>;
  onRecordState?: (args: {
    key: string;
    value: Record<string, unknown>;
    summary?: string;
  }) => Promise<{ ok: boolean; error?: string }>;
  onGetContext?: (args: {
    cursor?: string;
    limit?: number;
    messageId?: string;
  }) => Promise<ContextPage>;
  onListChatMembers?: (args: {
    chatId?: string;
    query?: string;
    limit?: number;
  }) => Promise<ChatMemberItem[]>;
  onSearchDirectory?: (args: {
    query: string;
    limit?: number;
  }) => Promise<DirectorySearchItem[]>;
  onForwardMessages?: (args: {
    messageIds: string[];
    targetChatId?: string;
    targetUserId?: string;
    merge?: boolean;
  }) => Promise<{ ok: boolean; result?: ForwardMessagesResult; error?: string }>;
}

const CHAT_BUILT_IN_TOOL_NAMES = new Set([
  "send_message",
  "submit_draft",
  "whisper_owner",
  "record_state",
  "get_context",
  "list_chat_members",
  "search_directory",
  "forward_message",
  "ask_human",
]);

/**
 * Builds standard kernel `SessionTool[]` strictly filtered by `grant.allowedOutputPorts`.
 * The kernel `SessionMcpHub` remains 100% IM-agnostic; all chat delivery tools are plugged in here.
 */
export function buildChatSessionTools(handlers: ChatToolHandlers): SessionTool[] {
  const { grant } = handlers;
  const tools: SessionTool[] = [];

  const crossTargets = (handlers.allowedCrossChatTargetIds ?? []).map((s) => s.trim()).filter(Boolean);
  const allowCrossChat = crossTargets.length > 0;

  if (grant.allowedOutputPorts.includes("direct_reply")) {
    const sendProps: Record<string, unknown> = {
      text: { type: "string", description: "Message text to send." },
      reply_mode: {
        type: "string",
        enum: ["plain", "quote", "thread"],
        description:
          "Use 'plain' to start a new top-level message/topic in a group, 'thread' to reply inside the current thread, or 'quote' to quote-reply in main chat.",
      },
      format: {
        type: "string",
        enum: ["text", "markdown"],
        description:
          "Optional message format. Omit to auto-detect (automatically uses 'markdown' whenever **bold**, `code`, lists, headings, quotes, or [links](url) are present). Pass 'text' only to force literal unformatted characters.",
      },
      quote_msg_id: { type: "string" },
      mentions: {
        type: "array",
        description:
          "Optional list of users to truly @-mention. If `@name` appears in `text`, it becomes a real mention tag; otherwise it is prepended.",
        items: {
          type: "object",
          properties: {
            user_id: { type: "string", description: "Target user ID." },
            name: { type: "string", description: "Optional display name matching @name in text." },
          },
          required: ["user_id"],
        },
      },
      image_path: { type: "string" },
      file_path: { type: "string" },
    };
    if (allowCrossChat) {
      sendProps.target_chat_id = {
        type: "string",
        description: `Optional allowlisted internal group chatId (${crossTargets.join(", ")}) to start a new top-level topic in (e.g. posting a CR request with @mentions). Omit to reply to the current chat.`,
      };
    }
    tools.push({
      definition: {
        name: "send_message",
        description: allowCrossChat
          ? `Send a direct reply to the current chat/thread, OR pass \`target_chat_id\` (allowlisted: ${crossTargets.join(", ")}) with \`reply_mode="plain"\` to open a new top-level topic in an authorized internal group. Supports real @mentions.`
          : "Send a direct reply to the current authorized chat/thread. Supports real @mentions by passing `mentions` (use `list_chat_members` or message sender IDs to obtain `user_id`). Call this instead of relying on raw text output.",
        inputSchema: {
          type: "object",
          properties: sendProps,
          required: ["text"],
        },
      },
      handler: async (args) => {
        const text = typeof args.text === "string" ? args.text : "";
        if (!text.trim() && !args.image_path && !args.file_path) {
          return mcpError("invalid_arguments:text_or_attachment_required");
        }
        const mentions = parseMentions(args.mentions);
        const res = await handlers.onSendMessage({
          text,
          targetChatId:
            typeof args.target_chat_id === "string" && args.target_chat_id.trim()
              ? args.target_chat_id.trim()
              : undefined,
          replyMode: parseReplyMode(args.reply_mode),
          format:
            args.format === "markdown" || args.format === "text"
              ? args.format
              : undefined,
          quoteMsgId: typeof args.quote_msg_id === "string" ? args.quote_msg_id : undefined,
          mentions,
          imagePath: typeof args.image_path === "string" ? args.image_path : undefined,
          filePath: typeof args.file_path === "string" ? args.file_path : undefined,
        });
        return res.ok ? mcpOkJson(res) : mcpError(res.error ?? "send_message_failed");
      },
    });
  }

  if (grant.allowedOutputPorts.includes("submit_draft")) {
    tools.push({
      definition: {
        name: "submit_draft",
        description:
          "Submit a suggested reply draft to the Owner for approval. Does NOT post directly to the group.",
        inputSchema: {
          type: "object",
          properties: {
            text: { type: "string", description: "Suggested reply draft text." },
            reason: { type: "string", description: "Brief explanation of why this draft helps." },
            reply_to_msg_id: { type: "string" },
          },
          required: ["text"],
        },
      },
      handler: async (args) => {
        const text = typeof args.text === "string" ? args.text.trim() : "";
        if (!text) return mcpError("invalid_arguments:text_required");
        const res = await handlers.onSubmitDraft({
          text,
          reason: typeof args.reason === "string" ? args.reason : undefined,
          replyToMsgId: typeof args.reply_to_msg_id === "string" ? args.reply_to_msg_id : undefined,
        });
        return res.ok ? mcpOkJson(res) : mcpError(res.error ?? "submit_draft_failed");
      },
    });
  }

  if (grant.allowedOutputPorts.includes("whisper_owner")) {
    tools.push({
      definition: {
        name: "whisper_owner",
        description:
          "Send a private out-of-band notification directly to the Owner without notifying the source chat.",
        inputSchema: {
          type: "object",
          properties: {
            title: { type: "string" },
            text: { type: "string" },
            urgency: { type: "string", enum: ["low", "normal", "high"] },
          },
          required: ["text"],
        },
      },
      handler: async (args) => {
        const text = typeof args.text === "string" ? args.text.trim() : "";
        if (!text) return mcpError("invalid_arguments:text_required");
        const urgency =
          args.urgency === "low" || args.urgency === "high" ? args.urgency : "normal";
        const res = await handlers.onWhisperOwner({
          title: typeof args.title === "string" ? args.title : undefined,
          text,
          urgency,
        });
        return res.ok ? mcpOkJson(res) : mcpError(res.error ?? "whisper_owner_failed");
      },
    });
  }

  if (grant.allowedOutputPorts.includes("record_state")) {
    tools.push({
      definition: {
        name: "record_state",
        description: "Record structured observation or workflow state without posting to chat.",
        inputSchema: {
          type: "object",
          properties: {
            key: { type: "string" },
            value: { type: "object" },
            summary: { type: "string" },
          },
          required: ["key", "value"],
        },
      },
      handler: async (args) => {
        const key = typeof args.key === "string" ? args.key.trim() : "";
        if (!key) return mcpError("invalid_arguments:key_required");
        if (!handlers.onRecordState) return mcpError("record_state_handler_unavailable");
        const value =
          args.value && typeof args.value === "object" && !Array.isArray(args.value)
            ? (args.value as Record<string, unknown>)
            : { raw: args.value };
        const res = await handlers.onRecordState({
          key,
          value,
          summary: typeof args.summary === "string" ? args.summary : undefined,
        });
        return res.ok ? mcpOkJson(res) : mcpError(res.error ?? "record_state_failed");
      },
    });
  }

  if (handlers.onGetContext) {
    tools.push({
      definition: {
        name: "get_context",
        description:
          "Read paginated earlier messages strictly from the CURRENT conversation/thread.",
        inputSchema: {
          type: "object",
          properties: {
            cursor: { type: "string" },
            limit: { type: "number" },
            message_id: { type: "string" },
          },
        },
      },
      handler: async (args) => {
        const limit =
          typeof args.limit === "number" && Number.isFinite(args.limit)
            ? Math.max(1, Math.min(50, Math.floor(args.limit)))
            : 20;
        const page = await handlers.onGetContext!({
          cursor: typeof args.cursor === "string" ? args.cursor : undefined,
          limit,
          messageId: typeof args.message_id === "string" ? args.message_id : undefined,
        });
        return mcpOkJson(page);
      },
    });
  }

  if (handlers.onListChatMembers) {
    const memberProps: Record<string, unknown> = {
      query: { type: "string", description: "Optional substring filter on member name." },
      limit: { type: "number", description: "Max members to return (1-200, default 50)." },
    };
    if (allowCrossChat) {
      memberProps.chat_id = {
        type: "string",
        description: `Optional allowlisted internal group chatId (${crossTargets.join(", ")}) to look up members in. Omit for the current chat.`,
      };
    }
    tools.push({
      definition: {
        name: "list_chat_members",
        description: allowCrossChat
          ? `List or filter members of the current chat (or an allowlisted internal group: ${crossTargets.join(", ")}) to find \`userId\` and \`name\` for \`@mentions\`.`
          : "List or filter members of the CURRENT chat to find a person's `userId` and display `name` for `@mentions`.",
        inputSchema: {
          type: "object",
          properties: memberProps,
        },
      },
      handler: async (args) => {
        const limit =
          typeof args.limit === "number" && Number.isFinite(args.limit)
            ? Math.max(1, Math.min(200, Math.floor(args.limit)))
            : 50;
        const members = await handlers.onListChatMembers!({
          chatId:
            typeof args.chat_id === "string" && args.chat_id.trim()
              ? args.chat_id.trim()
              : undefined,
          query: typeof args.query === "string" && args.query.trim() ? args.query.trim() : undefined,
          limit,
        });
        return mcpOkJson({ members });
      },
    });
  }

  if (handlers.onSearchDirectory) {
    tools.push({
      definition: {
        name: "search_directory",
        description:
          "Search users (returns userId) and groups (returns chatId) across the directory by name/keyword, e.g. to find who to @mention or where to forward messages.",
        inputSchema: {
          type: "object",
          properties: {
            query: { type: "string", description: "Name or keyword to search." },
            limit: { type: "number", description: "Max results (1-30, default 10)." },
          },
          required: ["query"],
        },
      },
      handler: async (args) => {
        const query = typeof args.query === "string" ? args.query.trim() : "";
        if (!query) return mcpError("invalid_arguments:query_required");
        const limit =
          typeof args.limit === "number" && Number.isFinite(args.limit)
            ? Math.max(1, Math.min(30, Math.floor(args.limit)))
            : 10;
        const results = await handlers.onSearchDirectory!({ query, limit });
        return mcpOkJson({ results });
      },
    });
  }

  if (grant.allowedOutputPorts.includes("direct_reply") && handlers.onForwardMessages) {
    tools.push({
      definition: {
        name: "forward_message",
        description:
          "Forward one or more messages (by message_ids) to another chat (`target_chat_id`) or user DM (`target_user_id`). Set `merge=true` to combine multiple messages into one merge-forward card.",
        inputSchema: {
          type: "object",
          properties: {
            message_ids: {
              type: "array",
              items: { type: "string" },
              description: "Message IDs to forward.",
            },
            target_chat_id: {
              type: "string",
              description: "Destination chat/group ID (use this OR target_user_id).",
            },
            target_user_id: {
              type: "string",
              description: "Destination user ID; gateway resolves/opens the 1:1 DM chat.",
            },
            merge: {
              type: "boolean",
              description: "If true, merge-forward into one combined chat-record card (messages must come from the same chat).",
            },
          },
          required: ["message_ids"],
        },
      },
      handler: async (args) => {
        const rawIds = Array.isArray(args.message_ids) ? args.message_ids : [];
        const messageIds = rawIds
          .map((x) => (typeof x === "string" || typeof x === "number" ? String(x).trim() : ""))
          .filter(Boolean);
        if (messageIds.length === 0) {
          return mcpError("invalid_arguments:message_ids_required");
        }
        const targetChatId =
          typeof args.target_chat_id === "string" && args.target_chat_id.trim()
            ? args.target_chat_id.trim()
            : undefined;
        const targetUserId =
          typeof args.target_user_id === "string" && args.target_user_id.trim()
            ? args.target_user_id.trim()
            : undefined;
        if (!targetChatId && !targetUserId) {
          return mcpError("invalid_arguments:target_chat_id_or_target_user_id_required");
        }
        const res = await handlers.onForwardMessages!({
          messageIds,
          targetChatId,
          targetUserId,
          merge: Boolean(args.merge),
        });
        return res.ok ? mcpOkJson(res.result ?? res) : mcpError(res.error ?? "forward_message_failed");
      },
    });
  }

  return tools;
}

/**
 * Creates a chat-profile-aware `PermissionEvaluator` for the kernel `PermissionBroker`:
 * - Always allows mounted chat hub tools
 * - Auto-denies destructive/write tools for `*_ro`, `tool_only`, and `observation` turns
 * - For `owner` profile: asks owner via `OwnerNotifyPort` if configured (or auto-allows in headless sandbox)
 */
export function createChatPermissionEvaluator(
  grant: TurnGrant,
  hasOwnerApprover: boolean
): PermissionEvaluator {
  return (ctx) => {
    const lower = ctx.toolTitle.toLowerCase();
    for (const toolName of CHAT_BUILT_IN_TOOL_NAMES) {
      if (lower.includes(toolName)) return "auto_allow";
    }
    if (lower.includes("acp_session_hub")) return "auto_allow";

    const isReadOnly =
      grant.profile.endsWith("_ro") ||
      grant.profile === "tool_only" ||
      grant.executionMode === "observation";

    const destructive = isDestructiveToolCall(ctx.toolTitle, ctx.toolKind);

    if (isReadOnly && destructive) return "auto_deny";
    if (grant.profile === "owner") {
      return destructive && hasOwnerApprover ? "ask_approver" : "auto_allow";
    }
    return destructive ? "auto_deny" : "auto_allow";
  };
}

/**
 * Adapts a chat `OwnerNotifyPort` into the kernel's universal `ApprovalNotifier`.
 */
export function createOwnerNotifyApprover(ownerNotify: OwnerNotifyPort): ApprovalNotifier {
  return {
    async requestApproval(req) {
      const res = await ownerNotify.notify({
        kind: "permission_approval",
        title: `权限审批: ${req.title}`,
        body: `Agent: ${req.workerId}\nSession: ${req.sessionKey}\nTool: ${req.title}`,
        traceId: req.traceId,
        permissionRequestId: req.requestId,
        actions: req.options.map((o) => ({
          id: o.optionId,
          label: o.name ?? o.kind ?? o.optionId,
          style:
            o.kind === "allow_once" || o.kind === "allow_always"
              ? "primary"
              : o.kind === "reject_once" || o.kind === "reject_always"
                ? "danger"
                : "default",
        })),
      });
      return { handleId: res.cardMsgId };
    },
    async updateApproval(handleId, statusText) {
      await ownerNotify.updateCard?.(handleId, statusText);
    },
  };
}

/**
 * Adapts a chat `OwnerNotifyPort` into the kernel's universal `HumanEscalationNotifier`.
 */
export function createOwnerNotifyEscalationBridge(
  ownerNotify: OwnerNotifyPort
): HumanEscalationNotifier {
  return {
    async notifyEscalation(req) {
      const res = await ownerNotify.notify({
        kind: "escalation",
        title: `🙋 需要你介入: ${req.question.slice(0, 60)}`,
        body: `${req.context ? `背景:\n${req.context}\n\n` : ""}问题:\n${req.question}`,
        traceId: req.traceId,
        escalationId: req.escalationId,
        actions: req.options?.map((o) => ({ id: o.id, label: o.label, style: "default" })),
      });
      return { handleId: res.cardMsgId };
    },
    async updateEscalation(handleId, statusText) {
      await ownerNotify.updateCard?.(handleId, statusText);
    },
  };
}

function parseReplyMode(val: unknown): OutboundMessage["replyMode"] {
  if (val === "plain" || val === "quote" || val === "thread") return val;
  return undefined;
}

function parseMentions(val: unknown): Array<{ userId: string; name?: string }> | undefined {
  if (!Array.isArray(val) || val.length === 0) return undefined;
  const out: Array<{ userId: string; name?: string }> = [];
  for (const item of val) {
    if (!item || typeof item !== "object") continue;
    const rec = item as Record<string, unknown>;
    const rawId = rec.user_id ?? rec.userId;
    const userId =
      typeof rawId === "string" || typeof rawId === "number" ? String(rawId).trim() : "";
    if (!userId) continue;
    const name = typeof rec.name === "string" && rec.name.trim() ? rec.name.trim() : undefined;
    out.push({ userId, name });
  }
  return out.length > 0 ? out : undefined;
}
