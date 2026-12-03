import type { HumanEscalationNotifier } from "../../kernel/human-escalation.js";
import { mcpError, mcpOkJson } from "../../kernel/mcp-hub.js";
import { isDestructiveToolCall } from "../../kernel/permission-broker.js";
import type {
  ApprovalNotifier,
  PermissionEvaluator,
  SessionTool,
} from "../../kernel/types.js";
import type {
  ContextPage,
  OutboundMessage,
  OwnerNotifyPort,
  TurnGrant,
} from "./types.js";

export interface ChatToolHandlers {
  grant: TurnGrant;
  onSendMessage: (args: {
    text: string;
    replyMode?: OutboundMessage["replyMode"];
    format?: OutboundMessage["format"];
    quoteMsgId?: string;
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
}

const CHAT_BUILT_IN_TOOL_NAMES = new Set([
  "send_message",
  "submit_draft",
  "whisper_owner",
  "record_state",
  "get_context",
  "ask_human",
]);

/**
 * Builds standard kernel `SessionTool[]` strictly filtered by `grant.allowedOutputPorts`.
 * The kernel `SessionMcpHub` remains 100% IM-agnostic; all chat delivery tools are plugged in here.
 */
export function buildChatSessionTools(handlers: ChatToolHandlers): SessionTool[] {
  const { grant } = handlers;
  const tools: SessionTool[] = [];

  if (grant.allowedOutputPorts.includes("direct_reply")) {
    tools.push({
      definition: {
        name: "send_message",
        description:
          "Send a direct reply to the current authorized chat/thread. Call this instead of relying on raw text output.",
        inputSchema: {
          type: "object",
          properties: {
            text: { type: "string", description: "Message text to send to the current chat." },
            reply_mode: { type: "string", enum: ["plain", "quote", "thread"] },
            format: { type: "string", enum: ["text", "markdown"] },
            quote_msg_id: { type: "string" },
            image_path: { type: "string" },
            file_path: { type: "string" },
          },
          required: ["text"],
        },
      },
      handler: async (args) => {
        const text = typeof args.text === "string" ? args.text : "";
        if (!text.trim() && !args.image_path && !args.file_path) {
          return mcpError("invalid_arguments:text_or_attachment_required");
        }
        const res = await handlers.onSendMessage({
          text,
          replyMode: parseReplyMode(args.reply_mode),
          format: args.format === "markdown" ? "markdown" : "text",
          quoteMsgId: typeof args.quote_msg_id === "string" ? args.quote_msg_id : undefined,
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
