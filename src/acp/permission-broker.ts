import { randomUUID } from "node:crypto";
import type { OwnerNotifyPort } from "../channel/types.js";
import type { ObservabilityBus } from "../admin/event-bus.js";
import type { TurnGrant } from "../core/types.js";

export interface AcpPermissionOption {
  optionId: string;
  kind?: string;
  name?: string;
}

export interface AcpPermissionRequestContext {
  workerId: string;
  acpSessionId: string;
  sessionKey: string;
  traceId: string;
  grant: TurnGrant;
  toolTitle: string;
  toolKind?: string;
  options: AcpPermissionOption[];
}

export type PermissionPolicyDecision = "auto_allow" | "auto_deny" | "ask_owner";

export type PermissionEvaluator = (
  ctx: AcpPermissionRequestContext
) => PermissionPolicyDecision;

export interface PermissionBrokerOptions {
  ownerNotify?: OwnerNotifyPort;
  observability?: ObservabilityBus;
  /** Timeout before an unanswered owner approval card fails closed to deny. Default 60s. */
  approvalTimeoutMs?: number;
  /** Additional tool title substrings always allowed (framework hub tools are always allowed). */
  autoAllowToolNames?: string[];
  /** Custom policy override hook. */
  evaluator?: PermissionEvaluator;
}

interface PendingApproval {
  requestId: string;
  traceId: string;
  options: AcpPermissionOption[];
  cardMsgId?: string;
  resolve: (outcome: { outcome: "selected"; optionId: string } | { outcome: "cancelled" }) => void;
  timer: ReturnType<typeof setTimeout>;
}

const BUILTIN_HUB_TOOLS = [
  "send_message",
  "submit_draft",
  "whisper_owner",
  "record_state",
  "get_context",
  "personal_agent_hub",
  "personal-agent-session-hub",
];

const DESTRUCTIVE_OR_WRITE_KINDS = new Set([
  "edit",
  "delete",
  "move",
  "execute",
  "write",
  "terminal",
]);

const DESTRUCTIVE_TITLE_RE =
  /\b(write|edit|delete|remove|rm|exec|shell|bash|run_command|terminal|patch|modify|create_file|mv)\b/i;

/**
 * Intercepts ACP `session/request_permission` requests and enforces TurnGrant boundaries:
 * - Framework SessionMcpHub tools are auto-allowed (they already enforce OutputPort & DeliveryFuse)
 * - Read-only profiles (`*_ro`, `tool_only`) auto-deny any write/execute/terminal tool call
 * - Interactive `owner` profile or escalated actions can ask the Owner via OwnerBot card
 *   and await `resolveApproval(requestId, optionId)` (fail-closed on timeout).
 */
export class PermissionBroker {
  private readonly pending = new Map<string, PendingApproval>();
  private readonly approvalTimeoutMs: number;
  private readonly autoAllowNames: string[];

  constructor(private readonly opts: PermissionBrokerOptions = {}) {
    this.approvalTimeoutMs = opts.approvalTimeoutMs ?? 60_000;
    this.autoAllowNames = [...BUILTIN_HUB_TOOLS, ...(opts.autoAllowToolNames ?? [])];
  }

  async handleRequest(
    ctx: AcpPermissionRequestContext
  ): Promise<{ outcome: { outcome: "selected"; optionId: string } | { outcome: "cancelled" } }> {
    const decision = this.opts.evaluator
      ? this.opts.evaluator(ctx)
      : this.defaultEvaluate(ctx);

    const requestId = `perm_${randomUUID().slice(0, 12)}`;

    this.opts.observability?.emit({
      kind: "permission_requested",
      traceId: ctx.traceId,
      sessionKey: ctx.sessionKey,
      agent: ctx.workerId,
      requestId,
      title: ctx.toolTitle,
      decision,
      ts: Date.now(),
    });

    if (decision === "auto_allow") {
      const opt = pickAllowOption(ctx.options);
      return {
        outcome: opt
          ? { outcome: "selected", optionId: opt.optionId }
          : { outcome: "cancelled" },
      };
    }

    if (decision === "auto_deny") {
      const opt = pickDenyOption(ctx.options);
      return {
        outcome: opt
          ? { outcome: "selected", optionId: opt.optionId }
          : { outcome: "cancelled" },
      };
    }

    // ask_owner: requires OwnerNotifyPort; fail closed if unavailable
    if (!this.opts.ownerNotify) {
      const denyOpt = pickDenyOption(ctx.options);
      return {
        outcome: denyOpt
          ? { outcome: "selected", optionId: denyOpt.optionId }
          : { outcome: "cancelled" },
      };
    }

    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        const entry = this.pending.get(requestId);
        if (!entry) return;
        this.pending.delete(requestId);
        if (entry.cardMsgId) {
          void this.opts.ownerNotify?.updateCard?.(entry.cardMsgId, "⏱️ 已超时自动拒绝 (fail-closed)");
        }
        const denyOpt = pickDenyOption(ctx.options);
        resolve({
          outcome: denyOpt
            ? { outcome: "selected", optionId: denyOpt.optionId }
            : { outcome: "cancelled" },
        });
      }, this.approvalTimeoutMs);

      const pendingEntry: PendingApproval = {
        requestId,
        traceId: ctx.traceId,
        options: ctx.options,
        resolve: (outcome) => resolve({ outcome }),
        timer,
      };
      this.pending.set(requestId, pendingEntry);

      void this.opts.ownerNotify!
        .notify({
          kind: "permission_approval",
          title: `权限审批: ${ctx.toolTitle}`,
          body: `Agent: ${ctx.workerId}\nProfile: ${ctx.grant.profile}\nSession: ${ctx.sessionKey}\nTool: ${ctx.toolTitle}`,
          traceId: ctx.traceId,
          permissionRequestId: requestId,
          actions: ctx.options.map((o) => ({
            id: o.optionId,
            label: o.name ?? o.kind ?? o.optionId,
            style: isAllowKind(o.kind) ? "primary" : isDenyKind(o.kind) ? "danger" : "default",
          })),
        })
        .then((res) => {
          pendingEntry.cardMsgId = res.cardMsgId;
        })
        .catch(() => {
          // If card delivery itself fails, fail closed immediately
          this.resolveApproval(requestId, "__deny__");
        });
    });
  }

  /**
   * Resolves a pending `ask_owner` permission request from an OwnerBot card callback.
   */
  resolveApproval(requestId: string, decisionOrOptionId: string): boolean {
    const entry = this.pending.get(requestId);
    if (!entry) return false;
    clearTimeout(entry.timer);
    this.pending.delete(requestId);

    let chosen: AcpPermissionOption | undefined;
    if (decisionOrOptionId === "__allow__" || decisionOrOptionId === "allow") {
      chosen = pickAllowOption(entry.options);
    } else if (decisionOrOptionId === "__deny__" || decisionOrOptionId === "deny") {
      chosen = pickDenyOption(entry.options);
    } else {
      chosen = entry.options.find((o) => o.optionId === decisionOrOptionId);
    }

    if (entry.cardMsgId) {
      const label = chosen ? `${chosen.name ?? chosen.optionId}` : "已取消";
      void this.opts.ownerNotify?.updateCard?.(entry.cardMsgId, `✅ 已处理: ${label}`);
    }

    entry.resolve(
      chosen ? { outcome: "selected", optionId: chosen.optionId } : { outcome: "cancelled" }
    );
    return true;
  }

  listPendingIds(): string[] {
    return [...this.pending.keys()];
  }

  cancelAll(): void {
    for (const [id, entry] of this.pending.entries()) {
      clearTimeout(entry.timer);
      entry.resolve({ outcome: "cancelled" });
      this.pending.delete(id);
    }
  }

  private defaultEvaluate(ctx: AcpPermissionRequestContext): PermissionPolicyDecision {
    const lowerTitle = ctx.toolTitle.toLowerCase();
    for (const allowed of this.autoAllowNames) {
      if (lowerTitle.includes(allowed.toLowerCase())) {
        return "auto_allow";
      }
    }

    const isReadOnlyProfile =
      ctx.grant.profile.endsWith("_ro") ||
      ctx.grant.profile === "tool_only" ||
      ctx.grant.executionMode === "observation";

    const isDestructive =
      (ctx.toolKind ? DESTRUCTIVE_OR_WRITE_KINDS.has(ctx.toolKind.toLowerCase()) : false) ||
      DESTRUCTIVE_TITLE_RE.test(ctx.toolTitle);

    if (isReadOnlyProfile && isDestructive) {
      return "auto_deny";
    }

    if (ctx.grant.profile === "owner") {
      return isDestructive && this.opts.ownerNotify ? "ask_owner" : "auto_allow";
    }

    return isDestructive ? "auto_deny" : "auto_allow";
  }
}

function isAllowKind(kind?: string): boolean {
  return kind === "allow_once" || kind === "allow_always";
}

function isDenyKind(kind?: string): boolean {
  return kind === "reject_once" || kind === "reject_always";
}

function pickAllowOption(options: AcpPermissionOption[]): AcpPermissionOption | undefined {
  return (
    options.find((o) => o.kind === "allow_once") ??
    options.find((o) => o.kind === "allow_always") ??
    options[0]
  );
}

function pickDenyOption(options: AcpPermissionOption[]): AcpPermissionOption | undefined {
  return (
    options.find((o) => o.kind === "reject_once") ??
    options.find((o) => o.kind === "reject_always")
  );
}
