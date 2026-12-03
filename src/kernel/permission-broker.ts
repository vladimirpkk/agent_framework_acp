import { randomUUID } from "node:crypto";
import type { ObservabilityBus } from "./event-bus.js";
import type {
  AcpPermissionOption,
  AcpPermissionRequestContext,
  ApprovalNotifier,
  PermissionEvaluator,
  PermissionPolicyDecision,
} from "./types.js";

export interface PermissionBrokerOptions {
  approver?: ApprovalNotifier;
  observability?: ObservabilityBus;
  /** Timeout before an unanswered approval fails closed to deny. Default 60s. */
  approvalTimeoutMs?: number;
  /** Tool title substrings always allowed (e.g. session MCP hub tools). */
  autoAllowToolNames?: string[];
  /** Default evaluator when the turn doesn't supply a per-turn override. */
  evaluator?: PermissionEvaluator;
}

interface PendingApproval {
  requestId: string;
  traceId: string;
  options: AcpPermissionOption[];
  handleId?: string;
  resolve: (outcome: { outcome: "selected"; optionId: string } | { outcome: "cancelled" }) => void;
  timer: ReturnType<typeof setTimeout>;
}

const DEFAULT_HUB_PREFIXES = ["acp_session_hub", "acp-session-mcp-hub", "personal_agent_hub"];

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
 * Scenario-agnostic ACP `session/request_permission` broker:
 * - Supports per-turn `permissionEvaluator` overrides OR a broker-level default evaluator
 * - Auto-allows framework session-hub MCP tools (which enforce their own session allowlist)
 * - Supports async out-of-band approval via `ApprovalNotifier` (fail-closed on timeout)
 */
export class PermissionBroker {
  private readonly pending = new Map<string, PendingApproval>();
  private readonly approvalTimeoutMs: number;
  private readonly autoAllowNames: string[];

  constructor(private readonly opts: PermissionBrokerOptions = {}) {
    this.approvalTimeoutMs = opts.approvalTimeoutMs ?? 60_000;
    this.autoAllowNames = [...DEFAULT_HUB_PREFIXES, ...(opts.autoAllowToolNames ?? [])];
  }

  async handleRequest(
    ctx: AcpPermissionRequestContext,
    overrideEvaluator?: PermissionEvaluator
  ): Promise<{ outcome: { outcome: "selected"; optionId: string } | { outcome: "cancelled" } }> {
    const decision: PermissionPolicyDecision = overrideEvaluator
      ? overrideEvaluator(ctx)
      : this.opts.evaluator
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

    // ask_approver: requires ApprovalNotifier; fail closed if unavailable
    if (!this.opts.approver) {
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
        if (entry.handleId) {
          void this.opts.approver?.updateApproval?.(entry.handleId, "Timed out (denied fail-closed)");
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

      void this.opts.approver!
        .requestApproval({
          requestId,
          traceId: ctx.traceId,
          sessionKey: ctx.sessionKey,
          workerId: ctx.workerId,
          title: ctx.toolTitle,
          toolKind: ctx.toolKind,
          metadata: ctx.session.metadata,
          options: ctx.options,
        })
        .then((res) => {
          pendingEntry.handleId = res.handleId;
        })
        .catch(() => {
          this.resolveApproval(requestId, "__deny__");
        });
    });
  }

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

    if (entry.handleId) {
      const label = chosen ? `${chosen.name ?? chosen.optionId}` : "cancelled";
      void this.opts.approver?.updateApproval?.(entry.handleId, `Resolved: ${label}`);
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

    const isDestructive =
      (ctx.toolKind ? DESTRUCTIVE_OR_WRITE_KINDS.has(ctx.toolKind.toLowerCase()) : false) ||
      DESTRUCTIVE_TITLE_RE.test(ctx.toolTitle);

    if (isDestructive) {
      return this.opts.approver ? "ask_approver" : "auto_deny";
    }
    return "auto_allow";
  }
}

export function isDestructiveToolCall(toolTitle: string, toolKind?: string): boolean {
  return (
    (toolKind ? DESTRUCTIVE_OR_WRITE_KINDS.has(toolKind.toLowerCase()) : false) ||
    DESTRUCTIVE_TITLE_RE.test(toolTitle)
  );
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
