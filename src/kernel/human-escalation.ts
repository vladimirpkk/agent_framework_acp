import { randomUUID } from "node:crypto";
import type { ObservabilityBus } from "./event-bus.js";
import { mcpError, mcpOkJson } from "./mcp-hub.js";
import type { SessionTool } from "./types.js";

export interface HumanEscalationRequest {
  escalationId: string;
  traceId: string;
  sessionKey: string;
  workerId: string;
  question: string;
  context?: string;
  options?: Array<{ id: string; label: string }>;
  metadata?: Record<string, unknown>;
  createdAtMs: number;
}

export interface HumanEscalationResolution {
  answered: boolean;
  answer?: string;
  chosenOptionId?: string;
  respondedBy?: string;
  timedOut?: boolean;
}

/**
 * Scenario-agnostic out-of-band human escalation channel (OwnerBot card, Web Console, Slack, CLI).
 */
export interface HumanEscalationNotifier {
  notifyEscalation(req: HumanEscalationRequest): Promise<{ handleId?: string }>;
  updateEscalation?(handleId: string, statusText: string): Promise<void>;
}

export interface HumanEscalationBrokerOptions {
  notifier?: HumanEscalationNotifier;
  observability?: ObservabilityBus;
  /** Default wait timeout before returning `{ answered: false, timedOut: true }`. Default 5 minutes. */
  defaultTimeoutMs?: number;
}

interface PendingEscalation {
  request: HumanEscalationRequest;
  handleId?: string;
  resolve: (res: HumanEscalationResolution) => void;
  timer: ReturnType<typeof setTimeout>;
}

/**
 * Universal Human-in-the-Loop Escalation Broker:
 * Allows any ACP agent (open DM proxy, R&D assistant, data labeling, ops) to pause
 * and ask a human operator for a free-text instruction or choice, then resume with
 * the human's answer as trusted input.
 */
export class HumanEscalationBroker {
  private readonly pending = new Map<string, PendingEscalation>();
  private readonly defaultTimeoutMs: number;

  constructor(private readonly opts: HumanEscalationBrokerOptions = {}) {
    this.defaultTimeoutMs = opts.defaultTimeoutMs ?? 5 * 60_000;
  }

  async askHuman(args: {
    traceId: string;
    sessionKey: string;
    workerId: string;
    question: string;
    context?: string;
    options?: Array<{ id: string; label: string }>;
    metadata?: Record<string, unknown>;
    timeoutMs?: number;
    signal?: AbortSignal;
  }): Promise<HumanEscalationResolution> {
    if (args.signal?.aborted) {
      return { answered: false };
    }

    const escalationId = `esc_${randomUUID().slice(0, 12)}`;
    const request: HumanEscalationRequest = {
      escalationId,
      traceId: args.traceId,
      sessionKey: args.sessionKey,
      workerId: args.workerId,
      question: args.question,
      context: args.context,
      options: args.options,
      metadata: args.metadata,
      createdAtMs: Date.now(),
    };

    this.opts.observability?.emit({
      kind: "escalation_requested",
      traceId: args.traceId,
      sessionKey: args.sessionKey,
      agent: args.workerId,
      escalationId,
      question: args.question,
      ts: request.createdAtMs,
    });

    const timeoutMs = args.timeoutMs ?? this.defaultTimeoutMs;

    return new Promise<HumanEscalationResolution>((resolve) => {
      const cleanupAndResolve = (res: HumanEscalationResolution) => {
        args.signal?.removeEventListener("abort", onAbort);
        this.opts.observability?.emit({
          kind: "escalation_resolved",
          traceId: args.traceId,
          sessionKey: args.sessionKey,
          agent: args.workerId,
          escalationId,
          answered: res.answered,
          timedOut: res.timedOut,
          ts: Date.now(),
        });
        resolve(res);
      };

      const onAbort = () => {
        const entry = this.pending.get(escalationId);
        if (!entry) return;
        clearTimeout(entry.timer);
        this.pending.delete(escalationId);
        if (entry.handleId) {
          void this.opts.notifier?.updateEscalation?.(entry.handleId, "Cancelled");
        }
        cleanupAndResolve({ answered: false });
      };

      const timer = setTimeout(() => {
        const entry = this.pending.get(escalationId);
        if (!entry) return;
        this.pending.delete(escalationId);
        if (entry.handleId) {
          void this.opts.notifier?.updateEscalation?.(entry.handleId, "Timed out waiting for human response");
        }
        cleanupAndResolve({ answered: false, timedOut: true });
      }, timeoutMs);

      const pendingEntry: PendingEscalation = {
        request,
        resolve: cleanupAndResolve,
        timer,
      };
      this.pending.set(escalationId, pendingEntry);
      args.signal?.addEventListener("abort", onAbort, { once: true });

      if (this.opts.notifier) {
        void this.opts.notifier
          .notifyEscalation(request)
          .then((res) => {
            pendingEntry.handleId = res.handleId;
          })
          .catch(() => {
            // Keep pending so operator can still respond via AdminHttpServer if notifier failed
          });
      }
    });
  }

  resolveEscalation(
    escalationId: string,
    input: { answer?: string; chosenOptionId?: string; respondedBy?: string }
  ): boolean {
    const entry = this.pending.get(escalationId);
    if (!entry) return false;
    clearTimeout(entry.timer);
    this.pending.delete(escalationId);

    if (entry.handleId) {
      const summary = input.answer ?? input.chosenOptionId ?? "answered";
      void this.opts.notifier?.updateEscalation?.(entry.handleId, `Resolved: ${summary.slice(0, 120)}`);
    }

    entry.resolve({
      answered: true,
      answer: input.answer,
      chosenOptionId: input.chosenOptionId,
      respondedBy: input.respondedBy,
    });
    return true;
  }

  listPending(): HumanEscalationRequest[] {
    return [...this.pending.values()].map((e) => e.request);
  }

  cancelAll(): void {
    for (const [id, entry] of this.pending.entries()) {
      clearTimeout(entry.timer);
      this.pending.delete(id);
      entry.resolve({ answered: false });
    }
  }
}

/**
 * Creates a standard pluggable `ask_human` MCP tool backed by `HumanEscalationBroker`.
 */
export function createAskHumanTool(
  broker: HumanEscalationBroker,
  options?: { toolName?: string; timeoutMs?: number }
): SessionTool {
  return {
    definition: {
      name: options?.toolName ?? "ask_human",
      description:
        "Escalate a question, decision, or approval request to the human operator and wait for their instruction before continuing.",
      inputSchema: {
        type: "object",
        properties: {
          question: {
            type: "string",
            description: "Clear, concise question or decision needed from the human operator.",
          },
          context: {
            type: "string",
            description: "Brief summary of what you already checked or found.",
          },
          options: {
            type: "array",
            items: {
              type: "object",
              properties: {
                id: { type: "string" },
                label: { type: "string" },
              },
              required: ["id", "label"],
            },
          },
        },
        required: ["question"],
      },
    },
    handler: async (args, ctx) => {
      const question = typeof args.question === "string" ? args.question.trim() : "";
      if (!question) return mcpError("invalid_arguments:question_required");
      const rawOptions = Array.isArray(args.options) ? args.options : undefined;
      const parsedOptions = rawOptions
        ?.filter(
          (o): o is { id: string; label: string } =>
            Boolean(o && typeof o === "object" && typeof (o as { id?: unknown }).id === "string" && typeof (o as { label?: unknown }).label === "string")
        )
        .map((o) => ({ id: o.id, label: o.label }));

      const res = await broker.askHuman({
        traceId: ctx.traceId,
        sessionKey: ctx.sessionKey,
        workerId: ctx.agent,
        question,
        context: typeof args.context === "string" ? args.context : undefined,
        options: parsedOptions,
        metadata: ctx.metadata,
        timeoutMs: options?.timeoutMs,
        signal: ctx.signal,
      });
      return mcpOkJson(res);
    },
  };
}
