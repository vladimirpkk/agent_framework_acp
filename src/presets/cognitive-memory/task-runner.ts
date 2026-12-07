import YAML from "yaml";
import {
  HeuristicDecisionEngine,
  type DecisionEngine,
  type TaskFeasibilityVerdict,
} from "./decision-engine.js";
import type { CreateInboxInput, InboxStore } from "./inbox-store.js";
import type { TaskExecutor, TaskPriority, TaskRecord, TaskStore } from "./task-store.js";

// -------------------- Block 3B: Strategy Pattern + Dynamic Assessment + 3-Source Wakeup --------------------

export interface TaskPolicyRule {
  name: string;
  match?: {
    categories?: string[];
    projects?: string[];
    chatIds?: string[];
    priorities?: TaskPriority[];
  };
  /** Ordered fallback chain of strategy names (e.g. ["agent_bugfix", "agent_prep", "human_only"]). */
  strategyChain: string[];
  /** Hard red line: if true, never allow agent execution regardless of dynamic assessment. */
  lockHuman?: boolean;
}

export interface TaskPolicyConfig {
  defaultStrategyChain: string[];
  rules: TaskPolicyRule[];
}

export function parseTaskPolicyYaml(rawYaml: string): TaskPolicyConfig {
  const parsed = YAML.parse(rawYaml) as Partial<TaskPolicyConfig> | null;
  return {
    defaultStrategyChain:
      Array.isArray(parsed?.defaultStrategyChain) && parsed.defaultStrategyChain.length > 0
        ? parsed.defaultStrategyChain.map(String)
        : ["ask_owner", "human_only"],
    rules: Array.isArray(parsed?.rules) ? parsed.rules : [],
  };
}

export interface TaskFeasibilityAssessor {
  assess(task: TaskRecord): Promise<{ verdict: TaskFeasibilityVerdict; reason?: string }>;
}

export type TaskStepOutcome =
  | { kind: "completed"; summary?: string; artifacts?: Record<string, unknown> }
  | { kind: "cancelled"; reason?: string; artifacts?: Record<string, unknown> }
  | { kind: "waiting_external"; waitReason: string; artifacts?: Record<string, unknown> }
  | {
      kind: "waiting_inbox";
      inboxRequest: Omit<CreateInboxInput, "parentTaskId" | "ring">;
      artifacts?: Record<string, unknown>;
    }
  | {
      kind: "handoff";
      targetStrategy: string;
      targetExecutor?: TaskExecutor;
      reason: string;
      artifacts?: Record<string, unknown>;
      notifyInbox?: Omit<CreateInboxInput, "parentTaskId" | "ring">;
    }
  | { kind: "failed"; error: string; artifacts?: Record<string, unknown> };

export type TaskWakeupSource = "thread_reply" | "external_event" | "inbox_resolved";

export interface TaskWakeupEvent {
  /** Optional idempotency key so duplicate thread + platform webhooks never double-fire. */
  eventId?: string;
  source: TaskWakeupSource;
  taskId?: string;
  threadRef?: string;
  kind: string;
  payload?: Record<string, unknown>;
}

export interface TaskExecutionContext {
  tasks: TaskStore;
  inbox: InboxStore;
  emitInbox: (req: Omit<CreateInboxInput, "parentTaskId" | "ring">) => string;
}

/**
 * Pluggable Task Execution Strategy interface (works equally for R&D bugfix,
 * PRD review prep, human-only reminders, or Owner approval routing).
 */
export interface TaskExecutionStrategy {
  readonly name: string;
  readonly defaultExecutor: TaskExecutor;
  execute(task: TaskRecord, ctx: TaskExecutionContext): Promise<TaskStepOutcome>;
  onEvent?(
    task: TaskRecord,
    event: TaskWakeupEvent,
    ctx: TaskExecutionContext
  ): Promise<TaskStepOutcome>;
}

/** Built-in strategy: task belongs to human; keep cleanly open in the work task list. */
export const HUMAN_ONLY_STRATEGY: TaskExecutionStrategy = {
  name: "human_only",
  defaultExecutor: "human",
  async execute(_task) {
    return { kind: "waiting_external", waitReason: "assigned_to_human" };
  },
  async onEvent(_task, event) {
    if (event.kind === "owner_completed" || event.kind === "merged") {
      return { kind: "completed", summary: `Closed via ${event.source}:${event.kind}` };
    }
    return { kind: "waiting_external", waitReason: "assigned_to_human" };
  },
};

/** Built-in safe fallback strategy: asks Owner via Inbox card without taking autonomous action. */
export const ASK_OWNER_STRATEGY: TaskExecutionStrategy = {
  name: "ask_owner",
  defaultExecutor: "human",
  async execute(task) {
    return {
      kind: "waiting_inbox",
      inboxRequest: {
        kind: "ask_decision",
        title: `请确认任务执行方式：${task.title}`,
        summary: task.detail || `分类: ${task.category}，优先级: ${task.priority.toUpperCase()}`,
        options: [
          { id: "agent_workflow", label: "🤖 批准 Agent 开发提 MR" },
          { id: "human_only", label: "👀 我自己处理" },
          { id: "cancel_task", label: "关闭忽略" },
        ],
      },
    };
  },
  async onEvent(_task, event) {
    const chosen = String(event.payload?.chosenOptionId ?? "");
    if (chosen === "cancel_task" || chosen === "dismiss") {
      return {
        kind: "cancelled",
        reason: "owner_dismissed_task",
      };
    }
    if (chosen === "human_only" || chosen === "takeover") {
      return {
        kind: "handoff",
        targetStrategy: "human_only",
        targetExecutor: "human",
        reason: "owner_selected_human_only",
      };
    }
    if (chosen === "agent" || chosen === "agent_workflow") {
      return {
        kind: "handoff",
        targetStrategy: "agent_workflow",
        targetExecutor: "agent",
        reason: "owner_approved_agent_workflow",
      };
    }
    if (chosen) {
      return {
        kind: "handoff",
        targetStrategy: chosen,
        targetExecutor: "agent",
        reason: `owner_selected_${chosen}`,
      };
    }
    return { kind: "waiting_external", waitReason: "awaiting_owner_choice" };
  },
};

export interface TaskRunnerOptions {
  tasks: TaskStore;
  inbox: InboxStore;
  policy?: TaskPolicyConfig;
  decisionEngine?: DecisionEngine;
  assessor?: TaskFeasibilityAssessor;
  strategies?: TaskExecutionStrategy[];
  maxConcurrency?: number;
}

/**
 * Clean, scenario-agnostic Task Runner implementing:
 * 1. Declarative static policy rules + fallback strategy chain
 * 2. Dynamic feasibility assessment (can downgrade gracefully to prep_only / human_only)
 * 3. Mid-flight `handoff` preserving partial artifacts on the SAME work task
 * 4. 3-source unified wakeup (`thread_reply` / `external_event` / `inbox_resolved`)
 */
export class TaskRunner {
  private readonly strategies = new Map<string, TaskExecutionStrategy>();
  private readonly policy: TaskPolicyConfig;
  private readonly assessor: TaskFeasibilityAssessor;
  private readonly seenEvents = new Set<string>();
  private readonly runningIds = new Set<string>();
  private readonly maxConcurrency: number;

  constructor(private readonly opts: TaskRunnerOptions) {
    this.policy = opts.policy ?? { defaultStrategyChain: ["ask_owner", "human_only"], rules: [] };
    const dec = opts.decisionEngine ?? new HeuristicDecisionEngine();
    this.assessor = opts.assessor ?? {
      assess: async (task) => {
        const r = await dec.assessTaskFeasibility({
          title: task.title,
          detail: task.detail,
          category: task.category,
        });
        return { verdict: r.verdict, reason: r.reason };
      },
    };
    this.maxConcurrency = Math.max(1, opts.maxConcurrency ?? 2);

    this.registerStrategy(HUMAN_ONLY_STRATEGY);
    this.registerStrategy(ASK_OWNER_STRATEGY);
    for (const s of opts.strategies ?? []) this.registerStrategy(s);

    // Wire Block 4 Inbox resolution straight into unified wakeup
    opts.inbox.onResolved(async (item) => {
      if (!item.parentTaskId) return;
      await this.dispatchEvent({
        eventId: `inbox:${item.id}`,
        source: "inbox_resolved",
        taskId: item.parentTaskId,
        kind: item.resolution?.chosenOptionId || item.kind,
        payload: {
          inboxId: item.id,
          chosenOptionId: item.resolution?.chosenOptionId,
          note: item.resolution?.note,
        },
      });
    });
  }

  registerStrategy(strategy: TaskExecutionStrategy): void {
    this.strategies.set(strategy.name, strategy);
  }

  /** Resolves static policy rule + dynamic feasibility into the chosen Strategy name. */
  async resolveStrategy(task: TaskRecord): Promise<{
    strategyName: string;
    ruleName: string;
    verdict?: TaskFeasibilityVerdict;
    reason?: string;
  }> {
    const rule = this.matchRule(task);
    const chain = rule?.strategyChain?.length ? rule.strategyChain : this.policy.defaultStrategyChain;
    const ruleName = rule?.name ?? "default";

    if (rule?.lockHuman) {
      return { strategyName: "human_only", ruleName, verdict: "cannot_do", reason: "static_lock_human" };
    }

    const first = chain[0] ?? "ask_owner";
    if (first === "human_only" || first === "ask_owner") {
      return { strategyName: first, ruleName };
    }

    // Dynamic feasibility check before running an autonomous agent strategy
    const assess = await this.assessor.assess(task);
    if (assess.verdict === "executable") {
      return { strategyName: first, ruleName, verdict: assess.verdict, reason: assess.reason };
    }
    if (assess.verdict === "prep_only") {
      const prep = chain.find((s) => s.includes("prep")) ?? chain[1] ?? "human_only";
      return { strategyName: prep, ruleName, verdict: assess.verdict, reason: assess.reason };
    }
    if (assess.verdict === "need_info") {
      return {
        strategyName: this.strategies.has("ask_owner") ? "ask_owner" : "human_only",
        ruleName,
        verdict: assess.verdict,
        reason: assess.reason,
      };
    }
    // cannot_do -> downgrade to human_only (or last fallback in chain)
    const fallback = chain.includes("human_only") ? "human_only" : (chain[chain.length - 1] ?? "human_only");
    return { strategyName: fallback, ruleName, verdict: assess.verdict, reason: assess.reason };
  }

  /** Routes & executes a specific task (supports bounded handoff hops). */
  async runTask(taskId: string, overrideStrategy?: string): Promise<TaskRecord | null> {
    if (this.runningIds.has(taskId) || this.runningIds.size >= this.maxConcurrency) {
      return this.opts.tasks.getByIdInternal(taskId);
    }
    const task = this.opts.tasks.getByIdInternal(taskId);
    if (!task || task.status === "done" || task.status === "cancelled") return task;

    this.runningIds.add(taskId);
    try {
      let strategyName = overrideStrategy ?? task.strategy;
      if (!strategyName) {
        const routed = await this.resolveStrategy(task);
        strategyName = routed.strategyName;
        this.opts.tasks.update(taskId, {
          strategy: strategyName,
          logEntry: {
            event: "routed",
            strategy: strategyName,
            detail: `rule=${routed.ruleName}${routed.verdict ? ` verdict=${routed.verdict}` : ""}${routed.reason ? ` (${routed.reason})` : ""}`,
          },
        });
      }

      // Execute with up to 3 bounded handoff transitions
      for (let hop = 0; hop < 3; hop++) {
        const current = this.opts.tasks.getByIdInternal(taskId)!;
        const strategy = this.strategies.get(strategyName) ?? HUMAN_ONLY_STRATEGY;

        this.opts.tasks.update(taskId, {
          status: "in_progress",
          strategy: strategy.name,
          executor: strategy.defaultExecutor,
          logEntry: { event: "execute_start", strategy: strategy.name, detail: `hop=${hop}` },
        });

        const outcome = await strategy.execute(
          this.opts.tasks.getByIdInternal(taskId)!,
          this.buildCtx(current)
        );
        const nextStrategy = this.applyOutcome(taskId, strategy.name, outcome);
        if (!nextStrategy) break;
        strategyName = nextStrategy;
      }

      return this.opts.tasks.getByIdInternal(taskId);
    } finally {
      this.runningIds.delete(taskId);
    }
  }

  /** Pulls highest-priority open tasks up to available concurrency slots. */
  async runNextQueued(): Promise<TaskRecord[]> {
    const slots = Math.max(0, this.maxConcurrency - this.runningIds.size);
    if (slots === 0) return [];
    const candidates = this.opts.tasks.listNextOpenInternal(slots);
    const out: TaskRecord[] = [];
    for (const c of candidates) {
      const res = await this.runTask(c.id);
      if (res) out.push(res);
    }
    return out;
  }

  /**
   * 3-Source Unified Wakeup:
   * Handles real-time `thread_reply`, complementary `external_event` (MR/CI),
   * and `inbox_resolved` events through one idempotent entry point.
   */
  async dispatchEvent(event: TaskWakeupEvent): Promise<TaskRecord[]> {
    if (event.eventId) {
      if (this.seenEvents.has(event.eventId)) return [];
      this.seenEvents.add(event.eventId);
      if (this.seenEvents.size > 5000) {
        const first = this.seenEvents.values().next().value;
        if (first) this.seenEvents.delete(first);
      }
    }

    const targets: TaskRecord[] = [];
    if (event.taskId) {
      const t = this.opts.tasks.getByIdInternal(event.taskId);
      if (t && t.status !== "done" && t.status !== "cancelled") targets.push(t);
    } else if (event.threadRef) {
      targets.push(...this.opts.tasks.findActiveByThreadRef(event.threadRef));
    }

    const updated: TaskRecord[] = [];
    for (const task of targets) {
      const strategy = this.strategies.get(task.strategy ?? "human_only") ?? HUMAN_ONLY_STRATEGY;
      if (!strategy.onEvent) continue;

      this.opts.tasks.update(task.id, {
        logEntry: {
          event: `wakeup:${event.source}`,
          strategy: strategy.name,
          detail: `kind=${event.kind}`,
        },
      });

      const outcome = await strategy.onEvent(
        this.opts.tasks.getByIdInternal(task.id)!,
        event,
        this.buildCtx(task)
      );
      const handoffTarget = this.applyOutcome(task.id, strategy.name, outcome);
      if (handoffTarget) {
        const res = await this.runTask(task.id, handoffTarget);
        if (res) updated.push(res);
      } else {
        const latest = this.opts.tasks.getByIdInternal(task.id);
        if (latest) updated.push(latest);
      }
    }

    return updated;
  }

  private applyOutcome(taskId: string, strategyName: string, outcome: TaskStepOutcome): string | null {
    const task = this.opts.tasks.getByIdInternal(taskId);
    if (!task) return null;

    if (outcome.kind === "completed") {
      this.opts.tasks.update(taskId, {
        status: "done",
        artifactsMerge: outcome.artifacts,
        closeReason: outcome.summary ?? "completed",
        logEntry: { event: "completed", strategy: strategyName, detail: outcome.summary ?? "done" },
      });
      return null;
    }

    if (outcome.kind === "cancelled") {
      this.opts.tasks.update(taskId, {
        status: "cancelled",
        artifactsMerge: outcome.artifacts,
        closeReason: outcome.reason ?? "cancelled",
        logEntry: { event: "cancelled", strategy: strategyName, detail: outcome.reason ?? "cancelled" },
      });
      return null;
    }

    if (outcome.kind === "waiting_external") {
      this.opts.tasks.update(taskId, {
        status: "waiting_external",
        artifactsMerge: outcome.artifacts,
        logEntry: { event: "waiting_external", strategy: strategyName, detail: outcome.waitReason },
      });
      return null;
    }

    if (outcome.kind === "waiting_inbox") {
      const inboxItem = this.opts.inbox.create({
        ...outcome.inboxRequest,
        parentTaskId: taskId,
        chatId: outcome.inboxRequest.chatId ?? task.chatId,
        ring: "owner_private",
      });
      this.opts.tasks.update(taskId, {
        status: "waiting_inbox",
        artifactsMerge: { ...(outcome.artifacts ?? {}), pendingInboxId: inboxItem.id },
        logEntry: { event: "waiting_inbox", strategy: strategyName, detail: `inbox=${inboxItem.id}` },
      });
      return null;
    }

    if (outcome.kind === "handoff") {
      if (outcome.notifyInbox) {
        this.opts.inbox.create({
          ...outcome.notifyInbox,
          parentTaskId: taskId,
          chatId: outcome.notifyInbox.chatId ?? task.chatId,
          ring: "owner_private",
        });
      }
      this.opts.tasks.update(taskId, {
        strategy: outcome.targetStrategy,
        executor: outcome.targetExecutor ?? (outcome.targetStrategy === "human_only" ? "human" : task.executor),
        artifactsMerge: outcome.artifacts,
        logEntry: {
          event: "handoff",
          strategy: outcome.targetStrategy,
          detail: `from=${strategyName} reason=${outcome.reason}`,
        },
      });
      return outcome.targetStrategy;
    }

    // failed -> preserve artifacts and notify Inbox so failure is never silent
    this.opts.inbox.create({
      kind: "task_handoff",
      title: `任务执行失败需关注：${task.title}`,
      summary: outcome.error,
      parentTaskId: taskId,
      chatId: task.chatId,
      ring: "owner_private",
    });
    this.opts.tasks.update(taskId, {
      status: "waiting_inbox",
      executor: "human",
      artifactsMerge: { ...(outcome.artifacts ?? {}), lastError: outcome.error },
      logEntry: { event: "failed", strategy: strategyName, detail: outcome.error },
    });
    return null;
  }

  private buildCtx(task: TaskRecord): TaskExecutionContext {
    return {
      tasks: this.opts.tasks,
      inbox: this.opts.inbox,
      emitInbox: (req) =>
        this.opts.inbox.create({
          ...req,
          parentTaskId: task.id,
          chatId: req.chatId ?? task.chatId,
          ring: "owner_private",
        }).id,
    };
  }

  private matchRule(task: TaskRecord): TaskPolicyRule | undefined {
    for (const rule of this.policy.rules) {
      const m = rule.match;
      if (!m) return rule;
      if (m.categories?.length && !m.categories.includes(task.category)) continue;
      if (m.projects?.length && (!task.project || !m.projects.includes(task.project))) continue;
      if (m.chatIds?.length && (!task.chatId || !m.chatIds.includes(task.chatId))) continue;
      if (m.priorities?.length && !m.priorities.includes(task.priority)) continue;
      return rule;
    }
    return undefined;
  }
}
