import type { HumanEscalationBroker } from "./human-escalation.js";
import { mcpError, mcpOkJson } from "./mcp-hub.js";
import type { SessionRuntime } from "./session-runtime.js";
import type {
  PermissionEvaluator,
  SessionSystemPrompt,
  SessionTool,
  TurnExecutionResult,
} from "./types.js";

export interface DelegateTargetSpec {
  /** Logical target name exposed to the coordinator (e.g. "design_worker", "develop_worker"). */
  name: string;
  /** Configured ACP worker ID in `AcpClientManager` (defaults to `name`). */
  agent?: string;
  /** Short description shown in the tool schema so the coordinator knows when to delegate here. */
  description: string;
  /** Scheduler lane for delegated work (defaults to `"delegate"`). */
  lane?: string;
  model?: string;
  agentMode?: string;
  systemPrompt?: SessionSystemPrompt;
  cwd?: string;
  /** Explicit tools mounted on this child worker (NEVER includes `delegate_to_worker` to prevent recursion). */
  tools?: SessionTool[];
  permissionEvaluator?: PermissionEvaluator;
  /**
   * When true (default), repeated calls to the same target within the same parent session
   * reuse the same child sessionKey (so e.g. Develop Worker remembers its own edits on a Review loop).
   */
  reuseTargetSession?: boolean;
}

export interface CreateDelegateToolOptions {
  runtime: SessionRuntime;
  targets: DelegateTargetSpec[];
  /** Hard cap on nesting depth. Defaults to 1 (child workers cannot delegate further). */
  maxDepth?: number;
  /** Hard cap on delegations per parent turn. Defaults to 6. */
  maxCallsPerTurn?: number;
  /** Optional parent permission floor applied when target has no stricter evaluator. */
  parentPermissionEvaluator?: PermissionEvaluator;
  toolName?: string;
}

/**
 * Creates a standard `delegate_to_worker` MCP tool enabling a coordinator Agent
 * to invoke specialist workers (e.g. `design_worker` -> `develop_worker` -> `test_worker`)
 * directly through Layer 1 `SessionRuntime.runTurn(...)`.
 *
 * Built-in safety guardrails:
 * - Strict target allowlist (`targets`)
 * - Hard anti-recursion depth limit (default 1; child workers never receive `delegate_to_worker`)
 * - Per-turn delegation budget cap (`maxCallsPerTurn`)
 * - Full ObservabilityBus telemetry (`delegation_started` / `delegation_completed`)
 */
export function createDelegateToWorkerTool(opts: CreateDelegateToolOptions): SessionTool {
  const targetMap = new Map(opts.targets.map((t) => [t.name, t]));
  const maxDepth = opts.maxDepth ?? 1;
  const maxCallsPerTurn = opts.maxCallsPerTurn ?? 6;
  const callsByTrace = new Map<string, number>();

  const targetListDesc = opts.targets
    .map((t) => `"${t.name}" (${t.description})`)
    .join("; ");

  return {
    definition: {
      name: opts.toolName ?? "delegate_to_worker",
      description: `Delegate a focused subtask to a specialist worker and receive its result. Allowed targets: ${targetListDesc}.`,
      inputSchema: {
        type: "object",
        properties: {
          target: {
            type: "string",
            enum: opts.targets.map((t) => t.name),
            description: "Name of the specialist worker target to invoke.",
          },
          task: {
            type: "string",
            description: "Clear, self-contained task description and expected deliverable.",
          },
          context: {
            type: "string",
            description: "Optional relevant context, prior design output, or review feedback.",
          },
        },
        required: ["target", "task"],
      },
    },
    handler: async (args, ctx) => {
      const currentDepth =
        typeof ctx.metadata?.delegationDepth === "number" ? ctx.metadata.delegationDepth : 0;
      if (currentDepth >= maxDepth) {
        return mcpError(`delegation_depth_exceeded (max=${maxDepth})`);
      }

      const targetName = typeof args.target === "string" ? args.target.trim() : "";
      const task = typeof args.task === "string" ? args.task.trim() : "";
      if (!targetName || !task) {
        return mcpError("invalid_arguments:target_and_task_required");
      }

      const spec = targetMap.get(targetName);
      if (!spec) {
        return mcpError(`delegate_target_not_allowed:${targetName}`);
      }

      const usedCalls = callsByTrace.get(ctx.traceId) ?? 0;
      if (usedCalls >= maxCallsPerTurn) {
        return mcpError(`max_delegations_per_turn_exceeded (max=${maxCallsPerTurn})`);
      }
      callsByTrace.set(ctx.traceId, usedCalls + 1);

      const reuse = spec.reuseTargetSession ?? true;
      const childSessionKey = reuse
        ? `delegate:${ctx.sessionKey}:${encodeURIComponent(spec.name)}`
        : `delegate:${ctx.sessionKey}:${encodeURIComponent(spec.name)}:${usedCalls + 1}`;
      const childAgent = spec.agent ?? spec.name;
      const contextStr = typeof args.context === "string" ? args.context.trim() : "";
      const childPrompt = contextStr
        ? `CONTEXT:\n${contextStr}\n\nTASK:\n${task}`
        : task;

      opts.runtime.observability.emit({
        kind: "delegation_started",
        traceId: ctx.traceId,
        sessionKey: ctx.sessionKey,
        agent: ctx.agent,
        targetAgent: childAgent,
        childSessionKey,
        taskPreview: task.slice(0, 160),
        ts: Date.now(),
      });

      const res = await opts.runtime.runTurn({
        traceId: `${ctx.traceId}:del:${usedCalls + 1}`,
        session: {
          sessionKey: childSessionKey,
          agent: childAgent,
          lane: spec.lane ?? "delegate",
          model: spec.model,
          agentMode: spec.agentMode,
          systemPrompt: spec.systemPrompt,
          cwd: spec.cwd,
          metadata: {
            ...(ctx.metadata ?? {}),
            parentTraceId: ctx.traceId,
            parentSessionKey: ctx.sessionKey,
            delegationTarget: spec.name,
            delegationDepth: currentDepth + 1,
          },
        },
        prompt: childPrompt,
        tools: spec.tools ?? [],
        permissionEvaluator: spec.permissionEvaluator ?? opts.parentPermissionEvaluator,
        signal: ctx.signal,
      });

      opts.runtime.observability.emit({
        kind: "delegation_completed",
        traceId: ctx.traceId,
        sessionKey: ctx.sessionKey,
        agent: ctx.agent,
        targetAgent: childAgent,
        childSessionKey,
        status: res.status,
        durationMs: res.durationMs,
        ts: Date.now(),
      });

      if (res.status !== "completed") {
        return mcpError(`delegation_${res.status}: ${res.error ?? res.stopReason ?? "unknown"}`);
      }

      return mcpOkJson({
        target: spec.name,
        agent: childAgent,
        childSessionKey,
        acpSessionId: res.acpSessionId,
        output: res.assistantText,
        durationMs: res.durationMs,
      });
    },
  };
}

// -------------------- Explicit Multi-Stage Workflow Pipeline --------------------

export type StageOutcomeDecision =
  | { action: "next" }
  | { action: "loop_to"; stageId: string; feedback: string }
  | { action: "stop"; reason?: string };

export interface WorkflowStage {
  id: string;
  agent: string;
  lane?: string;
  model?: string;
  agentMode?: string;
  systemPrompt?: SessionSystemPrompt;
  cwd?: string;
  tools?: SessionTool[];
  permissionEvaluator?: PermissionEvaluator;
  /** Build the prompt for this stage given the accumulated artifacts from previous stages. */
  buildPrompt: (state: WorkflowRunState) => string;
  /** Optional gate after this stage (e.g. review/test stage looping back to develop stage). */
  evaluateOutcome?: (
    result: TurnExecutionResult,
    state: WorkflowRunState
  ) => Promise<StageOutcomeDecision> | StageOutcomeDecision;
  /** Optional human checkpoint via `HumanEscalationBroker` after this stage completes. */
  humanGate?: {
    broker: HumanEscalationBroker;
    buildQuestion: (result: TurnExecutionResult, state: WorkflowRunState) => {
      question: string;
      context?: string;
      options?: Array<{ id: string; label: string }>;
    };
    onHumanResponse?: (
      resolution: { answered: boolean; answer?: string; chosenOptionId?: string; timedOut?: boolean },
      state: WorkflowRunState
    ) => StageOutcomeDecision;
  };
}

export interface WorkflowRunState {
  workflowId: string;
  initialInput: string;
  outputs: Record<string, string>;
  history: Array<{ stageId: string; attempt: number; result: TurnExecutionResult }>;
  lastFeedback?: string;
  humanNotes: Record<string, string>;
}

export interface WorkflowRunResult {
  workflowId: string;
  status: "completed" | "stopped" | "failed" | "max_loops_exceeded";
  stopReason?: string;
  state: WorkflowRunState;
}

/**
 * Deterministic multi-worker pipeline runner built directly on Layer 1 `SessionRuntime`
 * (e.g. `design -> [human gate] -> develop -> test/review` with bounded feedback loops).
 */
export class WorkflowRunner {
  constructor(private readonly runtime: SessionRuntime) {}

  async run(args: {
    workflowId: string;
    initialInput: string;
    stages: WorkflowStage[];
    /** Hard cap on total loop-backs to guarantee termination. Default 2. */
    maxLoops?: number;
    signal?: AbortSignal;
  }): Promise<WorkflowRunResult> {
    const { workflowId, initialInput, stages, signal } = args;
    const maxLoops = args.maxLoops ?? 2;
    const stageIndexById = new Map(stages.map((s, i) => [s.id, i]));

    const state: WorkflowRunState = {
      workflowId,
      initialInput,
      outputs: {},
      history: [],
      humanNotes: {},
    };

    let idx = 0;
    let loopsUsed = 0;
    const attemptsByStage = new Map<string, number>();

    while (idx < stages.length) {
      if (signal?.aborted) {
        return { workflowId, status: "stopped", stopReason: "aborted", state };
      }

      const stage = stages[idx]!;
      const attempt = (attemptsByStage.get(stage.id) ?? 0) + 1;
      attemptsByStage.set(stage.id, attempt);

      const sessionKey = `workflow:${encodeURIComponent(workflowId)}:${encodeURIComponent(stage.id)}`;
      const prompt = stage.buildPrompt(state);

      const res = await this.runtime.runTurn({
        traceId: `wf_${workflowId}_${stage.id}_${attempt}`,
        session: {
          sessionKey,
          agent: stage.agent,
          lane: stage.lane ?? "workflow",
          model: stage.model,
          agentMode: stage.agentMode,
          systemPrompt: stage.systemPrompt,
          cwd: stage.cwd,
          metadata: { workflowId, stageId: stage.id, attempt },
        },
        prompt,
        tools: stage.tools,
        permissionEvaluator: stage.permissionEvaluator,
        signal,
      });

      state.history.push({ stageId: stage.id, attempt, result: res });
      if (res.status !== "completed") {
        return {
          workflowId,
          status: res.status === "cancelled" ? "stopped" : "failed",
          stopReason: res.error ?? res.status,
          state,
        };
      }

      state.outputs[stage.id] = res.assistantText;
      state.lastFeedback = undefined;

      // Optional human approval/feedback checkpoint (e.g. approve design before coding)
      if (stage.humanGate) {
        const q = stage.humanGate.buildQuestion(res, state);
        const humanRes = await stage.humanGate.broker.askHuman({
          traceId: res.traceId,
          sessionKey,
          workerId: stage.agent,
          question: q.question,
          context: q.context,
          options: q.options,
          signal,
        });
        if (humanRes.answer) {
          state.humanNotes[stage.id] = humanRes.answer;
        }
        if (stage.humanGate.onHumanResponse) {
          const decision = stage.humanGate.onHumanResponse(humanRes, state);
          const next = applyStageDecision(decision, stageIndexById, state, loopsUsed, maxLoops);
          if (next.done) {
            return { workflowId, status: next.status, stopReason: next.reason, state };
          }
          if (next.jumped) {
            idx = next.nextIndex;
            loopsUsed = next.loopsUsed;
            continue;
          }
        } else if (!humanRes.answered) {
          return {
            workflowId,
            status: "stopped",
            stopReason: humanRes.timedOut ? "human_gate_timeout" : "human_gate_unanswered",
            state,
          };
        }
      }

      if (stage.evaluateOutcome) {
        const decision = await stage.evaluateOutcome(res, state);
        const next = applyStageDecision(decision, stageIndexById, state, loopsUsed, maxLoops);
        if (next.done) {
          return { workflowId, status: next.status, stopReason: next.reason, state };
        }
        if (next.jumped) {
          idx = next.nextIndex;
          loopsUsed = next.loopsUsed;
          continue;
        }
      }

      idx += 1;
    }

    return { workflowId, status: "completed", state };
  }
}

function applyStageDecision(
  decision: StageOutcomeDecision,
  stageIndexById: Map<string, number>,
  state: WorkflowRunState,
  loopsUsed: number,
  maxLoops: number
):
  | { done: true; status: WorkflowRunResult["status"]; reason?: string }
  | { done: false; jumped: false }
  | { done: false; jumped: true; nextIndex: number; loopsUsed: number } {
  if (decision.action === "next") {
    return { done: false, jumped: false };
  }
  if (decision.action === "stop") {
    return { done: true, status: "stopped", reason: decision.reason };
  }
  const targetIdx = stageIndexById.get(decision.stageId);
  if (targetIdx === undefined) {
    return { done: true, status: "failed", reason: `unknown_loop_stage:${decision.stageId}` };
  }
  if (loopsUsed >= maxLoops) {
    return { done: true, status: "max_loops_exceeded", reason: `max_loops=${maxLoops}` };
  }
  state.lastFeedback = decision.feedback;
  return { done: false, jumped: true, nextIndex: targetIdx, loopsUsed: loopsUsed + 1 };
}
