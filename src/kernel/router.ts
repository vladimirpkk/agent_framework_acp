import type { ObservabilityBus } from "./event-bus.js";

export interface WorkerRouteProfile {
  id: string;
  description: string;
  model?: string;
  agentMode?: string;
  systemPrompt?: string;
}

export interface TurnRouterContext {
  traceId: string;
  scopeKey: string;
  inputPreview: string;
  candidates: WorkerRouteProfile[];
  previousAgent?: string;
  metadata?: Record<string, unknown>;
}

export interface TurnRouterDecision {
  agent: string;
  reason?: string;
}

/**
 * Pluggable semantic/rule task router choosing ONE worker from an allowlisted
 * set of `candidates`. Return `null` to fall back cleanly to default/sticky worker.
 */
export type TurnRouter = (
  ctx: TurnRouterContext,
  signal?: AbortSignal
) => Promise<TurnRouterDecision | null> | TurnRouterDecision | null;

export interface ResolveTurnRouteOptions {
  traceId: string;
  scopeKey: string;
  inputPreview: string;
  candidates: WorkerRouteProfile[];
  router?: TurnRouter;
  previousAgent?: string;
  fallbackAgent?: string;
  /**
   * When true (default), if `previousAgent` is still in `candidates`, prefer keeping
   * conversation continuity unless `alwaysConsultRouter` is true.
   */
  sticky?: boolean;
  /** If true, always invoke router even when sticky; router may still pick previousAgent. */
  alwaysConsultRouter?: boolean;
  /** Timeout for router call before failing open to fallback. Default 2500ms. */
  timeoutMs?: number;
  metadata?: Record<string, unknown>;
  observability?: ObservabilityBus;
}

export interface ResolvedTurnRoute {
  agent: string;
  profile?: WorkerRouteProfile;
  strategy: "router" | "sticky" | "fallback";
  reason?: string;
}

/**
 * Resolves the target ACP worker safely within a strict candidate allowlist:
 * 1. Never selects an agent outside `candidates` (security ceiling stays locked by caller).
 * 2. Honors optional topic stickiness so multi-turn follow-ups preserve session continuity.
 * 3. Fails open on timeout or router error to `fallbackAgent` / `previousAgent` / first candidate.
 */
export async function resolveTurnRoute(
  opts: ResolveTurnRouteOptions
): Promise<ResolvedTurnRoute> {
  const { candidates } = opts;
  if (candidates.length === 0) {
    throw new Error("resolveTurnRoute requires at least one candidate worker");
  }

  const candidateMap = new Map(candidates.map((c) => [c.id, c]));
  const sticky = opts.sticky ?? true;
  const validPrev =
    opts.previousAgent && candidateMap.has(opts.previousAgent) ? opts.previousAgent : undefined;
  const fallbackId =
    (opts.fallbackAgent && candidateMap.has(opts.fallbackAgent) ? opts.fallbackAgent : undefined) ??
    validPrev ??
    candidates[0]!.id;

  // Fast sticky path: skip router on follow-up turns unless explicitly asked to always consult
  if (sticky && validPrev && !opts.alwaysConsultRouter) {
    const resolved: ResolvedTurnRoute = {
      agent: validPrev,
      profile: candidateMap.get(validPrev),
      strategy: "sticky",
      reason: "sticky_previous_worker",
    };
    emitRouteEvent(opts, resolved);
    return resolved;
  }

  if (!opts.router) {
    const resolved: ResolvedTurnRoute = {
      agent: fallbackId,
      profile: candidateMap.get(fallbackId),
      strategy: "fallback",
      reason: "no_router_configured",
    };
    emitRouteEvent(opts, resolved);
    return resolved;
  }

  const timeoutMs = opts.timeoutMs ?? 2_500;
  const ac = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;

  try {
    const decision = await Promise.race([
      Promise.resolve(
        opts.router(
          {
            traceId: opts.traceId,
            scopeKey: opts.scopeKey,
            inputPreview: opts.inputPreview.slice(0, 1200),
            candidates,
            previousAgent: validPrev,
            metadata: opts.metadata,
          },
          ac.signal
        )
      ),
      new Promise<null>((resolve) => {
        timer = setTimeout(() => {
          ac.abort();
          resolve(null);
        }, timeoutMs);
      }),
    ]);

    if (decision && candidateMap.has(decision.agent)) {
      const resolved: ResolvedTurnRoute = {
        agent: decision.agent,
        profile: candidateMap.get(decision.agent),
        strategy: "router",
        reason: decision.reason,
      };
      emitRouteEvent(opts, resolved);
      return resolved;
    }

    const resolved: ResolvedTurnRoute = {
      agent: fallbackId,
      profile: candidateMap.get(fallbackId),
      strategy: "fallback",
      reason: decision ? `router_returned_disallowed_agent:${decision.agent}` : "router_timeout_or_null",
    };
    emitRouteEvent(opts, resolved);
    return resolved;
  } catch (err) {
    const resolved: ResolvedTurnRoute = {
      agent: fallbackId,
      profile: candidateMap.get(fallbackId),
      strategy: "fallback",
      reason: `router_error:${err instanceof Error ? err.message : String(err)}`,
    };
    emitRouteEvent(opts, resolved);
    return resolved;
  } finally {
    if (timer) clearTimeout(timer);
  }
}

function emitRouteEvent(opts: ResolveTurnRouteOptions, resolved: ResolvedTurnRoute): void {
  opts.observability?.emit({
    kind: "route_selected",
    traceId: opts.traceId,
    sessionKey: opts.scopeKey,
    agent: resolved.agent,
    candidates: opts.candidates.map((c) => c.id),
    strategy: resolved.strategy,
    reason: resolved.reason,
    ts: Date.now(),
  });
}

/**
 * Zero-latency keyword/regex router (great for deterministic routing or hybrid pre-routing).
 */
export function createKeywordRouter(
  rules: Array<{ pattern: RegExp; agent: string; reason?: string }>
): TurnRouter {
  return (ctx) => {
    const allowed = new Set(ctx.candidates.map((c) => c.id));
    for (const r of rules) {
      if (allowed.has(r.agent) && r.pattern.test(ctx.inputPreview)) {
        return { agent: r.agent, reason: r.reason ?? `matched:${r.pattern.source}` };
      }
    }
    return null;
  };
}

export interface OpenAiCompatibleRouterOptions {
  baseUrl: string;
  apiKey: string;
  model: string;
  /** Optional extra system guidance for the classifier. */
  systemInstruction?: string;
}

/**
 * Lightweight LLM semantic router backed by any OpenAI-compatible `/chat/completions` API
 * (e.g. a fast Flash model). Uses strict JSON output and fails open on any error.
 */
export function createOpenAiCompatibleRouter(opts: OpenAiCompatibleRouterOptions): TurnRouter {
  const endpoint = `${opts.baseUrl.replace(/\/+$/, "")}/chat/completions`;
  return async (ctx, signal) => {
    const catalog = ctx.candidates
      .map((c) => `- id: "${c.id}" — ${c.description}`)
      .join("\n");

    const sys = [
      "You are a fast task router. Pick the single best worker ID from the allowed candidates list.",
      'Respond ONLY with valid JSON: {"agent":"<candidate_id>","reason":"<short reason>"}.',
      opts.systemInstruction?.trim() ?? "",
    ]
      .filter(Boolean)
      .join("\n");

    const user = [
      `Allowed candidates:\n${catalog}`,
      ctx.previousAgent ? `Previous worker in this thread: "${ctx.previousAgent}"` : "",
      `Current task/message:\n${ctx.inputPreview}`,
    ]
      .filter(Boolean)
      .join("\n\n");

    const resp = await fetch(endpoint, {
      method: "POST",
      headers: {
        authorization: `Bearer ${opts.apiKey}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({
        model: opts.model,
        temperature: 0,
        max_tokens: 120,
        messages: [
          { role: "system", content: sys },
          { role: "user", content: user },
        ],
      }),
      signal,
    });

    if (!resp.ok) return null;
    const data = (await resp.json()) as {
      choices?: Array<{ message?: { content?: string } }>;
    };
    const raw = data.choices?.[0]?.message?.content?.trim() ?? "";
    const jsonMatch = raw.match(/\{[\s\S]*\}/);
    if (!jsonMatch) return null;
    const parsed = JSON.parse(jsonMatch[0]) as { agent?: unknown; reason?: unknown };
    if (typeof parsed.agent !== "string") return null;
    return {
      agent: parsed.agent.trim(),
      reason: typeof parsed.reason === "string" ? parsed.reason.trim() : undefined,
    };
  };
}
