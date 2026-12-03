import type { NormalizedAgentEvent, TurnSummary } from "../core/types.js";

export type EventListener = (event: NormalizedAgentEvent) => void;

export interface ActiveTurnView {
  traceId: string;
  sessionKey: string;
  chatId: string;
  anchor: string;
  agent: string;
  lane: string;
  executionMode: string;
  profile: string;
  startedAtMs: number;
  lastTool?: string;
}

/**
 * In-process observability hub feeding future `agent-console` SSE streams
 * and trace inspection endpoints.
 */
export class ObservabilityBus {
  private readonly listeners = new Set<EventListener>();
  private readonly activeTurns = new Map<string, ActiveTurnView>();
  private readonly recentEvents: NormalizedAgentEvent[] = [];
  private readonly recentSummaries: TurnSummary[] = [];
  private readonly maxEvents: number;
  private readonly maxSummaries: number;

  constructor(options?: { maxEvents?: number; maxSummaries?: number }) {
    this.maxEvents = options?.maxEvents ?? 2000;
    this.maxSummaries = options?.maxSummaries ?? 200;
  }

  subscribe(listener: EventListener): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  emit(event: NormalizedAgentEvent): void {
    this.recentEvents.push(event);
    if (this.recentEvents.length > this.maxEvents) {
      this.recentEvents.splice(0, this.recentEvents.length - this.maxEvents);
    }

    if (event.kind === "tool_start") {
      const active = this.activeTurns.get(event.traceId);
      if (active) active.lastTool = event.title;
    }

    for (const listener of this.listeners) {
      try {
        listener(event);
      } catch {
        // Never allow an observer listener to break runtime execution
      }
    }
  }

  registerActiveTurn(view: ActiveTurnView): void {
    this.activeTurns.set(view.traceId, view);
  }

  completeActiveTurn(traceId: string, summary: TurnSummary): void {
    this.activeTurns.delete(traceId);
    this.recentSummaries.push(summary);
    if (this.recentSummaries.length > this.maxSummaries) {
      this.recentSummaries.splice(0, this.recentSummaries.length - this.maxSummaries);
    }
  }

  listActiveTurns(): ActiveTurnView[] {
    return [...this.activeTurns.values()];
  }

  getTraceEvents(traceId: string): NormalizedAgentEvent[] {
    return this.recentEvents.filter((e) => e.traceId === traceId);
  }

  listRecentSummaries(limit = 50): TurnSummary[] {
    return this.recentSummaries.slice(-limit).reverse();
  }
}
