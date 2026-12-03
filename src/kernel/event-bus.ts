import type { NormalizedAgentEvent, TurnExecutionResult } from "./types.js";

export type EventListener = (event: NormalizedAgentEvent) => void;

export interface ActiveTurnView {
  traceId: string;
  sessionKey: string;
  agent: string;
  lane: string;
  startedAtMs: number;
  lastTool?: string;
  metadata?: Record<string, unknown>;
}

/**
 * Scenario-agnostic in-process observability bus feeding any SSE console,
 * telemetry sink, or trace inspector.
 */
export class ObservabilityBus {
  private readonly listeners = new Set<EventListener>();
  private readonly activeTurns = new Map<string, ActiveTurnView>();
  private readonly recentEvents: NormalizedAgentEvent[] = [];
  private readonly recentResults: TurnExecutionResult[] = [];
  private readonly maxEvents: number;
  private readonly maxResults: number;

  constructor(options?: { maxEvents?: number; maxResults?: number }) {
    this.maxEvents = options?.maxEvents ?? 2000;
    this.maxResults = options?.maxResults ?? 200;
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

  completeActiveTurn(traceId: string, result: TurnExecutionResult): void {
    this.activeTurns.delete(traceId);
    this.recentResults.push(result);
    if (this.recentResults.length > this.maxResults) {
      this.recentResults.splice(0, this.recentResults.length - this.maxResults);
    }
  }

  listActiveTurns(): ActiveTurnView[] {
    return [...this.activeTurns.values()];
  }

  getTraceEvents(traceId: string): NormalizedAgentEvent[] {
    return this.recentEvents.filter((e) => e.traceId === traceId);
  }

  listRecentResults(limit = 50): TurnExecutionResult[] {
    return this.recentResults.slice(-limit).reverse();
  }
}
