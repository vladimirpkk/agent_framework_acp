export interface LaneMetrics {
  active: number;
  queued: number;
  limit: number;
}

class Semaphore {
  private current = 0;
  private readonly waiters: Array<{
    resolve: () => void;
    reject: (err: unknown) => void;
    signal?: AbortSignal;
    onAbort?: () => void;
  }> = [];

  constructor(readonly limit: number) {
    if (limit < 1) throw new Error(`Semaphore limit must be >= 1, got ${limit}`);
  }

  get activeCount(): number {
    return this.current;
  }

  get queuedCount(): number {
    return this.waiters.length;
  }

  async acquire(signal?: AbortSignal): Promise<() => void> {
    if (signal?.aborted) {
      throw new AbortError("Aborted before acquiring scheduler slot");
    }
    if (this.current < this.limit) {
      this.current += 1;
      return () => this.release();
    }

    return new Promise<() => void>((resolve, reject) => {
      const waiter: (typeof this.waiters)[number] = {
        resolve: () => {
          if (waiter.signal && waiter.onAbort) {
            waiter.signal.removeEventListener("abort", waiter.onAbort);
          }
          resolve(() => this.release());
        },
        reject,
        signal,
      };
      if (signal) {
        waiter.onAbort = () => {
          const idx = this.waiters.indexOf(waiter);
          if (idx >= 0) this.waiters.splice(idx, 1);
          reject(new AbortError("Aborted while waiting in scheduler queue"));
        };
        signal.addEventListener("abort", waiter.onAbort, { once: true });
      }
      this.waiters.push(waiter);
    });
  }

  private release(): void {
    const next = this.waiters.shift();
    if (next) {
      next.resolve();
      return;
    }
    this.current = Math.max(0, this.current - 1);
  }
}

export class AbortError extends Error {
  constructor(message = "Aborted") {
    super(message);
    this.name = "AbortError";
  }
}

/**
 * Scenario-agnostic Multi-Lane Session Scheduler:
 * - Strict FIFO serialization per `sessionKey`
 * - Arbitrary named concurrency lanes (`default`, `interactive`, `observe`, `webhook`, `cron`, ...)
 *   so background workloads NEVER starve latency-sensitive lanes.
 */
export class MultiLaneSessionScheduler {
  private readonly lanes = new Map<string, Semaphore>();
  private readonly defaultLimit: number;
  private readonly sessionQueues = new Map<string, Promise<unknown>>();

  constructor(laneLimits?: Record<string, number>, defaultLimit = 4) {
    this.defaultLimit = Math.max(1, defaultLimit);
    this.lanes.set("default", new Semaphore(this.defaultLimit));
    for (const [name, limit] of Object.entries(laneLimits ?? {})) {
      this.lanes.set(name, new Semaphore(limit));
    }
  }

  getMetrics(): Record<string, LaneMetrics> {
    const out: Record<string, LaneMetrics> = {};
    for (const [name, sem] of this.lanes.entries()) {
      out[name] = {
        active: sem.activeCount,
        queued: sem.queuedCount,
        limit: sem.limit,
      };
    }
    return out;
  }

  private getOrCreateLane(laneName: string): Semaphore {
    let sem = this.lanes.get(laneName);
    if (!sem) {
      sem = new Semaphore(this.defaultLimit);
      this.lanes.set(laneName, sem);
    }
    return sem;
  }

  async run<T>(
    lane: string,
    sessionKey: string,
    task: (signal: AbortSignal) => Promise<T>,
    signal?: AbortSignal
  ): Promise<T> {
    const sem = this.getOrCreateLane(lane || "default");
    const prev = this.sessionQueues.get(sessionKey) ?? Promise.resolve();
    const effectiveSignal = signal ?? new AbortController().signal;

    const runPromise = prev
      .catch(() => undefined)
      .then(async () => {
        if (effectiveSignal.aborted) {
          throw new AbortError("Task aborted before acquiring lane slot");
        }
        const release = await sem.acquire(effectiveSignal);
        try {
          if (effectiveSignal.aborted) {
            throw new AbortError("Task aborted after acquiring lane slot");
          }
          return await task(effectiveSignal);
        } finally {
          release();
        }
      });

    const cleanup = runPromise
      .then(
        () => undefined,
        () => undefined
      )
      .finally(() => {
        if (this.sessionQueues.get(sessionKey) === cleanup) {
          this.sessionQueues.delete(sessionKey);
        }
      });
    this.sessionQueues.set(sessionKey, cleanup);

    return runPromise;
  }
}
