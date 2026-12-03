import type { SchedulerLane } from "../core/types.js";

export interface LaneConcurrencyConfig {
  interactive: number;
  observe: number;
  schedule: number;
}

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
 * Multi-lane session scheduler:
 * - Strict FIFO serialization per `sessionKey`
 * - Independent concurrency quotas for `interactive`, `observe`, and `schedule` lanes
 *   so long observation/scheduled jobs NEVER starve live interactive chats.
 */
export class MultiLaneSessionScheduler {
  private readonly lanes: Record<SchedulerLane, Semaphore>;
  private readonly sessionQueues = new Map<string, Promise<unknown>>();

  constructor(config?: Partial<LaneConcurrencyConfig>) {
    this.lanes = {
      interactive: new Semaphore(config?.interactive ?? 4),
      observe: new Semaphore(config?.observe ?? 2),
      schedule: new Semaphore(config?.schedule ?? 2),
    };
  }

  getMetrics(): Record<SchedulerLane, LaneMetrics> {
    return {
      interactive: {
        active: this.lanes.interactive.activeCount,
        queued: this.lanes.interactive.queuedCount,
        limit: this.lanes.interactive.limit,
      },
      observe: {
        active: this.lanes.observe.activeCount,
        queued: this.lanes.observe.queuedCount,
        limit: this.lanes.observe.limit,
      },
      schedule: {
        active: this.lanes.schedule.activeCount,
        queued: this.lanes.schedule.queuedCount,
        limit: this.lanes.schedule.limit,
      },
    };
  }

  async run<T>(
    lane: SchedulerLane,
    sessionKey: string,
    task: (signal: AbortSignal) => Promise<T>,
    signal?: AbortSignal
  ): Promise<T> {
    const prev = this.sessionQueues.get(sessionKey) ?? Promise.resolve();
    const effectiveSignal = signal ?? new AbortController().signal;

    const runPromise = prev
      .catch(() => undefined)
      .then(async () => {
        if (effectiveSignal.aborted) {
          throw new AbortError("Task aborted before acquiring lane slot");
        }
        const release = await this.lanes[lane].acquire(effectiveSignal);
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
