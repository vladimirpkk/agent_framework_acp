import type { InboundMessageEvent, PersonalPrincipal, TurnGrant } from "../core/types.js";

export type PreTriageDecision =
  | { action: "discard"; reason?: string }
  | { action: "defer"; delayMs: number; reason?: string }
  | { action: "escalate"; reason?: string };

export type PreTriageHook = (batch: CoalescedBatch) => Promise<PreTriageDecision> | PreTriageDecision;

export interface CoalescedBatch {
  bucketKey: string;
  track: "interactive" | "observation";
  chatId: string;
  anchor: string;
  principal: PersonalPrincipal;
  grant: TurnGrant;
  events: InboundMessageEvent[];
}

export interface CoalescerConfig {
  interactiveWindowMs?: number;
  observationDebounceMs?: number;
  observationMaxBatchSize?: number;
  preTriageHook?: PreTriageHook;
}

interface PendingBucket {
  bucketKey: string;
  track: "interactive" | "observation";
  chatId: string;
  anchor: string;
  principal: PersonalPrincipal;
  grant: TurnGrant;
  events: InboundMessageEvent[];
  timer?: ReturnType<typeof setTimeout>;
}

/**
 * Dual-track ingress coalescer:
 * - Track A (interactive): short burst-coalescing window (e.g. 300ms) for multi-message bursts.
 * - Track B (observation): silence-debounce buffer (e.g. 30s) + maxBatchSize + pluggable L1 PreTriageHook.
 */
export class DualTrackCoalescer {
  private readonly buckets = new Map<string, PendingBucket>();
  private readonly interactiveWindowMs: number;
  private readonly observationDebounceMs: number;
  private readonly observationMaxBatchSize: number;
  private readonly preTriageHook?: PreTriageHook;

  constructor(
    private readonly handlers: {
      onDispatch: (batch: CoalescedBatch) => Promise<void> | void;
      onDeferred?: (batch: CoalescedBatch, delayMs: number, reason?: string) => Promise<void> | void;
      onDiscarded?: (batch: CoalescedBatch, reason?: string) => void;
    },
    config?: CoalescerConfig
  ) {
    this.interactiveWindowMs = config?.interactiveWindowMs ?? 300;
    this.observationDebounceMs = config?.observationDebounceMs ?? 30_000;
    this.observationMaxBatchSize = config?.observationMaxBatchSize ?? 12;
    this.preTriageHook = config?.preTriageHook;
  }

  enqueue(event: InboundMessageEvent, principal: PersonalPrincipal, grant: TurnGrant): void {
    const track: "interactive" | "observation" =
      grant.executionMode === "observation" ? "observation" : "interactive";
    const bucketKey =
      track === "observation"
        ? `observation:${event.accountId}:${event.message.chatId}:${event.message.anchor}`
        : `interactive:${event.accountId}:${event.message.chatId}:${event.message.anchor}:${grant.agent}:${grant.profile}:${grant.policyRevision}`;

    let bucket = this.buckets.get(bucketKey);
    if (!bucket) {
      bucket = {
        bucketKey,
        track,
        chatId: event.message.chatId,
        anchor: event.message.anchor,
        principal,
        grant,
        events: [],
      };
      this.buckets.set(bucketKey, bucket);
    }

    bucket.events.push(event);
    // Keep latest principal/grant metadata for the bucket
    bucket.principal = principal;
    bucket.grant = grant;

    if (bucket.timer) {
      clearTimeout(bucket.timer);
      bucket.timer = undefined;
    }

    if (track === "observation" && bucket.events.length >= this.observationMaxBatchSize) {
      void this.flushBucket(bucketKey);
      return;
    }

    const delayMs = track === "interactive" ? this.interactiveWindowMs : this.observationDebounceMs;
    if (delayMs <= 0) {
      void this.flushBucket(bucketKey);
      return;
    }

    bucket.timer = setTimeout(() => {
      void this.flushBucket(bucketKey);
    }, delayMs);
  }

  /**
   * Cancels pending buffered observation batches for (chatId, anchor) on OwnerYield.
   */
  cancelObservation(accountId: string, chatId: string, anchor: string): number {
    const key = `observation:${accountId}:${chatId}:${anchor}`;
    const bucket = this.buckets.get(key);
    if (!bucket) return 0;
    if (bucket.timer) clearTimeout(bucket.timer);
    this.buckets.delete(key);
    return bucket.events.length;
  }

  /** Flushes all pending buckets immediately (useful in tests and graceful shutdown). */
  async flushAll(): Promise<void> {
    const keys = [...this.buckets.keys()];
    for (const k of keys) {
      await this.flushBucket(k);
    }
  }

  stop(): void {
    for (const bucket of this.buckets.values()) {
      if (bucket.timer) clearTimeout(bucket.timer);
    }
    this.buckets.clear();
  }

  getPendingStats(): { interactiveBuckets: number; observationBuckets: number } {
    let interactiveBuckets = 0;
    let observationBuckets = 0;
    for (const b of this.buckets.values()) {
      if (b.track === "interactive") interactiveBuckets += 1;
      else observationBuckets += 1;
    }
    return { interactiveBuckets, observationBuckets };
  }

  private async flushBucket(bucketKey: string): Promise<void> {
    const bucket = this.buckets.get(bucketKey);
    if (!bucket) return;
    if (bucket.timer) clearTimeout(bucket.timer);
    this.buckets.delete(bucketKey);

    const batch: CoalescedBatch = {
      bucketKey: bucket.bucketKey,
      track: bucket.track,
      chatId: bucket.chatId,
      anchor: bucket.anchor,
      principal: bucket.principal,
      grant: bucket.grant,
      events: bucket.events,
    };

    if (batch.track === "observation" && this.preTriageHook) {
      const decision = await this.preTriageHook(batch);
      if (decision.action === "discard") {
        this.handlers.onDiscarded?.(batch, decision.reason);
        return;
      }
      if (decision.action === "defer") {
        await this.handlers.onDeferred?.(batch, decision.delayMs, decision.reason);
        return;
      }
    }

    await this.handlers.onDispatch(batch);
  }
}
