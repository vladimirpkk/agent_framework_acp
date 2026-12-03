import type { ChannelGatewayPort, OutboundMessage, OutboundSendResult } from "../channel/types.js";
import type { ExecutionMode, OutputPort, TurnDisposition, TurnGrant } from "../core/types.js";

export class DeliveryFuseError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "DeliveryFuseError";
  }
}

export interface TurnOutputOptions {
  traceId: string;
  grant: TurnGrant;
  maxDirectMessages?: number;
  deliveryFuseMs?: number;
  verifyBeforeDeliver?: () => string | null;
}

/**
 * Transactional per-turn output controller:
 * - Enforces OutputPort capability whitelist from TurnGrant
 * - Enforces maxDirectMessages quota & normalized per-turn text dedup
 * - Wraps physical send in a hard DeliveryFuse timeout (never blindly retries uncertain sends)
 * - Computes canonical TurnDisposition (never sends fallback after >=1 confirmed send or in stealth mode)
 */
export class TurnOutputController {
  private sentCount = 0;
  private attemptedCount = 0;
  private deliveryUncertain = false;
  private readonly sentNormalizedTexts = new Set<string>();
  private readonly draftIds: string[] = [];
  private whisperCount = 0;
  private recordCount = 0;
  private closed = false;

  private readonly maxDirectMessages: number;
  private readonly deliveryFuseMs: number;

  constructor(private readonly opts: TurnOutputOptions) {
    this.maxDirectMessages = opts.maxDirectMessages ?? 4;
    this.deliveryFuseMs = opts.deliveryFuseMs ?? 60_000;
  }

  getStats() {
    return {
      sentCount: this.sentCount,
      attemptedCount: this.attemptedCount,
      deliveryUncertain: this.deliveryUncertain,
      draftIds: [...this.draftIds],
      whisperCount: this.whisperCount,
      recordCount: this.recordCount,
    };
  }

  hasPort(port: OutputPort): boolean {
    return this.opts.grant.allowedOutputPorts.includes(port);
  }

  close(): void {
    this.closed = true;
  }

  async sendDirect(
    gateway: ChannelGatewayPort,
    message: OutboundMessage
  ): Promise<{ ok: boolean; msgId?: string; skippedReason?: string; error?: string }> {
    if (this.closed) {
      return { ok: false, error: "turn_output_closed" };
    }
    if (!this.hasPort("direct_reply")) {
      return { ok: false, error: "port_not_granted:direct_reply" };
    }
    if (this.deliveryUncertain) {
      return { ok: false, error: "delivery_uncertain_locked" };
    }
    if (this.sentCount >= this.maxDirectMessages) {
      return { ok: false, error: "max_messages_per_run_exceeded" };
    }

    const guardRejection = this.opts.verifyBeforeDeliver?.();
    if (guardRejection) {
      return { ok: false, error: guardRejection };
    }

    const norm = message.text.trim().replace(/\s+/g, " ");
    if (norm && this.sentNormalizedTexts.has(norm)) {
      return { ok: true, skippedReason: "duplicate_text_in_same_turn" };
    }

    this.attemptedCount += 1;
    const ac = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const result: OutboundSendResult = await Promise.race([
        gateway.sendMessage(message, ac.signal),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            ac.abort();
            reject(new DeliveryFuseError(`delivery_fuse_exceeded (${this.deliveryFuseMs}ms)`));
          }, this.deliveryFuseMs);
        }),
      ]);

      if (result.delivered) {
        this.sentCount += 1;
        if (norm) this.sentNormalizedTexts.add(norm);
        return { ok: true, msgId: result.msgId };
      }

      if (!result.notDelivered) {
        this.deliveryUncertain = true;
      }
      return { ok: false, error: result.errorCode ?? "gateway_send_failed" };
    } catch (err) {
      this.deliveryUncertain = true;
      return {
        ok: false,
        error: err instanceof Error ? err.message : String(err),
      };
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  recordDraftSubmitted(draftId: string): void {
    this.draftIds.push(draftId);
  }

  recordWhisperSent(): void {
    this.whisperCount += 1;
  }

  recordStateWritten(): void {
    this.recordCount += 1;
  }

  settleDisposition(args: {
    executionMode: ExecutionMode;
    isError: boolean;
    wasCancelled: boolean;
    policyStale: boolean;
  }): TurnDisposition {
    if (args.policyStale) return "policy_stale";
    if (args.wasCancelled) return "cancelled";

    // Once >= 1 direct reply is confirmed delivered, NEVER emit an error fallback
    if (this.sentCount > 0) return "answered";
    if (this.draftIds.length > 0) return "drafted";
    if (this.whisperCount > 0) return "whispered";
    if (this.recordCount > 0) return "recorded";

    if (args.isError) {
      if (this.opts.grant.stealth || args.executionMode === "observation") {
        return "observe_failed";
      }
      if (this.deliveryUncertain || this.attemptedCount > 0) {
        return "fallback_suppressed";
      }
      return "fallback";
    }

    return "silent";
  }
}

/**
 * Flicker-free serialized reaction acknowledgement state machine (borrowed from AIAM TurnAcknowledgement).
 * Never executes when stealth=true (observation mode).
 */
export class TurnAcknowledgement {
  private activeMsgId: string | null = null;
  private chain: Promise<void> = Promise.resolve();
  private disposed = false;

  constructor(
    private readonly gateway: ChannelGatewayPort,
    private readonly emoji: string,
    private readonly enabled: boolean
  ) {}

  setAnchor(msgId: string): Promise<void> {
    if (!this.enabled || this.disposed) return Promise.resolve();
    this.chain = this.chain.then(async () => {
      if (this.disposed || this.activeMsgId === msgId) return;
      const previous = this.activeMsgId;
      // Add new reaction BEFORE removing previous one (zero visual flicker)
      try {
        await this.gateway.addReaction?.(msgId, this.emoji);
        this.activeMsgId = msgId;
      } catch {
        return;
      }
      if (previous) {
        try {
          await this.gateway.removeReaction?.(previous, this.emoji);
        } catch {
          // Best-effort cleanup
        }
      }
    });
    return this.chain;
  }

  clear(): Promise<void> {
    this.disposed = true;
    this.chain = this.chain.then(async () => {
      const current = this.activeMsgId;
      this.activeMsgId = null;
      if (current && this.enabled) {
        try {
          await this.gateway.removeReaction?.(current, this.emoji);
        } catch {
          // Best-effort cleanup
        }
      }
    });
    return this.chain;
  }
}
