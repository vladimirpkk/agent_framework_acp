import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { PermissionBroker } from "../src/acp/permission-broker.js";
import type { ChannelGatewayPort, OwnerNotification, OwnerNotifyPort } from "../src/channel/types.js";
import type { InboundMessageEvent, TurnGrant } from "../src/core/types.js";
import { SessionMcpHub } from "../src/mcp/session-mcp-hub.js";
import { DualTrackCoalescer, type CoalescedBatch } from "../src/pipeline/coalescer.js";
import { TurnAcknowledgement, TurnOutputController } from "../src/pipeline/delivery.js";
import { AbortError, MultiLaneSessionScheduler } from "../src/pipeline/scheduler.js";

function makeGrant(overrides: Partial<TurnGrant> = {}): TurnGrant {
  return {
    verdict: "allow",
    ruleName: "test_rule",
    executionMode: "interactive",
    lane: "interactive",
    agent: "codex",
    profile: "collab_ro",
    policyRevision: "rev_1",
    stealth: false,
    requireReply: true,
    allowedOutputPorts: ["direct_reply"],
    memoryScopes: ["shared"],
    browser: "none",
    activateTopicOnly: false,
    ...overrides,
  };
}

function makeInbound(msgId: string, text: string, chatId = "oc_1"): InboundMessageEvent {
  return {
    type: "message.received",
    seq: 1,
    traceId: `tr_${msgId}`,
    source: "live",
    accountId: "acc",
    eventTimeMs: Date.now(),
    message: {
      msgId,
      chatId,
      chatType: "group",
      scope: "chat",
      anchor: "main",
      msgType: "text",
      content: text,
    },
    sender: {
      id: "ou_u1",
      isSelfAccount: false,
      isBot: false,
      isExternal: false,
    },
    conversation: {
      isExternal: false,
      isSelfChat: false,
    },
    flags: { atMe: true, isGatewayEcho: false },
  };
}

describe("MultiLaneSessionScheduler", () => {
  it("isolates interactive lane from a saturated observe lane and serializes same sessionKey", async () => {
    const scheduler = new MultiLaneSessionScheduler({ interactive: 2, observe: 1, schedule: 1 });

    let releaseObserve!: () => void;
    const observeStarted = new Promise<void>((r) => {
      void scheduler.run("observe", "sk_obs", async () => {
        r();
        await new Promise<void>((done) => {
          releaseObserve = done;
        });
      });
    });
    await observeStarted;

    // Interactive lane must complete immediately even though observe lane is at 100% capacity
    const interactiveRes = await scheduler.run("interactive", "sk_int", async () => "fast_ok");
    assert.equal(interactiveRes, "fast_ok");

    // Same sessionKey runs strictly FIFO
    const order: string[] = [];
    const p1 = scheduler.run("interactive", "sk_fifo", async () => {
      await new Promise((r) => setTimeout(r, 25));
      order.push("first");
    });
    const p2 = scheduler.run("interactive", "sk_fifo", async () => {
      order.push("second");
    });
    await Promise.all([p1, p2]);
    assert.deepEqual(order, ["first", "second"]);

    // Queued observe task aborts cleanly via AbortSignal
    const ac = new AbortController();
    const queuedObs = scheduler.run("observe", "sk_obs_2", async () => "never", ac.signal);
    ac.abort();
    await assert.rejects(queuedObs, AbortError);

    releaseObserve();
  });
});

describe("DualTrackCoalescer", () => {
  it("coalesces interactive bursts and routes observation batches through PreTriageHook", async () => {
    const dispatched: CoalescedBatch[] = [];
    const deferred: Array<{ batch: CoalescedBatch; delayMs: number }> = [];
    const discarded: string[] = [];

    const coalescer = new DualTrackCoalescer(
      {
        onDispatch: (b) => {
          dispatched.push(b);
        },
        onDeferred: (batch, delayMs) => {
          deferred.push({ batch, delayMs });
        },
        onDiscarded: (_b, reason) => {
          discarded.push(reason ?? "none");
        },
      },
      {
        interactiveWindowMs: 25,
        observationDebounceMs: 25,
        preTriageHook: (batch) => {
          const joined = batch.events.map((e) => e.message.content).join(" ");
          if (joined.includes("noise")) return { action: "discard", reason: "low_signal" };
          if (joined.includes("later")) return { action: "defer", delayMs: 5000, reason: "wait" };
          return { action: "escalate" };
        },
      }
    );

    const principal = {
      accountId: "acc",
      actorId: "ou_u1",
      isOwner: false,
      isSelfChat: false,
      isExternalActor: false,
      isExternalChat: false,
      chatType: "group" as const,
      trigger: "mention" as const,
    };

    const gInt = makeGrant();
    coalescer.enqueue(makeInbound("m1", "part 1"), principal, gInt);
    coalescer.enqueue(makeInbound("m2", "part 2"), principal, gInt);

    const gObs = makeGrant({ executionMode: "observation", lane: "observe", stealth: true });
    coalescer.enqueue(makeInbound("m3", "just noise", "oc_obs1"), principal, gObs);
    coalescer.enqueue(makeInbound("m4", "check later", "oc_obs2"), principal, gObs);
    coalescer.enqueue(makeInbound("m5", "urgent prod bug", "oc_obs3"), principal, gObs);

    await new Promise((r) => setTimeout(r, 70));
    coalescer.stop();

    assert.equal(dispatched.length, 2);
    assert.equal(dispatched[0]?.events.length, 2);
    assert.equal(dispatched[1]?.chatId, "oc_obs3");
    assert.equal(deferred.length, 1);
    assert.equal(deferred[0]?.batch.chatId, "oc_obs2");
    assert.deepEqual(discarded, ["low_signal"]);
  });
});

describe("TurnOutputController, DeliveryFuse & TurnAcknowledgement", () => {
  it("enforces output port whitelist, dedup, DeliveryFuse lock, and TurnDisposition", async () => {
    const sent: string[] = [];
    const gateway: ChannelGatewayPort = {
      provider: "mock",
      async start() {},
      async stop() {},
      async sendMessage(msg, signal) {
        if (msg.text === "HANG") {
          await new Promise((_, rej) => {
            signal?.addEventListener("abort", () => rej(new Error("aborted")));
          });
        }
        sent.push(msg.text);
        return { delivered: true, msgId: `sent_${sent.length}` };
      },
    };

    // Observation grant forbids direct_reply
    const obsCtrl = new TurnOutputController({
      traceId: "tr_obs",
      grant: makeGrant({
        executionMode: "observation",
        stealth: true,
        allowedOutputPorts: ["submit_draft"],
      }),
    });
    const blocked = await obsCtrl.sendDirect(gateway, {
      chatId: "oc_1",
      text: "hi",
      idempotencyKey: "k1",
    });
    assert.equal(blocked.ok, false);
    assert.equal(blocked.error, "port_not_granted:direct_reply");
    assert.equal(
      obsCtrl.settleDisposition({
        executionMode: "observation",
        isError: true,
        wasCancelled: false,
        policyStale: false,
      }),
      "observe_failed"
    );

    // Interactive grant: dedup + DeliveryFuse timeout locks uncertain delivery
    const intCtrl = new TurnOutputController({
      traceId: "tr_int",
      grant: makeGrant(),
      deliveryFuseMs: 30,
    });
    const r1 = await intCtrl.sendDirect(gateway, {
      chatId: "oc_1",
      text: "Hello   world",
      idempotencyKey: "k2",
    });
    assert.equal(r1.ok, true);
    const rDup = await intCtrl.sendDirect(gateway, {
      chatId: "oc_1",
      text: "Hello world",
      idempotencyKey: "k3",
    });
    assert.equal(rDup.skippedReason, "duplicate_text_in_same_turn");
    assert.equal(sent.length, 1);

    // Once >= 1 message is sent, even an error settles as "answered" (no error fallback!)
    assert.equal(
      intCtrl.settleDisposition({
        executionMode: "interactive",
        isError: true,
        wasCancelled: false,
        policyStale: false,
      }),
      "answered"
    );

    // DeliveryFuse timeout on fresh turn sets deliveryUncertain -> fallback_suppressed
    const fuseCtrl = new TurnOutputController({
      traceId: "tr_fuse",
      grant: makeGrant(),
      deliveryFuseMs: 25,
    });
    const hung = await fuseCtrl.sendDirect(gateway, {
      chatId: "oc_1",
      text: "HANG",
      idempotencyKey: "k4",
    });
    assert.equal(hung.ok, false);
    assert.ok(hung.error?.includes("delivery_fuse_exceeded"));
    const afterLock = await fuseCtrl.sendDirect(gateway, {
      chatId: "oc_1",
      text: "retry",
      idempotencyKey: "k5",
    });
    assert.equal(afterLock.error, "delivery_uncertain_locked");
    assert.equal(
      fuseCtrl.settleDisposition({
        executionMode: "interactive",
        isError: true,
        wasCancelled: false,
        policyStale: false,
      }),
      "fallback_suppressed"
    );
  });

  it("performs flicker-free add-before-remove reaction transitions and stays silent when disabled", async () => {
    const ops: string[] = [];
    const gateway: ChannelGatewayPort = {
      provider: "mock",
      async start() {},
      async stop() {},
      async sendMessage() {
        return { delivered: true };
      },
      async addReaction(msgId, emoji) {
        ops.push(`add:${msgId}:${emoji}`);
      },
      async removeReaction(msgId, emoji) {
        ops.push(`rm:${msgId}:${emoji}`);
      },
    };

    const ack = new TurnAcknowledgement(gateway, "THINKING", true);
    await ack.setAnchor("m1");
    await ack.setAnchor("m2");
    await ack.clear();
    assert.deepEqual(ops, [
      "add:m1:THINKING",
      "add:m2:THINKING",
      "rm:m1:THINKING",
      "rm:m2:THINKING",
    ]);

    ops.length = 0;
    const stealthAck = new TurnAcknowledgement(gateway, "THINKING", false);
    await stealthAck.setAnchor("m3");
    await stealthAck.clear();
    assert.deepEqual(ops, []);
  });
});

describe("SessionMcpHub & PermissionBroker", () => {
  it("enforces Bearer auth, port-gated tools, and fail-closed unbound turn over loopback HTTP", async () => {
    const hub = new SessionMcpHub();
    await hub.start();
    try {
      const ep = hub.registerSession({
        sessionUuid: "sess-1",
        allowedOutputPorts: ["submit_draft", "whisper_owner"],
      });

      // Missing auth -> 401
      const unauth = await fetch(`${ep.url}/tools`);
      assert.equal(unauth.status, 401);

      // Valid auth -> only granted tools visible (no send_message!)
      const listResp = await fetch(`${ep.url}/tools`, {
        headers: { authorization: `Bearer ${ep.token}` },
      });
      assert.equal(listResp.status, 200);
      const { tools } = (await listResp.json()) as { tools: Array<{ name: string }> };
      const names = tools.map((t) => t.name);
      assert.ok(names.includes("submit_draft"));
      assert.ok(names.includes("whisper_owner"));
      assert.ok(!names.includes("send_message"));

      // Calling while no turn is bound -> fail-closed
      const unbound = await fetch(`${ep.url}/call`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${ep.token}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ name: "submit_draft", arguments: { text: "hi" } }),
      });
      const unboundData = (await unbound.json()) as { isError?: boolean; content: Array<{ text: string }> };
      assert.equal(unboundData.isError, true);
      assert.ok(unboundData.content[0]?.text.includes("no_active_turn_bound"));

      // Bind turn and invoke via standard MCP JSON-RPC 2.0 HTTP
      const drafts: string[] = [];
      hub.bindTurn("sess-1", {
        traceId: "tr_1",
        sessionKey: "sk_1",
        sessionUuid: "sess-1",
        chatId: "oc_1",
        anchor: "main",
        grant: makeGrant({ allowedOutputPorts: ["submit_draft", "whisper_owner"] }),
        onSendMessage: async () => ({ ok: false, error: "not_allowed" }),
        onSubmitDraft: async ({ text }) => {
          drafts.push(text);
          return { ok: true, draftId: "draft_1" };
        },
        onWhisperOwner: async () => ({ ok: true }),
      });

      const rpcResp = await fetch(ep.url, {
        method: "POST",
        headers: {
          authorization: `Bearer ${ep.token}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 7,
          method: "tools/call",
          params: { name: "submit_draft", arguments: { text: "Draft via MCP" } },
        }),
      });
      const rpcJson = (await rpcResp.json()) as { result: { isError?: boolean } };
      assert.equal(rpcJson.result.isError, undefined);
      assert.deepEqual(drafts, ["Draft via MCP"]);
    } finally {
      await hub.stop();
    }
  });

  it("auto-denies writes for read-only profiles and supports async owner approval cards", async () => {
    const cards: OwnerNotification[] = [];
    const ownerNotify: OwnerNotifyPort = {
      async notify(n) {
        cards.push(n);
        return { cardMsgId: `card_${cards.length}` };
      },
      async updateCard() {},
    };

    const broker = new PermissionBroker({ ownerNotify, approvalTimeoutMs: 500 });
    const options = [
      { optionId: "opt_allow", kind: "allow_once", name: "Allow" },
      { optionId: "opt_deny", kind: "reject_once", name: "Deny" },
    ];

    // 1. Framework MCP tool auto-allowed even in rd_ro
    const hubRes = await broker.handleRequest({
      workerId: "agy",
      acpSessionId: "s1",
      sessionKey: "sk1",
      traceId: "tr1",
      grant: makeGrant({ profile: "rd_ro" }),
      toolTitle: "personal_agent_hub/send_message",
      options,
    });
    assert.deepEqual(hubRes.outcome, { outcome: "selected", optionId: "opt_allow" });

    // 2. Shell/write tool auto-denied in rd_ro
    const roDeny = await broker.handleRequest({
      workerId: "agy",
      acpSessionId: "s1",
      sessionKey: "sk1",
      traceId: "tr1",
      grant: makeGrant({ profile: "rd_ro" }),
      toolTitle: "run_command rm -rf",
      toolKind: "execute",
      options,
    });
    assert.deepEqual(roDeny.outcome, { outcome: "selected", optionId: "opt_deny" });

    // 3. Destructive tool in owner profile asks owner & resolves on callback
    const pendingPromise = broker.handleRequest({
      workerId: "agy",
      acpSessionId: "s1",
      sessionKey: "sk1",
      traceId: "tr2",
      grant: makeGrant({ profile: "owner" }),
      toolTitle: "edit_file config.yaml",
      toolKind: "edit",
      options,
    });
    await new Promise((r) => setTimeout(r, 15));
    assert.equal(cards.length, 1);
    const reqId = cards[0]!.permissionRequestId!;
    assert.equal(broker.resolveApproval(reqId, "opt_allow"), true);
    const ownerRes = await pendingPromise;
    assert.deepEqual(ownerRes.outcome, { outcome: "selected", optionId: "opt_allow" });
  });
});
