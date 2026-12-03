import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { KernelStore } from "../src/kernel/session-store.js";
import { ChatProxyStore } from "../src/presets/chat-proxy/chat-store.js";

describe("KernelStore + ChatProxyStore (SQLite WAL)", () => {
  it("persists universal acp_sessions and chat topicPresence cleanly", () => {
    const kernelStore = new KernelStore(":memory:");
    const chatStore = new ChatProxyStore(kernelStore);
    try {
      kernelStore.upsertSession({
        sessionKey: "sk_1",
        sessionUuid: "uuid-1",
        agent: "codex",
        acpSessionId: "acp_orig",
        revision: "rev_1",
        metadata: { chatId: "oc_1" },
        updatedAtMs: 1000,
      });
      assert.equal(kernelStore.getSession("sk_1")?.acpSessionId, "acp_orig");
      assert.equal(chatStore.hasTopicPresence("acc", "oc_1", "root_1"), false);

      chatStore.setTopicPresence("acc", "oc_1", "root_1", true);
      assert.equal(chatStore.hasTopicPresence("acc", "oc_1", "root_1"), true);
    } finally {
      kernelStore.close();
    }
  });

  it("enforces atomic CAS on DraftOutbox (preventing double-click sends) and OwnerYield supersede", () => {
    const kernelStore = new KernelStore(":memory:");
    const chatStore = new ChatProxyStore(kernelStore);
    try {
      const d1 = chatStore.createDraft({
        traceId: "tr_1",
        chatId: "oc_watch",
        anchor: "main",
        policyRevision: "rev_1",
        text: "Suggested reply",
        reason: "Helpful context",
      });

      const firstClaim = chatStore.claimDraftForSending(d1.draftId);
      const secondClaim = chatStore.claimDraftForSending(d1.draftId);
      assert.ok(firstClaim);
      assert.equal(firstClaim.status, "sending");
      assert.equal(secondClaim, null);

      chatStore.markDraftSent(d1.draftId, "om_sent_1");
      assert.equal(chatStore.getDraft(d1.draftId)?.status, "sent");
      assert.equal(chatStore.getDraft(d1.draftId)?.sentMsgId, "om_sent_1");

      const d2 = chatStore.createDraft({
        traceId: "tr_2",
        chatId: "oc_watch",
        anchor: "main",
        policyRevision: "rev_1",
        text: "Draft 2",
      });
      assert.ok(chatStore.claimDraftForSending(d2.draftId));
      chatStore.markDraftFailed(d2.draftId, true);
      assert.equal(chatStore.getDraft(d2.draftId)?.status, "failed_retryable");
      assert.ok(chatStore.claimDraftForSending(d2.draftId, "Edited draft 2"));
      assert.equal(chatStore.getDraft(d2.draftId)?.text, "Edited draft 2");
      chatStore.markDraftFailed(d2.draftId, false);
      assert.equal(chatStore.getDraft(d2.draftId)?.status, "failed_uncertain");
      assert.equal(chatStore.claimDraftForSending(d2.draftId), null);

      const d3 = chatStore.createDraft({
        traceId: "tr_3",
        chatId: "oc_watch",
        anchor: "main",
        policyRevision: "rev_1",
        text: "Pending draft 3",
        ownerCardMsgId: "om_card_3",
      });
      const superseded = chatStore.supersedePendingDraftsByOwner("oc_watch", "main");
      assert.equal(superseded.length, 1);
      assert.equal(superseded[0]?.draftId, d3.draftId);
      assert.equal(chatStore.getDraft(d3.draftId)?.status, "superseded_by_owner");
      assert.equal(chatStore.claimDraftForSending(d3.draftId), null);
    } finally {
      kernelStore.close();
    }
  });

  it("supports kernel_jobs lease claiming with monotonic fencing tokens and pause", () => {
    const store = new KernelStore(":memory:");
    try {
      const job = store.createJob({
        kind: "once",
        targetKey: "oc_1:main",
        agent: "codex",
        payload: { prompt: "check build" },
        runAtMs: 1000,
      });

      const claimedA = store.claimDueJobs("worker_A", 5000, 5, 2000);
      assert.equal(claimedA.length, 1);
      assert.equal(claimedA[0]?.fencingToken, 1);

      const claimedB = store.claimDueJobs("worker_B", 5000, 5, 3000);
      assert.equal(claimedB.length, 0);

      const claimedB2 = store.claimDueJobs("worker_B", 5000, 5, 8000);
      assert.equal(claimedB2.length, 1);
      assert.equal(claimedB2[0]?.fencingToken, 2);

      assert.equal(store.renewJobLease(job.jobId, 1, 5000, 8100), false);
      assert.equal(store.renewJobLease(job.jobId, 2, 5000, 8100), true);
      assert.equal(store.markJobConsumed(job.jobId, 2, "occ_2"), true);
      assert.equal(store.markJobConsumed(job.jobId, 2, "occ_2_dup"), false);

      store.pauseJob(job.jobId, 2, "system", "policy_revoked");
      const paused = store.getJob(job.jobId);
      assert.equal(paused?.status, "paused");
      assert.equal(paused?.pausedBy, "system");
      assert.equal(paused?.pauseReason, "policy_revoked");
    } finally {
      store.close();
    }
  });

  it("retains kernel_dedupe when side_effect_possible=1 and releases otherwise", () => {
    const store = new KernelStore(":memory:");
    try {
      assert.equal(store.claimInput("k1", "sk", 60_000, 1000), true);
      assert.equal(store.claimInput("k1", "sk", 60_000, 1001), false);
      store.releaseInputIfNoSideEffect("k1");
      assert.equal(store.claimInput("k1", "sk", 60_000, 1002), true);

      store.markInputSideEffectPossible("k1");
      store.releaseInputIfNoSideEffect("k1");
      assert.equal(store.claimInput("k1", "sk", 60_000, 1003), false);

      assert.equal(store.claimInput("k1", "sk", 60_000, 70_000), true);
    } finally {
      store.close();
    }
  });
});
