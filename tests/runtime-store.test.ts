import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { RuntimeStore } from "../src/store/runtime-store.js";

describe("RuntimeStore (SQLite WAL)", () => {
  it("persists session threads, sticky topicPresence, and past-session attach", () => {
    const store = new RuntimeStore(":memory:");
    try {
      store.upsertThread({
        sessionKey: "sk_1",
        sessionUuid: "uuid-1",
        accountId: "acc",
        chatId: "oc_1",
        anchor: "root_1",
        agent: "codex",
        acpSessionId: "acp_orig",
        policyRevision: "rev_1",
        topicPresence: false,
        updatedAtMs: 1000,
      });
      assert.equal(store.hasTopicPresence("acc", "oc_1", "root_1"), false);

      store.setTopicPresence("acc", "oc_1", "root_1", true);
      assert.equal(store.hasTopicPresence("acc", "oc_1", "root_1"), true);

      // Re-upserting with topicPresence=false must NOT accidentally erase active presence
      store.upsertThread({
        sessionKey: "sk_1",
        sessionUuid: "uuid-1",
        accountId: "acc",
        chatId: "oc_1",
        anchor: "root_1",
        agent: "codex",
        acpSessionId: "acp_orig",
        policyRevision: "rev_1",
        topicPresence: false,
        updatedAtMs: 2000,
      });
      assert.equal(store.hasTopicPresence("acc", "oc_1", "root_1"), true);

      store.attachPastSession({
        sessionKey: "sk_2",
        sessionUuid: "uuid-2",
        accountId: "acc",
        chatId: "oc_2",
        anchor: "main",
        agent: "agy",
        acpSessionId: "acp_past_99",
        policyRevision: "rev_1",
      });
      assert.equal(store.getThread("sk_2")?.acpSessionId, "acp_past_99");
      assert.equal(store.hasTopicPresence("acc", "oc_2", "main"), true);
    } finally {
      store.close();
    }
  });

  it("enforces atomic CAS on DraftOutbox (preventing double-click sends) and OwnerYield supersede", () => {
    const store = new RuntimeStore(":memory:");
    try {
      const d1 = store.createDraft({
        traceId: "tr_1",
        chatId: "oc_watch",
        anchor: "main",
        policyRevision: "rev_1",
        text: "Suggested reply",
        reason: "Helpful context",
      });

      // Simulate concurrent double-approve: only ONE claim succeeds
      const firstClaim = store.claimDraftForSending(d1.draftId);
      const secondClaim = store.claimDraftForSending(d1.draftId);
      assert.ok(firstClaim);
      assert.equal(firstClaim.status, "sending");
      assert.equal(secondClaim, null);

      store.markDraftSent(d1.draftId, "om_sent_1");
      assert.equal(store.getDraft(d1.draftId)?.status, "sent");
      assert.equal(store.getDraft(d1.draftId)?.sentMsgId, "om_sent_1");

      // Test failed_retryable can be reclaimed, while failed_uncertain stays locked
      const d2 = store.createDraft({
        traceId: "tr_2",
        chatId: "oc_watch",
        anchor: "main",
        policyRevision: "rev_1",
        text: "Draft 2",
      });
      assert.ok(store.claimDraftForSending(d2.draftId));
      store.markDraftFailed(d2.draftId, true);
      assert.equal(store.getDraft(d2.draftId)?.status, "failed_retryable");
      assert.ok(store.claimDraftForSending(d2.draftId, "Edited draft 2"));
      assert.equal(store.getDraft(d2.draftId)?.text, "Edited draft 2");
      store.markDraftFailed(d2.draftId, false);
      assert.equal(store.getDraft(d2.draftId)?.status, "failed_uncertain");
      assert.equal(store.claimDraftForSending(d2.draftId), null);

      // OwnerYield supersedes pending drafts only
      const d3 = store.createDraft({
        traceId: "tr_3",
        chatId: "oc_watch",
        anchor: "main",
        policyRevision: "rev_1",
        text: "Pending draft 3",
        ownerCardMsgId: "om_card_3",
      });
      const superseded = store.supersedePendingDraftsByOwner("oc_watch", "main");
      assert.equal(superseded.length, 1);
      assert.equal(superseded[0]?.draftId, d3.draftId);
      assert.equal(store.getDraft(d3.draftId)?.status, "superseded_by_owner");
      assert.equal(store.claimDraftForSending(d3.draftId), null);
    } finally {
      store.close();
    }
  });

  it("supports schedule lease claiming with monotonic fencing tokens and system pause", () => {
    const store = new RuntimeStore(":memory:");
    try {
      const job = store.createJob({
        kind: "once",
        sourceChatId: "oc_1",
        sourceAnchor: "main",
        agent: "codex",
        payload: { prompt: "check build" },
        runAtMs: 1000,
      });

      const claimedA = store.claimDueJobs("worker_A", 5000, 5, 2000);
      assert.equal(claimedA.length, 1);
      assert.equal(claimedA[0]?.fencingToken, 1);

      // While leased, worker_B cannot claim it
      const claimedB = store.claimDueJobs("worker_B", 5000, 5, 3000);
      assert.equal(claimedB.length, 0);

      // Once lease expires, worker_B claims with fencingToken=2
      const claimedB2 = store.claimDueJobs("worker_B", 5000, 5, 8000);
      assert.equal(claimedB2.length, 1);
      assert.equal(claimedB2[0]?.fencingToken, 2);

      // Old worker_A with stale fencingToken=1 cannot renew or complete
      assert.equal(store.renewJobLease(job.jobId, 1, 5000, 8100), false);
      assert.equal(store.renewJobLease(job.jobId, 2, 5000, 8100), true);
      assert.equal(store.markJobConsumed(job.jobId, 2, "occ_2"), true);
      assert.equal(store.markJobConsumed(job.jobId, 2, "occ_2_dup"), false);

      store.pauseJobBySystem(job.jobId, 2, "policy_revoked");
      const paused = store.getJob(job.jobId);
      assert.equal(paused?.status, "paused");
      assert.equal(paused?.pausedBy, "system");
      assert.equal(paused?.pauseReason, "policy_revoked");
    } finally {
      store.close();
    }
  });

  it("retains dedupe_ledger when side_effect_possible=1 and releases otherwise", () => {
    const store = new RuntimeStore(":memory:");
    try {
      assert.equal(store.claimInput("k1", "sk", 60_000, 1000), true);
      assert.equal(store.claimInput("k1", "sk", 60_000, 1001), false);
      store.releaseInputIfNoSideEffect("k1");
      assert.equal(store.claimInput("k1", "sk", 60_000, 1002), true);

      store.markInputSideEffectPossible("k1");
      store.releaseInputIfNoSideEffect("k1");
      // Must still be locked!
      assert.equal(store.claimInput("k1", "sk", 60_000, 1003), false);

      // Expires after TTL
      assert.equal(store.claimInput("k1", "sk", 60_000, 70_000), true);
    } finally {
      store.close();
    }
  });
});
