import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import {
  mcpOkJson,
  PermissionBroker,
  SessionRuntime,
  type AcpBackend,
  type ApprovalRequest,
  type NormalizedAgentEvent,
  type SessionTool,
} from "../src/kernel/index.js";

describe("Layer 1 Universal Kernel (SessionRuntime — non-chat scenarios)", () => {
  it("runs a completely non-chat GitHub PR Review workflow with custom tools, lanes, past-session attach, and cancellation", async () => {
    const postedComments: Array<{ pr: string; body: string }> = [];
    const seenSessions: Array<{ sessionKey: string; existingAcpSessionId?: string }> = [];
    const events: NormalizedAgentEvent[] = [];

    let turnSeq = 0;
    const mockAcp: AcpBackend = {
      async ensureSession(args) {
        seenSessions.push({
          sessionKey: args.session.sessionKey,
          existingAcpSessionId: args.existingAcpSessionId,
        });
        return {
          workerId: args.session.agent,
          sessionKey: args.session.sessionKey,
          sessionUuid: args.sessionUuid,
          acpSessionId: args.existingAcpSessionId ?? `acp_pr_${++turnSeq}`,
          resumed: Boolean(args.existingAcpSessionId),
          rebuilt: false,
        };
      },
      async runTurn(input, signal) {
        if (typeof input.prompt === "string" && input.prompt.includes("SLOW_JOB")) {
          await new Promise<void>((resolve) => {
            signal?.addEventListener("abort", () => resolve(), { once: true });
          });
          return { stopReason: "cancelled", assistantText: "", cancelled: true };
        }

        const res = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "post_pr_comment", {
          pr: String(input.session.metadata?.pr ?? "unknown"),
          body: `Reviewed on ${input.handle.acpSessionId}`,
        });
        assert.equal(res.isError, undefined);
        return { stopReason: "end_turn", assistantText: "review complete", cancelled: false };
      },
      async shutdown() {},
    };

    const runtime = new SessionRuntime({
      acp: mockAcp,
      lanes: { pr_review: 2, incident_triage: 1 },
    });
    runtime.observability.subscribe((ev) => events.push(ev));

    const postCommentTool: SessionTool = {
      definition: {
        name: "post_pr_comment",
        description: "Post a code review comment on a GitHub PR",
        inputSchema: {
          type: "object",
          properties: {
            pr: { type: "string" },
            body: { type: "string" },
          },
          required: ["pr", "body"],
        },
      },
      handler: async (args) => {
        postedComments.push({ pr: String(args.pr), body: String(args.body) });
        return mcpOkJson({ ok: true });
      },
    };

    await runtime.start();
    try {
      // 1. Fresh PR review session
      const r1 = await runtime.runTurn({
        session: {
          sessionKey: "pr:org/repo#42",
          agent: "codex",
          lane: "pr_review",
          metadata: { pr: "org/repo#42" },
        },
        prompt: "Review PR #42",
        tools: [postCommentTool],
      });
      assert.equal(r1.status, "completed");
      assert.equal(r1.resumed, false);
      assert.equal(postedComments.length, 1);
      assert.equal(postedComments[0]?.pr, "org/repo#42");

      // 2. Second turn on same sessionKey automatically passes persisted acpSessionId
      const r2 = await runtime.runTurn({
        session: {
          sessionKey: "pr:org/repo#42",
          agent: "codex",
          lane: "pr_review",
          metadata: { pr: "org/repo#42" },
        },
        prompt: "Re-check commit 2",
        tools: [postCommentTool],
      });
      assert.equal(r2.resumed, true);
      assert.equal(seenSessions[1]?.existingAcpSessionId, r1.acpSessionId);

      // 3. Past-session attach for an incident triage session
      runtime.attachPastSession({
        sessionKey: "incident:INC-901",
        agent: "agy",
        acpSessionId: "acp_historic_inc_901",
        metadata: { pr: "INC-901" },
      });
      const r3 = await runtime.runTurn({
        session: {
          sessionKey: "incident:INC-901",
          agent: "agy",
          lane: "incident_triage",
          metadata: { pr: "INC-901" },
        },
        prompt: "Continue incident analysis",
        tools: [postCommentTool],
      });
      assert.equal(r3.acpSessionId, "acp_historic_inc_901");
      assert.equal(r3.resumed, true);

      // 4. Cancel an in-flight turn cleanly
      const slowPromise = runtime.runTurn({
        traceId: "tr_slow_1",
        session: { sessionKey: "cron:nightly", agent: "codex", lane: "incident_triage" },
        prompt: "SLOW_JOB",
      });
      await new Promise((r) => setTimeout(r, 20));
      assert.equal(runtime.cancelTurn("tr_slow_1"), true);
      const r4 = await slowPromise;
      assert.equal(r4.status, "cancelled");

      // Observability captured lifecycle events across all turns
      assert.ok(events.some((e) => e.kind === "turn_lifecycle" && e.phase === "completed"));
      assert.ok(events.some((e) => e.kind === "turn_lifecycle" && e.phase === "cancelled"));
    } finally {
      await runtime.stop();
    }
  });

  it("supports generic PermissionBroker with any ApprovalNotifier (zero IM coupling)", async () => {
    const requests: ApprovalRequest[] = [];
    const broker = new PermissionBroker({
      approver: {
        async requestApproval(req) {
          requests.push(req);
          return { handleId: `h_${requests.length}` };
        },
      },
      approvalTimeoutMs: 500,
    });

    const options = [
      { optionId: "yes", kind: "allow_once", name: "Allow" },
      { optionId: "no", kind: "reject_once", name: "Deny" },
    ];

    const pending = broker.handleRequest({
      workerId: "codex",
      acpSessionId: "s1",
      sessionKey: "pr:org/repo#42",
      traceId: "tr_perm",
      session: { sessionKey: "pr:org/repo#42", agent: "codex" },
      toolTitle: "run_command deploy.sh",
      toolKind: "execute",
      options,
    });
    await new Promise((r) => setTimeout(r, 15));
    assert.equal(requests.length, 1);
    assert.equal(broker.resolveApproval(requests[0]!.requestId, "yes"), true);
    const res = await pending;
    assert.deepEqual(res.outcome, { outcome: "selected", optionId: "yes" });
  });

  it("enforces strict architectural boundary: src/kernel/ has ZERO imports from src/presets/", () => {
    const here = path.dirname(fileURLToPath(import.meta.url));
    const kernelDir = path.resolve(here, "../../src/kernel");
    const files = fs.readdirSync(kernelDir).filter((f) => f.endsWith(".ts"));
    assert.ok(files.length >= 6);
    for (const file of files) {
      const content = fs.readFileSync(path.join(kernelDir, file), "utf8");
      assert.ok(
        !content.includes("../presets") && !content.includes("chat-proxy"),
        `Kernel file ${file} must NOT import from presets/`
      );
    }
  });
});
