import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { AcpClientManager } from "../src/acp/client-manager.js";
import type { AcpWorkerConfig } from "../src/acp/types.js";
import type { ChannelGatewayPort, OutboundMessage } from "../src/channel/types.js";
import type { GatewayEvent, TurnSummary } from "../src/core/types.js";
import { PolicyEngine, type PolicyConfig } from "../src/policy/engine.js";
import { PersonalAgentOrchestrator } from "../src/runtime/orchestrator.js";
import { RuntimeStore } from "../src/store/runtime-store.js";

const LIVE_ENABLED = process.env.LIVE_ACP === "1";

const AGY_HOME = process.env.LIVE_AGY_HOME ?? process.env.HOME ?? "";
const CODEX_ACP_BIN = process.env.LIVE_CODEX_ACP_BIN ?? "codex-acp";
const CODEX_HOME_CLEAN = process.env.LIVE_CODEX_HOME ?? "";

function makeLivePolicy(workerId: string, cmd: string): PolicyConfig {
  return {
    ownerIds: ["ou_owner"],
    modeDefaults: {
      interactive: {
        agent: workerId,
        profile: "owner",
        stealth: false,
        requireReply: true,
        ports: ["direct_reply"],
        memoryScopes: ["shared"],
        browser: "none",
      },
    },
    rules: [
      {
        name: `owner_${workerId}`,
        who: ["owner"],
        where: ["*"],
        trigger: `command:${cmd}`,
        mode: "interactive",
        agent: workerId,
        profile: "owner",
        ports: ["direct_reply"],
        memoryScopes: ["shared"],
      },
    ],
  };
}

async function runLiveScenario(worker: AcpWorkerConfig, cmd: string): Promise<void> {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), `acp-live-${worker.id}-`));
  const dbPath = path.join(tmpDir, "runtime.db");
  const secretToken = `LIVE-${worker.id.toUpperCase()}-7391`;

  // Phase 1: Fresh session -> real MCP `send_message` via stdio-shim + memorize secret
  {
    const store = new RuntimeStore(dbPath);
    const policy = new PolicyEngine(makeLivePolicy(worker.id, cmd));
    const sent: OutboundMessage[] = [];
    const settled: TurnSummary[] = [];
    let emit!: (ev: GatewayEvent) => Promise<void>;

    const gateway: ChannelGatewayPort = {
      provider: "live-mock",
      async start(onEvent) {
        emit = async (ev) => {
          await onEvent(ev);
        };
      },
      async stop() {},
      async sendMessage(msg) {
        sent.push(msg);
        return { delivered: true, msgId: `om_live_${sent.length}` };
      },
    };

    const acp = new AcpClientManager({
      workers: [{ ...worker, cwd: tmpDir }],
    });
    const orch = new PersonalAgentOrchestrator({
      gateway,
      acp,
      policy,
      store,
      coalescerConfig: { interactiveWindowMs: 5 },
      onTurnSettled: (s) => settled.push(s),
    });

    await orch.start();
    try {
      await emit({
        type: "message.received",
        seq: 1,
        traceId: `tr_live_${worker.id}_1`,
        source: "live",
        accountId: "acc_live",
        eventTimeMs: Date.now(),
        message: {
          msgId: "om_1",
          chatId: "oc_live_1",
          chatType: "group",
          scope: "chat",
          anchor: "main",
          msgType: "text",
          content: `${cmd} Remember the secret code ${secretToken}. Now call the MCP tool send_message with a short confirmation text containing ${secretToken}.`,
        },
        sender: { id: "ou_owner", isSelfAccount: true, isBot: false, isExternal: false },
        conversation: { name: "Live Test", isExternal: false, isSelfChat: false },
        flags: { atMe: false, isGatewayEcho: false },
      });

      const deadline = Date.now() + 90_000;
      while (settled.length < 1 && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 150));
      }
      assert.equal(settled.length, 1, `${worker.id} phase 1 turn did not settle`);
      assert.equal(settled[0]?.disposition, "answered");
      assert.ok(sent.length >= 1, `${worker.id} did not deliver via send_message MCP`);
      assert.ok(
        sent.some((m) => m.text.includes(secretToken)),
        `${worker.id} delivered text did not include ${secretToken}: ${JSON.stringify(sent)}`
      );
      assert.ok(settled[0]?.acpSessionId, `${worker.id} missing acpSessionId`);
    } finally {
      await orch.stop();
      store.close();
    }
  }

  // Phase 2: Brand-new process/orchestrator instance -> cross-process `session/load` resume
  {
    const store = new RuntimeStore(dbPath);
    const policy = new PolicyEngine(makeLivePolicy(worker.id, cmd));
    const sent: OutboundMessage[] = [];
    const settled: TurnSummary[] = [];
    let emit!: (ev: GatewayEvent) => Promise<void>;

    const gateway: ChannelGatewayPort = {
      provider: "live-mock",
      async start(onEvent) {
        emit = async (ev) => {
          await onEvent(ev);
        };
      },
      async stop() {},
      async sendMessage(msg) {
        sent.push(msg);
        return { delivered: true, msgId: `om_live2_${sent.length}` };
      },
    };

    const acp = new AcpClientManager({
      workers: [{ ...worker, cwd: tmpDir }],
    });
    const orch = new PersonalAgentOrchestrator({
      gateway,
      acp,
      policy,
      store,
      coalescerConfig: { interactiveWindowMs: 5 },
      onTurnSettled: (s) => settled.push(s),
    });

    await orch.start();
    try {
      await emit({
        type: "message.received",
        seq: 2,
        traceId: `tr_live_${worker.id}_2`,
        source: "live",
        accountId: "acc_live",
        eventTimeMs: Date.now(),
        message: {
          msgId: "om_2",
          chatId: "oc_live_1",
          chatType: "group",
          scope: "chat",
          anchor: "main",
          msgType: "text",
          content: `${cmd} What was the exact secret code I asked you to remember earlier? Call send_message with ONLY that exact code.`,
        },
        sender: { id: "ou_owner", isSelfAccount: true, isBot: false, isExternal: false },
        conversation: { name: "Live Test", isExternal: false, isSelfChat: false },
        flags: { atMe: false, isGatewayEcho: false },
      });

      const deadline = Date.now() + 90_000;
      while (settled.length < 1 && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 150));
      }
      assert.equal(settled.length, 1, `${worker.id} phase 2 turn did not settle`);
      assert.equal(settled[0]?.disposition, "answered");
      assert.ok(
        sent.some((m) => m.text.includes(secretToken)),
        `${worker.id} resumed session did not remember ${secretToken}: ${JSON.stringify(sent)}`
      );
    } finally {
      await orch.stop();
      store.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  }
}

describe("Live ACP end-to-end (agy acp + codex-acp)", { skip: !LIVE_ENABLED }, () => {
  it("runs real agy acp through SessionMcpHub stdio-shim + cross-process session/load", async () => {
    await runLiveScenario(
      {
        id: "agy",
        command: "agy",
        args: ["acp", "--stdio"],
        env: { HOME: AGY_HOME },
        mcpTransport: "stdio-shim",
      },
      "/g"
    );
  });

  it("runs real codex-acp through SessionMcpHub stdio-shim + cross-process session/load", async () => {
    const env: Record<string, string> = { NO_BROWSER: "1" };
    if (CODEX_HOME_CLEAN) {
      assert.ok(fs.existsSync(CODEX_HOME_CLEAN), `LIVE_CODEX_HOME not found at ${CODEX_HOME_CLEAN}`);
      env.CODEX_HOME = CODEX_HOME_CLEAN;
    }
    await runLiveScenario(
      {
        id: "codex",
        command: CODEX_ACP_BIN,
        args: [],
        env,
        mcpTransport: "stdio-shim",
      },
      "/o"
    );
  });
});
