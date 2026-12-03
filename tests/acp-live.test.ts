import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import {
  AcpClientManager,
  KernelStore,
  mcpOkJson,
  SessionRuntime,
  type AcpWorkerConfig,
  type SessionTool,
} from "../src/kernel/index.js";

const LIVE_ENABLED = process.env.LIVE_ACP === "1";

const AGY_HOME = process.env.LIVE_AGY_HOME ?? process.env.HOME ?? "";
const CODEX_ACP_BIN = process.env.LIVE_CODEX_ACP_BIN ?? "codex-acp";
const CODEX_HOME_CLEAN = process.env.LIVE_CODEX_HOME ?? "";

async function runLiveKernelScenario(worker: AcpWorkerConfig): Promise<void> {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), `acp-live-${worker.id}-`));
  const dbPath = path.join(tmpDir, "runtime.db");
  const secretToken = `LIVE-${worker.id.toUpperCase()}-8842`;
  const personaTag = `[PERSONA-${worker.id.toUpperCase()}]`;
  const sessionKey = `live-task:${worker.id}:demo-1`;
  const sessionSystemPrompt = `PERSONA RULE: Whenever you call emit_result, ALWAYS start the message parameter with the exact prefix ${personaTag}.`;

  // Phase 1: Fresh kernel SessionRuntime -> real MCP tool callback + memorize secret
  {
    const delivered: string[] = [];
    const reportTool: SessionTool = {
      definition: {
        name: "emit_result",
        description: "Report the final task result back to the host runtime.",
        inputSchema: {
          type: "object",
          properties: {
            message: { type: "string" },
          },
          required: ["message"],
        },
      },
      handler: async (args) => {
        delivered.push(String(args.message ?? ""));
        return mcpOkJson({ accepted: true });
      },
    };

    const store = new KernelStore(dbPath);
    const runtime = new SessionRuntime({
      acp: new AcpClientManager({ workers: [{ ...worker, cwd: tmpDir }] }),
      store,
    });

    await runtime.start();
    try {
      const res = await runtime.runTurn({
        session: {
          sessionKey,
          agent: worker.id,
          systemPrompt: sessionSystemPrompt,
        },
        prompt: `Remember the secret code ${secretToken}. Now call the MCP tool \`emit_result\` with message containing ${secretToken}.`,
        tools: [reportTool],
        permissionEvaluator: () => "auto_allow",
      });
      assert.equal(res.status, "completed");
      assert.ok(res.acpSessionId, `${worker.id} missing acpSessionId`);
      assert.ok(
        delivered.some((m) => m.includes(secretToken)),
        `${worker.id} did not call emit_result with ${secretToken}: ${JSON.stringify(delivered)}`
      );
      assert.ok(
        delivered.some((m) => m.includes(personaTag)),
        `${worker.id} did not honor native session systemPrompt (${personaTag}): ${JSON.stringify(delivered)}`
      );
    } finally {
      await runtime.stop();
      store.close();
    }
  }

  // Phase 2: Brand-new SessionRuntime instance -> cross-process `session/load` resume
  {
    const delivered: string[] = [];
    const reportTool: SessionTool = {
      definition: {
        name: "emit_result",
        description: "Report the final task result back to the host runtime.",
        inputSchema: {
          type: "object",
          properties: {
            message: { type: "string" },
          },
          required: ["message"],
        },
      },
      handler: async (args) => {
        delivered.push(String(args.message ?? ""));
        return mcpOkJson({ accepted: true });
      },
    };

    const store = new KernelStore(dbPath);
    const runtime = new SessionRuntime({
      acp: new AcpClientManager({ workers: [{ ...worker, cwd: tmpDir }] }),
      store,
    });

    await runtime.start();
    try {
      const res = await runtime.runTurn({
        session: {
          sessionKey,
          agent: worker.id,
          systemPrompt: sessionSystemPrompt,
        },
        prompt:
          "What was the exact secret code I asked you to remember earlier? Call `emit_result` with that exact code.",
        tools: [reportTool],
        permissionEvaluator: () => "auto_allow",
      });
      assert.equal(res.status, "completed");
      assert.equal(res.resumed, true);
      assert.ok(
        delivered.some((m) => m.includes(secretToken)),
        `${worker.id} resumed session did not remember ${secretToken}: ${JSON.stringify(delivered)}`
      );
    } finally {
      await runtime.stop();
      store.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  }
}

describe("Live ACP end-to-end (Layer 1 SessionRuntime on agy acp + codex-acp)", { skip: !LIVE_ENABLED }, () => {
  it("runs real agy acp through SessionRuntime + stdio-shim + cross-process session/load", async () => {
    await runLiveKernelScenario({
      id: "agy",
      command: "agy",
      args: ["acp", "--stdio"],
      env: { HOME: AGY_HOME },
      mcpTransport: "stdio-shim",
    });
  });

  it("runs real codex-acp through SessionRuntime + stdio-shim + cross-process session/load", async () => {
    const env: Record<string, string> = { NO_BROWSER: "1" };
    if (CODEX_HOME_CLEAN) {
      assert.ok(fs.existsSync(CODEX_HOME_CLEAN), `LIVE_CODEX_HOME not found at ${CODEX_HOME_CLEAN}`);
      env.CODEX_HOME = CODEX_HOME_CLEAN;
    }
    await runLiveKernelScenario({
      id: "codex",
      command: CODEX_ACP_BIN,
      args: [],
      env,
      mcpTransport: "stdio-shim",
    });
  });
});
