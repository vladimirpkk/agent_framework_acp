# `agent_framework_acp`

A **two-layer, universal Agent Client Protocol (ACP) Runtime Framework** built on `@agentclientprotocol/sdk`.

## Architecture: Universal Kernel + Domain Presets

```text
Any Event / Trigger Source (IM, Web UI, Webhook, CI/CD, Alerts, Cron, CLI)
                           │
                           ▼
┌──────────────────────────────────────────────────────────────────────┐
│  Layer 2: Domain Presets (e.g. `src/presets/chat-proxy/`)            │
│  - Default-Deny PolicyEngine, DualTrackCoalescer, OwnerYield         │
│  - DraftOutbox CAS Approval, DeliveryFuse, TurnAcknowledgement       │
│  - Pluggable Chat MCP tools (`send_message`, `submit_draft`, ...)    │
└──────────────────────────┬───────────────────────────────────────────┘
                           │ strict unidirectional dependency
                           ▼
┌──────────────────────────────────────────────────────────────────────┐
│  Layer 1: Universal ACP Session Runtime Kernel (`src/kernel/`)       │
│  ZERO IM / domain coupling. Core primitive: `SessionSpec -> Turn`    │
│  - `SessionRuntime` (runTurn, cancelTurn, attachPastSession)         │
│  - `AcpClientManager` (Codex / Agy / Claude over native stdio ACP)   │
│  - `SessionMcpHub` + `stdio-shim` (loopback per-session MCP tools)   │
│  - `PermissionBroker` (per-turn evaluator + async ApprovalNotifier)  │
│  - `MultiLaneSessionScheduler` (per-session FIFO + arbitrary lanes)  │
│  - `KernelStore` (SQLite WAL sessions, lease/fencing jobs, dedupe)   │
│  - `ObservabilityBus` (live normalized events & trace history)       │
└──────────────────────────────────────────────────────────────────────┘
```

## Quick Start: Using Layer 1 Directly (Any Non-Chat Scenario)

```ts
import { SessionRuntime, AcpClientManager, mcpOkJson } from "agent-framework-acp/kernel";

const runtime = new SessionRuntime({
  acp: new AcpClientManager({
    workers: [
      { id: "codex", command: "codex-acp", args: [] },
      { id: "agy", command: "agy", args: ["acp", "--stdio"] },
    ],
  }),
  lanes: { pr_review: 4, cron: 2 },
});

await runtime.start();

const result = await runtime.runTurn({
  session: { sessionKey: "pr:org/repo#42", agent: "codex", lane: "pr_review" },
  prompt: "Review PR #42 and call post_review_comment with findings.",
  tools: [
    {
      definition: {
        name: "post_review_comment",
        description: "Post a review comment on GitHub PR",
        inputSchema: {
          type: "object",
          properties: { body: { type: "string" } },
          required: ["body"],
        },
      },
      handler: async (args) => mcpOkJson({ posted: true, body: args.body }),
    },
  ],
});
```

## Built-in Preset: `presets/chat-proxy`

`agent-framework-acp/presets/chat-proxy` provides the full IM / Personal Proxy Agent kit (`ChatProxyOrchestrator` / `PersonalAgentOrchestrator`) built strictly on top of `SessionRuntime`:
- Default-Deny `who × where × trigger` routing (`/o`, `/g`, `mention_only + TopicPresence`, `observer`, `mention_free`)
- Dual-track coalescer + L1 `PreTriageHook`
- `OwnerYield` (cancels buffered observation + aborts in-flight ACP turn + supersedes pending drafts)
- Atomic CAS `DraftOutbox` + `DeliveryFuse` + flicker-free `TurnAcknowledgement`

## Commands

```bash
npm run typecheck
npm run build
npm test
# Opt-in live end-to-end test against real `agy acp` and `codex-acp`:
LIVE_AGY_HOME=... LIVE_CODEX_ACP_BIN=... LIVE_CODEX_HOME=... npm run test:live
```
