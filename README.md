# `agent_framework_acp` (v0.4.0)

A **two-layer, universal Agent Client Protocol (ACP) Runtime Framework** built on `@agentclientprotocol/sdk`.

## Architecture: Universal Kernel + Domain Presets

```text
Any Event / Trigger Source (IM, Web UI, Webhook, CI/CD, Alerts, Batch Jobs, Cron, CLI)
                           │
                           ▼
┌──────────────────────────────────────────────────────────────────────┐
│  Layer 2: Domain Presets (e.g. `src/presets/chat-proxy/`)            │
│  - Default-Deny PolicyEngine (`rules` + stealth `passiveRules`,      │
│    compatible with static agents AND `agent: auto` + `delegateTargets`)
│  - Fast `interceptors[]` (`/kk`, `/stop`, `/clear`) & `observers[]`  │
│  - YAML `ConfigLoader` + safe atomic `PolicyHotReloader`             │
│  - DualTrackCoalescer, OwnerYield, DraftOutbox CAS, DeliveryFuse     │
│  - Pluggable Chat MCP tools + `createChatProxyAdminRoutes`           │
└──────────────────────────┬───────────────────────────────────────────┘
                           │ strict unidirectional dependency (test-enforced)
                           ▼
┌──────────────────────────────────────────────────────────────────────┐
│  Layer 1: Universal ACP Session Runtime Kernel (`src/kernel/`)       │
│  ZERO IM / domain coupling. Core primitive: `SessionSpec -> Turn`    │
│  - `SessionRuntime` (runTurn, cancelTurn, attachPastSession)         │
│  - `AcpClientManager` (Codex / Agy / Claude over native stdio ACP    │
│    with native session-level `systemPrompt` & `session/load`)        │
│  - `TurnRouter` (semantic/keyword routing with allowlist & stickiness)│
│  - `delegate_to_worker` & `WorkflowRunner` (multi-worker pipelines)  │
│  - `SessionMcpHub` + `stdio-shim` (loopback per-session MCP tools)   │
│  - `PermissionBroker` (real-time ACP permission interception)        │
│  - `HumanEscalationBroker` + `ask_human` (Human-in-the-Loop Q&A)     │
│  - `AdminHttpServer` (loopback HTTP + live SSE + pluggable routes)   │
│  - `MultiLaneSessionScheduler` (per-session FIFO + arbitrary lanes)  │
│  - `KernelStore` (SQLite WAL sessions, lease/fencing jobs, dedupe)   │
│  - `ObservabilityBus` (live normalized events & trace history)       │
└──────────────────────────────────────────────────────────────────────┘
```

## Subpath Exports

- `agent-framework-acp/kernel` — Pure Layer 1 universal ACP Session Runtime (zero IM/chat coupling)
- `agent-framework-acp/presets/chat-proxy` — Official Chat / Personal Proxy preset built on `SessionRuntime`
- `agent-framework-acp` — Convenience root barrel re-exporting both layers

## Commands

```bash
npm run typecheck
npm run build
npm test
# Opt-in live end-to-end test against real `agy acp` and `codex-acp`:
LIVE_AGY_HOME=... LIVE_CODEX_ACP_BIN=... LIVE_CODEX_HOME=... npm run test:live
```
