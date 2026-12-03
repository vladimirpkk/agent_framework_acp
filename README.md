# `agent_framework_acp`

Cleanroom, scenario-agnostic Personal Proxy Agent **framework layer** built on the **Agent Client Protocol (ACP) SDK (`@agentclientprotocol/sdk`)**.

## Core Modules

| Module | Path | Responsibility |
| :--- | :--- | :--- |
| Core & Provenance | `src/core/` | Normalized event/grant types, deterministic `sessionKey` / UUIDv5, `agent-runtime-turn/v1` anti-injection envelope |
| Channel Ports | `src/channel/types.ts` | Transport-neutral `ChannelGatewayPort` and `OwnerNotifyPort` (zero IM SDK coupling) |
| Policy Engine | `src/policy/engine.ts` | Default-Deny `who × where × trigger` rule table (`/o`, `/g`, `mention_only` + `Topic Presence`, `observer`, `mention_free`), hard owner-only security invariants, `policyRevision` fingerprinting & dry-run simulator |
| Runtime Store | `src/store/runtime-store.ts` | Crash-safe `node:sqlite` WAL store (`session_threads`, `delivery_ledger`, `draft_outbox` CAS FSM, `deferred_schedules` lease/fencing, `dedupe_ledger`) |
| Pipeline | `src/pipeline/` | 3-lane `MultiLaneSessionScheduler` (`interactive` / `observe` / `schedule`), `DualTrackCoalescer` + L1 `PreTriageHook`, transactional `TurnOutputController` + `DeliveryFuse` + flicker-free `TurnAcknowledgement` |
| Session MCP Hub | `src/mcp/` | Loopback per-session MCP server (`127.0.0.1:<ephemeral>`, timing-safe Bearer token, dynamic port-gated tools) + universal `stdio-shim.ts` |
| ACP Layer | `src/acp/` | `AcpClientManager` (native stdio NDJSON via `@agentclientprotocol/sdk`, `session/new`, `session/load`, `session/set_config_option`, `session/cancel` + hard-kill fallback, `session/list`) & `PermissionBroker` |
| Observability | `src/admin/event-bus.ts` | Normalized live event bus & trace history feeding `agent-console` |
| Orchestrator | `src/runtime/orchestrator.ts` | `PersonalAgentOrchestrator` tying Gateway, Policy, Coalescer, Scheduler, MCP Hub, ACP, Draft approval, `OwnerYield`, Past-session attach, and Scheduled jobs together |

## Commands

```bash
npm run typecheck
npm run build
npm test
# Opt-in live end-to-end test against real `agy acp` and `codex-acp`:
npm run test:live
```
