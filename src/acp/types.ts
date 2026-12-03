import type { RuntimeTurnEnvelope } from "../core/provenance.js";
import type { TurnGrant } from "../core/types.js";
import type { SessionMcpEndpoint } from "../mcp/session-mcp-hub.js";

export type AcpMcpTransportPreference = "auto" | "stdio-shim" | "http";

export interface AcpExternalMcpServer {
  name: string;
  transport: "stdio" | "http";
  command?: string;
  args?: string[];
  env?: Record<string, string>;
  url?: string;
  headers?: Record<string, string>;
}

export interface AcpWorkerConfig {
  /** Logical worker ID referenced by policy rules (e.g. "codex", "agy", "claude"). */
  id: string;
  command: string;
  args?: string[];
  cwd?: string;
  env?: Record<string, string>;
  /**
   * How the framework attaches its per-session `SessionMcpHub` to this ACP worker:
   * - `stdio-shim` (default for `auto`): spawns `dist/mcp/stdio-shim.js` over stdio (works identically on agy & codex)
   * - `http`: passes HTTP MCP endpoint directly (requires agent `mcpCapabilities.http`)
   */
  mcpTransport?: AcpMcpTransportPreference;
  defaultMode?: string;
  defaultModel?: string;
  /** Optional worker-level system instruction prepended to turn prompts. */
  systemPrompt?: string;
  /** Grace window after `session/cancel` before hard-killing the worker process. Default 3000ms. */
  cancelGraceMs?: number;
  /** Optional dynamic provider for extra MCP servers (e.g. browser-sidecar gated by grant.browser). */
  extraMcpServersProvider?: (grant: TurnGrant) => AcpExternalMcpServer[];
}

export interface AcpSessionHandle {
  workerId: string;
  sessionKey: string;
  sessionUuid: string;
  acpSessionId: string;
  resumed: boolean;
  rebuilt: boolean;
}

export interface AcpTurnInput {
  traceId: string;
  handle: AcpSessionHandle;
  grant: TurnGrant;
  envelope: RuntimeTurnEnvelope;
  /** Additional user/runtime instruction appended to the turn (e.g. completionGuard reminder). */
  extraInstruction?: string;
}

export interface AcpTurnResult {
  stopReason: string;
  assistantText: string;
  cancelled: boolean;
}

export interface AcpPastSessionSummary {
  acpSessionId: string;
  workerId: string;
  title?: string;
  cwd?: string;
  updatedAt?: string;
}

export interface AcpWorkerStatus {
  id: string;
  running: boolean;
  pid?: number;
  agentName?: string;
  agentVersion?: string;
  loadSessionSupported: boolean;
  listSessionsSupported: boolean;
  httpMcpSupported: boolean;
  activeSessions: number;
}

/**
 * Pluggable ACP backend contract implemented by `AcpClientManager` (real ACP SDK over stdio)
 * and deterministic mocks in unit tests.
 */
export interface AcpBackend {
  ensureSession(args: {
    workerId: string;
    sessionKey: string;
    sessionUuid: string;
    grant: TurnGrant;
    mcpEndpoint: SessionMcpEndpoint;
    existingAcpSessionId?: string;
    cwd?: string;
  }): Promise<AcpSessionHandle>;

  runTurn(input: AcpTurnInput, signal?: AbortSignal): Promise<AcpTurnResult>;

  listPastSessions?(workerId: string, cwd?: string): Promise<AcpPastSessionSummary[]>;

  getWorkerStatuses?(): AcpWorkerStatus[];

  shutdown(): Promise<void>;
}
