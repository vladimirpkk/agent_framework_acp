import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";

export interface SessionRecord {
  sessionKey: string;
  sessionUuid: string;
  agent: string;
  acpSessionId: string;
  revision?: string;
  metadata: Record<string, unknown>;
  updatedAtMs: number;
}

export interface KernelJobRecord {
  jobId: string;
  kind: string;
  targetKey: string;
  agent: string;
  payload: Record<string, unknown>;
  runAtMs: number;
  cronExpr?: string;
  status: "active" | "paused" | "completed" | "failed";
  pausedBy?: "system" | "operator";
  pauseReason?: string;
  leaseOwner?: string;
  leaseUntilMs: number;
  fencingToken: number;
  inputConsumedToken?: string;
  failureCount: number;
  maxAttempts: number;
  updatedAtMs: number;
}

/**
 * Scenario-agnostic SQLite WAL store for core ACP runtime primitives:
 * 1. `acp_sessions`: durable sessionKey <-> acpSessionId mapping + past-session attach
 * 2. `kernel_jobs`: crash-safe delayed/recurring jobs with lease + monotonic fencing tokens
 * 3. `kernel_dedupe`: TTL-bounded idempotency ledger with side-effect-safe retention
 *
 * Exposes `getDatabase()` so higher-level presets (e.g. ChatProxyStore) can co-locate
 * domain-specific tables inside the exact same WAL SQLite database if desired.
 */
export class KernelStore {
  private readonly db: DatabaseSync;

  constructor(dbPath: string) {
    if (dbPath !== ":memory:") {
      fs.mkdirSync(path.dirname(dbPath), { recursive: true, mode: 0o700 });
    }
    this.db = new DatabaseSync(dbPath);
    this.db.exec("PRAGMA busy_timeout = 5000;");
    this.db.exec("PRAGMA journal_mode = WAL;");
    this.db.exec("PRAGMA synchronous = NORMAL;");
    this.initSchema();
    if (dbPath !== ":memory:" && fs.existsSync(dbPath)) {
      try {
        fs.chmodSync(dbPath, 0o600);
      } catch {
        // Ignore on filesystems that disallow chmod
      }
    }
  }

  getDatabase(): DatabaseSync {
    return this.db;
  }

  close(): void {
    this.db.close();
  }

  private initSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS acp_sessions (
        session_key TEXT PRIMARY KEY,
        session_uuid TEXT NOT NULL UNIQUE,
        agent TEXT NOT NULL,
        acp_session_id TEXT NOT NULL,
        revision TEXT,
        metadata_json TEXT NOT NULL DEFAULT '{}',
        updated_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_acp_sessions_updated
        ON acp_sessions(updated_at_ms DESC);

      CREATE TABLE IF NOT EXISTS kernel_jobs (
        job_id TEXT PRIMARY KEY,
        kind TEXT NOT NULL,
        target_key TEXT NOT NULL,
        agent TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        run_at_ms INTEGER NOT NULL,
        cron_expr TEXT,
        status TEXT NOT NULL,
        paused_by TEXT,
        pause_reason TEXT,
        lease_owner TEXT,
        lease_until_ms INTEGER NOT NULL DEFAULT 0,
        fencing_token INTEGER NOT NULL DEFAULT 0,
        input_consumed_token TEXT,
        failure_count INTEGER NOT NULL DEFAULT 0,
        max_attempts INTEGER NOT NULL DEFAULT 1,
        updated_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_kernel_jobs_due
        ON kernel_jobs(status, run_at_ms, lease_until_ms);

      CREATE TABLE IF NOT EXISTS kernel_dedupe (
        dedupe_key TEXT PRIMARY KEY,
        session_key TEXT NOT NULL,
        side_effect_possible INTEGER NOT NULL DEFAULT 0,
        expires_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_kernel_dedupe_exp
        ON kernel_dedupe(expires_at_ms);
    `);
  }

  // -------------------- 1. acp_sessions --------------------

  getSession(sessionKey: string): SessionRecord | null {
    const row = this.db
      .prepare(`SELECT * FROM acp_sessions WHERE session_key = ?`)
      .get(sessionKey) as Record<string, unknown> | undefined;
    return row ? mapSessionRow(row) : null;
  }

  upsertSession(record: SessionRecord): void {
    this.db
      .prepare(
        `INSERT INTO acp_sessions (
          session_key, session_uuid, agent, acp_session_id, revision, metadata_json, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(session_key) DO UPDATE SET
          agent = excluded.agent,
          acp_session_id = excluded.acp_session_id,
          revision = excluded.revision,
          metadata_json = excluded.metadata_json,
          updated_at_ms = excluded.updated_at_ms`
      )
      .run(
        record.sessionKey,
        record.sessionUuid,
        record.agent,
        record.acpSessionId,
        record.revision ?? null,
        JSON.stringify(record.metadata ?? {}),
        record.updatedAtMs
      );
  }

  listSessions(limit = 50): SessionRecord[] {
    const rows = this.db
      .prepare(`SELECT * FROM acp_sessions ORDER BY updated_at_ms DESC LIMIT ?`)
      .all(limit) as Record<string, unknown>[];
    return rows.map(mapSessionRow);
  }

  deleteSession(sessionKey: string): boolean {
    const res = this.db
      .prepare(`DELETE FROM acp_sessions WHERE session_key = ?`)
      .run(sessionKey);
    return res.changes > 0;
  }

  // -------------------- 2. kernel_jobs (Lease + Fencing) --------------------

  createJob(args: {
    kind: string;
    targetKey: string;
    agent: string;
    payload: Record<string, unknown>;
    runAtMs: number;
    cronExpr?: string;
    maxAttempts?: number;
  }): KernelJobRecord {
    const jobId = `job_${randomUUID().slice(0, 12)}`;
    const now = Date.now();
    this.db
      .prepare(
        `INSERT INTO kernel_jobs (
          job_id, kind, target_key, agent, payload_json, run_at_ms, cron_expr,
          status, lease_until_ms, fencing_token, failure_count, max_attempts, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, 'active', 0, 0, 0, ?, ?)`
      )
      .run(
        jobId,
        args.kind,
        args.targetKey,
        args.agent,
        JSON.stringify(args.payload),
        args.runAtMs,
        args.cronExpr ?? null,
        args.maxAttempts ?? 1,
        now
      );
    return this.getJob(jobId)!;
  }

  getJob(jobId: string): KernelJobRecord | null {
    const row = this.db
      .prepare(`SELECT * FROM kernel_jobs WHERE job_id = ?`)
      .get(jobId) as Record<string, unknown> | undefined;
    return row ? mapJobRow(row) : null;
  }

  findActiveJobByKindAndTarget(kind: string, targetKey: string): KernelJobRecord | null {
    const row = this.db
      .prepare(
        `SELECT * FROM kernel_jobs
         WHERE kind = ? AND target_key = ? AND status = 'active'
         ORDER BY updated_at_ms DESC LIMIT 1`
      )
      .get(kind, targetKey) as Record<string, unknown> | undefined;
    return row ? mapJobRow(row) : null;
  }

  updateActiveJob(jobId: string, payload: Record<string, unknown>, runAtMs: number): boolean {
    const res = this.db
      .prepare(
        `UPDATE kernel_jobs
         SET payload_json = ?, run_at_ms = ?, updated_at_ms = ?
         WHERE job_id = ? AND status = 'active'`
      )
      .run(JSON.stringify(payload), runAtMs, Date.now(), jobId);
    return res.changes === 1;
  }

  cancelJobsByKindAndTarget(kind: string, targetKey: string, prefixMatch = false): number {
    const now = Date.now();
    if (prefixMatch) {
      const res = this.db
        .prepare(
          `UPDATE kernel_jobs
           SET status = 'completed', payload_json = '{}', lease_until_ms = 0, updated_at_ms = ?
           WHERE kind = ? AND target_key LIKE ? AND status = 'active'`
        )
        .run(now, kind, `${targetKey}%`);
      return Number(res.changes ?? 0);
    }
    const res = this.db
      .prepare(
        `UPDATE kernel_jobs
         SET status = 'completed', payload_json = '{}', lease_until_ms = 0, updated_at_ms = ?
         WHERE kind = ? AND target_key = ? AND status = 'active'`
      )
      .run(now, kind, targetKey);
    return Number(res.changes ?? 0);
  }

  claimDueJobs(leaseOwner: string, leaseMs: number, limit = 5, nowMs = Date.now()): KernelJobRecord[] {
    const candidates = this.db
      .prepare(
        `SELECT job_id, fencing_token FROM kernel_jobs
         WHERE status = 'active' AND run_at_ms <= ? AND lease_until_ms < ?
         ORDER BY run_at_ms ASC LIMIT ?`
      )
      .all(nowMs, nowMs, limit) as Array<{ job_id: string; fencing_token: number }>;

    const claimed: KernelJobRecord[] = [];
    for (const c of candidates) {
      const nextToken = c.fencing_token + 1;
      const res = this.db
        .prepare(
          `UPDATE kernel_jobs
           SET lease_owner = ?, lease_until_ms = ?, fencing_token = ?, updated_at_ms = ?
           WHERE job_id = ? AND status = 'active' AND fencing_token = ? AND lease_until_ms < ?`
        )
        .run(leaseOwner, nowMs + leaseMs, nextToken, nowMs, c.job_id, c.fencing_token, nowMs);
      if (res.changes === 1) {
        const row = this.getJob(c.job_id);
        if (row) claimed.push(row);
      }
    }
    return claimed;
  }

  renewJobLease(jobId: string, fencingToken: number, leaseMs: number, nowMs = Date.now()): boolean {
    const res = this.db
      .prepare(
        `UPDATE kernel_jobs SET lease_until_ms = ?, updated_at_ms = ?
         WHERE job_id = ? AND fencing_token = ? AND status = 'active'`
      )
      .run(nowMs + leaseMs, nowMs, jobId, fencingToken);
    return res.changes === 1;
  }

  markJobConsumed(jobId: string, fencingToken: number, consumedToken: string): boolean {
    const res = this.db
      .prepare(
        `UPDATE kernel_jobs SET input_consumed_token = ?, updated_at_ms = ?
         WHERE job_id = ? AND fencing_token = ? AND input_consumed_token IS NULL`
      )
      .run(consumedToken, Date.now(), jobId, fencingToken);
    return res.changes === 1;
  }

  pauseJob(jobId: string, fencingToken: number, pausedBy: "system" | "operator", reason: string): void {
    this.db
      .prepare(
        `UPDATE kernel_jobs
         SET status = 'paused', paused_by = ?, pause_reason = ?, lease_until_ms = 0, updated_at_ms = ?
         WHERE job_id = ? AND fencing_token = ?`
      )
      .run(pausedBy, reason, Date.now(), jobId, fencingToken);
  }

  completeJob(jobId: string, fencingToken: number, nextRunAtMs?: number): void {
    const now = Date.now();
    if (nextRunAtMs !== undefined) {
      this.db
        .prepare(
          `UPDATE kernel_jobs
           SET run_at_ms = ?, lease_until_ms = 0, input_consumed_token = NULL, updated_at_ms = ?
           WHERE job_id = ? AND fencing_token = ?`
        )
        .run(nextRunAtMs, now, jobId, fencingToken);
    } else {
      this.db
        .prepare(
          `UPDATE kernel_jobs
           SET status = 'completed', payload_json = '{}', lease_until_ms = 0, updated_at_ms = ?
           WHERE job_id = ? AND fencing_token = ?`
        )
        .run(now, jobId, fencingToken);
    }
  }

  // -------------------- 3. kernel_dedupe --------------------

  claimInput(dedupeKey: string, sessionKey: string, ttlMs: number, nowMs = Date.now()): boolean {
    this.db.prepare(`DELETE FROM kernel_dedupe WHERE expires_at_ms <= ?`).run(nowMs);
    const res = this.db
      .prepare(
        `INSERT OR IGNORE INTO kernel_dedupe (dedupe_key, session_key, side_effect_possible, expires_at_ms)
         VALUES (?, ?, 0, ?)`
      )
      .run(dedupeKey, sessionKey, nowMs + ttlMs);
    return res.changes === 1;
  }

  markInputSideEffectPossible(dedupeKey: string): void {
    this.db
      .prepare(`UPDATE kernel_dedupe SET side_effect_possible = 1 WHERE dedupe_key = ?`)
      .run(dedupeKey);
  }

  releaseInputIfNoSideEffect(dedupeKey: string): void {
    this.db
      .prepare(`DELETE FROM kernel_dedupe WHERE dedupe_key = ? AND side_effect_possible = 0`)
      .run(dedupeKey);
  }
}

function mapSessionRow(r: Record<string, unknown>): SessionRecord {
  return {
    sessionKey: String(r.session_key),
    sessionUuid: String(r.session_uuid),
    agent: String(r.agent),
    acpSessionId: String(r.acp_session_id),
    revision: r.revision ? String(r.revision) : undefined,
    metadata: safeParseObject(r.metadata_json),
    updatedAtMs: Number(r.updated_at_ms),
  };
}

function mapJobRow(r: Record<string, unknown>): KernelJobRecord {
  return {
    jobId: String(r.job_id),
    kind: String(r.kind),
    targetKey: String(r.target_key),
    agent: String(r.agent),
    payload: safeParseObject(r.payload_json),
    runAtMs: Number(r.run_at_ms),
    cronExpr: r.cron_expr ? String(r.cron_expr) : undefined,
    status: String(r.status) as KernelJobRecord["status"],
    pausedBy: r.paused_by ? (String(r.paused_by) as "system" | "operator") : undefined,
    pauseReason: r.pause_reason ? String(r.pause_reason) : undefined,
    leaseOwner: r.lease_owner ? String(r.lease_owner) : undefined,
    leaseUntilMs: Number(r.lease_until_ms),
    fencingToken: Number(r.fencing_token),
    inputConsumedToken: r.input_consumed_token ? String(r.input_consumed_token) : undefined,
    failureCount: Number(r.failure_count),
    maxAttempts: Number(r.max_attempts),
    updatedAtMs: Number(r.updated_at_ms),
  };
}

function safeParseObject(raw: unknown): Record<string, unknown> {
  if (typeof raw !== "string") return {};
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : {};
  } catch {
    return {};
  }
}
