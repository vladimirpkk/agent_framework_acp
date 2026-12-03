import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";

export interface SessionThreadRow {
  sessionKey: string;
  sessionUuid: string;
  accountId: string;
  chatId: string;
  anchor: string;
  agent: string;
  acpSessionId: string;
  policyRevision: string;
  topicPresence: boolean;
  updatedAtMs: number;
}

export interface DeliveryLedgerRow {
  id: string;
  chatId: string;
  anchor: string;
  sessionKey: string;
  sentMsgId: string;
  summary: string;
  createdAtMs: number;
}

export type DraftStatus =
  | "pending"
  | "approved"
  | "sending"
  | "sent"
  | "rejected"
  | "superseded_by_owner"
  | "expired"
  | "failed_uncertain"
  | "failed_retryable";

export interface DraftOutboxRow {
  draftId: string;
  traceId: string;
  chatId: string;
  anchor: string;
  replyToMsgId?: string;
  policyRevision: string;
  status: DraftStatus;
  text: string;
  reason?: string;
  ownerCardMsgId?: string;
  sentMsgId?: string;
  expiresAtMs: number;
  createdAtMs: number;
  updatedAtMs: number;
}

export interface ScheduleJobRow {
  jobId: string;
  kind: "deferred_observe" | "once" | "cron";
  sourceChatId: string;
  sourceAnchor: string;
  agent: string;
  payloadJson: string;
  runAtMs: number;
  cronExpr?: string;
  status: "active" | "paused" | "completed" | "failed";
  pausedBy?: "system" | "owner";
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
 * Crash-safe SQLite WAL runtime store with 5 orthogonal tables:
 * 1. session_threads
 * 2. delivery_ledger
 * 3. draft_outbox (with atomic CAS transitions & OwnerYield supersede)
 * 4. deferred_schedules (with lease + fencing_token + live re-auth support)
 * 5. dedupe_ledger (bounded TTL + side-effect-safe retention)
 */
export class RuntimeStore {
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

  close(): void {
    this.db.close();
  }

  private initSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS session_threads (
        session_key TEXT PRIMARY KEY,
        session_uuid TEXT NOT NULL UNIQUE,
        account_id TEXT NOT NULL,
        chat_id TEXT NOT NULL,
        anchor TEXT NOT NULL,
        agent TEXT NOT NULL,
        acp_session_id TEXT NOT NULL,
        policy_revision TEXT NOT NULL,
        topic_presence INTEGER NOT NULL DEFAULT 0,
        updated_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_session_chat_anchor
        ON session_threads(account_id, chat_id, anchor);

      CREATE TABLE IF NOT EXISTS delivery_ledger (
        id TEXT PRIMARY KEY,
        chat_id TEXT NOT NULL,
        anchor TEXT NOT NULL,
        session_key TEXT NOT NULL,
        sent_msg_id TEXT NOT NULL,
        summary TEXT NOT NULL,
        created_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_delivery_chat_anchor
        ON delivery_ledger(chat_id, anchor, created_at_ms DESC);

      CREATE TABLE IF NOT EXISTS draft_outbox (
        draft_id TEXT PRIMARY KEY,
        trace_id TEXT NOT NULL,
        chat_id TEXT NOT NULL,
        anchor TEXT NOT NULL,
        reply_to_msg_id TEXT,
        policy_revision TEXT NOT NULL,
        status TEXT NOT NULL,
        text TEXT NOT NULL,
        reason TEXT,
        owner_card_msg_id TEXT,
        sent_msg_id TEXT,
        expires_at_ms INTEGER NOT NULL,
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_draft_chat_status
        ON draft_outbox(chat_id, anchor, status);

      CREATE TABLE IF NOT EXISTS deferred_schedules (
        job_id TEXT PRIMARY KEY,
        kind TEXT NOT NULL,
        source_chat_id TEXT NOT NULL,
        source_anchor TEXT NOT NULL,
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
      CREATE INDEX IF NOT EXISTS idx_sched_due
        ON deferred_schedules(status, run_at_ms, lease_until_ms);

      CREATE TABLE IF NOT EXISTS dedupe_ledger (
        dedupe_key TEXT PRIMARY KEY,
        session_key TEXT NOT NULL,
        side_effect_possible INTEGER NOT NULL DEFAULT 0,
        expires_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_dedupe_exp ON dedupe_ledger(expires_at_ms);
    `);
  }

  // -------------------- 1. session_threads --------------------

  getThread(sessionKey: string): SessionThreadRow | null {
    const row = this.db
      .prepare(`SELECT * FROM session_threads WHERE session_key = ?`)
      .get(sessionKey) as Record<string, unknown> | undefined;
    return row ? mapSessionRow(row) : null;
  }

  upsertThread(row: SessionThreadRow): void {
    this.db
      .prepare(
        `INSERT INTO session_threads (
          session_key, session_uuid, account_id, chat_id, anchor,
          agent, acp_session_id, policy_revision, topic_presence, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(session_key) DO UPDATE SET
          agent = excluded.agent,
          acp_session_id = excluded.acp_session_id,
          policy_revision = excluded.policy_revision,
          topic_presence = MAX(session_threads.topic_presence, excluded.topic_presence),
          updated_at_ms = excluded.updated_at_ms`
      )
      .run(
        row.sessionKey,
        row.sessionUuid,
        row.accountId,
        row.chatId,
        row.anchor,
        row.agent,
        row.acpSessionId,
        row.policyRevision,
        row.topicPresence ? 1 : 0,
        row.updatedAtMs
      );
  }

  /**
   * Owner-only cross-terminal / past-session attach: binds an existing ACP session ID
   * (e.g. discovered via `session/list`) to a target chat sessionKey.
   */
  attachPastSession(args: {
    sessionKey: string;
    sessionUuid: string;
    accountId: string;
    chatId: string;
    anchor: string;
    agent: string;
    acpSessionId: string;
    policyRevision: string;
    nowMs?: number;
  }): void {
    this.upsertThread({
      ...args,
      topicPresence: true,
      updatedAtMs: args.nowMs ?? Date.now(),
    });
  }

  setTopicPresence(accountId: string, chatId: string, anchor: string, active: boolean): void {
    this.db
      .prepare(
        `UPDATE session_threads SET topic_presence = ?, updated_at_ms = ?
         WHERE account_id = ? AND chat_id = ? AND anchor = ?`
      )
      .run(active ? 1 : 0, Date.now(), accountId, chatId, anchor);
  }

  hasTopicPresence(accountId: string, chatId: string, anchor: string): boolean {
    const row = this.db
      .prepare(
        `SELECT 1 AS ok FROM session_threads
         WHERE account_id = ? AND chat_id = ? AND anchor = ? AND topic_presence = 1
         LIMIT 1`
      )
      .get(accountId, chatId, anchor) as { ok?: number } | undefined;
    return row?.ok === 1;
  }

  listThreads(limit = 50): SessionThreadRow[] {
    const rows = this.db
      .prepare(`SELECT * FROM session_threads ORDER BY updated_at_ms DESC LIMIT ?`)
      .all(limit) as Record<string, unknown>[];
    return rows.map(mapSessionRow);
  }

  // -------------------- 2. delivery_ledger --------------------

  recordDelivery(entry: Omit<DeliveryLedgerRow, "id">): DeliveryLedgerRow {
    const id = randomUUID();
    this.db
      .prepare(
        `INSERT INTO delivery_ledger (id, chat_id, anchor, session_key, sent_msg_id, summary, created_at_ms)
         VALUES (?, ?, ?, ?, ?, ?, ?)`
      )
      .run(
        id,
        entry.chatId,
        entry.anchor,
        entry.sessionKey,
        entry.sentMsgId,
        entry.summary.slice(0, 500),
        entry.createdAtMs
      );
    return { id, ...entry };
  }

  listRecentDeliveries(chatId: string, anchor?: string, limit = 10): DeliveryLedgerRow[] {
    const rows = anchor
      ? (this.db
          .prepare(
            `SELECT * FROM delivery_ledger WHERE chat_id = ? AND anchor = ?
             ORDER BY created_at_ms DESC LIMIT ?`
          )
          .all(chatId, anchor, limit) as Record<string, unknown>[])
      : (this.db
          .prepare(
            `SELECT * FROM delivery_ledger WHERE chat_id = ?
             ORDER BY created_at_ms DESC LIMIT ?`
          )
          .all(chatId, limit) as Record<string, unknown>[]);
    return rows.map((r) => ({
      id: String(r.id),
      chatId: String(r.chat_id),
      anchor: String(r.anchor),
      sessionKey: String(r.session_key),
      sentMsgId: String(r.sent_msg_id),
      summary: String(r.summary),
      createdAtMs: Number(r.created_at_ms),
    }));
  }

  // -------------------- 3. draft_outbox (DraftFSM) --------------------

  createDraft(args: {
    traceId: string;
    chatId: string;
    anchor: string;
    replyToMsgId?: string;
    policyRevision: string;
    text: string;
    reason?: string;
    ownerCardMsgId?: string;
    ttlMs?: number;
    nowMs?: number;
  }): DraftOutboxRow {
    const now = args.nowMs ?? Date.now();
    const draftId = `draft_${randomUUID().slice(0, 12)}`;
    const expiresAtMs = now + (args.ttlMs ?? 24 * 60 * 60 * 1000);
    this.db
      .prepare(
        `INSERT INTO draft_outbox (
          draft_id, trace_id, chat_id, anchor, reply_to_msg_id,
          policy_revision, status, text, reason, owner_card_msg_id,
          sent_msg_id, expires_at_ms, created_at_ms, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, NULL, ?, ?, ?)`
      )
      .run(
        draftId,
        args.traceId,
        args.chatId,
        args.anchor,
        args.replyToMsgId ?? null,
        args.policyRevision,
        args.text,
        args.reason ?? null,
        args.ownerCardMsgId ?? null,
        expiresAtMs,
        now,
        now
      );
    return this.getDraft(draftId)!;
  }

  getDraft(draftId: string): DraftOutboxRow | null {
    const row = this.db
      .prepare(`SELECT * FROM draft_outbox WHERE draft_id = ?`)
      .get(draftId) as Record<string, unknown> | undefined;
    return row ? mapDraftRow(row) : null;
  }

  setDraftOwnerCard(draftId: string, ownerCardMsgId: string): void {
    this.db
      .prepare(`UPDATE draft_outbox SET owner_card_msg_id = ?, updated_at_ms = ? WHERE draft_id = ?`)
      .run(ownerCardMsgId, Date.now(), draftId);
  }

  /**
   * Atomic CAS lock preventing double-click / race double-sends:
   * transitions `pending` or `failed_retryable` -> `sending`.
   */
  claimDraftForSending(draftId: string, editedText?: string, nowMs = Date.now()): DraftOutboxRow | null {
    const result = editedText !== undefined
      ? this.db
          .prepare(
            `UPDATE draft_outbox
             SET status = 'sending', text = ?, updated_at_ms = ?
             WHERE draft_id = ? AND status IN ('pending', 'approved', 'failed_retryable') AND expires_at_ms > ?`
          )
          .run(editedText, nowMs, draftId, nowMs)
      : this.db
          .prepare(
            `UPDATE draft_outbox
             SET status = 'sending', updated_at_ms = ?
             WHERE draft_id = ? AND status IN ('pending', 'approved', 'failed_retryable') AND expires_at_ms > ?`
          )
          .run(nowMs, draftId, nowMs);
    if (result.changes === 0) return null;
    return this.getDraft(draftId);
  }

  markDraftSent(draftId: string, sentMsgId: string): void {
    this.db
      .prepare(
        `UPDATE draft_outbox SET status = 'sent', sent_msg_id = ?, updated_at_ms = ?
         WHERE draft_id = ? AND status = 'sending'`
      )
      .run(sentMsgId, Date.now(), draftId);
  }

  markDraftFailed(draftId: string, retryable: boolean): void {
    const nextStatus: DraftStatus = retryable ? "failed_retryable" : "failed_uncertain";
    this.db
      .prepare(
        `UPDATE draft_outbox SET status = ?, updated_at_ms = ?
         WHERE draft_id = ? AND status = 'sending'`
      )
      .run(nextStatus, Date.now(), draftId);
  }

  rejectDraft(draftId: string): boolean {
    const r = this.db
      .prepare(
        `UPDATE draft_outbox SET status = 'rejected', updated_at_ms = ?
         WHERE draft_id = ? AND status IN ('pending', 'failed_retryable')`
      )
      .run(Date.now(), draftId);
    return r.changes > 0;
  }

  /**
   * Called on OwnerYield: atomically marks all pending drafts for (chatId, anchor)
   * as superseded_by_owner and returns them so cards can be refreshed.
   */
  supersedePendingDraftsByOwner(chatId: string, anchor: string): DraftOutboxRow[] {
    const pending = this.db
      .prepare(
        `SELECT * FROM draft_outbox WHERE chat_id = ? AND anchor = ? AND status = 'pending'`
      )
      .all(chatId, anchor) as Record<string, unknown>[];
    if (pending.length === 0) return [];
    const now = Date.now();
    this.db
      .prepare(
        `UPDATE draft_outbox SET status = 'superseded_by_owner', updated_at_ms = ?
         WHERE chat_id = ? AND anchor = ? AND status = 'pending'`
      )
      .run(now, chatId, anchor);
    return pending.map((r) => ({
      ...mapDraftRow(r),
      status: "superseded_by_owner" as const,
      updatedAtMs: now,
    }));
  }

  listDrafts(status?: DraftStatus, limit = 50): DraftOutboxRow[] {
    const rows = status
      ? (this.db
          .prepare(`SELECT * FROM draft_outbox WHERE status = ? ORDER BY updated_at_ms DESC LIMIT ?`)
          .all(status, limit) as Record<string, unknown>[])
      : (this.db
          .prepare(`SELECT * FROM draft_outbox ORDER BY updated_at_ms DESC LIMIT ?`)
          .all(limit) as Record<string, unknown>[]);
    return rows.map(mapDraftRow);
  }

  // -------------------- 4. deferred_schedules (Lease + Fencing) --------------------

  createJob(args: {
    kind: ScheduleJobRow["kind"];
    sourceChatId: string;
    sourceAnchor: string;
    agent: string;
    payload: Record<string, unknown>;
    runAtMs: number;
    cronExpr?: string;
    maxAttempts?: number;
  }): ScheduleJobRow {
    const jobId = `job_${randomUUID().slice(0, 12)}`;
    const now = Date.now();
    this.db
      .prepare(
        `INSERT INTO deferred_schedules (
          job_id, kind, source_chat_id, source_anchor, agent,
          payload_json, run_at_ms, cron_expr, status,
          lease_until_ms, fencing_token, failure_count, max_attempts, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'active', 0, 0, 0, ?, ?)`
      )
      .run(
        jobId,
        args.kind,
        args.sourceChatId,
        args.sourceAnchor,
        args.agent,
        JSON.stringify(args.payload),
        args.runAtMs,
        args.cronExpr ?? null,
        args.maxAttempts ?? 1,
        now
      );
    return this.getJob(jobId)!;
  }

  getJob(jobId: string): ScheduleJobRow | null {
    const row = this.db
      .prepare(`SELECT * FROM deferred_schedules WHERE job_id = ?`)
      .get(jobId) as Record<string, unknown> | undefined;
    return row ? mapJobRow(row) : null;
  }

  claimDueJobs(leaseOwner: string, leaseMs: number, limit = 5, nowMs = Date.now()): ScheduleJobRow[] {
    const candidates = this.db
      .prepare(
        `SELECT job_id, fencing_token FROM deferred_schedules
         WHERE status = 'active' AND run_at_ms <= ? AND lease_until_ms < ?
         ORDER BY run_at_ms ASC LIMIT ?`
      )
      .all(nowMs, nowMs, limit) as Array<{ job_id: string; fencing_token: number }>;

    const claimed: ScheduleJobRow[] = [];
    for (const c of candidates) {
      const nextToken = c.fencing_token + 1;
      const res = this.db
        .prepare(
          `UPDATE deferred_schedules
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
        `UPDATE deferred_schedules SET lease_until_ms = ?, updated_at_ms = ?
         WHERE job_id = ? AND fencing_token = ? AND status = 'active'`
      )
      .run(nowMs + leaseMs, nowMs, jobId, fencingToken);
    return res.changes === 1;
  }

  markJobConsumed(jobId: string, fencingToken: number, consumedToken: string): boolean {
    const res = this.db
      .prepare(
        `UPDATE deferred_schedules SET input_consumed_token = ?, updated_at_ms = ?
         WHERE job_id = ? AND fencing_token = ? AND input_consumed_token IS NULL`
      )
      .run(consumedToken, Date.now(), jobId, fencingToken);
    return res.changes === 1;
  }

  pauseJobBySystem(jobId: string, fencingToken: number, reason: string): void {
    this.db
      .prepare(
        `UPDATE deferred_schedules
         SET status = 'paused', paused_by = 'system', pause_reason = ?, lease_until_ms = 0, updated_at_ms = ?
         WHERE job_id = ? AND fencing_token = ?`
      )
      .run(reason, Date.now(), jobId, fencingToken);
  }

  completeJob(jobId: string, fencingToken: number, nextRunAtMs?: number): void {
    const now = Date.now();
    if (nextRunAtMs !== undefined) {
      this.db
        .prepare(
          `UPDATE deferred_schedules
           SET run_at_ms = ?, lease_until_ms = 0, input_consumed_token = NULL, updated_at_ms = ?
           WHERE job_id = ? AND fencing_token = ?`
        )
        .run(nextRunAtMs, now, jobId, fencingToken);
    } else {
      this.db
        .prepare(
          `UPDATE deferred_schedules
           SET status = 'completed', payload_json = '{}', lease_until_ms = 0, updated_at_ms = ?
           WHERE job_id = ? AND fencing_token = ?`
        )
        .run(now, jobId, fencingToken);
    }
  }

  // -------------------- 5. dedupe_ledger --------------------

  claimInput(dedupeKey: string, sessionKey: string, ttlMs: number, nowMs = Date.now()): boolean {
    this.db.prepare(`DELETE FROM dedupe_ledger WHERE expires_at_ms <= ?`).run(nowMs);
    const res = this.db
      .prepare(
        `INSERT OR IGNORE INTO dedupe_ledger (dedupe_key, session_key, side_effect_possible, expires_at_ms)
         VALUES (?, ?, 0, ?)`
      )
      .run(dedupeKey, sessionKey, nowMs + ttlMs);
    return res.changes === 1;
  }

  markInputSideEffectPossible(dedupeKey: string): void {
    this.db
      .prepare(`UPDATE dedupe_ledger SET side_effect_possible = 1 WHERE dedupe_key = ?`)
      .run(dedupeKey);
  }

  releaseInputIfNoSideEffect(dedupeKey: string): void {
    this.db
      .prepare(`DELETE FROM dedupe_ledger WHERE dedupe_key = ? AND side_effect_possible = 0`)
      .run(dedupeKey);
  }
}

function mapSessionRow(r: Record<string, unknown>): SessionThreadRow {
  return {
    sessionKey: String(r.session_key),
    sessionUuid: String(r.session_uuid),
    accountId: String(r.account_id),
    chatId: String(r.chat_id),
    anchor: String(r.anchor),
    agent: String(r.agent),
    acpSessionId: String(r.acp_session_id),
    policyRevision: String(r.policy_revision),
    topicPresence: Number(r.topic_presence) === 1,
    updatedAtMs: Number(r.updated_at_ms),
  };
}

function mapDraftRow(r: Record<string, unknown>): DraftOutboxRow {
  return {
    draftId: String(r.draft_id),
    traceId: String(r.trace_id),
    chatId: String(r.chat_id),
    anchor: String(r.anchor),
    replyToMsgId: r.reply_to_msg_id ? String(r.reply_to_msg_id) : undefined,
    policyRevision: String(r.policy_revision),
    status: String(r.status) as DraftStatus,
    text: String(r.text),
    reason: r.reason ? String(r.reason) : undefined,
    ownerCardMsgId: r.owner_card_msg_id ? String(r.owner_card_msg_id) : undefined,
    sentMsgId: r.sent_msg_id ? String(r.sent_msg_id) : undefined,
    expiresAtMs: Number(r.expires_at_ms),
    createdAtMs: Number(r.created_at_ms),
    updatedAtMs: Number(r.updated_at_ms),
  };
}

function mapJobRow(r: Record<string, unknown>): ScheduleJobRow {
  return {
    jobId: String(r.job_id),
    kind: String(r.kind) as ScheduleJobRow["kind"],
    sourceChatId: String(r.source_chat_id),
    sourceAnchor: String(r.source_anchor),
    agent: String(r.agent),
    payloadJson: String(r.payload_json),
    runAtMs: Number(r.run_at_ms),
    cronExpr: r.cron_expr ? String(r.cron_expr) : undefined,
    status: String(r.status) as ScheduleJobRow["status"],
    pausedBy: r.paused_by ? (String(r.paused_by) as "system" | "owner") : undefined,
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
