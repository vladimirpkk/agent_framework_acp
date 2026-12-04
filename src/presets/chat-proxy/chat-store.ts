import { randomUUID } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";
import { formatCsvRow, redactSecrets } from "../../kernel/audit-store.js";
import type { KernelStore } from "../../kernel/session-store.js";

export type InboundAuditVerdict =
  | "allow"
  | "ignore"
  | "deny"
  | "echo"
  | "owner_yield"
  | "control_cmd"
  | "intercepted";

export interface InboundAuditRow {
  id: number;
  tsMs: number;
  accountId: string;
  chatId: string;
  chatName: string;
  chatType: string;
  anchor: string;
  msgId: string;
  source: string;
  senderId: string;
  senderName: string;
  isOwner: boolean;
  isExternal: boolean;
  atMe: boolean;
  contentPreview: string;
  verdict: InboundAuditVerdict;
  ruleName?: string;
  passiveRules: string[];
  profile?: string;
  agent?: string;
  policyRevision?: string;
  traceId?: string;
  sessionKey?: string;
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

/**
 * Chat-domain persistence co-located inside the KernelStore SQLite WAL database:
 * 1. `chat_topic_presence`: AIAM-style topic follow-up activation state
 * 2. `delivery_ledger`: confirmed outbound replies for session rebuild context
 * 3. `draft_outbox`: atomic CAS state machine + OwnerYield batch supersede
 */
export class ChatProxyStore {
  private readonly db: DatabaseSync;

  constructor(kernelStore: KernelStore) {
    this.db = kernelStore.getDatabase();
    this.initSchema();
  }

  private initSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS chat_topic_presence (
        account_id TEXT NOT NULL,
        chat_id TEXT NOT NULL,
        anchor TEXT NOT NULL,
        active INTEGER NOT NULL DEFAULT 1,
        updated_at_ms INTEGER NOT NULL,
        PRIMARY KEY (account_id, chat_id, anchor)
      );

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

      CREATE TABLE IF NOT EXISTS chat_inbound_audit (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts_ms INTEGER NOT NULL,
        account_id TEXT NOT NULL,
        chat_id TEXT NOT NULL,
        chat_name TEXT NOT NULL DEFAULT '',
        chat_type TEXT NOT NULL DEFAULT '',
        anchor TEXT NOT NULL DEFAULT 'main',
        msg_id TEXT NOT NULL,
        source TEXT NOT NULL DEFAULT 'live',
        sender_id TEXT NOT NULL DEFAULT '',
        sender_name TEXT NOT NULL DEFAULT '',
        is_owner INTEGER NOT NULL DEFAULT 0,
        is_external INTEGER NOT NULL DEFAULT 0,
        at_me INTEGER NOT NULL DEFAULT 0,
        content_preview TEXT NOT NULL DEFAULT '',
        verdict TEXT NOT NULL,
        rule_name TEXT,
        passive_rules_json TEXT NOT NULL DEFAULT '[]',
        profile TEXT,
        agent TEXT,
        policy_revision TEXT,
        trace_id TEXT,
        session_key TEXT
      );
      CREATE INDEX IF NOT EXISTS idx_inbound_audit_ts ON chat_inbound_audit(ts_ms DESC);
      CREATE INDEX IF NOT EXISTS idx_inbound_audit_chat ON chat_inbound_audit(chat_id, ts_ms DESC);
      CREATE INDEX IF NOT EXISTS idx_inbound_audit_verdict ON chat_inbound_audit(verdict, ts_ms DESC);
      CREATE INDEX IF NOT EXISTS idx_inbound_audit_msg ON chat_inbound_audit(chat_id, msg_id);
    `);
  }

  // -------------------- 1. chat_topic_presence --------------------

  setTopicPresence(accountId: string, chatId: string, anchor: string, active: boolean): void {
    this.db
      .prepare(
        `INSERT INTO chat_topic_presence (account_id, chat_id, anchor, active, updated_at_ms)
         VALUES (?, ?, ?, ?, ?)
         ON CONFLICT(account_id, chat_id, anchor) DO UPDATE SET
           active = excluded.active,
           updated_at_ms = excluded.updated_at_ms`
      )
      .run(accountId, chatId, anchor, active ? 1 : 0, Date.now());
  }

  hasTopicPresence(accountId: string, chatId: string, anchor: string): boolean {
    const row = this.db
      .prepare(
        `SELECT active FROM chat_topic_presence
         WHERE account_id = ? AND chat_id = ? AND anchor = ?`
      )
      .get(accountId, chatId, anchor) as { active?: number } | undefined;
    return row?.active === 1;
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

  claimDraftForSending(draftId: string, editedText?: string, nowMs = Date.now()): DraftOutboxRow | null {
    const result =
      editedText !== undefined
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

  supersedePendingDraftsByOwner(chatId: string, anchor: string): DraftOutboxRow[] {
    const pending = this.db
      .prepare(`SELECT * FROM draft_outbox WHERE chat_id = ? AND anchor = ? AND status = 'pending'`)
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

  // -------------------- 4. chat_inbound_audit --------------------

  recordInboundAudit(input: Omit<InboundAuditRow, "id">): number {
    const safePreview = redactSecrets(input.contentPreview ?? "").slice(0, 500);
    const res = this.db
      .prepare(
        `
        INSERT INTO chat_inbound_audit (
          ts_ms, account_id, chat_id, chat_name, chat_type, anchor, msg_id, source,
          sender_id, sender_name, is_owner, is_external, at_me, content_preview,
          verdict, rule_name, passive_rules_json, profile, agent, policy_revision, trace_id, session_key
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `
      )
      .run(
        input.tsMs,
        input.accountId,
        input.chatId,
        input.chatName || input.chatId,
        input.chatType,
        input.anchor || "main",
        input.msgId,
        input.source || "live",
        input.senderId,
        input.senderName || input.senderId,
        input.isOwner ? 1 : 0,
        input.isExternal ? 1 : 0,
        input.atMe ? 1 : 0,
        safePreview,
        input.verdict,
        input.ruleName ?? null,
        JSON.stringify(input.passiveRules ?? []),
        input.profile ?? null,
        input.agent ?? null,
        input.policyRevision ?? null,
        input.traceId ?? null,
        input.sessionKey ?? null
      );
    return Number(res.lastInsertRowid);
  }

  linkInboundAuditTrace(chatId: string, msgId: string, traceId: string, sessionKey: string): void {
    this.db
      .prepare(
        `
        UPDATE chat_inbound_audit
        SET trace_id = ?, session_key = ?
        WHERE chat_id = ? AND msg_id = ?
        `
      )
      .run(traceId, sessionKey, chatId, msgId);
  }

  listInboundAudit(filter: {
    chatId?: string;
    senderId?: string;
    verdict?: string;
    query?: string;
    sinceMs?: number;
    untilMs?: number;
    limit?: number;
    offset?: number;
  } = {}): InboundAuditRow[] {
    const clauses: string[] = [];
    const params: (string | number)[] = [];

    if (filter.chatId) {
      clauses.push("chat_id = ?");
      params.push(filter.chatId);
    }
    if (filter.senderId) {
      clauses.push("sender_id = ?");
      params.push(filter.senderId);
    }
    if (filter.verdict) {
      clauses.push("verdict = ?");
      params.push(filter.verdict);
    }
    if (filter.sinceMs !== undefined) {
      clauses.push("ts_ms >= ?");
      params.push(filter.sinceMs);
    }
    if (filter.untilMs !== undefined) {
      clauses.push("ts_ms <= ?");
      params.push(filter.untilMs);
    }
    if (filter.query && filter.query.trim()) {
      const like = `%${filter.query.trim()}%`;
      clauses.push(
        "(content_preview LIKE ? OR chat_name LIKE ? OR chat_id LIKE ? OR sender_name LIKE ? OR sender_id LIKE ? OR rule_name LIKE ?)"
      );
      params.push(like, like, like, like, like, like);
    }

    const whereSql = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
    const limit = Math.max(1, Math.min(500, filter.limit ?? 100));
    const offset = Math.max(0, filter.offset ?? 0);

    const rows = this.db
      .prepare(
        `
        SELECT * FROM chat_inbound_audit
        ${whereSql}
        ORDER BY ts_ms DESC, id DESC
        LIMIT ? OFFSET ?
        `
      )
      .all(...params, limit, offset) as Record<string, unknown>[];

    return rows.map(mapInboundAuditRow);
  }

  getInboundStats(sinceMs = 0): {
    total: number;
    byVerdict: Record<string, number>;
    topChats: Array<{ chatId: string; chatName: string; count: number }>;
  } {
    const verdictRows = this.db
      .prepare(
        `SELECT verdict, COUNT(*) AS cnt FROM chat_inbound_audit WHERE ts_ms >= ? GROUP BY verdict`
      )
      .all(sinceMs) as Record<string, unknown>[];
    const byVerdict: Record<string, number> = {};
    let total = 0;
    for (const r of verdictRows) {
      const cnt = Number(r.cnt ?? 0);
      byVerdict[String(r.verdict)] = cnt;
      total += cnt;
    }

    const chatRows = this.db
      .prepare(
        `
        SELECT chat_id, MAX(chat_name) AS chat_name, COUNT(*) AS cnt
        FROM chat_inbound_audit
        WHERE ts_ms >= ?
        GROUP BY chat_id
        ORDER BY cnt DESC
        LIMIT 10
        `
      )
      .all(sinceMs) as Record<string, unknown>[];

    return {
      total,
      byVerdict,
      topChats: chatRows.map((r) => ({
        chatId: String(r.chat_id ?? ""),
        chatName: String(r.chat_name ?? r.chat_id ?? ""),
        count: Number(r.cnt ?? 0),
      })),
    };
  }

  exportInboundAudit(
    format: "jsonl" | "csv",
    filter: Parameters<ChatProxyStore["listInboundAudit"]>[0] = {}
  ): string {
    const rows = this.listInboundAudit({ ...filter, limit: filter.limit ?? 500 });
    if (format === "jsonl") {
      return rows.map((r) => JSON.stringify(r)).join("\n") + (rows.length ? "\n" : "");
    }
    const header = [
      "id",
      "timestamp",
      "chatId",
      "chatName",
      "chatType",
      "senderId",
      "senderName",
      "isOwner",
      "atMe",
      "verdict",
      "ruleName",
      "profile",
      "agent",
      "policyRevision",
      "traceId",
      "contentPreview",
    ];
    const lines = [formatCsvRow(header)];
    for (const r of rows) {
      lines.push(
        formatCsvRow([
          r.id,
          new Date(r.tsMs).toISOString(),
          r.chatId,
          r.chatName,
          r.chatType,
          r.senderId,
          r.senderName,
          r.isOwner,
          r.atMe,
          r.verdict,
          r.ruleName ?? "",
          r.profile ?? "",
          r.agent ?? "",
          r.policyRevision ?? "",
          r.traceId ?? "",
          r.contentPreview,
        ])
      );
    }
    return lines.join("\n") + "\n";
  }
}

function mapInboundAuditRow(r: Record<string, unknown>): InboundAuditRow {
  let passiveRules: string[] = [];
  if (typeof r.passive_rules_json === "string") {
    try {
      const parsed = JSON.parse(r.passive_rules_json);
      if (Array.isArray(parsed)) passiveRules = parsed.map(String);
    } catch {
      passiveRules = [];
    }
  }
  return {
    id: Number(r.id ?? 0),
    tsMs: Number(r.ts_ms ?? 0),
    accountId: String(r.account_id ?? ""),
    chatId: String(r.chat_id ?? ""),
    chatName: String(r.chat_name ?? ""),
    chatType: String(r.chat_type ?? ""),
    anchor: String(r.anchor ?? "main"),
    msgId: String(r.msg_id ?? ""),
    source: String(r.source ?? "live"),
    senderId: String(r.sender_id ?? ""),
    senderName: String(r.sender_name ?? ""),
    isOwner: Number(r.is_owner ?? 0) === 1,
    isExternal: Number(r.is_external ?? 0) === 1,
    atMe: Number(r.at_me ?? 0) === 1,
    contentPreview: String(r.content_preview ?? ""),
    verdict: String(r.verdict ?? "ignore") as InboundAuditVerdict,
    ruleName: r.rule_name ? String(r.rule_name) : undefined,
    passiveRules,
    profile: r.profile ? String(r.profile) : undefined,
    agent: r.agent ? String(r.agent) : undefined,
    policyRevision: r.policy_revision ? String(r.policy_revision) : undefined,
    traceId: r.trace_id ? String(r.trace_id) : undefined,
    sessionKey: r.session_key ? String(r.session_key) : undefined,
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
