import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import YAML from "yaml";
import type { AuditStore } from "../../kernel/audit-store.js";
import type { SessionRuntime } from "../../kernel/session-runtime.js";
import { HeuristicDecisionEngine, type DecisionEngine } from "./decision-engine.js";
import type { InboxItem, InboxStore } from "./inbox-store.js";
import type { MemoryItem, MemoryKind, MemoryStore } from "./memory-store.js";
import {
  assertValidRing,
  buildAccessScope,
  isValidVisibilityRing,
  mapSecLabelToRing,
  type VisibilityRing,
} from "./security.js";
import type { TaskPriority, TaskRecord, TaskStore } from "./task-store.js";
import { parseWikiMarkdown, type GitWikiVault, type WikiStore } from "./wiki-store.js";

// -------------------- 1. Standard Raw Input & SourceFetcher --------------------

export type RawSourceType =
  | "conversation"
  | "document"
  | "transcript"
  | "manual"
  | "feedback"
  | "task_outcome";

export interface RawSourceItem {
  sourceType: RawSourceType;
  /** Stable unique ID used for zero-cost checkpoint deduplication. */
  sourceId: string;
  /** Optional version/revision token (e.g. doc revision_id or file mtime). */
  revision?: string;
  /** Provenance URI or message reference (also checked against triaged_ignored). */
  sourceRef: string;
  /** Explicit visibility ring (if omitted, derived fail-closed from secLabel/chatId). */
  ring?: VisibilityRing;
  /** Optional confidentiality label (L1..L4 / internal / private) mapped fail-closed to Ring. */
  secLabel?: string;
  chatId?: string;
  threadRef?: string;
  author?: string;
  title?: string;
  text: string;
  metadata?: Record<string, unknown>;
}

export interface FetchSourceOptions {
  defaultRing?: VisibilityRing;
  chatId?: string;
  author?: string;
}

/**
 * Pluggable URI/path fetcher (e.g. local Markdown, Feishu doc/minute, Notion, GitHub, HTTP).
 */
export interface SourceFetcher {
  readonly name: string;
  canHandle(uri: string): boolean;
  fetch(uri: string, opts?: FetchSourceOptions): Promise<RawSourceItem>;
}

/** Built-in generic fetcher for local `.md` / `.txt` files (with optional allowedRoots sandbox). */
export class LocalMarkdownFetcher implements SourceFetcher {
  readonly name = "local-markdown";
  private readonly allowedRoots?: string[];

  constructor(opts: { allowedRoots?: string[] } = {}) {
    this.allowedRoots = opts.allowedRoots?.map((r) => path.resolve(r));
  }

  canHandle(uri: string): boolean {
    const clean = uri.trim();
    if (clean.startsWith("file://")) return true;
    if (/^[a-zA-Z]+:\/\//.test(clean)) return false;
    return /\.(md|markdown|txt)$/i.test(clean);
  }

  async fetch(uri: string, opts: FetchSourceOptions = {}): Promise<RawSourceItem> {
    const rawPath = uri.startsWith("file://") ? new URL(uri).pathname : uri.trim();
    const resolved = path.resolve(rawPath);

    if (this.allowedRoots && this.allowedRoots.length > 0) {
      const ok = this.allowedRoots.some(
        (root) => resolved === root || resolved.startsWith(root + path.sep)
      );
      if (!ok) throw new Error(`Path outside allowedRoots: ${resolved}`);
    }

    const stat = fs.statSync(resolved);
    const content = fs.readFileSync(resolved, "utf8");
    const slug = path.basename(resolved, path.extname(resolved));
    const parsed = parseWikiMarkdown(slug, content);
    const fmRing =
      typeof parsed.frontmatter.ring === "string" && isValidVisibilityRing(parsed.frontmatter.ring)
        ? parsed.frontmatter.ring
        : undefined;
    const title =
      typeof parsed.frontmatter.title === "string" && parsed.frontmatter.title.trim()
        ? parsed.frontmatter.title.trim()
        : slug;

    return {
      sourceType: "document",
      sourceId: `file:${resolved}`,
      revision: `${stat.size}:${Math.trunc(stat.mtimeMs)}`,
      sourceRef: `file://${resolved}`,
      ring: fmRing ?? opts.defaultRing ?? "owner_private",
      chatId: opts.chatId,
      author: opts.author,
      title,
      text: content,
      metadata: {
        filePath: resolved,
        slug: `topics/${slug}`,
        humanLocked: Boolean(parsed.frontmatter.human_locked),
      },
    };
  }
}

// -------------------- 2. Pluggable TextCompleter & Built-in AcpTextCompleter --------------------

export interface TextCompletionRequest {
  system: string;
  user: string;
  jsonMode?: boolean;
  signal?: AbortSignal;
}

export interface TextCompleter {
  readonly name: string;
  complete(req: TextCompletionRequest): Promise<string>;
}

export interface AcpTextCompleterOptions {
  runtime: SessionRuntime;
  /** Dedicated lightweight ACP worker id (e.g. "codex-extractor"). */
  workerId: string;
  /** Dedicated low-priority scheduler lane (defaults to "ingest"). */
  lane?: string;
  /** Optional model override passed to ACP worker. */
  model?: string;
  /** Optional isolated empty cwd so worker does not scan repo files. */
  cwd?: string;
}

/**
 * Wraps any Layer 1 ACP worker as a pure, stateless, side-effect-free text completer:
 * - One-shot ephemeral sessionKey (ZERO prior conversation history)
 * - `tools: []` & `extraMcpServers: []`
 * - `permissionEvaluator: () => "auto_deny"` (hard blocks all file/shell side effects)
 * - Auto-deletes ephemeral session row from KernelStore in `finally`
 */
export class AcpTextCompleter implements TextCompleter {
  readonly name: string;
  private readonly lane: string;

  constructor(private readonly opts: AcpTextCompleterOptions) {
    this.name = `acp:${opts.workerId}`;
    this.lane = opts.lane ?? "ingest";
  }

  async complete(req: TextCompletionRequest): Promise<string> {
    const sessionKey = `ingest:${this.opts.workerId}:${randomUUID().slice(0, 12)}`;
    try {
      const res = await this.opts.runtime.runTurn({
        session: {
          sessionKey,
          agent: this.opts.workerId,
          lane: this.lane,
          model: this.opts.model,
          cwd: this.opts.cwd,
          systemPrompt: { text: req.system, mode: "append" },
          metadata: { ephemeralIngest: true },
        },
        prompt: req.user,
        tools: [],
        extraMcpServers: [],
        permissionEvaluator: () => "auto_deny",
        signal: req.signal,
      });

      if (res.status !== "completed") {
        throw new Error(`acp_completer_failed(${res.status}): ${res.error ?? "unknown"}`);
      }
      return res.assistantText;
    } finally {
      try {
        this.opts.runtime.store.deleteSession(sessionKey);
      } catch {
        // Never fail completion on cleanup
      }
    }
  }
}

// -------------------- 3. Signal Extractors (Manual Commands + Generic LLM) --------------------

export interface ExtractedMemoryCandidate {
  kind: MemoryKind;
  subject?: string;
  aliases?: string[];
  content: string;
  tags?: string[];
  ringOverride?: VisibilityRing;
}

export interface ExtractedTaskCandidate {
  title: string;
  detail?: string;
  category?: string;
  priority?: TaskPriority;
  project?: string;
  dedupeKey?: string;
}

export interface ExtractedWikiCandidate {
  slug: string;
  title: string;
  summary?: string;
  body: string;
}

export interface ExtractedSignals {
  memories?: ExtractedMemoryCandidate[];
  tasks?: ExtractedTaskCandidate[];
  wikiPage?: ExtractedWikiCandidate;
  forgetQuery?: string;
}

export interface SignalExtractOptions {
  /** Whether candidate work-task extraction is allowed for this source item (false for unallowlisted documents). */
  extractTasks?: boolean;
}

export interface SignalExtractor {
  readonly name: string;
  extract(item: RawSourceItem, opts?: SignalExtractOptions): Promise<ExtractedSignals>;
}

export interface ParsedManualCommand {
  command: "remember" | "rule" | "todo" | "forget" | "ingest";
  ringOverride?: VisibilityRing;
  priority?: TaskPriority;
  category?: string;
  subject?: string;
  aliases?: string[];
  body: string;
}

/** Deterministic 0-LLM parser for `/remember`, `/rule`, `/todo`, `/forget`, `/ingest`. */
export function parseManualCommand(rawText: string): ParsedManualCommand | null {
  const trimmed = rawText.trim();
  const m = trimmed.match(/^\/(remember|rule|todo|forget|ingest)(?:\s+([\s\S]+))?$/i);
  if (!m) return null;

  const command = m[1]!.toLowerCase() as ParsedManualCommand["command"];
  let rest = (m[2] ?? "").trim();
  if (!rest) return null;

  let ringOverride: VisibilityRing | undefined;
  let priority: TaskPriority | undefined;
  let category: string | undefined;

  // Parse leading lightweight flags (--team, --public, --private, --p0..p3, --cat=xxx)
  const flagRe = /^--(team|public|private|p0|p1|p2|p3|cat=[a-zA-Z0-9_-]+)\s+/i;
  while (flagRe.test(rest)) {
    const fm = rest.match(flagRe)!;
    const flag = fm[1]!.toLowerCase();
    rest = rest.slice(fm[0].length).trim();
    if (flag === "team") ringOverride = "team_shared";
    else if (flag === "public") ringOverride = "external_safe";
    else if (flag === "private") ringOverride = "owner_private";
    else if (flag === "p0" || flag === "p1" || flag === "p2" || flag === "p3") priority = flag;
    else if (flag.startsWith("cat=")) category = flag.slice(4);
  }

  let subject: string | undefined;
  let aliases: string[] | undefined;
  const subjMatch = rest.match(/^\[([^\]]+)\]\s*([\s\S]+)$/);
  if (subjMatch) {
    const parts = subjMatch[1]!.split(/[|,/]/).map((s) => s.trim()).filter(Boolean);
    subject = parts[0];
    if (parts.length > 1) aliases = parts.slice(1);
    rest = subjMatch[2]!.trim();
  }

  return { command, ringOverride, priority, category, subject, aliases, body: rest };
}

export class ManualCommandExtractor implements SignalExtractor {
  readonly name = "manual-command";

  async extract(item: RawSourceItem): Promise<ExtractedSignals> {
    const cmd = parseManualCommand(item.text);
    if (!cmd) return {};

    if (cmd.command === "forget") {
      return { forgetQuery: cmd.body };
    }
    if (cmd.command === "remember") {
      return {
        memories: [
          {
            kind: cmd.subject ? "person_note" : "fact",
            subject: cmd.subject,
            aliases: cmd.aliases,
            content: cmd.body,
            ringOverride: cmd.ringOverride,
          },
        ],
      };
    }
    if (cmd.command === "rule") {
      return {
        memories: [
          {
            kind: "preference",
            subject: cmd.subject,
            content: cmd.body,
            ringOverride: cmd.ringOverride,
          },
        ],
      };
    }
    if (cmd.command === "todo") {
      return {
        tasks: [
          {
            title: cmd.body,
            priority: cmd.priority ?? "p2",
            category: cmd.category ?? "general",
          },
        ],
      };
    }
    return {};
  }
}

const LLM_EXTRACTOR_SYSTEM_PROMPT = [
  "You are a pure structured information extractor. Do NOT call any tools.",
  "Extract only durable, concrete signals from the input and output STRICT JSON only (no markdown explanation).",
  "JSON schema:",
  "{",
  '  "memories": [{ "kind": "fact"|"preference"|"person_note", "subject": "...", "aliases": ["..."], "content": "...", "tags": ["..."] }],',
  '  "tasks": [{ "title": "...", "detail": "...", "category": "general|bugfix|prd_review|ops", "priority": "p0"|"p1"|"p2"|"p3", "project": "..." }],',
  '  "wikiPage": { "slug": "topics/...", "title": "...", "summary": "...", "body": "## Section\\n..." } // optional, only for substantial documents/transcripts',
  "}",
  "Tasks rule: ONLY extract unfinished, concrete work tasks that explicitly require the Owner to take action (assigned to, requested of, or committed by the Owner). NEVER extract tasks owned by another person (e.g. 'Alice needs to ask Bob'), already-completed items, or casual questions.",
  'Context resolution rule: When the input includes [Recent Conversation Context] or [Quoted Message(s)] alongside [New Messages], use the context ONLY to resolve pronouns/references (e.g. "这个", "那个", "他", "上面说的") so extracted task titles and details are concrete and self-contained; NEVER extract unrelated older tasks that only appear in the context section.',
  'Wiki vs Memory boundary: Technical architectures, database schemas, config paths, SOPs, and design specs belong in "wikiPage" ONLY — NEVER duplicate technical design paragraphs into "memories" as kind="fact". Reserve "memories" for concise 1-2 sentence personal/team notes (person_note ownership/aliases, Owner preferences, or brief verbal conclusions not in formal docs). NEVER extract one-off incident/debugging sample entities (e.g. a single merchant/shop name, test case brand list, or transient troubleshooting payload) as durable personal memories.',
  'Preferences rule: ONLY extract kind="preference" when the Owner states their own rule/preference; NEVER extract opinions from third-party articles/documents as kind="preference".',
  "If the input is casual chatter with no durable facts, rules, or real work tasks for the Owner, return {}.",
].join("\n");

export interface LlmSignalExtractorOptions {
  /** Human-readable Owner name/aliases (e.g. "Alice (AL)") so task extraction strictly filters for Owner-owned actions. */
  ownerLabel?: string;
}

/** Generic LLM signal extractor powered by any `TextCompleter` (e.g. `AcpTextCompleter`). */
export class LlmSignalExtractor implements SignalExtractor {
  readonly name: string;
  private readonly ownerLabel?: string;

  constructor(private readonly completer: TextCompleter, opts: LlmSignalExtractorOptions = {}) {
    this.name = `llm:${completer.name}`;
    this.ownerLabel = opts.ownerLabel?.trim() || undefined;
  }

  async extract(item: RawSourceItem, opts?: SignalExtractOptions): Promise<ExtractedSignals> {
    const userPrompt = [
      `SourceType: ${item.sourceType}`,
      this.ownerLabel ? `Owner: ${this.ownerLabel}` : "",
      item.title ? `Title: ${item.title}` : "",
      item.author ? `Author: ${item.author}` : "",
      `SourceRef: ${item.sourceRef}`,
      opts?.extractTasks === false
        ? 'TaskExtraction: DISABLED (this document is not in the task allowlist; you MUST return "tasks": []).'
        : this.ownerLabel
          ? `TaskExtraction: ONLY tasks requiring action by Owner (${this.ownerLabel}); ignore tasks owned by others.`
          : "",
      "",
      "Content:",
      item.text.slice(0, 16_000),
    ]
      .filter(Boolean)
      .join("\n");

    const raw = await this.completer.complete({
      system: LLM_EXTRACTOR_SYSTEM_PROMPT,
      user: userPrompt,
      jsonMode: true,
    });

    return parseExtractedSignalsJson(raw);
  }
}

export function parseExtractedSignalsJson(raw: string): ExtractedSignals {
  const cleaned = raw.trim();
  const fenced = cleaned.match(/```(?:json)?\s*([\s\S]*?)```/i);
  const candidate = (fenced ? fenced[1]! : cleaned).trim();
  const start = candidate.indexOf("{");
  const end = candidate.lastIndexOf("}");
  if (start === -1 || end <= start) return {};

  try {
    const obj = JSON.parse(candidate.slice(start, end + 1)) as Record<string, unknown>;
    const out: ExtractedSignals = {};

    if (Array.isArray(obj.memories)) {
      out.memories = obj.memories
        .filter((m): m is Record<string, unknown> => Boolean(m && typeof m === "object"))
        .map((m) => ({
          kind:
            m.kind === "preference" || m.kind === "person_note" ? m.kind : ("fact" as MemoryKind),
          subject: typeof m.subject === "string" ? m.subject : undefined,
          aliases: Array.isArray(m.aliases) ? m.aliases.map(String) : undefined,
          content: String(m.content ?? "").trim(),
          tags: Array.isArray(m.tags) ? m.tags.map(String) : undefined,
        }))
        .filter((m) => m.content.length > 0);
    }

    if (Array.isArray(obj.tasks)) {
      out.tasks = obj.tasks
        .filter((t): t is Record<string, unknown> => Boolean(t && typeof t === "object"))
        .map((t) => ({
          title: String(t.title ?? "").trim(),
          detail: typeof t.detail === "string" ? t.detail : undefined,
          category: typeof t.category === "string" ? t.category : "general",
          priority: (
            t.priority === "p0" || t.priority === "p1" || t.priority === "p2" || t.priority === "p3"
              ? t.priority
              : "p2"
          ) as TaskPriority,
          project: typeof t.project === "string" ? t.project : undefined,
          dedupeKey: typeof t.dedupeKey === "string" ? t.dedupeKey : undefined,
        }))
        .filter((t) => t.title.length > 0);
    }

    if (obj.wikiPage && typeof obj.wikiPage === "object" && !Array.isArray(obj.wikiPage)) {
      const w = obj.wikiPage as Record<string, unknown>;
      const slug = String(w.slug ?? "").trim();
      const title = String(w.title ?? "").trim();
      const body = String(w.body ?? "").trim();
      if (slug && title && body) {
        out.wikiPage = {
          slug,
          title,
          summary: typeof w.summary === "string" ? w.summary : undefined,
          body,
        };
      }
    }

    return out;
  } catch {
    return {};
  }
}

// -------------------- 4. Declarative Policy & Universal IngestionPipeline --------------------

export type WritePolicyMode = "auto_commit" | "review_in_inbox" | "ignore";

export interface IngestionPolicyConfig {
  manualCommands: WritePolicyMode;
  autoFacts: WritePolicyMode;
  /** Policy for `kind="fact"` memories extracted from `sourceType === "document"` (set `"ignore"` to keep tech specs in Wiki only). */
  documentFactMemories: WritePolicyMode;
  autoPreferences: WritePolicyMode;
  autoTasks: WritePolicyMode;
  wikiUpdates: WritePolicyMode;
  /** Minimum confidence to auto-supersede an old memory (below => conflict Inbox card). */
  supersedeConfidenceThreshold: number;
  /**
   * Default-Deny allowlist for extracting work tasks from `sourceType === "document"` (Wiki/Docs).
   * Empty by default: only explicitly allowlisted documents (matching `sourceId`, `sourceRef`,
   * `title`, or `metadata.slug` via substring or `*` glob) may generate candidate tasks.
   */
  documentTaskAllowlist: string[];
}

export const DEFAULT_INGESTION_POLICY: IngestionPolicyConfig = {
  manualCommands: "auto_commit",
  autoFacts: "auto_commit",
  documentFactMemories: "auto_commit",
  autoPreferences: "review_in_inbox",
  autoTasks: "review_in_inbox",
  wikiUpdates: "auto_commit",
  supersedeConfidenceThreshold: 0.75,
  documentTaskAllowlist: [],
};

export function parseIngestionPolicyYaml(rawYaml: string): IngestionPolicyConfig {
  const p = (YAML.parse(rawYaml) ?? {}) as Partial<IngestionPolicyConfig>;
  const allowlist = Array.isArray(p.documentTaskAllowlist)
    ? p.documentTaskAllowlist.map((s) => String(s ?? "").trim()).filter(Boolean)
    : DEFAULT_INGESTION_POLICY.documentTaskAllowlist;
  return {
    manualCommands: p.manualCommands ?? DEFAULT_INGESTION_POLICY.manualCommands,
    autoFacts: p.autoFacts ?? DEFAULT_INGESTION_POLICY.autoFacts,
    documentFactMemories: p.documentFactMemories ?? DEFAULT_INGESTION_POLICY.documentFactMemories,
    autoPreferences: p.autoPreferences ?? DEFAULT_INGESTION_POLICY.autoPreferences,
    autoTasks: p.autoTasks ?? DEFAULT_INGESTION_POLICY.autoTasks,
    wikiUpdates: p.wikiUpdates ?? DEFAULT_INGESTION_POLICY.wikiUpdates,
    supersedeConfidenceThreshold:
      typeof p.supersedeConfidenceThreshold === "number"
        ? p.supersedeConfidenceThreshold
        : DEFAULT_INGESTION_POLICY.supersedeConfidenceThreshold,
    documentTaskAllowlist: allowlist,
  };
}

/**
 * Checks whether a document (`sourceType === "document"`) is explicitly allowlisted for
 * work-task extraction. Default-Deny when allowlist is empty.
 */
export function matchesDocumentTaskAllowlist(
  item: Pick<RawSourceItem, "sourceId" | "sourceRef" | "title" | "metadata">,
  allowlist: readonly string[]
): boolean {
  if (!allowlist || allowlist.length === 0) return false;
  const candidates = [
    item.sourceId,
    item.sourceRef,
    item.title,
    typeof item.metadata?.slug === "string" ? item.metadata.slug : undefined,
  ]
    .filter((v): v is string => typeof v === "string" && v.trim().length > 0)
    .map((v) => v.trim());

  for (const rawPattern of allowlist) {
    const pattern = rawPattern.trim();
    if (!pattern) continue;
    if (pattern.includes("*")) {
      const escaped = pattern.replace(/[.+?^${}()|[\]\\]/g, "\\$&").replace(/\*/g, ".*");
      const re = new RegExp(`^${escaped}$`, "i");
      if (candidates.some((c) => re.test(c))) return true;
    } else {
      const needle = pattern.toLowerCase();
      if (candidates.some((c) => c.toLowerCase().includes(needle))) return true;
    }
  }
  return false;
}

export interface IngestionReport {
  sourceId: string;
  skippedReason?: "unchanged" | "noise" | "triaged_ignored";
  ring: VisibilityRing;
  memoriesAdded: string[];
  memoriesSuperseded: Array<{ oldId: string; newId: string }>;
  memoriesRetracted: string[];
  tasksCreated: string[];
  tasksUpdated?: string[];
  wikiUpdatedSlug?: string;
  wikiSkippedReason?: string;
  inboxCreated: string[];
  durationMs: number;
}

/** Extracts canonical doc tokens, MR numbers, and normalized URLs to match updates to the same work item. */
export function extractCanonicalWorkEntities(text: string): Set<string> {
  const out = new Set<string>();
  if (!text) return out;
  const docRe = /(?:wiki|docx|docs|sheets|base|minutes)\/([A-Za-z0-9_-]{10,})/gi;
  let m: RegExpExecArray | null;
  while ((m = docRe.exec(text)) !== null) {
    out.add(`doc:${m[1]!.toLowerCase()}`);
  }
  const mrRe = /(?:merge_requests\/|pull\/|\bMR\s*!?\s*)(\d{2,})/gi;
  while ((m = mrRe.exec(text)) !== null) {
    out.add(`mr:${m[1]!}`);
  }
  const urlRe = /https?:\/\/[^\s<>()]+/gi;
  while ((m = urlRe.exec(text)) !== null) {
    const clean = m[0].replace(/[),.;!?。，]+$/, "").split(/[?#]/)[0]!.toLowerCase();
    if (clean.length > 12) out.add(`url:${clean}`);
  }
  return out;
}

function tokenizeForWorkSimilarity(text: string): Set<string> {
  const out = new Set<string>();
  const lower = text.toLowerCase();
  const words = lower.match(/[a-z0-9_]{2,}/g) ?? [];
  for (const w of words) out.add(w);
  const cjkSeqs = lower.match(/[\u4e00-\u9fff]{2,}/g) ?? [];
  for (const seq of cjkSeqs) {
    for (let i = 0; i < seq.length - 1; i++) {
      out.add(seq.slice(i, i + 2));
    }
  }
  return out;
}

export function computeWorkTextDice(a: string, b: string): number {
  const sa = tokenizeForWorkSimilarity(a);
  const sb = tokenizeForWorkSimilarity(b);
  if (sa.size === 0 || sb.size === 0) return 0;
  let overlap = 0;
  for (const t of sa) {
    if (sb.has(t)) overlap += 1;
  }
  return (2 * overlap) / (sa.size + sb.size);
}

export interface IngestionPipelineOptions {
  db: DatabaseSync;
  wiki: WikiStore;
  wikiVault?: GitWikiVault;
  memories: MemoryStore;
  tasks: TaskStore;
  inbox: InboxStore;
  decisionEngine?: DecisionEngine;
  /** Default extractor for non-manual sources (e.g. `new LlmSignalExtractor(acpCompleter)`). */
  extractor?: SignalExtractor;
  fetchers?: SourceFetcher[];
  policy?: Partial<IngestionPolicyConfig>;
  auditStore?: AuditStore;
  /** Optional callback triggered when Owner chooses "approve_task_agent" directly on a 1-step candidate task card. */
  onTaskApprovedForAgent?: (taskId: string) => Promise<void> | void;
}

const NOISE_ONLY_RE =
  /^(?:(?:收到|好的|好哒|ok|okay|thanks|thx|谢谢|辛苦了?|明白|了解|\+1|👍|👌|哈哈+|嗯+|行|没问题)[！!。.,，~～\s]*)+$/i;

/**
 * 100% Generic, Platform-Agnostic Production Pipeline:
 * Stage 1 (Zero-cost gate: noise + checkpoint dedup + triaged_ignored)
 * -> Stage 2 (Pluggable SignalExtractor)
 * -> Stage 3 (gpt-6-luna Reconciliation & Todo detection + 4-Ring taint enforcement)
 * -> Stage 4 (Policy-driven direct commit OR Inbox review card + auto-commit on Inbox resolve)
 */
export class IngestionPipeline {
  private readonly policy: IngestionPolicyConfig;
  private readonly decisionEngine: DecisionEngine;
  private readonly manualExtractor = new ManualCommandExtractor();
  private readonly fetchers: SourceFetcher[] = [];

  constructor(private readonly opts: IngestionPipelineOptions) {
    this.policy = { ...DEFAULT_INGESTION_POLICY, ...(opts.policy ?? {}) };
    this.decisionEngine = opts.decisionEngine ?? new HeuristicDecisionEngine();
    for (const f of opts.fetchers ?? []) this.fetchers.push(f);
    this.initCheckpointTable();

    // Auto-apply approved ingestion review items when Owner resolves them in Inbox
    this.opts.inbox.onResolved(async (item) => {
      await this.handleInboxResolved(item);
    });
  }

  registerFetcher(fetcher: SourceFetcher): void {
    this.fetchers.push(fetcher);
  }

  private initCheckpointTable(): void {
    this.opts.db.exec(`
      CREATE TABLE IF NOT EXISTS ingestion_checkpoints (
        source_id TEXT PRIMARY KEY,
        revision TEXT,
        content_hash TEXT NOT NULL,
        processed_at_ms INTEGER NOT NULL
      );
    `);
  }

  /** Fetches any supported URI/path via registered `SourceFetcher`s and runs `ingest()`. */
  async ingestUri(
    uri: string,
    opts?: FetchSourceOptions & { force?: boolean; allowDocumentTasks?: boolean }
  ): Promise<IngestionReport> {
    const fetcher = this.fetchers.find((f) => f.canHandle(uri));
    if (!fetcher) {
      throw new Error(`No registered SourceFetcher can handle URI: ${uri}`);
    }
    const raw = await fetcher.fetch(uri, opts);
    return this.ingest(raw, {
      force: opts?.force,
      allowDocumentTasks: opts?.allowDocumentTasks,
    });
  }

  /** Convenience entry point for Owner slash commands (`/remember /rule /todo /forget /ingest`). */
  async ingestCommand(
    text: string,
    opts: { ring?: VisibilityRing; chatId?: string; author?: string; sourceRef?: string } = {}
  ): Promise<IngestionReport | null> {
    const cmd = parseManualCommand(text);
    if (!cmd) return null;

    if (cmd.command === "ingest") {
      return this.ingestUri(cmd.body, {
        defaultRing: cmd.ringOverride ?? opts.ring ?? "owner_private",
        chatId: opts.chatId,
        author: opts.author,
      });
    }

    return this.ingest({
      sourceType: "manual",
      sourceId: `cmd:${randomUUID().slice(0, 12)}`,
      sourceRef: opts.sourceRef ?? `manual:${opts.author ?? "owner"}`,
      ring: cmd.ringOverride ?? opts.ring ?? (opts.chatId ? `chat_local:${opts.chatId}` : "owner_private"),
      chatId: opts.chatId,
      author: opts.author,
      text,
    });
  }

  /** Executes the 4-stage generic production pipeline on any `RawSourceItem`. */
  async ingest(
    item: RawSourceItem,
    opts: { force?: boolean; allowDocumentTasks?: boolean; extractorOverride?: SignalExtractor } = {}
  ): Promise<IngestionReport> {
    const t0 = Date.now();
    const ring: VisibilityRing = item.ring
      ? assertValidRing(item.ring)
      : mapSecLabelToRing(item.secLabel, item.chatId);

    const report: IngestionReport = {
      sourceId: item.sourceId,
      ring,
      memoriesAdded: [],
      memoriesSuperseded: [],
      memoriesRetracted: [],
      tasksCreated: [],
      tasksUpdated: [],
      inboxCreated: [],
      durationMs: 0,
    };

    // ---- Stage 1: Zero-cost Gate (Noise + Checkpoint Dedup) ----
    const trimmed = item.text.trim();
    if (!trimmed || (item.sourceType === "conversation" && NOISE_ONLY_RE.test(trimmed))) {
      report.skippedReason = "noise";
      report.durationMs = Date.now() - t0;
      return report;
    }

    const contentHash = createHash("sha256").update(trimmed, "utf8").digest("hex").slice(0, 16);
    if (!opts.force && item.sourceType !== "manual") {
      const cp = this.getCheckpoint(item.sourceId);
      if (cp && ((item.revision && cp.revision === item.revision) || cp.contentHash === contentHash)) {
        report.skippedReason = "unchanged";
        report.durationMs = Date.now() - t0;
        return report;
      }
    }

    // ---- Stage 2: Extract Structured Signals ----
    const isManual = item.sourceType === "manual";
    const allowTasks =
      item.sourceType !== "document" ||
      Boolean(opts.allowDocumentTasks) ||
      matchesDocumentTaskAllowlist(item, this.policy.documentTaskAllowlist);
    const extractor =
      opts.extractorOverride ?? (isManual ? this.manualExtractor : this.opts.extractor);
    const signals: ExtractedSignals = extractor
      ? await extractor.extract(item, { extractTasks: allowTasks })
      : {};

    // For raw document ingestion without an LLM extractor, still index the document cleanly into Wiki!
    if (
      item.sourceType === "document" &&
      !signals.wikiPage &&
      item.title &&
      typeof item.metadata?.slug === "string"
    ) {
      const parsed = parseWikiMarkdown(item.metadata.slug, item.text);
      signals.wikiPage = {
        slug: item.metadata.slug,
        title: item.title,
        summary: parsed.frontmatter.summary,
        body: parsed.body,
      };
    }

    // Handle `/forget <query>`
    if (signals.forgetQuery) {
      const scope = buildAccessScope({ audience: "owner_dm", chatId: item.chatId });
      const hits = await this.opts.memories.recall({
        query: signals.forgetQuery,
        scope,
        limit: 3,
        decisionEngine: this.decisionEngine,
        minDecisionScore: 0.25,
      });
      for (const h of hits.items) {
        this.opts.memories.update(h.memory.id, { status: "retracted" });
        report.memoriesRetracted.push(h.memory.id);
      }
    }

    // ---- Stage 3 & 4: Reconcile & Commit / Inbox ----
    // 3A. Memories
    for (const cand of signals.memories ?? []) {
      // Third-party documents/articles must NEVER propose personal agent behavior rules (`preference`).
      // Behavior rules should only come from manual `/rule`, feedback diffs, or live conversation.
      if (item.sourceType === "document" && cand.kind === "preference") continue;
      // Respect documentFactMemories policy so technical specs stay in Wiki instead of spamming Memory conflicts.
      if (
        item.sourceType === "document" &&
        cand.kind === "fact" &&
        this.policy.documentFactMemories === "ignore"
      ) {
        continue;
      }

      const targetRing = cand.ringOverride ?? ring;
      const writeMode: WritePolicyMode = isManual
        ? this.policy.manualCommands
        : cand.kind === "preference"
          ? this.policy.autoPreferences
          : item.sourceType === "document" && cand.kind === "fact"
            ? this.policy.documentFactMemories
            : this.policy.autoFacts;
      if (writeMode === "ignore") continue;

      await this.processMemoryCandidate(cand, item, targetRing, ring, isManual, writeMode, report);
    }

    // 3B. Work Tasks (strictly respecting document allowlist, triaged_ignored, tombstones & Task Reconcile!)
    const candidateTasks = allowTasks ? (signals.tasks ?? []) : [];
    for (const cand of candidateTasks) {
      if (this.opts.tasks.isSourceIgnored(item.sourceRef)) continue;
      const writeMode: WritePolicyMode = isManual ? this.policy.manualCommands : this.policy.autoTasks;
      if (writeMode === "ignore") continue;

      if (!isManual) {
        const todoJudge = await this.decisionEngine.detectTodo(`${cand.title} ${cand.detail ?? ""}`);
        if (!todoJudge.isTodo) continue;
        if (!cand.priority) cand.priority = todoJudge.priority;

        // Task Reconcile: merge progress into existing active Task or pending Inbox card instead of duplicating!
        const reconciled = await this.reconcileTaskCandidate(cand, item);
        if (reconciled.action === "updated_task") {
          report.tasksUpdated?.push(reconciled.taskId);
          continue;
        }
        if (reconciled.action === "updated_pending_inbox") {
          continue;
        }
      }

      if (writeMode === "review_in_inbox") {
        const inb = this.opts.inbox.create({
          kind: "ask_decision",
          title: `确认是否记入工作待办：${cand.title}`,
          summary: `来源: ${item.sourceRef}\n详情: ${cand.detail ?? "(无)"}`,
          options: [
            { id: "approve_task", label: "✅ 记入待办（我自己）" },
            { id: "approve_task_agent", label: "🤖 交给 Agent 处理" },
            { id: "ignore_task", label: "忽略（非待办）" },
          ],
          chatId: item.chatId,
          ring: "owner_private",
          payload: {
            ingestionAction: "approve_task",
            candidate: cand,
            ring,
            chatId: item.chatId,
            threadRef: item.threadRef,
            sourceRef: item.sourceRef,
          },
        });
        report.inboxCreated.push(inb.id);
      } else {
        const res = this.opts.tasks.upsert({
          title: cand.title,
          detail: cand.detail,
          category: cand.category ?? "general",
          priority: cand.priority ?? "p2",
          project: cand.project,
          chatId: item.chatId,
          threadRef: item.threadRef,
          sourceRef: item.sourceRef,
          dedupeKey: cand.dedupeKey,
          ring,
        });
        if (res.task) report.tasksCreated.push(res.task.id);
      }
    }

    // 3C. Wiki Page update (strictly respects `human_locked`!)
    if (signals.wikiPage && this.policy.wikiUpdates !== "ignore") {
      const wp = signals.wikiPage;
      if (this.opts.wikiVault) {
        const wres = this.opts.wikiVault.writeCompiledPage({
          slug: wp.slug,
          frontmatter: {
            title: wp.title,
            ring,
            summary: wp.summary,
            source_ref: item.sourceRef,
          },
          body: wp.body,
          store: this.opts.wiki,
        });
        if (wres.written) report.wikiUpdatedSlug = wp.slug;
        else report.wikiSkippedReason = wres.reason;
      } else {
        const parsed = parseWikiMarkdown(
          wp.slug,
          `---\ntitle: ${JSON.stringify(wp.title)}\nring: ${ring}\n---\n\n${wp.body}`
        );
        this.opts.wiki.upsertPage(
          {
            slug: wp.slug,
            title: wp.title,
            category: wp.slug.includes("/") ? wp.slug.split("/")[0]! : "topics",
            ring,
            humanLocked: false,
            summary: wp.summary ?? wp.body.slice(0, 180),
            contentHash: parsed.contentHash,
          },
          parsed.sections
        );
        report.wikiUpdatedSlug = wp.slug;
      }
    }

    // Save checkpoint & audit record
    if (item.sourceType !== "manual") {
      this.saveCheckpoint(item.sourceId, item.revision, contentHash);
    }
    report.durationMs = Date.now() - t0;
    this.opts.auditStore?.recordAction({
      category: "ingestion",
      action: `ingest.${item.sourceType}`,
      target: item.sourceId,
      summary: `Ingested ${item.sourceType}: +${report.memoriesAdded.length} mem, +${report.tasksCreated.length} task, +${report.inboxCreated.length} inbox`,
      details: {
        sourceRef: item.sourceRef,
        ring,
        memoriesAdded: report.memoriesAdded.length,
        memoriesSuperseded: report.memoriesSuperseded.length,
        tasksCreated: report.tasksCreated.length,
        inboxCreated: report.inboxCreated.length,
        wikiUpdatedSlug: report.wikiUpdatedSlug,
      },
    });

    return report;
  }

  private async isSameWorkTopic(
    candText: string,
    candEntities: Set<string>,
    existingText: string,
    sameChat: boolean
  ): Promise<boolean> {
    if (candEntities.size > 0) {
      const existingEntities = extractCanonicalWorkEntities(existingText);
      for (const e of candEntities) {
        if (existingEntities.has(e)) return true;
      }
    }
    const dice = computeWorkTextDice(candText, existingText);
    if (sameChat && dice >= 0.42) return true;
    if (sameChat && dice >= 0.2) {
      try {
        const rec = await this.decisionEngine.classifyReconciliation(candText, [
          { id: "existing", content: existingText },
        ]);
        if (rec.action === "NOOP" || rec.action === "SUPERSEDE") {
          return true;
        }
      } catch {
        // Fallback cleanly to lexical match
      }
    }
    return false;
  }

  /**
   * Reconciles a candidate work task against existing active Tasks and pending `approve_task` Inbox items:
   * - If an active Task matches the same work topic/doc/MR -> append progress into its `runLog` & enrich `detail`.
   * - If a pending Inbox approval card matches -> enrich the pending card in place without emitting a duplicate.
   */
  private async reconcileTaskCandidate(
    cand: ExtractedTaskCandidate,
    item: RawSourceItem
  ): Promise<
    | { action: "none" }
    | { action: "updated_task"; taskId: string }
    | { action: "updated_pending_inbox"; inboxId: string }
  > {
    const candText = `${cand.title} ${cand.detail ?? ""}`.trim();
    const candEntities = extractCanonicalWorkEntities(candText);

    // 1. Check active Tasks first -> 1 work item = 1 Task with appended progress timeline!
    const activeTasks = this.opts.tasks.listActiveInternal({ limit: 60 });
    for (const task of activeTasks) {
      const existingText = `${task.title} ${task.detail}`.trim();
      const sameChat = Boolean(item.chatId && task.chatId && item.chatId === task.chatId);
      if (await this.isSameWorkTopic(candText, candEntities, existingText, sameChat)) {
        const progressNote = `[${item.sourceRef}] ${cand.title}${cand.detail ? `：${cand.detail}` : ""}`;
        const nextDetail =
          cand.detail && !task.detail.includes(cand.detail.slice(0, 40))
            ? `${task.detail ? `${task.detail}\n` : ""}进展补充 (${item.sourceRef}): ${cand.detail}`
            : task.detail;
        this.opts.tasks.update(task.id, {
          detail: nextDetail,
          logEntry: {
            event: "progress_update",
            detail: progressNote.slice(0, 500),
          },
        });
        return { action: "updated_task", taskId: task.id };
      }
    }

    // 2. Check pending `approve_task` Inbox cards -> enrich in place instead of spamming a 2nd card!
    const pendingItems = this.opts.inbox.listPendingInternal({ kind: "ask_decision", limit: 60 });
    for (const inb of pendingItems) {
      if (inb.payload?.ingestionAction !== "approve_task") continue;
      const existingCand = inb.payload?.candidate as ExtractedTaskCandidate | undefined;
      const existingText = [
        inb.title.replace(/^确认是否记入工作待办：/, ""),
        inb.summary,
        existingCand?.title ?? "",
        existingCand?.detail ?? "",
      ]
        .filter(Boolean)
        .join(" ");
      const sameChat = Boolean(item.chatId && inb.chatId && item.chatId === inb.chatId);
      if (await this.isSameWorkTopic(candText, candEntities, existingText, sameChat)) {
        const prevDetail = existingCand?.detail ?? "";
        const nextDetail =
          cand.detail && !prevDetail.includes(cand.detail.slice(0, 40))
            ? [prevDetail, `后续补充 (${item.sourceRef}): ${cand.detail}`].filter(Boolean).join("\n")
            : prevDetail;
        const nextSummary =
          cand.detail && !inb.summary.includes(cand.detail.slice(0, 40))
            ? `${inb.summary}\n后续进展 (${item.sourceRef}): ${cand.detail}`
            : inb.summary;
        this.opts.inbox.updatePending(inb.id, {
          summary: nextSummary,
          payload: {
            ...inb.payload,
            candidate: {
              ...(existingCand ?? cand),
              detail: nextDetail || cand.detail,
            },
          },
        });
        return { action: "updated_pending_inbox", inboxId: inb.id };
      }
    }

    return { action: "none" };
  }

  private async processMemoryCandidate(
    cand: ExtractedMemoryCandidate,
    item: RawSourceItem,
    targetRing: VisibilityRing,
    sourceRing: VisibilityRing,
    isManual: boolean,
    writeMode: WritePolicyMode,
    report: IngestionReport
  ): Promise<void> {
    const scope = buildAccessScope({ audience: "owner_dm", chatId: item.chatId });
    const existingHits = await this.opts.memories.recall({
      query: `${cand.subject ?? ""} ${cand.content}`,
      scope,
      limit: 5,
      skipDecisionRerank: true,
    });

    const rec = await this.decisionEngine.classifyReconciliation(
      cand.content,
      existingHits.items.map((h) => ({ id: h.memory.id, content: h.memory.content }))
    );

    if (rec.action === "NOOP") return;

    if (rec.action === "RETRACT" && rec.targetId) {
      if (isManual || rec.confidence >= this.policy.supersedeConfidenceThreshold) {
        this.opts.memories.update(rec.targetId, { status: "retracted" });
        report.memoriesRetracted.push(rec.targetId);
      } else {
        this.createConflictInbox(cand, item, targetRing, rec.targetId, "RETRACT", report);
      }
      return;
    }

    if (rec.action === "SUPERSEDE" && rec.targetId) {
      if (
        writeMode === "auto_commit" &&
        (isManual || rec.confidence >= this.policy.supersedeConfidenceThreshold)
      ) {
        const { newItem } = this.opts.memories.supersede(rec.targetId, {
          kind: cand.kind,
          subject: cand.subject,
          aliases: cand.aliases,
          content: cand.content,
          ring: targetRing,
          sourceRing,
          explicitOwnerPromotion: isManual,
          verification: isManual ? "owner_verified" : "inferred",
          sourceRef: item.sourceRef,
          sourceExcerpt: item.text.slice(0, 300),
          tags: cand.tags,
        });
        report.memoriesSuperseded.push({ oldId: rec.targetId, newId: newItem.id });
      } else {
        this.createConflictInbox(cand, item, targetRing, rec.targetId, "SUPERSEDE", report);
      }
      return;
    }

    if (rec.action === "CONFLICT" && rec.targetId) {
      this.createConflictInbox(cand, item, targetRing, rec.targetId, "CONFLICT", report);
      return;
    }

    // APPEND
    if (writeMode === "review_in_inbox") {
      const inb = this.opts.inbox.create({
        kind: "ask_decision",
        title: `确认是否启用新${cand.kind === "preference" ? "行为规则" : "记忆"}`,
        summary: cand.content,
        options: [
          { id: "approve_memory", label: "确认入库" },
          { id: "reject", label: "丢弃" },
        ],
        chatId: item.chatId,
        ring: "owner_private",
        payload: {
          ingestionAction: "approve_memory",
          candidate: cand,
          ring: targetRing,
          sourceRing,
          sourceRef: item.sourceRef,
          sourceExcerpt: item.text.slice(0, 300),
        },
      });
      report.inboxCreated.push(inb.id);
      return;
    }

    const created: MemoryItem = this.opts.memories.add({
      kind: cand.kind,
      subject: cand.subject,
      aliases: cand.aliases,
      content: cand.content,
      ring: targetRing,
      sourceRing,
      explicitOwnerPromotion: isManual,
      verification: isManual ? "owner_verified" : "inferred",
      sourceRef: item.sourceRef,
      sourceExcerpt: item.text.slice(0, 300),
      tags: cand.tags,
    });
    report.memoriesAdded.push(created.id);
  }

  private createConflictInbox(
    cand: ExtractedMemoryCandidate,
    item: RawSourceItem,
    targetRing: VisibilityRing,
    existingId: string,
    reason: string,
    report: IngestionReport
  ): void {
    const oldMem = this.opts.memories.get(
      existingId,
      buildAccessScope({ audience: "owner_dm", chatId: item.chatId })
    );
    const inb = this.opts.inbox.create({
      kind: "memory_conflict",
      title: `记忆冲突待仲裁 (${reason})`,
      summary: `旧记忆: ${oldMem?.content ?? existingId}\n新候选: ${cand.content}`,
      options: [
        { id: "use_new", label: "以新结论为准（替代旧的）" },
        { id: "keep_old", label: "保留旧记忆（忽略新候选）" },
      ],
      chatId: item.chatId,
      ring: "owner_private",
      payload: {
        ingestionAction: "resolve_conflict",
        existingId,
        candidate: cand,
        ring: targetRing,
        sourceRef: item.sourceRef,
        sourceExcerpt: item.text.slice(0, 300),
      },
    });
    report.inboxCreated.push(inb.id);
  }

  private async handleInboxResolved(item: InboxItem): Promise<void> {
    const action = String(item.payload?.ingestionAction ?? "");
    const chosen = item.resolution?.chosenOptionId;
    if (!action || !chosen) return;

    if (action === "resolve_conflict" && chosen === "use_new") {
      const existingId = String(item.payload.existingId ?? "");
      const cand = item.payload.candidate as ExtractedMemoryCandidate | undefined;
      const ring = (item.payload.ring as VisibilityRing | undefined) ?? "owner_private";
      if (existingId && cand?.content) {
        this.opts.memories.supersede(existingId, {
          kind: cand.kind,
          subject: cand.subject,
          aliases: cand.aliases,
          content: cand.content,
          ring,
          explicitOwnerPromotion: true,
          verification: "owner_verified",
          sourceRef: String(item.payload.sourceRef ?? `inbox:${item.id}`),
          sourceExcerpt: String(item.payload.sourceExcerpt ?? cand.content),
          tags: cand.tags,
        });
      }
      return;
    }

    if (action === "approve_memory" && chosen === "approve_memory") {
      const cand = item.payload.candidate as ExtractedMemoryCandidate | undefined;
      const ring = (item.payload.ring as VisibilityRing | undefined) ?? "owner_private";
      if (cand?.content) {
        this.opts.memories.add({
          kind: cand.kind,
          subject: cand.subject,
          aliases: cand.aliases,
          content: cand.content,
          ring,
          explicitOwnerPromotion: true,
          verification: "owner_verified",
          sourceRef: String(item.payload.sourceRef ?? `inbox:${item.id}`),
          sourceExcerpt: String(item.payload.sourceExcerpt ?? cand.content),
          tags: cand.tags,
        });
      }
      return;
    }

    if (action === "approve_task") {
      const sourceRef = String(item.payload.sourceRef ?? "");
      if (chosen === "ignore_task" && sourceRef) {
        this.opts.tasks.markSourceIgnored(sourceRef, "rejected_by_owner_in_inbox");
        return;
      }
      if (chosen === "approve_task" || chosen === "approve_task_human" || chosen === "approve_task_agent") {
        const cand = item.payload.candidate as ExtractedTaskCandidate | undefined;
        const ring = (item.payload.ring as VisibilityRing | undefined) ?? "owner_private";
        if (cand?.title) {
          const isAgent = chosen === "approve_task_agent";
          const created: { task: TaskRecord | null } = this.opts.tasks.upsert({
            title: cand.title,
            detail: cand.detail,
            category: cand.category ?? "general",
            priority: cand.priority ?? "p2",
            project: cand.project,
            executor: isAgent ? "agent" : "human",
            strategy: isAgent ? "agent_workflow" : "human_only",
            chatId: typeof item.payload.chatId === "string" ? item.payload.chatId : undefined,
            threadRef: typeof item.payload.threadRef === "string" ? item.payload.threadRef : undefined,
            sourceRef: sourceRef || undefined,
            dedupeKey: cand.dedupeKey,
            ring,
          });
          if (created.task) {
            if (isAgent) {
              if (this.opts.onTaskApprovedForAgent) {
                void Promise.resolve(this.opts.onTaskApprovedForAgent(created.task.id)).catch(
                  () => undefined
                );
              }
            } else {
              // Mark directly as assigned_to_human so CognitiveScheduler will NOT pop a redundant 2nd ask_owner card!
              this.opts.tasks.update(created.task.id, {
                status: "waiting_external",
                executor: "human",
                strategy: "human_only",
                logEntry: {
                  event: "assigned_to_human",
                  strategy: "human_only",
                  detail: "owner_confirmed_in_inbox",
                },
              });
            }
          }
        }
      }
    }
  }

  private getCheckpoint(sourceId: string): { revision?: string; contentHash: string } | null {
    const row = this.opts.db
      .prepare("SELECT revision, content_hash FROM ingestion_checkpoints WHERE source_id = ?")
      .get(sourceId) as { revision?: string | null; content_hash?: string } | undefined;
    if (!row?.content_hash) return null;
    return {
      revision: row.revision ?? undefined,
      contentHash: row.content_hash,
    };
  }

  private saveCheckpoint(sourceId: string, revision: string | undefined, contentHash: string): void {
    this.opts.db
      .prepare(
        `
        INSERT INTO ingestion_checkpoints (source_id, revision, content_hash, processed_at_ms)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(source_id) DO UPDATE SET
          revision = excluded.revision,
          content_hash = excluded.content_hash,
          processed_at_ms = excluded.processed_at_ms
        `
      )
      .run(sourceId, revision ?? null, contentHash, Date.now());
  }
}
