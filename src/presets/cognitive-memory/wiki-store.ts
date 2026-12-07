import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import YAML from "yaml";
import type { AuditStore } from "../../kernel/audit-store.js";
import type { RetrievalCandidateTrace, RetrievalFunnelRecord } from "../../kernel/types.js";
import { HeuristicDecisionEngine, type DecisionEngine } from "./decision-engine.js";
import {
  assertValidRing,
  buildRingWhereClause,
  computeTaintedRing,
  isValidVisibilityRing,
  type AccessScope,
  type VisibilityRing,
} from "./security.js";
import { buildFtsMatchQuery, estimateTokens, tokenizeForFts } from "./text-index.js";

// -------------------- Block 1: Wiki Knowledge Store (2 tables + FTS5) --------------------

export interface WikiPage {
  slug: string;
  title: string;
  category: string;
  ring: VisibilityRing;
  humanLocked: boolean;
  summary: string;
  filePath?: string;
  contentHash: string;
  updatedAtMs: number;
}

export interface WikiSection {
  id: string;
  pageSlug: string;
  heading: string;
  level: number;
  sectionOrder: number;
  content: string;
  ring: VisibilityRing;
  humanLocked: boolean;
  tokenEstimate: number;
  updatedAtMs: number;
}

export interface WikiFrontmatter {
  title?: string;
  category?: string;
  ring?: VisibilityRing;
  human_locked?: boolean;
  summary?: string;
  [key: string]: unknown;
}

export interface ParsedWikiDocument {
  slug: string;
  frontmatter: WikiFrontmatter;
  body: string;
  sections: Array<Omit<WikiSection, "updatedAtMs">>;
  contentHash: string;
}

const HUMAN_LOCKED_BLOCK_RE =
  /<!--\s*human_locked:start\s*-->[\s\S]*?<!--\s*human_locked:end\s*-->/g;

export function parseWikiMarkdown(slug: string, rawMarkdown: string): ParsedWikiDocument {
  let frontmatter: WikiFrontmatter = {};
  let body = rawMarkdown;

  const fmMatch = rawMarkdown.match(/^---\r?\n([\s\S]*?)\r?\n---\r?\n?([\s\S]*)$/);
  if (fmMatch) {
    try {
      const parsed = YAML.parse(fmMatch[1]!);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        frontmatter = parsed as WikiFrontmatter;
      }
    } catch {
      // Malformed YAML keeps empty frontmatter
    }
    body = fmMatch[2] ?? "";
  }

  const pageRing: VisibilityRing =
    typeof frontmatter.ring === "string" && isValidVisibilityRing(frontmatter.ring)
      ? frontmatter.ring
      : "owner_private";
  const pageLocked = Boolean(frontmatter.human_locked);

  const sections = chunkMarkdownSections(slug, body, pageRing, pageLocked);
  const contentHash = createHash("sha256").update(rawMarkdown, "utf8").digest("hex").slice(0, 16);
  return { slug, frontmatter, body, sections, contentHash };
}

export function chunkMarkdownSections(
  pageSlug: string,
  body: string,
  defaultRing: VisibilityRing,
  pageLocked: boolean
): Array<Omit<WikiSection, "updatedAtMs">> {
  const lines = body.split(/\r?\n/);
  const chunks: Array<{ heading: string; level: number; lines: string[] }> = [];
  let current = { heading: "Overview", level: 1, lines: [] as string[] };

  for (const line of lines) {
    const m = line.match(/^(#{1,3})\s+(.+?)\s*$/);
    if (m && m[1]!.length >= 2) {
      if (current.lines.some((l) => l.trim().length > 0)) chunks.push(current);
      current = { heading: m[2]!.trim(), level: m[1]!.length, lines: [] };
    } else {
      current.lines.push(line);
    }
  }
  if (current.lines.some((l) => l.trim().length > 0)) chunks.push(current);

  return chunks.map((ch, idx) => {
    const content = ch.lines.join("\n").trim();
    const secLocked = pageLocked || /<!--\s*human_locked:start\s*-->/.test(content);
    const ringMatch = content.match(/<!--\s*ring:([a-zA-Z0-9_:-]+)\s*-->/);
    const secRing: VisibilityRing =
      ringMatch && isValidVisibilityRing(ringMatch[1]!) ? ringMatch[1]! : defaultRing;

    return {
      id: `${pageSlug}#s${idx}`,
      pageSlug,
      heading: ch.heading,
      level: ch.level,
      sectionOrder: idx,
      content,
      ring: secRing,
      humanLocked: secLocked,
      tokenEstimate: estimateTokens(`${ch.heading}\n${content}`),
    };
  });
}

export class WikiStore {
  private readonly db: DatabaseSync;
  private readonly ownsDb: boolean;

  constructor(dbOrPath: DatabaseSync | string = ":memory:") {
    if (typeof dbOrPath === "string") {
      this.db = new DatabaseSync(dbOrPath);
      this.ownsDb = true;
      this.db.exec("PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;");
    } else {
      this.db = dbOrPath;
      this.ownsDb = false;
      this.db.exec("PRAGMA foreign_keys = ON;");
    }
    this.initSchema();
  }

  close(): void {
    if (this.ownsDb) this.db.close();
  }

  private initSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS wiki_pages (
        slug TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        category TEXT NOT NULL DEFAULT 'topics',
        ring TEXT NOT NULL DEFAULT 'owner_private',
        human_locked INTEGER NOT NULL DEFAULT 0,
        summary TEXT NOT NULL DEFAULT '',
        file_path TEXT,
        content_hash TEXT NOT NULL DEFAULT '',
        updated_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_wiki_pages_ring ON wiki_pages(ring);

      CREATE TABLE IF NOT EXISTS wiki_sections (
        id TEXT PRIMARY KEY,
        page_slug TEXT NOT NULL REFERENCES wiki_pages(slug) ON DELETE CASCADE,
        heading TEXT NOT NULL,
        level INTEGER NOT NULL DEFAULT 2,
        section_order INTEGER NOT NULL DEFAULT 0,
        content TEXT NOT NULL,
        ring TEXT NOT NULL,
        human_locked INTEGER NOT NULL DEFAULT 0,
        token_estimate INTEGER NOT NULL DEFAULT 0,
        updated_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_wiki_sec_page ON wiki_sections(page_slug, section_order);
      CREATE INDEX IF NOT EXISTS idx_wiki_sec_ring ON wiki_sections(ring);

      CREATE VIRTUAL TABLE IF NOT EXISTS wiki_fts USING fts5(
        section_id UNINDEXED,
        page_slug UNINDEXED,
        tokens
      );
    `);
  }

  upsertPage(
    page: Omit<WikiPage, "updatedAtMs"> & { updatedAtMs?: number },
    sections: Array<Omit<WikiSection, "updatedAtMs"> & { updatedAtMs?: number }>
  ): void {
    assertValidRing(page.ring);
    const now = page.updatedAtMs ?? Date.now();
    this.db
      .prepare(
        `
        INSERT INTO wiki_pages (
          slug, title, category, ring, human_locked, summary, file_path, content_hash, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(slug) DO UPDATE SET
          title = excluded.title,
          category = excluded.category,
          ring = excluded.ring,
          human_locked = excluded.human_locked,
          summary = excluded.summary,
          file_path = excluded.file_path,
          content_hash = excluded.content_hash,
          updated_at_ms = excluded.updated_at_ms
        `
      )
      .run(
        page.slug,
        page.title,
        page.category,
        page.ring,
        page.humanLocked ? 1 : 0,
        page.summary,
        page.filePath ?? null,
        page.contentHash,
        now
      );

    this.db.prepare("DELETE FROM wiki_fts WHERE page_slug = ?").run(page.slug);
    this.db.prepare("DELETE FROM wiki_sections WHERE page_slug = ?").run(page.slug);

    const insSec = this.db.prepare(
      `
      INSERT INTO wiki_sections (
        id, page_slug, heading, level, section_order, content, ring, human_locked, token_estimate, updated_at_ms
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `
    );
    const insFts = this.db.prepare(
      "INSERT INTO wiki_fts (section_id, page_slug, tokens) VALUES (?, ?, ?)"
    );

    for (const sec of sections) {
      const effectiveRing = computeTaintedRing([page.ring, sec.ring]);
      insSec.run(
        sec.id,
        page.slug,
        sec.heading,
        sec.level,
        sec.sectionOrder,
        sec.content,
        effectiveRing,
        sec.humanLocked ? 1 : 0,
        sec.tokenEstimate,
        sec.updatedAtMs ?? now
      );
      const tokens = tokenizeForFts(`${page.title} ${sec.heading} ${sec.content}`);
      if (tokens) insFts.run(sec.id, page.slug, tokens);
    }
  }

  listPages(scope: AccessScope, limit = 100): WikiPage[] {
    const acl = buildRingWhereClause(scope);
    const rows = this.db
      .prepare(`SELECT * FROM wiki_pages WHERE ${acl.sql} ORDER BY updated_at_ms DESC LIMIT ?`)
      .all(...acl.params, Math.max(1, Math.min(500, limit))) as Array<Record<string, unknown>>;
    return rows.map(rowToPage);
  }

  deletePage(slug: string): boolean {
    const clean = slug.trim();
    if (!clean) return false;
    this.db.prepare("DELETE FROM wiki_fts WHERE page_slug = ?").run(clean);
    this.db.prepare("DELETE FROM wiki_sections WHERE page_slug = ?").run(clean);
    const res = this.db.prepare("DELETE FROM wiki_pages WHERE slug = ?").run(clean);
    return Number(res.changes ?? 0) > 0;
  }

  getPage(slug: string, scope: AccessScope): { page: WikiPage | null; sections: WikiSection[] } {
    const acl = buildRingWhereClause(scope);
    const pageRow = this.db
      .prepare(`SELECT * FROM wiki_pages WHERE slug = ? AND ${acl.sql}`)
      .get(slug, ...acl.params) as Record<string, unknown> | undefined;
    if (!pageRow) return { page: null, sections: [] };

    const secRows = this.db
      .prepare(`SELECT * FROM wiki_sections WHERE page_slug = ? AND ${acl.sql} ORDER BY section_order ASC`)
      .all(slug, ...acl.params) as Array<Record<string, unknown>>;
    return { page: rowToPage(pageRow), sections: secRows.map(rowToSection) };
  }

  searchSections(query: string, scope: AccessScope, limit = 12): WikiSection[] {
    const matchExpr = buildFtsMatchQuery(query);
    if (!matchExpr) return [];
    const acl = buildRingWhereClause(scope, "s.ring");
    if (acl.sql === "1 = 0") return [];

    const rows = this.db
      .prepare(
        `
        SELECT s.*, bm25(wiki_fts) AS bm25_score
        FROM wiki_fts f
        INNER JOIN wiki_sections s ON s.id = f.section_id
        WHERE wiki_fts MATCH ? AND ${acl.sql}
        ORDER BY bm25_score ASC
        LIMIT ?
        `
      )
      .all(matchExpr, ...acl.params, Math.max(1, Math.min(100, limit))) as Array<Record<string, unknown>>;
    return rows.map(rowToSection);
  }

  /** L1 -> L2 selective deep-read powered by DecisionEngine (with AuditStore funnel). */
  async selectSections(args: {
    query: string;
    scope: AccessScope;
    pageSlug?: string;
    maxSections?: number;
    decisionEngine?: DecisionEngine;
    auditStore?: AuditStore;
    traceId?: string;
    sessionKey?: string;
  }): Promise<{
    sections: WikiSection[];
    probabilities: Record<string, number>;
    fallbackUsed: boolean;
    funnel: Omit<RetrievalFunnelRecord, "id">;
  }> {
    const t0 = Date.now();
    const maxSections = Math.max(1, Math.min(8, args.maxSections ?? 3));
    const candidates = args.pageSlug
      ? this.getPage(args.pageSlug, args.scope).sections
      : this.searchSections(args.query, args.scope, 12);

    if (candidates.length === 0) {
      const funnel: Omit<RetrievalFunnelRecord, "id"> = {
        traceId: args.traceId,
        sessionKey: args.sessionKey,
        tsMs: Date.now(),
        mode: "wiki_select",
        query: args.query,
        allowedScopes: args.scope.allowedRings,
        candidateCount: 0,
        selectedIds: [],
        droppedIds: [],
        candidates: [],
        durationMs: Date.now() - t0,
        fallbackUsed: false,
        provider: "wiki",
      };
      args.auditStore?.recordRetrieval(funnel);
      return { sections: [], probabilities: {}, fallbackUsed: false, funnel };
    }

    const engine = args.decisionEngine ?? new HeuristicDecisionEngine();
    const cov = await engine.selectCoverage(
      args.query,
      candidates.map((s) => ({
        id: s.id,
        heading: `${s.pageSlug} > ${s.heading}`,
        preview: s.content.slice(0, 260),
      })),
      maxSections
    );

    const selectedSet = new Set(cov.selectedIds);
    const sections = candidates.filter((s) => selectedSet.has(s.id));
    const traces: RetrievalCandidateTrace[] = candidates.map((s) => ({
      id: s.id,
      kind: "wiki_section",
      title: `${s.pageSlug} > ${s.heading}`,
      scope: s.ring,
      decisionScore: cov.probabilities[s.id],
      selected: selectedSet.has(s.id),
      dropReason: selectedSet.has(s.id) ? undefined : "coverage_not_selected",
    }));

    const funnel: Omit<RetrievalFunnelRecord, "id"> = {
      traceId: args.traceId,
      sessionKey: args.sessionKey,
      tsMs: Date.now(),
      mode: "wiki_select",
      query: args.query,
      allowedScopes: args.scope.allowedRings,
      candidateCount: traces.length,
      selectedIds: sections.map((s) => s.id),
      droppedIds: traces.filter((t) => !t.selected).map((t) => ({ id: t.id, reason: t.dropReason ?? "dropped" })),
      candidates: traces,
      durationMs: Date.now() - t0,
      fallbackUsed: cov.fallbackUsed,
      provider: "wiki",
    };
    args.auditStore?.recordRetrieval(funnel);

    return { sections, probabilities: cov.probabilities, fallbackUsed: cov.fallbackUsed, funnel };
  }

  count(): { pages: number; sections: number } {
    const p = this.db.prepare("SELECT COUNT(*) AS cnt FROM wiki_pages").get() as { cnt: number };
    const s = this.db.prepare("SELECT COUNT(*) AS cnt FROM wiki_sections").get() as { cnt: number };
    return { pages: Number(p?.cnt ?? 0), sections: Number(s?.cnt ?? 0) };
  }
}

// -------------------- Git Markdown Wiki Vault (human_locked protected) --------------------

const DEFAULT_SUBDIRS = ["people", "projects", "systems", "topics", "playbooks"];

export class GitWikiVault {
  readonly rootDir: string;
  private readonly gitEnabled: boolean;

  constructor(opts: { rootDir: string; gitEnabled?: boolean }) {
    this.rootDir = path.resolve(opts.rootDir);
    this.gitEnabled = opts.gitEnabled ?? false;
    fs.mkdirSync(this.rootDir, { recursive: true });
    for (const sub of DEFAULT_SUBDIRS) fs.mkdirSync(path.join(this.rootDir, sub), { recursive: true });
  }

  resolveSlugPath(slug: string): string {
    const clean = slug.replace(/^\/+/, "").replace(/\.md$/i, "");
    if (clean.includes("..")) throw new Error(`Invalid wiki slug: ${slug}`);
    const target = path.resolve(this.rootDir, `${clean}.md`);
    if (!target.startsWith(this.rootDir + path.sep)) throw new Error(`Slug escapes vault: ${slug}`);
    return target;
  }

  readRaw(slug: string): string | null {
    const fp = this.resolveSlugPath(slug);
    return fs.existsSync(fp) ? fs.readFileSync(fp, "utf8") : null;
  }

  /** Updates the visibility ring in YAML frontmatter on disk and re-indexes page + sections. */
  setPageRing(args: {
    slug: string;
    ring: VisibilityRing;
    store?: WikiStore;
  }): { updated: boolean; filePath: string; ring: VisibilityRing } {
    assertValidRing(args.ring);
    const filePath = this.resolveSlugPath(args.slug);
    if (!fs.existsSync(filePath)) {
      return { updated: false, filePath, ring: args.ring };
    }
    const raw = fs.readFileSync(filePath, "utf8");
    const parsed = parseWikiMarkdown(args.slug, raw);
    const nextFm = { ...parsed.frontmatter, ring: args.ring };
    const nextMarkdown = `---\n${YAML.stringify(nextFm).trim()}\n---\n\n${parsed.body.trim()}\n`;
    fs.writeFileSync(filePath, nextMarkdown, "utf8");
    if (args.store) this.indexFile(args.slug, filePath, nextMarkdown, args.store);
    this.commitChanges(`wiki(ring): ${args.slug} -> ${args.ring}`);
    return { updated: true, filePath, ring: args.ring };
  }

  deletePage(slug: string, store?: WikiStore): { deleted: boolean; filePath: string } {
    const filePath = this.resolveSlugPath(slug);
    let fileDeleted = false;
    if (fs.existsSync(filePath)) {
      fs.unlinkSync(filePath);
      fileDeleted = true;
    }
    const dbDeleted = store ? store.deletePage(slug) : false;
    if (fileDeleted) this.commitChanges(`wiki(delete): ${slug}`);
    return { deleted: fileDeleted || dbDeleted, filePath };
  }

  /** AI-compiled write: never overwrites `human_locked: true` pages and preserves inline locked blocks. */
  writeCompiledPage(args: {
    slug: string;
    frontmatter: WikiFrontmatter;
    body: string;
    store?: WikiStore;
  }): { written: boolean; skipped: boolean; reason?: string; filePath: string } {
    const filePath = this.resolveSlugPath(args.slug);
    let preservedBlocks: string[] = [];

    if (fs.existsSync(filePath)) {
      const existingRaw = fs.readFileSync(filePath, "utf8");
      const existing = parseWikiMarkdown(args.slug, existingRaw);
      if (existing.frontmatter.human_locked === true) {
        return { written: false, skipped: true, reason: "page_human_locked", filePath };
      }
      preservedBlocks = existingRaw.match(HUMAN_LOCKED_BLOCK_RE) ?? [];
    }

    let finalBody = args.body.trim();
    const missing = preservedBlocks.filter((blk) => !finalBody.includes(blk));
    if (missing.length > 0) finalBody = `${finalBody}\n\n${missing.join("\n\n")}`;

    const markdown = `---\n${YAML.stringify(args.frontmatter).trim()}\n---\n\n${finalBody}\n`;
    fs.mkdirSync(path.dirname(filePath), { recursive: true });
    fs.writeFileSync(filePath, markdown, "utf8");
    if (args.store) this.indexFile(args.slug, filePath, markdown, args.store);
    return { written: true, skipped: false, filePath };
  }

  /** Manual edit from Owner / Console / Obsidian. */
  writeManualPage(args: {
    slug: string;
    markdown: string;
    store?: WikiStore;
  }): { filePath: string; parsed: ParsedWikiDocument } {
    const filePath = this.resolveSlugPath(args.slug);
    fs.mkdirSync(path.dirname(filePath), { recursive: true });
    fs.writeFileSync(filePath, args.markdown, "utf8");
    const parsed = args.store
      ? this.indexFile(args.slug, filePath, args.markdown, args.store)
      : parseWikiMarkdown(args.slug, args.markdown);
    return { filePath, parsed };
  }

  syncDiskToStore(store: WikiStore): { indexedPages: number; indexedSections: number } {
    let indexedPages = 0;
    let indexedSections = 0;
    const walk = (dir: string) => {
      if (!fs.existsSync(dir)) return;
      for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
        if (entry.name.startsWith(".")) continue;
        const full = path.join(dir, entry.name);
        if (entry.isDirectory()) walk(full);
        else if (entry.isFile() && entry.name.endsWith(".md")) {
          const slug = path.relative(this.rootDir, full).replace(/\\/g, "/").replace(/\.md$/i, "");
          const parsed = this.indexFile(slug, full, fs.readFileSync(full, "utf8"), store);
          indexedPages += 1;
          indexedSections += parsed.sections.length;
        }
      }
    };
    walk(this.rootDir);
    return { indexedPages, indexedSections };
  }

  commitChanges(message: string): { committed: boolean; reason?: string } {
    if (!this.gitEnabled) return { committed: false, reason: "git_disabled" };
    if (!fs.existsSync(path.join(this.rootDir, ".git"))) return { committed: false, reason: "not_a_git_repo" };
    try {
      const status = execFileSync("git", ["status", "--porcelain"], { cwd: this.rootDir, encoding: "utf8" }).trim();
      if (!status) return { committed: false, reason: "clean" };
      execFileSync("git", ["add", "-A"], { cwd: this.rootDir });
      execFileSync("git", ["commit", "-m", message], { cwd: this.rootDir });
      return { committed: true };
    } catch (err) {
      return { committed: false, reason: err instanceof Error ? err.message : String(err) };
    }
  }

  private indexFile(slug: string, filePath: string, raw: string, store: WikiStore): ParsedWikiDocument {
    const parsed = parseWikiMarkdown(slug, raw);
    const category =
      typeof parsed.frontmatter.category === "string"
        ? parsed.frontmatter.category
        : slug.includes("/")
          ? slug.split("/")[0]!
          : "topics";
    const title =
      typeof parsed.frontmatter.title === "string" && parsed.frontmatter.title.trim()
        ? parsed.frontmatter.title.trim()
        : path.basename(slug);
    const ring: VisibilityRing =
      typeof parsed.frontmatter.ring === "string" && isValidVisibilityRing(parsed.frontmatter.ring)
        ? parsed.frontmatter.ring
        : "owner_private";
    const summary =
      typeof parsed.frontmatter.summary === "string"
        ? parsed.frontmatter.summary
        : (parsed.sections[0]?.content.slice(0, 200) ?? "");

    store.upsertPage(
      {
        slug,
        title,
        category,
        ring,
        humanLocked: Boolean(parsed.frontmatter.human_locked),
        summary,
        filePath,
        contentHash: parsed.contentHash,
      },
      parsed.sections
    );
    return parsed;
  }
}

function rowToPage(r: Record<string, unknown>): WikiPage {
  return {
    slug: String(r.slug ?? ""),
    title: String(r.title ?? ""),
    category: String(r.category ?? "topics"),
    ring: String(r.ring ?? "owner_private") as VisibilityRing,
    humanLocked: Number(r.human_locked ?? 0) === 1,
    summary: String(r.summary ?? ""),
    filePath: r.file_path ? String(r.file_path) : undefined,
    contentHash: String(r.content_hash ?? ""),
    updatedAtMs: Number(r.updated_at_ms ?? 0),
  };
}

function rowToSection(r: Record<string, unknown>): WikiSection {
  return {
    id: String(r.id ?? ""),
    pageSlug: String(r.page_slug ?? ""),
    heading: String(r.heading ?? ""),
    level: Number(r.level ?? 2),
    sectionOrder: Number(r.section_order ?? 0),
    content: String(r.content ?? ""),
    ring: String(r.ring ?? "owner_private") as VisibilityRing,
    humanLocked: Number(r.human_locked ?? 0) === 1,
    tokenEstimate: Number(r.token_estimate ?? 0),
    updatedAtMs: Number(r.updated_at_ms ?? 0),
  };
}
