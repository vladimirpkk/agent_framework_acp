import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import YAML from "yaml";
import type { CognitiveStore } from "./store.js";
import { estimateTokens } from "./text-index.js";
import { isValidVisibilityRing, type VisibilityRing, type WikiSectionRecord } from "./types.js";

export interface WikiFrontmatter {
  title?: string;
  category?: string;
  entity_id?: string;
  ring?: VisibilityRing;
  human_locked?: boolean;
  summary?: string;
  [key: string]: unknown;
}

export interface ParsedWikiDocument {
  slug: string;
  frontmatter: WikiFrontmatter;
  body: string;
  sections: Array<Omit<WikiSectionRecord, "updatedAtMs">>;
  contentHash: string;
}

const HUMAN_LOCKED_BLOCK_RE =
  /<!--\s*human_locked:start\s*-->[\s\S]*?<!--\s*human_locked:end\s*-->/g;

/**
 * Parses YAML frontmatter + Markdown H2/H3 sections from a Wiki page.
 */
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
      // Keep default empty frontmatter on malformed YAML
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

  return {
    slug,
    frontmatter,
    body,
    sections,
    contentHash,
  };
}

/**
 * Splits a Markdown document into H2/H3 sections for L1/L2 progressive disclosure.
 */
export function chunkMarkdownSections(
  pageSlug: string,
  body: string,
  defaultRing: VisibilityRing,
  pageLocked: boolean
): Array<Omit<WikiSectionRecord, "updatedAtMs">> {
  const lines = body.split(/\r?\n/);
  const chunks: Array<{ heading: string; level: number; lines: string[] }> = [];
  let current = { heading: "Overview", level: 1, lines: [] as string[] };

  for (const line of lines) {
    const headingMatch = line.match(/^(#{1,3})\s+(.+?)\s*$/);
    if (headingMatch && headingMatch[1]!.length >= 2) {
      if (current.lines.some((l) => l.trim().length > 0)) {
        chunks.push(current);
      }
      current = {
        heading: headingMatch[2]!.trim(),
        level: headingMatch[1]!.length,
        lines: [],
      };
    } else {
      current.lines.push(line);
    }
  }
  if (current.lines.some((l) => l.trim().length > 0)) {
    chunks.push(current);
  }

  return chunks.map((ch, idx) => {
    const content = ch.lines.join("\n").trim();
    const secLocked = pageLocked || /<!--\s*human_locked:start\s*-->/.test(content);
    // Optional per-section ring override via HTML comment: <!-- ring:owner_private -->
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

export interface GitWikiVaultOptions {
  rootDir: string;
  /** If true, commits vault updates to Git automatically when rootDir is a Git repo. */
  gitEnabled?: boolean;
}

const DEFAULT_SUBDIRS = ["people", "projects", "groups", "topics", "playbooks"];

/**
 * Git-backed, Obsidian-compatible Markdown Wiki Vault with strict `human_locked` protection.
 */
export class GitWikiVault {
  readonly rootDir: string;
  private readonly gitEnabled: boolean;

  constructor(opts: GitWikiVaultOptions) {
    this.rootDir = path.resolve(opts.rootDir);
    this.gitEnabled = opts.gitEnabled ?? false;
    this.ensureLayout();
  }

  ensureLayout(): void {
    fs.mkdirSync(this.rootDir, { recursive: true });
    for (const sub of DEFAULT_SUBDIRS) {
      fs.mkdirSync(path.join(this.rootDir, sub), { recursive: true });
    }
  }

  resolveSlugPath(slug: string): string {
    const clean = slug.replace(/^\/+/, "").replace(/\.md$/i, "");
    if (clean.includes("..")) {
      throw new Error(`Invalid wiki slug (path traversal rejected): ${slug}`);
    }
    const target = path.resolve(this.rootDir, `${clean}.md`);
    if (!target.startsWith(this.rootDir + path.sep)) {
      throw new Error(`Invalid wiki slug outside vault root: ${slug}`);
    }
    return target;
  }

  readRaw(slug: string): string | null {
    const filePath = this.resolveSlugPath(slug);
    if (!fs.existsSync(filePath)) return null;
    return fs.readFileSync(filePath, "utf8");
  }

  /**
   * Writes an AI-compiled wiki page while strictly respecting `human_locked` protections:
   * - If existing frontmatter has `human_locked: true`, refuses to overwrite (`skipped: true`).
   * - If existing file has `<!-- human_locked:start --> ... <!-- human_locked:end -->` blocks,
   *   preserves them verbatim at the bottom of the compiled page.
   */
  writeCompiledPage(args: {
    slug: string;
    frontmatter: WikiFrontmatter;
    body: string;
    store?: CognitiveStore;
  }): { written: boolean; skipped: boolean; reason?: string; filePath: string } {
    const filePath = this.resolveSlugPath(args.slug);
    let preservedBlocks: string[] = [];

    if (fs.existsSync(filePath)) {
      const existingRaw = fs.readFileSync(filePath, "utf8");
      const existingParsed = parseWikiMarkdown(args.slug, existingRaw);
      if (existingParsed.frontmatter.human_locked === true) {
        return { written: false, skipped: true, reason: "page_human_locked", filePath };
      }
      preservedBlocks = existingRaw.match(HUMAN_LOCKED_BLOCK_RE) ?? [];
    }

    let finalBody = args.body.trim();
    if (preservedBlocks.length > 0) {
      const missingBlocks = preservedBlocks.filter((blk) => !finalBody.includes(blk));
      if (missingBlocks.length > 0) {
        finalBody = `${finalBody}\n\n${missingBlocks.join("\n\n")}`;
      }
    }

    const yamlText = YAML.stringify(args.frontmatter).trim();
    const markdown = `---\n${yamlText}\n---\n\n${finalBody}\n`;

    fs.mkdirSync(path.dirname(filePath), { recursive: true });
    fs.writeFileSync(filePath, markdown, "utf8");

    if (args.store) {
      this.indexFileToStore(args.slug, filePath, markdown, args.store);
    }
    return { written: true, skipped: false, filePath };
  }

  /**
   * Writes a manual edit from Owner / Web Console / Obsidian, bypassing `human_locked`
   * (since it IS a human edit) and immediately re-indexing into SQLite + FTS5.
   */
  writeManualPage(args: {
    slug: string;
    markdown: string;
    store?: CognitiveStore;
  }): { filePath: string; parsed: ParsedWikiDocument } {
    const filePath = this.resolveSlugPath(args.slug);
    fs.mkdirSync(path.dirname(filePath), { recursive: true });
    fs.writeFileSync(filePath, args.markdown, "utf8");
    const parsed = parseWikiMarkdown(args.slug, args.markdown);
    if (args.store) {
      this.indexFileToStore(args.slug, filePath, args.markdown, args.store);
    }
    return { filePath, parsed };
  }

  /**
   * Scans all Markdown files in the vault and synchronizes them into `CognitiveStore`.
   */
  syncDiskToStore(store: CognitiveStore): { indexedPages: number; indexedSections: number } {
    let indexedPages = 0;
    let indexedSections = 0;

    const walk = (dir: string) => {
      if (!fs.existsSync(dir)) return;
      for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
        if (entry.name.startsWith(".")) continue;
        const full = path.join(dir, entry.name);
        if (entry.isDirectory()) {
          walk(full);
        } else if (entry.isFile() && entry.name.endsWith(".md")) {
          const rel = path.relative(this.rootDir, full).replace(/\\/g, "/").replace(/\.md$/i, "");
          const raw = fs.readFileSync(full, "utf8");
          const parsed = this.indexFileToStore(rel, full, raw, store);
          indexedPages += 1;
          indexedSections += parsed.sections.length;
        }
      }
    };

    walk(this.rootDir);
    return { indexedPages, indexedSections };
  }

  /**
   * Commits vault changes if `gitEnabled` is true and the vault is inside a Git working tree.
   */
  commitChanges(message: string): { committed: boolean; reason?: string } {
    if (!this.gitEnabled) return { committed: false, reason: "git_disabled" };
    if (!fs.existsSync(path.join(this.rootDir, ".git"))) {
      return { committed: false, reason: "not_a_git_repo" };
    }
    try {
      const status = execFileSync("git", ["status", "--porcelain"], {
        cwd: this.rootDir,
        encoding: "utf8",
      }).trim();
      if (!status) return { committed: false, reason: "clean" };
      execFileSync("git", ["add", "-A"], { cwd: this.rootDir });
      execFileSync("git", ["commit", "-m", message], { cwd: this.rootDir });
      return { committed: true };
    } catch (err) {
      return { committed: false, reason: err instanceof Error ? err.message : String(err) };
    }
  }

  private indexFileToStore(
    slug: string,
    filePath: string,
    raw: string,
    store: CognitiveStore
  ): ParsedWikiDocument {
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

    store.upsertWikiPageAndSections(
      {
        slug,
        title,
        category,
        entityId: typeof parsed.frontmatter.entity_id === "string" ? parsed.frontmatter.entity_id : undefined,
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
