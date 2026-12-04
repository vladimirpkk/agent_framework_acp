/**
 * Bilingual (CJK + ASCII/Identifier) FTS5 tokenizer & query builder.
 *
 * SQLite's built-in `unicode61` tokenizer treats contiguous Chinese characters as a
 * single token unless segmented. Emitting overlapping CJK 2-grams alongside preserved
 * ASCII/code identifiers gives accurate, dependency-free Chinese + English BM25 search.
 */

const CJK_RUN_RE = /[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]+/g;
const ASCII_TOKEN_RE = /[a-zA-Z0-9][a-zA-Z0-9._:/+-]*/g;

const CJK_STOPWORDS = new Set([
  "的", "了", "在", "是", "我", "有", "和", "就", "不", "人", "都", "一", "一个",
  "上", "也", "很", "到", "说", "要", "去", "你", "会", "着", "没有", "看", "好",
  "自己", "这", "那", "吗", "呢", "啊", "吧", "请问", "帮我", "一下", "什么", "怎么",
]);

const ASCII_STOPWORDS = new Set([
  "the", "and", "for", "with", "that", "this", "from", "are", "was", "were",
  "have", "has", "had", "not", "but", "can", "will", "about", "what", "how",
]);

/**
 * Transforms raw bilingual text into space-delimited tokens suitable for SQLite FTS5 indexing.
 */
export function tokenizeForFts(text: string): string {
  if (!text || !text.trim()) return "";
  const tokens: string[] = [];

  // 1. Preserve ASCII identifiers, codes, versions, URLs, snake_case, kebab-case
  const asciiMatches = text.match(ASCII_TOKEN_RE) ?? [];
  for (const raw of asciiMatches) {
    const lower = raw.toLowerCase();
    tokens.push(lower);
    // Also index sub-parts split on punctuation so "oec.sea_operation" matches "sea" / "operation"
    const subParts = lower.split(/[._:/+-]+/).filter((p) => p.length >= 2);
    if (subParts.length > 1) {
      for (const part of subParts) {
        tokens.push(part);
      }
    }
  }

  // 2. CJK bigrams + short full runs
  const cjkRuns = text.match(CJK_RUN_RE) ?? [];
  for (const run of cjkRuns) {
    if (run.length === 1) {
      tokens.push(run);
      continue;
    }
    if (run.length <= 4) {
      tokens.push(run);
    }
    for (let i = 0; i < run.length - 1; i++) {
      tokens.push(run.slice(i, i + 2));
    }
  }

  return tokens.join(" ");
}

/**
 * Converts a free-form user query into a safe FTS5 MATCH string using `OR` across
 * deduplicated meaningful terms (never throws SQLite FTS syntax errors).
 */
export function buildFtsMatchQuery(query: string, maxTerms = 24): string | null {
  if (!query || !query.trim()) return null;

  const seen = new Set<string>();
  const terms: string[] = [];

  const pushTerm = (term: string) => {
    const cleaned = term.replace(/["*^:()[\]{}\\~]/g, "").trim();
    if (!cleaned || seen.has(cleaned)) return;
    seen.add(cleaned);
    terms.push(`"${cleaned}"`);
  };

  // ASCII terms
  const asciiMatches = query.match(ASCII_TOKEN_RE) ?? [];
  for (const raw of asciiMatches) {
    const lower = raw.toLowerCase();
    if (lower.length < 2 || ASCII_STOPWORDS.has(lower)) continue;
    pushTerm(lower);
    const subParts = lower.split(/[._:/+-]+/).filter((p) => p.length >= 2 && !ASCII_STOPWORDS.has(p));
    if (subParts.length > 1) {
      for (const p of subParts) pushTerm(p);
    }
  }

  // CJK terms (bigrams + short full tokens)
  const cjkRuns = query.match(CJK_RUN_RE) ?? [];
  for (const run of cjkRuns) {
    if (run.length === 1) {
      if (!CJK_STOPWORDS.has(run)) pushTerm(run);
      continue;
    }
    if (run.length <= 4 && !CJK_STOPWORDS.has(run)) {
      pushTerm(run);
    }
    for (let i = 0; i < run.length - 1; i++) {
      const bg = run.slice(i, i + 2);
      if (!CJK_STOPWORDS.has(bg)) pushTerm(bg);
    }
  }

  if (terms.length === 0) {
    // Fallback: emit raw non-empty tokens without stopword filtering
    const fallback = tokenizeForFts(query)
      .split(/\s+/)
      .filter(Boolean)
      .slice(0, 8);
    for (const f of fallback) pushTerm(f);
  }

  if (terms.length === 0) return null;
  return terms.slice(0, maxTerms).join(" OR ");
}

/**
 * Normalizes entity names / aliases for case-insensitive lookup.
 */
export function normalizeAlias(alias: string): string {
  return alias.trim().toLowerCase().replace(/\s+/g, " ");
}

/**
 * Conservative cross-lingual token count estimate (fast, dependency-free).
 */
export function estimateTokens(text: string): number {
  if (!text) return 0;
  const cjkChars = (text.match(/[\u3400-\u9fff]/g) ?? []).length;
  const nonCjk = text.replace(/[\u3400-\u9fff]/g, " ").trim();
  const asciiWords = nonCjk ? nonCjk.split(/\s+/).length : 0;
  return Math.ceil(cjkChars * 1.15 + asciiWords * 1.35);
}
