/**
 * Bilingual (CJK 2-gram + ASCII/identifier) SQLite FTS5 tokenizer & safe query builder.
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

export function tokenizeForFts(text: string): string {
  if (!text || !text.trim()) return "";
  const tokens: string[] = [];

  for (const raw of text.match(ASCII_TOKEN_RE) ?? []) {
    const lower = raw.toLowerCase();
    tokens.push(lower);
    const subParts = lower.split(/[._:/+-]+/).filter((p) => p.length >= 2);
    if (subParts.length > 1) tokens.push(...subParts);
  }

  for (const run of text.match(CJK_RUN_RE) ?? []) {
    if (run.length === 1) {
      tokens.push(run);
      continue;
    }
    if (run.length <= 4) tokens.push(run);
    for (let i = 0; i < run.length - 1; i++) {
      tokens.push(run.slice(i, i + 2));
    }
  }

  return tokens.join(" ");
}

export function buildFtsMatchQuery(query: string, maxTerms = 24): string | null {
  if (!query || !query.trim()) return null;
  const seen = new Set<string>();
  const terms: string[] = [];

  const push = (term: string) => {
    const cleaned = term.replace(/["*^:()[\]{}\\~]/g, "").trim();
    if (!cleaned || seen.has(cleaned)) return;
    seen.add(cleaned);
    terms.push(`"${cleaned}"`);
  };

  for (const raw of query.match(ASCII_TOKEN_RE) ?? []) {
    const lower = raw.toLowerCase();
    if (lower.length < 2 || ASCII_STOPWORDS.has(lower)) continue;
    push(lower);
    const subParts = lower.split(/[._:/+-]+/).filter((p) => p.length >= 2 && !ASCII_STOPWORDS.has(p));
    if (subParts.length > 1) subParts.forEach(push);
  }

  for (const run of query.match(CJK_RUN_RE) ?? []) {
    if (run.length === 1) {
      if (!CJK_STOPWORDS.has(run)) push(run);
      continue;
    }
    if (run.length <= 4 && !CJK_STOPWORDS.has(run)) push(run);
    for (let i = 0; i < run.length - 1; i++) {
      const bg = run.slice(i, i + 2);
      if (!CJK_STOPWORDS.has(bg)) push(bg);
    }
  }

  if (terms.length === 0) {
    tokenizeForFts(query).split(/\s+/).filter(Boolean).slice(0, 8).forEach(push);
  }
  return terms.length > 0 ? terms.slice(0, maxTerms).join(" OR ") : null;
}

export function estimateTokens(text: string): number {
  if (!text) return 0;
  const cjk = (text.match(/[\u3400-\u9fff]/g) ?? []).length;
  const ascii = text.replace(/[\u3400-\u9fff]/g, " ").trim();
  const words = ascii ? ascii.split(/\s+/).length : 0;
  return Math.ceil(cjk * 1.15 + words * 1.35);
}
