import type {
  ContextContribution,
  ContextProvider,
  ContextProviderRequest,
  RetrievalCandidateTrace,
  RetrievalFunnelRecord,
} from "../../kernel/types.js";
import type { InboxStore } from "./inbox-store.js";
import type { MemoryStore } from "./memory-store.js";
import type { AccessScope } from "./security.js";
import type { TaskStore } from "./task-store.js";
import { estimateTokens } from "./text-index.js";
import type { WikiStore } from "./wiki-store.js";

export interface HotContextCompilerOptions {
  wiki: WikiStore;
  memories: MemoryStore;
  tasks: TaskStore;
  inbox?: InboxStore;
  defaultMaxTokens?: number;
}

export interface HotContextBuildRequest {
  scope: AccessScope;
  chatId?: string;
  traceId?: string;
  sessionKey?: string;
  maxTokens?: number;
}

/**
 * Lightweight Mode A Context Compiler bridging the 4 clean blocks into Layer 1 `ContextProvider`.
 * Strictly read-only, SQL 4-Ring filtered, and token-budgeted (default <= 1200 tokens).
 */
export class CognitiveContextCompiler {
  private readonly defaultMaxTokens: number;

  constructor(private readonly opts: HotContextCompilerOptions) {
    this.defaultMaxTokens = opts.defaultMaxTokens ?? 1200;
  }

  compile(req: HotContextBuildRequest): {
    text: string;
    tokenEstimate: number;
    funnel: Omit<RetrievalFunnelRecord, "id">;
  } {
    const t0 = Date.now();
    const maxTokens = req.maxTokens ?? this.defaultMaxTokens;
    const traces: RetrievalCandidateTrace[] = [];
    const blocks: string[] = [];
    let usedTokens = 0;

    const tryPush = (block: string): boolean => {
      const cost = estimateTokens(block);
      if (usedTokens + cost > maxTokens) return false;
      blocks.push(block);
      usedTokens += cost;
      return true;
    };

    // 1. Active behavioral preferences / rules
    const prefs = this.opts.memories.list({ kind: "preference", status: "active", limit: 6 }, req.scope);
    if (prefs.length > 0) {
      const added = tryPush(
        ["### Active Preferences & Rules", ...prefs.map((p) => `- ${p.content}`)].join("\n")
      );
      for (const p of prefs) {
        traces.push({
          id: p.id,
          kind: "memory:preference",
          title: p.content.slice(0, 100),
          scope: p.ring,
          selected: added,
          dropReason: added ? undefined : "token_budget_exceeded",
        });
      }
    }

    // 2. Open work tasks relevant to this chat (or Owner DM)
    const activeStatuses = ["open", "in_progress", "waiting_external", "waiting_inbox"] as const;
    const tasks = req.chatId
      ? this.opts.tasks.list({ status: [...activeStatuses], chatId: req.chatId, limit: 6 }, req.scope)
      : req.scope.isOwnerPrivateContext
        ? this.opts.tasks.list({ status: [...activeStatuses], limit: 6 }, req.scope)
        : [];
    if (tasks.length > 0) {
      const added = tryPush(
        [
          "### Open Work Tasks",
          ...tasks.map((t) => `- [${t.priority.toUpperCase()}/${t.status}/${t.executor}] ${t.title}`),
        ].join("\n")
      );
      for (const t of tasks) {
        traces.push({
          id: t.id,
          kind: "task",
          title: t.title,
          scope: t.ring,
          selected: added,
          dropReason: added ? undefined : "token_budget_exceeded",
        });
      }
    }

    // 3. L0 Wiki radar (titles + short summaries only)
    const pages = this.opts.wiki.listPages(req.scope, 6);
    if (pages.length > 0) {
      const added = tryPush(
        [
          "### Knowledge Wiki Index (L0 — read specific sections on demand)",
          ...pages.map((p) => `- \`${p.slug}\` (${p.title})${p.summary ? `: ${p.summary.slice(0, 90)}` : ""}`),
        ].join("\n")
      );
      for (const p of pages) {
        traces.push({
          id: p.slug,
          kind: "wiki_page",
          title: p.title,
          scope: p.ring,
          selected: added,
          dropReason: added ? undefined : "token_budget_exceeded",
        });
      }
    }

    // 4. Owner-only pending inbox summary count (never exposes private inbox items to non-owners)
    if (req.scope.isOwnerPrivateContext && this.opts.inbox) {
      const pending = this.opts.inbox.list({ status: "pending", limit: 5 }, req.scope);
      if (pending.length > 0) {
        tryPush(
          [
            `### Pending Human Inbox (${pending.length})`,
            ...pending.map((i) => `- [${i.kind}] ${i.title}`),
          ].join("\n")
        );
      }
    }

    const funnel: Omit<RetrievalFunnelRecord, "id"> = {
      traceId: req.traceId,
      sessionKey: req.sessionKey,
      tsMs: Date.now(),
      mode: "hot_context",
      query: "",
      allowedScopes: req.scope.allowedRings,
      candidateCount: traces.length,
      selectedIds: traces.filter((t) => t.selected).map((t) => t.id),
      droppedIds: traces.filter((t) => !t.selected).map((t) => ({ id: t.id, reason: t.dropReason ?? "dropped" })),
      candidates: traces,
      durationMs: Date.now() - t0,
      fallbackUsed: false,
      provider: "cognitive-context",
      metadata: { tokenEstimate: usedTokens, maxTokens },
    };

    return { text: blocks.join("\n\n"), tokenEstimate: usedTokens, funnel };
  }

  asContextProvider(
    resolveScope: (req: ContextProviderRequest) => { scope: AccessScope; chatId?: string } | null
  ): ContextProvider {
    return {
      name: "cognitive-context",
      buildContext: (req): ContextContribution | null => {
        const resolved = resolveScope(req);
        if (!resolved) return null;
        const out = this.compile({
          scope: resolved.scope,
          chatId: resolved.chatId,
          traceId: req.traceId,
          sessionKey: req.session.sessionKey,
        });
        return {
          provider: "cognitive-context",
          text: out.text || undefined,
          metadata: { tokenEstimate: out.tokenEstimate },
          retrievalFunnel: out.funnel,
        };
      },
    };
  }
}
