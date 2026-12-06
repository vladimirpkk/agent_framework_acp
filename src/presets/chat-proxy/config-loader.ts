import fs from "node:fs";
import YAML from "yaml";
import { z } from "zod";
import type { AcpWorkerConfig } from "../../kernel/types.js";
import {
  PolicyEngine,
  validatePolicyConfig,
  type PolicyConfig,
  type RoutingRule,
} from "./policy-engine.js";

const OutputPortSchema = z.enum([
  "direct_reply",
  "submit_draft",
  "whisper_owner",
  "record_state",
  "silent",
]);

const MemoryScopeSchema = z.enum(["personal", "shared"]);
const BrowserPolicySchema = z.enum(["none", "readonly", "full"]);
const ExecutionModeSchema = z.enum(["interactive", "observation", "scheduled"]);

const TriggerSchema = z
  .string()
  .refine(
    (v) =>
      v === "mention" ||
      v === "mention_only" ||
      v === "unmentioned" ||
      v === "mention_free" ||
      v === "any" ||
      (v.startsWith("command:/") && v.length > "command:/".length),
    "trigger must be mention | mention_only | unmentioned | mention_free | any | command:/<name>"
  );

const ModeDefaultSchema = z.object({
  agent: z.string().min(1),
  candidateAgents: z.array(z.string().min(1)).optional(),
  fallbackAgent: z.string().min(1).optional(),
  stickyRouting: z.boolean().optional(),
  delegateTargets: z.array(z.string().min(1)).optional(),
  model: z.string().optional(),
  agentMode: z.string().optional(),
  systemPrompt: z.string().optional(),
  profile: z.string().min(1),
  stealth: z.boolean(),
  requireReply: z.boolean().optional(),
  ports: z.array(OutputPortSchema).min(1),
  memoryScopes: z.array(MemoryScopeSchema).optional(),
  browser: BrowserPolicySchema.optional(),
  replyDelayMs: z.number().int().min(0).optional(),
});

const RoutingRuleSchema = z.object({
  name: z.string().min(1),
  who: z.array(z.string().min(1)).min(1),
  where: z.array(z.string().min(1)).min(1),
  trigger: TriggerSchema,
  requireMention: z.boolean().optional(),
  mode: z.union([ExecutionModeSchema, z.literal("ignore"), z.literal("deny")]),
  agent: z.string().optional(),
  candidateAgents: z.array(z.string().min(1)).optional(),
  fallbackAgent: z.string().min(1).optional(),
  stickyRouting: z.boolean().optional(),
  delegateTargets: z.array(z.string().min(1)).optional(),
  model: z.string().optional(),
  agentMode: z.string().optional(),
  systemPrompt: z.string().optional(),
  profile: z.string().optional(),
  stealth: z.boolean().optional(),
  requireReply: z.boolean().optional(),
  ports: z.array(OutputPortSchema).optional(),
  memoryScopes: z.array(MemoryScopeSchema).optional(),
  browser: BrowserPolicySchema.optional(),
  activateTopicOnly: z.boolean().optional(),
  replyDelayMs: z.number().int().min(0).optional(),
});

const PolicyConfigSchema = z.object({
  ownerIds: z.array(z.string().min(1)).min(1),
  principals: z.record(z.array(z.string().min(1))).optional(),
  scopes: z.record(z.array(z.string().min(1))).optional(),
  modeDefaults: z
    .object({
      interactive: ModeDefaultSchema.optional(),
      observation: ModeDefaultSchema.optional(),
      scheduled: ModeDefaultSchema.optional(),
    })
    .default({}),
  rules: z.array(RoutingRuleSchema),
  passiveRules: z.array(RoutingRuleSchema).optional(),
  defaultParticipation: z.literal("ignore").optional(),
  replySignature: z.string().optional(),
});

const WorkerConfigSchema = z.object({
  id: z.string().min(1),
  description: z.string().optional(),
  command: z.string().min(1),
  args: z.array(z.string()).optional(),
  cwd: z.string().optional(),
  env: z.record(z.string()).optional(),
  mcpTransport: z.enum(["auto", "stdio-shim", "http"]).optional(),
  defaultMode: z.string().optional(),
  defaultModel: z.string().optional(),
  systemPrompt: z.string().optional(),
  cancelGraceMs: z.number().int().positive().optional(),
});

const WorkersFileSchema = z.object({
  workers: z.array(WorkerConfigSchema).min(1),
});

/**
 * Parses and strictly validates a YAML `PolicyConfig` string (schema + hard security invariants).
 */
export function parsePolicyYaml(yamlText: string): PolicyConfig {
  const raw = YAML.parse(yamlText);
  const parsed = PolicyConfigSchema.parse(raw);
  const config: PolicyConfig = {
    ownerIds: parsed.ownerIds,
    principals: parsed.principals,
    scopes: parsed.scopes,
    modeDefaults: parsed.modeDefaults,
    rules: parsed.rules as RoutingRule[],
    passiveRules: parsed.passiveRules as RoutingRule[] | undefined,
    defaultParticipation: parsed.defaultParticipation ?? "ignore",
    replySignature: parsed.replySignature,
  };
  validatePolicyConfig(config);
  return config;
}

export function loadPolicyFile(filePath: string): PolicyConfig {
  const text = fs.readFileSync(filePath, "utf8");
  return parsePolicyYaml(text);
}

/**
 * Parses and validates a YAML `workers` config file (expands `${ENV_VAR}` references in `env` values).
 */
export function parseWorkersYaml(
  yamlText: string,
  envLookup: Record<string, string | undefined> = process.env
): AcpWorkerConfig[] {
  const raw = YAML.parse(yamlText);
  const parsed = WorkersFileSchema.parse(raw);
  return parsed.workers.map((w) => ({
    ...w,
    env: w.env ? expandEnvMap(w.env, envLookup) : undefined,
  }));
}

export function loadWorkersFile(
  filePath: string,
  envLookup: Record<string, string | undefined> = process.env
): AcpWorkerConfig[] {
  const text = fs.readFileSync(filePath, "utf8");
  return parseWorkersYaml(text, envLookup);
}

/**
 * Safe hot-reloader for `policy.yaml`:
 * Validates every reload against Zod + hard security invariants BEFORE swapping `PolicyEngine`.
 * Invalid edits NEVER break the running engine (atomic rollback keeps the previous valid revision).
 */
export class PolicyHotReloader {
  private watcher?: fs.FSWatcher;
  private debounceTimer?: ReturnType<typeof setTimeout>;

  constructor(
    private readonly filePath: string,
    private readonly engine: PolicyEngine,
    private readonly callbacks?: {
      onReloaded?: (revision: string) => void;
      onError?: (error: Error) => void;
    }
  ) {}

  reloadNow(): { ok: true; revision: string } | { ok: false; error: string } {
    try {
      const next = loadPolicyFile(this.filePath);
      const revision = this.engine.updateConfig(next);
      this.callbacks?.onReloaded?.(revision);
      return { ok: true, revision };
    } catch (err) {
      const error = err instanceof Error ? err : new Error(String(err));
      this.callbacks?.onError?.(error);
      return { ok: false, error: error.message };
    }
  }

  startWatching(debounceMs = 200): void {
    if (this.watcher) return;
    this.watcher = fs.watch(this.filePath, () => {
      if (this.debounceTimer) clearTimeout(this.debounceTimer);
      this.debounceTimer = setTimeout(() => {
        this.reloadNow();
      }, debounceMs);
      this.debounceTimer.unref();
    });
  }

  stop(): void {
    if (this.debounceTimer) {
      clearTimeout(this.debounceTimer);
      this.debounceTimer = undefined;
    }
    this.watcher?.close();
    this.watcher = undefined;
  }
}

function expandEnvMap(
  map: Record<string, string>,
  lookup: Record<string, string | undefined>
): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(map)) {
    out[k] = v.replace(/\$\{([A-Z0-9_]+)\}/gi, (_, name: string) => lookup[name] ?? "");
  }
  return out;
}
