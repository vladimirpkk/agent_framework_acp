import { computeConfigRevision } from "../../kernel/types.js";
import type {
  BrowserPolicy,
  ChatLane,
  ExecutionMode,
  InboundMessageEvent,
  MemoryScope,
  OutputPort,
  PersonalPrincipal,
  TriggerKind,
  TurnGrant,
} from "./types.js";

export type RuleTrigger =
  | `command:${string}`
  | "mention"
  | "mention_only"
  | "unmentioned"
  | "mention_free"
  | "any";

export interface ModeDefaultSpec {
  agent: string;
  candidateAgents?: string[];
  fallbackAgent?: string;
  stickyRouting?: boolean;
  delegateTargets?: string[];
  model?: string;
  agentMode?: string;
  systemPrompt?: string;
  profile: string;
  stealth: boolean;
  requireReply?: boolean;
  ports: OutputPort[];
  memoryScopes?: MemoryScope[];
  browser?: BrowserPolicy;
  /** Optional owner-absent delay in ms before auto-replying (0 or omitted => immediate). */
  replyDelayMs?: number;
}

export interface RoutingRule {
  name: string;
  who: string[];
  where: string[];
  trigger: RuleTrigger;
  requireMention?: boolean;
  mode: ExecutionMode | "ignore" | "deny";
  agent?: string;
  candidateAgents?: string[];
  fallbackAgent?: string;
  stickyRouting?: boolean;
  delegateTargets?: string[];
  model?: string;
  agentMode?: string;
  systemPrompt?: string;
  profile?: string;
  stealth?: boolean;
  requireReply?: boolean;
  ports?: OutputPort[];
  memoryScopes?: MemoryScope[];
  browser?: BrowserPolicy;
  activateTopicOnly?: boolean;
  /** Optional owner-absent delay in ms before auto-replying (0 or omitted => immediate). */
  replyDelayMs?: number;
}

export interface PolicyConfig {
  ownerIds: string[];
  principals?: Record<string, string[]>;
  scopes?: Record<string, string[]>;
  modeDefaults: Partial<Record<ExecutionMode, ModeDefaultSpec>>;
  rules: RoutingRule[];
  /**
   * Optional orthogonal side-channel rules (always stealth observation, NEVER direct_reply).
   * Evaluated independently of primary `rules`, enabling e.g. todo capture on ignore DMs
   * or @me mentions in both ignore and interactive groups.
   */
  passiveRules?: RoutingRule[];
  defaultParticipation?: "ignore";
  /**
   * Optional signature automatically appended to every outbound agent reply
   * (e.g. `"[from KK]"`), idempotently avoiding duplication if already present.
   */
  replySignature?: string;
}

export interface PolicyEvalContext {
  topicPresence: boolean;
}

export interface PolicyEvaluationResult {
  principal: PersonalPrincipal;
  grant: TurnGrant;
  matchedRuleIndex: number;
  passiveGrants: TurnGrant[];
}

const DEFAULT_MODE_FALLBACKS: Record<ExecutionMode, ModeDefaultSpec> = {
  interactive: {
    agent: "codex",
    profile: "collab_ro",
    stealth: false,
    requireReply: true,
    ports: ["direct_reply"],
    memoryScopes: ["shared"],
    browser: "none",
  },
  observation: {
    agent: "codex",
    profile: "observer_ro",
    stealth: true,
    requireReply: false,
    ports: ["submit_draft", "whisper_owner", "record_state", "silent"],
    memoryScopes: ["shared"],
    browser: "none",
  },
  scheduled: {
    agent: "codex",
    profile: "owner_ro",
    stealth: true,
    requireReply: false,
    ports: ["whisper_owner", "record_state"],
    memoryScopes: ["shared"],
    browser: "none",
  },
};

export class PolicyValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "PolicyValidationError";
  }
}

export function validatePolicyConfig(config: PolicyConfig): void {
  if (!Array.isArray(config.ownerIds) || config.ownerIds.length === 0) {
    throw new PolicyValidationError("policy.ownerIds must contain at least one owner actor ID");
  }
  if (!Array.isArray(config.rules)) {
    throw new PolicyValidationError("policy.rules must be an array");
  }

  for (let i = 0; i < config.rules.length; i++) {
    validateSingleRule(config.rules[i]!, `Rule[${i}]`, false);
  }

  if (config.passiveRules !== undefined) {
    if (!Array.isArray(config.passiveRules)) {
      throw new PolicyValidationError("policy.passiveRules must be an array");
    }
    for (let i = 0; i < config.passiveRules.length; i++) {
      validateSingleRule(config.passiveRules[i]!, `PassiveRule[${i}]`, true);
    }
  }
}

function validateSingleRule(r: RoutingRule, label: string, isPassive: boolean): void {
  if (!r.name || !Array.isArray(r.who) || r.who.length === 0 || !Array.isArray(r.where) || r.where.length === 0) {
    throw new PolicyValidationError(`${label} must define non-empty name, who[], and where[]`);
  }
  const isOwnerOnlyWho = r.who.length === 1 && r.who[0] === "owner";
  if (r.profile === "owner" && !isOwnerOnlyWho) {
    throw new PolicyValidationError(
      `Security violation in rule "${r.name}": profile="owner" can only be granted to who=["owner"]`
    );
  }
  if (r.browser === "full" && !isOwnerOnlyWho) {
    throw new PolicyValidationError(
      `Security violation in rule "${r.name}": browser="full" can only be granted to who=["owner"]`
    );
  }
  if (r.memoryScopes?.includes("personal") && !isOwnerOnlyWho) {
    throw new PolicyValidationError(
      `Security violation in rule "${r.name}": personal memoryScope can only be granted to who=["owner"]`
    );
  }
  if (r.agent === "auto" && (!Array.isArray(r.candidateAgents) || r.candidateAgents.length === 0)) {
    throw new PolicyValidationError(
      `Invalid rule "${r.name}": agent="auto" requires a non-empty candidateAgents[] allowlist`
    );
  }
  if (isPassive) {
    if (r.mode !== "observation") {
      throw new PolicyValidationError(
        `Security violation in passive rule "${r.name}": passive rules MUST use mode="observation"`
      );
    }
    if (r.ports?.includes("direct_reply")) {
      throw new PolicyValidationError(
        `Security violation in passive rule "${r.name}": passive rules MUST NOT grant direct_reply`
      );
    }
  }
}

export class PolicyEngine {
  private config: PolicyConfig;
  private revision: string;

  constructor(config: PolicyConfig) {
    validatePolicyConfig(config);
    this.config = structuredClone(config);
    this.revision = computeConfigRevision(this.config);
  }

  getPolicyRevision(): string {
    return this.revision;
  }

  getConfig(): PolicyConfig {
    return structuredClone(this.config);
  }

  updateConfig(nextConfig: PolicyConfig): string {
    validatePolicyConfig(nextConfig);
    this.config = structuredClone(nextConfig);
    this.revision = computeConfigRevision(this.config);
    return this.revision;
  }

  isOwner(actorId: string): boolean {
    return this.config.ownerIds.includes(actorId);
  }

  /**
   * Returns `true` if the sender is authorized to invoke built-in session control
   * commands (`/stop`, `/clear`) in the current chat:
   * - `owner` is always allowed in any chat (including stealth observation chats).
   * - Non-owners are allowed if they match an `interactive` rule for `(who, where)`
   *   and are not blocked by an earlier `deny`/`ignore` rule.
   * - Non-owners in `observation` (stealth) or unconfigured chats are never allowed.
   */
  canUseControlCommands(event: InboundMessageEvent): boolean {
    if (this.isOwner(event.sender.id)) return true;
    const isSelfChat = Boolean(event.conversation.isSelfChat);
    const principal: PersonalPrincipal = {
      accountId: event.accountId,
      actorId: event.sender.id,
      actorName: event.sender.name,
      isOwner: false,
      isSelfChat,
      isExternalActor: event.sender.isExternal,
      isExternalChat: event.conversation.isExternal,
      chatType: isSelfChat ? "self" : event.message.chatType,
      trigger: "command",
    };

    for (const rule of this.config.rules) {
      if (!this.matchesWho(rule.who, principal)) continue;
      if (!this.matchesWhere(rule.where, event, isSelfChat)) continue;
      if ((rule.mode === "deny" || rule.mode === "ignore") && !rule.trigger.startsWith("command:")) {
        return false;
      }
      if (rule.mode === "interactive") {
        return true;
      }
    }
    return false;
  }

  extractMatchingCommand(text: string, stripLeadingAt = false): { command: string; rest: string } | null {
    const raw = text.trim();
    const trimmed = stripLeadingAt ? raw.replace(/^(?:@\S+\s+)+/, "").trim() : raw;
    if (!trimmed.startsWith("/")) return null;
    const match = trimmed.match(/^(\/[a-zA-Z0-9_-]+)(?:\s+([\s\S]*))?$/);
    if (!match) return null;
    const cmd = match[1]!;
    const knownCommands = new Set(
      this.config.rules
        .filter((r) => r.trigger.startsWith("command:"))
        .map((r) => r.trigger.slice("command:".length))
    );
    if (!knownCommands.has(cmd)) return null;
    return { command: cmd, rest: (match[2] ?? "").trim() };
  }

  evaluate(event: InboundMessageEvent, ctx: PolicyEvalContext): PolicyEvaluationResult {
    const isOwner = this.isOwner(event.sender.id);
    const isSelfChat = Boolean(event.conversation.isSelfChat);
    const cmdInfo = this.extractMatchingCommand(event.message.content, Boolean(event.flags.atMe));

    let triggerKind: TriggerKind = "observation";
    if (cmdInfo) {
      triggerKind = "command";
    } else if (event.flags.atMe) {
      triggerKind = "mention";
    } else if (ctx.topicPresence) {
      triggerKind = "topic_presence";
    } else if (event.message.chatType === "p2p" || isSelfChat) {
      triggerKind = "dm";
    }

    const principal: PersonalPrincipal = {
      accountId: event.accountId,
      actorId: event.sender.id,
      actorName: event.sender.name,
      isOwner,
      isSelfChat,
      isExternalActor: event.sender.isExternal,
      isExternalChat: event.conversation.isExternal,
      chatType: isSelfChat ? "self" : event.message.chatType,
      trigger: triggerKind,
    };

    const passiveGrants = this.evaluatePassiveRules(event, principal, ctx, cmdInfo, isSelfChat);

    for (let i = 0; i < this.config.rules.length; i++) {
      const rule = this.config.rules[i]!;
      if (!this.matchesWho(rule.who, principal)) continue;
      if (!this.matchesWhere(rule.where, event, isSelfChat)) continue;

      const trig = this.matchesTrigger(rule, event, ctx, cmdInfo);
      if (!trig.matched) continue;

      if (rule.mode === "ignore" || rule.mode === "deny") {
        return {
          principal,
          matchedRuleIndex: i,
          grant: this.makeBlockedGrant(rule.mode, rule.name),
          passiveGrants,
        };
      }

      const mode: ExecutionMode = rule.mode;
      const defaults = {
        ...DEFAULT_MODE_FALLBACKS[mode],
        ...(this.config.modeDefaults[mode] ?? {}),
      };

      const lane: ChatLane =
        mode === "interactive" ? "interactive" : mode === "observation" ? "observe" : "schedule";

      const stealth = mode === "observation" ? true : (rule.stealth ?? defaults.stealth);
      const requireReply = mode === "observation" ? false : (rule.requireReply ?? defaults.requireReply ?? false);
      const ports = [...(rule.ports ?? defaults.ports)];
      const rawMemoryScopes = [...(rule.memoryScopes ?? defaults.memoryScopes ?? ["shared"])];
      const memoryScopes: MemoryScope[] = rawMemoryScopes.filter((s) => {
        if (s !== "personal") return true;
        return principal.isOwner && (principal.isSelfChat || Boolean(trig.command));
      });

      const browser: BrowserPolicy =
        mode === "observation" && (rule.browser ?? defaults.browser) === "full"
          ? "readonly"
          : (rule.browser ?? defaults.browser ?? "none");

      return {
        principal,
        matchedRuleIndex: i,
        grant: {
          verdict: "allow",
          ruleName: rule.name,
          executionMode: mode,
          lane,
          agent: rule.agent ?? defaults.agent,
          candidateAgents: rule.candidateAgents
            ? [...rule.candidateAgents]
            : defaults.candidateAgents
              ? [...defaults.candidateAgents]
              : undefined,
          fallbackAgent: rule.fallbackAgent ?? defaults.fallbackAgent,
          stickyRouting: rule.stickyRouting ?? defaults.stickyRouting,
          delegateTargets: rule.delegateTargets
            ? [...rule.delegateTargets]
            : defaults.delegateTargets
              ? [...defaults.delegateTargets]
              : undefined,
          model: rule.model ?? defaults.model,
          agentMode: rule.agentMode ?? defaults.agentMode,
          systemPrompt: rule.systemPrompt ?? defaults.systemPrompt,
          profile: rule.profile ?? defaults.profile,
          policyRevision: this.revision,
          stealth,
          requireReply,
          allowedOutputPorts: ports,
          memoryScopes,
          browser,
          activateTopicOnly: Boolean(rule.activateTopicOnly),
          replyDelayMs: rule.replyDelayMs ?? defaults.replyDelayMs,
          command: trig.command,
          strippedText: trig.strippedText,
        },
        passiveGrants,
      };
    }

    return {
      principal,
      matchedRuleIndex: -1,
      grant: this.makeBlockedGrant("ignore", "default_ignore"),
      passiveGrants,
    };
  }

  private evaluatePassiveRules(
    event: InboundMessageEvent,
    principal: PersonalPrincipal,
    ctx: PolicyEvalContext,
    cmdInfo: { command: string; rest: string } | null,
    isSelfChat: boolean
  ): TurnGrant[] {
    const passiveRules = this.config.passiveRules ?? [];
    if (passiveRules.length === 0) return [];
    const obsDefaults = {
      ...DEFAULT_MODE_FALLBACKS.observation,
      ...(this.config.modeDefaults.observation ?? {}),
    };

    const grants: TurnGrant[] = [];
    for (const rule of passiveRules) {
      if (!this.matchesWho(rule.who, principal)) continue;
      if (!this.matchesWhere(rule.where, event, isSelfChat)) continue;
      const trig = this.matchesTrigger(rule, event, ctx, cmdInfo);
      if (!trig.matched) continue;

      const ports = [...(rule.ports ?? obsDefaults.ports)].filter((p) => p !== "direct_reply");
      const rawMemoryScopes = [...(rule.memoryScopes ?? obsDefaults.memoryScopes ?? ["shared"])];
      const memoryScopes: MemoryScope[] = rawMemoryScopes.filter((s) => s !== "personal");
      const rawBrowser = rule.browser ?? obsDefaults.browser ?? "none";
      const browser: BrowserPolicy = rawBrowser === "full" ? "readonly" : rawBrowser;

      grants.push({
        verdict: "allow",
        ruleName: rule.name,
        executionMode: "observation",
        lane: "observe",
        agent: rule.agent ?? obsDefaults.agent,
        model: rule.model ?? obsDefaults.model,
        agentMode: rule.agentMode ?? obsDefaults.agentMode,
        systemPrompt: rule.systemPrompt ?? obsDefaults.systemPrompt,
        profile: rule.profile ?? obsDefaults.profile,
        policyRevision: this.revision,
        stealth: true,
        requireReply: false,
        allowedOutputPorts: ports.length > 0 ? ports : ["silent"],
        memoryScopes,
        browser,
        activateTopicOnly: false,
        isPassive: true,
      });
    }
    return grants;
  }

  simulate(event: InboundMessageEvent, ctx: PolicyEvalContext): PolicyEvaluationResult {
    return this.evaluate(event, ctx);
  }

  private matchesWho(whoList: string[], principal: PersonalPrincipal): boolean {
    for (const entry of whoList) {
      if (entry === "*") return true;
      if (entry === "owner" && principal.isOwner) return true;
      if (entry === principal.actorId) return true;
      if (entry.startsWith("@")) {
        const members = this.config.principals?.[entry.slice(1)] ?? [];
        if (members.includes(principal.actorId)) return true;
      }
    }
    return false;
  }

  private matchesWhere(whereList: string[], event: InboundMessageEvent, isSelfChat: boolean): boolean {
    const chatId = event.message.chatId;
    const chatType = isSelfChat ? "self" : event.message.chatType;

    for (const entry of whereList) {
      if (entry === "*") return true;
      if (entry === "self" && isSelfChat) return true;
      if (entry === "dm" && chatType === "p2p") return true;
      if (entry === chatId) return true;
      if (entry === chatType) return true;
      if (entry.startsWith("#")) {
        const chats = this.config.scopes?.[entry.slice(1)] ?? [];
        if (chats.includes(chatId)) return true;
      }
    }
    return false;
  }

  private matchesTrigger(
    rule: RoutingRule,
    event: InboundMessageEvent,
    ctx: PolicyEvalContext,
    cmdInfo: { command: string; rest: string } | null
  ): { matched: boolean; command?: string; strippedText?: string } {
    const trigger = rule.trigger;
    const isDmOrSelf = event.conversation.isSelfChat || event.message.chatType === "p2p";

    if (trigger.startsWith("command:")) {
      const expected = trigger.slice("command:".length);
      if (!cmdInfo || cmdInfo.command !== expected) return { matched: false };
      if (rule.requireMention && !event.flags.atMe && !isDmOrSelf) return { matched: false };
      return { matched: true, command: cmdInfo.command, strippedText: cmdInfo.rest };
    }
    if (trigger === "mention") return { matched: event.flags.atMe || isDmOrSelf };
    if (trigger === "mention_only") {
      return { matched: event.flags.atMe || ctx.topicPresence || isDmOrSelf };
    }
    if (trigger === "unmentioned") return { matched: !event.flags.atMe && !cmdInfo };
    if (trigger === "mention_free" || trigger === "any") return { matched: true };
    return { matched: false };
  }

  private makeBlockedGrant(verdict: "ignore" | "deny", ruleName: string): TurnGrant {
    return {
      verdict,
      ruleName,
      executionMode: "observation",
      lane: "observe",
      agent: "none",
      profile: "none",
      policyRevision: this.revision,
      stealth: true,
      requireReply: false,
      allowedOutputPorts: ["silent"],
      memoryScopes: [],
      browser: "none",
      activateTopicOnly: false,
    };
  }
}
