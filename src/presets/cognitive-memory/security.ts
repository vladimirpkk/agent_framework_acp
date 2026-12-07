/**
 * 4-Ring Hard Security & Taint Propagation primitives.
 * Enforced unconditionally at SQL WHERE clauses (fail-closed on empty scope).
 */

export type VisibilityRing =
  | "owner_private"
  | `chat_local:${string}`
  | "team_shared"
  | "external_safe";

export type AudienceMode = "owner_dm" | "internal_group" | "internal_dm" | "external";

export interface AccessScope {
  allowedRings: VisibilityRing[];
  chatId?: string;
  isOwnerPrivateContext?: boolean;
  /** Authenticated Owner Admin Console only: include all `chat_local:*` rings when browsing across all chats. NEVER set by `buildAccessScope()`. */
  includeAllChatLocal?: boolean;
  actorId?: string;
}

export class RingViolationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "RingViolationError";
  }
}

export function isValidVisibilityRing(ring: string): ring is VisibilityRing {
  if (ring === "owner_private" || ring === "team_shared" || ring === "external_safe") {
    return true;
  }
  return ring.startsWith("chat_local:") && ring.length > "chat_local:".length;
}

export function assertValidRing(ring: string): VisibilityRing {
  if (!isValidVisibilityRing(ring)) {
    throw new RingViolationError(`Invalid visibility ring: ${ring}`);
  }
  return ring;
}

/** Lower = stricter (0 owner_private, 1 chat_local, 2 team_shared, 3 external_safe). */
export function ringStrictnessRank(ring: VisibilityRing): number {
  if (ring === "owner_private") return 0;
  if (ring.startsWith("chat_local:")) return 1;
  if (ring === "team_shared") return 2;
  return 3;
}

/**
 * Builds a strict, fail-closed `AccessScope` for the given audience.
 * - `owner_dm`: owner_private + team_shared + external_safe (+ chat_local:<chatId>)
 * - `internal_group` / `internal_dm`: NEVER owner_private, NEVER another chat's chat_local
 * - `external`: ONLY external_safe (optional chat_local:<chatId> only if explicitly opted in)
 */
export function buildAccessScope(opts: {
  audience: AudienceMode;
  chatId?: string;
  actorId?: string;
  includeCurrentChatForExternal?: boolean;
}): AccessScope {
  const chatRing: VisibilityRing | undefined =
    opts.chatId && opts.chatId.trim() ? `chat_local:${opts.chatId.trim()}` : undefined;

  if (opts.audience === "owner_dm") {
    const allowedRings: VisibilityRing[] = ["owner_private", "team_shared", "external_safe"];
    if (chatRing) allowedRings.push(chatRing);
    return { allowedRings, chatId: opts.chatId, isOwnerPrivateContext: true, actorId: opts.actorId };
  }

  if (opts.audience === "internal_group" || opts.audience === "internal_dm") {
    const allowedRings: VisibilityRing[] = ["team_shared", "external_safe"];
    if (chatRing) allowedRings.push(chatRing);
    return { allowedRings, chatId: opts.chatId, isOwnerPrivateContext: false, actorId: opts.actorId };
  }

  const allowedRings: VisibilityRing[] = ["external_safe"];
  if (opts.includeCurrentChatForExternal && chatRing) {
    allowedRings.push(chatRing);
  }
  return { allowedRings, chatId: opts.chatId, isOwnerPrivateContext: false, actorId: opts.actorId };
}

/**
 * Taint propagation: derived output must inherit the strictest ring of its sources.
 * Mixing two distinct `chat_local:<A>` and `chat_local:<B>` escalates to `owner_private`.
 */
export function computeTaintedRing(sourceRings: VisibilityRing[]): VisibilityRing {
  if (sourceRings.length === 0) return "owner_private";
  let hasOwnerPrivate = false;
  let hasTeamShared = false;
  const chatLocals = new Set<string>();

  for (const r of sourceRings) {
    if (r === "owner_private") hasOwnerPrivate = true;
    else if (r.startsWith("chat_local:")) chatLocals.add(r);
    else if (r === "team_shared") hasTeamShared = true;
  }

  if (hasOwnerPrivate || chatLocals.size > 1) return "owner_private";
  if (chatLocals.size === 1) return [...chatLocals][0] as VisibilityRing;
  if (hasTeamShared) return "team_shared";
  return "external_safe";
}

export function isRingAtLeastAsStrict(
  candidateRing: VisibilityRing,
  requiredFloorRing: VisibilityRing
): boolean {
  if (candidateRing === requiredFloorRing || candidateRing === "owner_private") return true;
  if (requiredFloorRing === "owner_private" || requiredFloorRing.startsWith("chat_local:")) {
    return false;
  }
  return ringStrictnessRank(candidateRing) <= ringStrictnessRank(requiredFloorRing);
}

/** Fail-closed mapper from generic confidentiality labels (L1..L4 / internal / private) to Ring. */
export function mapSecLabelToRing(secLabel?: string, fallbackChatId?: string): VisibilityRing {
  const norm = (secLabel ?? "").trim().toLowerCase();
  if (!norm) return fallbackChatId ? `chat_local:${fallbackChatId}` : "owner_private";
  if (
    norm === "l4" ||
    norm === "l3" ||
    norm.includes("secret") ||
    norm.includes("restricted") ||
    norm.includes("confidential") ||
    norm.includes("private")
  ) {
    return "owner_private";
  }
  if (norm === "l2" || norm.includes("internal") || norm.includes("team")) {
    return "team_shared";
  }
  if (norm === "l1" || norm.includes("public") || norm.includes("external")) {
    return "external_safe";
  }
  return fallbackChatId ? `chat_local:${fallbackChatId}` : "owner_private";
}

/** Shared SQL WHERE clause builder for all 4 cognitive blocks (empty scope => `1 = 0`). */
export function buildRingWhereClause(
  scope: AccessScope | undefined,
  column = "ring"
): { sql: string; params: string[] } {
  const valid = (scope?.allowedRings ?? []).filter((r) => isValidVisibilityRing(r));
  if (valid.length === 0) return { sql: "1 = 0", params: [] };
  const inExpr = `${column} IN (${valid.map(() => "?").join(", ")})`;
  if (scope?.isOwnerPrivateContext && scope?.includeAllChatLocal) {
    return {
      sql: `(${inExpr} OR ${column} LIKE 'chat_local:%')`,
      params: valid,
    };
  }
  return {
    sql: inExpr,
    params: valid,
  };
}
