import { createHash } from "node:crypto";
import type { ExecutionMode } from "./types.js";

/** Fixed RFC 4122 namespace UUID for deterministic session UUIDv5 derivation. */
const SESSION_NAMESPACE_BYTES = Buffer.from(
  "6b8e7b423c2a4d5f8a1b9c0d2e3f4a5b",
  "hex"
);

export interface SessionKeyParts {
  accountId: string;
  chatId: string;
  anchor: string;
  mode: ExecutionMode;
  profile: string;
  agent: string;
  policyRevision: string;
  /** Optional suffix for isolated schedule occurrences (`occ:<id>`). */
  occurrenceId?: string;
}

/**
 * Deterministic canonical session key.
 * Any change in mode, profile, underlying ACP agent, or policyRevision
 * naturally produces a distinct session key and therefore a clean ACP session.
 */
export function buildSessionKey(parts: SessionKeyParts): string {
  const segs = [
    encodeURIComponent(parts.accountId),
    encodeURIComponent(parts.chatId),
    encodeURIComponent(parts.anchor || "main"),
    encodeURIComponent(parts.mode),
    encodeURIComponent(parts.profile),
    encodeURIComponent(parts.agent),
    encodeURIComponent(parts.policyRevision),
  ];
  if (parts.occurrenceId) {
    segs.push(`occ:${encodeURIComponent(parts.occurrenceId)}`);
  }
  return segs.join(":");
}

/**
 * Computes a deterministic RFC 4122 UUIDv5 from any canonical sessionKey.
 */
export function sessionKeyToUuid(sessionKey: string): string {
  const hash = createHash("sha1")
    .update(SESSION_NAMESPACE_BYTES)
    .update(Buffer.from(sessionKey, "utf8"))
    .digest();

  // Set version 5 (0101) and RFC 4122 variant (10xx)
  hash[6] = ((hash[6] ?? 0) & 0x0f) | 0x50;
  hash[8] = ((hash[8] ?? 0) & 0x3f) | 0x80;

  const hex = hash.subarray(0, 16).toString("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}

/**
 * Stable canonical JSON hash for policyRevision fingerprinting.
 */
export function computePolicyRevision(policyConfig: unknown): string {
  const canonical = canonicalStringify(policyConfig);
  return createHash("sha256").update(canonical, "utf8").digest("hex").slice(0, 12);
}

function canonicalStringify(value: unknown): string {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((v) => canonicalStringify(v)).join(",")}]`;
  }
  const obj = value as Record<string, unknown>;
  const keys = Object.keys(obj).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalStringify(obj[k])}`).join(",")}}`;
}
