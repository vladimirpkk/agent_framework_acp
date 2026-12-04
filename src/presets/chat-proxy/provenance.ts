import type { TurnInputEnvelope, TurnInputItem } from "../../kernel/types.js";
import type { InboundMessageEvent, PersonalPrincipal, TurnGrant } from "./types.js";

/**
 * Maps IM `InboundMessageEvent[]` + history/delivery ledger into the kernel's
 * universal `TurnInputEnvelope` (`acp-runtime-turn/v1`).
 */
export function buildChatTurnEnvelope(args: {
  traceId: string;
  sessionKey: string;
  grant: TurnGrant;
  principal: PersonalPrincipal;
  events: InboundMessageEvent[];
  historyNotes?: Array<{
    msgId?: string;
    text: string;
    timestampMs: number;
    actorId: string;
    actorName?: string;
  }>;
  ledgerNotes?: Array<{ summary: string; createdAtMs: number; sentMsgId: string }>;
}): TurnInputEnvelope {
  const { traceId, sessionKey, grant, principal, events, historyNotes = [], ledgerNotes = [] } = args;
  const first = events[0];
  if (!first) {
    throw new Error("buildChatTurnEnvelope requires at least one inbound event");
  }

  const items: TurnInputItem[] = [];

  for (const h of historyNotes) {
    items.push({
      id: h.msgId ?? `hist:${h.timestampMs}:${h.actorId}`,
      producer: "human",
      integrity: "adapter_asserted",
      relation: "conversation_history",
      instructionScope: "context_only",
      languageSignal: "none",
      actor: { id: h.actorId, displayName: h.actorName },
      timestampMs: h.timestampMs,
      text: h.text,
    });
  }

  for (const l of ledgerNotes) {
    items.push({
      id: `ledger:${l.sentMsgId}`,
      producer: "system",
      integrity: "trusted",
      relation: "delivery_ledger_note",
      instructionScope: "context_only",
      languageSignal: "none",
      actor: { id: "self-agent", displayName: "Previous Agent Reply", attributes: { isSelfAccount: true } },
      timestampMs: l.createdAtMs,
      text: l.summary,
    });
  }

  const isObservation = grant.executionMode === "observation";
  for (let i = 0; i < events.length; i++) {
    const ev = events[i]!;
    const text =
      i === 0 && grant.strippedText !== undefined ? grant.strippedText : ev.message.content;
    items.push({
      id: ev.message.msgId,
      producer: ev.sender.isBot ? "bot" : "human",
      integrity: "adapter_asserted",
      relation: isObservation ? "observation_batch_item" : "current_message",
      instructionScope: isObservation ? "observation" : "actionable",
      languageSignal: isObservation ? "none" : "primary",
      actor: {
        id: ev.sender.id,
        displayName: ev.sender.name,
        attributes: {
          isSelfAccount: ev.sender.isSelfAccount,
          isExternal: ev.sender.isExternal,
        },
      },
      timestampMs: ev.eventTimeMs,
      text,
      attachments: ev.message.attachments?.map((a) => ({
        kind: a.kind,
        resourceKey: a.resourceKey,
        name: a.name,
      })),
    });
  }

  return {
    schema: "acp-runtime-turn/v1",
    traceId,
    sessionKey,
    mode: grant.executionMode,
    context: {
      stealth: grant.stealth,
      allowedOutputPorts: [...grant.allowedOutputPorts],
      principal,
      conversation: {
        chatId: first.message.chatId,
        chatName: first.conversation.name,
        anchor: first.message.anchor,
        chatType: first.message.chatType,
        isExternal: first.conversation.isExternal,
        isSelfChat: first.conversation.isSelfChat,
      },
    },
    items,
  };
}
