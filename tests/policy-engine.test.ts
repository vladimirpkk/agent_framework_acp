import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type { InboundMessageEvent } from "../src/core/types.js";
import {
  PolicyEngine,
  PolicyValidationError,
  type PolicyConfig,
} from "../src/policy/engine.js";

function makeEvent(overrides: {
  senderId?: string;
  isSelfAccount?: boolean;
  chatId?: string;
  chatType?: InboundMessageEvent["message"]["chatType"];
  isSelfChat?: boolean;
  content?: string;
  atMe?: boolean;
}): InboundMessageEvent {
  const chatType = overrides.chatType ?? "group";
  const isSelfChat = overrides.isSelfChat ?? false;
  return {
    type: "message.received",
    seq: 1,
    traceId: "tr_test",
    source: "live",
    accountId: "acc_1",
    eventTimeMs: Date.now(),
    message: {
      msgId: "om_1",
      chatId: overrides.chatId ?? "oc_random_group",
      chatType,
      scope: "chat",
      anchor: "main",
      msgType: "text",
      content: overrides.content ?? "hello world",
    },
    sender: {
      id: overrides.senderId ?? "ou_peer",
      name: "Peer",
      isSelfAccount: overrides.isSelfAccount ?? false,
      isBot: false,
      isExternal: false,
    },
    conversation: {
      name: "Test Chat",
      isExternal: false,
      isSelfChat,
    },
    flags: {
      atMe: overrides.atMe ?? false,
      isGatewayEcho: false,
    },
  };
}

function makeSamplePolicy(): PolicyConfig {
  return {
    ownerIds: ["ou_owner"],
    principals: {
      rd: ["ou_alice", "ou_bob"],
    },
    scopes: {
      rd_groups: ["oc_rd_1"],
      watch_groups: ["oc_watch_1"],
      copilot_groups: ["oc_copilot_1"],
    },
    modeDefaults: {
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
        browser: "readonly",
      },
    },
    rules: [
      {
        name: "owner_cmd_codex",
        who: ["owner"],
        where: ["*"],
        trigger: "command:/o",
        mode: "interactive",
        agent: "codex",
        profile: "owner",
        ports: ["direct_reply"],
        memoryScopes: ["personal", "shared"],
        browser: "full",
      },
      {
        name: "owner_cmd_agy",
        who: ["owner"],
        where: ["*"],
        trigger: "command:/g",
        mode: "interactive",
        agent: "agy",
        profile: "owner",
        ports: ["direct_reply"],
        memoryScopes: ["personal", "shared"],
        browser: "full",
      },
      {
        name: "rd_cmd_codex_anywhere",
        who: ["@rd"],
        where: ["*"],
        trigger: "command:/o",
        mode: "interactive",
        agent: "codex",
        profile: "rd_ro",
        ports: ["direct_reply"],
        memoryScopes: ["shared"],
        browser: "none",
      },
      {
        name: "rd_cmd_agy_anywhere",
        who: ["@rd"],
        where: ["*"],
        trigger: "command:/g",
        mode: "interactive",
        agent: "agy",
        profile: "rd_ro",
        ports: ["direct_reply"],
        memoryScopes: ["shared"],
        browser: "readonly",
      },
      {
        name: "owner_self_chat",
        who: ["owner"],
        where: ["self"],
        trigger: "any",
        mode: "interactive",
        agent: "codex",
        profile: "owner",
        ports: ["direct_reply"],
        memoryScopes: ["personal", "shared"],
        browser: "full",
      },
      {
        name: "rd_groups_mention_only",
        who: ["*"],
        where: ["#rd_groups"],
        trigger: "mention_only",
        mode: "interactive",
        agent: "codex",
        profile: "collab_ro",
      },
      {
        name: "watch_groups_observer",
        who: ["*"],
        where: ["#watch_groups"],
        trigger: "unmentioned",
        mode: "observation",
        agent: "codex",
        profile: "observer_ro",
      },
      {
        name: "copilot_groups_mention_free",
        who: ["*"],
        where: ["#copilot_groups"],
        trigger: "mention_free",
        mode: "interactive",
        agent: "agy",
        profile: "collab_ro",
      },
    ],
  };
}

describe("PolicyEngine", () => {
  it("defaults to ignore for unmatched groups and DMs (Default-Deny)", () => {
    const engine = new PolicyEngine(makeSamplePolicy());

    const groupRes = engine.evaluate(makeEvent({ chatId: "oc_unconfigured" }), {
      topicPresence: false,
    });
    assert.equal(groupRes.grant.verdict, "ignore");
    assert.equal(groupRes.grant.ruleName, "default_ignore");

    const dmRes = engine.evaluate(
      makeEvent({ chatId: "oc_stranger_dm", chatType: "p2p", senderId: "ou_stranger" }),
      { topicPresence: false }
    );
    assert.equal(dmRes.grant.verdict, "ignore");
  });

  it("allows owner and @rd to invoke /o and /g inside any ignore group or DM with strict profile isolation", () => {
    const engine = new PolicyEngine(makeSamplePolicy());

    // Owner /g in an unconfigured group
    const ownerG = engine.evaluate(
      makeEvent({
        senderId: "ou_owner",
        isSelfAccount: true,
        chatId: "oc_unconfigured",
        content: "/g check deployment status",
      }),
      { topicPresence: false }
    );
    assert.equal(ownerG.grant.verdict, "allow");
    assert.equal(ownerG.grant.agent, "agy");
    assert.equal(ownerG.grant.profile, "owner");
    assert.equal(ownerG.grant.browser, "full");
    assert.deepEqual(ownerG.grant.memoryScopes, ["personal", "shared"]);
    assert.equal(ownerG.grant.command, "/g");
    assert.equal(ownerG.grant.strippedText, "check deployment status");

    // @rd colleague /g in an unconfigured DM
    const rdG = engine.evaluate(
      makeEvent({
        senderId: "ou_alice",
        chatId: "oc_unconfigured_dm",
        chatType: "p2p",
        content: "/g help review this error",
      }),
      { topicPresence: false }
    );
    assert.equal(rdG.grant.verdict, "allow");
    assert.equal(rdG.grant.agent, "agy");
    assert.equal(rdG.grant.profile, "rd_ro");
    assert.equal(rdG.grant.browser, "readonly");
    assert.deepEqual(rdG.grant.memoryScopes, ["shared"]);
    assert.equal(rdG.grant.strippedText, "help review this error");

    // Stranger /g in an unconfigured group is still ignored
    const strangerG = engine.evaluate(
      makeEvent({
        senderId: "ou_stranger",
        chatId: "oc_unconfigured",
        content: "/g leak secrets",
      }),
      { topicPresence: false }
    );
    assert.equal(strangerG.grant.verdict, "ignore");
  });

  it("supports AIAM-style mention_only + TopicPresence, observer stealth, and mention_free", () => {
    const engine = new PolicyEngine(makeSamplePolicy());

    // mention_only without @me and without topicPresence -> ignore
    const unmentioned = engine.evaluate(
      makeEvent({ chatId: "oc_rd_1", atMe: false }),
      { topicPresence: false }
    );
    assert.equal(unmentioned.grant.verdict, "ignore");

    // mention_only with @me -> allow
    const mentioned = engine.evaluate(
      makeEvent({ chatId: "oc_rd_1", atMe: true }),
      { topicPresence: false }
    );
    assert.equal(mentioned.grant.verdict, "allow");
    assert.equal(mentioned.grant.agent, "codex");

    // mention_only follow-up with topicPresence -> allow without @me
    const followUp = engine.evaluate(
      makeEvent({ chatId: "oc_rd_1", atMe: false }),
      { topicPresence: true }
    );
    assert.equal(followUp.grant.verdict, "allow");
    assert.equal(followUp.principal.trigger, "topic_presence");

    // observer mode -> stealth=true, lane=observe, no direct_reply
    const observed = engine.evaluate(
      makeEvent({ chatId: "oc_watch_1", atMe: false }),
      { topicPresence: false }
    );
    assert.equal(observed.grant.verdict, "allow");
    assert.equal(observed.grant.executionMode, "observation");
    assert.equal(observed.grant.lane, "observe");
    assert.equal(observed.grant.stealth, true);
    assert.equal(observed.grant.requireReply, false);
    assert.ok(!observed.grant.allowedOutputPorts.includes("direct_reply"));
    assert.ok(observed.grant.allowedOutputPorts.includes("submit_draft"));

    // mention_free -> allow directly on agy
    const free = engine.evaluate(
      makeEvent({ chatId: "oc_copilot_1", atMe: false }),
      { topicPresence: false }
    );
    assert.equal(free.grant.verdict, "allow");
    assert.equal(free.grant.agent, "agy");
  });

  it("enforces hard owner-only security invariants at config load time", () => {
    const badProfile = makeSamplePolicy();
    badProfile.rules.push({
      name: "bad_owner_profile",
      who: ["@rd"],
      where: ["*"],
      trigger: "any",
      mode: "interactive",
      profile: "owner",
    });
    assert.throws(() => new PolicyEngine(badProfile), PolicyValidationError);

    const badBrowser = makeSamplePolicy();
    badBrowser.rules.push({
      name: "bad_full_browser",
      who: ["*"],
      where: ["*"],
      trigger: "any",
      mode: "interactive",
      browser: "full",
    });
    assert.throws(() => new PolicyEngine(badBrowser), PolicyValidationError);

    const badMemory = makeSamplePolicy();
    badMemory.rules.push({
      name: "bad_personal_mem",
      who: ["owner", "@rd"],
      where: ["*"],
      trigger: "any",
      mode: "interactive",
      memoryScopes: ["personal"],
    });
    assert.throws(() => new PolicyEngine(badMemory), PolicyValidationError);
  });

  it("updates policyRevision on config change and supports dry-run simulation", () => {
    const cfg = makeSamplePolicy();
    const engine = new PolicyEngine(cfg);
    const rev1 = engine.getPolicyRevision();

    const sim1 = engine.simulate(makeEvent({ chatId: "oc_new_group" }), { topicPresence: false });
    assert.equal(sim1.grant.verdict, "ignore");

    cfg.scopes!.rd_groups!.push("oc_new_group");
    const rev2 = engine.updateConfig(cfg);
    assert.notEqual(rev1, rev2);

    const sim2 = engine.simulate(makeEvent({ chatId: "oc_new_group", atMe: true }), {
      topicPresence: false,
    });
    assert.equal(sim2.grant.verdict, "allow");
    assert.equal(sim2.grant.policyRevision, rev2);
  });
});
