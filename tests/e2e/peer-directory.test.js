import assert from "node:assert/strict";
import { createRequire } from "node:module";
import test from "node:test";

import { injectDiscordMessage } from "./support/bridge.js";
import {
  MAC_BOT_ID,
  MAC_TOKEN,
  PEER_CHANNEL_ID,
  WIN_BOT_ID,
  WIN_TOKEN,
  connectAgentClient,
  connectAgentProject,
  connectAgentThread,
  createMacAndWinWorkspaces,
  ensureWebhooks,
  reactionsByTokenOn,
} from "./support/peer.js";
import {
  OWNER_ID,
  runRouterCli,
  seedThreads,
  startRouter,
  waitFor,
  writeProjectKey,
  writeRootKey,
} from "./support/router.js";
import { readState, updateState } from "./support/state.js";
import { cleanup } from "./support/teardown.js";

const require = createRequire(import.meta.url);
const {
  formatPeerDirectoryParts,
  formatPeerRequestParts,
  isValidDirectoryEnvelope,
  parsePeerMessage,
  sha256Hex,
  validateDirectoryPayload,
} = require("../../scripts/router/peer-channel/envelope.js");
const { createPeerChannel } = require("../../scripts/router/peer-channel/index.js");
const { formatPeerDirectoriesText, ops: statusOps } = require("../../scripts/router/ops/status.js");

test.afterEach(cleanup);

function makeLargeDirectoryPayload(projectCount = 55) {
  const projects = [];
  for (let i = 1; i <= projectCount; i += 1) {
    projects.push({
      project: `project-${String(i).padStart(2, "0")}-service`,
      channel_id: `100000000000000${String(i).padStart(3, "0")}`,
      channel_live: i % 2 === 1,
      threads: i % 3 === 0
        ? [
          { id: `200000000000000${String(i).padStart(3, "0")}`, name: `deploy-thread-${i}` },
          { id: `300000000000000${String(i).padStart(3, "0")}`, name: null },
        ]
        : [],
    });
  }
  return {
    root: {
      enabled: true,
      live: true,
      channel_ids: ["900000000000000001", "900000000000000002"],
    },
    projects,
  };
}

function makeTable({
  machineLabel = "mac",
  peerChannelId = PEER_CHANNEL_ID,
  peers = [["win", { label: "win", bot_user_id: WIN_BOT_ID }]],
} = {}) {
  const peersMap = new Map(peers);
  const peerByBotUserId = new Map();
  for (const [label, entry] of peersMap) {
    peerByBotUserId.set(String(entry.bot_user_id), label);
  }
  return {
    machineLabel,
    legacyMachineLabel: null,
    peerChannelId,
    peers: peersMap,
    peerByBotUserId,
    projects: new Map(),
    registered: new Map(),
    loadedAt: new Date().toISOString(),
  };
}

function makeDiscordMsg({
  id = "msg-1",
  channelId = PEER_CHANNEL_ID,
  content,
  authorId = WIN_BOT_ID,
  authorBot = true,
  type = 0,
  webhookId = null,
  editedTimestamp = null,
  createdTimestamp = Date.now(),
}) {
  return {
    id,
    channelId,
    content,
    type,
    webhookId,
    editedTimestamp,
    createdTimestamp,
    timestamp: new Date(createdTimestamp).toISOString(),
    author: { id: authorId, bot: authorBot },
  };
}

function mockFetch(handler) {
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async (url, init = {}) => {
    const parsedUrl = new URL(String(url));
    const method = (init.method || "GET").toUpperCase();
    const body = typeof init.body === "string" ? JSON.parse(init.body) : null;
    const result = await handler({ method, path: parsedUrl.pathname, searchParams: parsedUrl.searchParams, body, headers: init.headers });
    const status = result.status ?? 200;
    const headers = new Headers({
      "content-type": "application/json",
      date: new Date().toUTCString(),
      ...(result.headers ?? {}),
    });
    return new Response(status === 204 ? null : JSON.stringify(result.body ?? {}), { status, headers });
  };
  return () => {
    globalThis.fetch = originalFetch;
  };
}

test("wire format: single-part and multi-part (55 projects) directory formatting, parsing, and strict validation", () => {
  const smallPayload = {
    root: { enabled: true, live: false, channel_ids: ["root-ch-1"] },
    projects: [
      {
        project: "beta-win",
        channel_id: "beta-win-ch",
        channel_live: true,
        threads: [{ id: "thread-1", name: "build fix" }],
      },
    ],
  };

  const single = formatPeerDirectoryParts({
    directoryId: "dir-small001",
    fromMachine: "win",
    generatedAt: "2026-12-07T02:00:00.000Z",
    payload: smallPayload,
  });
  assert.equal(single.messages.length, 1);
  assert.ok(single.messages[0].length <= 2000);
  assert.ok(single.messages[0].startsWith("-# ⇄ Agent Directory from **win** · dir-small001\n"));

  const parsedSingle = parsePeerMessage(single.messages[0]);
  assert.equal(parsedSingle.continuation, false);
  assert.equal(isValidDirectoryEnvelope(parsedSingle.envelope), true);
  assert.equal(parsedSingle.envelope.kind, "directory");
  assert.equal(parsedSingle.envelope.v, 1);
  assert.equal(parsedSingle.envelope.from_machine, "win");
  assert.equal(parsedSingle.envelope.generated_at, "2026-12-07T02:00:00.000Z");
  assert.equal(parsedSingle.envelope.parts, 1);
  assert.equal(sha256Hex(parsedSingle.body), parsedSingle.envelope.sha256);
  assert.deepEqual(validateDirectoryPayload(parsedSingle.body), smallPayload);

  // Multi-part with 55 projects exceeding Discord's 2000-character limit.
  const largePayload = makeLargeDirectoryPayload(55);
  assert.ok(JSON.stringify(largePayload).length > 4000, "fixture should exceed 2 messages");
  const multi = formatPeerDirectoryParts({
    directoryId: "dir-large055",
    fromMachine: "win",
    generatedAt: "2026-12-07T02:05:00.000Z",
    payload: largePayload,
  });
  assert.ok(multi.messages.length >= 3, `expected >= 3 parts, got ${multi.messages.length}`);
  for (const msg of multi.messages) {
    assert.ok(msg.length <= 2000, `part exceeded 2000 chars: ${msg.length}`);
  }
  const part1 = parsePeerMessage(multi.messages[0]);
  assert.equal(part1.continuation, false);
  assert.equal(part1.envelope.parts, multi.messages.length);
  assert.equal(isValidDirectoryEnvelope(part1.envelope), true);

  let joined = part1.body;
  for (let i = 1; i < multi.messages.length; i += 1) {
    const cont = parsePeerMessage(multi.messages[i]);
    assert.equal(cont.continuation, true);
    assert.equal(cont.kind, "directory");
    assert.equal(cont.id, "dir-large055");
    assert.equal(cont.part, i + 1);
    assert.equal(cont.total, multi.messages.length);
    joined += cont.body;
  }
  assert.equal(joined.length, part1.envelope.chars);
  assert.equal(sha256Hex(joined), part1.envelope.sha256);
  assert.deepEqual(validateDirectoryPayload(joined), largePayload);

  // Strict validation strips extra/secret fields and rejects invalid schemas and cap breaches.
  const withSecrets = {
    secret_token: "do-not-keep",
    root: { enabled: true, live: true, channel_ids: ["r1"], bot_token: "x" },
    projects: [
      {
        project: "alpha",
        channel_id: "c1",
        channel_live: true,
        webhook_token: "y",
        threads: [{ id: "t1", name: null, private_key: "z" }],
      },
    ],
  };
  const clean = validateDirectoryPayload(JSON.stringify(withSecrets));
  assert.deepEqual(clean, {
    root: { enabled: true, live: true, channel_ids: ["r1"] },
    projects: [{ project: "alpha", channel_id: "c1", channel_live: true, threads: [{ id: "t1", name: null }] }],
  });
  assert.equal("secret_token" in clean, false);
  assert.equal("bot_token" in clean.root, false);
  assert.equal("webhook_token" in clean.projects[0], false);
  assert.equal("private_key" in clean.projects[0].threads[0], false);

  assert.equal(validateDirectoryPayload("not-json"), null);
  assert.equal(validateDirectoryPayload(null), null);
  assert.equal(validateDirectoryPayload([]), null);
  assert.equal(validateDirectoryPayload({ root: { enabled: "yes", live: true, channel_ids: [] }, projects: [] }), null);
  assert.equal(validateDirectoryPayload({
    root: { enabled: true, live: true, channel_ids: Array.from({ length: 51 }, (_, i) => `ch-${i}`) },
    projects: [],
  }), null);
  assert.equal(validateDirectoryPayload({
    root: { enabled: false, live: false, channel_ids: [] },
    projects: Array.from({ length: 501 }, (_, i) => ({ project: `p${i}`, channel_id: `c${i}`, channel_live: false, threads: [] })),
  }), null);
  assert.equal(validateDirectoryPayload({
    root: { enabled: false, live: false, channel_ids: [] },
    projects: [{
      project: "p1",
      channel_id: "c1",
      channel_live: false,
      threads: Array.from({ length: 201 }, (_, i) => ({ id: `t${i}`, name: null })),
    }],
  }), null);
  assert.equal(validateDirectoryPayload({
    root: { enabled: false, live: false, channel_ids: [] },
    projects: [{ project: "", channel_id: "c1", channel_live: false, threads: [] }],
  }), null);
  assert.equal(validateDirectoryPayload({
    root: { enabled: false, live: false, channel_ids: [] },
    projects: [{ project: "p1", channel_id: "c1", channel_live: false, threads: [{ id: "t1", name: 123 }] }],
  }), null);
});

test("inbound trust enforcement rejects untrusted/corrupted directories with zero reactions and accepts valid multi-part directories", async () => {
  const restCalls = [];
  const restoreFetch = mockFetch(async (req) => {
    restCalls.push(req);
    return { status: 200, body: {} };
  });

  const table = makeTable();
  const peerChannel = createPeerChannel({
    context: { token: MAC_TOKEN, bot: { id: MAC_BOT_ID }, gateway: { state: "ready" } },
    getTable: () => table,
    log: () => {},
  });

  try {
    const validPayload = {
      root: { enabled: true, live: true, channel_ids: ["win-root-1"] },
      projects: [{ project: "beta-win", channel_id: "beta-win-ch", channel_live: true, threads: [] }],
    };
    const formatted = formatPeerDirectoryParts({
      directoryId: "dir-trust001",
      fromMachine: "win",
      generatedAt: "2026-12-07T02:10:00.000Z",
      payload: validPayload,
    });

    // 1. Unknown non-peer bot -> rejected.
    await peerChannel.handleMessage(makeDiscordMsg({ id: "m-bad-1", authorId: "777777777", content: formatted.messages[0] }));
    // 2. Own bot -> rejected.
    await peerChannel.handleMessage(makeDiscordMsg({ id: "m-bad-2", authorId: MAC_BOT_ID, content: formatted.messages[0] }));
    // 3. Human / non-bot -> rejected.
    await peerChannel.handleMessage(makeDiscordMsg({ id: "m-bad-3", authorId: WIN_BOT_ID, authorBot: false, content: formatted.messages[0] }));
    // 4. Webhook -> rejected.
    await peerChannel.handleMessage(makeDiscordMsg({ id: "m-bad-4", webhookId: "wh-1", content: formatted.messages[0] }));
    // 5. Edited message -> rejected.
    await peerChannel.handleMessage(makeDiscordMsg({ id: "m-bad-5", editedTimestamp: Date.now(), content: formatted.messages[0] }));
    // 6. Wrong message type -> rejected.
    await peerChannel.handleMessage(makeDiscordMsg({ id: "m-bad-6", type: 19, content: formatted.messages[0] }));
    // 7. Wrong channel -> rejected.
    await peerChannel.handleMessage(makeDiscordMsg({ id: "m-bad-7", channelId: "other-channel", content: formatted.messages[0] }));
    // 8. Wrong from_machine (spoofing another machine) -> rejected.
    const wrongMachine = formatPeerDirectoryParts({
      directoryId: "dir-spoof",
      fromMachine: "linux",
      generatedAt: "2026-12-07T02:10:00.000Z",
      payload: validPayload,
    });
    await peerChannel.handleMessage(makeDiscordMsg({ id: "m-bad-8", content: wrongMachine.messages[0] }));
    // 9. Bad sha256 (tampered body) -> rejected.
    const tampered = formatted.messages[0].replace("beta-win", "evil-win");
    await peerChannel.handleMessage(makeDiscordMsg({ id: "m-bad-9", content: tampered }));
    // 10. Invalid payload schema (valid sha256, invalid payload) -> rejected.
    const badSchemaText = JSON.stringify({ root: { enabled: true }, projects: "bad" });
    const badSchemaEnv = JSON.stringify({
      v: 1,
      kind: "directory",
      id: "dir-badschema",
      from_machine: "win",
      generated_at: "2026-12-07T02:10:00.000Z",
      parts: 1,
      chars: badSchemaText.length,
      sha256: sha256Hex(badSchemaText),
    });
    await peerChannel.handleMessage(makeDiscordMsg({
      id: "m-bad-10",
      content: `-# ⇄ Agent Directory from **win** · dir-badschema\n${badSchemaEnv}\n${badSchemaText}`,
    }));

    assert.equal(peerChannel.getPeerDirectory("win"), null);
    assert.deepEqual(peerChannel.getAllPeerDirectories(), {});
    assert.equal(restCalls.length, 0, `expected zero REST calls / reactions, got ${JSON.stringify(restCalls)}`);

    // Now send a valid multi-part directory (55 projects) from trusted peer bot -> accepted with ZERO reactions!
    const largePayload = makeLargeDirectoryPayload(55);
    const largeFormatted = formatPeerDirectoryParts({
      directoryId: "dir-valid055",
      fromMachine: "win",
      generatedAt: "2026-12-07T02:15:00.000Z",
      payload: largePayload,
    });
    assert.ok(largeFormatted.messages.length >= 3);
    const ts = Date.parse("2026-12-07T02:15:01.000Z");
    for (let i = 0; i < largeFormatted.messages.length; i += 1) {
      await peerChannel.handleMessage(makeDiscordMsg({
        id: `m-good-${i + 1}`,
        content: largeFormatted.messages[i],
        createdTimestamp: ts + i,
      }));
    }

    const stored = peerChannel.getPeerDirectory("win");
    assert.ok(stored);
    assert.equal(stored.machine, "win");
    assert.equal(stored.generated_at, "2026-12-07T02:15:00.000Z");
    assert.equal(stored.projects.length, 55);
    assert.deepEqual(stored.root, largePayload.root);
    assert.equal(restCalls.length, 0, "valid directory must never trigger reactions or replies");
  } finally {
    peerChannel.close();
    restoreFetch();
  }
});

test("timestamp ordering prevents older directories from overwriting newer ones", async () => {
  const table = makeTable();
  const peerChannel = createPeerChannel({
    context: { token: MAC_TOKEN, bot: { id: MAC_BOT_ID }, gateway: { state: "ready" } },
    getTable: () => table,
    log: () => {},
  });

  try {
    const newerPayload = {
      root: { enabled: true, live: true, channel_ids: ["win-root"] },
      projects: [{ project: "newer-proj", channel_id: "ch-new", channel_live: true, threads: [] }],
    };
    const olderPayload = {
      root: { enabled: false, live: false, channel_ids: [] },
      projects: [{ project: "older-proj", channel_id: "ch-old", channel_live: false, threads: [] }],
    };

    const newerFormatted = formatPeerDirectoryParts({
      directoryId: "dir-newer",
      fromMachine: "win",
      generatedAt: "2026-12-07T02:20:00.000Z",
      payload: newerPayload,
    });
    const olderFormatted = formatPeerDirectoryParts({
      directoryId: "dir-older",
      fromMachine: "win",
      generatedAt: "2026-12-07T02:10:00.000Z",
      payload: olderPayload,
    });

    await peerChannel.handleMessage(makeDiscordMsg({
      id: "m-newer",
      content: newerFormatted.messages[0],
      createdTimestamp: Date.parse("2026-12-07T02:20:01.000Z"),
    }));
    await peerChannel.handleMessage(makeDiscordMsg({
      id: "m-older",
      content: olderFormatted.messages[0],
      createdTimestamp: Date.parse("2026-12-07T02:10:01.000Z"),
    }));

    const stored = peerChannel.getPeerDirectory("win");
    assert.equal(stored.generated_at, "2026-12-07T02:20:00.000Z");
    assert.equal(stored.projects[0].project, "newer-proj");

    // Equal generated_at but older Discord timestamp is also ignored; newer Discord timestamp accepted.
    const sameGenOldMsg = formatPeerDirectoryParts({
      directoryId: "dir-same-old",
      fromMachine: "win",
      generatedAt: "2026-12-07T02:20:00.000Z",
      payload: olderPayload,
    });
    await peerChannel.handleMessage(makeDiscordMsg({
      id: "m-same-old",
      content: sameGenOldMsg.messages[0],
      createdTimestamp: Date.parse("2026-12-07T02:20:00.500Z"),
    }));
    assert.equal(peerChannel.getPeerDirectory("win").projects[0].project, "newer-proj");

    const newestPayload = {
      root: { enabled: true, live: false, channel_ids: ["win-root"] },
      projects: [{ project: "newest-proj", channel_id: "ch-newest", channel_live: false, threads: [] }],
    };
    const sameGenNewMsg = formatPeerDirectoryParts({
      directoryId: "dir-same-new",
      fromMachine: "win",
      generatedAt: "2026-12-07T02:20:00.000Z",
      payload: newestPayload,
    });
    await peerChannel.handleMessage(makeDiscordMsg({
      id: "m-same-new",
      content: sameGenNewMsg.messages[0],
      createdTimestamp: Date.parse("2026-12-07T02:20:02.000Z"),
    }));
    assert.equal(peerChannel.getPeerDirectory("win").projects[0].project, "newest-proj");
  } finally {
    peerChannel.close();
  }
});

test("lookupPeerChannel and getDirectorySummary resolve root, project, and thread and exclude removed peers", async () => {
  let table = makeTable({
    peers: [
      ["win", { label: "win", bot_user_id: WIN_BOT_ID }],
      ["linux", { label: "linux", bot_user_id: "555444333222111000" }],
    ],
  });
  const peerChannel = createPeerChannel({
    context: { token: MAC_TOKEN, bot: { id: MAC_BOT_ID }, gateway: { state: "ready" } },
    getTable: () => table,
    log: () => {},
  });

  try {
    const winDir = formatPeerDirectoryParts({
      directoryId: "dir-win-1",
      fromMachine: "win",
      generatedAt: "2026-12-07T02:30:00.000Z",
      payload: {
        root: { enabled: true, live: true, channel_ids: ["win-root-ch"] },
        projects: [
          {
            project: "beta-win",
            channel_id: "beta-win-ch",
            channel_live: true,
            threads: [{ id: "win-thread-1", name: "build" }],
          },
          {
            project: "gamma-win",
            channel_id: "gamma-win-ch",
            channel_live: false,
            threads: [],
          },
        ],
      },
    });
    const linuxDir = formatPeerDirectoryParts({
      directoryId: "dir-linux-1",
      fromMachine: "linux",
      generatedAt: "2026-12-07T02:30:00.000Z",
      payload: {
        root: { enabled: false, live: true, channel_ids: ["linux-root-ch"] },
        projects: [
          { project: "srv", channel_id: "srv-ch", channel_live: false, threads: [] },
        ],
      },
    });

    await peerChannel.handleMessage(makeDiscordMsg({ id: "m-win", authorId: WIN_BOT_ID, content: winDir.messages[0] }));
    await peerChannel.handleMessage(makeDiscordMsg({ id: "m-linux", authorId: "555444333222111000", content: linuxDir.messages[0] }));

    // Peer root (only when root.enabled is true).
    assert.deepEqual(peerChannel.lookupPeerChannel("win-root-ch"), { machine: "win", project: "root", is_root: true });
    assert.equal(peerChannel.lookupPeerChannel("linux-root-ch"), null, "disabled peer root must not resolve");
    // Peer project and thread.
    assert.deepEqual(peerChannel.lookupPeerChannel("beta-win-ch"), { machine: "win", project: "beta-win" });
    assert.deepEqual(peerChannel.lookupPeerChannel("win-thread-1"), { machine: "win", project: "beta-win", thread: "win-thread-1" });
    assert.deepEqual(peerChannel.lookupPeerChannel("srv-ch"), { machine: "linux", project: "srv" });
    assert.equal(peerChannel.lookupPeerChannel("unknown-ch"), null);

    // Summary reflects live counts and root status.
    const summary = peerChannel.getDirectorySummary();
    assert.equal(summary.win.root_enabled, true);
    assert.equal(summary.win.root_live, true);
    assert.equal(summary.win.project_count, 2);
    assert.equal(summary.win.live_project_count, 1);
    assert.equal(summary.win.generated_at, "2026-12-07T02:30:00.000Z");
    assert.ok(Number.isFinite(Date.parse(summary.win.updated_at)));
    assert.equal(summary.linux.root_enabled, false);
    assert.equal(summary.linux.project_count, 1);
    assert.equal(summary.linux.live_project_count, 0);

    // Hot-reload removes `win` from table.peers -> immediately invisible to lookup, getters, and summary.
    table = makeTable({
      peers: [["linux", { label: "linux", bot_user_id: "555444333222111000" }]],
    });
    assert.equal(peerChannel.lookupPeerChannel("win-root-ch"), null);
    assert.equal(peerChannel.lookupPeerChannel("beta-win-ch"), null);
    assert.equal(peerChannel.lookupPeerChannel("win-thread-1"), null);
    assert.equal(peerChannel.getPeerDirectory("win"), null);
    assert.deepEqual(Object.keys(peerChannel.getAllPeerDirectories()), ["linux"]);
    assert.deepEqual(Object.keys(peerChannel.getDirectorySummary()), ["linux"]);
  } finally {
    peerChannel.close();
  }
});

test("scheduleDirectoryPublish debounces, deduplicates unchanged hash, publishes on change, and clears timer on close", async () => {
  const posted = [];
  let postCounter = 0;
  const restoreFetch = mockFetch(async (req) => {
    if (req.method === "POST" && req.path === `/api/v10/channels/${PEER_CHANNEL_ID}/messages`) {
      postCounter += 1;
      posted.push(req.body);
      return {
        status: 200,
        body: { id: `posted-${postCounter}`, timestamp: new Date().toISOString() },
      };
    }
    return { status: 200, body: {} };
  });

  let currentPayload = {
    root: { enabled: true, live: true, channel_ids: ["mac-root-1"] },
    projects: [{ project: "alpha", channel_id: "alpha-ch", channel_live: true, threads: [] }],
  };
  let gatewayState = { state: "connecting" };
  const table = makeTable();
  const peerChannel = createPeerChannel({
    context: { token: MAC_TOKEN, bot: { id: MAC_BOT_ID }, gateway: gatewayState },
    getTable: () => table,
    log: () => {},
    buildLocalDirectory: async () => currentPayload,
    directoryDebounceMs: 25,
  });

  try {
    // Gateway not ready yet -> skips publishing.
    peerChannel.scheduleDirectoryPublish("before-ready");
    await new Promise((r) => setTimeout(r, 60));
    assert.equal(posted.length, 0);

    // Gateway ready: rapid triggers coalesce into one publish.
    gatewayState.state = "ready";
    peerChannel.scheduleDirectoryPublish("burst-1");
    peerChannel.scheduleDirectoryPublish("burst-2");
    peerChannel.scheduleDirectoryPublish("burst-3");
    await waitFor(() => (posted.length >= 1 ? posted : null), () => `directory published`);
    assert.equal(posted.length, 1);
    assert.deepEqual(posted[0].allowed_mentions, { parse: [] });
    assert.equal(posted[0].enforce_nonce, true);
    assert.match(posted[0].nonce, /^[0-9a-f]{24}$/);

    const expectedHash = sha256Hex(JSON.stringify(currentPayload));
    const parsed1 = parsePeerMessage(posted[0].content);
    assert.match(parsed1.envelope.id, new RegExp(`^dir-${expectedHash.slice(0, 8)}-[0-9a-f]{8}$`));
    assert.equal(parsed1.envelope.from_machine, "mac");

    // Trigger again with unchanged payload -> hash matches, zero extra posts!
    peerChannel.scheduleDirectoryPublish("unchanged");
    await new Promise((r) => setTimeout(r, 70));
    assert.equal(posted.length, 1, "unchanged directory must not republish");

    // Mutate payload to a large multi-part directory -> publishes all parts sequentially.
    currentPayload = makeLargeDirectoryPayload(55);
    peerChannel.scheduleDirectoryPublish("large-change");
    await waitFor(() => (posted.length >= 4 ? posted : null), () => `multi-part directory published: ${posted.length}`);
    const multiPosted = posted.slice(1);
    const parsedFirst = parsePeerMessage(multiPosted[0].content);
    assert.equal(multiPosted.length, parsedFirst.envelope.parts);
    for (const part of multiPosted) {
      assert.deepEqual(part.allowed_mentions, { parse: [] });
      assert.equal(part.enforce_nonce, true);
      assert.ok(part.content.length <= 2000);
    }

    // Mutate payload again, schedule, and immediately close() -> timer cleared, zero extra posts.
    const countBeforeClose = posted.length;
    currentPayload = {
      root: { enabled: false, live: false, channel_ids: [] },
      projects: [],
    };
    peerChannel.scheduleDirectoryPublish("after-close");
    peerChannel.close();
    await new Promise((r) => setTimeout(r, 70));
    assert.equal(posted.length, countBeforeClose, "close() must clear pending debounce timer");
  } finally {
    peerChannel.close();
    restoreFetch();
  }
});

test("startup catch-up 50-message fallback restores directory older than 120 minutes and ignores old requests", async () => {
  const oldTsMs = Date.now() - 4 * 60 * 60 * 1000; // 4 hours ago (outside 120-min window)
  const oldPayload = makeLargeDirectoryPayload(55);
  const oldDirFormatted = formatPeerDirectoryParts({
    directoryId: "dir-old-fallback",
    fromMachine: "win",
    generatedAt: new Date(oldTsMs).toISOString(),
    payload: oldPayload,
  });
  const oldReqFormatted = formatPeerRequestParts({
    requestId: "req-ancient-ignored",
    fromMachine: "win",
    toMachine: "mac",
    from: { project: "beta-win", provider: "codex", conversation_id: "beta-win-ch" },
    target: { project: "alpha" },
    depth: 1,
    timeoutMinutes: 30,
    text: "ancient request",
    senderPost: null,
  });

  // Discord returns newest-first for limit=50 fetch.
  const fallbackMessagesNewestFirst = [
    makeDiscordMsg({
      id: "old-req-1",
      content: oldReqFormatted.messages[0],
      createdTimestamp: oldTsMs + 1000,
    }),
    ...oldDirFormatted.messages.map((content, idx) => makeDiscordMsg({
      id: `old-dir-p${idx + 1}`,
      content,
      createdTimestamp: oldTsMs + idx,
    })).reverse(),
  ];

  const getCalls = [];
  const postCalls = [];
  const restoreFetch = mockFetch(async (req) => {
    if (req.method === "GET" && req.path === "/api/v10/users/@me") {
      return { status: 200, body: { id: MAC_BOT_ID } };
    }
    if (req.method === "GET" && req.path === `/api/v10/channels/${PEER_CHANNEL_ID}/messages`) {
      const after = req.searchParams.get("after");
      const limit = req.searchParams.get("limit");
      getCalls.push({ after, limit });
      if (after) {
        // 120-minute window has no messages.
        return { status: 200, body: [] };
      }
      // Bounded fallback fetch (?limit=50).
      return { status: 200, body: fallbackMessagesNewestFirst };
    }
    if (req.method === "POST" && req.path === `/api/v10/channels/${PEER_CHANNEL_ID}/messages`) {
      postCalls.push(req.body);
      return { status: 200, body: { id: `pub-${postCalls.length}`, timestamp: new Date().toISOString() } };
    }
    return { status: 200, body: {} };
  });

  let receivedOldRequest = false;
  const table = makeTable();
  const peerChannel = createPeerChannel({
    context: { token: MAC_TOKEN, bot: { id: MAC_BOT_ID }, gateway: { state: "ready" } },
    getTable: () => table,
    log: () => {},
    buildLocalDirectory: async () => ({
      root: { enabled: false, live: false, channel_ids: [] },
      projects: [{ project: "alpha", channel_id: "alpha-ch", channel_live: true, threads: [] }],
    }),
    directoryDebounceMs: 15,
  });
  peerChannel.setHandlers({
    onRequest: () => { receivedOldRequest = true; },
  });

  try {
    const ok = await peerChannel.catchUp("startup");
    assert.equal(ok, true);

    // One after-window fetch + one bounded limit=50 fallback fetch.
    assert.equal(getCalls.length, 2, JSON.stringify(getCalls));
    assert.ok(getCalls[0].after);
    assert.equal(getCalls[1].after, null);
    assert.equal(getCalls[1].limit, "50");

    // Peer directory restored cleanly from multi-part messages older than 120 min!
    const restored = peerChannel.getPeerDirectory("win");
    assert.ok(restored);
    assert.equal(restored.projects.length, 55);
    assert.equal(receivedOldRequest, false, "fallback fetch must never process old non-directory requests");

    // Startup catch-up also triggered scheduleDirectoryPublish("startup").
    await waitFor(() => (postCalls.length >= 1 ? postCalls : null), () => `startup directory publish`);
    const parsedStartupPub = parsePeerMessage(postCalls[0].content);
    assert.equal(parsedStartupPub.envelope.kind, "directory");
    assert.equal(parsedStartupPub.envelope.from_machine, "mac");
  } finally {
    peerChannel.close();
    restoreFetch();
  }
});

test("status op exposes peer.directories only when non-empty and formatPeerDirectoriesText renders concise summary", async () => {
  const table = makeTable();
  const baseCtx = {
    table,
    gateway: { state: "connecting" },
    registry: { error: null },
    bot: { id: MAC_BOT_ID },
    discord: { client: null },
    stateDir: "/tmp/unused",
    sessions: () => [],
    supervisor: () => null,
    violations: () => [],
    agentMessages: { status: () => ({ ledger: { ok: true, error: null }, open_requests: [], recent_refusals: [] }) },
    peerChannel: { lastCatchUpAt: () => null, getDirectorySummary: () => ({}) },
  };

  const emptyResult = await statusOps.status.run(baseCtx, {});
  assert.equal("directories" in emptyResult.peer, false, "empty directories must be omitted from JSON");
  assert.deepEqual(formatPeerDirectoriesText({}), []);

  const summaries = {
    win: {
      updated_at: "2026-12-07T02:40:00.000Z",
      generated_at: "2026-12-07T02:39:59.000Z",
      root_enabled: true,
      root_live: true,
      project_count: 4,
      live_project_count: 2,
    },
  };
  const withDirs = await statusOps.status.run({ ...baseCtx, peerDirectories: summaries }, {});
  assert.deepEqual(withDirs.peer.directories, summaries);

  const lines = formatPeerDirectoriesText(withDirs.peer.directories);
  assert.equal(lines.length, 1);
  assert.match(lines[0], /directory win: projects=2\/4 live root=live updated=2026-12-07T02:40:00\.000Z/);
});

test("real Router E2E: startup catch-up restores older-than-120m peer directory into router status with zero reactions", async () => {
  const { workspaceA } = createMacAndWinWorkspaces();
  writeProjectKey(workspaceA, "alpha", "alpha-key");
  await ensureWebhooks(workspaceA, ["alpha"]);

  // Seed a peer directory message from `win` that is 4 hours old (outside the 120-min catch-up window).
  const oldTsMs = Date.now() - 4 * 60 * 60 * 1000;
  const dirPayload = {
    root: { enabled: true, live: false, channel_ids: ["win-root-ch"] },
    projects: [
      {
        project: "beta-win",
        channel_id: "beta-win-channel",
        channel_live: true,
        threads: [{ id: "win-t1", name: "triage" }],
      },
    ],
  };
  const formatted = formatPeerDirectoryParts({
    directoryId: "dir-e2e-old1",
    fromMachine: "win",
    generatedAt: new Date(oldTsMs).toISOString(),
    payload: dirPayload,
  });

  updateState(workspaceA.stateDir, (state) => {
    state.fixtures.discord.history ||= {};
    state.fixtures.discord.history[PEER_CHANNEL_ID] = [
      {
        id: "100000000000000001",
        channel_id: PEER_CHANNEL_ID,
        type: 0,
        content: formatted.messages[0],
        author: { id: WIN_BOT_ID, bot: true, username: "win-bot" },
        timestamp: new Date(oldTsMs).toISOString(),
        edited_timestamp: null,
      },
    ];
  });

  await startRouter(workspaceA);

  const statusJson = await waitFor(async () => {
    const res = await runRouterCli(workspaceA, ["status", "--json"]);
    if (res.exitCode !== 0) return null;
    const parsed = JSON.parse(res.stdout);
    return parsed.peer?.directories?.win ? parsed : null;
  }, () => `router status peer.directories.win populated`, 10000);

  assert.equal(statusJson.peer.directories.win.root_enabled, true);
  assert.equal(statusJson.peer.directories.win.root_live, false);
  assert.equal(statusJson.peer.directories.win.project_count, 1);
  assert.equal(statusJson.peer.directories.win.live_project_count, 1);

  const discord = readState(workspaceA.stateDir).fixtures.discord;
  assert.deepEqual(
    reactionsByTokenOn(discord, PEER_CHANNEL_ID, "100000000000000001", MAC_TOKEN),
    [],
    "Router must never place any reactions on peer directory messages",
  );
  // Confirm zero Peer Channel replies/posts were sent in response to the directory message.
  assert.deepEqual(
    (discord.messages ?? []).filter((m) => m.channelId === PEER_CHANNEL_ID && m.authorId === MAC_BOT_ID),
    [],
  );
  // Sanity check WIN_TOKEN / OWNER_ID imports used cleanly.
  assert.ok(WIN_TOKEN && OWNER_ID);
});

test("two-Router E2E: live directory sync, router status, list_agent_targets, <#mention> annotation, and cross-machine <#win-root> round trip", async () => {
  const winRootChannelId = "win-root-channel";
  const winThreadId = "win-beta-thread-1";
  const policyAllOn = { allow_all_local: true, allow_all_peers: true, allow_root: true };

  const { workspaceA, workspaceB } = createMacAndWinWorkspaces({
    macTargets: [],
    winAccepts: [],
    macExtra: {
      root_channels: ["mac-root-channel"],
      agent_message_policy: policyAllOn,
    },
    winExtra: {
      root_channels: [winRootChannelId],
      agent_message_policy: policyAllOn,
    },
    winProjects: {
      "idle-win": {
        channel_id: "idle-win-channel",
        type: "claude",
        transport: "router",
      },
    },
  });

  updateState(workspaceA.stateDir, (state) => {
    state.fixtures.discord.channels = [
      { id: "mac-root-channel", name: "root-mac", type: 0 },
      { id: "alpha-channel", name: "alpha", type: 0 },
      { id: winRootChannelId, name: "root-win", type: 0 },
      { id: "beta-win-channel", name: "beta-win", type: 0 },
      { id: "idle-win-channel", name: "idle-win", type: 0 },
    ];
  });
  seedThreads(workspaceA, {
    [winThreadId]: { type: 11, parentId: "beta-win-channel", name: "win-triage", archived: false },
  });

  writeProjectKey(workspaceA, "alpha", "alpha-key");
  writeProjectKey(workspaceB, "beta-win", "beta-win-key");
  writeRootKey(workspaceB, "win-root-key");
  await ensureWebhooks(workspaceA, ["alpha"]);
  await ensureWebhooks(workspaceB, ["beta-win", "idle-win"]);

  const dirEnv = { CCDM_ROUTER_PEER_DIRECTORY_DEBOUNCE_MS: "50" };
  await startRouter(workspaceA, { env: dirEnv });
  await startRouter(workspaceB, { env: dirEnv });

  const alpha = await connectAgentProject(workspaceA, "alpha", "alpha-key");
  const winRoot = await connectAgentClient(workspaceB, {
    role: "root",
    key: "win-root-key",
    provider: "claude",
    capabilities: ["agent_messages"],
  });
  const betaWin = await connectAgentProject(workspaceB, "beta-win", "beta-win-key");
  const betaWinThread = await connectAgentThread(workspaceB, {
    project: "beta-win",
    threadId: winThreadId,
    provider: "codex",
    key: "win-beta-thread-key",
    writeKey: true,
  });

  // 1. Verify win publishes its Agent Directory and mac receives it into router status (--json & text).
  const statusJson = await waitFor(async () => {
    const res = await runRouterCli(workspaceA, ["status", "--json"]);
    if (res.exitCode !== 0) return null;
    const parsed = JSON.parse(res.stdout);
    const dir = parsed.peer?.directories?.win;
    return dir && dir.root_live === true && dir.live_project_count === 1 ? parsed : null;
  }, () => `mac status peer.directories.win live`, 10000);

  assert.equal(statusJson.peer.directories.win.root_enabled, true);
  assert.equal(statusJson.peer.directories.win.root_live, true);
  assert.equal(statusJson.peer.directories.win.project_count, 2);
  assert.equal(statusJson.peer.directories.win.live_project_count, 1);

  const statusText = await runRouterCli(workspaceA, ["status"]);
  assert.equal(statusText.exitCode, 0, statusText.stderr);
  assert.match(statusText.stdout, /  directory win: projects=1\/2 live root=live updated=/);

  // Confirm ZERO reactions were placed on win's Agent Directory messages.
  const discordAfterDir = readState(workspaceA.stateDir).fixtures.discord;
  const winDirMsgs = (discordAfterDir.messages ?? []).filter(
    (m) => m.channelId === PEER_CHANNEL_ID && m.authorId === WIN_BOT_ID && m.content.startsWith("-# ⇄ Agent Directory"),
  );
  assert.ok(winDirMsgs.length >= 1, "win should have published at least one Agent Directory message");
  for (const dirMsg of winDirMsgs) {
    assert.deepEqual(reactionsByTokenOn(discordAfterDir, PEER_CHANNEL_ID, dirMsg.id, MAC_TOKEN), []);
  }

  // 2. Verify list_agent_targets on mac returns win:root (channel_live: true) and win:beta-win with its live thread.
  const targets = await waitFor(async () => {
    const res = await alpha.request("agent_targets");
    if (!res.ok) return null;
    const list = res.result?.targets ?? [];
    const winBeta = list.find((t) => t.project === "win:beta-win");
    const winRootTarget = list.find((t) => t.project === "win:root");
    return winRootTarget?.channel_live === true && winBeta?.threads?.some((th) => th.id === winThreadId) ? list : null;
  }, () => `mac list_agent_targets with win:root and win:beta-win thread`, 10000);

  const winRootEntry = targets.find((t) => t.project === "win:root");
  assert.equal(winRootEntry.peer, true);
  assert.equal(winRootEntry.machine, "win");
  assert.equal(winRootEntry.is_root, true);
  assert.equal(winRootEntry.channel_live, true);

  const winBetaEntry = targets.find((t) => t.project === "win:beta-win");
  assert.equal(winBetaEntry.peer, true);
  assert.equal(winBetaEntry.machine, "win");
  assert.equal(winBetaEntry.channel_live, true);
  assert.deepEqual(winBetaEntry.threads, [{ id: winThreadId, name: "win-triage" }]);

  // 3. Owner Discord message on mac mentioning <#win-root-channel> -> annotated as <#win-root-channel> (#root-win).
  injectDiscordMessage(workspaceA, {
    id: "mac-owner-mention-win-root",
    channelId: "alpha-channel",
    author: { id: OWNER_ID, username: "Owner" },
    content: `Please check <#${winRootChannelId}> for status`,
  });
  const ownerMsg = await waitFor(
    () => alpha.events.find((e) => e.event === "message" && e.message_id === "mac-owner-mention-win-root"),
    () => `alpha owner message: ${JSON.stringify(alpha.events)}`,
  );
  assert.equal(ownerMsg.content, `Please check <#${winRootChannelId}> (#root-win) for status`);

  // 4. Call agent_request on mac with target "<#win-root-channel>" -> routes to win:root, replies back to mac.
  const sent = await alpha.request("agent_request", {
    target: `<#${winRootChannelId}>`,
    text: "Report Windows root status",
    idempotency_key: "e2e-mention-win-root-1",
  });
  assert.equal(sent.ok, true, JSON.stringify(sent));
  const requestId = sent.result.request_id;

  const receivedOnWinRoot = await waitFor(
    () => winRoot.events.find((e) => e.event === "agent_message" && e.kind === "request" && e.request_id === requestId),
    () => `winRoot request: ${JSON.stringify(winRoot.events)}`,
    10000,
  );
  assert.equal(receivedOnWinRoot.text, "Report Windows root status");
  assert.equal(receivedOnWinRoot.from.project, "alpha");
  assert.equal(receivedOnWinRoot.from.machine, "mac");

  const ackWinRoot = await winRoot.request("agent_message_ack", { delivery_id: receivedOnWinRoot.delivery_id });
  assert.equal(ackWinRoot.ok, true, JSON.stringify(ackWinRoot));

  const replyRes = await winRoot.request("agent_reply", {
    request_id: requestId,
    text: "All Windows services healthy",
    idempotency_key: "e2e-mention-win-root-reply-1",
  });
  assert.equal(replyRes.ok, true, JSON.stringify(replyRes));

  const replyOnAlpha = await waitFor(
    () => alpha.events.find((e) => e.event === "agent_message" && e.kind === "reply" && e.request_id === requestId),
    () => `alpha reply: ${JSON.stringify(alpha.events)}`,
    10000,
  );
  assert.equal(replyOnAlpha.text, "All Windows services healthy");
  assert.equal(replyOnAlpha.from.project, "root");
  assert.equal(replyOnAlpha.from.machine, "win");

  // 5. Disconnect winRoot -> win publishes updated directory -> mac status reflects root_live=false.
  await winRoot.close();
  const statusAfterDisconnect = await waitFor(async () => {
    const res = await runRouterCli(workspaceA, ["status", "--json"]);
    if (res.exitCode !== 0) return null;
    const parsed = JSON.parse(res.stdout);
    return parsed.peer?.directories?.win?.root_live === false ? parsed : null;
  }, () => `mac status reflects win root_live=false after disconnect`, 10000);
  assert.equal(statusAfterDisconnect.peer.directories.win.root_live, false);

  await betaWinThread.close();
  await betaWin.close();
  await alpha.close();
});

test("two-Router E2E grant isolation: restricted mac project sees neither win:root nor ungranted win projects and cannot probe via <#channel_id>", async () => {
  const winRootChannelId = "777666555444333222";
  const secretProjectChannelId = "888777666555444333";
  const winThreadId = "666555444333222111";

  const { workspaceA, workspaceB } = createMacAndWinWorkspaces({
    macTargets: ["win:beta-win"],
    winAccepts: ["mac:alpha"],
    macProjects: {
      restricted: {
        channel_id: "restricted-channel",
        type: "claude",
        transport: "router",
        agent_message_targets: [],
      },
    },
    macExtra: {
      agent_message_policy: { allow_all_local: false, allow_all_peers: false, allow_root: false },
    },
    winExtra: {
      root_channels: [winRootChannelId],
      agent_message_policy: { allow_all_local: false, allow_all_peers: true, allow_root: true },
    },
    winProjects: {
      "secret-win": {
        channel_id: secretProjectChannelId,
        type: "claude",
        transport: "router",
      },
    },
  });

  seedThreads(workspaceA, {
    [winThreadId]: { type: 11, parentId: "beta-win-channel", name: "beta-thread", archived: false },
  });

  writeProjectKey(workspaceA, "alpha", "alpha-key");
  writeProjectKey(workspaceA, "restricted", "restricted-key");
  writeProjectKey(workspaceB, "beta-win", "beta-win-key");
  writeProjectKey(workspaceB, "secret-win", "secret-win-key");
  writeRootKey(workspaceB, "win-root-key");
  await ensureWebhooks(workspaceA, ["alpha", "restricted"]);
  await ensureWebhooks(workspaceB, ["beta-win", "secret-win"]);

  const dirEnv = { CCDM_ROUTER_PEER_DIRECTORY_DEBOUNCE_MS: "50" };
  await startRouter(workspaceA, { env: dirEnv });
  await startRouter(workspaceB, { env: dirEnv });

  const alpha = await connectAgentProject(workspaceA, "alpha", "alpha-key");
  const restricted = await connectAgentProject(workspaceA, "restricted", "restricted-key");
  const winRoot = await connectAgentClient(workspaceB, {
    role: "root",
    key: "win-root-key",
    provider: "claude",
    capabilities: ["agent_messages"],
  });
  const betaWin = await connectAgentProject(workspaceB, "beta-win", "beta-win-key");
  const secretWin = await connectAgentProject(workspaceB, "secret-win", "secret-win-key");
  const betaWinThread = await connectAgentThread(workspaceB, {
    project: "beta-win",
    threadId: winThreadId,
    provider: "codex",
    key: "win-beta-iso-thread-key",
    writeKey: true,
  });

  // Wait until mac has synced win's full directory (root live + 2 live projects).
  await waitFor(async () => {
    const res = await runRouterCli(workspaceA, ["status", "--json"]);
    if (res.exitCode !== 0) return null;
    const dir = JSON.parse(res.stdout).peer?.directories?.win;
    return dir && dir.root_live === true && dir.live_project_count === 2 ? dir : null;
  }, () => `mac synced win directory for isolation test`, 10000);

  // Restricted project has no grants: list_agent_targets is empty and <#channel_id> probes return not_granted without leaking names.
  const restrictedTargets = await restricted.request("agent_targets");
  assert.equal(restrictedTargets.ok, true, JSON.stringify(restrictedTargets));
  assert.deepEqual(restrictedTargets.result.targets, []);

  for (const [label, targetRef] of [
    ["win root", `<#${winRootChannelId}>`],
    ["win secret project", `<#${secretProjectChannelId}>`],
    ["win beta thread", `<#${winThreadId}>`],
  ]) {
    const res = await restricted.request("agent_request", {
      target: targetRef,
      text: `probe ${label}`,
      idempotency_key: `iso-restricted-${label}`,
    });
    assert.equal(res.ok, false, `${label} must be refused`);
    assert.equal(res.error.code, "not_granted", JSON.stringify(res));
    assert.equal(res.error.message.includes("secret-win"), false, res.error.message);
    assert.equal(res.error.message.includes("beta-win"), false, res.error.message);
    assert.equal(res.error.message.includes("win:root"), false, res.error.message);
  }

  // Alpha has an explicit grant to win:beta-win only: sees enriched win:beta-win (with live thread),
  // never sees win:root or win:secret-win, and gets not_granted probing win:secret-win without name leak.
  const alphaTargets = await alpha.request("agent_targets");
  assert.equal(alphaTargets.ok, true, JSON.stringify(alphaTargets));
  assert.deepEqual(
    alphaTargets.result.targets.map((t) => t.project),
    ["win:beta-win"],
  );
  assert.equal(alphaTargets.result.targets[0].channel_live, true);
  assert.deepEqual(alphaTargets.result.targets[0].threads, [{ id: winThreadId, name: "beta-thread" }]);

  const probeSecret = await alpha.request("agent_request", {
    target: `<#${secretProjectChannelId}>`,
    text: "probe secret from alpha",
    idempotency_key: "iso-alpha-secret",
  });
  assert.equal(probeSecret.ok, false);
  assert.equal(probeSecret.error.code, "not_granted");
  assert.equal(probeSecret.error.message.includes("secret-win"), false, probeSecret.error.message);

  const probeRoot = await alpha.request("agent_request", {
    target: `<#${winRootChannelId}>`,
    text: "probe root from alpha",
    idempotency_key: "iso-alpha-root",
  });
  assert.equal(probeRoot.ok, false);
  assert.equal(probeRoot.error.code, "not_granted");
  assert.equal(probeRoot.error.message.includes("win:root"), false, probeRoot.error.message);

  await betaWinThread.close();
  await secretWin.close();
  await betaWin.close();
  await winRoot.close();
  await restricted.close();
  await alpha.close();
});

test("directory publish uses distinct per-publish IDs/nonces across restarts, republishes on machine.label change, and re-reads table after buildLocalDirectory", async () => {
  const posted = [];
  let postCounter = 0;
  const restoreFetch = mockFetch(async (req) => {
    if (req.method === "POST" && req.path.endsWith("/messages")) {
      postCounter += 1;
      posted.push({ path: req.path, body: req.body });
      return { status: 200, body: { id: `pub-${postCounter}`, timestamp: new Date().toISOString() } };
    }
    return { status: 200, body: {} };
  });

  const payloadS1 = {
    root: { enabled: false, live: false, channel_ids: [] },
    projects: [{ project: "alpha", channel_id: "alpha-ch", channel_live: true, threads: [] }],
  };
  let table = makeTable({ machineLabel: "mac", peerChannelId: PEER_CHANNEL_ID });

  // Instance 1 publishes S1, then hot-reloads machine.label -> republishes with new from_machine & distinct nonce.
  const pc1 = createPeerChannel({
    context: { token: MAC_TOKEN, bot: { id: MAC_BOT_ID }, gateway: { state: "ready" } },
    getTable: () => table,
    log: () => {},
    buildLocalDirectory: async () => payloadS1,
    directoryDebounceMs: 10,
  });

  // Instance 2 simulates a Router restart back in state S1 -> must emit a distinct directoryId & nonce.
  const pc2 = createPeerChannel({
    context: { token: MAC_TOKEN, bot: { id: MAC_BOT_ID }, gateway: { state: "ready" } },
    getTable: () => makeTable({ machineLabel: "mac", peerChannelId: PEER_CHANNEL_ID }),
    log: () => {},
    buildLocalDirectory: async () => payloadS1,
    directoryDebounceMs: 10,
  });

  // Instance 3 simulates peerChannelId cleared while buildLocalDirectory() is in flight -> must abort posting.
  let table3 = makeTable({ machineLabel: "mac", peerChannelId: PEER_CHANNEL_ID });
  const pc3 = createPeerChannel({
    context: { token: MAC_TOKEN, bot: { id: MAC_BOT_ID }, gateway: { state: "ready" } },
    getTable: () => table3,
    log: () => {},
    buildLocalDirectory: async () => {
      table3 = makeTable({ machineLabel: "mac", peerChannelId: null });
      return payloadS1;
    },
    directoryDebounceMs: 10,
  });

  try {
    pc1.scheduleDirectoryPublish("s1");
    await waitFor(() => (posted.length >= 1 ? posted : null), () => "pc1 S1 published");
    const first = posted[0];
    const firstParsed = parsePeerMessage(first.body.content);
    assert.equal(firstParsed.envelope.from_machine, "mac");

    // Hot-reload machineLabel with identical payload -> must republish under new label.
    table = makeTable({ machineLabel: "mac-studio", peerChannelId: PEER_CHANNEL_ID });
    pc1.scheduleDirectoryPublish("label-changed");
    await waitFor(() => (posted.length >= 2 ? posted : null), () => "pc1 republished after machine.label change");
    const renamedParsed = parsePeerMessage(posted[1].body.content);
    assert.equal(renamedParsed.envelope.from_machine, "mac-studio");
    assert.notEqual(posted[1].body.nonce, first.body.nonce);

    // Simulated restart publishing identical S1 -> distinct directoryId and distinct nonce!
    pc2.scheduleDirectoryPublish("restart-s1");
    await waitFor(() => (posted.length >= 3 ? posted : null), () => "pc2 S1 published after restart");
    const restartParsed = parsePeerMessage(posted[2].body.content);
    assert.notEqual(restartParsed.envelope.id, firstParsed.envelope.id);
    assert.notEqual(posted[2].body.nonce, first.body.nonce);

    // Table cleared mid-build -> zero posts from pc3.
    const beforePc3 = posted.length;
    pc3.scheduleDirectoryPublish("cleared-mid-build");
    await new Promise((r) => setTimeout(r, 60));
    assert.equal(posted.length, beforePc3, "must not post when peerChannelId disappeared during buildLocalDirectory");
  } finally {
    pc1.close();
    pc2.close();
    pc3.close();
    restoreFetch();
  }
});

test("partial-publish multi-part directory recovery: stale incomplete assembly never poisons a later A -> B -> A publish", async () => {
  const table = makeTable();
  const peerChannel = createPeerChannel({
    context: { token: MAC_TOKEN, bot: { id: MAC_BOT_ID }, gateway: { state: "ready" } },
    getTable: () => table,
    log: () => {},
  });

  try {
    const payloadS1 = makeLargeDirectoryPayload(55);
    const payloadS2 = {
      root: { enabled: false, live: false, channel_ids: [] },
      projects: [{ project: "only-s2", channel_id: "s2-ch", channel_live: true, threads: [] }],
    };

    // 1. Partial multi-part publish of S1 at t1 (part 1 arrives, remaining parts lost).
    const s1Partial = formatPeerDirectoryParts({
      directoryId: "dir-reused-id",
      fromMachine: "win",
      generatedAt: "2026-12-07T03:00:00.000Z",
      payload: payloadS1,
    });
    assert.ok(s1Partial.messages.length >= 3);
    await peerChannel.handleMessage(makeDiscordMsg({
      id: "m-s1-partial-p1",
      content: s1Partial.messages[0],
      createdTimestamp: Date.parse("2026-12-07T03:00:01.000Z"),
    }));
    assert.equal(peerChannel.getPeerDirectory("win"), null);

    // 2. Complete single-part S2 at t2 > t1 lands cleanly.
    const s2Complete = formatPeerDirectoryParts({
      directoryId: "dir-s2-clean",
      fromMachine: "win",
      generatedAt: "2026-12-07T03:01:00.000Z",
      payload: payloadS2,
    });
    await peerChannel.handleMessage(makeDiscordMsg({
      id: "m-s2-complete",
      content: s2Complete.messages[0],
      createdTimestamp: Date.parse("2026-12-07T03:01:01.000Z"),
    }));
    assert.equal(peerChannel.getPeerDirectory("win")?.projects.length, 1);
    assert.equal(peerChannel.getPeerDirectory("win")?.projects[0].project, "only-s2");

    // 3. Complete multi-part S1 at t3 > t2 (even if sharing the same directoryId) replaces stale assembly and lands!
    const s1Retry = formatPeerDirectoryParts({
      directoryId: "dir-reused-id",
      fromMachine: "win",
      generatedAt: "2026-12-07T03:02:00.000Z",
      payload: payloadS1,
    });
    const t3Base = Date.parse("2026-12-07T03:02:01.000Z");
    for (let i = 0; i < s1Retry.messages.length; i += 1) {
      await peerChannel.handleMessage(makeDiscordMsg({
        id: `m-s1-retry-p${i + 1}`,
        content: s1Retry.messages[i],
        createdTimestamp: t3Base + i,
      }));
    }

    const finalDir = peerChannel.getPeerDirectory("win");
    assert.ok(finalDir);
    assert.equal(finalDir.generated_at, "2026-12-07T03:02:00.000Z");
    assert.equal(finalDir.projects.length, 55);
  } finally {
    peerChannel.close();
  }
});
