import assert from "node:assert/strict";
import { createRequire } from "node:module";
import test from "node:test";

import {
  MAC_BOT_ID,
  MAC_TOKEN,
  PEER_CHANNEL_ID,
  WIN_BOT_ID,
  WIN_TOKEN,
  createMacAndWinWorkspaces,
  ensureWebhooks,
  reactionsByTokenOn,
} from "./support/peer.js";
import {
  OWNER_ID,
  runRouterCli,
  startRouter,
  waitFor,
  writeProjectKey,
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
    assert.equal(parsed1.envelope.id, `dir-${expectedHash.slice(0, 12)}`);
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
