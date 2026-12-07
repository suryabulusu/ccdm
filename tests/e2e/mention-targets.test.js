import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { createRequire } from "node:module";

import { injectDiscordMessage } from "./support/bridge.js";
import {
  PEER_CHANNEL_ID,
  WIN_BOT_ID,
  connectAgentProject,
  createMacAndWinWorkspaces,
  ensureWebhooks,
} from "./support/peer.js";
import {
  OWNER_ID,
  createRouterWorkspace,
  rawRouterSocket,
  routerWithWebhooks,
  seedThreads,
  startRouter,
  waitFor,
  writeProjectKey,
  writeRootKey,
  writeThreadKey,
} from "./support/router.js";
import { updateState } from "./support/state.js";
import { cleanup, registerTeardownCallback } from "./support/teardown.js";

const require = createRequire(import.meta.url);
const { annotateChannelMentions } = require("../../scripts/router/inbound.js");
const { createAgentMessages } = require("../../scripts/router/agent-messages/index.js");
const { buildRoutingTable } = require("../../scripts/router/registry.js");
const { AGENT_MESSAGE_TOOLS, formatAgentTargets } = require("../../scripts/agent-messages-session.js");

test.afterEach(cleanup);

async function rawClient(workspace, hello) {
  const socket = await rawRouterSocket(workspace);
  socket.send({ type: "hello", v: 1, ...hello });
  const answer = await waitFor(
    () => socket.frames.find((frame) => frame.type === "hello_ok" || frame.type === "hello_error"),
    () => `${hello.role} hello: ${JSON.stringify(socket.frames)}`,
  );
  let requests = 0;
  return {
    ...socket,
    hello: answer,
    get events() { return socket.frames.filter((frame) => frame.type === "event"); },
    async request(op, args = {}, timeoutMs = 5000) {
      const id = `request-${++requests}`;
      socket.send({ type: "request", id, op, args });
      return waitFor(
        () => socket.frames.find((frame) => frame.type === "response" && frame.id === id),
        () => `${op} response: ${JSON.stringify(socket.frames)}`,
        timeoutMs,
      );
    },
  };
}

function makeTempDir(prefix = "ccdm-mention-targets-") {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  registerTeardownCallback(() => fs.rmSync(dir, { recursive: true, force: true }));
  return dir;
}

test("annotateChannelMentions resolves cached and fetched channel names, avoids double annotation, caches lookups, and ignores guests/commands", async () => {
  const fetchCalls = [];
  const cacheMap = new Map([
    ["111", { id: "111", name: "alpha-chan" }],
    ["dollar", { id: "dollar", name: "cost-$&-$$" }],
  ]);
  const fetchMap = new Map([
    ["222", { id: "222", name: "win-root" }],
    ["empty", { id: "empty", name: "   " }],
  ]);
  const client = {
    channels: {
      cache: { get: (id) => cacheMap.get(id) },
      fetch: async (id) => {
        fetchCalls.push(id);
        if (id === "throws") throw new Error("Missing Access");
        return fetchMap.get(id) ?? null;
      },
    },
  };

  // Owner message: cached + fetched + missing + dollar chars.
  const ownerEvent = {
    event: "message",
    author: { id: OWNER_ID, name: "Owner", is_owner: true },
    content: "Check <#111>, <#222>, <#222>, <#dollar>, <#empty>, <#missing>, and <#throws>",
  };
  const annotated = await annotateChannelMentions(ownerEvent, client);
  assert.equal(
    annotated.content,
    "Check <#111> (#alpha-chan), <#222> (#win-root), <#222> (#win-root), <#dollar> (#cost-$&-$$), <#empty>, <#missing>, and <#throws>",
  );
  assert.deepEqual(fetchCalls, ["222", "empty", "missing", "throws"]);

  // Second pass with same IDs reuses positive & negative fallback cache (zero extra fetch calls).
  const second = await annotateChannelMentions({
    event: "message",
    author: { id: OWNER_ID, name: "Owner", is_owner: true },
    content: "Again <#222> and <#missing> and <#throws>",
  }, client);
  assert.equal(second.content, "Again <#222> (#win-root) and <#missing> and <#throws>");
  assert.deepEqual(fetchCalls, ["222", "empty", "missing", "throws"]);

  // Already-annotated mentions are not double-annotated; unannotated repeat in same message IS annotated.
  const already = await annotateChannelMentions({
    event: "message",
    author: { id: OWNER_ID, name: "Owner", is_owner: true },
    content: "Keep <#111> (#alpha-chan) intact, annotate <#111>",
  }, client);
  assert.equal(already.content, "Keep <#111> (#alpha-chan) intact, annotate <#111> (#alpha-chan)");

  // Guest messages are NEVER annotated.
  const guestEvent = {
    event: "message",
    author: { id: "guest-1", name: "Guest", is_owner: false },
    content: "Probe <#111> and <#222>",
  };
  assert.strictEqual(await annotateChannelMentions(guestEvent, client), guestEvent);

  // Non-message events (commands) are NEVER annotated.
  const cmdEvent = {
    event: "command",
    author: { id: OWNER_ID, name: "Owner", is_owner: true },
    content: "/pause <#111>",
  };
  assert.strictEqual(await annotateChannelMentions(cmdEvent, client), cmdEvent);
});

test("Router E2E: annotates <#channel_id> for owner messages to sessions/threads/root, never for guests, observer, or supervisor", async () => {
  const workspace = createRouterWorkspace({
    discord_user_id: OWNER_ID,
    guild_id: "guild-id",
    root_channels: ["root-channel"],
    projects: {
      alpha: {
        channel_id: "alpha-channel",
        type: "claude",
        transport: "router",
        guest_user_ids: ["guest-1"],
      },
      beta: {
        channel_id: "beta-channel",
        type: "codex",
        transport: "router",
      },
    },
  });
  updateState(workspace.stateDir, (state) => {
    state.fixtures.discord.channels = [
      { id: "root-channel", name: "root-ops", type: 0 },
      { id: "alpha-channel", name: "alpha-proj", type: 0 },
      { id: "beta-channel", name: "beta-proj", type: 0 },
      { id: "secret-channel", name: "private-vault", type: 0 },
    ];
    state.fixtures.discord.channelCacheMiss = true;
    state.fixtures.discord.missingChannels = ["missing-chan"];
  });
  seedThreads(workspace, {
    "alpha-thread": { type: 11, parentId: "alpha-channel", name: "alpha-work" },
  });
  writeProjectKey(workspace, "alpha", "alpha-key");
  writeThreadKey(workspace, "alpha-thread", "alpha-thread-key");
  writeRootKey(workspace, "root-key");
  const keysDir = path.join(workspace.routerStateDir, "keys");
  fs.mkdirSync(keysDir, { recursive: true, mode: 0o700 });
  fs.writeFileSync(path.join(keysDir, ".observer.key"), "observer-key\n", { mode: 0o600 });
  fs.writeFileSync(path.join(keysDir, ".supervisor.key"), "supervisor-key\n", { mode: 0o600 });
  await routerWithWebhooks(workspace, ["alpha", "beta"]);

  const alpha = await connectAgentProject(workspace, "alpha", "alpha-key");
  const alphaThread = await rawClient(workspace, {
    role: "thread",
    project: "alpha",
    thread_id: "alpha-thread",
    provider: "claude",
    key: "alpha-thread-key",
    capabilities: ["agent_messages"],
  });
  assert.equal(alphaThread.hello.type, "hello_ok");
  const root = await rawClient(workspace, { role: "root", key: "root-key", provider: "claude" });
  assert.equal(root.hello.type, "hello_ok");
  const observer = await rawClient(workspace, { role: "observer", key: "observer-key" });
  assert.equal(observer.hello.type, "hello_ok");
  const supervisor = await rawClient(workspace, { role: "supervisor", key: "supervisor-key" });
  assert.equal(supervisor.hello.type, "hello_ok");

  // 1. Owner message in alpha channel -> annotated for alpha session, raw for observer.
  injectDiscordMessage(workspace, {
    id: "m-owner-chan",
    channelId: "alpha-channel",
    author: { id: OWNER_ID, username: "owner" },
    content: "Ask <#beta-channel>, keep <#beta-channel> (#beta-proj), skip <#missing-chan>",
  });
  const alphaMsg = await waitFor(
    () => alpha.events.find((e) => e.event === "message" && e.message_id === "m-owner-chan"),
    () => `alpha owner msg: ${JSON.stringify(alpha.events)}`,
  );
  assert.equal(
    alphaMsg.content,
    "Ask <#beta-channel> (#beta-proj), keep <#beta-channel> (#beta-proj), skip <#missing-chan>",
  );
  const obsChanMsg = await waitFor(
    () => observer.events.find((e) => e.event === "message" && e.message_id === "m-owner-chan"),
    () => `observer chan msg: ${JSON.stringify(observer.events)}`,
  );
  assert.equal(
    obsChanMsg.content,
    "Ask <#beta-channel>, keep <#beta-channel> (#beta-proj), skip <#missing-chan>",
  );

  // 2. Guest message in alpha channel -> NOT annotated (cannot probe private channel names).
  injectDiscordMessage(workspace, {
    id: "m-guest-chan",
    channelId: "alpha-channel",
    author: { id: "guest-1", username: "guest" },
    content: "What is <#secret-channel>?",
  });
  const guestDelivered = await waitFor(
    () => alpha.events.find((e) => e.event === "message" && e.message_id === "m-guest-chan"),
    () => `alpha guest msg: ${JSON.stringify(alpha.events)}`,
  );
  assert.equal(guestDelivered.content, "What is <#secret-channel>?");

  // 3. Owner message in thread -> annotated for thread session, raw for supervisor and observer.
  injectDiscordMessage(workspace, {
    id: "m-owner-thread",
    channelId: "alpha-thread",
    author: { id: OWNER_ID, username: "owner" },
    content: "Sync with <#beta-channel>",
  });
  const threadDelivered = await waitFor(
    () => alphaThread.events.find((e) => e.event === "message" && e.message_id === "m-owner-thread"),
    () => `thread owner msg: ${JSON.stringify(alphaThread.events)}`,
  );
  assert.equal(threadDelivered.content, "Sync with <#beta-channel> (#beta-proj)");
  const supMsg = await waitFor(
    () => supervisor.events.find((e) => e.event === "thread_message" && e.message_id === "m-owner-thread"),
    () => `supervisor msg: ${JSON.stringify(supervisor.events)}`,
  );
  assert.equal(supMsg.content, "Sync with <#beta-channel>");
  const obsThreadMsg = await waitFor(
    () => observer.events.find((e) => e.event === "message" && e.message_id === "m-owner-thread"),
    () => `observer thread msg: ${JSON.stringify(observer.events)}`,
  );
  assert.equal(obsThreadMsg.content, "Sync with <#beta-channel>");

  // 4. Owner message in root channel -> annotated for root session.
  injectDiscordMessage(workspace, {
    id: "m-owner-root",
    channelId: "root-channel",
    author: { id: OWNER_ID, username: "owner" },
    content: "Restart <#alpha-channel>",
  });
  const rootDelivered = await waitFor(
    () => root.events.find((e) => e.event === "message" && e.message_id === "m-owner-root"),
    () => `root owner msg: ${JSON.stringify(root.events)}`,
  );
  assert.equal(rootDelivered.content, "Restart <#alpha-channel> (#alpha-proj)");
});

test("buildLocalDirectorySnapshot, peer-directory listTargets (mesh + explicit grants), and channel-ref resolveTarget for peer/local targets", async () => {
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async () => new Response(JSON.stringify({ id: "mock-msg-1", timestamp: new Date().toISOString() }), {
    status: 200,
    headers: { "content-type": "application/json" },
  });
  registerTeardownCallback(() => { globalThis.fetch = originalFetch; });
  const stateDir = makeTempDir();
  let currentTable = buildRoutingTable({
    discord_user_id: OWNER_ID,
    guild_id: "guild-id",
    root_channels: ["100000000000000001"],
    machine: { label: "mac" },
    peer_channel_id: PEER_CHANNEL_ID,
    peers: { win: { bot_user_id: WIN_BOT_ID } },
    agent_message_policy: { allow_all_local: true, allow_all_peers: true, allow_root: true },
    projects: {
      alpha: {
        channel_id: "100000000000000002",
        type: "claude",
        transport: "router",
        path: "/secret/local/alpha",
        guest_user_ids: ["secret-guest-id"],
      },
      beta: {
        channel_id: "100000000000000003",
        type: "codex",
        transport: "router",
        path: "/secret/local/beta",
      },
      "beta-win": {
        channel_id: "200000000000000002",
        type: "codex",
        transport: "router",
        path: "remote:win:C:\\beta-win",
      },
    },
  });

  const alphaListener = {
    role: "project",
    route: currentTable.projects.get("alpha"),
    keyFingerprint: "fp-alpha",
    capabilities: new Set(["agent_messages"]),
  };
  const betaListener = {
    role: "project",
    route: currentTable.projects.get("beta"),
    keyFingerprint: "fp-beta",
    capabilities: new Set(["agent_messages"]),
  };
  const betaThreadListener = {
    role: "thread",
    route: { project: "beta", type: "codex", channel_id: "100000000000000031", thread_id: "100000000000000031" },
    keyFingerprint: "fp-beta-thread",
    capabilities: new Set(["agent_messages"]),
  };
  const rootListener = {
    role: "root",
    route: { project: "root", type: "claude", channel_id: "100000000000000001" },
    keyFingerprint: "fp-root",
    capabilities: new Set(["agent_messages"]),
  };

  let mockPeerDir = null;
  let mockPeerLookup = new Map();
  const fakePeerChannel = {
    discordNowMs: () => Date.now(),
    isReady: () => true,
    getPeerDirectory: (label) => (label === "win" ? mockPeerDir : null),
    lookupPeerChannel: (channelId) => mockPeerLookup.get(String(channelId)) ?? null,
    postRequest: async () => ({ parts: [] }),
    close: () => {},
  };

  const fakeDiscord = {
    client: {
      user: { id: "mac-bot-id" },
      channels: {
        fetch: async (id) => {
          if (id === "100000000000000031") {
            return { id, type: 11, parentId: "100000000000000003", name: "beta-work", archived: false };
          }
          return null;
        },
      },
    },
  };

  const manager = createAgentMessages({
    stateDir,
    context: { discord: fakeDiscord, bot: { id: "mac-bot-id" }, token: "fake-token" },
    getTable: () => currentTable,
    peerChannel: fakePeerChannel,
    findListener: (conv) => {
      if (conv.project === "root") return rootListener;
      if (conv.thread_id === "100000000000000031") return betaThreadListener;
      if (conv.project === "alpha") return alphaListener;
      if (conv.project === "beta") return betaListener;
      return null;
    },
    listThreadListeners: (project) => (project === "beta" ? [betaThreadListener] : []),
    deliver: () => true,
    log: () => {},
  });
  registerTeardownCallback(() => manager.close());
  await manager.load();

  // 1. buildLocalDirectorySnapshot excludes remote: projects, secrets, paths, guest IDs.
  const snapshot = await manager.buildLocalDirectorySnapshot();
  assert.deepEqual(snapshot, {
    root: {
      enabled: true,
      live: true,
      channel_ids: ["100000000000000001"],
    },
    projects: [
      { project: "alpha", channel_id: "100000000000000002", channel_live: true, threads: [] },
      {
        project: "beta",
        channel_id: "100000000000000003",
        channel_live: true,
        threads: [{ id: "100000000000000031", name: "beta-work" }],
      },
    ],
  });
  const snapshotJson = JSON.stringify(snapshot);
  assert.equal(snapshotJson.includes("secret-guest-id"), false);
  assert.equal(snapshotJson.includes("/secret/local"), false);
  assert.equal(snapshotJson.includes("beta-win"), false);

  // When allow_root is false, buildLocalDirectorySnapshot omits root channel_ids and sets live=false.
  const prevTable = currentTable;
  currentTable = {
    ...prevTable,
    agentMessagePolicy: { ...prevTable.agentMessagePolicy, allow_root: false },
  };
  const noRootSnapshot = await manager.buildLocalDirectorySnapshot();
  assert.deepEqual(noRootSnapshot.root, { enabled: false, live: false, channel_ids: [] });
  currentTable = prevTable;

  const makeCtx = (session) => ({
    table: currentTable,
    session,
    bot: { id: "mac-bot-id" },
    discord: fakeDiscord,
  });

  // 2. listTargets without peer directory: explicitly includes win:root and win:* when allow_all_peers + allow_root.
  const noDirTargets = await manager.targets(makeCtx(alphaListener));
  assert.deepEqual(
    noDirTargets.targets.find((t) => t.project === "win:root"),
    { project: "win:root", peer: true, machine: "win", is_root: true },
  );
  assert.deepEqual(
    noDirTargets.targets.find((t) => t.project === "win:*"),
    { project: "win:*", peer: true, machine: "win", wildcard: true },
  );

  // 3. listTargets with peer directory: includes peer projects + threads + directory-backed win:root + win:*.
  mockPeerDir = {
    machine: "win",
    generated_at: "2026-12-07T00:00:00.000Z",
    updated_at: "2026-12-07T00:00:01.000Z",
    root: { enabled: true, live: true, channel_ids: ["200000000000000001"] },
    projects: [
      {
        project: "beta-win",
        channel_id: "200000000000000002",
        channel_live: true,
        threads: [{ id: "200000000000000021", name: "win-fix" }],
      },
      {
        project: "secret-win",
        channel_id: "200000000000000003",
        channel_live: false,
        threads: [],
      },
    ],
  };
  mockPeerLookup = new Map([
    ["200000000000000001", { machine: "win", project: "root", is_root: true }],
    ["200000000000000002", { machine: "win", project: "beta-win" }],
    ["200000000000000021", { machine: "win", project: "beta-win", thread: "200000000000000021" }],
    ["200000000000000003", { machine: "win", project: "secret-win" }],
  ]);

  const withDirTargets = await manager.targets(makeCtx(alphaListener));
  assert.deepEqual(
    withDirTargets.targets.find((t) => t.project === "win:beta-win"),
    {
      project: "win:beta-win",
      peer: true,
      machine: "win",
      channel_live: true,
      threads: [{ id: "200000000000000021", name: "win-fix" }],
    },
  );
  assert.deepEqual(
    withDirTargets.targets.find((t) => t.project === "win:root"),
    {
      project: "win:root",
      peer: true,
      machine: "win",
      is_root: true,
      channel_live: true,
      threads: [],
    },
  );
  assert.ok(withDirTargets.targets.some((t) => t.project === "win:secret-win"));
  assert.ok(withDirTargets.targets.some((t) => t.project === "win:*" && t.wildcard === true));

  // If peer directory says root.enabled is false, win:root is omitted even when local allow_root is true.
  mockPeerDir.root.enabled = false;
  const noWinRootTargets = await manager.targets(makeCtx(alphaListener));
  assert.equal(noWinRootTargets.targets.some((t) => t.project === "win:root"), false);
  mockPeerDir.root.enabled = true;

  // 4. Explicit per-project peer grants (allow_all_peers: false): enriches granted win:beta-win, NEVER leaks secret-win or win:root!
  currentTable = buildRoutingTable({
    discord_user_id: OWNER_ID,
    guild_id: "guild-id",
    root_channels: ["100000000000000001"],
    machine: { label: "mac" },
    peer_channel_id: PEER_CHANNEL_ID,
    peers: { win: { bot_user_id: WIN_BOT_ID } },
    agent_message_policy: { allow_all_local: false, allow_all_peers: false, allow_root: false },
    projects: {
      alpha: {
        channel_id: "100000000000000002",
        type: "claude",
        transport: "router",
        agent_message_targets: ["win:beta-win"],
      },
      beta: {
        channel_id: "100000000000000003",
        type: "codex",
        transport: "router",
      },
      "beta-win": {
        channel_id: "200000000000000002",
        type: "codex",
        transport: "router",
        path: "remote:win:C:\\beta-win",
      },
    },
  });
  alphaListener.route = currentTable.projects.get("alpha");

  const explicitTargets = await manager.targets(makeCtx(alphaListener));
  assert.deepEqual(explicitTargets.targets, [
    {
      project: "win:beta-win",
      peer: true,
      machine: "win",
      channel_live: true,
      threads: [{ id: "200000000000000021", name: "win-fix" }],
    },
  ]);

  // Ungranted peer channel mention returns standard not_granted WITHOUT leaking private peer project name!
  await assert.rejects(
    () => manager.request(makeCtx(alphaListener), {
      target: "<#200000000000000003>",
      text: "Probe ungranted peer project",
      idempotency_key: "ungranted-peer-ch-1",
    }),
    (err) => {
      assert.equal(err.code, "not_granted");
      assert.equal(err.message.includes("secret-win"), false, err.message);
      assert.match(err.message, /list_agent_targets/);
      assert.match(err.message, /<label>:root/);
      return true;
    },
  );

  // Granted peer project resolved via <#channel_id> even though local registry has a remote: entry for that channel_id!
  const peerByMention = await manager.request(makeCtx(alphaListener), {
    target: "<#200000000000000002>",
    text: "Hello peer via mention",
    idempotency_key: "granted-peer-mention-1",
  });
  assert.ok(peerByMention.request_id);

  // Granted peer thread resolved via Discord URL.
  const peerThreadByUrl = await manager.request(makeCtx(alphaListener), {
    target: "https://discord.com/channels/guild-id/200000000000000021",
    text: "Hello peer thread via URL",
    idempotency_key: "granted-peer-thread-url-1",
  });
  assert.ok(peerThreadByUrl.request_id);

  // Peer root denied while allow_root/allow_all_peers are false (no leak).
  await assert.rejects(
    () => manager.request(makeCtx(alphaListener), {
      target: "<#200000000000000001>",
      text: "Peer root denied",
      idempotency_key: "peer-root-denied-1",
    }),
    (err) => err.code === "not_granted" && !err.message.includes("win:root"),
  );

  // Enable allow_all_peers + allow_root -> <#win-root-channel> resolves to win:root!
  currentTable = buildRoutingTable({
    discord_user_id: OWNER_ID,
    guild_id: "guild-id",
    root_channels: ["100000000000000001"],
    machine: { label: "mac" },
    peer_channel_id: PEER_CHANNEL_ID,
    peers: { win: { bot_user_id: WIN_BOT_ID } },
    agent_message_policy: { allow_all_local: true, allow_all_peers: true, allow_root: true },
    projects: {
      alpha: { channel_id: "100000000000000002", type: "claude", transport: "router" },
      beta: { channel_id: "100000000000000003", type: "codex", transport: "router" },
    },
  });
  alphaListener.route = currentTable.projects.get("alpha");

  const peerRootByMention = await manager.request(makeCtx(alphaListener), {
    target: "<#200000000000000001>",
    text: "Hello win root via mention",
    idempotency_key: "peer-root-mention-1",
  });
  assert.ok(peerRootByMention.request_id);

  const peerRootByUrl = await manager.request(makeCtx(alphaListener), {
    target: "https://discord.com/channels/guild-id/200000000000000001",
    text: "Hello win root via URL",
    idempotency_key: "peer-root-url-1",
  });
  assert.ok(peerRootByUrl.request_id);

  const ledgerLines = fs.readFileSync(path.join(stateDir, "agent-messages.jsonl"), "utf8")
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
  const byId = (id) => ledgerLines.find((rec) => rec.type === "request" && rec.request_id === id);

  assert.equal(byId(peerByMention.request_id)?.to?.machine, "win");
  assert.equal(byId(peerByMention.request_id)?.to?.project, "beta-win");
  assert.equal(byId(peerThreadByUrl.request_id)?.to?.machine, "win");
  assert.equal(byId(peerThreadByUrl.request_id)?.to?.project, "beta-win");
  assert.equal(byId(peerThreadByUrl.request_id)?.to?.thread, "200000000000000021");
  assert.equal(byId(peerRootByMention.request_id)?.to?.machine, "win");
  assert.equal(byId(peerRootByMention.request_id)?.to?.project, "root");
  assert.equal(byId(peerRootByUrl.request_id)?.to?.machine, "win");
  assert.equal(byId(peerRootByUrl.request_id)?.to?.project, "root");

  manager.close();
});

test("Router E2E: send_agent_request resolves <#channel_id>, Discord channel URLs, and bare snowflakes to local root/project, gives hint on unknown IDs, and lists win:root", async () => {
  const { workspaceA } = createMacAndWinWorkspaces({
    macTargets: null,
    winAccepts: null,
    macExtra: {
      root_channels: ["300000000000000001"],
      agent_message_policy: { allow_all_local: true, allow_all_peers: true, allow_root: true },
    },
    macProjects: {
      alpha: { channel_id: "300000000000000002", type: "claude", transport: "router" },
      beta: { channel_id: "300000000000000003", type: "codex", transport: "router" },
    },
  });
  writeProjectKey(workspaceA, "alpha", "alpha-key");
  writeProjectKey(workspaceA, "beta", "beta-key");
  writeRootKey(workspaceA, "mac-root-key");
  await ensureWebhooks(workspaceA, ["alpha", "beta"]);
  await startRouter(workspaceA);

  const alpha = await connectAgentProject(workspaceA, "alpha", "alpha-key");
  const beta = await connectAgentProject(workspaceA, "beta", "beta-key");
  const macRoot = await rawClient(workspaceA, {
    role: "root",
    key: "mac-root-key",
    provider: "claude",
    capabilities: ["agent_messages"],
  });
  assert.equal(macRoot.hello.type, "hello_ok");

  // 1. list_agent_targets explicitly includes win:root (even before peer directory sync) and win:*.
  const targetsRes = await alpha.request("agent_targets");
  assert.equal(targetsRes.ok, true, JSON.stringify(targetsRes));
  assert.deepEqual(
    targetsRes.result.targets.find((t) => t.project === "win:root"),
    { project: "win:root", peer: true, machine: "win", is_root: true },
  );
  assert.deepEqual(
    targetsRes.result.targets.find((t) => t.project === "win:*"),
    { project: "win:*", peer: true, machine: "win", wildcard: true },
  );

  // 2. <#beta-channel>, channel URL, and bare snowflake all resolve to local beta!
  const byMention = await alpha.request("agent_request", {
    target: "<#300000000000000003>",
    text: "Ping beta via mention",
    idempotency_key: "local-mention-beta",
  });
  assert.equal(byMention.ok, true, JSON.stringify(byMention));
  await waitFor(
    () => beta.events.find((e) => e.event === "agent_message" && e.request_id === byMention.result.request_id),
    () => `beta mention delivery: ${JSON.stringify(beta.events)}`,
  );

  const byUrl = await alpha.request("agent_request", {
    target: "https://discord.com/channels/guild-id/300000000000000003",
    text: "Ping beta via channel URL",
    idempotency_key: "local-url-beta",
  });
  assert.equal(byUrl.ok, true, JSON.stringify(byUrl));
  await waitFor(
    () => beta.events.find((e) => e.event === "agent_message" && e.request_id === byUrl.result.request_id),
    () => `beta url delivery: ${JSON.stringify(beta.events)}`,
  );

  const bySnowflake = await alpha.request("agent_request", {
    target: "300000000000000003",
    text: "Ping beta via bare snowflake",
    idempotency_key: "local-snowflake-beta",
  });
  assert.equal(bySnowflake.ok, true, JSON.stringify(bySnowflake));
  await waitFor(
    () => beta.events.find((e) => e.event === "agent_message" && e.request_id === bySnowflake.result.request_id),
    () => `beta snowflake delivery: ${JSON.stringify(beta.events)}`,
  );

  // 3. <#root-channel> and root channel URL resolve to local root!
  const rootByMention = await alpha.request("agent_request", {
    target: "<#300000000000000001>",
    text: "Ping root via mention",
    idempotency_key: "local-mention-root",
  });
  assert.equal(rootByMention.ok, true, JSON.stringify(rootByMention));
  await waitFor(
    () => macRoot.events.find((e) => e.event === "agent_message" && e.request_id === rootByMention.result.request_id),
    () => `root mention delivery: ${JSON.stringify(macRoot.events)}`,
  );

  const rootByUrl = await alpha.request("agent_request", {
    target: "https://discord.com/channels/guild-id/300000000000000001",
    text: "Ping root via channel URL",
    idempotency_key: "local-url-root",
  });
  assert.equal(rootByUrl.ok, true, JSON.stringify(rootByUrl));
  await waitFor(
    () => macRoot.events.find((e) => e.event === "agent_message" && e.request_id === rootByUrl.result.request_id),
    () => `root url delivery: ${JSON.stringify(macRoot.events)}`,
  );

  // 4. Unknown channel mention, URL, and snowflake return not_granted with actionable hint.
  for (const [key, unknownTarget] of [
    ["unknown-mention", "<#999999999999999999>"],
    ["unknown-url", "https://discord.com/channels/guild-id/999999999999999999"],
    ["unknown-snowflake", "999999999999999999"],
  ]) {
    const res = await alpha.request("agent_request", {
      target: unknownTarget,
      text: "Should fail with hint",
      idempotency_key: key,
    });
    assert.equal(res.ok, false, `${key} should fail`);
    assert.equal(res.error.code, "not_granted");
    assert.match(res.error.message, /list_agent_targets/);
    assert.match(res.error.message, /<project>/);
    assert.match(res.error.message, /\broot\b/);
    assert.match(res.error.message, /<label>:<project>/);
    assert.match(res.error.message, /<label>:root/);
  }
});

test("agent-messages-session: target description and formatAgentTargets cover root, <label>:root, channel mentions/links, and directory-backed peers", () => {
  const desc = AGENT_MESSAGE_TOOLS.send_agent_request.properties.target.description;
  assert.match(desc, /\broot\b/);
  assert.match(desc, /<label>:root/);
  assert.match(desc, /<#channel_id>/);
  assert.match(desc, /Discord channel or thread link/i);
  assert.match(desc, /<label>:<project>/);
  assert.match(desc, /<label>:<project>\/<thread id>/);
  assert.match(desc, /<label>:<project>\/<thread name>/);
  assert.match(desc, /No label means local\./);

  const formatted = formatAgentTargets({
    targets: [
      { project: "alpha", channel_live: true, threads: [{ id: "t-local", name: "local-work" }] },
      { project: "win:beta-win", peer: true, machine: "win", channel_live: true, threads: [{ id: "t-win", name: "win-fix" }] },
      { project: "win:root", peer: true, machine: "win", is_root: true, channel_live: false, threads: [] },
      { project: "linux:static-proj", peer: true, machine: "linux" },
      { project: "win:*", peer: true, machine: "win", wildcard: true },
    ],
  });
  assert.equal(
    formatted,
    [
      "alpha (channel: live)",
      "  - alpha/t-local (local-work)",
      "win:beta-win (Peer Machine · channel: live)",
      "  - win:beta-win/t-win (win-fix)",
      "win:root (Peer Machine · channel: offline)",
      "linux:static-proj (Peer Machine)",
      "win:* (Peer Machine — any project; specify win:<project> or win:<project>/<thread>)",
    ].join("\n"),
  );
});
