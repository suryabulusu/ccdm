"use strict";

// Peer Channel owner (ADR 0010): posts and receives Agent Requests (and later
// replies, marks, and catch-up) in the shared Discord Peer Channel.
const crypto = require("node:crypto");
const { envMs } = require("../deadlines.js");
const { DiscordError, discordRequest, onDiscordResponse, withDeadline } = require("../discord-rest.js");
const { peerLabelForBot } = require("../registry.js");
const {
  formatPeerDirectoryParts,
  formatPeerReplyParts,
  formatPeerRequestParts,
  isValidDirectoryEnvelope,
  isValidReplyEnvelope,
  isValidRequestEnvelope,
  parsePeerMessage,
  sha256Hex,
  stripPartEnd,
  validateDirectoryPayload,
} = require("./envelope.js");

const ALLOWED_MENTIONS = Object.freeze({ parse: [] });
const DEFAULT_DIRECTORY_DEBOUNCE_MS = 5000;
const DIRECTORY_FALLBACK_FETCH_LIMIT = 50;
const DISCORD_EPOCH_MS = 1420070400000n;
const DISCORD_UNKNOWN_CHANNEL = 10003;
const DISCORD_UNKNOWN_MESSAGE = 10008;
const DEFAULT_MINUTE_MS = 60000;
const MAX_TIMEOUT_MINUTES = 120;
const MAX_PRE_EXPIRY_PAGES = 10;
const MAX_CATCH_UP_PAGES = 100;
const HISTORY_PAGE_LIMIT = 100;
const MIN_RETRY_MS = 25;
const INITIAL_RETRY_CAP_MS = 250;
const MAX_RETRY_CAP_MS = 15000;
const PEER_MARK_TAKEN = "📥";
const PEER_MARK_NOT_ACCEPTED = "🚫";
const PEER_MARK_UNKNOWN_TARGET = "❓";
const PEER_MARK_AMBIGUOUS_TARGET = "🔀";
const PEER_MARK_TARGET_OFFLINE = "💤";
const PEER_MARK_TARGET_CLOSED = "🔒";
const PEER_MARK_TEXT_TOO_LONG = "📏";
const PEER_MARK_DEPTH_EXCEEDED = "🪜";
const PEER_MARK_FAILED = "⚠️";

const normalizeEmoji = emoji => emoji.replace(/[\ufe0e\ufe0f]/g, "");

const PEER_REFUSAL_MARKS = new Map([
  [normalizeEmoji(PEER_MARK_NOT_ACCEPTED), "not_accepted"],
  [normalizeEmoji(PEER_MARK_UNKNOWN_TARGET), "unknown_target"],
  [normalizeEmoji(PEER_MARK_AMBIGUOUS_TARGET), "ambiguous_target"],
  [normalizeEmoji(PEER_MARK_TARGET_OFFLINE), "target_offline"],
  [normalizeEmoji(PEER_MARK_TARGET_CLOSED), "target_closed"],
  [normalizeEmoji(PEER_MARK_TEXT_TOO_LONG), "text_too_long"],
  [normalizeEmoji(PEER_MARK_DEPTH_EXCEEDED), "depth_exceeded"],
  [normalizeEmoji(PEER_MARK_FAILED), "request_failed"],
]);

const PEER_MARK_FOR_REFUSAL_CODE = new Map([
  ["not_accepted", PEER_MARK_NOT_ACCEPTED],
  ["unknown_target", PEER_MARK_UNKNOWN_TARGET],
  ["ambiguous_target", PEER_MARK_AMBIGUOUS_TARGET],
  ["target_offline", PEER_MARK_TARGET_OFFLINE],
  ["target_closed", PEER_MARK_TARGET_CLOSED],
  ["text_too_long", PEER_MARK_TEXT_TOO_LONG],
  ["depth_exceeded", PEER_MARK_DEPTH_EXCEEDED],
  ["request_failed", PEER_MARK_FAILED],
]);

function refusalCodeForPeerMark(emoji) {
  if (typeof emoji !== "string" || !emoji) return null;
  return PEER_REFUSAL_MARKS.get(normalizeEmoji(emoji)) ?? null;
}

function peerMarkForRefusalCode(code) {
  if (typeof code !== "string" || !code) return null;
  return PEER_MARK_FOR_REFUSAL_CODE.get(code) ?? null;
}

function minuteMs(env = process.env) {
  return envMs("CCDM_ROUTER_AGENT_MESSAGE_MINUTE_MS", DEFAULT_MINUTE_MS, { env });
}

// Discord 4xx (except 408 Request Timeout and 429 Too Many Requests) is a
// permanent refusal (e.g., 404 Unknown Channel, 403 Missing Permissions).
function isPermanentDiscordFailure(error) {
  return error instanceof DiscordError
    && error.status >= 400
    && error.status < 500
    && error.status !== 408
    && error.status !== 429;
}

function extractTimestampMs(message) {
  if (typeof message?.createdTimestamp === "number" && Number.isFinite(message.createdTimestamp)) {
    return message.createdTimestamp;
  }
  if (typeof message?.timestamp === "string") {
    const parsed = Date.parse(message.timestamp);
    if (Number.isFinite(parsed)) return parsed;
  }
  return NaN;
}

function timestampToSnowflakeBefore(ms) {
  const floorMs = Math.floor(ms);
  if (!Number.isFinite(floorMs) || floorMs <= Number(DISCORD_EPOCH_MS)) return "0";
  const raw = ((BigInt(floorMs) - DISCORD_EPOCH_MS) << 22n) - 1n;
  return raw > 0n ? raw.toString() : "0";
}

// Discord limits `nonce` to 25 characters. A 24-hex SHA-256 prefix derived from
// (requestId, kind, partNumber) is deterministic across retries and restarts.
function peerPostNonce(requestId, kind, partNumber) {
  return crypto
    .createHash("sha256")
    .update(`${requestId}:${kind}:${partNumber}`, "utf8")
    .digest("hex")
    .slice(0, 24);
}

function createPeerChannel({
  context,
  gateway = null,
  getTable = null,
  log,
  buildLocalDirectory = null,
  directoryDebounceMs = null,
}) {
  const pendingTimers = new Set();
  // Serialized inbound queue for every Peer Channel message and reaction.
  let inboundQueue = Promise.resolve();
  // Serialized catch-up queue so overlapping triggers never interleave history reads.
  let catchUpQueue = Promise.resolve();
  // Multi-part assembly buffer keyed by `${fromMachine}:${kind}:${id}`.
  const assemblies = new Map();
  // Latest validated directory per peer machine label.
  const peerDirectories = new Map();
  let directoryDebounceTimer = null;
  let directoryPublishQueue = Promise.resolve();
  let lastPublishedHash = null;
  let lastPublishedChannelId = null;
  let lastPublishedMachineLabel = null;
  // Estimated offset `T_discord - T_local` in ms, learned from Discord's own responses.
  let clockOffsetMs = null;
  let clockOffsetHighMs = null;
  let clockSyncPromise = null;
  let suppressClockCallback = false;
  let lastCatchUpAtIso = null;
  let handlers = {
    onRequest: null,
    onRequestPart1: null,
    onReply: null,
    onReaction: null,
    onClockUpdated: null,
    onCatchUpFinished: null,
    getOpenOutboundPeerRequests: null,
    isKnownRequest: null,
    isKnownReply: null,
  };
  let closed = false;

  function applyClockOffset(nextOffsetMs) {
    const prev = clockOffsetMs;
    clockOffsetMs = nextOffsetMs;
    if (!suppressClockCallback && (prev === null || Math.abs(nextOffsetMs - prev) > 50)) {
      handlers.onClockUpdated?.(nextOffsetMs);
    }
  }

  function observeDiscordResponse({ localMidMs, dateHeader, createdTimestamp }) {
    if (closed || !Number.isFinite(localMidMs)) return;
    if (typeof createdTimestamp === "string") {
      const tsMs = Date.parse(createdTimestamp);
      if (Number.isFinite(tsMs)) {
        const exact = tsMs - localMidMs;
        clockOffsetHighMs = exact;
        applyClockOffset(exact);
        return;
      }
    }
    if (typeof dateHeader === "string" && dateHeader) {
      const dateMs = Date.parse(dateHeader);
      if (Number.isFinite(dateMs)) {
        // HTTP Date has 1-second resolution (floored): true Discord time is in
        // [dateMs, dateMs + 999]. Preserve a more precise offset when consistent.
        const low = dateMs - localMidMs;
        const high = dateMs + 999 - localMidMs;
        clockOffsetHighMs = high;
        if (clockOffsetMs === null || clockOffsetMs < low || clockOffsetMs > high) {
          applyClockOffset(low);
        }
      }
    }
  }

  // A Discord message returned by Discord cannot have been stamped in the future
  // of Discord's clock, so its millisecond timestamp refines a floored HTTP Date
  // estimate without ever exceeding the observed HTTP Date second.
  function observeMessageTimestamp(timestampMs, localNowMs = Date.now()) {
    if (closed || !Number.isFinite(timestampMs) || !Number.isFinite(localNowMs)) return;
    if (clockOffsetMs === null || clockOffsetHighMs === null) return;
    const minOffset = timestampMs - localNowMs;
    if (minOffset > clockOffsetMs && minOffset <= clockOffsetHighMs) {
      applyClockOffset(minOffset);
    }
  }

  const unsubscribeClock = onDiscordResponse(observeDiscordResponse);

  function hasClockSample() {
    return clockOffsetMs !== null;
  }

  function clockUncertaintyMs() {
    if (clockOffsetMs === null || clockOffsetHighMs === null) return 0;
    return Math.max(0, clockOffsetHighMs - clockOffsetMs);
  }

  function discordNowMs() {
    return Date.now() + (clockOffsetMs ?? 0);
  }

  function toLocalMs(discordMs) {
    return discordMs - (clockOffsetMs ?? 0);
  }

  function toLocalIso(discordMs) {
    return new Date(toLocalMs(discordMs)).toISOString();
  }

  async function syncClock({ force = false } = {}) {
    if (closed) return false;
    if (!force && clockOffsetMs !== null) return true;
    if (clockSyncPromise) return clockSyncPromise;
    clockSyncPromise = withDeadline(null, () => discordRequest("GET", "/users/@me", { token: context.token }))
      .then(() => clockOffsetMs !== null)
      .catch(error => {
        log?.(`peer_clock_sync_failed error=${error.message}`);
        return false;
      })
      .finally(() => {
        clockSyncPromise = null;
      });
    return clockSyncPromise;
  }

  async function ensureClockFresh({
    messageTimestampMs = null,
    expiresAtMs = null,
    checkUncertainty = false,
  } = {}) {
    if (closed) return false;
    if (!hasClockSample()) {
      return syncClock({ force: false });
    }
    const nowMs = discordNowMs();
    const futureMessage = typeof messageTimestampMs === "number"
      && Number.isFinite(messageTimestampMs)
      && messageTimestampMs > nowMs + 1000;
    const uncertaintyMs = checkUncertainty ? clockUncertaintyMs() : 0;
    const withinUncertainty = uncertaintyMs > 0
      && typeof expiresAtMs === "number"
      && Number.isFinite(expiresAtMs)
      && expiresAtMs - nowMs <= uncertaintyMs;
    if (futureMessage || withinUncertainty) {
      return syncClock({ force: true });
    }
    return true;
  }

  function setHandlers(nextHandlers = {}) {
    handlers = { ...handlers, ...nextHandlers };
  }

  function ownBotUserId() {
    return context.bot?.id ?? context.discord?.client?.user?.id ?? null;
  }

  function isConfiguredNonOwnPeer(table, peerLabel) {
    if (!table?.peers || typeof peerLabel !== "string" || !peerLabel || peerLabel === table.machineLabel) {
      return false;
    }
    const peer = table.peers.get(peerLabel);
    if (!peer) return false;
    const ownId = ownBotUserId();
    if (ownId && String(peer.bot_user_id) === String(ownId)) return false;
    return true;
  }

  function hasConfiguredNonOwnPeer(table) {
    if (!table?.peers) return false;
    for (const peerLabel of table.peers.keys()) {
      if (isConfiguredNonOwnPeer(table, peerLabel)) return true;
    }
    return false;
  }

  function hasMissingPeerDirectory(table) {
    if (!table?.peers) return false;
    for (const peerLabel of table.peers.keys()) {
      if (isConfiguredNonOwnPeer(table, peerLabel) && !peerDirectories.has(peerLabel)) return true;
    }
    return false;
  }

  function isGatewayReady() {
    const gw = gateway ?? context?.gateway ?? null;
    if (gw) return gw.state === "ready";
    if (typeof context?.discord?.client?.isReady === "function") {
      return Boolean(context.discord.client.isReady());
    }
    if (context?.bot) return Boolean(context.bot.id);
    return true;
  }

  function resolveDirectoryDebounceMs() {
    if (typeof directoryDebounceMs === "number" && Number.isFinite(directoryDebounceMs)) {
      return directoryDebounceMs >= 0 ? directoryDebounceMs : null;
    }
    const raw = process.env.CCDM_ROUTER_PEER_DIRECTORY_DEBOUNCE_MS;
    if (raw !== undefined && raw !== "") {
      const normalized = String(raw).trim().toLowerCase();
      if (normalized === "off" || normalized === "false" || normalized === "disabled") return null;
      const parsed = Number(normalized);
      if (Number.isFinite(parsed)) return parsed >= 0 ? parsed : null;
    }
    return DEFAULT_DIRECTORY_DEBOUNCE_MS;
  }

  function cloneDirectory(entry) {
    return {
      machine: entry.machine,
      generated_at: entry.generated_at,
      updated_at: entry.updated_at,
      root: {
        enabled: entry.root.enabled,
        live: entry.root.live,
        channel_ids: [...entry.root.channel_ids],
      },
      projects: entry.projects.map(proj => ({
        project: proj.project,
        channel_id: proj.channel_id,
        channel_live: proj.channel_live,
        threads: proj.threads.map(thread => ({ id: thread.id, name: thread.name })),
      })),
    };
  }

  function handleInboundDirectory(assembled) {
    if (closed || !assembled || typeof assembled.text !== "string") return;
    if (assembled.text.length !== assembled.chars) return;
    if (!assembled.sha256 || sha256Hex(assembled.text) !== assembled.sha256) return;

    const payload = validateDirectoryPayload(assembled.text);
    if (!payload) return;

    const generatedAtMs = Date.parse(assembled.generatedAt);
    if (!Number.isFinite(generatedAtMs) || !Number.isFinite(assembled.part1TimestampMs)) return;

    const existing = peerDirectories.get(assembled.fromMachine);
    if (existing) {
      if (generatedAtMs < existing._generatedAtMs) return;
      if (generatedAtMs === existing._generatedAtMs && assembled.part1TimestampMs < existing._part1TimestampMs) return;
    }

    peerDirectories.set(assembled.fromMachine, {
      machine: assembled.fromMachine,
      generated_at: assembled.generatedAt,
      updated_at: new Date().toISOString(),
      root: payload.root,
      projects: payload.projects,
      _generatedAtMs: generatedAtMs,
      _part1TimestampMs: assembled.part1TimestampMs,
    });
  }

  function getPeerDirectory(peerLabel) {
    if (typeof peerLabel !== "string" || !peerLabel) return null;
    const table = getTable?.() ?? null;
    if (!isConfiguredNonOwnPeer(table, peerLabel)) return null;
    const entry = peerDirectories.get(peerLabel);
    return entry ? cloneDirectory(entry) : null;
  }

  function getAllPeerDirectories() {
    const table = getTable?.() ?? null;
    const result = {};
    for (const [peerLabel, entry] of peerDirectories) {
      if (!isConfiguredNonOwnPeer(table, peerLabel)) continue;
      result[peerLabel] = cloneDirectory(entry);
    }
    return result;
  }

  function lookupPeerChannel(channelId) {
    if (channelId === undefined || channelId === null) return null;
    const id = String(channelId).trim();
    if (!id) return null;
    const table = getTable?.() ?? null;
    if (!table?.peers) return null;
    for (const [peerLabel, entry] of peerDirectories) {
      if (!isConfiguredNonOwnPeer(table, peerLabel)) continue;
      if (entry.root.enabled && entry.root.channel_ids.includes(id)) {
        return { machine: entry.machine, project: "root", is_root: true };
      }
      for (const proj of entry.projects) {
        if (proj.channel_id === id) {
          return { machine: entry.machine, project: proj.project };
        }
        for (const thread of proj.threads) {
          if (thread.id === id) {
            return { machine: entry.machine, project: proj.project, thread: thread.id };
          }
        }
      }
    }
    return null;
  }

  function getDirectorySummary() {
    const table = getTable?.() ?? null;
    const summary = {};
    for (const [peerLabel, entry] of peerDirectories) {
      if (!isConfiguredNonOwnPeer(table, peerLabel)) continue;
      summary[peerLabel] = {
        updated_at: entry.updated_at,
        generated_at: entry.generated_at,
        root_enabled: entry.root.enabled,
        root_live: entry.root.live,
        project_count: entry.projects.length,
        live_project_count: entry.projects.filter(proj => proj.channel_live).length,
      };
    }
    return summary;
  }

  async function publishLocalDirectory(reason) {
    if (closed || typeof buildLocalDirectory !== "function") return false;
    if (!isGatewayReady()) return false;
    let table = getTable?.() ?? null;
    if (!table?.machineLabel || !table?.peerChannelId) return false;
    if (!hasConfiguredNonOwnPeer(table)) return false;

    let rawPayload;
    try {
      rawPayload = await buildLocalDirectory();
    } catch (error) {
      log?.(`peer_directory_build_failed reason=${reason} error=${error.message}`);
      return false;
    }
    if (closed || !isGatewayReady()) return false;

    table = getTable?.() ?? null;
    if (!table?.machineLabel || !table?.peerChannelId) return false;
    if (!hasConfiguredNonOwnPeer(table)) return false;

    const payload = validateDirectoryPayload(rawPayload);
    if (!payload) {
      log?.(`peer_directory_publish_invalid reason=${reason}`);
      return false;
    }

    const serialized = JSON.stringify(payload);
    const hash = sha256Hex(serialized);
    if (
      hash === lastPublishedHash
      && table.peerChannelId === lastPublishedChannelId
      && table.machineLabel === lastPublishedMachineLabel
    ) {
      return false;
    }

    const directoryId = `dir-${hash.slice(0, 8)}-${crypto.randomBytes(4).toString("hex")}`;
    const generatedAt = new Date().toISOString();
    const formatted = formatPeerDirectoryParts({
      directoryId,
      fromMachine: table.machineLabel,
      generatedAt,
      payload,
    });
    if (!formatted || !Array.isArray(formatted.messages) || formatted.messages.length === 0) {
      log?.(`peer_directory_format_failed reason=${reason} id=${directoryId}`);
      return false;
    }

    try {
      for (let index = 0; index < formatted.messages.length; index += 1) {
        if (closed) return false;
        const nonce = peerPostNonce(directoryId, "directory", index + 1);
        await withDeadline(null, () => discordRequest("POST", `/channels/${table.peerChannelId}/messages`, {
          token: context.token,
          body: {
            content: formatted.messages[index],
            allowed_mentions: ALLOWED_MENTIONS,
            nonce,
            enforce_nonce: true,
          },
        }));
      }
      if (closed) return false;
      lastPublishedHash = hash;
      lastPublishedChannelId = table.peerChannelId;
      lastPublishedMachineLabel = table.machineLabel;
      log?.(`peer_directory_published reason=${reason} id=${directoryId} parts=${formatted.messages.length} projects=${payload.projects.length}`);
      return true;
    } catch (error) {
      log?.(`peer_directory_publish_failed reason=${reason} id=${directoryId} error=${error.message}`);
      return false;
    }
  }

  function scheduleDirectoryPublish(reason = "change") {
    if (closed || typeof buildLocalDirectory !== "function") return;
    const delayMs = resolveDirectoryDebounceMs();
    if (delayMs === null) return;
    if (directoryDebounceTimer !== null) {
      clearTimeout(directoryDebounceTimer);
      pendingTimers.delete(directoryDebounceTimer);
      directoryDebounceTimer = null;
    }
    const timer = setTimeout(() => {
      pendingTimers.delete(timer);
      if (directoryDebounceTimer === timer) directoryDebounceTimer = null;
      if (closed) return;
      directoryPublishQueue = directoryPublishQueue
        .then(() => publishLocalDirectory(reason))
        .catch(error => {
          log?.(`peer_directory_publish_failed reason=${reason} error=${error.message}`);
        });
    }, delayMs);
    directoryDebounceTimer = timer;
    pendingTimers.add(timer);
  }

  function pruneAssemblies(localNow, discordNow) {
    const maxAgeMs = MAX_TIMEOUT_MINUTES * minuteMs();
    for (const [key, entry] of assemblies) {
      if (entry.expiresAtMs !== null && discordNow >= entry.expiresAtMs) {
        assemblies.delete(key);
      } else if (localNow - entry.createdAtMs > maxAgeMs) {
        assemblies.delete(key);
      }
    }
  }

  function enqueueInbound(task) {
    const run = inboundQueue.then(() => {
      if (closed) return;
      return task();
    });
    inboundQueue = run.catch(error => {
      log?.(`peer_channel_inbound_failed error=${error.message}`);
    });
    return run;
  }

  async function markMessage(channelId, messageId, emoji, requestId) {
    try {
      await withDeadline(null, () => discordRequest(
        "PUT",
        `/channels/${channelId}/messages/${messageId}/reactions/${encodeURIComponent(emoji)}/@me`,
        { token: context.token },
      ));
      return true;
    } catch (error) {
      if (error instanceof DiscordError && error.status === 404) return true;
      log?.(`peer_channel_mark_failed id=${requestId ?? "-"} channel=${channelId} message=${messageId} emoji=${emoji} error=${error.message}`);
      return false;
    }
  }

  function buildAssembledRequest(entry, senderPeerLabel, peerChannelId) {
    const envelope = entry.envelope;
    const total = envelope.parts;
    const bodies = [];
    const partMessageIds = [];
    let partEndValid = true;
    for (let part = 1; part <= total; part += 1) {
      const piece = entry.parts.get(part);
      if (!piece) return null;
      const stripped = stripPartEnd(piece.body, envelope.part_end);
      if (!stripped.ok) partEndValid = false;
      bodies.push(stripped.body);
      partMessageIds.push(piece.messageId);
    }
    return {
      peerChannelId,
      fromMachine: senderPeerLabel,
      toMachine: envelope.to_machine,
      requestId: envelope.id,
      part1MessageId: entry.part1MessageId,
      extraPart1MessageIds: [...(entry.extraPart1MessageIds ?? [])],
      part1TimestampMs: entry.part1TimestampMs,
      part1Timestamp: new Date(entry.part1TimestampMs).toISOString(),
      partMessageIds,
      from: envelope.from,
      target: envelope.target,
      depth: envelope.depth,
      timeoutMinutes: envelope.timeout_minutes,
      chars: envelope.chars,
      sha256: partEndValid ? envelope.sha256 : null,
      senderPost: envelope.sender_post ?? null,
      text: bodies.join(""),
      fromStartupCatchUp: Boolean(entry.fromStartupCatchUp),
    };
  }

  function buildAssembledReply(entry, senderPeerLabel, peerChannelId) {
    const envelope = entry.envelope;
    const total = envelope.parts;
    const bodies = [];
    const partMessageIds = [];
    let lastPartTimestampMs = NaN;
    let partEndValid = true;
    for (let part = 1; part <= total; part += 1) {
      const piece = entry.parts.get(part);
      if (!piece) return null;
      const stripped = stripPartEnd(piece.body, envelope.part_end);
      if (!stripped.ok) partEndValid = false;
      bodies.push(stripped.body);
      partMessageIds.push(piece.messageId);
      if (part === total) lastPartTimestampMs = piece.timestampMs;
    }
    if (!Number.isFinite(lastPartTimestampMs)) return null;
    return {
      peerChannelId,
      fromMachine: senderPeerLabel,
      toMachine: envelope.to_machine,
      requestId: envelope.id,
      part1MessageId: entry.part1MessageId,
      part1TimestampMs: entry.part1TimestampMs,
      part1Timestamp: new Date(entry.part1TimestampMs).toISOString(),
      lastPartTimestampMs,
      lastPartTimestamp: new Date(lastPartTimestampMs).toISOString(),
      partMessageIds,
      from: envelope.from,
      chars: envelope.chars,
      sha256: partEndValid ? envelope.sha256 : null,
      requestPost: envelope.request_post ?? null,
      replyPost: envelope.reply_post ?? null,
      text: bodies.join(""),
    };
  }

  function buildAssembledDirectory(entry, senderPeerLabel, peerChannelId) {
    const envelope = entry.envelope;
    const total = envelope.parts;
    const bodies = [];
    let partEndValid = true;
    for (let part = 1; part <= total; part += 1) {
      const piece = entry.parts.get(part);
      if (!piece) return null;
      const stripped = stripPartEnd(piece.body, envelope.part_end);
      if (!stripped.ok) partEndValid = false;
      bodies.push(stripped.body);
    }
    return {
      peerChannelId,
      fromMachine: senderPeerLabel,
      directoryId: envelope.id,
      generatedAt: envelope.generated_at,
      part1MessageId: entry.part1MessageId,
      part1TimestampMs: entry.part1TimestampMs,
      chars: envelope.chars,
      sha256: partEndValid ? envelope.sha256 : null,
      text: bodies.join(""),
    };
  }

  const inboundKinds = Object.assign(Object.create(null), {
    request: {
      isValidEnvelope: isValidRequestEnvelope,
      isKnown: info => handlers.isKnownRequest?.(info),
      buildSinglePart: ({ channelId, senderPeerLabel, envelope, messageId, part1TimestampMs, stripped, fromStartupCatchUp }) => ({
        peerChannelId: channelId,
        fromMachine: senderPeerLabel,
        toMachine: envelope.to_machine,
        requestId: envelope.id,
        part1MessageId: messageId,
        part1TimestampMs,
        part1Timestamp: new Date(part1TimestampMs).toISOString(),
        partMessageIds: [messageId],
        from: envelope.from,
        target: envelope.target,
        depth: envelope.depth,
        timeoutMinutes: envelope.timeout_minutes,
        chars: envelope.chars,
        sha256: stripped.ok ? envelope.sha256 : null,
        senderPost: envelope.sender_post ?? null,
        text: stripped.body,
        fromStartupCatchUp: Boolean(fromStartupCatchUp),
      }),
      buildAssembled: buildAssembledRequest,
      deliver: assembled => handlers.onRequest?.(assembled),
    },
    reply: {
      isValidEnvelope: isValidReplyEnvelope,
      isKnown: info => handlers.isKnownReply?.(info),
      buildSinglePart: ({ channelId, senderPeerLabel, envelope, messageId, part1TimestampMs, stripped }) => ({
        peerChannelId: channelId,
        fromMachine: senderPeerLabel,
        toMachine: envelope.to_machine,
        requestId: envelope.id,
        part1MessageId: messageId,
        part1TimestampMs,
        part1Timestamp: new Date(part1TimestampMs).toISOString(),
        lastPartTimestampMs: part1TimestampMs,
        lastPartTimestamp: new Date(part1TimestampMs).toISOString(),
        partMessageIds: [messageId],
        from: envelope.from,
        chars: envelope.chars,
        sha256: stripped.ok ? envelope.sha256 : null,
        requestPost: envelope.request_post ?? null,
        replyPost: envelope.reply_post ?? null,
        text: stripped.body,
      }),
      buildAssembled: buildAssembledReply,
      deliver: assembled => handlers.onReply?.(assembled),
    },
    directory: {
      requiresToMachine: false,
      isValidEnvelope: isValidDirectoryEnvelope,
      isKnown: () => false,
      buildSinglePart: ({ channelId, senderPeerLabel, envelope, messageId, part1TimestampMs, stripped }) => ({
        peerChannelId: channelId,
        fromMachine: senderPeerLabel,
        directoryId: envelope.id,
        generatedAt: envelope.generated_at,
        part1MessageId: messageId,
        part1TimestampMs,
        chars: envelope.chars,
        sha256: stripped.ok ? envelope.sha256 : null,
        text: stripped.body,
      }),
      buildAssembled: buildAssembledDirectory,
      deliver: assembled => handleInboundDirectory(assembled),
    },
  });

  async function processInboundMessage(message, { onlyReplyForRequestId = null, onlyDirectory = false, fromStartupCatchUp = false } = {}) {
    if (closed || !message) return;
    const table = getTable?.() ?? null;
    if (!table?.peerChannelId || !table?.machineLabel) return;
    const channelId = String(message.channelId ?? message.channel_id ?? message.channel?.id ?? "");
    if (channelId !== table.peerChannelId) return;

    // Trust checks: unedited, Discord default type 0, non-webhook, bot authored by a recorded peer.
    if (message.editedTimestamp != null || message.edited_timestamp != null) return;
    if (message.type !== 0) return;
    if (message.webhookId || message.webhook_id) return;
    if (message.author?.bot !== true) return;

    const ownBotId = ownBotUserId();
    const senderPeerLabel = peerLabelForBot(table, message.author?.id, ownBotId);
    if (!senderPeerLabel) return;

    const messageId = message.id ? String(message.id) : "";
    if (!messageId) return;

    const parsed = parsePeerMessage(message.content);
    if (!parsed) return;

    if (onlyDirectory) {
      if (!parsed.continuation) {
        if (parsed.envelope.kind !== "directory") return;
      } else if (parsed.kind !== "directory") {
        return;
      }
    }

    if (onlyReplyForRequestId !== null) {
      if (!parsed.continuation) {
        if (parsed.envelope.kind !== "reply" || parsed.envelope.id !== onlyReplyForRequestId) return;
      } else if (parsed.kind !== "reply" || parsed.id !== onlyReplyForRequestId) {
        return;
      }
    }

    const now = Date.now();
    pruneAssemblies(now, discordNowMs());

    if (!parsed.continuation) {
      const { envelope, body } = parsed;
      const kind = envelope.kind;
      const spec = inboundKinds[kind];
      if (!spec) return;
      if (!spec.isValidEnvelope(envelope)) return;
      if (envelope.from_machine !== senderPeerLabel) return;
      if (spec.requiresToMachine !== false && envelope.to_machine !== table.machineLabel) return;

      const part1TimestampMs = extractTimestampMs(message);
      if (!Number.isFinite(part1TimestampMs)) return;
      observeMessageTimestamp(part1TimestampMs, now);

      if (spec.isKnown({ fromMachine: senderPeerLabel, requestId: envelope.id, messageId })) {
        return;
      }

      const stripped = stripPartEnd(body, envelope.part_end);
      if (envelope.parts === 1) {
        await spec.deliver(spec.buildSinglePart({
          channelId,
          senderPeerLabel,
          envelope,
          messageId,
          part1TimestampMs,
          stripped,
          fromStartupCatchUp,
        }));
        return;
      }

      const key = `${senderPeerLabel}:${kind}:${envelope.id}`;
      if (kind === "request") {
        const earlyHandled = await handlers.onRequestPart1?.({
          peerChannelId: channelId,
          fromMachine: senderPeerLabel,
          toMachine: envelope.to_machine,
          requestId: envelope.id,
          part1MessageId: messageId,
          part1TimestampMs,
          part1Timestamp: new Date(part1TimestampMs).toISOString(),
          from: envelope.from,
          target: envelope.target,
          depth: envelope.depth,
          timeoutMinutes: envelope.timeout_minutes,
          chars: envelope.chars,
          sha256: stripped.ok ? envelope.sha256 : null,
          bodyPrefix: stripped.ok ? stripped.body : null,
          parts: envelope.parts,
          bodyLength: stripped.ok
            ? stripped.body.length
            : (typeof envelope.chars === "number" ? envelope.chars + 1 : body.length),
          fromStartupCatchUp: Boolean(fromStartupCatchUp),
        });
        if (earlyHandled) {
          assemblies.delete(key);
          return;
        }
      }

      let entry = assemblies.get(key);
      if (!entry) {
        entry = {
          createdAtMs: now,
          expiresAtMs: null,
          envelope: null,
          part1MessageId: null,
          extraPart1MessageIds: new Set(),
          part1TimestampMs: null,
          fromStartupCatchUp: Boolean(fromStartupCatchUp),
          parts: new Map(),
        };
        assemblies.set(key, entry);
      } else if (kind === "request" && fromStartupCatchUp) {
        entry.fromStartupCatchUp = true;
      }
      if (!entry.envelope) {
        entry.envelope = envelope;
        entry.part1MessageId = messageId;
        entry.part1TimestampMs = part1TimestampMs;
        if (kind === "request") {
          const cappedTimeout = Math.min(envelope.timeout_minutes, MAX_TIMEOUT_MINUTES);
          entry.expiresAtMs = part1TimestampMs + cappedTimeout * minuteMs();
        }
        entry.parts.set(1, { messageId, body, timestampMs: part1TimestampMs });
        // Drop any waiting continuation parts whose total disagrees with part 1.
        for (const [partNum, piece] of [...entry.parts.entries()]) {
          if (partNum !== 1 && piece.total !== envelope.parts) entry.parts.delete(partNum);
        }
      } else if (kind === "directory") {
        const incomingGenMs = Date.parse(envelope.generated_at);
        const existingGenMs = Date.parse(entry.envelope.generated_at);
        const isNewer = Number.isFinite(incomingGenMs) && (
          !Number.isFinite(existingGenMs)
          || incomingGenMs > existingGenMs
          || (incomingGenMs === existingGenMs && part1TimestampMs >= entry.part1TimestampMs)
        );
        if (isNewer) {
          entry.createdAtMs = now;
          entry.envelope = envelope;
          entry.part1MessageId = messageId;
          entry.part1TimestampMs = part1TimestampMs;
          entry.parts.clear();
          entry.parts.set(1, { messageId, body, timestampMs: part1TimestampMs });
        }
      } else if (
        kind === "request"
        && messageId !== entry.part1MessageId
        && envelope.parts === entry.envelope.parts
        && envelope.chars === entry.envelope.chars
        && envelope.sha256 === entry.envelope.sha256
        && body === entry.parts.get(1)?.body
      ) {
        entry.extraPart1MessageIds ||= new Set();
        entry.extraPart1MessageIds.add(messageId);
      }
      const assembled = spec.buildAssembled(entry, senderPeerLabel, channelId);
      if (assembled) {
        assemblies.delete(key);
        await spec.deliver(assembled);
      }
      return;
    }

    const spec = inboundKinds[parsed.kind];
    if (!spec) return;
    if (spec.isKnown({ fromMachine: senderPeerLabel, requestId: parsed.id, messageId })) return;

    const partTimestampMs = extractTimestampMs(message);
    if (parsed.kind === "reply" && !Number.isFinite(partTimestampMs)) return;

    const key = `${senderPeerLabel}:${parsed.kind}:${parsed.id}`;
    let entry = assemblies.get(key);
    if (!entry) {
      entry = {
        createdAtMs: now,
        expiresAtMs: null,
        envelope: null,
        part1MessageId: null,
        extraPart1MessageIds: new Set(),
        part1TimestampMs: null,
        fromStartupCatchUp: Boolean(fromStartupCatchUp),
        parts: new Map(),
      };
      assemblies.set(key, entry);
    } else if (fromStartupCatchUp) {
      entry.fromStartupCatchUp = true;
    }
    if (entry.envelope && parsed.total !== entry.envelope.parts) return;
    if (!entry.parts.has(parsed.part)) {
      entry.parts.set(parsed.part, {
        messageId,
        body: parsed.body,
        total: parsed.total,
        timestampMs: partTimestampMs,
      });
    }
    if (entry.envelope) {
      const assembled = spec.buildAssembled(entry, senderPeerLabel, channelId);
      if (assembled) {
        assemblies.delete(key);
        await spec.deliver(assembled);
      }
    }
  }

  function handleMessage(message) {
    return enqueueInbound(() => processInboundMessage(message));
  }

  async function processInboundReaction(reaction, user) {
    if (closed || !reaction || !user) return;
    const table = getTable?.() ?? null;
    if (!table?.peerChannelId || !table?.machineLabel) return;
    const channelId = String(reaction.message?.channelId ?? reaction.message?.channel?.id ?? "");
    if (channelId !== table.peerChannelId) return;

    if (user.partial && typeof user.fetch === "function") {
      try {
        await user.fetch();
      } catch {
        // Proceed with the ID we already have; bot check below still guards trust.
      }
    }
    if (user.bot !== true) return;

    const ownBotId = context.bot?.id ?? context.discord?.client?.user?.id ?? null;
    const reactorPeerLabel = peerLabelForBot(table, user.id, ownBotId);
    if (!reactorPeerLabel) return;

    if (reaction.emoji?.id) return;
    const emoji = reaction.emoji?.name;
    if (typeof emoji !== "string" || !emoji) return;

    const messageId = reaction.message?.id ? String(reaction.message.id) : "";
    if (!messageId) return;

    await handlers.onReaction?.({
      peerChannelId: channelId,
      fromMachine: reactorPeerLabel,
      messageId,
      emoji,
    });
  }

  function handleReaction(reaction, user) {
    return enqueueInbound(() => processInboundReaction(reaction, user));
  }

  async function fetchPeerHistoryAfter({ channelId, after, maxPages, initialSeenIds = new Set() }) {
    const seenIds = new Set(initialSeenIds);
    const chronological = [];
    let cursor = String(after);
    let truncated = false;
    for (let pageIndex = 0; pageIndex < maxPages; pageIndex += 1) {
      if (closed) return { messages: chronological, truncated: false };
      const page = await discordRequest("GET", `/channels/${channelId}/messages`, {
        token: context.token,
        query: { after: cursor, limit: HISTORY_PAGE_LIMIT },
      });
      if (!Array.isArray(page) || page.length === 0) break;
      // Discord returns messages newest-first even with `after`; reversing one
      // page restores oldest-first order across sequential `after` pages.
      for (let i = page.length - 1; i >= 0; i -= 1) {
        const item = page[i];
        const itemId = item?.id ? String(item.id) : "";
        if (!itemId || seenIds.has(itemId)) continue;
        seenIds.add(itemId);
        chronological.push(item);
      }
      const newestId = page[0]?.id ? String(page[0].id) : "";
      if (!newestId || newestId === cursor || page.length < HISTORY_PAGE_LIMIT) break;
      cursor = newestId;
      if (pageIndex + 1 === maxPages) truncated = true;
    }
    chronological.sort((a, b) => {
      const ta = extractTimestampMs(a);
      const tb = extractTimestampMs(b);
      if (Number.isFinite(ta) && Number.isFinite(tb) && ta !== tb) return ta - tb;
      return 0;
    });
    return { messages: chronological, truncated };
  }

  async function readPeerMarksOnMessage({
    channelId,
    part1MessageId,
    requestId,
    peerLabel,
    peerBotId,
    shouldCheckMarks = () => true,
    logPrefix = "peer_pre_expiry",
  }) {
    if (closed) return { ok: false, notFound: null };
    if (!shouldCheckMarks() || !channelId || !part1MessageId || !peerLabel || !peerBotId) {
      return { ok: true, notFound: null };
    }
    const ownBotId = context.bot?.id ?? context.discord?.client?.user?.id ?? null;
    if (ownBotId && String(peerBotId) === String(ownBotId)) {
      return { ok: true, notFound: null };
    }

    let part1Message = null;
    try {
      part1Message = await discordRequest("GET", `/channels/${channelId}/messages/${part1MessageId}`, {
        token: context.token,
      });
    } catch (error) {
      if (error instanceof DiscordError && error.status === 404) {
        if (error.body?.code === DISCORD_UNKNOWN_CHANNEL) {
          return { ok: true, notFound: "channel", reason: "Peer Channel not found (404)" };
        }
        return { ok: true, notFound: "message", reason: "Peer Channel request part 1 not found (404)" };
      }
      log?.(`${logPrefix}_message_failed id=${requestId} message=${part1MessageId} error=${error.message}`);
      return { ok: false, notFound: null, failureDetail: error.message };
    }

    let ok = true;
    let failureDetail = null;
    const reactions = Array.isArray(part1Message?.reactions) ? part1Message.reactions : [];
    for (const reaction of reactions) {
      if (closed) return { ok: false, notFound: null };
      if (!shouldCheckMarks()) return { ok: true, notFound: null };
      if (reaction?.emoji?.id) continue;
      const emoji = reaction?.emoji?.name;
      const isTaken = typeof emoji === "string" && normalizeEmoji(emoji) === normalizeEmoji(PEER_MARK_TAKEN);
      if (!isTaken && !refusalCodeForPeerMark(emoji)) continue;
      let users = [];
      try {
        users = await discordRequest(
          "GET",
          `/channels/${channelId}/messages/${part1MessageId}/reactions/${encodeURIComponent(emoji)}`,
          { token: context.token, query: { limit: HISTORY_PAGE_LIMIT } },
        );
      } catch (error) {
        if (error instanceof DiscordError && error.status === 404) {
          if (error.body?.code === DISCORD_UNKNOWN_CHANNEL) {
            return { ok: true, notFound: "channel", reason: "Peer Channel not found (404)" };
          }
          if (error.body?.code === DISCORD_UNKNOWN_MESSAGE) {
            return { ok: true, notFound: "message", reason: "Peer Channel request part 1 not found (404)" };
          }
          // A 404 for one reaction lookup means that reaction was removed (settled).
          continue;
        }
        log?.(`${logPrefix}_reaction_failed id=${requestId} emoji=${emoji} error=${error.message}`);
        ok = false;
        if (!failureDetail) failureDetail = error.message;
        continue;
      }
      const fromPeerBot = Array.isArray(users)
        && users.some(user => user && String(user.id) === String(peerBotId) && user.bot === true);
      if (!fromPeerBot) continue;
      await enqueueInbound(() => handlers.onReaction?.({
        peerChannelId: channelId,
        fromMachine: peerLabel,
        messageId: String(part1MessageId),
        emoji,
      }));
    }
    const settled = ok || !shouldCheckMarks();
    return {
      ok: settled,
      notFound: null,
      ...(failureDetail ? { failureDetail } : {}),
    };
  }

  async function readExchangeBeforeExpiry({
    channelId,
    part1MessageId,
    requestId,
    peerLabel,
    peerBotId,
    shouldCheckMarks = () => true,
  }) {
    if (closed) return { ok: false };
    if (!channelId || !part1MessageId || !requestId || !peerLabel || !peerBotId) {
      return { ok: true, reason: null };
    }
    let historyOk = true;
    let historyError = null;
    let chronological = [];
    try {
      const historyResult = await fetchPeerHistoryAfter({
        channelId,
        after: String(part1MessageId),
        maxPages: MAX_PRE_EXPIRY_PAGES,
        initialSeenIds: new Set([String(part1MessageId)]),
      });
      chronological = historyResult.messages;
      if (historyResult.truncated) {
        historyOk = false;
        historyError = `Peer Channel pre-expiry history reached ${MAX_PRE_EXPIRY_PAGES}-page cap`;
        log?.(`peer_pre_expiry_history_capped id=${requestId} channel=${channelId} pages=${MAX_PRE_EXPIRY_PAGES}`);
      }
    } catch (error) {
      if (error instanceof DiscordError && error.status === 404) {
        return { ok: true, reason: "Peer Channel not found (404)" };
      }
      historyOk = false;
      historyError = error.message;
      log?.(`peer_pre_expiry_history_failed id=${requestId} channel=${channelId} error=${error.message}`);
    }

    if (chronological.length > 0 && !closed) {
      await enqueueInbound(async () => {
        for (const msg of chronological) {
          if (closed) return;
          await processInboundMessage(msg, { onlyReplyForRequestId: requestId });
        }
      });
    }

    if (closed) return { ok: false };
    if (!shouldCheckMarks()) return { ok: true, reason: null };

    const marksResult = await readPeerMarksOnMessage({
      channelId,
      part1MessageId,
      requestId,
      peerLabel,
      peerBotId,
      shouldCheckMarks,
      logPrefix: "peer_pre_expiry",
    });
    if (closed) return { ok: false };
    if (!shouldCheckMarks()) return { ok: true, reason: null };
    if (marksResult.notFound === "channel") {
      return { ok: true, reason: marksResult.reason };
    }
    if (historyOk && marksResult.ok) {
      return {
        ok: true,
        reason: marksResult.notFound === "message" ? marksResult.reason : null,
      };
    }
    return {
      ok: false,
      failureDetail: historyError ?? marksResult.failureDetail ?? "pre-expiry Peer Channel read failed",
    };
  }

  async function runCatchUp(trigger) {
    if (closed) return false;
    let ran = false;
    suppressClockCallback = true;
    try {
      let table = getTable?.() ?? null;
      if (!table?.peerChannelId || !table?.machineLabel) return false;

      await syncClock({ force: true });
      if (closed) return false;

      table = getTable?.() ?? null;
      if (!table?.peerChannelId || !table?.machineLabel) return false;

      const peerChannelId = table.peerChannelId;
      const openRequests = handlers.getOpenOutboundPeerRequests?.(peerChannelId) ?? [];
      let oldestOpen = null;
      for (const req of openRequests) {
        if (!req.part1MessageId || !Number.isFinite(req.part1TimestampMs)) continue;
        if (!oldestOpen || req.part1TimestampMs < oldestOpen.part1TimestampMs) {
          oldestOpen = req;
        }
      }

      const cutoffMs = discordNowMs() - MAX_TIMEOUT_MINUTES * minuteMs();
      let afterCursor;
      let windowStartMs;
      let initialSeenIds;
      if (oldestOpen && oldestOpen.part1TimestampMs < cutoffMs) {
        afterCursor = String(oldestOpen.part1MessageId);
        windowStartMs = oldestOpen.part1TimestampMs;
        initialSeenIds = new Set([afterCursor]);
      } else {
        afterCursor = timestampToSnowflakeBefore(cutoffMs);
        windowStartMs = cutoffMs;
        initialSeenIds = new Set();
      }

      let chronological;
      try {
        ({ messages: chronological } = await withDeadline(null, () => fetchPeerHistoryAfter({
          channelId: peerChannelId,
          after: afterCursor,
          maxPages: MAX_CATCH_UP_PAGES,
          initialSeenIds,
        })));
      } catch (error) {
        log?.(`peer_catch_up_history_failed trigger=${trigger} channel=${peerChannelId} error=${error.message}`);
        return false;
      }
      if (closed) return false;

      const inWindow = chronological.filter(msg => {
        const tsMs = extractTimestampMs(msg);
        return !Number.isFinite(tsMs) || tsMs >= windowStartMs;
      });
      const inWindowIds = new Set();

      if (inWindow.length > 0) {
        const isStartup = trigger === "startup";
        await enqueueInbound(async () => {
          for (const msg of inWindow) {
            if (closed) return;
            if (msg?.id) inWindowIds.add(String(msg.id));
            await processInboundMessage(msg, { fromStartupCatchUp: isStartup });
          }
          pruneAssemblies(Date.now(), discordNowMs());
        });
      }
      if (closed) return false;

      if (trigger === "startup" && hasMissingPeerDirectory(table)) {
        try {
          const recent = await withDeadline(null, () => discordRequest(
            "GET",
            `/channels/${peerChannelId}/messages`,
            { token: context.token, query: { limit: DIRECTORY_FALLBACK_FETCH_LIMIT } },
          ));
          if (!closed && Array.isArray(recent) && recent.length > 0) {
            const ordered = [...recent].reverse().sort((a, b) => {
              const ta = extractTimestampMs(a);
              const tb = extractTimestampMs(b);
              if (Number.isFinite(ta) && Number.isFinite(tb) && ta !== tb) return ta - tb;
              return 0;
            });
            await enqueueInbound(async () => {
              for (const msg of ordered) {
                if (closed) return;
                if (msg?.id && inWindowIds.has(String(msg.id))) continue;
                await processInboundMessage(msg, { onlyDirectory: true });
              }
              pruneAssemblies(Date.now(), discordNowMs());
            });
          }
        } catch (error) {
          log?.(`peer_directory_fallback_fetch_failed channel=${peerChannelId} error=${error.message}`);
        }
      }
      if (closed) return false;

      for (const req of openRequests) {
        if (closed) return false;
        if (!req.isStillOpen() || !req.part1MessageId || !req.peerBotId) continue;
        await withDeadline(null, () => readPeerMarksOnMessage({
          channelId: peerChannelId,
          part1MessageId: req.part1MessageId,
          requestId: req.requestId,
          peerLabel: req.peerLabel,
          peerBotId: req.peerBotId,
          shouldCheckMarks: req.isStillOpen,
          logPrefix: "peer_catch_up",
        }));
      }
      if (closed) return false;

      lastCatchUpAtIso = new Date().toISOString();
      ran = true;
      if (trigger === "startup") {
        scheduleDirectoryPublish("startup");
      }
      log?.(`peer_catch_up_done trigger=${trigger} messages=${inWindow.length} open=${openRequests.length}`);
      return true;
    } finally {
      suppressClockCallback = false;
      if (!closed) {
        handlers.onCatchUpFinished?.({ trigger, ran });
      }
    }
  }

  function catchUp(trigger = "unknown") {
    const run = catchUpQueue.then(() => {
      if (closed) return false;
      return runCatchUp(trigger);
    });
    catchUpQueue = run.catch(error => {
      log?.(`peer_catch_up_failed trigger=${trigger} error=${error.message}`);
      return false;
    });
    return run;
  }

  function lastCatchUpAt() {
    return lastCatchUpAtIso;
  }

  function sleepTracked(ms) {
    if (closed || ms <= 0) return Promise.resolve();
    return new Promise(resolve => {
      const timer = setTimeout(() => {
        pendingTimers.delete(timer);
        resolve();
      }, ms);
      pendingTimers.add(timer);
    });
  }

  async function postParts({
    exchange,
    kind,
    channelId,
    messages,
    existingParts = [],
    allowedStates = new Set(["open"]),
    checkExpiryBeforeFirstAttempt = true,
    onPartPosted,
    onPart1Timestamp,
  }) {
    const messageIds = messages.map((_, index) => existingParts[index]?.message_id ?? null);
    const timestamps = messages.map((_, index) => existingParts[index]?.timestamp ?? null);
    const minute = minuteMs();
    const baseRetryMs = Math.max(MIN_RETRY_MS, Math.min(INITIAL_RETRY_CAP_MS, Math.round(minute / 4)));
    const maxRetryMs = Math.max(baseRetryMs, Math.min(MAX_RETRY_CAP_MS, minute));
    const currentNowMs = () => (exchange.from?.machine || exchange.peer_expiry_fixed ? discordNowMs() : Date.now());

    for (let index = 0; index < messages.length; index += 1) {
      if (messageIds[index]) continue;
      const nonce = peerPostNonce(exchange.request_id, kind, index + 1);
      let backoffMs = baseRetryMs;
      let attempted = false;
      for (;;) {
        if (closed || !allowedStates.has(exchange.state)) {
          return { ok: false, permanent: false, reason: "exchange closed" };
        }
        if ((checkExpiryBeforeFirstAttempt || attempted) && currentNowMs() >= exchange.expires_at_ms) {
          return { ok: false, permanent: false, expired: true, reason: "request expired before Peer Channel post completed" };
        }
        attempted = true;
        try {
          const posted = await discordRequest("POST", `/channels/${channelId}/messages`, {
            token: context.token,
            body: {
              content: messages[index],
              allowed_mentions: ALLOWED_MENTIONS,
              nonce,
              enforce_nonce: true,
            },
          });
          messageIds[index] = posted.id;
          const timestamp = typeof posted.timestamp === "string" && Number.isFinite(Date.parse(posted.timestamp))
            ? posted.timestamp
            : null;
          timestamps[index] = timestamp;
          if (onPartPosted) {
            await onPartPosted({
              partIndex: index,
              partCount: messages.length,
              messageId: posted.id,
              timestamp,
            });
          }
          if (index === 0 && onPart1Timestamp) {
            await onPart1Timestamp({ messageId: posted.id, timestamp });
          }
          break;
        } catch (error) {
          if (isPermanentDiscordFailure(error)) {
            log?.(`peer_channel_post_refused id=${exchange.request_id} part=${index + 1}/${messages.length} status=${error.status} error=${error.message}`);
            return {
              ok: false,
              permanent: true,
              reason: `Peer Channel post refused: ${error.message}`,
            };
          }
          const remainingMs = exchange.expires_at_ms - currentNowMs();
          if (closed || !allowedStates.has(exchange.state) || remainingMs <= 0) {
            return { ok: false, permanent: false, expired: true, reason: error.message };
          }
          log?.(`peer_channel_post_retry id=${exchange.request_id} part=${index + 1}/${messages.length} error=${error.message}`);
          await sleepTracked(Math.min(backoffMs, remainingMs));
          backoffMs = Math.min(backoffMs * 2, maxRetryMs);
        }
      }
    }

    let lastPartTimestamp = timestamps[messages.length - 1] ?? null;
    if (!lastPartTimestamp && messageIds[messages.length - 1]) {
      lastPartTimestamp = await fetchMessageTimestamp(channelId, messageIds[messages.length - 1]);
    }
    const lastPartTimestampMs = lastPartTimestamp ? Date.parse(lastPartTimestamp) : NaN;
    return {
      ok: true,
      channel_id: channelId,
      message_id: messageIds[0],
      message_ids: messageIds,
      lastPartTimestamp,
      lastPartTimestampMs,
    };
  }

  async function postRequest(exchange, { senderPost, onPartPosted, onPart1Timestamp }) {
    const channelId = exchange.peer_channel_id;
    const { messages } = formatPeerRequestParts({
      requestId: exchange.request_id,
      fromMachine: exchange.from_machine,
      toMachine: exchange.to.machine,
      from: exchange.from,
      target: {
        project: exchange.to.project,
        ...(exchange.target_thread ? { thread: exchange.target_thread } : {}),
      },
      depth: exchange.depth,
      timeoutMinutes: exchange.timeout_minutes,
      text: exchange.text,
      senderPost,
    });
    return postParts({
      exchange,
      kind: "request",
      channelId,
      messages,
      existingParts: exchange.peer_post_parts ?? [],
      onPartPosted,
      onPart1Timestamp,
    });
  }

  async function postReply(exchange, { from, text, requestPost, replyPost, ownMachine, onPartPosted }) {
    const channelId = exchange.peer_channel_id;
    const { messages } = formatPeerReplyParts({
      requestId: exchange.request_id,
      fromMachine: ownMachine,
      toMachine: exchange.from.machine,
      from,
      to: exchange.from,
      text,
      requestPost,
      replyPost,
    });
    return postParts({
      exchange,
      kind: "reply",
      channelId,
      messages,
      existingParts: exchange.peer_reply_post_parts ?? [],
      allowedStates: new Set(["open", "replied"]),
      checkExpiryBeforeFirstAttempt: false,
      onPartPosted,
    });
  }

  async function fetchMessageTimestamp(channelId, messageId) {
    if (closed || !channelId || !messageId) return null;
    try {
      const msg = await withDeadline(null, () => discordRequest(
        "GET",
        `/channels/${channelId}/messages/${messageId}`,
        { token: context.token },
      ));
      return typeof msg?.timestamp === "string" && Number.isFinite(Date.parse(msg.timestamp))
        ? msg.timestamp
        : null;
    } catch (error) {
      log?.(`peer_channel_fetch_timestamp_failed channel=${channelId} message=${messageId} error=${error.message}`);
      return null;
    }
  }

  function close() {
    closed = true;
    unsubscribeClock();
    assemblies.clear();
    if (directoryDebounceTimer !== null) {
      clearTimeout(directoryDebounceTimer);
      pendingTimers.delete(directoryDebounceTimer);
      directoryDebounceTimer = null;
    }
    for (const timer of pendingTimers) clearTimeout(timer);
    pendingTimers.clear();
  }

  return {
    postRequest,
    postReply,
    markMessage,
    fetchMessageTimestamp,
    enqueueInbound,
    handleMessage,
    handleReaction,
    readExchangeBeforeExpiry,
    catchUp,
    lastCatchUpAt,
    setHandlers,
    getPeerDirectory,
    getAllPeerDirectories,
    lookupPeerChannel,
    getDirectorySummary,
    scheduleDirectoryPublish,
    hasClockSample,
    clockUncertaintyMs,
    discordNowMs,
    toLocalMs,
    toLocalIso,
    syncClock,
    ensureClockFresh,
    close,
  };
}

module.exports = {
  PEER_MARK_AMBIGUOUS_TARGET,
  PEER_MARK_DEPTH_EXCEEDED,
  PEER_MARK_FAILED,
  PEER_MARK_NOT_ACCEPTED,
  PEER_MARK_TAKEN,
  PEER_MARK_TARGET_CLOSED,
  PEER_MARK_TARGET_OFFLINE,
  PEER_MARK_TEXT_TOO_LONG,
  PEER_MARK_UNKNOWN_TARGET,
  createPeerChannel,
  isPermanentDiscordFailure,
  minuteMs,
  normalizeEmoji,
  peerMarkForRefusalCode,
  refusalCodeForPeerMark,
};
