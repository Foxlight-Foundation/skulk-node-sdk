import { createRequire } from "node:module";
import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const require = createRequire(import.meta.url);
const __dirname = dirname(fileURLToPath(import.meta.url));

function platformPackageName() {
  const key = `${process.platform}-${process.arch}`;
  switch (key) {
    case "darwin-arm64":
      return "@foxlight/skulk-node-sdk-darwin-arm64";
    case "darwin-x64":
      return "@foxlight/skulk-node-sdk-darwin-x64";
    case "linux-x64":
      return "@foxlight/skulk-node-sdk-linux-x64-gnu";
    case "linux-arm64":
      return "@foxlight/skulk-node-sdk-linux-arm64-gnu";
    case "win32-x64":
      return "@foxlight/skulk-node-sdk-win32-x64-msvc";
    default:
      return null;
  }
}

function loadNativeAddon() {
  const candidates = [
    process.env.SKULK_NODE_NAPI_PATH,
    join(__dirname, "skulk_node_napi.node"),
  ].filter(Boolean);
  for (const path of candidates) {
    if (existsSync(path)) {
      return require(path);
    }
  }
  const pkg = platformPackageName();
  if (pkg) {
    try {
      return require(pkg);
    } catch {
      // Fall through to build instructions below.
    }
  }
  throw new Error(
    "Native skulk_node_napi.node addon not found. Install the platform package " +
      `(${pkg ?? `${process.platform}-${process.arch}`}) or build from source with ` +
      "`cargo build -p skulk-node-napi` and copy the compiled cdylib to bindings/node/skulk_node_napi.node."
  );
}

function decodeNativeFrame(raw) {
  if (!raw) {
    return null;
  }
  const meta = JSON.parse(raw.metaJson);
  let media = null;
  if (meta.media_meta) {
    if (meta.media_meta.kind === "inline") {
      media = {
        kind: "inline",
        mediaType: meta.media_meta.media_type,
        data: raw.mediaData ?? Buffer.alloc(0),
        codec: meta.media_meta.codec ?? null,
        sampleRate: meta.media_meta.sample_rate ?? null,
        channels: meta.media_meta.channels ?? null,
        timestampSeconds: meta.media_meta.timestamp_seconds ?? null,
        durationSeconds: meta.media_meta.duration_seconds ?? null,
      };
    } else {
      media = meta.media_meta;
    }
  }
  return {
    callId: meta.call_id,
    direction: meta.direction,
    sequence: meta.sequence,
    kind: meta.kind,
    synthetic: Boolean(meta.synthetic),
    payload: meta.payload ?? null,
    media,
    error: meta.error ?? null,
  };
}

function encodeChunkArgs(chunk = {}) {
  const payloadJson =
    chunk && chunk.payload !== undefined && chunk.payload !== null
      ? JSON.stringify(chunk.payload)
      : null;
  let mediaMetaJson = null;
  let mediaData = null;
  if (chunk && chunk.media) {
    const m = chunk.media;
    if (m.data !== undefined && m.data !== null) {
      mediaData = Buffer.isBuffer(m.data) ? m.data : Buffer.from(m.data);
      mediaMetaJson = JSON.stringify({
        mediaType: m.mediaType ?? m.media_type,
        codec: m.codec ?? null,
        sampleRate: m.sampleRate ?? m.sample_rate ?? null,
        channels: m.channels ?? null,
        timestampSeconds: m.timestampSeconds ?? m.timestamp_seconds ?? null,
        durationSeconds: m.durationSeconds ?? m.duration_seconds ?? null,
      });
    } else {
      mediaMetaJson = JSON.stringify(m);
    }
  }
  return { payloadJson, mediaMetaJson, mediaData };
}

/**
 * Caller-side streaming handle returned by `node.openStream(...)`.
 * Supports `for await (const frame of stream)` plus `sendChunk`, `complete`, and `cancel`.
 */
export class CapabilityStream {
  #native;
  #openResult;

  constructor(nativeSession) {
    this.#native = nativeSession;
    this.#openResult = JSON.parse(nativeSession.openResultJson());
  }

  get openResult() {
    return this.#openResult;
  }

  get hasInput() {
    return this.#native.hasInput();
  }

  async nextFrame() {
    return decodeNativeFrame(await this.#native.nextFrame());
  }

  async *[Symbol.asyncIterator]() {
    while (true) {
      const frame = await this.nextFrame();
      if (!frame) {
        return;
      }
      yield frame;
    }
  }

  async sendChunk(chunk = {}) {
    const { payloadJson, mediaMetaJson, mediaData } = encodeChunkArgs(chunk);
    await this.#native.sendChunk(payloadJson, mediaMetaJson, mediaData);
  }

  async complete() {
    await this.#native.complete();
  }

  async cancel() {
    await this.#native.cancel();
  }
}

/**
 * Provider-side streaming context passed to handlers registered via `node.registerStreamCapability(...)`.
 */
export class CapabilityStreamContext {
  #native;
  #call;

  constructor(nativeCtx) {
    this.#native = nativeCtx;
    this.#call = JSON.parse(nativeCtx.callJson());
  }

  get call() {
    return this.#call;
  }

  isCancelled() {
    return this.#native.isCancelled();
  }

  async nextInput() {
    return decodeNativeFrame(await this.#native.nextInput());
  }

  async *inputs() {
    while (true) {
      const frame = await this.nextInput();
      if (!frame) {
        return;
      }
      yield frame;
    }
  }

  async sendChunk(chunk = {}) {
    const { payloadJson, mediaMetaJson, mediaData } = encodeChunkArgs(chunk);
    await this.#native.sendChunk(payloadJson, mediaMetaJson, mediaData);
  }
}

/**
 * Compute the canonical 16-hex `descriptor_revision` for a `CapabilityDescriptor`
 * (for example, a descriptor returned by `node.describePeer(...)`).
 */
export function descriptorRevision(descriptor) {
  const { descriptorRevisionJson } = loadNativeAddon();
  return descriptorRevisionJson(JSON.stringify(descriptor));
}

/**
 * First-class Skulk Capability & App Node for Node.js / TypeScript servers.
 *
 * Supports:
 * - `mode: "embedded"` (default, production): runs the Rust libp2p + Zenoh mTLS
 *   fabric node directly inside this Node.js process via N-API (~15-20 MB RSS).
 * - `mode: "sidecar"` (dev hot-reload): connects to a running `skulk-capnode --dev-sidecar`
 *   over loopback so Express/Next.js restarts never flap the cluster PeerId.
 */
export class SkulkNode {
  #mode;
  #native;
  #sidecarUrl;
  #cachedNodeId;
  #cachedOpenAiBaseUrl;

  constructor({ mode, native = null, sidecarUrl = null, nodeId = "", openAiBaseUrl = null }) {
    this.#mode = mode;
    this.#native = native;
    this.#sidecarUrl = sidecarUrl ? sidecarUrl.replace(/\/+$/, "") : null;
    this.#cachedNodeId = nodeId;
    this.#cachedOpenAiBaseUrl = openAiBaseUrl;
  }

  /**
   * Start or attach a Skulk Capability / App Node.
   */
  static async start(options = {}) {
    const mode = options.mode ?? "embedded";
    if (mode === "sidecar") {
      if (!options.sidecarUrl) {
        throw new Error('mode: "sidecar" requires options.sidecarUrl (e.g. "http://127.0.0.1:54321")');
      }
      const base = options.sidecarUrl.replace(/\/+$/, "");
      const resp = await fetch(`${base}/sidecar/info`);
      if (!resp.ok) {
        throw new Error(`Failed to reach skulk-capnode sidecar at ${base}: HTTP ${resp.status}`);
      }
      const info = await resp.json();
      return new SkulkNode({
        mode: "sidecar",
        sidecarUrl: base,
        nodeId: info.node_id,
        openAiBaseUrl: info.local_openai_base_url ?? null,
      });
    }

    const { NativeSkulkNode } = loadNativeAddon();
    const native = await NativeSkulkNode.start(JSON.stringify(options));
    return new SkulkNode({
      mode: "embedded",
      native,
      nodeId: native.nodeId(),
      openAiBaseUrl: native.localOpenAiBaseUrl() ?? null,
    });
  }

  nodeId() {
    return this.#cachedNodeId;
  }

  localOpenAiBaseUrl() {
    return this.#cachedOpenAiBaseUrl;
  }

  async zenohListenAddresses() {
    if (this.#mode === "sidecar") {
      const resp = await fetch(`${this.#sidecarUrl}/sidecar/info`);
      const info = await resp.json();
      return info.zenoh_listen ?? [];
    }
    return this.#native.zenohListenAddresses();
  }

  async zenohPeerCount() {
    if (this.#mode === "sidecar") {
      const resp = await fetch(`${this.#sidecarUrl}/sidecar/info`);
      const info = await resp.json();
      return info.zenoh_peers ?? 0;
    }
    return this.#native.zenohPeerCount();
  }

  async peers() {
    if (this.#mode === "sidecar") {
      const resp = await fetch(`${this.#sidecarUrl}/sidecar/peers`);
      const data = await resp.json();
      return data.peers ?? [];
    }
    return JSON.parse(await this.#native.peersJson());
  }

  /**
   * Register a JS/TS async handler as a live schema-validated Skulk capability.
   * Returns the pinned 16-hex `descriptor_revision`.
   */
  async registerCapability(descriptor, handler) {
    if (this.#mode === "sidecar") {
      throw new Error('registerCapability is supported in mode: "embedded"');
    }
    if (typeof handler !== "function") {
      throw new TypeError("handler must be an async function (call) => object");
    }
    const wrapped = async (callJson) => {
      const call = JSON.parse(callJson);
      const result = await handler(call);
      return JSON.stringify(result);
    };
    return this.#native.registerCapability(JSON.stringify(descriptor), wrapped);
  }

  /**
   * Register a JS/TS async streaming handler (`server_streaming`, `client_streaming`, or `bidirectional`).
   * Returning an object emits a `completed` frame with that final payload.
   * Returns the pinned 16-hex `descriptor_revision`.
   */
  async registerStreamCapability(descriptor, handler) {
    if (this.#mode === "sidecar") {
      throw new Error('registerStreamCapability is supported in mode: "embedded"');
    }
    if (typeof handler !== "function") {
      throw new TypeError("handler must be an async function (ctx) => object | null | void");
    }
    const wrapped = async (nativeCtx) => {
      const ctx = new CapabilityStreamContext(nativeCtx);
      const result = await handler(ctx);
      if (result === undefined || result === null) {
        return null;
      }
      return JSON.stringify(result);
    };
    return this.#native.registerStreamCapability(JSON.stringify(descriptor), wrapped);
  }

  /**
   * Open a streaming capability (`server_streaming`, `client_streaming`, or `bidirectional`)
   * on a remote peer over unicast Zenoh `PROVIDER_RPC` + `PROVIDER_DATA`.
   */
  async openStream({
    targetNode,
    capabilityId,
    version,
    descriptorRevision,
    payload = {},
    timeoutSeconds,
    callerContext,
  }) {
    if (this.#mode === "sidecar") {
      throw new Error('openStream is supported in mode: "embedded"');
    }
    const session = await this.#native.openStream(
      JSON.stringify({
        targetNode,
        capabilityId,
        version,
        descriptorRevision,
        payload,
        timeoutSeconds,
        callerContext,
      })
    );
    return new CapabilityStream(session);
  }

  async describePeer(targetNode) {
    if (this.#mode === "sidecar") {
      const resp = await fetch(`${this.#sidecarUrl}/sidecar/describe`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ node_id: targetNode }),
      });
      const data = await resp.json();
      if (!data.ok) {
        throw new Error(data.error ?? "describe failed");
      }
      return data.capabilities;
    }
    return JSON.parse(await this.#native.describePeerJson(targetNode));
  }

  async callCapability({
    targetNode,
    capabilityId,
    version,
    descriptorRevision,
    payload,
    timeoutSeconds,
    callerContext,
  }) {
    if (this.#mode === "sidecar") {
      const resp = await fetch(`${this.#sidecarUrl}/sidecar/call`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          target_node: targetNode,
          capability_id: capabilityId,
          version,
          descriptor_revision: descriptorRevision,
          payload,
          timeout_seconds: timeoutSeconds,
          caller_context: callerContext,
        }),
      });
      return resp.json();
    }
    const raw = await this.#native.callCapabilityJson(
      JSON.stringify({
        targetNode,
        capabilityId,
        version,
        descriptorRevision,
        payload,
        timeoutSeconds,
        callerContext,
      })
    );
    return JSON.parse(raw);
  }

  async listModels() {
    if (this.#mode === "sidecar") {
      if (!this.#cachedOpenAiBaseUrl) {
        throw new Error("sidecar does not have --openai-proxy enabled");
      }
      const resp = await fetch(`${this.#cachedOpenAiBaseUrl}/models`);
      return resp.json();
    }
    return JSON.parse(await this.#native.listModelsJson());
  }

  async chatCompletions(body) {
    if (this.#mode === "sidecar") {
      if (!this.#cachedOpenAiBaseUrl) {
        throw new Error("sidecar does not have --openai-proxy enabled");
      }
      const resp = await fetch(`${this.#cachedOpenAiBaseUrl}/chat/completions`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      return resp.json();
    }
    return JSON.parse(await this.#native.chatCompletionsJson(JSON.stringify(body)));
  }

  async embeddings(body) {
    if (this.#mode === "sidecar") {
      if (!this.#cachedOpenAiBaseUrl) {
        throw new Error("sidecar does not have --openai-proxy enabled");
      }
      const resp = await fetch(`${this.#cachedOpenAiBaseUrl}/embeddings`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      return resp.json();
    }
    return JSON.parse(await this.#native.embeddingsJson(JSON.stringify(body)));
  }

  async shutdown() {
    if (this.#mode === "embedded" && this.#native) {
      await this.#native.shutdown();
    }
  }
}
