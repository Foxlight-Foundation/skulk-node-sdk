import { createRequire } from "node:module";
import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const require = createRequire(import.meta.url);
const __dirname = dirname(fileURLToPath(import.meta.url));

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
  throw new Error(
    "Native skulk_node_napi.node addon not found. Build with `cargo build -p skulk-node-napi` " +
      "and copy target/{debug,release}/libskulk_node_napi.{dylib,so} to bindings/node/skulk_node_napi.node."
  );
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
