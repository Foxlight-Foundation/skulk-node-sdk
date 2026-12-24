# Node.js & TypeScript App Servers (`@foxlight/skulk-node-sdk`)

`@foxlight/skulk-node-sdk` lets any Node.js or TypeScript server (Express, Fastify, Next.js, Hono, or `node:http`) join a Skulk cluster as a first-class non-inference App Node.

---

## 1. Building the Native Addon

Requires **Rust 1.94+** and **Node.js 22+**:

```bash
cargo build -p skulk-node-napi

# macOS
cp target/debug/libskulk_node_napi.dylib bindings/node/skulk_node_napi.node

# Linux
cp target/debug/libskulk_node_napi.so bindings/node/skulk_node_napi.node
```

> **Tip:** You can also point `SKULK_NODE_NAPI_PATH=/path/to/skulk_node_napi.node` if you keep the compiled `.node` binary outside `bindings/node/`.

---

## 2. Choosing a Mode: `embedded` vs `sidecar`

| Mode | Best For | How It Works |
| --- | --- | --- |
| `mode: "embedded"` (default) | **Production & tests** | Runs the Rust libp2p + Zenoh mTLS node in-process via N-API (~17 MB overhead). Supports `registerCapability()`. |
| `mode: "sidecar"` | **Local hot-reload dev** (`next dev`, `tsx watch`, `node --watch`) | Connects over loopback HTTP to a running `skulk-capnode --dev-sidecar`. Your web app restarts instantly without flapping its cluster `PeerId`. |

### Starting a Dev Sidecar

```bash
cargo run -p skulk-capnode -- \
  --openai-proxy \
  --dev-sidecar \
  --dev-sidecar-port 54321
```

Then in your app:

```ts
const node = await SkulkNode.start(
  process.env.SKULK_SIDECAR_URL
    ? { mode: "sidecar", sidecarUrl: process.env.SKULK_SIDECAR_URL }
    : {
        openaiProxy: true,
        appSurface: {
          appId: "my-company.notes",
          title: "Team Notes",
          host: "127.0.0.1",
          port: 3000,
          path: "/",
        },
      }
);
```

---

## 3. Advertising Your Web UI in the Skulk Dashboard

Pass `appSurface` to `SkulkNode.start(...)`:

```ts
const node = await SkulkNode.start({
  appSurface: {
    appId: "acme.support-desk",
    title: "Support Desk",
    scheme: "http", // or "https"
    host: "127.0.0.1", // or your LAN / Tailscale IP
    port: 3000,
    path: "/",
  },
});
```

Skulk validates the URL (no credentials, no control characters, valid scheme/port) and advertises a `CapabilityNodeSummary` with an `"open-app"` surface action so operators can launch your web app directly from the Skulk Dashboard.

---

## 4. Hosting Schema-Validated Capabilities from JS/TS

In `embedded` mode, register any async (or sync) JavaScript function as a fabric capability:

```ts
const revision = await node.registerCapability(
  {
    id: "tickets.summarize",
    version: "1.0.0",
    title: "Summarize Support Ticket",
    description: "Fetches a ticket from the app DB and summarizes it.",
    input_schema: {
      type: "object",
      properties: {
        ticket_id: { type: "string", minLength: 1 },
      },
      required: ["ticket_id"],
      additionalProperties: false,
    },
    output_schema: {
      type: "object",
      properties: {
        summary: { type: "string" },
        requested_by: { type: "string" },
      },
      required: ["summary"],
    },
  },
  async (call) => {
    const ticketId = String(call.payload.ticket_id);
    const subject = call.caller_context?.subject_id ?? "anonymous";
    return {
      summary: `Ticket ${ticketId} summary`,
      requested_by: subject,
    };
  }
);
```

- `registerCapability` compiles `input_schema` and `output_schema` via `skulk-capability-kernel` (Draft 2020-12) and returns the 16-hex `descriptor_revision`.
- Invalid requests are rejected with `{ ok: false, error: { code: "invalid_payload", ... } }` before your JS callback is invoked.

---

## 5. Calling Cluster LLMs (OpenAI SDK Drop-In)

When `openaiProxy: true` is set, `SkulkNode` starts a loopback-only HTTP proxy (`http://127.0.0.1:<ephemeral-port>/v1`) that discovers live Skulk API endpoints on the fabric (or uses explicit `apiEndpoints: ["http://127.0.0.1:52415"]`) with zero-buffering SSE streaming passthrough:

```ts
import OpenAI from "openai";

const openai = new OpenAI({
  baseURL: node.localOpenAiBaseUrl()!,
  apiKey: "skulk",
});

const stream = await openai.chat.completions.create({
  model: "your-mounted-model-id",
  stream: true,
  messages: [{ role: "user", content: "Explain mutual-TLS Zenoh in one sentence." }],
});

for await (const chunk of stream) {
  process.stdout.write(chunk.choices[0]?.delta?.content ?? "");
}
```

You can also call `await node.listModels()`, `await node.chatCompletions(body)`, or `await node.embeddings(body)` directly without the OpenAI SDK.

---

## 6. Discovering & Calling Remote Capabilities

```ts
import { descriptorRevision } from "@foxlight/skulk-node-sdk";

const peers = await node.peers();
const provider = peers.find((p) => p.supportsProviderRpc && p.capabilities.includes("echo"));

if (provider) {
  const descriptors = await node.describePeer(provider.nodeId);
  const echoDesc = descriptors.find((d) => d.id === "echo" && d.version === "1.0.0");
  if (!echoDesc) {
    throw new Error("peer does not expose echo@1.0.0");
  }

  const result = await node.callCapability({
    targetNode: provider.nodeId,
    capabilityId: "echo",
    version: "1.0.0",
    descriptorRevision: descriptorRevision(echoDesc),
    payload: { text: "hello from Node.js" },
    timeoutSeconds: 10,
    callerContext: {
      app_id: "acme.support-desk",
      subject_id: "user-42",
    },
  });

  if (!result.ok) {
    console.error("Capability failed:", result.error);
  } else {
    console.log("Result:", result.result);
  }
}
```

---

## 7. Streaming Binary Capabilities (`PROVIDER_DATA`)

Use `registerStreamCapability` and `openStream` to host or consume `server_streaming`, `client_streaming`, and `bidirectional` capabilities with zero-base64 `Buffer` / `Uint8Array` binary media attachments (up to 1 MiB per frame):

```ts
// Provider side
const streamRev = await node.registerStreamCapability(
  {
    id: "audio.echo",
    version: "1.0.0",
    title: "Bidirectional Audio Echo",
    description: "Echoes raw binary PCM chunks over Zenoh PROVIDER_DATA.",
    io_mode: "bidirectional",
    input_schema: { type: "object" },
    input_chunk_schema: { type: "object" },
    output_chunk_schema: { type: "object" },
  },
  async (ctx) => {
    let totalBytes = 0;
    for await (const frame of ctx.inputs()) {
      if (frame.kind === "chunk" && frame.media?.kind === "inline") {
        totalBytes += frame.media.data.length;
        await ctx.sendChunk({
          payload: { echoed: frame.media.data.length },
          media: {
            mediaType: frame.media.mediaType,
            data: frame.media.data,
            codec: frame.media.codec,
            sampleRate: frame.media.sampleRate,
            channels: frame.media.channels,
          },
        });
      } else if (frame.kind === "completed") {
        break;
      }
    }
    return { total_bytes: totalBytes };
  }
);

// Caller side
const stream = await caller.openStream({
  targetNode: providerNodeId,
  capabilityId: "audio.echo",
  version: "1.0.0",
  descriptorRevision: streamRev,
  payload: {},
});
await stream.sendChunk({
  media: { mediaType: "audio/pcm", data: Buffer.from([1, 2, 3, 4]), sampleRate: 24000, channels: 1 },
});
await stream.complete(); // half-closes input without stopping provider output

for await (const frame of stream) {
  if (frame.kind === "chunk" && frame.media?.kind === "inline") {
    console.log("Received bytes:", frame.media.data.length);
  } else if (frame.kind === "completed") {
    console.log("Final summary:", frame.payload);
    break;
  }
}
```

---

## 8. Graceful Shutdown

Always call `await node.shutdown()` on `SIGINT` / `SIGTERM`. This stops the loopback OpenAI proxy, closes the Zenoh + libp2p sessions, and releases registered N-API `ThreadsafeFunction` callbacks so Node.js exits cleanly with zero hanging handles:

```ts
async function shutdown() {
  server.close();
  await node.shutdown();
  process.exit(0);
}
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
```

---

## 8. Complete Runnable Example

See [`examples/node-app-server/server.mjs`](../examples/node-app-server/server.mjs) for a full, zero-dependency HTTP server you can run right away.
