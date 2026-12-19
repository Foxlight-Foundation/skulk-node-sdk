# skulk-node-sdk

Ultra-lightweight Rust SDK, standalone daemon (`skulk-capnode`), and native Node.js / Python bindings for building **Skulk Capability Nodes** and **Skulk App Nodes**.

## Why `skulk-node-sdk`?

- **Tiny Footprint:** `skulk-capnode` compiles to a ~12 MB static binary with ~5.8 MB macOS `phys_footprint` (~17 MB RSS) and ~7 ms startup — no Python runtime, no MLX/PyTorch, no inference stack required.
- **Same-Host Coexistence:** Capability & App Nodes advertise `participation = "capability"` and `api_available = false`, serving capability discovery, unary RPC, and streaming control over unicast mutual-TLS Zenoh (`provider_rpc/<node_id>` + `provider_data/<node_id>`) with zero inbound port `52415` conflicts.
- **First-Class App Nodes:** Client-server apps (Express, Next.js, Fastify, FastAPI, Django, Axum) can embed the Skulk fabric directly in-process, advertise launchable `CapabilityNodeSurface` UIs in the Skulk Dashboard, serve schema-validated capabilities, forward per-user `ScopedCallerContext`, and call cluster LLMs through an opt-in loopback OpenAI-compatible proxy (`http://127.0.0.1:<port>/v1`).
- **Hot-Reload Friendly (`--dev-sidecar`):** During local web development (`next dev`, `tsx watch`, `uvicorn --reload`), run `skulk-capnode --dev-sidecar` once and attach your app with `mode: "sidecar"` so restarts never flap the cluster PeerId.
- **Unified Capability Hosting (`skulk-capability-host`):** Combines in-process handlers (`InProcessCapabilityHost`, Draft 2020-12 JSON Schema validated via `skulk-capability-kernel`) and out-of-process `skulk.transport/1` packages (`SupervisedCapabilityHost`) behind one `CompositeCapabilityHost`.
- **Open-Core Extension Hooks (`skulk_fabric_core::hooks`):** Clean trait boundaries (`TrustProvider`, `RelayTransport`, `PolicyInterceptor`) with open-source LAN/Tailscale + PSK defaults so commercial WAN relays, enterprise PKI/mTLS, and policy/metering engines plug in cleanly from external crates.

## Workspace Layout

| Path | Description |
| --- | --- |
| `crates/skulk-fabric-core` | libp2p + Zenoh mTLS fabric runtime, Skulk wire types, unicast `PROVIDER_RPC` + `PROVIDER_DATA` streaming, `InferenceClient`, `LocalOpenAiProxy`, and open-core hooks |
| `crates/skulk-capability-host` | `InProcessCapabilityHost` (unary & streaming), `SupervisedCapabilityHost` (`skulk.transport/1` UDS), and `CompositeCapabilityHost` |
| `crates/skulk-capnode` | Standalone static CLI daemon with `--echo-demo`, `--openai-proxy`, `--dev-sidecar`, `--app-id`, and `--plugin-startup` |
| `bindings/node` | `@foxlight/skulk-node-sdk` — Node.js / TypeScript N-API binding (`embedded` & `sidecar` modes) |
| `bindings/python` | `skulk-node-sdk` — thin Python PyO3 wheel (`embedded` & `sidecar` modes, zero MLX/Torch/FastAPI deps) |
| `examples/node-app-server` | Zero-dependency runnable Node.js App Server hosting a web UI, capability, and cluster OpenAI proxy |

## Quickstarts

### 1. Standalone Daemon (`skulk-capnode`)

```bash
# Build release binary
cargo build --release -p skulk-capnode

# Run an echo capability node alongside a local Skulk cluster
./target/release/skulk-capnode --echo-demo

# Run as a dev sidecar with an opt-in loopback OpenAI proxy for hot-reloading web apps
./target/release/skulk-capnode --openai-proxy --dev-sidecar --dev-sidecar-port 54321

# Host an out-of-process skulk.transport/1 plugin bundle
./target/release/skulk-capnode --plugin-startup ./plugin-startup.json
```

### 2. Node.js / TypeScript (`@foxlight/skulk-node-sdk`)

```bash
cargo build -p skulk-node-napi
cp target/debug/libskulk_node_napi.dylib bindings/node/skulk_node_napi.node  # .so on Linux
```

```ts
import { SkulkNode } from "@foxlight/skulk-node-sdk";

// Production: embedded in-process Rust node (zero sidecar)
// Dev hot-reload: SkulkNode.start({ mode: "sidecar", sidecarUrl: "http://127.0.0.1:54321" })
const node = await SkulkNode.start({
  openaiProxy: true,
  appSurface: {
    appId: "notes.app",
    title: "Team Notes",
    host: "127.0.0.1",
    port: 3000,
    path: "/",
  },
});

// Point any OpenAI SDK client straight at the cluster:
// new OpenAI({ baseURL: node.localOpenAiBaseUrl(), apiKey: "skulk" })

const rev = await node.registerCapability(
  {
    id: "notes.search",
    version: "1.0.0",
    title: "Search Notes",
    description: "Searches workspace notes.",
    input_schema: {
      type: "object",
      properties: { query: { type: "string" } },
      required: ["query"],
      additionalProperties: false,
    },
    output_schema: {
      type: "object",
      properties: { hits: { type: "array" } },
      required: ["hits"],
    },
  },
  async (call) => ({
    hits: [`Matched '${call.payload.query}' for ${call.caller_context?.subject_id ?? "anonymous"}`],
  })
);
```

### 3. Python (`skulk-node-sdk`)

```bash
PY=$(uv python find 3.13)
PYO3_PYTHON="$PY" cargo build -p skulk-node-py --features extension-module
cp target/debug/lib_skulk_node_sdk.dylib bindings/python/python/skulk_node_sdk/_skulk_node_sdk.so
# Or build a distributable wheel with maturin:
# (cd bindings/python && uv run --with maturin maturin build --release)
```

```python
import asyncio
from skulk_node_sdk import SkulkNode

async def main() -> None:
    async with await SkulkNode.start(openai_proxy=True) as node:
        print("NodeId:", node.node_id)
        print("OpenAI base URL:", node.local_openai_base_url)

        async def handle_greet(call: dict) -> dict:
            return {"greeting": f"Hello, {call['payload']['name']}!"}

        await node.register_capability(
            {
                "id": "greet",
                "version": "1.0.0",
                "title": "Greeter",
                "description": "Greets a user.",
                "input_schema": {
                    "type": "object",
                    "properties": {"name": {"type": "string"}},
                    "required": ["name"],
                    "additionalProperties": False,
                },
            },
            handle_greet,
        )

asyncio.run(main())
```

### 4. Rust (`skulk-fabric-core` + `skulk-capability-host`)

Use `FabricNode::start(NodeConfig { backend, hooks, .. })` with `InProcessCapabilityHost` (unary via `CapabilityHandler`, streaming via `StreamCapabilityHandler`), `SupervisedCapabilityHost` (`skulk.transport/1` UDS), or `CompositeCapabilityHost`.

## Running Tests & Lints

```bash
PY=$(uv python find 3.13)

# Rust lints & unit + live two-node mTLS Zenoh integration tests
PYO3_PYTHON="$PY" cargo clippy --workspace --all-targets -- -D warnings
PYO3_PYTHON="$PY" cargo test --workspace

# Node.js N-API embedded + dev-sidecar tests
cargo build -p skulk-node-napi -p skulk-capnode
cp target/debug/libskulk_node_napi.dylib bindings/node/skulk_node_napi.node
SKULK_LIBP2P_NAMESPACE="node-napi-smoke-isolated" npm --prefix bindings/node test

# Python PyO3 embedded + dev-sidecar tests
PYO3_PYTHON="$PY" cargo build -p skulk-node-py --features extension-module
cp target/debug/lib_skulk_node_sdk.dylib bindings/python/python/skulk_node_sdk/_skulk_node_sdk.so
"$PY" bindings/python/tests/test_smoke.py
```

## License

MIT — see [LICENSE.md](LICENSE.md).
