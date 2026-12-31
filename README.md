# skulk-node-sdk

**Build lightweight Capability Nodes, AI Agents, and full-stack Client-Server App Nodes directly on the Skulk fabric — in Rust, Node.js/TypeScript, or Python.**

[![CI](https://github.com/Foxlight-Foundation/skulk-node-sdk/actions/workflows/ci.yml/badge.svg)](https://github.com/Foxlight-Foundation/skulk-node-sdk/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE.md)

`skulk-node-sdk` embeds Skulk's libp2p + mutual-TLS Zenoh fabric runtime (`NETWORK_VERSION = v0.0.3`) and `skulk-capability-kernel` schema validator directly inside your service or standalone binary — **without** pulling in Python, MLX, PyTorch, or any inference engine.

| Metric | `skulk-capnode` (release, Apple Silicon) | Full Skulk Inference Node |
| --- | --- | --- |
| Binary / install footprint | **~12 MB** static binary | Python + MLX/CUDA + model runtimes |
| Idle memory (`phys_footprint` / RSS) | **~5.8 MB** / ~17 MB RSS | ~250–600+ MB before model load |
| Cold startup time | **~7 ms** | Seconds |
| Inbound HTTP port required | **None** (zero port `52415` conflicts) | `52415` |
| Fabric role | `participation="capability"`, `api_available=false` | `full` / `management` |

---

## When Should I Use `skulk-node-sdk`?

Choose the right Foxlight tool for what you are building:

| What you are building | Use |
| --- | --- |
| A **standalone client-server web app** (Express, Next.js, Fastify, FastAPI, Django, Axum) that joins a Skulk cluster, shows up in the Skulk Dashboard, calls cluster LLMs, and exposes capabilities | **`skulk-node-sdk`** (`@foxlight/skulk-node-sdk` / `skulk-node-sdk` / `skulk-fabric-core`) |
| A **tiny headless capability node** on a Raspberry Pi, VPS, container, or sidecar serving tools/integrations without running local models | **`skulk-capnode`** or **`skulk-fabric-core`** |
| A **sandboxed plugin installed and supervised inside Skulk's plugin manager** (with catalog distribution, lifecycle management, and settings UI) | [`skulk-capability-sdk`](https://github.com/Foxlight-Foundation/skulk-capability-sdk) (can *also* be hosted by `skulk-capnode --plugin-startup`) |
| A **GPU/Apple Silicon node that serves LLMs, speech, or image models** | [`Skulk`](https://github.com/Foxlight-Foundation/Skulk) |

---

## Post-quantum security

Skulk is adding post-quantum key exchange and signatures, with a target of
mid-February 2027. This SDK runs Skulk's own network code, so update to the
SDK release that matches the new Skulk version. Your node gets the new key
exchange only through that update, and it may need it to join a cluster after
the February change to cluster connections. See the
[developer guide](https://developers.foxlight.ai/post-quantum/).

---

## Architecture at a Glance

```text
┌──────────────────────────────────────────────────────────────────────┐
│  Your App Server / Agent (Node.js, Python, Rust, or skulk-capnode)   │
│                                                                      │
│  ┌─────────────────────────┐     ┌────────────────────────────────┐  │
│  │  Web UI / HTTP Server   │     │  Capability Handlers           │  │
│  │  (appSurface in         │     │  • In-process JS/Py/Rust       │  │
│  │   Skulk Dashboard)      │     │  • Out-of-process plugins      │  │
│  └───────────┬─────────────┘     │    (skulk.transport/1 UDS)     │  │
│              │                   └───────────────┬────────────────┘  │
│              │  OpenAI SDK                       │ Draft 2020-12     │
│              ▼  (optional)                       ▼ Schema Guard      │
│  ┌─────────────────────────┐     ┌────────────────────────────────┐  │
│  │  LocalOpenAiProxy       │     │  skulk-capability-host         │  │
│  │  http://127.0.0.1:<p>/v1│     │  (skulk-capability-kernel)     │  │
│  └───────────┬─────────────┘     └───────────────┬────────────────┘  │
│              └─────────────────┬─────────────────┘                   │
│                                ▼                                     │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │  skulk-fabric-core (Rust)                                      │  │
│  │  • libp2p peer discovery + NodeResources/Capabilities telemetry│  │
│  │  • Mutual-TLS Zenoh unicast PROVIDER_RPC + PROVIDER_DATA       │  │
│  │  • Open-core hooks: TrustProvider, RelayTransport, Policy      │  │
│  └────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────┬───────────────────────────────────┘
                                   │ Mutual-TLS Zenoh + libp2p
                                   ▼
                 Skulk Cluster (Inference Nodes, Dashboard, Peers)
```

Key guarantees:
- **Same-host coexistence:** Run `skulk-capnode` or an embedded App Node on the exact same machine as a full Skulk node — ephemeral ports and `api_available=false` ensure zero port `52415` conflicts and zero master-election interference.
- **Strict contract enforcement:** Every incoming capability call is validated against its compiled JSON Schema (Draft 2020-12 via `skulk-capability-kernel`) and pinned 16-hex `descriptor_revision` *before* your handler executes.
- **Per-user attribution (`ScopedCallerContext`):** App servers can pass `{ app_id, subject_id, tenant_id, session_id }` on calls so downstream capabilities enforce per-user isolation without sharing cluster credentials.
- **Hot-reload dev workflow (`--dev-sidecar`):** During local development (`next dev`, `node --watch`, `uvicorn --reload`), run `skulk-capnode --dev-sidecar` once and attach your app with `mode: "sidecar"` so code reloads never flap your cluster `PeerId`.

---

## Documentation Guides

Read the in-depth guides in [`docs/`](docs/):

- **[Architecture & Wire Protocol](docs/architecture.md)** — Fabric topology, `PROVIDER_RPC` / `PROVIDER_DATA` framing, schema validation, `ScopedCallerContext`, and open-core extension hooks (`TrustProvider`, `RelayTransport`, `PolicyInterceptor`).
- **[Node.js & TypeScript App Servers](docs/node-app-server.md)** — Building Express, Next.js, Fastify, or `node:http` App Nodes with embedded N-API mode, `--dev-sidecar` hot-reload, Dashboard `appSurface`, and drop-in OpenAI SDK usage.
- **[Python App Servers & Agents](docs/python-guide.md)** — Building thin Python (`>= 3.13`) asyncio/FastAPI services with zero MLX/Torch dependencies, embedded & sidecar modes, and `maturin` wheel builds.
- **[Rust SDK & `skulk-capnode` CLI](docs/rust-and-cli.md)** — Embedding `skulk-fabric-core` + `skulk-capability-host`, unary and bidirectional binary streaming handlers, `--plugin-startup` (`skulk.transport/1` UDS), custom hooks, and full CLI flag reference.

---

## Runnable Examples

Every example is tested and runnable directly from this repository:

| Example | Language | Demonstrates |
| --- | --- | --- |
| [`examples/node-app-server/`](examples/node-app-server/) | Node.js (zero npm deps) | HTTP web UI + Dashboard `appSurface` + `app.greet@1.0.0` capability + `/api/models` & `/api/chat` via cluster LLM proxy + embedded & `--dev-sidecar` modes |
| [`examples/python-app-server/`](examples/python-app-server/) | Python 3.13 (stdlib only) | Async HTTP API + Dashboard `app_surface` + `py.greet@1.0.0` capability + cluster LLM calls + embedded & `--dev-sidecar` modes |
| [`crates/skulk-capability-host/examples/streaming_node.rs`](crates/skulk-capability-host/examples/streaming_node.rs) | Rust | Hosting both a unary capability and a bidirectional binary streaming capability over live mutual-TLS Zenoh |

---

## 60-Second Quickstarts

### Install Prebuilt `v0.1.1` Releases (No Rust Required)

Prebuilt, CI-tested artifacts with `SHA256SUMS` are published on the [**`v0.1.1` GitHub Release**](https://github.com/Foxlight-Foundation/skulk-node-sdk/releases/tag/v0.1.1) for **macOS Apple Silicon (`darwin-arm64`)**, **Linux x86_64 (`linux-x64-gnu`)**, **Linux ARM64 (`linux-arm64-gnu`)**, and **Windows x64 (`win32-x64-msvc`)**:

#### Standalone CLI (`skulk-capnode`)

**macOS & Linux via Homebrew:**

```bash
brew install Foxlight-Foundation/skulk/skulk-capnode
skulk-capnode --echo-demo
```

**Direct archive download (macOS, Linux, or Windows):**

```bash
# macOS Apple Silicon (swap darwin-arm64 for linux-x64-gnu or linux-arm64-gnu; Windows uses .zip)
curl -fsSLO https://github.com/Foxlight-Foundation/skulk-node-sdk/releases/download/v0.1.1/skulk-capnode-v0.1.1-darwin-arm64.tar.gz
curl -fsSLO https://github.com/Foxlight-Foundation/skulk-node-sdk/releases/download/v0.1.1/SHA256SUMS
grep skulk-capnode-v0.1.1-darwin-arm64.tar.gz SHA256SUMS | shasum -a 256 -c -
tar -xzf skulk-capnode-v0.1.1-darwin-arm64.tar.gz
./skulk-capnode --echo-demo
```

#### Python (`skulk-node-sdk`, Python 3.13+ ABI3 wheel)

```bash
# macOS Apple Silicon (Linux: manylinux_2_34_x86_64 / manylinux_2_34_aarch64; Windows: win_amd64)
pip install https://github.com/Foxlight-Foundation/skulk-node-sdk/releases/download/v0.1.1/skulk_node_sdk-0.1.1-cp313-abi3-macosx_11_0_arm64.whl
```

#### Node.js / TypeScript (`@foxlight/skulk-node-sdk`, Node.js 22+)

```bash
# macOS Apple Silicon (swap darwin-arm64 for linux-x64-gnu, linux-arm64-gnu, or win32-x64-msvc)
npm install --omit=optional \
  https://github.com/Foxlight-Foundation/skulk-node-sdk/releases/download/v0.1.1/foxlight-skulk-node-sdk-0.1.1.tgz \
  https://github.com/Foxlight-Foundation/skulk-node-sdk/releases/download/v0.1.1/foxlight-skulk-node-sdk-darwin-arm64-0.1.1.tgz
```

---

### Building from Source (or Running Repo Examples)

To hack on the SDK or run the repository's example apps from source:
- **Rust `>= 1.94`** (`rustup toolchain install 1.94.1`)
- **Node.js `>= 22`** (for the Node.js/TypeScript binding)
- **Python `>= 3.13`** (for the Python binding)

### 1. Standalone CLI Daemon (`skulk-capnode`)

```bash
# Build the ~12 MB release binary
cargo build --release -p skulk-capnode

# Join your local Skulk cluster and serve the built-in echo@1.0.0 capability
./target/release/skulk-capnode --echo-demo

# Run as a dev sidecar + loopback OpenAI proxy for hot-reloading web apps
./target/release/skulk-capnode --openai-proxy --dev-sidecar --dev-sidecar-port 54321

# Host an out-of-process skulk.transport/1 plugin bundle
./target/release/skulk-capnode --plugin-startup ./plugin-startup.json
```

### 2. Node.js / TypeScript (`@foxlight/skulk-node-sdk`)

```bash
# Build the native N-API addon
cargo build -p skulk-node-napi
cp target/debug/libskulk_node_napi.dylib bindings/node/skulk_node_napi.node  # .so on Linux

# Run the zero-dependency Node.js App Server example
node examples/node-app-server/server.mjs
```

```ts
import OpenAI from "openai";
import { SkulkNode } from "@foxlight/skulk-node-sdk";

// Production: embedded in-process Rust node (~17 MB RSS, zero sidecar)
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

// Use the official OpenAI SDK pointed directly at your Skulk cluster:
const openai = new OpenAI({
  baseURL: node.localOpenAiBaseUrl()!,
  apiKey: "skulk",
});

// Expose a schema-validated capability to every peer on the fabric:
const rev = await node.registerCapability(
  {
    id: "notes.search",
    version: "1.0.0",
    title: "Search Notes",
    description: "Searches workspace notes for a caller.",
    input_schema: {
      type: "object",
      properties: { query: { type: "string", minLength: 1 } },
      required: ["query"],
      additionalProperties: false,
    },
    output_schema: {
      type: "object",
      properties: { hits: { type: "array", items: { type: "string" } } },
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
# Build the native PyO3 extension (zero MLX/Torch/FastAPI deps)
PY=$(which python3)  # Python 3.13+
PYO3_PYTHON="$PY" cargo build -p skulk-node-py --features extension-module
cp target/debug/lib_skulk_node_sdk.dylib bindings/python/python/skulk_node_sdk/_skulk_node_sdk.so  # .so on Linux

# Run the stdlib-only Python App Server example
"$PY" examples/python-app-server/server.py
```

```python
import asyncio
from skulk_node_sdk import SkulkNode

async def main() -> None:
    async with await SkulkNode.start(openai_proxy=True) as node:
        print("NodeId:", node.node_id)
        print("OpenAI base URL:", node.local_openai_base_url)

        async def handle_greet(call: dict) -> dict:
            who = call["payload"]["name"]
            subject = (call.get("caller_context") or {}).get("subject_id", "anonymous")
            return {"greeting": f"Hello, {who}!", "subject": subject}

        await node.register_capability(
            {
                "id": "greet",
                "version": "1.0.0",
                "title": "Greeter",
                "description": "Greets a caller.",
                "input_schema": {
                    "type": "object",
                    "properties": {"name": {"type": "string"}},
                    "required": ["name"],
                    "additionalProperties": False,
                },
            },
            handle_greet,
        )
        await asyncio.Event().wait()

asyncio.run(main())
```

### 4. Rust (`skulk-fabric-core` + `skulk-capability-host`)

```bash
cargo run -p skulk-capability-host --example streaming_node
```

See [`docs/rust-and-cli.md`](docs/rust-and-cli.md) for unary handlers, bidirectional binary streaming over `PROVIDER_DATA`, `SupervisedCapabilityHost`, and open-core hooks.

---

## Workspace Layout

| Path | Crate / Package | Responsibility |
| --- | --- | --- |
| `crates/skulk-fabric-core` | `skulk-fabric-core` | libp2p + Zenoh mTLS runtime, Skulk wire types, unicast `PROVIDER_RPC` + `PROVIDER_DATA`, `InferenceClient`, `LocalOpenAiProxy`, and `hooks` |
| `crates/skulk-capability-host` | `skulk-capability-host` | `InProcessCapabilityHost` (unary + streaming), `SupervisedCapabilityHost` (`skulk.transport/1` UDS), `CompositeCapabilityHost` |
| `crates/skulk-capnode` | `skulk-capnode` | Standalone CLI daemon (`--echo-demo`, `--openai-proxy`, `--dev-sidecar`, `--app-id`, `--plugin-startup`) |
| `bindings/node` | `@foxlight/skulk-node-sdk` | Node.js / TypeScript N-API binding (`embedded` & `sidecar` modes, unary + binary streaming) |
| `bindings/python` | `skulk-node-sdk` | Thin Python PyO3 wheel (`embedded` & `sidecar` modes, unary + binary streaming, zero runtime deps) |
| `examples/` | Examples | Runnable Node.js and Python App Server starters |
| `docs/` | Documentation | Architecture, Node.js, Python, and Rust/CLI guides |

---

## Running the Full Test Suite

```bash
PY=$(which python3)  # Python 3.13+

# 1. Rust clippy (zero warnings) + unit & live 2-node mTLS Zenoh tests
PYO3_PYTHON="$PY" cargo clippy --workspace --all-targets -- -D warnings
PYO3_PYTHON="$PY" cargo test --workspace

# 2. Node.js N-API tests (embedded 2-node mTLS Zenoh + live --dev-sidecar)
cargo build -p skulk-node-napi -p skulk-capnode
cp target/debug/libskulk_node_napi.dylib bindings/node/skulk_node_napi.node  # .so on Linux
SKULK_LIBP2P_NAMESPACE="node-napi-smoke-isolated" npm --prefix bindings/node test

# 3. Python PyO3 tests (embedded 2-node mTLS Zenoh + live --dev-sidecar)
PYO3_PYTHON="$PY" cargo build -p skulk-node-py --features extension-module
cp target/debug/lib_skulk_node_sdk.dylib bindings/python/python/skulk_node_sdk/_skulk_node_sdk.so  # .so on Linux
"$PY" bindings/python/tests/test_smoke.py
```

---

## License

MIT — see [LICENSE.md](LICENSE.md).
