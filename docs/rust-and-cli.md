# Rust SDK & `skulk-capnode` CLI Guide

Use `skulk-fabric-core` + `skulk-capability-host` directly from Rust for maximum control — including streaming binary capabilities (`PROVIDER_DATA`), out-of-process `skulk.transport/1` plugin hosting, and custom open-core hooks — or run the standalone `skulk-capnode` daemon.

---

## 1. Embedding a Rust Capability Node

> **Important (Tokio Runtime):** Zenoh 1.9 requires Tokio's **multi-thread** runtime (`#[tokio::main]` or `#[tokio::test(flavor = "multi_thread", worker_threads = 2)]`). Do not use `current_thread`.

### Unary Capability Handler

```rust
use std::sync::Arc;
use async_trait::async_trait;
use serde_json::{Map, Value, json};
use skulk_capability_host::{CapabilityHandler, InProcessCapabilityHost};
use skulk_fabric_core::{CapabilityCall, CapabilityDescriptor, FabricNode, NodeConfig};

struct EchoHandler;

#[async_trait]
impl CapabilityHandler for EchoHandler {
    async fn handle(&self, call: CapabilityCall) -> Result<Map<String, Value>, String> {
        let mut out = Map::new();
        out.insert("echo".into(), call.payload["text"].clone());
        Ok(out)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let host = Arc::new(InProcessCapabilityHost::default());
    host.register(
        CapabilityDescriptor {
            id: "echo".into(),
            version: "1.0.0".into(),
            title: "Echo".into(),
            description: "Echoes input text.".into(),
            input_schema: json!({
                "type": "object",
                "properties": { "text": { "type": "string" } },
                "required": ["text"],
                "additionalProperties": false
            }),
            output_schema: None,
            io_mode: "unary".into(),
            input_chunk_schema: None,
            output_chunk_schema: None,
            annotations: None,
        },
        Arc::new(EchoHandler),
    )
    .await?;

    let node = FabricNode::start(NodeConfig {
        backend: Arc::clone(&host) as Arc<dyn skulk_fabric_core::CapabilityRpcBackend>,
        ..NodeConfig::default()
    })
    .await?;

    host.attach_stream_transport(node.provider_data_publisher(), node.stream_hub())
        .await;

    println!("Running as {}", node.node_id());
    tokio::signal::ctrl_c().await?;
    node.shutdown().await;
    Ok(())
}
```

---

## 2. Streaming Binary Capabilities (`PROVIDER_DATA`)

Implement `StreamCapabilityHandler` to handle `server_streaming`, `client_streaming`, or `bidirectional` capabilities with inline binary `MediaAttachment` frames (up to 1 MiB per chunk, zero base64 overhead):

```rust
use std::sync::Arc;
use async_trait::async_trait;
use serde_json::{Map, Value};
use skulk_capability_host::{StreamCapabilityHandler, StreamResponder};
use skulk_fabric_core::{CapabilityCall, CapabilityStreamFrame, MediaAttachment};
use tokio::sync::mpsc;

struct AudioTransform;

#[async_trait]
impl StreamCapabilityHandler for AudioTransform {
    async fn handle_stream(
        &self,
        _call: CapabilityCall,
        responder: Arc<StreamResponder>,
        mut input: Option<mpsc::Receiver<CapabilityStreamFrame>>,
    ) -> Result<Option<Map<String, Value>>, String> {
        let mut chunks = 0u64;
        if let Some(ref mut rx) = input {
            while let Some(frame) = rx.recv().await {
                if responder.is_cancelled() {
                    break;
                }
                if let Some(MediaAttachment::Inline(media)) = frame.media {
                    chunks += 1;
                    // Echo binary media directly back over Zenoh PROVIDER_DATA
                    responder
                        .send_chunk(None, Some(MediaAttachment::Inline(media)))
                        .await?;
                }
            }
        }
        let mut final_payload = Map::new();
        final_payload.insert("chunks_processed".into(), Value::from(chunks));
        Ok(Some(final_payload))
    }
}
```

Register with `host.register_stream(descriptor, Arc::new(AudioTransform)).await?` and make sure `host.attach_stream_transport(node.provider_data_publisher(), node.stream_hub()).await` is called after `FabricNode::start(...)`.

See [`crates/skulk-capability-host/examples/streaming_node.rs`](../crates/skulk-capability-host/examples/streaming_node.rs) for a complete runnable binary.

---

## 3. Hosting Out-of-Process `skulk.transport/1` Plugins

`SupervisedCapabilityHost` connects to an out-of-process plugin speaking `skulk.transport/1` over Unix domain sockets (macOS/Linux) or Windows named pipes (validated by `skulk-capability-kernel`), and `CompositeCapabilityHost` merges in-process and supervised backends behind one `FabricNode`:

```rust
use std::sync::Arc;
use skulk_capability_host::{
    CompositeCapabilityHost, InProcessCapabilityHost, SupervisedCapabilityHost,
};
use skulk_fabric_core::CapabilityRpcBackend;

let in_process = Arc::new(InProcessCapabilityHost::default());
let supervised = Arc::new(
    SupervisedCapabilityHost::connect(&startup_record, 10.0, descriptors_with_native_revs).await?,
);

let composite = Arc::new(CompositeCapabilityHost::new(vec![
    in_process as Arc<dyn CapabilityRpcBackend>,
    supervised as Arc<dyn CapabilityRpcBackend>,
]));
```

### CLI `--plugin-startup` Bundle Format

Pass `--plugin-startup ./bundle.json` (repeatable) to `skulk-capnode`:

```json
{
  "startup": {
    "protocol": 5,
    "kind": "startup",
    "...": "admitted skulk.managed/1 startup record"
  },
  "descriptors": [
    {
      "descriptor": {
        "id": "my.plugin.op",
        "version": "1.0.0",
        "title": "My Plugin Op",
        "description": "Served by a supervised child process.",
        "input_schema": { "type": "object" },
        "io_mode": "unary"
      },
      "native_descriptor_revision": "<64-lowercase-hex-digest>"
    }
  ],
  "connect_timeout_seconds": 10.0
}
```

---

## 4. Custom Open-Core Hooks (`skulk_fabric_core::hooks`)

Inject custom trust, transport, or authorization policies without forking:

```rust
use std::sync::Arc;
use async_trait::async_trait;
use skulk_fabric_core::{CapabilityCall, NodeConfig, NodeHooks, PolicyInterceptor};

struct RequireSubjectPolicy;

#[async_trait]
impl PolicyInterceptor for RequireSubjectPolicy {
    async fn authorize(&self, call: &CapabilityCall) -> Result<(), String> {
        let has_subject = call
            .caller_context
            .as_ref()
            .and_then(|c| c.subject_id.as_deref())
            .is_some_and(|s| !s.is_empty());
        if has_subject {
            Ok(())
        } else {
            Err("caller_context.subject_id is required".into())
        }
    }
}

let hooks = NodeHooks {
    policy: Arc::new(RequireSubjectPolicy),
    ..NodeHooks::default()
};
```

---

## 5. `skulk-capnode` CLI Reference

| Flag | Env / Default | Description |
| --- | --- | --- |
| `--namespace <NAME>` | `SKULK_LIBP2P_NAMESPACE` | Cluster isolation namespace (derives mTLS certs + libp2p topic prefix) |
| `--bootstrap <MULTIADDR>` | repeatable | Explicit libp2p bootstrap peer multiaddr |
| `--zenoh-listen <LOCATOR>` | repeatable | Explicit Zenoh `tls/` listen locator (e.g. `tls/127.0.0.1:0`) |
| `--zenoh-connect <LOCATOR>` | repeatable | Explicit Zenoh `tls/` peer locator (disables multicast scouting) |
| `--no-multicast` | `false` | Disable UDP multicast scouting |
| `--listen-port <PORT>` | `0` | libp2p TCP listen port (`0` = ephemeral OS port) |
| `--echo-demo` | `false` | Register built-in `echo@1.0.0` smoke-test capability |
| `--api-endpoint <URL>` | repeatable | Explicit Skulk HTTP API URL(s) for inference routing |
| `--openai-proxy` | `false` | Start loopback OpenAI-compatible HTTP proxy (`/v1`) |
| `--openai-proxy-port <PORT>` | `0` | Port for `--openai-proxy` (`0` = ephemeral loopback port) |
| `--dev-sidecar` | `false` | Start loopback dev-sidecar HTTP bridge for hot-reloading apps |
| `--dev-sidecar-port <PORT>` | `0` | Port for `--dev-sidecar` (`0` = ephemeral loopback port) |
| `--app-id <ID>` | none | Advertise an App Node surface in the Skulk Dashboard |
| `--app-title <TITLE>` | `--app-id` | Display title for the Dashboard app surface |
| `--app-surface-host <HOST>` | none | Host for the advertised app surface URL |
| `--app-surface-port <PORT>` | none | Port for the advertised app surface URL |
| `--app-surface-path <PATH>` | `/` | Path for the advertised app surface URL |
| `--plugin-startup <PATH>` | repeatable | Attach an out-of-process `skulk.transport/1` plugin bundle JSON |

### `--dev-sidecar` Loopback Endpoints

When `--dev-sidecar` is enabled, `skulk-capnode` binds `127.0.0.1:<port>` with:
- `GET /sidecar/info` — `{ node_id, libp2p_peers, zenoh_peers, zenoh_listen, local_openai_base_url }`
- `GET /sidecar/peers` — `{ peers: [...] }`
- `POST /sidecar/describe` — `{ "node_id": "<peer_id>" }`
- `POST /sidecar/call` — `{ target_node, capability_id, version, descriptor_revision, payload, timeout_seconds?, caller_context? }`
