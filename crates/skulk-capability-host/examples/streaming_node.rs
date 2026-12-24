//! Runnable Rust example hosting BOTH a unary capability (`math.add@1.0.0`)
//! and a bidirectional binary streaming capability (`stream.echo_pcm@1.0.0`)
//! on the Skulk fabric over mutual-TLS Zenoh.
//!
//! Run with:
//! ```bash
//! cargo run -p skulk-capability-host --example streaming_node
//! ```

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use skulk_capability_host::{
    CapabilityHandler, InProcessCapabilityHost, StreamCapabilityHandler, StreamResponder,
};
use skulk_fabric_core::{
    CapabilityCall, CapabilityDescriptor, CapabilityStreamFrame, FabricNode, MediaAttachment,
    NodeConfig,
};
use tokio::sync::mpsc;

struct AddHandler;

#[async_trait]
impl CapabilityHandler for AddHandler {
    async fn handle(&self, call: CapabilityCall) -> Result<Map<String, Value>, String> {
        let a = call.payload.get("a").and_then(Value::as_f64).unwrap_or(0.0);
        let b = call.payload.get("b").and_then(Value::as_f64).unwrap_or(0.0);
        let mut out = Map::new();
        out.insert("sum".into(), Value::from(a + b));
        Ok(out)
    }
}

struct BinaryEchoStream;

#[async_trait]
impl StreamCapabilityHandler for BinaryEchoStream {
    async fn handle_stream(
        &self,
        _call: CapabilityCall,
        responder: Arc<StreamResponder>,
        mut input: Option<mpsc::Receiver<CapabilityStreamFrame>>,
    ) -> Result<Option<Map<String, Value>>, String> {
        let mut total_bytes = 0usize;
        let mut frames = 0u64;
        if let Some(ref mut rx) = input {
            while let Some(frame) = rx.recv().await {
                if responder.is_cancelled() {
                    break;
                }
                if let Some(MediaAttachment::Inline(media)) = frame.media {
                    total_bytes += media.data.len();
                    frames += 1;
                    responder
                        .send_chunk(None, Some(MediaAttachment::Inline(media)))
                        .await?;
                }
            }
        }
        let mut summary = Map::new();
        summary.insert("frames".into(), Value::from(frames));
        summary.insert("total_bytes".into(), Value::from(total_bytes));
        Ok(Some(summary))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let host = Arc::new(InProcessCapabilityHost::default());

    let add_rev = host
        .register(
            CapabilityDescriptor {
                id: "math.add".into(),
                version: "1.0.0".into(),
                title: "Add Numbers".into(),
                description: "Adds two numbers a + b.".into(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "a": { "type": "number" },
                        "b": { "type": "number" }
                    },
                    "required": ["a", "b"],
                    "additionalProperties": false
                }),
                output_schema: Some(json!({
                    "type": "object",
                    "properties": { "sum": { "type": "number" } },
                    "required": ["sum"]
                })),
                io_mode: "unary".into(),
                input_chunk_schema: None,
                output_chunk_schema: None,
                annotations: None,
            },
            Arc::new(AddHandler),
        )
        .await?;

    let stream_rev = host
        .register_stream(
            CapabilityDescriptor {
                id: "stream.echo_pcm".into(),
                version: "1.0.0".into(),
                title: "Bidirectional PCM Echo".into(),
                description: "Echoes raw binary media chunks back over Zenoh PROVIDER_DATA.".into(),
                input_schema: json!({ "type": "object", "additionalProperties": true }),
                output_schema: None,
                io_mode: "bidirectional".into(),
                input_chunk_schema: None,
                output_chunk_schema: None,
                annotations: None,
            },
            Arc::new(BinaryEchoStream),
        )
        .await?;

    let node = FabricNode::start(NodeConfig {
        telemetry_interval: Duration::from_secs(5),
        backend: Arc::clone(&host) as Arc<dyn skulk_fabric_core::CapabilityRpcBackend>,
        ..NodeConfig::default()
    })
    .await?;

    host.attach_stream_transport(node.provider_data_publisher(), node.stream_hub())
        .await;

    println!("Rust streaming capability node running:");
    println!("  NodeId:          {}", node.node_id());
    println!("  Zenoh Listen:    {:?}", node.zenoh_listen_addresses().await);
    println!("  Unary cap:       math.add@1.0.0 (rev {add_rev})");
    println!("  Streaming cap:   stream.echo_pcm@1.0.0 (rev {stream_rev})");
    println!("Press Ctrl-C to stop.");

    tokio::signal::ctrl_c().await?;
    node.shutdown().await;
    Ok(())
}
