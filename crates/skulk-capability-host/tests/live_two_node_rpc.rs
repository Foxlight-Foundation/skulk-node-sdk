//! Live two-node integration test over real mutual-TLS Zenoh `PROVIDER_RPC`.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use skulk_capability_host::{
    CapabilityHandler, InProcessCapabilityHost, StreamCapabilityHandler, StreamResponder,
};
use skulk_fabric_core::{
    CapabilityCall, CapabilityDescriptor, CapabilityStreamFrame, DirectLanTransport, FabricNode,
    InlineMediaAttachment, MediaAttachment, NodeConfig, NodeHooks, ScopedCallerContext,
    StreamFrameKind, descriptor_revision,
};
use tokio::sync::mpsc;

struct LiveEchoHandler;

#[async_trait]
impl CapabilityHandler for LiveEchoHandler {
    async fn handle(&self, call: CapabilityCall) -> Result<Map<String, Value>, String> {
        let mut out = Map::new();
        if let Some(text) = call.payload.get("text") {
            out.insert("text".into(), text.clone());
        }
        if let Some(ctx) = call.caller_context
            && let Some(sub) = ctx.subject_id
        {
            out.insert("subject_id".into(), Value::String(sub));
        }
        Ok(out)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_two_node_zenoh_mtls_describe_and_call() {
    let host = Arc::new(InProcessCapabilityHost::default());
    let desc = CapabilityDescriptor {
        id: "echo".into(),
        version: "1.0.0".into(),
        title: "Live Echo".into(),
        description: "End-to-end Zenoh mTLS echo.".into(),
        input_schema: json!({
            "type": "object",
            "properties": { "text": { "type": "string" } },
            "required": ["text"],
            "additionalProperties": false
        }),
        output_schema: Some(json!({
            "type": "object",
            "properties": {
                "text": { "type": "string" },
                "subject_id": { "type": "string" }
            },
            "required": ["text"]
        })),
        io_mode: "unary".into(),
        input_chunk_schema: None,
        output_chunk_schema: None,
        annotations: None,
    };
    let expected_rev = host.register(desc.clone(), Arc::new(LiveEchoHandler)).await.unwrap();
    assert_eq!(expected_rev, descriptor_revision(&desc).unwrap());

    // Node A: Provider listening on ephemeral loopback TLS port (zero multicast).
    let provider = FabricNode::start(NodeConfig {
        listen_port: 0,
        telemetry_interval: Duration::from_secs(60),
        backend: host,
        hooks: NodeHooks {
            transport: Arc::new(DirectLanTransport {
                zenoh_listen_endpoints: vec!["tls/127.0.0.1:0".into()],
                multicast_scouting: false,
                ..DirectLanTransport::default()
            }),
            ..NodeHooks::default()
        },
        ..NodeConfig::default()
    })
    .await
    .expect("provider node starts");

    let provider_locators = provider.zenoh_listen_addresses().await;
    assert!(
        !provider_locators.is_empty(),
        "provider must expose at least one tls/ listen locator"
    );

    // Node B: Caller connecting directly to Provider over mutual-TLS Zenoh.
    let caller = FabricNode::start(NodeConfig {
        listen_port: 0,
        telemetry_interval: Duration::from_secs(60),
        hooks: NodeHooks {
            transport: Arc::new(DirectLanTransport {
                zenoh_listen_endpoints: vec!["tls/127.0.0.1:0".into()],
                zenoh_connect_endpoints: provider_locators.clone(),
                multicast_scouting: false,
                ..DirectLanTransport::default()
            }),
            ..NodeHooks::default()
        },
        ..NodeConfig::default()
    })
    .await
    .expect("caller node starts");

    // Wait briefly for Zenoh mTLS link + subscriber propagation.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while caller.zenoh_peer_count().await == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        caller.zenoh_peer_count().await >= 1,
        "caller must establish mTLS Zenoh link to provider"
    );
    // Allow Zenoh subscription routing table to propagate.
    tokio::time::sleep(Duration::from_millis(250)).await;

    // 1. Describe over real mTLS Zenoh (cold fetch + cached if_none_match).
    let descs_first = caller
        .describe_peer(provider.node_id())
        .await
        .expect("first describe succeeds");
    assert_eq!(descs_first.len(), 1);
    assert_eq!(descs_first[0].id, "echo");

    let descs_cached = caller
        .describe_peer(provider.node_id())
        .await
        .expect("second cached describe succeeds");
    assert_eq!(descs_cached, descs_first);

    // 2. Call over real mTLS Zenoh with ScopedCallerContext.
    let mut payload = Map::new();
    payload.insert("text".into(), Value::String("hello over real zenoh mtls!".into()));
    let res = caller
        .call_capability(
            provider.node_id(),
            "echo",
            "1.0.0",
            &expected_rev,
            payload,
            Duration::from_secs(10),
            Some(ScopedCallerContext {
                app_id: Some("notes.app".into()),
                subject_id: Some("user-42".into()),
                tenant_id: Some("acme".into()),
                session_id: None,
            }),
        )
        .await;
    assert!(res.ok, "call failed: {:?}", res.error);
    let body = res.result.unwrap();
    assert_eq!(body.get("text"), Some(&json!("hello over real zenoh mtls!")));
    assert_eq!(body.get("subject_id"), Some(&json!("user-42")));

    caller.shutdown().await;
    provider.shutdown().await;
}

struct BidiAudioEchoHandler;

#[async_trait]
impl StreamCapabilityHandler for BidiAudioEchoHandler {
    async fn handle_stream(
        &self,
        _call: CapabilityCall,
        responder: Arc<StreamResponder>,
        input: Option<mpsc::Receiver<CapabilityStreamFrame>>,
    ) -> Result<Option<Map<String, Value>>, String> {
        let mut rx = input.ok_or_else(|| "missing bidirectional input".to_string())?;
        let mut total_bytes: u64 = 0;
        while let Some(frame) = rx.recv().await {
            match frame.kind {
                StreamFrameKind::Started => {}
                StreamFrameKind::Chunk => {
                    if let Some(MediaAttachment::Inline(media)) = frame.media {
                        total_bytes += media.data.len() as u64;
                        let mut meta = Map::new();
                        meta.insert("echoed_bytes".into(), json!(media.data.len()));
                        responder
                            .send_chunk(
                                Some(meta),
                                Some(MediaAttachment::Inline(InlineMediaAttachment {
                                    media_type: media.media_type,
                                    data: media.data,
                                    codec: media.codec,
                                    sample_rate: media.sample_rate,
                                    channels: media.channels,
                                    timestamp_seconds: media.timestamp_seconds,
                                    duration_seconds: media.duration_seconds,
                                })),
                            )
                            .await?;
                    }
                }
                StreamFrameKind::Completed => break,
                StreamFrameKind::Failed | StreamFrameKind::Cancelled => break,
            }
        }
        let mut summary = Map::new();
        summary.insert("total_bytes".into(), json!(total_bytes));
        Ok(Some(summary))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_two_node_zenoh_mtls_bidirectional_stream() {
    let host = Arc::new(InProcessCapabilityHost::default());
    let desc = CapabilityDescriptor {
        id: "audio_echo".into(),
        version: "1.0.0".into(),
        title: "Bidirectional Audio Echo".into(),
        description: "Echoes inline binary PCM frames over PROVIDER_DATA.".into(),
        input_schema: json!({"type": "object"}),
        output_schema: None,
        io_mode: "bidirectional".into(),
        input_chunk_schema: Some(json!({"type": "object"})),
        output_chunk_schema: Some(json!({"type": "object"})),
        annotations: None,
    };
    let rev = host
        .register_stream(desc, Arc::new(BidiAudioEchoHandler))
        .await
        .unwrap();

    let provider = FabricNode::start(NodeConfig {
        listen_port: 0,
        telemetry_interval: Duration::from_secs(60),
        backend: Arc::clone(&host) as Arc<dyn skulk_fabric_core::CapabilityRpcBackend>,
        hooks: NodeHooks {
            transport: Arc::new(DirectLanTransport {
                zenoh_listen_endpoints: vec!["tls/127.0.0.1:0".into()],
                multicast_scouting: false,
                ..DirectLanTransport::default()
            }),
            ..NodeHooks::default()
        },
        ..NodeConfig::default()
    })
    .await
    .expect("provider starts");
    host.attach_stream_transport(provider.provider_data_publisher(), provider.stream_hub())
        .await;

    let provider_locators = provider.zenoh_listen_addresses().await;
    let caller = FabricNode::start(NodeConfig {
        listen_port: 0,
        telemetry_interval: Duration::from_secs(60),
        hooks: NodeHooks {
            transport: Arc::new(DirectLanTransport {
                zenoh_listen_endpoints: vec!["tls/127.0.0.1:0".into()],
                zenoh_connect_endpoints: provider_locators,
                multicast_scouting: false,
                ..DirectLanTransport::default()
            }),
            ..NodeHooks::default()
        },
        ..NodeConfig::default()
    })
    .await
    .expect("caller starts");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while caller.zenoh_peer_count().await == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(250)).await;

    let mut session = caller
        .stream_capability(
            provider.node_id(),
            "audio_echo",
            "1.0.0",
            &rev,
            Map::new(),
            Duration::from_secs(10),
            None,
        )
        .await;
    assert!(session.open_result.ok, "open failed: {:?}", session.open_result.error);
    let input = session.input.as_ref().expect("bidirectional input sink present");

    let pcm = vec![10u8, 20, 30, 40, 50, 60];
    input
        .send_chunk(
            None,
            Some(MediaAttachment::Inline(InlineMediaAttachment {
                media_type: "audio/pcm".into(),
                data: pcm.clone(),
                codec: Some("pcm_s16le".into()),
                sample_rate: Some(24_000),
                channels: Some(1),
                timestamp_seconds: Some(0.0),
                duration_seconds: Some(0.01),
            })),
        )
        .await
        .expect("send_chunk succeeds");
    input.complete().await.expect("complete succeeds");

    let mut saw_started = false;
    let mut echoed_pcm: Vec<u8> = Vec::new();
    let mut final_total: Option<u64> = None;

    while let Ok(Some(frame)) =
        tokio::time::timeout(Duration::from_secs(5), session.frames.recv()).await
    {
        match frame.kind {
            StreamFrameKind::Started => saw_started = true,
            StreamFrameKind::Chunk => {
                if let Some(MediaAttachment::Inline(media)) = frame.media {
                    echoed_pcm.extend_from_slice(&media.data);
                }
            }
            StreamFrameKind::Completed => {
                final_total = frame
                    .payload
                    .and_then(|p| p.get("total_bytes").and_then(Value::as_u64));
                break;
            }
            other => panic!("unexpected terminal frame: {other:?}"),
        }
    }

    assert!(saw_started);
    assert_eq!(echoed_pcm, pcm);
    assert_eq!(final_total, Some(6));

    caller.shutdown().await;
    provider.shutdown().await;
}
