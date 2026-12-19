//! Live two-node integration test over real mutual-TLS Zenoh `PROVIDER_RPC`.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use skulk_capability_host::{CapabilityHandler, InProcessCapabilityHost};
use skulk_fabric_core::{
    CapabilityCall, CapabilityDescriptor, DirectLanTransport, FabricNode, NodeConfig, NodeHooks,
    ScopedCallerContext, descriptor_revision,
};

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
