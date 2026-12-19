//! `skulk-capnode`: Standalone ultra-lightweight Skulk Capability & App Node daemon.
//!
//! Joins a Skulk cluster over libp2p + mutual-TLS Zenoh (`participation="capability"`,
//! `api_available=false`, zero port `52415` conflicts), hosts capabilities over
//! unicast Zenoh `PROVIDER_RPC` + `PROVIDER_DATA`, and optionally exposes:
//! - `--openai-proxy`: loopback OpenAI-compatible HTTP proxy (`127.0.0.1:<port>/v1`)
//! - `--dev-sidecar`: loopback dev control API so hot-reloading Node/Python App
//!   Servers share one stable libp2p PeerId without flapping the mesh.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::State;
use axum::routing::{get, post};
use axum::{Json, Router};
use clap::Parser;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use skulk_capability_host::{CapabilityHandler, InProcessCapabilityHost};
use skulk_fabric_core::{
    CapabilityCall, CapabilityDescriptor, CapabilityNodeAction, CapabilityNodeSummary,
    CapabilityNodeSurface, DirectLanTransport, FabricNode, NodeConfig, NodeHooks, PskTrustProvider,
    ScopedCallerContext,
};
use tokio::net::TcpListener;
use tracing::{info, warn};

#[derive(Debug, Parser)]
#[command(
    name = "skulk-capnode",
    version,
    about = "Ultra-lightweight Rust Skulk Capability & App Node"
)]
struct Cli {
    /// Optional Skulk cluster namespace (matches SKULK_LIBP2P_NAMESPACE).
    #[arg(long, env = "SKULK_LIBP2P_NAMESPACE")]
    namespace: Option<String>,

    /// Explicit libp2p bootstrap peer multiaddrs (repeatable).
    #[arg(long = "bootstrap")]
    bootstrap_peers: Vec<String>,

    /// Optional Zenoh tls/ listen endpoints (repeatable).
    #[arg(long = "zenoh-listen")]
    zenoh_listen: Vec<String>,

    /// Explicit Zenoh tls/ connect endpoints (repeatable; disables multicast scouting).
    #[arg(long = "zenoh-connect")]
    zenoh_connect: Vec<String>,

    /// Disable Zenoh UDP multicast scouting.
    #[arg(long)]
    no_multicast: bool,

    /// Optional libp2p TCP listen port (0 = ephemeral OS port for same-host coexistence).
    #[arg(long, default_value_t = 0)]
    listen_port: u16,

    /// Register the built-in `echo@1.0.0` test capability for smoke/interop verification.
    #[arg(long)]
    echo_demo: bool,

    /// Explicit Skulk HTTP API base URL(s) for inference routing (e.g. http://127.0.0.1:52415).
    #[arg(long = "api-endpoint")]
    api_endpoints: Vec<String>,

    /// Start an opt-in loopback OpenAI-compatible HTTP proxy (`http://127.0.0.1:<port>/v1`).
    #[arg(long)]
    openai_proxy: bool,

    /// Port for `--openai-proxy` (`0` = ephemeral OS loopback port).
    #[arg(long, default_value_t = 0)]
    openai_proxy_port: u16,

    /// Run a loopback dev-sidecar HTTP bridge so hot-reloading apps share one stable PeerId.
    #[arg(long)]
    dev_sidecar: bool,

    /// Port for `--dev-sidecar` (`0` = ephemeral OS loopback port).
    #[arg(long, default_value_t = 0)]
    dev_sidecar_port: u16,

    /// Optional App Node ID advertised to the Skulk Dashboard (requires --app-surface-host & --app-surface-port).
    #[arg(long)]
    app_id: Option<String>,

    /// Optional App Node display title.
    #[arg(long)]
    app_title: Option<String>,

    /// Optional App Node web surface host (e.g. 127.0.0.1 or LAN IP).
    #[arg(long)]
    app_surface_host: Option<String>,

    /// Optional App Node web surface port.
    #[arg(long)]
    app_surface_port: Option<u16>,

    /// Optional App Node web surface path.
    #[arg(long, default_value = "/")]
    app_surface_path: String,
}

struct DemoEchoHandler;

#[async_trait]
impl CapabilityHandler for DemoEchoHandler {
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

#[derive(Clone)]
struct SidecarState {
    node: Arc<FabricNode>,
    openai_base_url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SidecarDescribeReq {
    node_id: String,
}

#[derive(Debug, Deserialize)]
struct SidecarCallReq {
    target_node: String,
    capability_id: String,
    version: String,
    descriptor_revision: String,
    payload: Map<String, Value>,
    #[serde(default)]
    timeout_seconds: Option<f64>,
    #[serde(default)]
    caller_context: Option<ScopedCallerContext>,
}

async fn sidecar_info(State(state): State<SidecarState>) -> Json<Value> {
    Json(json!({
        "node_id": state.node.node_id(),
        "libp2p_peers": state.node.libp2p_peer_count(),
        "zenoh_peers": state.node.zenoh_peer_count().await,
        "zenoh_listen": state.node.zenoh_listen_addresses().await,
        "local_openai_base_url": state.openai_base_url,
    }))
}

async fn sidecar_peers(State(state): State<SidecarState>) -> Json<Value> {
    let peers: Vec<Value> = state
        .node
        .peers()
        .await
        .into_iter()
        .map(|p| {
            json!({
                "node_id": p.node_id,
                "supports_provider_rpc": p.supports_provider_rpc(),
                "api_base_url": p.api_base_url(),
                "capabilities": p.capabilities,
            })
        })
        .collect();
    Json(json!({ "peers": peers }))
}

async fn sidecar_describe(
    State(state): State<SidecarState>,
    Json(req): Json<SidecarDescribeReq>,
) -> Json<Value> {
    match state.node.describe_peer(&req.node_id).await {
        Ok(descriptors) => Json(json!({ "ok": true, "capabilities": descriptors })),
        Err(err) => Json(json!({ "ok": false, "error": err.to_string() })),
    }
}

async fn sidecar_call(
    State(state): State<SidecarState>,
    Json(req): Json<SidecarCallReq>,
) -> Json<Value> {
    let timeout = Duration::from_secs_f64(req.timeout_seconds.unwrap_or(30.0).clamp(0.1, 300.0));
    let res = state
        .node
        .call_capability(
            &req.target_node,
            &req.capability_id,
            &req.version,
            &req.descriptor_revision,
            req.payload,
            timeout,
            req.caller_context,
        )
        .await;
    Json(serde_json::to_value(res).unwrap_or_else(|_| json!({"ok": false})))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    let host = Arc::new(InProcessCapabilityHost::default());
    if cli.echo_demo {
        let rev = host
            .register(
                CapabilityDescriptor {
                    id: "echo".into(),
                    version: "1.0.0".into(),
                    title: "Rust Capability Echo".into(),
                    description: "Echoes input text from skulk-capnode over Zenoh PROVIDER_RPC."
                        .into(),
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
                },
                Arc::new(DemoEchoHandler),
            )
            .await?;
        info!(capability = "echo@1.0.0", revision = %rev, "registered built-in demo capability");
    }

    let mut capability_nodes = Vec::new();
    if let (Some(app_id), Some(host_str), Some(port)) =
        (cli.app_id, cli.app_surface_host, cli.app_surface_port)
    {
        let title = cli.app_title.unwrap_or_else(|| app_id.clone());
        let surface = CapabilityNodeSurface::from_endpoint(
            "app-ui",
            title.clone(),
            "http",
            &host_str,
            port,
            &cli.app_surface_path,
        )?;
        capability_nodes.push(CapabilityNodeSummary {
            plugin_id: app_id.clone(),
            node_id: app_id.clone(),
            bundle_id: app_id,
            version: env!("CARGO_PKG_VERSION").to_string(),
            title: Some(title),
            status: "ready".to_string(),
            owner_available: true,
            surfaces: vec![surface],
            actions: vec![CapabilityNodeAction {
                action_id: "open-app".to_string(),
                title: "Open App".to_string(),
                kind: "surface".to_string(),
                surface_id: Some("app-ui".to_string()),
            }],
            operations_active: 0,
        });
    }

    let hooks = NodeHooks {
        trust: Arc::new(PskTrustProvider {
            namespace: cli.namespace.clone(),
            zenoh_namespace: None,
        }),
        transport: Arc::new(DirectLanTransport {
            libp2p_bootstrap_peers: cli.bootstrap_peers,
            zenoh_listen_endpoints: cli.zenoh_listen,
            zenoh_connect_endpoints: cli.zenoh_connect,
            multicast_scouting: !cli.no_multicast,
        }),
        ..NodeHooks::default()
    };

    let node = Arc::new(
        FabricNode::start(NodeConfig {
            listen_port: cli.listen_port,
            telemetry_interval: Duration::from_secs(5),
            capability_nodes,
            api_endpoints: cli.api_endpoints,
            backend: Arc::clone(&host) as Arc<dyn skulk_fabric_core::CapabilityRpcBackend>,
            hooks,
            ..NodeConfig::default()
        })
        .await
        .map_err(|e| format!("failed to start skulk-capnode: {e}"))?,
    );

    host.attach_stream_transport(node.provider_data_publisher(), node.stream_hub())
        .await;

    let openai_proxy = if cli.openai_proxy {
        Some(
            node.start_local_openai_proxy(cli.openai_proxy_port)
                .await
                .map_err(|e| format!("failed to start OpenAI proxy: {e}"))?,
        )
    } else {
        None
    };

    let sidecar_task = if cli.dev_sidecar {
        let listener = TcpListener::bind(("127.0.0.1", cli.dev_sidecar_port)).await?;
        let addr = listener.local_addr()?;
        let state = SidecarState {
            node: Arc::clone(&node),
            openai_base_url: openai_proxy.as_ref().map(|p| p.base_url()),
        };
        let router = Router::new()
            .route("/sidecar/info", get(sidecar_info))
            .route("/sidecar/peers", get(sidecar_peers))
            .route("/sidecar/describe", post(sidecar_describe))
            .route("/sidecar/call", post(sidecar_call))
            .with_state(state);
        info!(dev_sidecar_url = %format!("http://{addr}"), "started loopback dev-sidecar bridge");
        Some(tokio::spawn(async move {
            if let Err(err) = axum::serve(listener, router).await {
                warn!(error = %err, "dev-sidecar server exited with error");
            }
        }))
    } else {
        None
    };

    info!(node_id = %node.node_id(), "skulk-capnode running; press Ctrl-C to stop");

    tokio::signal::ctrl_c().await?;
    info!(
        libp2p_peers = node.libp2p_peer_count(),
        zenoh_peers = node.zenoh_peer_count().await,
        "shutting down skulk-capnode"
    );
    if let Some(task) = sidecar_task {
        task.abort();
    }
    if let Some(proxy) = openai_proxy {
        proxy.shutdown();
    }
    if let Ok(owned) = Arc::try_unwrap(node) {
        owned.shutdown().await;
    }
    Ok(())
}
