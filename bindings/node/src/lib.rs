//! Node.js N-API binding exposing `skulk-fabric-core` + `skulk-capability-host`
//! to JavaScript/TypeScript App Nodes (Express, Next.js, Fastify, standalone Node).

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use napi::bindgen_prelude::Promise;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi::{Error, Result, Status};
use napi_derive::napi;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use skulk_capability_host::{CapabilityHandler, InProcessCapabilityHost};
use skulk_fabric_core::{
    CapabilityCall, CapabilityDescriptor, CapabilityNodeAction, CapabilityNodeSummary,
    CapabilityNodeSurface, DirectLanTransport, FabricNode, LocalOpenAiProxy, NodeConfig, NodeHooks,
    PskTrustProvider, ScopedCallerContext,
};
use tokio::sync::Mutex;

/// Dedicated multi-threaded Tokio runtime required by Zenoh (`current_thread` is rejected).
fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("skulk-node-sdk")
            .build()
            .expect("create skulk-node-sdk tokio runtime")
    })
}

fn err(msg: impl ToString) -> Error {
    Error::new(Status::GenericFailure, msg.to_string())
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AppSurfaceOptions {
    app_id: String,
    title: Option<String>,
    scheme: Option<String>,
    host: String,
    port: u16,
    path: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StartOptions {
    namespace: Option<String>,
    #[serde(default)]
    bootstrap_peers: Vec<String>,
    #[serde(default)]
    zenoh_listen: Vec<String>,
    #[serde(default)]
    zenoh_connect: Vec<String>,
    multicast_scouting: Option<bool>,
    listen_port: Option<u16>,
    #[serde(default)]
    api_endpoints: Vec<String>,
    #[serde(default)]
    openai_proxy: bool,
    openai_proxy_port: Option<u16>,
    app_surface: Option<AppSurfaceOptions>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CallRequest {
    target_node: String,
    capability_id: String,
    version: String,
    descriptor_revision: String,
    payload: Map<String, Value>,
    timeout_seconds: Option<f64>,
    caller_context: Option<ScopedCallerContext>,
}

struct JsCallbackHandler {
    tsfn: ThreadsafeFunction<String, Promise<String>, String, Status, false>,
}

#[async_trait]
impl CapabilityHandler for JsCallbackHandler {
    async fn handle(&self, call: CapabilityCall) -> std::result::Result<Map<String, Value>, String> {
        let call_json =
            serde_json::to_string(&call).map_err(|e| format!("failed to encode call: {e}"))?;
        let promise = self
            .tsfn
            .call_async(call_json)
            .await
            .map_err(|e| format!("JS handler invoke failed: {e}"))?;
        let reply_json = promise
            .await
            .map_err(|e| format!("JS handler rejected: {e}"))?;
        let val: Value = serde_json::from_str(&reply_json)
            .map_err(|e| format!("JS handler returned invalid JSON: {e}"))?;
        match val {
            Value::Object(map) => Ok(map),
            _ => Err("JS capability handler must return a JSON object".into()),
        }
    }
}

/// Embedded Rust Skulk Capability & App Node exposed to Node.js via N-API.
#[napi]
pub struct NativeSkulkNode {
    node_id: String,
    node: Arc<Mutex<Option<FabricNode>>>,
    host: Arc<InProcessCapabilityHost>,
    proxy: Arc<Mutex<Option<LocalOpenAiProxy>>>,
    openai_base_url: Option<String>,
}

#[napi]
impl NativeSkulkNode {
    /// Start an embedded Skulk Capability / App Node and join the fabric.
    #[napi]
    pub async fn start(options_json: Option<String>) -> Result<Self> {
        let opts: StartOptions = match options_json {
            Some(ref raw) if !raw.trim().is_empty() => serde_json::from_str(raw).map_err(err)?,
            _ => StartOptions::default(),
        };

        let mut capability_nodes = Vec::new();
        if let Some(surface_opts) = opts.app_surface {
            let title = surface_opts
                .title
                .unwrap_or_else(|| surface_opts.app_id.clone());
            let surface = CapabilityNodeSurface::from_endpoint(
                "app-ui",
                title.clone(),
                surface_opts.scheme.as_deref().unwrap_or("http"),
                &surface_opts.host,
                surface_opts.port,
                surface_opts.path.as_deref().unwrap_or("/"),
            )
            .map_err(err)?;
            capability_nodes.push(CapabilityNodeSummary {
                plugin_id: surface_opts.app_id.clone(),
                node_id: surface_opts.app_id.clone(),
                bundle_id: surface_opts.app_id,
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

        let host = Arc::new(InProcessCapabilityHost::default());
        let host_for_node = Arc::clone(&host);
        let hooks = NodeHooks {
            trust: Arc::new(PskTrustProvider {
                namespace: opts.namespace,
                zenoh_namespace: None,
            }),
            transport: Arc::new(DirectLanTransport {
                libp2p_bootstrap_peers: opts.bootstrap_peers,
                zenoh_listen_endpoints: opts.zenoh_listen,
                zenoh_connect_endpoints: opts.zenoh_connect,
                multicast_scouting: opts.multicast_scouting.unwrap_or(true),
            }),
            ..NodeHooks::default()
        };

        let (node, proxy, openai_base_url) = runtime()
            .spawn(async move {
                let node = FabricNode::start(NodeConfig {
                    listen_port: opts.listen_port.unwrap_or(0),
                    telemetry_interval: Duration::from_secs(5),
                    capability_nodes,
                    api_endpoints: opts.api_endpoints,
                    backend: Arc::clone(&host_for_node)
                        as Arc<dyn skulk_fabric_core::CapabilityRpcBackend>,
                    hooks,
                    ..NodeConfig::default()
                })
                .await?;
                host_for_node
                    .attach_stream_transport(node.provider_data_publisher(), node.stream_hub())
                    .await;
                let (proxy, url) = if opts.openai_proxy {
                    let p = node
                        .start_local_openai_proxy(opts.openai_proxy_port.unwrap_or(0))
                        .await?;
                    let u = p.base_url();
                    (Some(p), Some(u))
                } else {
                    (None, None)
                };
                Ok::<_, String>((node, proxy, url))
            })
            .await
            .map_err(err)?
            .map_err(err)?;

        let node_id = node.node_id().to_string();
        Ok(Self {
            node_id,
            node: Arc::new(Mutex::new(Some(node))),
            host,
            proxy: Arc::new(Mutex::new(proxy)),
            openai_base_url,
        })
    }

    /// Return this node's libp2p PeerId (`NodeId`).
    #[napi]
    pub fn node_id(&self) -> String {
        self.node_id.clone()
    }

    /// Return the loopback OpenAI-compatible proxy base URL if `openaiProxy: true` was set.
    #[napi]
    pub fn local_open_ai_base_url(&self) -> Option<String> {
        self.openai_base_url.clone()
    }

    /// Return bound Zenoh mutual-TLS listen locators.
    #[napi]
    pub async fn zenoh_listen_addresses(&self) -> Result<Vec<String>> {
        let node = Arc::clone(&self.node);
        runtime()
            .spawn(async move {
                let guard = node.lock().await;
                let Some(n) = guard.as_ref() else {
                    return Ok(Vec::new());
                };
                Ok::<_, String>(n.zenoh_listen_addresses().await)
            })
            .await
            .map_err(err)?
            .map_err(err)
    }

    /// Return live count of connected Zenoh mutual-TLS peers.
    #[napi]
    pub async fn zenoh_peer_count(&self) -> Result<u32> {
        let node = Arc::clone(&self.node);
        runtime()
            .spawn(async move {
                let guard = node.lock().await;
                let Some(n) = guard.as_ref() else {
                    return Ok(0);
                };
                Ok::<_, String>(n.zenoh_peer_count().await as u32)
            })
            .await
            .map_err(err)?
            .map_err(err)
    }

    /// Return discovered fabric peers as JSON.
    #[napi]
    pub async fn peers_json(&self) -> Result<String> {
        let node = Arc::clone(&self.node);
        runtime()
            .spawn(async move {
                let guard = node.lock().await;
                let Some(n) = guard.as_ref() else {
                    return Ok("[]".to_string());
                };
                let peers: Vec<Value> = n
                    .peers()
                    .await
                    .into_iter()
                    .map(|p| {
                        json!({
                            "nodeId": p.node_id,
                            "supportsProviderRpc": p.supports_provider_rpc(),
                            "apiBaseUrl": p.api_base_url(),
                            "capabilities": p.capabilities,
                        })
                    })
                    .collect();
                serde_json::to_string(&peers).map_err(|e| e.to_string())
            })
            .await
            .map_err(err)?
            .map_err(err)
    }

    /// Register an in-process JavaScript/TypeScript async capability handler.
    #[napi(ts_args_type = "descriptorJson: string, handler: (callJson: string) => Promise<string>")]
    pub async fn register_capability(
        &self,
        descriptor_json: String,
        handler: ThreadsafeFunction<String, Promise<String>, String, Status, false>,
    ) -> Result<String> {
        let desc: CapabilityDescriptor = serde_json::from_str(&descriptor_json).map_err(err)?;
        let host = Arc::clone(&self.host);
        let wrapped = Arc::new(JsCallbackHandler { tsfn: handler });
        runtime()
            .spawn(async move { host.register(desc, wrapped).await.map_err(|e| e.to_string()) })
            .await
            .map_err(err)?
            .map_err(err)
    }

    /// Fetch a remote peer's capability descriptors over unicast Zenoh `PROVIDER_RPC`.
    #[napi]
    pub async fn describe_peer_json(&self, target_node: String) -> Result<String> {
        let node = Arc::clone(&self.node);
        runtime()
            .spawn(async move {
                let guard = node.lock().await;
                let n = guard.as_ref().ok_or_else(|| "node is shut down".to_string())?;
                let descs = n
                    .describe_peer(&target_node)
                    .await
                    .map_err(|e| e.to_string())?;
                serde_json::to_string(&descs).map_err(|e| e.to_string())
            })
            .await
            .map_err(err)?
            .map_err(err)
    }

    /// Invoke a unary capability on a remote peer over unicast Zenoh `PROVIDER_RPC`.
    #[napi]
    pub async fn call_capability_json(&self, req_json: String) -> Result<String> {
        let req: CallRequest = serde_json::from_str(&req_json).map_err(err)?;
        let node = Arc::clone(&self.node);
        runtime()
            .spawn(async move {
                let guard = node.lock().await;
                let n = guard.as_ref().ok_or_else(|| "node is shut down".to_string())?;
                let timeout = Duration::from_secs_f64(req.timeout_seconds.unwrap_or(30.0));
                let res = n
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
                serde_json::to_string(&res).map_err(|e| e.to_string())
            })
            .await
            .map_err(err)?
            .map_err(err)
    }

    /// List models served by the Skulk cluster (`GET /v1/models`).
    #[napi]
    pub async fn list_models_json(&self) -> Result<String> {
        let node = Arc::clone(&self.node);
        runtime()
            .spawn(async move {
                let client = {
                    let guard = node.lock().await;
                    let n = guard.as_ref().ok_or_else(|| "node is shut down".to_string())?;
                    n.inference()
                };
                let val = client.list_models().await?;
                serde_json::to_string(&val).map_err(|e| e.to_string())
            })
            .await
            .map_err(err)?
            .map_err(err)
    }

    /// Run an OpenAI-compatible chat completion (`POST /v1/chat/completions`).
    #[napi]
    pub async fn chat_completions_json(&self, body_json: String) -> Result<String> {
        let body: Value = serde_json::from_str(&body_json).map_err(err)?;
        let node = Arc::clone(&self.node);
        runtime()
            .spawn(async move {
                let client = {
                    let guard = node.lock().await;
                    let n = guard.as_ref().ok_or_else(|| "node is shut down".to_string())?;
                    n.inference()
                };
                let val = client.chat_completions(&body).await?;
                serde_json::to_string(&val).map_err(|e| e.to_string())
            })
            .await
            .map_err(err)?
            .map_err(err)
    }

    /// Generate embeddings (`POST /v1/embeddings`).
    #[napi]
    pub async fn embeddings_json(&self, body_json: String) -> Result<String> {
        let body: Value = serde_json::from_str(&body_json).map_err(err)?;
        let node = Arc::clone(&self.node);
        runtime()
            .spawn(async move {
                let client = {
                    let guard = node.lock().await;
                    let n = guard.as_ref().ok_or_else(|| "node is shut down".to_string())?;
                    n.inference()
                };
                let val = client.embeddings(&body).await?;
                serde_json::to_string(&val).map_err(|e| e.to_string())
            })
            .await
            .map_err(err)?
            .map_err(err)
    }

    /// Gracefully shut down this node and its loopback OpenAI proxy (if enabled).
    #[napi]
    pub async fn shutdown(&self) -> Result<()> {
        let node = Arc::clone(&self.node);
        let host = Arc::clone(&self.host);
        let proxy = Arc::clone(&self.proxy);
        runtime()
            .spawn(async move {
                if let Some(p) = proxy.lock().await.take() {
                    p.shutdown();
                }
                if let Some(n) = node.lock().await.take() {
                    n.shutdown().await;
                }
                host.clear().await;
            })
            .await
            .map_err(err)
    }
}

/// Keep `ThreadsafeFunctionCallMode` referenced for future streaming callback emitters.
#[allow(dead_code)]
fn _mode_marker() -> ThreadsafeFunctionCallMode {
    ThreadsafeFunctionCallMode::NonBlocking
}
