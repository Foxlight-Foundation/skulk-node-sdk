//! Thin Rust `FabricNode` runtime connecting libp2p + mutual-TLS Zenoh to a Skulk cluster.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::StreamExt;
use libp2p::identity::Keypair;
use networking::swarm::{FromSwarm, ToSwarm, create_swarm};
use networking::zenoh_session::{ZenohConfig, ZenohSession};
use serde_json::{Map, Value};
use tokio::sync::{RwLock, mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::hooks::NodeHooks;
use crate::inference::{InferenceClient, LocalOpenAiProxy};
use crate::rpc::{CapabilityRpcBackend, EmptyCapabilityBackend, PendingRpcMap, RpcDispatcher};
use crate::stream::{
    CapabilityStreamFrame, CapabilityStreamInput, ProviderStreamHub, ProviderStreamPacket,
    StreamDirection, StreamPublishFn, decode_provider_stream_packet, encode_provider_stream_packet,
};
use crate::wire::{
    CapabilityCall, CapabilityDescriptor, CapabilityNodeSummary, CapabilityResult,
    CapabilityStreamCancel, NodeCapabilitiesPayload, NodeCapabilityNodesPayload,
    NodeHeartbeatPayload, NodeResources, NodeTelemetryEnvelope, PROVIDER_RPC_ZENOH,
    ProviderRpcKind, ProviderRpcPacket, ProviderRpcVerb, ScopedCallerContext,
    TaggedNodeCapabilities, TaggedNodeCapabilityNodes, TaggedNodeHeartbeat, WireError,
    decode_provider_rpc_packet, encode_provider_rpc_packet,
};

const TELEMETRY_TOPIC: &str = "telemetry";
const PROVIDER_RPC_TOPIC: &str = "provider_rpc";
const PROVIDER_DATA_TOPIC: &str = "provider_data";
const DEFAULT_SKULK_API_PORT: u16 = 52415;
const MAX_CONCURRENT_INBOUND_RPCS: usize = 64;
const DEFAULT_STREAM_QUEUE_CAPACITY: usize = 64;

/// Observed live state of one peer discovered via Skulk `telemetry`.
#[derive(Debug, Clone, Default)]
pub struct PeerInfo {
    pub node_id: String,
    pub resources: Option<NodeResources>,
    pub capabilities: Vec<String>,
    pub remote_ip: Option<String>,
}

impl PeerInfo {
    /// Whether this peer advertises unicast Zenoh `PROVIDER_RPC`.
    pub fn supports_provider_rpc(&self) -> bool {
        self.resources.as_ref().is_some_and(|r| {
            r.data_transport == "zenoh"
                && r.hardware_classes
                    .iter()
                    .any(|c| c == PROVIDER_RPC_ZENOH)
        })
    }

    /// Best-effort Skulk HTTP API URL for this peer when `api_available == true`.
    pub fn api_base_url(&self) -> Option<String> {
        let api_ok = self.resources.as_ref().is_some_and(|r| r.api_available);
        if !api_ok {
            return None;
        }
        let ip = self.remote_ip.as_deref()?;
        if ip.contains(':') {
            Some(format!("http://[{ip}]:{DEFAULT_SKULK_API_PORT}"))
        } else {
            Some(format!("http://{ip}:{DEFAULT_SKULK_API_PORT}"))
        }
    }
}

/// Callback returned by [`CapabilityStreamSession::into_parts`] for lock-free cancellation.
pub type StreamCancelFn =
    Arc<dyn Fn() -> futures::future::BoxFuture<'static, Result<(), String>> + Send + Sync>;

/// Active caller-side streaming session returned by [`FabricNode::stream_capability`].
pub struct CapabilityStreamSession {
    /// Typed admission result from `stream_open`.
    pub open_result: CapabilityResult,
    /// Ordered frames emitted by the provider on `PROVIDER_DATA`.
    pub frames: mpsc::Receiver<CapabilityStreamFrame>,
    /// Input sink present for `client_streaming` and `bidirectional` capabilities.
    pub input: Option<CapabilityStreamInput>,
    cancel_fn: Option<StreamCancelFn>,
}

impl CapabilityStreamSession {
    /// Decompose this session into independent components so callers/bindings can
    /// read frames, write input chunks, and cancel concurrently without lock contention.
    pub fn into_parts(
        self,
    ) -> (
        CapabilityResult,
        mpsc::Receiver<CapabilityStreamFrame>,
        Option<CapabilityStreamInput>,
        Option<StreamCancelFn>,
    ) {
        (self.open_result, self.frames, self.input, self.cancel_fn)
    }

    /// Cancel this stream idempotently via `PROVIDER_RPC` `stream_cancel`.
    pub async fn cancel(&self) -> Result<(), String> {
        if let Some(ref f) = self.cancel_fn {
            (f)().await
        } else {
            Ok(())
        }
    }
}

/// Configuration for starting a [`FabricNode`].
pub struct NodeConfig {
    /// Optional libp2p identity keypair (ephemeral Ed25519 generated when `None`).
    pub keypair: Option<Keypair>,
    /// Optional TCP port for libp2p listener (`0` = ephemeral OS port for same-host coexistence).
    pub listen_port: u16,
    /// Interval between periodic `NodeResources` / `NodeCapabilities` / `NodeHeartbeat` ticks.
    pub telemetry_interval: Duration,
    /// Optional App Node / Capability Node summaries advertised to the Skulk Dashboard.
    pub capability_nodes: Vec<CapabilityNodeSummary>,
    /// Optional explicit Skulk HTTP API base URLs (e.g. `http://127.0.0.1:52415`) used
    /// ahead of telemetry-discovered API peers for inference calls / OpenAI proxy.
    pub api_endpoints: Vec<String>,
    /// Backend serving inbound `PROVIDER_RPC` calls (defaults to empty pure-client backend).
    pub backend: Arc<dyn CapabilityRpcBackend>,
    /// Optional shared [`ProviderStreamHub`] (created automatically if `None`).
    pub stream_hub: Option<Arc<ProviderStreamHub>>,
    /// Open-core extension hooks (trust, transport, policy).
    pub hooks: NodeHooks,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            keypair: None,
            listen_port: 0,
            telemetry_interval: Duration::from_secs(5),
            capability_nodes: Vec::new(),
            api_endpoints: Vec::new(),
            backend: Arc::new(EmptyCapabilityBackend),
            stream_hub: None,
            hooks: NodeHooks::default(),
        }
    }
}

/// Live thin Skulk Capability / App Node connected to libp2p + Zenoh mTLS.
pub struct FabricNode {
    node_id: String,
    to_swarm: mpsc::Sender<ToSwarm>,
    zenoh: Arc<ZenohSession>,
    pending_rpcs: Arc<PendingRpcMap>,
    stream_hub: Arc<ProviderStreamHub>,
    peers: Arc<RwLock<HashMap<String, PeerInfo>>>,
    discovered_api_urls: Arc<std::sync::RwLock<Vec<String>>>,
    explicit_api_endpoints: Vec<String>,
    connected_peers: Arc<AtomicUsize>,
    tasks: Vec<JoinHandle<()>>,
}

impl FabricNode {
    /// Start a thin capability/App Node and join the Skulk fabric.
    pub async fn start(config: NodeConfig) -> Result<Self, String> {
        let keypair = config.keypair.unwrap_or_else(Keypair::generate_ed25519);
        let node_id = keypair.public().to_peer_id().to_string();

        let trust = config.hooks.trust.resolve_trust().await?;
        let endpoints = config.hooks.transport.resolve_endpoints().await?;

        let (to_swarm, from_client) = mpsc::channel(256);
        let connected_peers = Arc::new(AtomicUsize::new(0));
        let swarm_stream = create_swarm(
            keypair,
            from_client,
            endpoints.libp2p_bootstrap_peers,
            config.listen_port,
        )
        .map_err(|e| format!("failed to create libp2p swarm: {e}"))?
        .into_stream();

        let zenoh = Arc::new(
            ZenohSession::open(ZenohConfig {
                listen_endpoints: endpoints.zenoh_listen_endpoints,
                connect_endpoints: endpoints.zenoh_connect_endpoints,
                multicast_scouting: endpoints.multicast_scouting,
                namespace: trust.zenoh_namespace,
            })
            .await
            .map_err(|e| format!("failed to open Zenoh mTLS session: {e}"))?,
        );

        let rpc_key = format!("{PROVIDER_RPC_TOPIC}/{node_id}");
        let data_key = format!("{PROVIDER_DATA_TOPIC}/{node_id}");
        zenoh
            .subscribe(&rpc_key)
            .await
            .map_err(|e| format!("failed to subscribe to {rpc_key}: {e}"))?;
        zenoh
            .subscribe(&data_key)
            .await
            .map_err(|e| format!("failed to subscribe to {data_key}: {e}"))?;

        let peers = Arc::new(RwLock::new(HashMap::new()));
        let discovered_api_urls = Arc::new(std::sync::RwLock::new(Vec::new()));
        let pending_rpcs = Arc::new(PendingRpcMap::new());
        let stream_hub = config
            .stream_hub
            .unwrap_or_else(|| Arc::new(ProviderStreamHub::new()));
        let dispatcher = Arc::new(RpcDispatcher::new(
            node_id.clone(),
            Arc::clone(&config.backend),
            Arc::clone(&config.hooks.policy),
        ));

        let mut tasks = Vec::new();

        // Task 1: Drive libp2p swarm events BEFORE awaiting ToSwarm::Subscribe.
        {
            let peers_ref = Arc::clone(&peers);
            let api_urls_ref = Arc::clone(&discovered_api_urls);
            let connected_ref = Arc::clone(&connected_peers);
            let local_id = node_id.clone();
            tasks.push(tokio::spawn(async move {
                let mut stream = swarm_stream;
                let mut live_peers = HashSet::new();
                while let Some(event) = stream.next().await {
                    match event {
                        FromSwarm::Discovered {
                            peer_id,
                            remote_ip,
                            remote_tcp_port,
                        } => {
                            live_peers.insert(peer_id);
                            connected_ref.store(live_peers.len(), Ordering::Release);
                            let id = peer_id.to_string();
                            {
                                let mut guard = peers_ref.write().await;
                                let entry = guard.entry(id.clone()).or_insert_with(|| PeerInfo {
                                    node_id: id,
                                    ..PeerInfo::default()
                                });
                                entry.remote_ip = Some(remote_ip.clone());
                                refresh_api_urls(&guard, &api_urls_ref);
                            }
                            debug!(%peer_id, %remote_ip, remote_tcp_port, "peer discovered");
                        }
                        FromSwarm::Expired { peer_id } => {
                            live_peers.remove(&peer_id);
                            connected_ref.store(live_peers.len(), Ordering::Release);
                            let id = peer_id.to_string();
                            {
                                let mut guard = peers_ref.write().await;
                                guard.remove(&id);
                                refresh_api_urls(&guard, &api_urls_ref);
                            }
                            debug!(%peer_id, "peer expired");
                        }
                        FromSwarm::Message { topic, data, .. } => {
                            if topic == TELEMETRY_TOPIC {
                                fold_telemetry(&local_id, &data, &peers_ref, &api_urls_ref).await;
                            }
                        }
                    }
                }
            }));
        }

        // Subscribe to libp2p telemetry now that Task 1 is polling the swarm.
        let (sub_tx, sub_rx) = oneshot::channel();
        to_swarm
            .send(ToSwarm::Subscribe {
                topic: TELEMETRY_TOPIC.to_string(),
                result_sender: sub_tx,
            })
            .await
            .map_err(|e| format!("failed to send telemetry subscribe: {e}"))?;
        let _ = sub_rx.await;

        let listen_addrs = zenoh.listen_addresses().await;
        let scouting = zenoh.scouting_address().map(ToOwned::to_owned);
        info!(
            node_id = %node_id,
            rpc_key = %rpc_key,
            data_key = %data_key,
            zenoh_listen = ?listen_addrs,
            scouting = ?scouting,
            "skulk capability node started (participation=capability, api_available=false)"
        );

        // Task 2: Drive inbound Zenoh PROVIDER_RPC + PROVIDER_DATA traffic.
        {
            let zenoh_ref = Arc::clone(&zenoh);
            let dispatcher_ref = Arc::clone(&dispatcher);
            let pending_ref = Arc::clone(&pending_rpcs);
            let hub_ref = Arc::clone(&stream_hub);
            let local_id = node_id.clone();
            let semaphore = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_INBOUND_RPCS));
            tasks.push(tokio::spawn(async move {
                while let Some((key, zbytes)) = zenoh_ref.recv().await {
                    let bytes = zbytes.to_bytes();
                    if key.contains(PROVIDER_DATA_TOPIC) {
                        match decode_provider_stream_packet(bytes.as_ref()) {
                            Ok(pkt) if pkt.owner_node == local_id => {
                                hub_ref.deliver(pkt.frame).await;
                            }
                            Ok(_) => {}
                            Err(err) => {
                                debug!(error = %err, "ignoring malformed PROVIDER_DATA packet");
                            }
                        }
                        continue;
                    }

                    let packet = match decode_provider_rpc_packet(bytes.as_ref()) {
                        Ok(pkt) => pkt,
                        Err(err) => {
                            debug!(error = %err, "ignoring malformed PROVIDER_RPC packet");
                            continue;
                        }
                    };
                    if packet.target_node != local_id {
                        continue;
                    }
                    match packet.kind {
                        ProviderRpcKind::Response => {
                            pending_ref.complete(packet).await;
                        }
                        ProviderRpcKind::Request => {
                            let Ok(permit) = Arc::clone(&semaphore).try_acquire_owned() else {
                                warn!(
                                    source = %packet.source_node,
                                    "dropping PROVIDER_RPC request: concurrency bound reached"
                                );
                                continue;
                            };
                            let d = Arc::clone(&dispatcher_ref);
                            let z = Arc::clone(&zenoh_ref);
                            tokio::spawn(async move {
                                let _permit = permit;
                                let reply = d.handle_request(packet).await;
                                let target_key =
                                    format!("{PROVIDER_RPC_TOPIC}/{}", reply.target_node);
                                match encode_provider_rpc_packet(&reply) {
                                    Ok(wire) => {
                                        if let Err(err) = z.publish(&target_key, wire).await {
                                            warn!(
                                                error = %err,
                                                target = %reply.target_node,
                                                "failed to publish PROVIDER_RPC reply"
                                            );
                                        }
                                    }
                                    Err(err) => {
                                        warn!(error = %err, "failed to encode PROVIDER_RPC reply");
                                    }
                                }
                            });
                        }
                    }
                }
            }));
        }

        // Task 3: Periodic telemetry advertisement (NodeResources, NodeCapabilities, App surfaces, Heartbeat).
        {
            let to_swarm_ref = to_swarm.clone();
            let zenoh_ref = Arc::clone(&zenoh);
            let backend_ref = Arc::clone(&config.backend);
            let local_id = node_id.clone();
            let interval_dur = config.telemetry_interval;
            let cap_nodes = config.capability_nodes;
            tasks.push(tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval_dur);
                loop {
                    ticker.tick().await;
                    let zenoh_peers = zenoh_ref.connected_peer_count().await;
                    let resources = NodeResources::capability_node(Some(zenoh_peers));
                    publish_telemetry(&to_swarm_ref, &local_id, &resources).await;

                    let descs = backend_ref.descriptors().await;
                    let mut cap_ids: Vec<String> = descs.into_iter().map(|d| d.id).collect();
                    cap_ids.sort();
                    cap_ids.dedup();
                    let caps = TaggedNodeCapabilities {
                        inner: NodeCapabilitiesPayload {
                            capabilities: cap_ids,
                        },
                    };
                    publish_telemetry(&to_swarm_ref, &local_id, &caps).await;

                    if !cap_nodes.is_empty() {
                        let nodes_msg = TaggedNodeCapabilityNodes {
                            inner: NodeCapabilityNodesPayload {
                                nodes: cap_nodes.clone(),
                            },
                        };
                        publish_telemetry(&to_swarm_ref, &local_id, &nodes_msg).await;
                    }

                    let hb = TaggedNodeHeartbeat {
                        inner: NodeHeartbeatPayload::default(),
                    };
                    publish_telemetry(&to_swarm_ref, &local_id, &hb).await;
                }
            }));
        }

        Ok(Self {
            node_id,
            to_swarm,
            zenoh,
            pending_rpcs,
            stream_hub,
            peers,
            discovered_api_urls,
            explicit_api_endpoints: config.api_endpoints,
            connected_peers,
            tasks,
        })
    }

    /// Return this node's libp2p `PeerId` string (`NodeId`).
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    /// Live count of connected libp2p control-plane peers.
    pub fn libp2p_peer_count(&self) -> usize {
        self.connected_peers.load(Ordering::Acquire)
    }

    /// Live count of authenticated Zenoh mutual-TLS data-plane peers.
    pub async fn zenoh_peer_count(&self) -> usize {
        self.zenoh.connected_peer_count().await
    }

    /// Actual bound Zenoh mutual-TLS listen locators (e.g. `tls/127.0.0.1:<port>`).
    pub async fn zenoh_listen_addresses(&self) -> Vec<String> {
        self.zenoh.listen_addresses().await
    }

    /// Snapshot of all peers observed via cluster telemetry.
    pub async fn peers(&self) -> Vec<PeerInfo> {
        self.peers.read().await.values().cloned().collect()
    }

    /// Access the node's shared [`ProviderStreamHub`] (for stream handlers).
    pub fn stream_hub(&self) -> Arc<ProviderStreamHub> {
        Arc::clone(&self.stream_hub)
    }

    /// Return a publish callback targeting `PROVIDER_DATA` over Zenoh mTLS.
    pub fn provider_data_publisher(&self) -> StreamPublishFn {
        let zenoh = Arc::clone(&self.zenoh);
        Arc::new(move |pkt: ProviderStreamPacket| {
            let z = Arc::clone(&zenoh);
            Box::pin(async move {
                let key = format!("{PROVIDER_DATA_TOPIC}/{}", pkt.owner_node);
                let wire = encode_provider_stream_packet(&pkt).map_err(|e| e.to_string())?;
                z.publish(&key, wire).await.map_err(|e| e.to_string())
            })
        })
    }

    /// Build a native [`InferenceClient`] backed by live cluster API discovery.
    pub fn inference(&self) -> InferenceClient {
        let urls = Arc::clone(&self.discovered_api_urls);
        let resolver = Arc::new(move || urls.read().map(|g| g.clone()).unwrap_or_default());
        InferenceClient::new(resolver, self.explicit_api_endpoints.clone())
    }

    /// Start the opt-in loopback OpenAI-compatible HTTP proxy (`port = 0` picks an ephemeral port).
    pub async fn start_local_openai_proxy(&self, port: u16) -> Result<LocalOpenAiProxy, String> {
        LocalOpenAiProxy::start(self.inference(), port).await
    }

    /// Fetch a remote peer's capability descriptors over unicast Zenoh `PROVIDER_RPC`
    /// (with automatic `if_none_match` caching and multi-page assembly).
    pub async fn describe_peer(
        &self,
        target_node: &str,
    ) -> Result<Vec<CapabilityDescriptor>, WireError> {
        let zenoh = Arc::clone(&self.zenoh);
        self.pending_rpcs
            .describe_peer(&self.node_id, target_node, move |pkt| {
                let z = Arc::clone(&zenoh);
                async move {
                    let key = format!("{PROVIDER_RPC_TOPIC}/{}", pkt.target_node);
                    let wire = encode_provider_rpc_packet(&pkt).map_err(|e| e.to_string())?;
                    z.publish(&key, wire).await.map_err(|e| e.to_string())
                }
            })
            .await
    }

    /// Invoke a unary capability on a remote peer over unicast Zenoh `PROVIDER_RPC`.
    #[allow(clippy::too_many_arguments)]
    pub async fn call_capability(
        &self,
        target_node: &str,
        capability_id: &str,
        version: &str,
        descriptor_revision: &str,
        payload: Map<String, Value>,
        timeout: Duration,
        caller_context: Option<ScopedCallerContext>,
    ) -> CapabilityResult {
        self.send_call_verb(
            ProviderRpcVerb::Call,
            target_node,
            uuid::Uuid::new_v4().to_string(),
            capability_id,
            version,
            descriptor_revision,
            payload,
            timeout,
            caller_context,
        )
        .await
    }

    /// Open a streaming capability (`server_streaming`, `client_streaming`, or `bidirectional`)
    /// over `PROVIDER_RPC` (`stream_open`) and receive frames over `PROVIDER_DATA`.
    #[allow(clippy::too_many_arguments)]
    pub async fn stream_capability(
        &self,
        target_node: &str,
        capability_id: &str,
        version: &str,
        descriptor_revision: &str,
        payload: Map<String, Value>,
        timeout: Duration,
        caller_context: Option<ScopedCallerContext>,
    ) -> CapabilityStreamSession {
        let call_id = uuid::Uuid::new_v4().to_string();
        let frames_rx = self
            .stream_hub
            .register(
                call_id.clone(),
                StreamDirection::ProviderToCaller,
                DEFAULT_STREAM_QUEUE_CAPACITY,
            )
            .await;

        let open_result = self
            .send_call_verb(
                ProviderRpcVerb::StreamOpen,
                target_node,
                call_id.clone(),
                capability_id,
                version,
                descriptor_revision,
                payload,
                timeout,
                caller_context,
            )
            .await;

        if !open_result.ok {
            self.stream_hub
                .unregister(&call_id, StreamDirection::ProviderToCaller)
                .await;
            return CapabilityStreamSession {
                open_result,
                frames: frames_rx,
                input: None,
                cancel_fn: None,
            };
        }

        let io_mode = open_result
            .result
            .as_ref()
            .and_then(|m| m.get("io_mode"))
            .and_then(Value::as_str)
            .unwrap_or("server_streaming");

        let input = if io_mode == "client_streaming" || io_mode == "bidirectional" {
            Some(CapabilityStreamInput::new(
                call_id.clone(),
                target_node.to_string(),
                self.provider_data_publisher(),
            ))
        } else {
            None
        };

        let zenoh_cancel = Arc::clone(&self.zenoh);
        let pending_cancel = Arc::clone(&self.pending_rpcs);
        let caller_id = self.node_id.clone();
        let target_id = target_node.to_string();
        let cid = call_id.clone();
        let cancel_fn = Arc::new(move || {
            let z = Arc::clone(&zenoh_cancel);
            let pending = Arc::clone(&pending_cancel);
            let caller = caller_id.clone();
            let target = target_id.clone();
            let call_id_c = cid.clone();
            Box::pin(async move {
                let req = CapabilityStreamCancel {
                    call_id: call_id_c,
                    caller_node: caller.clone(),
                    target_node: target.clone(),
                    message: None,
                };
                let req_map = match serde_json::to_value(req) {
                    Ok(Value::Object(m)) => m,
                    _ => return Err("failed to serialize stream_cancel".into()),
                };
                let (rpc_id, rx) = pending
                    .register(target.clone(), ProviderRpcVerb::StreamCancel)
                    .await;
                let pkt = ProviderRpcPacket {
                    target_node: target.clone(),
                    source_node: caller,
                    rpc_id: rpc_id.clone(),
                    kind: ProviderRpcKind::Request,
                    verb: ProviderRpcVerb::StreamCancel,
                    payload: req_map,
                };
                let wire = encode_provider_rpc_packet(&pkt).map_err(|e| e.to_string())?;
                let key = format!("{PROVIDER_RPC_TOPIC}/{target}");
                if let Err(err) = z.publish(&key, wire).await {
                    pending.cancel(&rpc_id).await;
                    return Err(err.to_string());
                }
                match tokio::time::timeout(Duration::from_secs(2), rx).await {
                    Ok(Ok(_)) => Ok(()),
                    _ => {
                        pending.cancel(&rpc_id).await;
                        Err("stream cancellation timed out".into())
                    }
                }
            }) as futures::future::BoxFuture<'static, Result<(), String>>
        });

        CapabilityStreamSession {
            open_result,
            frames: frames_rx,
            input,
            cancel_fn: Some(cancel_fn),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_call_verb(
        &self,
        verb: ProviderRpcVerb,
        target_node: &str,
        call_id: String,
        capability_id: &str,
        version: &str,
        descriptor_revision: &str,
        payload: Map<String, Value>,
        timeout: Duration,
        caller_context: Option<ScopedCallerContext>,
    ) -> CapabilityResult {
        let call = CapabilityCall {
            call_id: call_id.clone(),
            capability_id: capability_id.to_string(),
            version: version.to_string(),
            descriptor_revision: descriptor_revision.to_string(),
            caller_node: self.node_id.clone(),
            target_node: target_node.to_string(),
            timeout_seconds: timeout.as_secs_f64(),
            payload,
            caller_context,
        };
        let call_map = match serde_json::to_value(&call) {
            Ok(Value::Object(map)) => map,
            _ => {
                return CapabilityResult::err(
                    call_id,
                    "invalid_payload",
                    "failed to serialize capability call",
                );
            }
        };

        let (rpc_id, rx) = self
            .pending_rpcs
            .register(target_node.to_string(), verb)
            .await;
        let req = ProviderRpcPacket {
            target_node: target_node.to_string(),
            source_node: self.node_id.clone(),
            rpc_id: rpc_id.clone(),
            kind: ProviderRpcKind::Request,
            verb,
            payload: call_map,
        };
        let key = format!("{PROVIDER_RPC_TOPIC}/{target_node}");
        let wire = match encode_provider_rpc_packet(&req) {
            Ok(w) => w,
            Err(err) => {
                self.pending_rpcs.cancel(&rpc_id).await;
                return CapabilityResult::err(call_id, "payload_too_large", err.to_string());
            }
        };
        if let Err(err) = self.zenoh.publish(&key, wire).await {
            self.pending_rpcs.cancel(&rpc_id).await;
            return CapabilityResult::err(call_id, "unreachable", err.to_string());
        }

        let wait_budget = timeout + Duration::from_secs(5);
        match tokio::time::timeout(wait_budget, rx).await {
            Ok(Ok(reply)) => {
                serde_json::from_value::<CapabilityResult>(Value::Object(reply.payload))
                    .unwrap_or_else(|err| {
                        CapabilityResult::err(
                            call_id,
                            "unreachable",
                            format!("invalid capability result from {target_node}: {err}"),
                        )
                    })
            }
            Ok(Err(_)) => {
                self.pending_rpcs.cancel(&rpc_id).await;
                CapabilityResult::err(call_id, "unreachable", "RPC channel closed")
            }
            Err(_) => {
                self.pending_rpcs.cancel(&rpc_id).await;
                CapabilityResult::err(call_id, "timeout", "provider RPC timed out")
            }
        }
    }

    /// Gracefully stop all background tasks owned by this node.
    pub async fn shutdown(self) {
        drop(self.to_swarm);
        for task in self.tasks {
            task.abort();
        }
    }
}

fn refresh_api_urls(
    peers: &HashMap<String, PeerInfo>,
    out: &Arc<std::sync::RwLock<Vec<String>>>,
) {
    let mut urls: Vec<String> = peers
        .values()
        .filter_map(PeerInfo::api_base_url)
        .collect();
    urls.sort();
    urls.dedup();
    if let Ok(mut guard) = out.write() {
        *guard = urls;
    }
}

async fn publish_telemetry<T: serde::Serialize>(
    to_swarm: &mpsc::Sender<ToSwarm>,
    node_id: &str,
    info: &T,
) {
    let envelope = NodeTelemetryEnvelope {
        node_id: node_id.to_string(),
        info,
    };
    let Ok(bytes) = serde_json::to_vec(&envelope) else {
        return;
    };
    let (tx, rx) = oneshot::channel();
    if to_swarm
        .send(ToSwarm::Publish {
            topic: TELEMETRY_TOPIC.to_string(),
            data: bytes,
            result_sender: tx,
        })
        .await
        .is_ok()
    {
        let _ = rx.await;
    }
}

async fn fold_telemetry(
    local_node_id: &str,
    raw: &[u8],
    peers: &Arc<RwLock<HashMap<String, PeerInfo>>>,
    api_urls: &Arc<std::sync::RwLock<Vec<String>>>,
) {
    let Ok(Value::Object(root)) = serde_json::from_slice::<Value>(raw) else {
        return;
    };
    let Some(node_id) = root.get("node_id").and_then(Value::as_str) else {
        return;
    };
    if node_id == local_node_id {
        return;
    }
    let Some(info) = root.get("info") else {
        return;
    };

    let mut guard = peers.write().await;
    let entry = guard
        .entry(node_id.to_string())
        .or_insert_with(|| PeerInfo {
            node_id: node_id.to_string(),
            ..PeerInfo::default()
        });

    if let Some(caps_obj) = info.get("NodeCapabilities")
        && let Ok(parsed) = serde_json::from_value::<NodeCapabilitiesPayload>(caps_obj.clone())
    {
        entry.capabilities = parsed.capabilities;
        return;
    }
    if info.get("participation").is_some()
        && let Ok(resources) = serde_json::from_value::<NodeResources>(info.clone())
    {
        entry.resources = Some(resources);
        refresh_api_urls(&guard, api_urls);
    }
}
