//! Thin Rust `FabricNode` runtime connecting libp2p + mutual-TLS Zenoh to a Skulk cluster.

use std::collections::HashMap;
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
use crate::rpc::{CapabilityRpcBackend, EmptyCapabilityBackend, PendingRpcMap, RpcDispatcher};
use crate::wire::{
    CapabilityCall, CapabilityDescriptor, CapabilityNodeSummary, CapabilityResult,
    NodeCapabilitiesPayload, NodeCapabilityNodesPayload, NodeHeartbeatPayload, NodeResources,
    NodeTelemetryEnvelope, PROVIDER_RPC_ZENOH, ProviderRpcKind, ProviderRpcPacket, ProviderRpcVerb,
    ScopedCallerContext, TaggedNodeCapabilities, TaggedNodeCapabilityNodes, TaggedNodeHeartbeat,
    WireError, decode_provider_rpc_packet, encode_provider_rpc_packet,
};

const TELEMETRY_TOPIC: &str = "telemetry";
const PROVIDER_RPC_TOPIC: &str = "provider_rpc";
const MAX_CONCURRENT_INBOUND_RPCS: usize = 64;

/// Observed live state of one peer discovered via Skulk `telemetry`.
#[derive(Debug, Clone, Default)]
pub struct PeerInfo {
    pub node_id: String,
    pub resources: Option<NodeResources>,
    pub capabilities: Vec<String>,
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
    /// Backend serving inbound `PROVIDER_RPC` calls (defaults to empty pure-client backend).
    pub backend: Arc<dyn CapabilityRpcBackend>,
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
            backend: Arc::new(EmptyCapabilityBackend),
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
    peers: Arc<RwLock<HashMap<String, PeerInfo>>>,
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
        zenoh
            .subscribe(&rpc_key)
            .await
            .map_err(|e| format!("failed to subscribe to {rpc_key}: {e}"))?;

        let peers = Arc::new(RwLock::new(HashMap::new()));
        let pending_rpcs = Arc::new(PendingRpcMap::new());
        let dispatcher = Arc::new(RpcDispatcher::new(
            node_id.clone(),
            Arc::clone(&config.backend),
            Arc::clone(&config.hooks.policy),
        ));

        let mut tasks = Vec::new();

        // Task 1: Drive libp2p swarm events BEFORE awaiting ToSwarm::Subscribe,
        // otherwise the subscribe request waits on an unpolled swarm stream.
        {
            let peers_ref = Arc::clone(&peers);
            let connected_ref = Arc::clone(&connected_peers);
            let local_id = node_id.clone();
            tasks.push(tokio::spawn(async move {
                let mut stream = swarm_stream;
                let mut live_peers = std::collections::HashSet::new();
                while let Some(event) = stream.next().await {
                    match event {
                        FromSwarm::Discovered {
                            peer_id,
                            remote_ip,
                            remote_tcp_port,
                        } => {
                            live_peers.insert(peer_id);
                            connected_ref.store(live_peers.len(), Ordering::Release);
                            debug!(%peer_id, %remote_ip, remote_tcp_port, "peer discovered");
                        }
                        FromSwarm::Expired { peer_id } => {
                            live_peers.remove(&peer_id);
                            connected_ref.store(live_peers.len(), Ordering::Release);
                            let id = peer_id.to_string();
                            peers_ref.write().await.remove(&id);
                            debug!(%peer_id, "peer expired");
                        }
                        FromSwarm::Message { topic, data, .. } => {
                            if topic == TELEMETRY_TOPIC {
                                fold_telemetry(&local_id, &data, &peers_ref).await;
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

        info!(
            node_id = %node_id,
            rpc_key = %rpc_key,
            zenoh_listen = ?zenoh.listen_addresses().await,
            scouting = ?zenoh.scouting_address(),
            "skulk capability node started (participation=capability, api_available=false)"
        );

        // Task 2: Drive inbound Zenoh PROVIDER_RPC requests & response correlation.
        {
            let zenoh_ref = Arc::clone(&zenoh);
            let dispatcher_ref = Arc::clone(&dispatcher);
            let pending_ref = Arc::clone(&pending_rpcs);
            let local_id = node_id.clone();
            let semaphore = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_INBOUND_RPCS));
            tasks.push(tokio::spawn(async move {
                while let Some((_key, bytes)) = zenoh_ref.recv().await {
                    let packet = match decode_provider_rpc_packet(&bytes) {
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
            peers,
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
        let call_id = uuid::Uuid::new_v4().to_string();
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
            .register(target_node.to_string(), ProviderRpcVerb::Call)
            .await;
        let req = ProviderRpcPacket {
            target_node: target_node.to_string(),
            source_node: self.node_id.clone(),
            rpc_id: rpc_id.clone(),
            kind: ProviderRpcKind::Request,
            verb: ProviderRpcVerb::Call,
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
            Ok(Ok(reply)) => serde_json::from_value::<CapabilityResult>(Value::Object(
                reply.payload,
            ))
            .unwrap_or_else(|err| {
                CapabilityResult::err(
                    call_id,
                    "unreachable",
                    format!("invalid capability result from {target_node}: {err}"),
                )
            }),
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
    }
}
