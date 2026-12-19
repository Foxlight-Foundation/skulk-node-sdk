//! Unicast Zenoh `PROVIDER_RPC` server dispatcher and client correlation layer.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Map, Value};
use tokio::sync::{Mutex, oneshot};
use tracing::warn;
use uuid::Uuid;

use crate::hooks::{PolicyDecision, PolicyInterceptor};
use crate::wire::{
    CapabilityCall, CapabilityDescriptor, CapabilityResult, CapabilityStreamCancel,
    MAX_DESCRIBE_PAGE_BYTES, MAX_DESCRIBE_PAGES, MAX_PROVIDER_RPC_BYTES, ProviderRpcKind,
    ProviderRpcPacket, ProviderRpcVerb, WireError, descriptor_revision,
    descriptors_bundle_revision,
};

/// Backend served by a [`crate::FabricNode`] over `PROVIDER_RPC`.
///
/// Implemented by `skulk-capability-host`'s `CapabilityHost` (for in-process
/// SDK handlers and/or supervised out-of-process packages).
#[async_trait]
pub trait CapabilityRpcBackend: Send + Sync {
    /// Current capability descriptors offered by this node.
    async fn descriptors(&self) -> Vec<CapabilityDescriptor>;

    /// Dispatch one validated unary capability call.
    async fn handle_call(&self, call: CapabilityCall) -> CapabilityResult;

    /// Admit one streaming capability call (returns `not_found` by default).
    async fn handle_stream_open(&self, call: CapabilityCall) -> CapabilityResult {
        CapabilityResult::err(
            call.call_id,
            "not_found",
            "streaming capabilities are not registered on this host",
        )
    }

    /// Idempotently cancel one active capability stream.
    async fn handle_stream_cancel(&self, req: CapabilityStreamCancel) -> CapabilityResult {
        let mut res = Map::new();
        res.insert("cancelled".into(), Value::Bool(false));
        CapabilityResult::ok(req.call_id, res)
    }
}

/// No-op backend for pure-client App Nodes that consume fabric capabilities
/// without hosting any of their own.
#[derive(Debug, Default)]
pub struct EmptyCapabilityBackend;

#[async_trait]
impl CapabilityRpcBackend for EmptyCapabilityBackend {
    async fn descriptors(&self) -> Vec<CapabilityDescriptor> {
        Vec::new()
    }

    async fn handle_call(&self, call: CapabilityCall) -> CapabilityResult {
        CapabilityResult::err(
            call.call_id,
            "not_found",
            "this node serves no capabilities",
        )
    }
}

/// Handles inbound `PROVIDER_RPC` request packets against a [`CapabilityRpcBackend`].
pub struct RpcDispatcher {
    node_id: String,
    backend: Arc<dyn CapabilityRpcBackend>,
    policy: Arc<dyn PolicyInterceptor>,
}

impl RpcDispatcher {
    pub fn new(
        node_id: String,
        backend: Arc<dyn CapabilityRpcBackend>,
        policy: Arc<dyn PolicyInterceptor>,
    ) -> Self {
        Self {
            node_id,
            backend,
            policy,
        }
    }

    /// Serve one inbound `PROVIDER_RPC` request and return its response packet.
    pub async fn handle_request(&self, packet: ProviderRpcPacket) -> ProviderRpcPacket {
        let payload = match packet.verb {
            ProviderRpcVerb::Describe => self.handle_describe(&packet.payload).await,
            ProviderRpcVerb::Call => self.handle_call_verb(&packet, false).await,
            ProviderRpcVerb::StreamOpen => self.handle_call_verb(&packet, true).await,
            ProviderRpcVerb::StreamCancel => self.handle_stream_cancel_verb(&packet).await,
        };
        ProviderRpcPacket {
            target_node: packet.source_node,
            source_node: self.node_id.clone(),
            rpc_id: packet.rpc_id,
            kind: ProviderRpcKind::Response,
            verb: packet.verb,
            payload,
        }
    }

    async fn handle_describe(&self, request: &Map<String, Value>) -> Map<String, Value> {
        let descriptors = self.backend.descriptors().await;
        let bundle_rev =
            descriptors_bundle_revision(&descriptors).unwrap_or_else(|_| "0000000000000000".into());

        let offset = request
            .get("offset")
            .and_then(Value::as_u64)
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(0);

        if offset == 0
            && let Some(Value::String(tag)) = request.get("if_none_match")
            && tag == &bundle_rev
        {
            let mut resp = Map::new();
            resp.insert("node_id".into(), Value::String(self.node_id.clone()));
            resp.insert("descriptors_revision".into(), Value::String(bundle_rev));
            resp.insert("not_modified".into(), Value::Bool(true));
            return resp;
        }

        let single_cap_limit = MAX_PROVIDER_RPC_BYTES.saturating_sub(16_384);
        let mut page_caps: Vec<Value> = Vec::new();
        let mut page_revs = Map::new();
        let mut page_bytes: usize = 0;
        let mut next_offset: Option<usize> = None;

        for (index, descriptor) in descriptors.iter().enumerate().skip(offset) {
            let Ok(dumped) = serde_json::to_value(descriptor) else {
                continue;
            };
            let entry_bytes = serde_json::to_vec(&dumped).map(|v| v.len()).unwrap_or(usize::MAX);
            if entry_bytes > single_cap_limit {
                warn!(
                    capability = %descriptor.qualified_id(),
                    bytes = entry_bytes,
                    "skipping oversized capability descriptor"
                );
                continue;
            }
            if !page_caps.is_empty() && page_bytes + entry_bytes > MAX_DESCRIBE_PAGE_BYTES {
                next_offset = Some(index);
                break;
            }
            if let Ok(rev) = descriptor_revision(descriptor) {
                page_revs.insert(descriptor.qualified_id(), Value::String(rev));
            }
            page_caps.push(dumped);
            page_bytes += entry_bytes;
        }

        let mut resp = Map::new();
        resp.insert("node_id".into(), Value::String(self.node_id.clone()));
        resp.insert("descriptors_revision".into(), Value::String(bundle_rev));
        resp.insert("not_modified".into(), Value::Bool(false));
        resp.insert("capabilities".into(), Value::Array(page_caps));
        resp.insert("revisions".into(), Value::Object(page_revs));
        resp.insert(
            "next_offset".into(),
            next_offset
                .map(|n| Value::Number((n as u64).into()))
                .unwrap_or(Value::Null),
        );
        resp
    }

    async fn handle_call_verb(
        &self,
        packet: &ProviderRpcPacket,
        streaming: bool,
    ) -> Map<String, Value> {
        let fallback_id = packet
            .payload
            .get("call_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(&packet.rpc_id)
            .to_string();

        let result = match serde_json::from_value::<CapabilityCall>(Value::Object(
            packet.payload.clone(),
        )) {
            Err(err) => CapabilityResult::err(
                fallback_id,
                "invalid_payload",
                format!("invalid capability call envelope: {err}"),
            ),
            Ok(call) => {
                if let Some(ref ctx) = call.caller_context
                    && let Err(err) = ctx.validate()
                {
                    CapabilityResult::err(call.call_id, "invalid_payload", err.to_string())
                } else if call.target_node != self.node_id {
                    CapabilityResult::err(
                        call.call_id,
                        "invalid_payload",
                        format!(
                            "call addressed to {}, served by {}",
                            call.target_node, self.node_id
                        ),
                    )
                } else if call.caller_node != packet.source_node {
                    CapabilityResult::err(
                        call.call_id,
                        "invalid_payload",
                        format!(
                            "caller_node {} does not match RPC source {}",
                            call.caller_node, packet.source_node
                        ),
                    )
                } else {
                    match self
                        .policy
                        .authorize_call(&packet.source_node, &call, call.caller_context.as_ref())
                        .await
                    {
                        PolicyDecision::Deny(err) => CapabilityResult {
                            call_id: call.call_id,
                            ok: false,
                            result: None,
                            error: Some(err),
                        },
                        PolicyDecision::Allow => {
                            if streaming {
                                self.backend.handle_stream_open(call).await
                            } else {
                                self.backend.handle_call(call).await
                            }
                        }
                    }
                }
            }
        };

        match serde_json::to_value(result) {
            Ok(Value::Object(map)) => map,
            _ => Map::new(),
        }
    }

    async fn handle_stream_cancel_verb(&self, packet: &ProviderRpcPacket) -> Map<String, Value> {
        let fallback_id = packet
            .payload
            .get("call_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(&packet.rpc_id)
            .to_string();

        let result = match serde_json::from_value::<CapabilityStreamCancel>(Value::Object(
            packet.payload.clone(),
        )) {
            Err(err) => CapabilityResult::err(
                fallback_id,
                "invalid_payload",
                format!("invalid stream cancel envelope: {err}"),
            ),
            Ok(req) => {
                if req.target_node != self.node_id {
                    CapabilityResult::err(
                        req.call_id,
                        "invalid_payload",
                        format!(
                            "cancellation addressed to {}, served by {}",
                            req.target_node, self.node_id
                        ),
                    )
                } else if req.caller_node != packet.source_node {
                    CapabilityResult::err(
                        req.call_id,
                        "invalid_payload",
                        format!(
                            "caller_node {} does not match RPC source {}",
                            req.caller_node, packet.source_node
                        ),
                    )
                } else {
                    self.backend.handle_stream_cancel(req).await
                }
            }
        };

        match serde_json::to_value(result) {
            Ok(Value::Object(map)) => map,
            _ => Map::new(),
        }
    }
}

struct PendingSlot {
    expected_source: String,
    expected_verb: ProviderRpcVerb,
    tx: oneshot::Sender<ProviderRpcPacket>,
}

/// Correlates outbound `PROVIDER_RPC` requests with inbound response packets.
#[derive(Default)]
pub struct PendingRpcMap {
    slots: Mutex<HashMap<String, PendingSlot>>,
    descriptor_cache: Mutex<HashMap<String, (String, Vec<CapabilityDescriptor>)>>,
}

impl PendingRpcMap {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a correlation slot and return `(rpc_id, response_rx)`.
    pub async fn register(
        &self,
        expected_source: String,
        expected_verb: ProviderRpcVerb,
    ) -> (String, oneshot::Receiver<ProviderRpcPacket>) {
        let rpc_id = Uuid::new_v4().to_string();
        let (tx, rx) = oneshot::channel();
        self.slots.lock().await.insert(
            rpc_id.clone(),
            PendingSlot {
                expected_source,
                expected_verb,
                tx,
            },
        );
        (rpc_id, rx)
    }

    /// Remove an unfulfilled correlation slot (e.g., on timeout).
    pub async fn cancel(&self, rpc_id: &str) {
        self.slots.lock().await.remove(rpc_id);
    }

    /// Complete a pending request if source and verb match the registered slot.
    pub async fn complete(&self, packet: ProviderRpcPacket) {
        let mut guard = self.slots.lock().await;
        let matches = guard.get(&packet.rpc_id).is_some_and(|slot| {
            slot.expected_source == packet.source_node && slot.expected_verb == packet.verb
        });
        if matches && let Some(slot) = guard.remove(&packet.rpc_id) {
            let _ = slot.tx.send(packet);
        }
    }

    /// Execute one paginated `describe` (with `if_none_match` caching) over `send_fn`.
    pub async fn describe_peer<F, Fut>(
        &self,
        local_node_id: &str,
        target_node: &str,
        send_fn: F,
    ) -> Result<Vec<CapabilityDescriptor>, WireError>
    where
        F: Fn(ProviderRpcPacket) -> Fut,
        Fut: std::future::Future<Output = Result<(), String>>,
    {
        let cached = self.descriptor_cache.lock().await.get(target_node).cloned();
        let mut collected: Vec<CapabilityDescriptor> = Vec::new();
        let mut offset: usize = 0;
        let mut expected_rev: Option<String> = None;
        let mut restarted = false;
        let mut use_if_none_match = cached.is_some();

        for _ in 0..MAX_DESCRIBE_PAGES {
            let mut payload = Map::new();
            if offset > 0 {
                payload.insert("offset".into(), Value::Number((offset as u64).into()));
            } else if use_if_none_match
                && let Some((ref rev, _)) = cached
            {
                payload.insert("if_none_match".into(), Value::String(rev.clone()));
            }

            let (rpc_id, rx) = self
                .register(target_node.to_string(), ProviderRpcVerb::Describe)
                .await;
            let req = ProviderRpcPacket {
                target_node: target_node.to_string(),
                source_node: local_node_id.to_string(),
                rpc_id: rpc_id.clone(),
                kind: ProviderRpcKind::Request,
                verb: ProviderRpcVerb::Describe,
                payload,
            };
            if let Err(err) = send_fn(req).await {
                self.cancel(&rpc_id).await;
                return Err(WireError::InvalidField(format!(
                    "describe RPC send failed: {err}"
                )));
            }
            let reply = match tokio::time::timeout(Duration::from_secs(10), rx).await {
                Ok(Ok(pkt)) => pkt,
                _ => {
                    self.cancel(&rpc_id).await;
                    return Err(WireError::InvalidField(
                        "describe RPC timed out".into(),
                    ));
                }
            };

            let rev_str = reply
                .payload
                .get("descriptors_revision")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned);

            if offset == 0
                && reply
                    .payload
                    .get("not_modified")
                    .and_then(Value::as_bool)
                    == Some(true)
            {
                if let Some((cached_rev, cached_descs)) = cached
                    && (rev_str.is_none() || rev_str.as_deref() == Some(cached_rev.as_str()))
                {
                    self.descriptor_cache
                        .lock()
                        .await
                        .insert(target_node.to_string(), (cached_rev, cached_descs.clone()));
                    return Ok(cached_descs);
                }
                self.descriptor_cache.lock().await.remove(target_node);
                return Ok(Vec::new());
            }

            if expected_rev.is_none() {
                expected_rev = rev_str;
            } else if rev_str.is_some() && rev_str != expected_rev {
                if restarted {
                    return Ok(Vec::new());
                }
                restarted = true;
                use_if_none_match = false;
                offset = 0;
                expected_rev = None;
                collected.clear();
                continue;
            }

            if let Some(Value::Array(items)) = reply.payload.get("capabilities") {
                for item in items {
                    if let Ok(desc) = serde_json::from_value::<CapabilityDescriptor>(item.clone()) {
                        collected.push(desc);
                    }
                }
            }

            if let Some(next) = reply
                .payload
                .get("next_offset")
                .and_then(Value::as_u64)
                .and_then(|v| usize::try_from(v).ok())
                && next > offset
            {
                offset = next;
                continue;
            }

            let revision = match expected_rev {
                Some(r) => r,
                None => descriptors_bundle_revision(&collected)?,
            };
            self.descriptor_cache
                .lock()
                .await
                .insert(target_node.to_string(), (revision, collected.clone()));
            return Ok(collected);
        }

        Ok(Vec::new())
    }
}
