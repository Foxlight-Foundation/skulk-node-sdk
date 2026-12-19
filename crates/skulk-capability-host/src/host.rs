//! Schema-validated, concurrency-bounded, deadline-enforced capability hosting
//! for unary, server-streaming, client-streaming, and bidirectional capabilities.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Map, Value};
use skulk_capability_kernel::schema::Schema;
use skulk_fabric_core::{
    CapabilityCall, CapabilityDescriptor, CapabilityResult, CapabilityRpcBackend,
    CapabilityStreamCancel, CapabilityStreamFrame, MediaAttachment, ProviderStreamHub,
    ProviderStreamPacket, StreamDirection, StreamPublishFn, descriptor_revision,
};
use thiserror::Error;
use tokio::sync::{Mutex, Notify, RwLock, Semaphore, mpsc};
use tracing::warn;

const DEFAULT_MAX_CONCURRENT_CALLS: usize = 32;
const MAX_PAYLOAD_BYTES: usize = skulk_fabric_core::wire::MAX_CALL_PAYLOAD_BYTES;
const CALLER_INPUT_QUEUE_CAPACITY: usize = 64;

/// Errors raised while registering a capability handler.
#[derive(Debug, Error)]
pub enum HostError {
    #[error("failed to compile descriptor schema: {0}")]
    InvalidSchema(String),
    #[error("failed to compute descriptor revision: {0}")]
    InvalidDescriptor(String),
    #[error("duplicate capability registration: {0}")]
    DuplicateCapability(String),
}

/// Implemented by in-process SDK unary capability handlers.
#[async_trait]
pub trait CapabilityHandler: Send + Sync {
    /// Handle one validated capability invocation and return a JSON object result.
    async fn handle(&self, call: CapabilityCall) -> Result<Map<String, Value>, String>;
}

/// Handle passed to a [`StreamCapabilityHandler`] for emitting chunks and checking cancellation.
pub struct StreamResponder {
    call_id: String,
    caller_node: String,
    publish: StreamPublishFn,
    sequence: Mutex<u64>,
    cancel_notify: Arc<Notify>,
    cancelled: std::sync::atomic::AtomicBool,
}

impl StreamResponder {
    /// Emit one `chunk` frame (structured payload and/or raw binary media) to the caller.
    pub async fn send_chunk(
        &self,
        payload: Option<Map<String, Value>>,
        media: Option<MediaAttachment>,
    ) -> Result<(), String> {
        let mut seq = self.sequence.lock().await;
        let current = *seq;
        *seq += 1;
        drop(seq);
        let pkt = ProviderStreamPacket {
            owner_node: self.caller_node.clone(),
            frame: CapabilityStreamFrame::chunk(
                self.call_id.clone(),
                StreamDirection::ProviderToCaller,
                current,
                payload,
                media,
            ),
        };
        (self.publish)(pkt).await
    }

    /// Whether the caller requested stream cancellation.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Future that resolves as soon as the caller cancels the stream.
    pub async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        self.cancel_notify.notified().await;
    }

    async fn next_sequence(&self) -> u64 {
        let mut seq = self.sequence.lock().await;
        let current = *seq;
        *seq += 1;
        current
    }
}

/// Implemented by in-process SDK streaming capability handlers
/// (`server_streaming`, `client_streaming`, or `bidirectional`).
#[async_trait]
pub trait StreamCapabilityHandler: Send + Sync {
    /// Run one admitted streaming capability. Returning `Ok(final_payload)` emits
    /// a `completed` terminal frame; returning `Err(msg)` emits `failed`.
    async fn handle_stream(
        &self,
        call: CapabilityCall,
        responder: Arc<StreamResponder>,
        input: Option<mpsc::Receiver<CapabilityStreamFrame>>,
    ) -> Result<Option<Map<String, Value>>, String>;
}

struct RegisteredUnary {
    descriptor: CapabilityDescriptor,
    revision: String,
    input_schema: Schema,
    output_schema: Option<Schema>,
    handler: Arc<dyn CapabilityHandler>,
}

struct RegisteredStream {
    descriptor: CapabilityDescriptor,
    revision: String,
    input_schema: Schema,
    handler: Arc<dyn StreamCapabilityHandler>,
}

struct ActiveStream {
    caller_node: String,
    responder: Arc<StreamResponder>,
    task: tokio::task::JoinHandle<()>,
}

struct StreamTransport {
    publish: StreamPublishFn,
    hub: Arc<ProviderStreamHub>,
}

/// In-process [`CapabilityRpcBackend`] enforcing the full Skulk capability guard matrix
/// for both unary (`PROVIDER_RPC`) and streaming (`PROVIDER_RPC` + `PROVIDER_DATA`) capabilities.
pub struct InProcessCapabilityHost {
    unary: RwLock<HashMap<String, Arc<RegisteredUnary>>>,
    streams: RwLock<HashMap<String, Arc<RegisteredStream>>>,
    handled_ids: RwLock<HashSet<String>>,
    active_streams: Arc<Mutex<HashMap<String, ActiveStream>>>,
    stream_transport: RwLock<Option<StreamTransport>>,
    concurrency: Arc<Semaphore>,
}

impl Default for InProcessCapabilityHost {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_CONCURRENT_CALLS)
    }
}

impl InProcessCapabilityHost {
    /// Create a new host with the given maximum concurrent call bound.
    pub fn new(max_concurrent_calls: usize) -> Self {
        Self {
            unary: RwLock::new(HashMap::new()),
            streams: RwLock::new(HashMap::new()),
            handled_ids: RwLock::new(HashSet::new()),
            active_streams: Arc::new(Mutex::new(HashMap::new())),
            stream_transport: RwLock::new(None),
            concurrency: Arc::new(Semaphore::new(max_concurrent_calls.max(1))),
        }
    }

    /// Attach a [`skulk_fabric_core::FabricNode`]'s `PROVIDER_DATA` transport so
    /// streaming handlers can emit and receive frames.
    pub async fn attach_stream_transport(
        &self,
        publish: StreamPublishFn,
        hub: Arc<ProviderStreamHub>,
    ) {
        *self.stream_transport.write().await = Some(StreamTransport { publish, hub });
    }

    /// Release all registered handlers, active streams, and attached transports.
    /// Useful for language bindings (N-API / PyO3) to drop callback handles cleanly on shutdown.
    pub async fn clear(&self) {
        let mut active = self.active_streams.lock().await;
        for (_, stream) in active.drain() {
            stream.task.abort();
        }
        drop(active);
        self.unary.write().await.clear();
        self.streams.write().await.clear();
        self.handled_ids.write().await.clear();
        *self.stream_transport.write().await = None;
    }

    /// Register one unary capability descriptor + handler, compiling schemas eagerly via `skulk-capability-kernel`.
    pub async fn register(
        &self,
        descriptor: CapabilityDescriptor,
        handler: Arc<dyn CapabilityHandler>,
    ) -> Result<String, HostError> {
        let qualified = descriptor.qualified_id();
        let revision = descriptor_revision(&descriptor)
            .map_err(|e| HostError::InvalidDescriptor(e.to_string()))?;

        let input_src = serde_json::to_string(&descriptor.input_schema)
            .map_err(|e| HostError::InvalidSchema(e.to_string()))?;
        let input_schema =
            Schema::new(&input_src).map_err(|e| HostError::InvalidSchema(e.to_string()))?;

        let output_schema = match &descriptor.output_schema {
            Some(schema_val) => {
                let src = serde_json::to_string(schema_val)
                    .map_err(|e| HostError::InvalidSchema(e.to_string()))?;
                Some(Schema::new(&src).map_err(|e| HostError::InvalidSchema(e.to_string()))?)
            }
            None => None,
        };

        let mut entries = self.unary.write().await;
        if entries.contains_key(&qualified) || self.streams.read().await.contains_key(&qualified) {
            return Err(HostError::DuplicateCapability(qualified));
        }
        let id = descriptor.id.clone();
        entries.insert(
            qualified,
            Arc::new(RegisteredUnary {
                descriptor,
                revision: revision.clone(),
                input_schema,
                output_schema,
                handler,
            }),
        );
        self.handled_ids.write().await.insert(id);
        Ok(revision)
    }

    /// Register one streaming capability descriptor (`server_streaming`, `client_streaming`, or `bidirectional`).
    pub async fn register_stream(
        &self,
        descriptor: CapabilityDescriptor,
        handler: Arc<dyn StreamCapabilityHandler>,
    ) -> Result<String, HostError> {
        if !matches!(
            descriptor.io_mode.as_str(),
            "server_streaming" | "client_streaming" | "bidirectional"
        ) {
            return Err(HostError::InvalidDescriptor(format!(
                "streaming capability requires streaming io_mode, got '{}'",
                descriptor.io_mode
            )));
        }
        let qualified = descriptor.qualified_id();
        let revision = descriptor_revision(&descriptor)
            .map_err(|e| HostError::InvalidDescriptor(e.to_string()))?;

        let input_src = serde_json::to_string(&descriptor.input_schema)
            .map_err(|e| HostError::InvalidSchema(e.to_string()))?;
        let input_schema =
            Schema::new(&input_src).map_err(|e| HostError::InvalidSchema(e.to_string()))?;

        let mut streams = self.streams.write().await;
        if streams.contains_key(&qualified) || self.unary.read().await.contains_key(&qualified) {
            return Err(HostError::DuplicateCapability(qualified));
        }
        let id = descriptor.id.clone();
        streams.insert(
            qualified,
            Arc::new(RegisteredStream {
                descriptor,
                revision: revision.clone(),
                input_schema,
                handler,
            }),
        );
        self.handled_ids.write().await.insert(id);
        Ok(revision)
    }
}

#[async_trait]
impl CapabilityRpcBackend for InProcessCapabilityHost {
    async fn descriptors(&self) -> Vec<CapabilityDescriptor> {
        let mut list: Vec<CapabilityDescriptor> = Vec::new();
        {
            let guard = self.unary.read().await;
            list.extend(guard.values().map(|e| e.descriptor.clone()));
        }
        {
            let guard = self.streams.read().await;
            list.extend(guard.values().map(|e| e.descriptor.clone()));
        }
        list.sort_by_key(|a| a.qualified_id());
        list
    }

    async fn handle_call(&self, call: CapabilityCall) -> CapabilityResult {
        let qualified = format!("{}@{}", call.capability_id, call.version);
        let entry = {
            let guard = self.unary.read().await;
            guard.get(&qualified).cloned()
        };
        let Some(entry) = entry else {
            let has_id = self.handled_ids.read().await.contains(&call.capability_id);
            let code = if has_id {
                "version_mismatch"
            } else {
                "not_found"
            };
            return CapabilityResult::err(
                call.call_id,
                code,
                format!("no callable capability '{qualified}'"),
            );
        };

        if call.descriptor_revision != entry.revision {
            return CapabilityResult::err(
                call.call_id,
                "revision_mismatch",
                format!(
                    "descriptor revision is {}, caller pinned {}",
                    entry.revision, call.descriptor_revision
                ),
            );
        }

        let Ok(_permit) = Arc::clone(&self.concurrency).try_acquire_owned() else {
            return CapabilityResult::err(
                call.call_id,
                "overloaded",
                "provider concurrency bound reached",
            );
        };

        let timeout_secs = if call.timeout_seconds.is_finite()
            && call.timeout_seconds > 0.0
            && call.timeout_seconds <= skulk_fabric_core::wire::MAX_CALL_TIMEOUT_SECONDS
        {
            call.timeout_seconds
        } else {
            return CapabilityResult::err(
                call.call_id,
                "invalid_payload",
                "timeout_seconds must be in (0, 300]",
            );
        };

        let payload_json = match serde_json::to_string(&Value::Object(call.payload.clone())) {
            Ok(s) => s,
            Err(err) => {
                return CapabilityResult::err(
                    call.call_id,
                    "invalid_payload",
                    format!("payload is not JSON-serializable: {err}"),
                );
            }
        };
        if payload_json.len() > MAX_PAYLOAD_BYTES {
            return CapabilityResult::err(
                call.call_id,
                "payload_too_large",
                format!("payload exceeds {MAX_PAYLOAD_BYTES} bytes"),
            );
        }
        if !entry.input_schema.matches(&payload_json) {
            return CapabilityResult::err(
                call.call_id,
                "invalid_payload",
                "payload failed descriptor input_schema validation",
            );
        }

        let call_id = call.call_id.clone();
        let handler_result = match tokio::time::timeout(
            Duration::from_secs_f64(timeout_secs),
            entry.handler.handle(call),
        )
        .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => return CapabilityResult::err(call_id, "provider_error", err),
            Err(_) => {
                return CapabilityResult::err(
                    call_id,
                    "timeout",
                    format!("call did not finish within {timeout_secs}s"),
                );
            }
        };

        let result_json = match serde_json::to_string(&Value::Object(handler_result.clone())) {
            Ok(s) => s,
            Err(err) => {
                return CapabilityResult::err(
                    call_id,
                    "invalid_result",
                    format!("result is not JSON-serializable: {err}"),
                );
            }
        };
        if result_json.len() > MAX_PAYLOAD_BYTES {
            return CapabilityResult::err(
                call_id,
                "payload_too_large",
                format!("result exceeds {MAX_PAYLOAD_BYTES} bytes"),
            );
        }
        if let Some(ref schema) = entry.output_schema
            && !schema.matches(&result_json)
        {
            return CapabilityResult::err(
                call_id,
                "invalid_result",
                "result failed descriptor output_schema validation",
            );
        }

        CapabilityResult::ok(call_id, handler_result)
    }

    async fn handle_stream_open(&self, call: CapabilityCall) -> CapabilityResult {
        let qualified = format!("{}@{}", call.capability_id, call.version);
        let entry = {
            let guard = self.streams.read().await;
            guard.get(&qualified).cloned()
        };
        let Some(entry) = entry else {
            let has_id = self.handled_ids.read().await.contains(&call.capability_id);
            let code = if has_id {
                "version_mismatch"
            } else {
                "not_found"
            };
            return CapabilityResult::err(
                call.call_id,
                code,
                format!("no streaming capability '{qualified}'"),
            );
        };

        if call.descriptor_revision != entry.revision {
            return CapabilityResult::err(
                call.call_id,
                "revision_mismatch",
                format!(
                    "descriptor revision is {}, caller pinned {}",
                    entry.revision, call.descriptor_revision
                ),
            );
        }

        let transport = {
            let guard = self.stream_transport.read().await;
            match guard.as_ref() {
                Some(t) => (Arc::clone(&t.publish), Arc::clone(&t.hub)),
                None => {
                    return CapabilityResult::err(
                        call.call_id,
                        "unreachable",
                        "PROVIDER_DATA transport is not attached to this host",
                    );
                }
            }
        };

        let Ok(permit) = Arc::clone(&self.concurrency).try_acquire_owned() else {
            return CapabilityResult::err(
                call.call_id,
                "overloaded",
                "provider concurrency bound reached",
            );
        };

        let payload_json = match serde_json::to_string(&Value::Object(call.payload.clone())) {
            Ok(s) => s,
            Err(err) => {
                return CapabilityResult::err(
                    call.call_id,
                    "invalid_payload",
                    format!("payload is not JSON-serializable: {err}"),
                );
            }
        };
        if payload_json.len() > MAX_PAYLOAD_BYTES {
            return CapabilityResult::err(
                call.call_id,
                "payload_too_large",
                format!("payload exceeds {MAX_PAYLOAD_BYTES} bytes"),
            );
        }
        if !entry.input_schema.matches(&payload_json) {
            return CapabilityResult::err(
                call.call_id,
                "invalid_payload",
                "payload failed descriptor input_schema validation",
            );
        }

        let (publish, hub) = transport;
        let io_mode = entry.descriptor.io_mode.clone();
        let needs_input = io_mode == "client_streaming" || io_mode == "bidirectional";
        let input_rx = if needs_input {
            Some(
                hub.register(
                    call.call_id.clone(),
                    StreamDirection::CallerToProvider,
                    CALLER_INPUT_QUEUE_CAPACITY,
                )
                .await,
            )
        } else {
            None
        };

        let call_id = call.call_id.clone();
        let caller_node = call.caller_node.clone();
        let responder = Arc::new(StreamResponder {
            call_id: call_id.clone(),
            caller_node: caller_node.clone(),
            publish: Arc::clone(&publish),
            sequence: Mutex::new(1),
            cancel_notify: Arc::new(Notify::new()),
            cancelled: std::sync::atomic::AtomicBool::new(false),
        });

        let active_map = Arc::clone(&self.active_streams);
        let responder_task = Arc::clone(&responder);
        let handler = Arc::clone(&entry.handler);
        let call_id_task = call_id.clone();
        let caller_task = caller_node.clone();
        let hub_cleanup = Arc::clone(&hub);

        let task = tokio::spawn(async move {
            let _permit = permit;
            // Emit `started` (sequence = 0) before any chunks.
            let started_pkt = ProviderStreamPacket {
                owner_node: caller_task.clone(),
                frame: CapabilityStreamFrame::started(
                    call_id_task.clone(),
                    StreamDirection::ProviderToCaller,
                ),
            };
            if let Err(err) = (publish)(started_pkt).await {
                warn!(call_id = %call_id_task, error = %err, "failed to publish stream started frame");
            } else {
                let outcome = handler
                    .handle_stream(call, Arc::clone(&responder_task), input_rx)
                    .await;
                let seq = responder_task.next_sequence().await;
                let terminal = if responder_task.is_cancelled() {
                    CapabilityStreamFrame::cancelled(
                        call_id_task.clone(),
                        StreamDirection::ProviderToCaller,
                        seq,
                        None,
                    )
                } else {
                    match outcome {
                        Ok(final_payload) => CapabilityStreamFrame::completed(
                            call_id_task.clone(),
                            StreamDirection::ProviderToCaller,
                            seq,
                            final_payload,
                        ),
                        Err(err) => CapabilityStreamFrame::failed(
                            call_id_task.clone(),
                            StreamDirection::ProviderToCaller,
                            seq,
                            "provider_error",
                            err,
                        ),
                    }
                };
                let _ = (publish)(ProviderStreamPacket {
                    owner_node: caller_task,
                    frame: terminal,
                })
                .await;
            }
            if needs_input {
                hub_cleanup
                    .unregister(&call_id_task, StreamDirection::CallerToProvider)
                    .await;
            }
            active_map.lock().await.remove(&call_id_task);
        });

        self.active_streams.lock().await.insert(
            call_id.clone(),
            ActiveStream {
                caller_node,
                responder,
                task,
            },
        );

        let mut admitted = Map::new();
        admitted.insert("admitted".into(), Value::Bool(true));
        admitted.insert("io_mode".into(), Value::String(io_mode));
        CapabilityResult::ok(call_id, admitted)
    }

    async fn handle_stream_cancel(&self, req: CapabilityStreamCancel) -> CapabilityResult {
        let guard = self.active_streams.lock().await;
        let Some(active) = guard.get(&req.call_id) else {
            let mut res = Map::new();
            res.insert("cancelled".into(), Value::Bool(false));
            return CapabilityResult::ok(req.call_id, res);
        };
        if active.caller_node != req.caller_node {
            return CapabilityResult::err(
                req.call_id,
                "invalid_payload",
                "only the caller that opened a provider stream may cancel it",
            );
        }
        active
            .responder
            .cancelled
            .store(true, std::sync::atomic::Ordering::Release);
        active.responder.cancel_notify.notify_waiters();
        let _ = &active.task;
        drop(guard);

        let mut res = Map::new();
        res.insert("cancelled".into(), Value::Bool(true));
        CapabilityResult::ok(req.call_id, res)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct EchoHandler;

    #[async_trait]
    impl CapabilityHandler for EchoHandler {
        async fn handle(&self, call: CapabilityCall) -> Result<Map<String, Value>, String> {
            let mut out = Map::new();
            if let Some(text) = call.payload.get("text") {
                out.insert("text".into(), text.clone());
            }
            Ok(out)
        }
    }

    #[tokio::test]
    async fn host_enforces_schema_revision_and_executes_handler() {
        let host = InProcessCapabilityHost::default();
        let desc = CapabilityDescriptor {
            id: "echo".into(),
            version: "1.0.0".into(),
            title: "Echo".into(),
            description: "Echo text".into(),
            input_schema: json!({
                "type": "object",
                "properties": { "text": { "type": "string" } },
                "required": ["text"],
                "additionalProperties": false
            }),
            output_schema: Some(json!({
                "type": "object",
                "properties": { "text": { "type": "string" } },
                "required": ["text"]
            })),
            io_mode: "unary".into(),
            input_chunk_schema: None,
            output_chunk_schema: None,
            annotations: None,
        };
        let rev = host.register(desc, Arc::new(EchoHandler)).await.unwrap();

        let mut payload = Map::new();
        payload.insert("text".into(), Value::String("hello rust".into()));
        let ok_call = CapabilityCall {
            call_id: "c1".into(),
            capability_id: "echo".into(),
            version: "1.0.0".into(),
            descriptor_revision: rev.clone(),
            caller_node: "caller".into(),
            target_node: "provider".into(),
            timeout_seconds: 10.0,
            payload,
            caller_context: None,
        };
        let ok = host.handle_call(ok_call.clone()).await;
        assert!(ok.ok);
        assert_eq!(ok.result.unwrap().get("text"), Some(&json!("hello rust")));

        let mut bad_call = ok_call.clone();
        bad_call.payload = Map::new();
        let bad = host.handle_call(bad_call).await;
        assert!(!bad.ok);
        assert_eq!(bad.error.unwrap().code, "invalid_payload");

        let mut drifted = ok_call;
        drifted.descriptor_revision = "0000000000000000".into();
        let drift = host.handle_call(drifted).await;
        assert!(!drift.ok);
        assert_eq!(drift.error.unwrap().code, "revision_mismatch");
    }
}
