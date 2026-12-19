//! Schema-validated, concurrency-bounded, deadline-enforced capability hosting.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Map, Value};
use skulk_capability_kernel::schema::Schema;
use skulk_fabric_core::{
    CapabilityCall, CapabilityDescriptor, CapabilityResult, CapabilityRpcBackend,
    descriptor_revision,
};
use thiserror::Error;
use tokio::sync::{RwLock, Semaphore};

const DEFAULT_MAX_CONCURRENT_CALLS: usize = 32;
const MAX_PAYLOAD_BYTES: usize = skulk_fabric_core::wire::MAX_CALL_PAYLOAD_BYTES;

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

/// Implemented by in-process SDK capability handlers.
#[async_trait]
pub trait CapabilityHandler: Send + Sync {
    /// Handle one validated capability invocation and return a JSON object result.
    async fn handle(&self, call: CapabilityCall) -> Result<Map<String, Value>, String>;
}

struct RegisteredCapability {
    descriptor: CapabilityDescriptor,
    revision: String,
    input_schema: Schema,
    output_schema: Option<Schema>,
    handler: Arc<dyn CapabilityHandler>,
}

/// In-process [`CapabilityRpcBackend`] enforcing the full Skulk capability guard matrix.
pub struct InProcessCapabilityHost {
    entries: RwLock<HashMap<String, Arc<RegisteredCapability>>>,
    handled_ids: RwLock<HashSet<String>>,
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
            entries: RwLock::new(HashMap::new()),
            handled_ids: RwLock::new(HashSet::new()),
            concurrency: Arc::new(Semaphore::new(max_concurrent_calls.max(1))),
        }
    }

    /// Register one capability descriptor + handler, compiling schemas eagerly via `skulk-capability-kernel`.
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

        let mut entries = self.entries.write().await;
        if entries.contains_key(&qualified) {
            return Err(HostError::DuplicateCapability(qualified));
        }
        let id = descriptor.id.clone();
        entries.insert(
            qualified,
            Arc::new(RegisteredCapability {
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
}

#[async_trait]
impl CapabilityRpcBackend for InProcessCapabilityHost {
    async fn descriptors(&self) -> Vec<CapabilityDescriptor> {
        let guard = self.entries.read().await;
        let mut list: Vec<CapabilityDescriptor> =
            guard.values().map(|e| e.descriptor.clone()).collect();
        list.sort_by_key(|a| a.qualified_id());
        list
    }

    async fn handle_call(&self, call: CapabilityCall) -> CapabilityResult {
        let qualified = format!("{}@{}", call.capability_id, call.version);
        let entry = {
            let guard = self.entries.read().await;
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

        // Wrong schema rejected as invalid_payload.
        let mut bad_call = ok_call.clone();
        bad_call.payload = Map::new();
        let bad = host.handle_call(bad_call).await;
        assert!(!bad.ok);
        assert_eq!(bad.error.unwrap().code, "invalid_payload");

        // Wrong revision rejected as revision_mismatch.
        let mut drifted = ok_call;
        drifted.descriptor_revision = "0000000000000000".into();
        let drift = host.handle_call(drifted).await;
        assert!(!drift.ok);
        assert_eq!(drift.error.unwrap().code, "revision_mismatch");
    }
}
