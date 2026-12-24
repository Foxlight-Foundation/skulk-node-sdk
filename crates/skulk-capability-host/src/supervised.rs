//! Out-of-process `skulk.transport/1` capability hosting and composite routing.
//!
//! [`SupervisedCapabilityHost`] bridges a locally running out-of-process
//! capability package speaking `skulk.transport/1` (Unix domain socket +
//! protocol-five framed controls validated by `skulk-capability-kernel`) into
//! the unified [`CapabilityRpcBackend`] trait.
//!
//! [`CompositeCapabilityHost`] composes multiple backends (e.g. an
//! [`crate::InProcessCapabilityHost`] plus one or more
//! [`SupervisedCapabilityHost`]s) behind one `FabricNode`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use skulk_fabric_core::{
    CapabilityCall, CapabilityDescriptor, CapabilityResult, CapabilityRpcBackend,
    CapabilityStreamCancel, descriptor_revision,
};
use tokio::sync::{Mutex, RwLock};

use skulk_capability_kernel::transport::{Channel, Control, PROFILE, profile_digest};

/// Composes multiple [`CapabilityRpcBackend`] instances (in-process + out-of-process)
/// behind one unified capability host.
#[derive(Default)]
pub struct CompositeCapabilityHost {
    backends: RwLock<Vec<Arc<dyn CapabilityRpcBackend>>>,
}

impl CompositeCapabilityHost {
    /// Create a new composite host with the given ordered backends.
    pub fn new(backends: Vec<Arc<dyn CapabilityRpcBackend>>) -> Self {
        Self {
            backends: RwLock::new(backends),
        }
    }

    /// Append a backend dynamically (e.g. when a new plugin attaches).
    pub async fn add_backend(&self, backend: Arc<dyn CapabilityRpcBackend>) {
        self.backends.write().await.push(backend);
    }

    async fn find_backend(
        &self,
        capability_id: &str,
        version: &str,
    ) -> (Option<Arc<dyn CapabilityRpcBackend>>, bool) {
        let backends = self.backends.read().await.clone();
        let mut saw_id = false;
        for backend in backends {
            let descs = backend.descriptors().await;
            for desc in descs {
                if desc.id == capability_id {
                    saw_id = true;
                    if desc.version == version {
                        return (Some(backend), true);
                    }
                }
            }
        }
        (None, saw_id)
    }
}

#[async_trait]
impl CapabilityRpcBackend for CompositeCapabilityHost {
    async fn descriptors(&self) -> Vec<CapabilityDescriptor> {
        let backends = self.backends.read().await.clone();
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        for backend in backends {
            for desc in backend.descriptors().await {
                if seen.insert(desc.qualified_id()) {
                    out.push(desc);
                }
            }
        }
        out.sort_by_key(|d| d.qualified_id());
        out
    }

    async fn handle_call(&self, call: CapabilityCall) -> CapabilityResult {
        match self.find_backend(&call.capability_id, &call.version).await {
            (Some(backend), _) => backend.handle_call(call).await,
            (None, true) => CapabilityResult::err(
                call.call_id,
                "version_mismatch",
                format!(
                    "no hosted capability '{}@{}'",
                    call.capability_id, call.version
                ),
            ),
            (None, false) => CapabilityResult::err(
                call.call_id,
                "not_found",
                format!(
                    "no hosted capability '{}@{}'",
                    call.capability_id, call.version
                ),
            ),
        }
    }

    async fn handle_stream_open(&self, call: CapabilityCall) -> CapabilityResult {
        match self.find_backend(&call.capability_id, &call.version).await {
            (Some(backend), _) => backend.handle_stream_open(call).await,
            (None, true) => CapabilityResult::err(
                call.call_id,
                "version_mismatch",
                format!(
                    "no hosted streaming capability '{}@{}'",
                    call.capability_id, call.version
                ),
            ),
            (None, false) => CapabilityResult::err(
                call.call_id,
                "not_found",
                format!(
                    "no hosted streaming capability '{}@{}'",
                    call.capability_id, call.version
                ),
            ),
        }
    }

    async fn handle_stream_cancel(&self, req: CapabilityStreamCancel) -> CapabilityResult {
        let backends = self.backends.read().await.clone();
        for backend in backends {
            let res = backend.handle_stream_cancel(req.clone()).await;
            if res.ok
                && res
                    .result
                    .as_ref()
                    .and_then(|m| m.get("cancelled"))
                    .and_then(Value::as_bool)
                    == Some(true)
            {
                return res;
            }
        }
        let mut res = Map::new();
        res.insert("cancelled".into(), Value::Bool(false));
        CapabilityResult::ok(req.call_id, res)
    }
}

/// Out-of-process capability package host speaking `skulk.transport/1` over
/// Unix domain sockets (macOS/Linux) or Windows named pipes via `skulk-capability-kernel`.
///
/// Enforces the single-pending-root-invocation rule of `skulk.transport/1` via
/// an async mutex on the underlying [`Channel`], translating Skulk fabric
/// [`CapabilityCall`]s into validated protocol-five `invoke` controls and
/// mapping `result` controls back into [`CapabilityResult`]s.
pub struct SupervisedCapabilityHost {
    channel: Mutex<Channel>,
    descriptors: Vec<CapabilityDescriptor>,
    /// Maps `<id>@<version>` -> `(legacy_16hex_rev, native_64hex_rev)`.
    revisions: HashMap<String, (String, String)>,
    handled_ids: HashSet<String>,
}

impl SupervisedCapabilityHost {
    /// Wrap an already-connected `skulk.transport/1` [`Channel`] with its admitted
    /// capability descriptors and their 64-hex native descriptor digests.
    pub fn from_channel(
        channel: Channel,
        descriptors_with_native_revs: Vec<(CapabilityDescriptor, String)>,
    ) -> Result<Self, String> {
        let mut descriptors = Vec::with_capacity(descriptors_with_native_revs.len());
        let mut revisions = HashMap::new();
        let mut handled_ids = HashSet::new();
        for (desc, native_rev) in descriptors_with_native_revs {
            if native_rev.len() != 64 || !native_rev.chars().all(|c| c.is_ascii_hexdigit()) {
                return Err(format!(
                    "native descriptor_revision for {} must be 64 lowercase hex chars",
                    desc.qualified_id()
                ));
            }
            let legacy_rev = descriptor_revision(&desc).map_err(|e| e.to_string())?;
            let qid = desc.qualified_id();
            handled_ids.insert(desc.id.clone());
            revisions.insert(qid, (legacy_rev, native_rev.to_ascii_lowercase()));
            descriptors.push(desc);
        }
        Ok(Self {
            channel: Mutex::new(channel),
            descriptors,
            revisions,
            handled_ids,
        })
    }

    /// Connect to a supervised child's `skulk.transport/1` Unix socket using its
    /// admitted `managed::Record` startup contract.
    pub async fn connect(
        startup: &skulk_capability_kernel::managed::Record,
        timeout_seconds: f64,
        descriptors_with_native_revs: Vec<(CapabilityDescriptor, String)>,
    ) -> Result<Self, String> {
        let channel = Channel::connect(startup, timeout_seconds)
            .await
            .map_err(|e| format!("failed to connect skulk.transport/1 channel: {e}"))?;
        Self::from_channel(channel, descriptors_with_native_revs)
    }

    /// Request graceful shutdown of the supervised out-of-process plugin.
    pub async fn shutdown_child(&self) -> Result<(), String> {
        let msg = json!({
            "contract_profile": PROFILE,
            "profile_digest": profile_digest(),
            "protocol": 5,
            "kind": "shutdown",
        });
        let control = Control::from_json(&msg.to_string())
            .map_err(|e| format!("failed to encode shutdown control: {e}"))?;
        self.channel
            .lock()
            .await
            .send(&control)
            .await
            .map_err(|e| format!("failed to send shutdown control: {e}"))
    }
}

#[async_trait]
impl CapabilityRpcBackend for SupervisedCapabilityHost {
    async fn descriptors(&self) -> Vec<CapabilityDescriptor> {
        self.descriptors.clone()
    }

    async fn handle_call(&self, call: CapabilityCall) -> CapabilityResult {
        let qualified = format!("{}@{}", call.capability_id, call.version);
        let Some((legacy_rev, native_rev)) = self.revisions.get(&qualified) else {
            let code = if self.handled_ids.contains(&call.capability_id) {
                "version_mismatch"
            } else {
                "not_found"
            };
            return CapabilityResult::err(
                call.call_id,
                code,
                format!("no supervised capability '{qualified}'"),
            );
        };

        if call.descriptor_revision != *legacy_rev && call.descriptor_revision != *native_rev {
            return CapabilityResult::err(
                call.call_id,
                "revision_mismatch",
                format!(
                    "descriptor revision is {legacy_rev}, caller pinned {}",
                    call.descriptor_revision
                ),
            );
        }

        let remaining = call.timeout_seconds.clamp(0.1, 30.0);
        let invoke_json = json!({
            "contract_profile": PROFILE,
            "profile_digest": profile_digest(),
            "protocol": 5,
            "kind": "invoke",
            "call_id": call.call_id,
            "capability_id": call.capability_id,
            "version": call.version,
            "descriptor_revision": native_rev,
            "payload": Value::Object(call.payload),
            "remaining_seconds": remaining,
        });
        let control = match Control::from_json(&invoke_json.to_string()) {
            Ok(c) => c,
            Err(err) => {
                return CapabilityResult::err(
                    call.call_id,
                    "invalid_payload",
                    format!("invoke rejected by skulk.transport/1 kernel: {err}"),
                );
            }
        };

        let ch = self.channel.lock().await;
        if let Err(err) = ch.send(&control).await {
            return CapabilityResult::err(
                call.call_id,
                "unreachable",
                format!("supervised plugin send failed: {err}"),
            );
        }
        let reply = match ch.receive().await {
            Ok(r) => r,
            Err(err) => {
                return CapabilityResult::err(
                    call.call_id,
                    "unreachable",
                    format!("supervised plugin receive failed: {err}"),
                );
            }
        };
        drop(ch);

        let val: Value = match serde_json::from_slice(reply.canonical()) {
            Ok(v) => v,
            Err(err) => {
                return CapabilityResult::err(
                    call.call_id,
                    "invalid_result",
                    format!("invalid supervised plugin reply JSON: {err}"),
                );
            }
        };

        if val.get("kind").and_then(Value::as_str) != Some("result")
            || val.get("call_id").and_then(Value::as_str) != Some(call.call_id.as_str())
        {
            return CapabilityResult::err(
                call.call_id,
                "invalid_result",
                "supervised plugin returned unexpected control or mismatched call_id",
            );
        }

        if let Some(err_code) = val.get("error").and_then(Value::as_str) {
            return CapabilityResult::err(
                call.call_id,
                err_code,
                format!("supervised plugin returned {err_code}"),
            );
        }

        match val.get("payload").and_then(Value::as_object) {
            Some(obj) => CapabilityResult::ok(call.call_id, obj.clone()),
            None => CapabilityResult::err(
                call.call_id,
                "invalid_result",
                "supervised plugin result missing object payload",
            ),
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use skulk_capability_kernel::managed::Record;
    use tokio::net::UnixListener;

    #[tokio::test]
    async fn supervised_transport_v1_roundtrip_and_composite_routing() {
        let dir = std::env::temp_dir().join(format!("skulk-cap-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let sock_path = dir.join("plugin.sock");
        let _ = std::fs::remove_file(&sock_path);

        let listener = UnixListener::bind(&sock_path).expect("bind unix socket");
        let portable_desc = json!({
            "contract_profile": "skulk.portable/1",
            "profile_digest": skulk_capability_kernel::portable::profile_digest(),
            "id": "remote_math",
            "version": "1.0.0",
            "title": "Remote Math",
            "description": "Adds two numbers in a supervised child process.",
            "behavior": "read",
            "io_mode": "unary",
            "input_schema": { "type": "object" },
            "output_schema": { "type": "object" },
            "input_chunk_schema": null,
            "output_chunk_schema": null,
            "annotations": {},
        });
        let native_rev = skulk_capability_kernel::portable::contract_digest(
            "Descriptor",
            &portable_desc.to_string(),
        )
        .expect("valid skulk.portable/1 Descriptor digest");
        let contracts_envelope = json!({
            "contract_profile": "skulk.portable/1",
            "profile_digest": skulk_capability_kernel::portable::profile_digest(),
            "protocol": 5,
            "descriptors": [portable_desc],
            "configuration_schema": null,
        });
        let manifest_json = json!({
            "contract_profile": skulk_capability_kernel::managed::PROFILE,
            "profile_digest": skulk_capability_kernel::managed::profile_digest(),
            "protocol": 5,
            "bundle_id": "demo.supervised",
            "bundle_version": "1.0.0",
            "skulk_requires": ">=0.1.0",
            "executable": "bin/plugin",
            "executable_sha256": "c".repeat(64),
            "contracts": contracts_envelope,
        });
        let manifest_record = Record::from_json("Manifest", &manifest_json.to_string())
            .expect("valid skulk.managed/1 Manifest record");
        let manifest_val: Value =
            serde_json::from_slice(manifest_record.canonical()).expect("canonical manifest json");

        let startup_json = json!({
            "contract_profile": skulk_capability_kernel::managed::PROFILE,
            "profile_digest": skulk_capability_kernel::managed::profile_digest(),
            "protocol": 5,
            "executable": "/tmp/demo/bin/plugin",
            "socket": sock_path.to_string_lossy(),
            "token": "a".repeat(64),
            "node_id": "node-1",
            "host_id": "host-1",
            "transport_id": "transport-1",
            "manifest": manifest_val,
            "manifest_digest": manifest_record.digest(),
        });
        let startup = Record::from_json("Startup", &startup_json.to_string())
            .expect("valid skulk.managed/1 Startup record");

        let startup_server = Record::from_json("Startup", &startup_json.to_string()).unwrap();
        let plugin_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept plugin client");
            let ch = Channel::accept(stream, &startup_server, 5.0)
                .await
                .expect("accept skulk.transport/1 hello");
            let invoke = ch.receive().await.expect("receive invoke");
            let req: Value = serde_json::from_slice(invoke.canonical()).unwrap();
            assert_eq!(req["kind"], "invoke");
            assert_eq!(req["capability_id"], "remote_math");
            let sum = req["payload"]["a"].as_i64().unwrap() + req["payload"]["b"].as_i64().unwrap();
            let reply_json = json!({
                "contract_profile": PROFILE,
                "profile_digest": profile_digest(),
                "protocol": 5,
                "kind": "result",
                "call_id": req["call_id"],
                "payload": { "sum": sum },
                "error": null,
            });
            let reply = Control::from_json(&reply_json.to_string()).unwrap();
            ch.send(&reply).await.expect("send result");
        });

        let desc = CapabilityDescriptor {
            id: "remote_math".into(),
            version: "1.0.0".into(),
            title: "Remote Math".into(),
            description: "Adds two numbers in a supervised child process.".into(),
            input_schema: json!({"type": "object"}),
            output_schema: Some(json!({"type": "object"})),
            io_mode: "unary".into(),
            input_chunk_schema: None,
            output_chunk_schema: None,
            annotations: None,
        };
        let legacy_rev = descriptor_revision(&desc).unwrap();

        let supervised = Arc::new(
            SupervisedCapabilityHost::connect(&startup, 5.0, vec![(desc, native_rev)])
                .await
                .expect("connect supervised host"),
        );

        let composite = CompositeCapabilityHost::new(vec![supervised]);
        assert_eq!(composite.descriptors().await.len(), 1);

        let mut payload = Map::new();
        payload.insert("a".into(), json!(19));
        payload.insert("b".into(), json!(23));
        let res = composite
            .handle_call(CapabilityCall {
                call_id: "call-math-1".into(),
                capability_id: "remote_math".into(),
                version: "1.0.0".into(),
                descriptor_revision: legacy_rev,
                caller_node: "caller".into(),
                target_node: "host".into(),
                timeout_seconds: 10.0,
                payload,
                caller_context: None,
            })
            .await;
        assert!(res.ok, "unexpected error: {:?}", res.error);
        assert_eq!(res.result.unwrap().get("sum"), Some(&json!(42)));

        plugin_task.await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
