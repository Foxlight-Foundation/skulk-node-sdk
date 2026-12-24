//! Thin Python PyO3 binding exposing `skulk-fabric-core` + `skulk-capability-host`
//! to Python App Servers & Agents (FastAPI, Starlette, Django, standalone asyncio)
//! without pulling in MLX, PyTorch, or the full Skulk inference runtime.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use pyo3_async_runtimes::TaskLocals;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use skulk_capability_host::{
    CapabilityHandler, InProcessCapabilityHost, StreamCapabilityHandler, StreamResponder,
};
use skulk_fabric_core::{
    BlobMediaAttachment, CapabilityCall, CapabilityDescriptor, CapabilityNodeAction,
    CapabilityNodeSummary, CapabilityNodeSurface, CapabilityStreamFrame, CapabilityStreamInput,
    DirectLanTransport, FabricNode, InlineMediaAttachment, LocalOpenAiProxy, MediaAttachment,
    NodeConfig, NodeHooks, PskTrustProvider, ScopedCallerContext, StreamCancelFn,
    descriptor_revision as core_descriptor_revision,
};
use tokio::sync::{Mutex, mpsc};

fn runtime_err(msg: impl ToString) -> PyErr {
    PyRuntimeError::new_err(msg.to_string())
}

fn value_err(msg: impl ToString) -> PyErr {
    PyValueError::new_err(msg.to_string())
}

#[derive(Debug, Default, Deserialize)]
struct AppSurfaceOptions {
    app_id: String,
    title: Option<String>,
    scheme: Option<String>,
    host: String,
    port: u16,
    path: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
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
struct CallRequest {
    target_node: String,
    capability_id: String,
    version: String,
    descriptor_revision: String,
    payload: Map<String, Value>,
    timeout_seconds: Option<f64>,
    caller_context: Option<ScopedCallerContext>,
}

#[derive(Debug, Deserialize)]
struct InlineMediaMeta {
    #[serde(alias = "mediaType")]
    media_type: String,
    codec: Option<String>,
    #[serde(alias = "sampleRate")]
    sample_rate: Option<u32>,
    channels: Option<u16>,
    #[serde(alias = "timestampSeconds")]
    timestamp_seconds: Option<f64>,
    #[serde(alias = "durationSeconds")]
    duration_seconds: Option<f64>,
}

fn encode_frame_parts(
    frame: CapabilityStreamFrame,
) -> Result<(String, Option<Vec<u8>>), String> {
    let (media_meta, media_data) = match frame.media {
        Some(MediaAttachment::Inline(inline)) => {
            let meta = json!({
                "kind": "inline",
                "media_type": inline.media_type,
                "codec": inline.codec,
                "sample_rate": inline.sample_rate,
                "channels": inline.channels,
                "timestamp_seconds": inline.timestamp_seconds,
                "duration_seconds": inline.duration_seconds,
            });
            (Some(meta), Some(inline.data))
        }
        Some(MediaAttachment::Blob(blob)) => {
            let meta = serde_json::to_value(blob).map_err(|e| e.to_string())?;
            (Some(meta), None)
        }
        None => (None, None),
    };
    let meta = json!({
        "call_id": frame.call_id,
        "direction": frame.direction,
        "sequence": frame.sequence,
        "kind": frame.kind,
        "synthetic": frame.synthetic,
        "payload": frame.payload,
        "media_meta": media_meta,
        "error": frame.error,
    });
    let meta_json = serde_json::to_string(&meta).map_err(|e| e.to_string())?;
    Ok((meta_json, media_data))
}

type DecodedChunk = (Option<Map<String, Value>>, Option<MediaAttachment>);

fn decode_chunk_parts(
    payload_json: Option<String>,
    media_meta_json: Option<String>,
    media_data: Option<Vec<u8>>,
) -> Result<DecodedChunk, String> {
    let payload = match payload_json {
        Some(raw) if !raw.trim().is_empty() => {
            let val: Value =
                serde_json::from_str(&raw).map_err(|e| format!("invalid chunk payload JSON: {e}"))?;
            match val {
                Value::Null => None,
                Value::Object(map) => Some(map),
                _ => return Err("stream chunk payload must be a JSON object".into()),
            }
        }
        _ => None,
    };

    let media = match (media_meta_json, media_data) {
        (Some(meta_raw), Some(bytes)) if !meta_raw.trim().is_empty() => {
            let meta: InlineMediaMeta = serde_json::from_str(&meta_raw)
                .map_err(|e| format!("invalid inline media metadata: {e}"))?;
            Some(MediaAttachment::Inline(InlineMediaAttachment {
                media_type: meta.media_type,
                data: bytes,
                codec: meta.codec,
                sample_rate: meta.sample_rate,
                channels: meta.channels,
                timestamp_seconds: meta.timestamp_seconds,
                duration_seconds: meta.duration_seconds,
            }))
        }
        (Some(meta_raw), None) if !meta_raw.trim().is_empty() => {
            let blob: BlobMediaAttachment = serde_json::from_str(&meta_raw)
                .map_err(|e| format!("invalid blob media metadata: {e}"))?;
            Some(MediaAttachment::Blob(blob))
        }
        (None, Some(_)) => {
            return Err("media_data requires media_meta_json (with media_type)".into());
        }
        _ => None,
    };

    Ok((payload, media))
}

/// Active caller-side streaming session returned by `NativeSkulkNode.open_stream`.
#[pyclass(frozen, module = "_skulk_node_sdk")]
struct NativeStreamSession {
    open_result_json: String,
    frames: Arc<Mutex<mpsc::Receiver<CapabilityStreamFrame>>>,
    input: Option<Arc<CapabilityStreamInput>>,
    cancel_fn: Option<StreamCancelFn>,
}

#[pymethods]
impl NativeStreamSession {
    #[getter]
    fn open_result_json(&self) -> String {
        self.open_result_json.clone()
    }

    #[getter]
    fn has_input(&self) -> bool {
        self.input.is_some()
    }

    fn next_frame<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let frames = Arc::clone(&self.frames);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut rx = frames.lock().await;
            match rx.recv().await {
                Some(frame) => {
                    let (meta_json, media_data) = encode_frame_parts(frame).map_err(runtime_err)?;
                    let py_bytes = media_data
                        .map(|bytes| Python::attach(|py| PyBytes::new(py, &bytes).unbind()));
                    Ok(Some((meta_json, py_bytes)))
                }
                None => Ok(None),
            }
        })
    }

    #[pyo3(signature = (payload_json=None, media_meta_json=None, media_data=None))]
    fn send_chunk<'py>(
        &self,
        py: Python<'py>,
        payload_json: Option<String>,
        media_meta_json: Option<String>,
        media_data: Option<Bound<'py, PyBytes>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let Some(input) = self.input.as_ref().map(Arc::clone) else {
            return Err(runtime_err("this stream does not accept caller input"));
        };
        let bytes = media_data.map(|b| b.as_bytes().to_vec());
        let (payload, media) =
            decode_chunk_parts(payload_json, media_meta_json, bytes).map_err(value_err)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            input.send_chunk(payload, media).await.map_err(runtime_err)
        })
    }

    fn complete<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let input = self.input.as_ref().map(Arc::clone);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            if let Some(sink) = input {
                sink.complete().await.map_err(runtime_err)?;
            }
            Ok(())
        })
    }

    fn cancel<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let cancel_fn = self.cancel_fn.as_ref().map(Arc::clone);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            if let Some(f) = cancel_fn {
                (f)().await.map_err(runtime_err)?;
            }
            Ok(())
        })
    }
}

/// Provider-side streaming context passed to Python handlers registered via `register_stream_capability`.
#[pyclass(frozen, module = "_skulk_node_sdk")]
struct NativeStreamContext {
    call_json: String,
    responder: Arc<StreamResponder>,
    input: Arc<Mutex<Option<mpsc::Receiver<CapabilityStreamFrame>>>>,
}

#[pymethods]
impl NativeStreamContext {
    #[getter]
    fn call_json(&self) -> String {
        self.call_json.clone()
    }

    #[getter]
    fn is_cancelled(&self) -> bool {
        self.responder.is_cancelled()
    }

    fn next_input<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let input = Arc::clone(&self.input);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut guard = input.lock().await;
            let Some(rx) = guard.as_mut() else {
                return Ok(None);
            };
            match rx.recv().await {
                Some(frame) => {
                    let (meta_json, media_data) = encode_frame_parts(frame).map_err(runtime_err)?;
                    let py_bytes = media_data
                        .map(|bytes| Python::attach(|py| PyBytes::new(py, &bytes).unbind()));
                    Ok(Some((meta_json, py_bytes)))
                }
                None => Ok(None),
            }
        })
    }

    #[pyo3(signature = (payload_json=None, media_meta_json=None, media_data=None))]
    fn send_chunk<'py>(
        &self,
        py: Python<'py>,
        payload_json: Option<String>,
        media_meta_json: Option<String>,
        media_data: Option<Bound<'py, PyBytes>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let responder = Arc::clone(&self.responder);
        let bytes = media_data.map(|b| b.as_bytes().to_vec());
        let (payload, media) =
            decode_chunk_parts(payload_json, media_meta_json, bytes).map_err(value_err)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            responder
                .send_chunk(payload, media)
                .await
                .map_err(runtime_err)
        })
    }
}

struct PyCallbackHandler {
    callable: Py<PyAny>,
    locals: TaskLocals,
}

#[async_trait]
impl CapabilityHandler for PyCallbackHandler {
    async fn handle(&self, call: CapabilityCall) -> Result<Map<String, Value>, String> {
        let call_json =
            serde_json::to_string(&call).map_err(|e| format!("failed to encode call: {e}"))?;
        let future = Python::attach(|py| -> PyResult<_> {
            let coro = self.callable.bind(py).call1((call_json,))?;
            pyo3_async_runtimes::into_future_with_locals(&self.locals, coro)
        })
        .map_err(|e| format!("Python handler invoke failed: {e}"))?;

        let py_result = future
            .await
            .map_err(|e| format!("Python handler raised: {e}"))?;
        let reply_json = Python::attach(|py| py_result.extract::<String>(py))
            .map_err(|e| format!("Python handler must return JSON string: {e}"))?;
        let val: Value = serde_json::from_str(&reply_json)
            .map_err(|e| format!("Python handler returned invalid JSON: {e}"))?;
        match val {
            Value::Object(map) => Ok(map),
            _ => Err("Python capability handler must return a JSON object".into()),
        }
    }
}

struct PyStreamHandler {
    callable: Py<PyAny>,
    locals: TaskLocals,
}

#[async_trait]
impl StreamCapabilityHandler for PyStreamHandler {
    async fn handle_stream(
        &self,
        call: CapabilityCall,
        responder: Arc<StreamResponder>,
        input: Option<mpsc::Receiver<CapabilityStreamFrame>>,
    ) -> Result<Option<Map<String, Value>>, String> {
        let call_json =
            serde_json::to_string(&call).map_err(|e| format!("failed to encode call: {e}"))?;
        let ctx = NativeStreamContext {
            call_json,
            responder,
            input: Arc::new(Mutex::new(input)),
        };
        let future = Python::attach(|py| -> PyResult<_> {
            let py_ctx = Py::new(py, ctx)?;
            let coro = self.callable.bind(py).call1((py_ctx,))?;
            pyo3_async_runtimes::into_future_with_locals(&self.locals, coro)
        })
        .map_err(|e| format!("Python stream handler invoke failed: {e}"))?;

        let py_result = future
            .await
            .map_err(|e| format!("Python stream handler raised: {e}"))?;
        let reply_opt = Python::attach(|py| py_result.extract::<Option<String>>(py))
            .map_err(|e| format!("Python stream handler must return JSON string or None: {e}"))?;
        match reply_opt {
            None => Ok(None),
            Some(ref s) if s.trim().is_empty() => Ok(None),
            Some(raw) => {
                let val: Value = serde_json::from_str(&raw)
                    .map_err(|e| format!("Python stream handler returned invalid JSON: {e}"))?;
                match val {
                    Value::Null => Ok(None),
                    Value::Object(map) => Ok(Some(map)),
                    _ => Err("Python stream handler must return a JSON object or None".into()),
                }
            }
        }
    }
}

/// Embedded Rust Skulk Capability & App Node exposed to Python via PyO3.
#[pyclass(frozen, module = "_skulk_node_sdk")]
struct NativeSkulkNode {
    node_id: String,
    node: Arc<Mutex<Option<FabricNode>>>,
    host: Arc<InProcessCapabilityHost>,
    proxy: Arc<Mutex<Option<LocalOpenAiProxy>>>,
    openai_base_url: Option<String>,
}

#[pymethods]
impl NativeSkulkNode {
    /// Start an embedded Skulk Capability / App Node and join the fabric.
    #[staticmethod]
    #[pyo3(signature = (options_json=None))]
    fn start<'py>(py: Python<'py>, options_json: Option<String>) -> PyResult<Bound<'py, PyAny>> {
        let opts: StartOptions = match options_json {
            Some(ref raw) if !raw.trim().is_empty() => serde_json::from_str(raw).map_err(value_err)?,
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
            .map_err(value_err)?;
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

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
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
            .await
            .map_err(runtime_err)?;

            host_for_node
                .attach_stream_transport(node.provider_data_publisher(), node.stream_hub())
                .await;

            let (proxy, openai_base_url) = if opts.openai_proxy {
                let p = node
                    .start_local_openai_proxy(opts.openai_proxy_port.unwrap_or(0))
                    .await
                    .map_err(runtime_err)?;
                let url = p.base_url();
                (Some(p), Some(url))
            } else {
                (None, None)
            };

            let node_id = node.node_id().to_string();
            Ok(NativeSkulkNode {
                node_id,
                node: Arc::new(Mutex::new(Some(node))),
                host,
                proxy: Arc::new(Mutex::new(proxy)),
                openai_base_url,
            })
        })
    }

    #[getter]
    fn node_id(&self) -> String {
        self.node_id.clone()
    }

    #[getter]
    fn local_openai_base_url(&self) -> Option<String> {
        self.openai_base_url.clone()
    }

    fn zenoh_listen_addresses<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let node = Arc::clone(&self.node);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let guard = node.lock().await;
            let Some(n) = guard.as_ref() else {
                return Ok(Vec::<String>::new());
            };
            Ok(n.zenoh_listen_addresses().await)
        })
    }

    fn zenoh_peer_count<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let node = Arc::clone(&self.node);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let guard = node.lock().await;
            let Some(n) = guard.as_ref() else {
                return Ok(0usize);
            };
            Ok(n.zenoh_peer_count().await)
        })
    }

    fn peers_json<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let node = Arc::clone(&self.node);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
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
                        "node_id": p.node_id,
                        "supports_provider_rpc": p.supports_provider_rpc(),
                        "api_base_url": p.api_base_url(),
                        "capabilities": p.capabilities,
                    })
                })
                .collect();
            serde_json::to_string(&peers).map_err(runtime_err)
        })
    }

    /// Register an async Python handler (`async def fn(call_json: str) -> str`).
    fn register_capability<'py>(
        &self,
        py: Python<'py>,
        descriptor_json: String,
        handler: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let desc: CapabilityDescriptor = serde_json::from_str(&descriptor_json).map_err(value_err)?;
        let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
        let host = Arc::clone(&self.host);
        let wrapped = Arc::new(PyCallbackHandler {
            callable: handler,
            locals,
        });
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            host.register(desc, wrapped).await.map_err(runtime_err)
        })
    }

    /// Register an async Python streaming handler (`async def fn(ctx: NativeStreamContext) -> str | None`).
    fn register_stream_capability<'py>(
        &self,
        py: Python<'py>,
        descriptor_json: String,
        handler: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let desc: CapabilityDescriptor = serde_json::from_str(&descriptor_json).map_err(value_err)?;
        let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
        let host = Arc::clone(&self.host);
        let wrapped = Arc::new(PyStreamHandler {
            callable: handler,
            locals,
        });
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            host.register_stream(desc, wrapped).await.map_err(runtime_err)
        })
    }

    /// Open a streaming capability (`server_streaming`, `client_streaming`, or `bidirectional`)
    /// over unicast Zenoh `PROVIDER_RPC` + `PROVIDER_DATA`.
    fn open_stream<'py>(
        &self,
        py: Python<'py>,
        req_json: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let req: CallRequest = serde_json::from_str(&req_json).map_err(value_err)?;
        let node = Arc::clone(&self.node);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let guard = node.lock().await;
            let n = guard.as_ref().ok_or_else(|| runtime_err("node is shut down"))?;
            let timeout = Duration::from_secs_f64(req.timeout_seconds.unwrap_or(60.0));
            let session = n
                .stream_capability(
                    &req.target_node,
                    &req.capability_id,
                    &req.version,
                    &req.descriptor_revision,
                    req.payload,
                    timeout,
                    req.caller_context,
                )
                .await;
            let (open_result, frames, input, cancel_fn) = session.into_parts();
            let open_result_json = serde_json::to_string(&open_result).map_err(runtime_err)?;
            Ok(NativeStreamSession {
                open_result_json,
                frames: Arc::new(Mutex::new(frames)),
                input: input.map(Arc::new),
                cancel_fn,
            })
        })
    }

    fn describe_peer_json<'py>(
        &self,
        py: Python<'py>,
        target_node: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let node = Arc::clone(&self.node);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let guard = node.lock().await;
            let n = guard.as_ref().ok_or_else(|| runtime_err("node is shut down"))?;
            let descs = n.describe_peer(&target_node).await.map_err(runtime_err)?;
            serde_json::to_string(&descs).map_err(runtime_err)
        })
    }

    fn call_capability_json<'py>(
        &self,
        py: Python<'py>,
        req_json: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let req: CallRequest = serde_json::from_str(&req_json).map_err(value_err)?;
        let node = Arc::clone(&self.node);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let guard = node.lock().await;
            let n = guard.as_ref().ok_or_else(|| runtime_err("node is shut down"))?;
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
            serde_json::to_string(&res).map_err(runtime_err)
        })
    }

    fn list_models_json<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let node = Arc::clone(&self.node);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let client = {
                let guard = node.lock().await;
                let n = guard.as_ref().ok_or_else(|| runtime_err("node is shut down"))?;
                n.inference()
            };
            let val = client.list_models().await.map_err(runtime_err)?;
            serde_json::to_string(&val).map_err(runtime_err)
        })
    }

    fn chat_completions_json<'py>(
        &self,
        py: Python<'py>,
        body_json: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let body: Value = serde_json::from_str(&body_json).map_err(value_err)?;
        let node = Arc::clone(&self.node);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let client = {
                let guard = node.lock().await;
                let n = guard.as_ref().ok_or_else(|| runtime_err("node is shut down"))?;
                n.inference()
            };
            let val = client.chat_completions(&body).await.map_err(runtime_err)?;
            serde_json::to_string(&val).map_err(runtime_err)
        })
    }

    fn embeddings_json<'py>(
        &self,
        py: Python<'py>,
        body_json: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let body: Value = serde_json::from_str(&body_json).map_err(value_err)?;
        let node = Arc::clone(&self.node);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let client = {
                let guard = node.lock().await;
                let n = guard.as_ref().ok_or_else(|| runtime_err("node is shut down"))?;
                n.inference()
            };
            let val = client.embeddings(&body).await.map_err(runtime_err)?;
            serde_json::to_string(&val).map_err(runtime_err)
        })
    }

    fn shutdown<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let node = Arc::clone(&self.node);
        let host = Arc::clone(&self.host);
        let proxy = Arc::clone(&self.proxy);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            if let Some(p) = proxy.lock().await.take() {
                p.shutdown();
            }
            if let Some(n) = node.lock().await.take() {
                n.shutdown().await;
            }
            host.clear().await;
            Ok(())
        })
    }
}

#[pyfunction]
fn descriptor_revision_json(descriptor_json: String) -> PyResult<String> {
    let desc: CapabilityDescriptor = serde_json::from_str(&descriptor_json).map_err(value_err)?;
    core_descriptor_revision(&desc).map_err(value_err)
}

#[pymodule]
fn _skulk_node_sdk(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder
        .worker_threads(2)
        .enable_all()
        .thread_name("skulk-node-sdk-py");
    pyo3_async_runtimes::tokio::init(builder);
    module.add_function(wrap_pyfunction!(descriptor_revision_json, module)?)?;
    module.add_class::<NativeSkulkNode>()?;
    module.add_class::<NativeStreamSession>()?;
    module.add_class::<NativeStreamContext>()?;
    Ok(())
}
