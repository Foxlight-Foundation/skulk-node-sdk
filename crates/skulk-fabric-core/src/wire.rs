//! Byte-for-byte wire-compatible Skulk fabric telemetry and `PROVIDER_RPC` types.
//!
//! Every struct and serializer here mirrors Skulk's Python Pydantic models and
//! framing contracts so Rust capability/App Nodes interoperate directly with
//! full Skulk nodes over libp2p gossipsub (`telemetry`) and Zenoh mTLS
//! (`provider_rpc/<node_id>`).

use std::collections::{BTreeMap, HashMap};
use std::net::IpAddr;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use thiserror::Error;
use url::Url;

/// Namespaced `hardware_classes` token advertising unicast Zenoh `PROVIDER_RPC`.
pub const PROVIDER_RPC_ZENOH: &str = "host:provider_rpc_zenoh_v1";

/// Maximum serialized byte size of one capability call payload or result (1 MiB).
pub const MAX_CALL_PAYLOAD_BYTES: usize = 1_048_576;

/// Envelope overhead reserved above `MAX_CALL_PAYLOAD_BYTES` for `PROVIDER_RPC`.
pub const RPC_ENVELOPE_OVERHEAD_BYTES: usize = 65_536;

/// Maximum encoded byte length of one `PROVIDER_RPC` packet body.
pub const MAX_PROVIDER_RPC_BYTES: usize = MAX_CALL_PAYLOAD_BYTES + RPC_ENVELOPE_OVERHEAD_BYTES;

/// Soft serialized byte budget per paginated `describe` page (768 KiB).
pub const MAX_DESCRIBE_PAGE_BYTES: usize = 768 * 1024;

/// Hard ceiling on `describe` pagination round-trips per peer lookup.
pub const MAX_DESCRIBE_PAGES: usize = 64;

/// Default and ceiling deadlines for capability calls (seconds).
pub const DEFAULT_CALL_TIMEOUT_SECONDS: f64 = 30.0;
pub const MAX_CALL_TIMEOUT_SECONDS: f64 = 300.0;

const HEADER_LENGTH_BYTES: usize = 4;

/// Wire serialization/validation errors.
#[derive(Debug, Error)]
pub enum WireError {
    #[error("provider RPC packet is missing its 4-byte length header")]
    MissingHeader,
    #[error("provider RPC packet exceeds {MAX_PROVIDER_RPC_BYTES} bytes")]
    OversizedPacket,
    #[error("provider RPC packet length mismatch (truncated or trailing bytes)")]
    LengthMismatch,
    #[error("provider RPC JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid field: {0}")]
    InvalidField(String),
}

/// Deterministic canonical JSON matching Python's
/// `json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)`.
pub fn canonical_json_bytes(value: &Value) -> Result<Vec<u8>, WireError> {
    let mut out = String::new();
    write_canonical(value, &mut out)?;
    Ok(out.into_bytes())
}

fn write_canonical(value: &Value, out: &mut String) -> Result<(), WireError> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(n) => {
            if let Some(f) = n.as_f64()
                && !f.is_finite()
            {
                return Err(WireError::InvalidField("non-finite JSON number".into()));
            }
            out.push_str(&n.to_string());
        }
        Value::String(s) => write_ascii_json_string(s, out),
        Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_canonical(item, out)?;
            }
            out.push(']');
        }
        Value::Object(map) => {
            let sorted: BTreeMap<&String, &Value> = map.iter().collect();
            out.push('{');
            for (idx, (k, v)) in sorted.into_iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_ascii_json_string(k, out);
                out.push(':');
                write_canonical(v, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

fn write_ascii_json_string(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000C}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c if c.is_ascii() => out.push(c),
            c => {
                let mut buf = [0u16; 2];
                for unit in c.encode_utf16(&mut buf) {
                    out.push_str(&format!("\\u{:04x}", unit));
                }
            }
        }
    }
    out.push('"');
}

// ---------------------------------------------------------------------------
// Telemetry plane wire types (matches `src/skulk/shared/types/telemetry.py`)
// ---------------------------------------------------------------------------

/// `NodeResources` reading published on `telemetry` (untagged `CamelCaseModel` in Python).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NodeResources {
    #[serde(default)]
    pub backends: Vec<String>,
    #[serde(default)]
    pub on_demand_backends: Vec<String>,
    #[serde(default)]
    pub architecture: Option<String>,
    #[serde(default)]
    pub installable_engine_builds: HashMap<String, String>,
    #[serde(default)]
    pub engine_builds: HashMap<String, String>,
    #[serde(default)]
    pub native_image_families: HashMap<String, Vec<String>>,
    #[serde(default)]
    pub engine_memory_settings: HashMap<String, Value>,
    #[serde(default)]
    pub llama_server_settings: Option<Value>,
    #[serde(default)]
    pub hardware_classes: Vec<String>,
    pub participation: String,
    pub api_available: bool,
    pub data_transport: String,
    #[serde(default)]
    pub zenoh_connected_peers: Option<usize>,
    #[serde(default)]
    pub capability_conflicts: Vec<Value>,
}

impl NodeResources {
    /// Construct a `NodeResources` advertisement for a slim capability / App Node.
    pub fn capability_node(zenoh_connected_peers: Option<usize>) -> Self {
        Self {
            backends: Vec::new(),
            on_demand_backends: Vec::new(),
            architecture: Some(std::env::consts::ARCH.to_string()),
            installable_engine_builds: HashMap::new(),
            engine_builds: HashMap::new(),
            native_image_families: HashMap::new(),
            engine_memory_settings: HashMap::new(),
            llama_server_settings: None,
            hardware_classes: vec![PROVIDER_RPC_ZENOH.to_string()],
            participation: "capability".to_string(),
            api_available: false,
            data_transport: "zenoh".to_string(),
            zenoh_connected_peers,
            capability_conflicts: Vec::new(),
        }
    }
}

/// Tagged `NodeCapabilities` payload for light capability discovery on `telemetry`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NodeCapabilitiesPayload {
    pub capabilities: Vec<String>,
}

/// User-facing launchable web surface advertised by a Capability or App Node.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CapabilityNodeSurface {
    pub surface_id: String,
    pub title: String,
    pub kind: String,
    pub url: String,
    pub ready: bool,
}

impl CapabilityNodeSurface {
    /// Build a validated `"link"` surface from an explicit HTTP(S) endpoint.
    pub fn from_endpoint(
        surface_id: impl Into<String>,
        title: impl Into<String>,
        scheme: &str,
        host: &str,
        port: u16,
        path: &str,
    ) -> Result<Self, WireError> {
        let url = build_app_surface_url(scheme, host, port, path)?;
        Ok(Self {
            surface_id: surface_id.into(),
            title: title.into(),
            kind: "link".to_string(),
            url,
            ready: true,
        })
    }
}

/// Validate and normalize an App Node web surface URL (matches Python `build_app_surface_url`).
pub fn build_app_surface_url(
    scheme: &str,
    host: &str,
    port: u16,
    path: &str,
) -> Result<String, WireError> {
    if scheme != "http" && scheme != "https" {
        return Err(WireError::InvalidField(
            "app surface scheme must be 'http' or 'https'".into(),
        ));
    }
    if port == 0 {
        return Err(WireError::InvalidField(
            "app surface port must be in 1..65535".into(),
        ));
    }
    let stripped = host.trim();
    if stripped.is_empty()
        || stripped
            .chars()
            .any(|c| matches!(c, '@' | '/' | '?' | '#' | '\\') || c.is_whitespace())
    {
        return Err(WireError::InvalidField(
            "app surface host must be a bare host or IP address".into(),
        ));
    }
    let bare_ip = stripped.trim_start_matches('[').trim_end_matches(']');
    let formatted_host = match bare_ip.parse::<IpAddr>() {
        Ok(ip) => {
            if ip.is_unspecified() || ip.is_multicast() {
                return Err(WireError::InvalidField(
                    "app surface host must not be an unspecified or multicast IP".into(),
                ));
            }
            match ip {
                IpAddr::V4(v4) => v4.to_string(),
                IpAddr::V6(v6) => format!("[{v6}]"),
            }
        }
        Err(_) => {
            if stripped.chars().any(|c| matches!(c, ':' | '[' | ']')) {
                return Err(WireError::InvalidField(
                    "app surface hostname must not contain port or brackets".into(),
                ));
            }
            stripped.to_string()
        }
    };
    let trimmed_path = path.trim();
    let normalized_path = if trimmed_path.is_empty() {
        "/".to_string()
    } else if trimmed_path.starts_with('/') {
        trimmed_path.to_string()
    } else {
        format!("/{trimmed_path}")
    };
    let default_port = if scheme == "https" { 443 } else { 80 };
    let netloc = if port == default_port {
        formatted_host
    } else {
        format!("{formatted_host}:{port}")
    };
    let candidate = format!("{scheme}://{netloc}{normalized_path}");
    let parsed = Url::parse(&candidate)
        .map_err(|e| WireError::InvalidField(format!("invalid app surface URL: {e}")))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(WireError::InvalidField(
            "app surface URL must not contain credentials".into(),
        ));
    }
    Ok(candidate)
}

/// Top-level action displayed in the Skulk Dashboard capability-node flyout.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CapabilityNodeAction {
    pub action_id: String,
    pub title: String,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub surface_id: Option<String>,
}

/// Summary of one hosted App or Capability Node advertised on `telemetry`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CapabilityNodeSummary {
    pub plugin_id: String,
    pub node_id: String,
    pub bundle_id: String,
    pub version: String,
    pub title: Option<String>,
    pub status: String,
    pub owner_available: bool,
    #[serde(default)]
    pub surfaces: Vec<CapabilityNodeSurface>,
    #[serde(default)]
    pub actions: Vec<CapabilityNodeAction>,
    #[serde(default)]
    pub operations_active: u32,
}

/// Tagged `NodeCapabilityNodes` payload.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NodeCapabilityNodesPayload {
    pub nodes: Vec<CapabilityNodeSummary>,
}

/// Empty `NodeHeartbeat` body.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct NodeHeartbeatPayload {}

/// Envelope published on libp2p `telemetry` gossipsub topic.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeTelemetryEnvelope<T> {
    pub node_id: String,
    pub info: T,
}

/// Helper wrapper producing `{"NodeCapabilities": {...}}` matching Python `TaggedModel`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaggedNodeCapabilities {
    #[serde(rename = "NodeCapabilities")]
    pub inner: NodeCapabilitiesPayload,
}

/// Helper wrapper producing `{"NodeCapabilityNodes": {...}}` matching Python `TaggedModel`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaggedNodeCapabilityNodes {
    #[serde(rename = "NodeCapabilityNodes")]
    pub inner: NodeCapabilityNodesPayload,
}

/// Helper wrapper producing `{"NodeHeartbeat": {}}` matching Python `TaggedModel`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaggedNodeHeartbeat {
    #[serde(rename = "NodeHeartbeat")]
    pub inner: NodeHeartbeatPayload,
}

// ---------------------------------------------------------------------------
// Capability descriptors, call envelopes, and unicast `PROVIDER_RPC` packets
// ---------------------------------------------------------------------------

/// Capability descriptor published via `PROVIDER_RPC` `describe`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CapabilityDescriptor {
    pub id: String,
    pub version: String,
    pub title: String,
    pub description: String,
    pub input_schema: Value,
    pub output_schema: Option<Value>,
    #[serde(default = "default_io_mode")]
    pub io_mode: String,
    #[serde(default)]
    pub input_chunk_schema: Option<Value>,
    #[serde(default)]
    pub output_chunk_schema: Option<Value>,
    #[serde(default)]
    pub annotations: Option<Value>,
}

fn default_io_mode() -> String {
    "unary".to_string()
}

impl CapabilityDescriptor {
    /// Return the exact `<id>@<version>` qualified identifier.
    pub fn qualified_id(&self) -> String {
        format!("{}@{}", self.id, self.version)
    }
}

/// Compute the 16-hex SHA-256 revision digest matching Python `descriptor_revision()`.
pub fn descriptor_revision(descriptor: &CapabilityDescriptor) -> Result<String, WireError> {
    let val = serde_json::to_value(descriptor)?;
    let canonical = canonical_json_bytes(&val)?;
    let digest = Sha256::digest(&canonical);
    Ok(hex::encode(digest)[..16].to_string())
}

/// Compute the 16-hex bundle revision digest matching Python `descriptors_bundle_revision()`.
pub fn descriptors_bundle_revision(
    descriptors: &[CapabilityDescriptor],
) -> Result<String, WireError> {
    let mut pairs: Vec<(String, String)> = descriptors
        .iter()
        .map(|d| Ok((d.qualified_id(), descriptor_revision(d)?)))
        .collect::<Result<_, WireError>>()?;
    pairs.sort();
    let json_pairs: Value = Value::Array(
        pairs
            .into_iter()
            .map(|(q, r)| Value::Array(vec![Value::String(q), Value::String(r)]))
            .collect(),
    );
    let canonical = canonical_json_bytes(&json_pairs)?;
    let mut hasher = Sha256::new();
    hasher.update(b"skulk-provider-descriptors-v1\0");
    hasher.update(&canonical);
    let digest = hasher.finalize();
    Ok(hex::encode(digest)[..16].to_string())
}

/// Optional end-user/tenant context forwarded by an App Node on a capability call.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ScopedCallerContext {
    #[serde(default)]
    pub app_id: Option<String>,
    #[serde(default)]
    pub subject_id: Option<String>,
    #[serde(default)]
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
}

impl ScopedCallerContext {
    /// Validate that at least one identifier is set and all present fields are 1..=128 chars.
    pub fn validate(&self) -> Result<(), WireError> {
        let fields = [
            ("app_id", &self.app_id),
            ("subject_id", &self.subject_id),
            ("tenant_id", &self.tenant_id),
            ("session_id", &self.session_id),
        ];
        let mut any_set = false;
        for (name, val) in fields {
            if let Some(s) = val {
                if s.is_empty() || s.len() > 128 {
                    return Err(WireError::InvalidField(format!(
                        "caller_context.{name} must be 1..=128 chars"
                    )));
                }
                any_set = true;
            }
        }
        if !any_set {
            return Err(WireError::InvalidField(
                "caller_context must set at least one identifier".into(),
            ));
        }
        Ok(())
    }
}

/// Typed failure payload inside [`CapabilityResult`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CapabilityError {
    pub code: String,
    pub message: String,
}

/// Node-addressed capability invocation envelope matching `src/skulk/extensions/calls.py`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CapabilityCall {
    pub call_id: String,
    pub capability_id: String,
    pub version: String,
    pub descriptor_revision: String,
    pub caller_node: String,
    pub target_node: String,
    #[serde(default = "default_timeout_seconds")]
    pub timeout_seconds: f64,
    pub payload: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_context: Option<ScopedCallerContext>,
}

fn default_timeout_seconds() -> f64 {
    DEFAULT_CALL_TIMEOUT_SECONDS
}

/// Typed result envelope returned for every unary call, stream open, or stream cancel.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CapabilityResult {
    pub call_id: String,
    pub ok: bool,
    #[serde(default)]
    pub result: Option<Map<String, Value>>,
    #[serde(default)]
    pub error: Option<CapabilityError>,
}

impl CapabilityResult {
    /// Construct a successful `CapabilityResult`.
    pub fn ok(call_id: impl Into<String>, result: Map<String, Value>) -> Self {
        Self {
            call_id: call_id.into(),
            ok: true,
            result: Some(result),
            error: None,
        }
    }

    /// Construct a typed error `CapabilityResult`.
    pub fn err(
        call_id: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            call_id: call_id.into(),
            ok: false,
            result: None,
            error: Some(CapabilityError {
                code: code.into(),
                message: message.into(),
            }),
        }
    }
}

/// Stream cancellation request envelope matching `CapabilityStreamCancel`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CapabilityStreamCancel {
    pub call_id: String,
    pub caller_node: String,
    pub target_node: String,
    #[serde(default)]
    pub message: Option<String>,
}

/// Direction of a `PROVIDER_RPC` packet.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderRpcKind {
    Request,
    Response,
}

/// Capability control-plane verb carried over `PROVIDER_RPC`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderRpcVerb {
    Describe,
    Call,
    StreamOpen,
    StreamCancel,
}

/// One unicast `PROVIDER_RPC` packet routed over Zenoh (`provider_rpc/<target_node>`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ProviderRpcPacket {
    pub target_node: String,
    pub source_node: String,
    pub rpc_id: String,
    pub kind: ProviderRpcKind,
    pub verb: ProviderRpcVerb,
    pub payload: Map<String, Value>,
}

/// Encode a `ProviderRpcPacket` as 4-byte BE length + canonical UTF-8 JSON.
pub fn encode_provider_rpc_packet(packet: &ProviderRpcPacket) -> Result<Vec<u8>, WireError> {
    let val = serde_json::to_value(packet)?;
    let body = canonical_json_bytes(&val)?;
    if body.len() > MAX_PROVIDER_RPC_BYTES {
        return Err(WireError::OversizedPacket);
    }
    let len = u32::try_from(body.len()).map_err(|_| WireError::OversizedPacket)?;
    let mut wire = Vec::with_capacity(HEADER_LENGTH_BYTES + body.len());
    wire.extend_from_slice(&len.to_be_bytes());
    wire.extend_from_slice(&body);
    Ok(wire)
}

/// Decode and strictly validate one `PROVIDER_RPC` wire packet.
pub fn decode_provider_rpc_packet(wire: &[u8]) -> Result<ProviderRpcPacket, WireError> {
    if wire.len() < HEADER_LENGTH_BYTES {
        return Err(WireError::MissingHeader);
    }
    let declared_len = u32::from_be_bytes([wire[0], wire[1], wire[2], wire[3]]) as usize;
    if declared_len > MAX_PROVIDER_RPC_BYTES {
        return Err(WireError::OversizedPacket);
    }
    if HEADER_LENGTH_BYTES + declared_len != wire.len() {
        return Err(WireError::LengthMismatch);
    }
    let packet: ProviderRpcPacket = serde_json::from_slice(&wire[HEADER_LENGTH_BYTES..])?;
    if packet.target_node.is_empty() || packet.source_node.is_empty() || packet.rpc_id.is_empty() {
        return Err(WireError::InvalidField(
            "target_node, source_node, and rpc_id must be non-empty".into(),
        ));
    }
    Ok(packet)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn descriptor_revision_matches_python_golden_digest() {
        let desc = CapabilityDescriptor {
            id: "echo".into(),
            version: "1.0.0".into(),
            title: "Echo".into(),
            description: "Echo".into(),
            input_schema: json!({"type": "object"}),
            output_schema: Some(json!({"type": "object"})),
            io_mode: "unary".into(),
            input_chunk_schema: None,
            output_chunk_schema: None,
            annotations: None,
        };
        assert_eq!(descriptor_revision(&desc).unwrap(), "7ad84ba97b50deb9");
    }

    #[test]
    fn provider_rpc_wire_roundtrip_and_bounds() {
        let mut payload = Map::new();
        payload.insert("if_none_match".into(), Value::String("0123456789abcdef".into()));
        let pkt = ProviderRpcPacket {
            target_node: "provider-a".into(),
            source_node: "caller-a".into(),
            rpc_id: "rpc-1".into(),
            kind: ProviderRpcKind::Request,
            verb: ProviderRpcVerb::Describe,
            payload,
        };
        let encoded = encode_provider_rpc_packet(&pkt).unwrap();
        let decoded = decode_provider_rpc_packet(&encoded).unwrap();
        assert_eq!(decoded, pkt);

        assert!(matches!(
            decode_provider_rpc_packet(&encoded[..2]),
            Err(WireError::MissingHeader)
        ));
        assert!(matches!(
            decode_provider_rpc_packet(&encoded[..encoded.len() - 1]),
            Err(WireError::LengthMismatch)
        ));
    }

    #[test]
    fn app_surface_url_validation_matches_python() {
        assert_eq!(
            build_app_surface_url("http", "app.local", 3000, "studio").unwrap(),
            "http://app.local:3000/studio"
        );
        assert_eq!(
            build_app_surface_url("https", "::1", 8443, "/").unwrap(),
            "https://[::1]:8443/"
        );
        assert!(build_app_surface_url("javascript", "example.com", 80, "/").is_err());
        assert!(build_app_surface_url("http", "0.0.0.0", 3000, "/").is_err());
        assert!(build_app_surface_url("http", "example.com:9090", 80, "/").is_err());
    }
}
