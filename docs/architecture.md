# Architecture & Wire Protocol

This document explains how `skulk-node-sdk` connects to a Skulk cluster, enforces capability contracts, and separates open-source defaults from pluggable enterprise extensions.

---

## 1. Crate & Binding Stack

```text
  bindings/node (N-API)     bindings/python (PyO3)     crates/skulk-capnode (CLI)
             \                        |                         /
              \                       |                        /
               ▼                      ▼                       ▼
              ┌────────────────────────────────────────────────┐
              │            crates/skulk-capability-host        │
              │  • InProcessCapabilityHost (unary + streaming) │
              │  • SupervisedCapabilityHost (skulk.transport/1)│
              │  • CompositeCapabilityHost                     │
              │  • skulk-capability-kernel (Draft 2020-12)     │
              └───────────────────────┬────────────────────────┘
                                      │ CapabilityRpcBackend
                                      ▼
              ┌────────────────────────────────────────────────┐
              │             crates/skulk-fabric-core           │
              │  • libp2p Swarm (discovery + TELEMETRY topic)  │
              │  • Mutual-TLS Zenoh (PROVIDER_RPC + DATA)      │
              │  • InferenceClient + LocalOpenAiProxy          │
              │  • Open-core hooks (Trust, Relay, Policy)      │
              └────────────────────────────────────────────────┘
```

- `skulk-fabric-core` has **zero** dependency on Python, MLX, PyTorch, or HTTP server frameworks (except optional Axum for `LocalOpenAiProxy` and `--dev-sidecar`).
- All core crates enforce `unsafe_code = "forbid"` (only `bindings/node` relaxes to `deny` for `napi-derive` macro expansions).

---

## 2. Wire Parity with Skulk Core (`2.6+`)

A node started by `skulk-node-sdk` is a first-class non-inference peer on the Skulk fabric (`NETWORK_VERSION = "v0.0.3"`):

1. **Cluster Telemetry (`TELEMETRY` gossipsub topic):**
   - Publishes `NodeResources` with:
     - `participation = "capability"`
     - `api_available = false` (never claims port `52415`; coexists cleanly on the same machine as full Skulk)
     - `hardware_classes = ["host:provider_rpc_zenoh_v1"]`
   - Publishes `NodeCapabilities` listing all hosted capability IDs (in-process + supervised).
   - Publishes `NodeCapabilityNodes` containing any declared `CapabilityNodeSummary` / `CapabilityNodeSurface` entries so the Skulk Dashboard renders a launchable app tile.
   - Publishes `NodeHeartbeat` on the configured telemetry interval (default 5s).
   - **Observer-only election:** `participation="capability"` nodes never participate in master election and never receive or store cluster inference state.

2. **Unicast `PROVIDER_RPC` (Mutual-TLS Zenoh):**
   - Each node subscribes to `provider_rpc/<node_id>` (or `<zenoh_namespace>/provider_rpc/<node_id>`).
   - Wire framing is a **4-byte big-endian length prefix** followed by canonical UTF-8 JSON (`max 2 MiB` envelope, `1 MiB` payload limit).
   - Supports three request kinds:
     - `describe` — paginated descriptor discovery (`MAX_DESCRIBE_PAGE_BYTES = 768 KiB`) with `if_none_match` ETag/bundle revision caching (`not_modified` short-circuit).
     - `call` — unary capability invocation returning a `CapabilityResult`.
     - `stream_open` / `stream_cancel` — streaming control plane (`server_streaming`, `client_streaming`, `bidirectional`).

3. **Unicast `PROVIDER_DATA` (Mutual-TLS Zenoh):**
   - Carries streaming frames (`started`, `chunk`, `completed`, `failed`, `cancelled`, `input_complete`) with optional inline raw binary media attachments (up to `1 MiB` per frame, e.g. PCM16 audio, video frames, or binary blobs) without base64 overhead.
   - Media bytes travel directly peer-to-peer over Zenoh and never enter Skulk's event log or cluster `State`.

---

## 3. Contract & Schema Guard Matrix

Every capability registered on `InProcessCapabilityHost` is compiled eagerly via `skulk-capability-kernel` (JSON Schema Draft 2020-12) and assigned a deterministic 16-hex `descriptor_revision` (byte-identical to Skulk Python's canonical SHA-256 digest).

Before any user handler executes, the host enforces:

| Check | Error Code | Behavior |
| --- | --- | --- |
| Unknown capability ID | `not_found` | Rejected immediately |
| Known ID, wrong semantic version | `version_mismatch` | Rejected immediately |
| Stale or mismatched `descriptor_revision` | `revision_mismatch` | Prevents silent schema drift |
| Payload fails compiled `input_schema` | `invalid_payload` | Rejected before handler runs |
| Concurrency semaphore exhausted | `overloaded` | Bounded backpressure (default 32) |
| Handler exceeds `timeout_seconds` | `timeout` | Cancelled at deadline |
| Policy hook denies invocation | `policy_denied` | Rejected before handler runs |
| Output fails `output_schema` (if set) | `invalid_output` | Prevents malformed replies |

---

## 4. Per-User Context (`ScopedCallerContext`)

When a multi-user App Server calls a capability on behalf of an end user, it can attach an optional `ScopedCallerContext`:

```json
{
  "app_id": "notes.app",
  "subject_id": "user-42",
  "tenant_id": "acme-corp",
  "session_id": "sess-9a8b"
}
```

- Forwarded end-to-end inside `CapabilityCall.caller_context`.
- Validated for bounded length and control characters on the wire.
- Never grants cluster admin privileges; downstream capabilities use it to scope data access, rate limits, or audit logs to the specific caller.

---

## 5. Open-Core Extension Hooks (`skulk_fabric_core::hooks`)

`skulk-node-sdk` is MIT-licensed and ships with open-source LAN/Tailscale defaults while exposing three clean trait boundaries in `skulk_fabric_core::hooks`:

| Trait | Open-Source Default | What External / Commercial Crates Can Plug In |
| --- | --- | --- |
| `TrustProvider` | `PskTrustProvider` (namespace-derived mTLS certs matching Skulk) | Enterprise PKI, short-lived SPIFFE/mTLS certificates, hardware-backed identities |
| `RelayTransport` | `DirectLanTransport` (mDNS + explicit bootstrap / Zenoh endpoints) | Encrypted WAN relay / NAT traversal across sites |
| `PolicyInterceptor` | `AllowAllPolicy` | RBAC, per-tenant quotas, metering, and structured audit sinks |

Pass custom implementations via `NodeConfig { hooks: NodeHooks { trust, transport, policy }, .. }`.
