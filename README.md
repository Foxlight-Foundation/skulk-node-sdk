# skulk-node-sdk

Ultra-lightweight Rust SDK and standalone daemon (`skulk-capnode`) for building **Skulk Capability Nodes** and **Skulk App Nodes**.

## What This Enables

- **Embeddable Fabric Node (`skulk-fabric-core`):** Join a Skulk cluster directly from any Rust, Node.js/TypeScript, or Python application over libp2p + mutual-TLS Zenoh (`NETWORK_VERSION = v0.0.3`) without bundling Python, MLX, or inference runtimes (~15–25 MB RSS).
- **Same-Host Coexistence:** Capability & App Nodes advertise `participation = "capability"` and `api_available = false`, serving discovery, unary calls, and streaming control over unicast Zenoh `PROVIDER_RPC` (`provider_rpc/<node_id>`) with zero inbound port `52415` conflicts.
- **First-Class App Nodes:** Client-server applications (Express, Next.js, FastAPI, Axum, etc.) can join the fabric as first-class non-inference nodes, advertise launchable `CapabilityNodeSurface` UIs to the Skulk Dashboard, serve custom capabilities, and forward per-user `ScopedCallerContext` safely.
- **Unified Capability Hosting (`skulk-capability-host`):** Schema-validated (`skulk-capability-kernel`), concurrency-bounded, deadline-enforced capability execution behind one `CapabilityHost` trait.
- **Open-Core Extension Hooks (`skulk_fabric_core::hooks`):** Clean trait boundaries (`TrustProvider`, `RelayTransport`, `PolicyInterceptor`) with open-source LAN/Tailscale + PSK defaults so enterprise trust/PKI, WAN relays, and policy/metering engines can plug in cleanly.

## Workspace Layout

- `crates/skulk-fabric-core`: libp2p + Zenoh mTLS fabric runtime, Skulk wire types, unicast `PROVIDER_RPC` server/client, and extension hooks.
- `crates/skulk-capability-host`: `CapabilityHost` trait and in-process schema-validated capability host backed by `skulk-capability-kernel`.
- `crates/skulk-capnode`: Standalone static daemon binary for hosting capabilities and sidecar/App Node development.

## License

MIT — see [LICENSE.md](LICENSE.md).
