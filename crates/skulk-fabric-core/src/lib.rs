//! `skulk-fabric-core`: Lightweight Rust Skulk Capability & App Node runtime.

pub mod hooks;
pub mod node;
pub mod rpc;
pub mod wire;

pub use hooks::{
    AllowAllPolicy, DirectLanTransport, NodeHooks, PolicyDecision, PolicyInterceptor,
    PskTrustProvider, RelayTransport, TransportEndpoints, TrustMaterial, TrustProvider,
};
pub use node::{FabricNode, NodeConfig, PeerInfo};
pub use rpc::{CapabilityRpcBackend, EmptyCapabilityBackend, PendingRpcMap, RpcDispatcher};
pub use wire::{
    CapabilityCall, CapabilityDescriptor, CapabilityError, CapabilityNodeAction,
    CapabilityNodeSummary, CapabilityNodeSurface, CapabilityResult, CapabilityStreamCancel,
    NodeResources, PROVIDER_RPC_ZENOH, ProviderRpcKind, ProviderRpcPacket, ProviderRpcVerb,
    ScopedCallerContext, WireError, build_app_surface_url, descriptor_revision,
    descriptors_bundle_revision,
};
