//! `skulk-fabric-core`: Lightweight Rust Skulk Capability & App Node runtime.

pub mod hooks;
pub mod inference;
pub mod node;
pub mod rpc;
pub mod stream;
pub mod wire;

pub use hooks::{
    AllowAllPolicy, DirectLanTransport, NodeHooks, PolicyDecision, PolicyInterceptor,
    PskTrustProvider, RelayTransport, TransportEndpoints, TrustMaterial, TrustProvider,
};
pub use inference::{ApiEndpointResolver, InferenceClient, LocalOpenAiProxy};
pub use node::{CapabilityStreamSession, FabricNode, NodeConfig, PeerInfo, StreamCancelFn};
pub use rpc::{CapabilityRpcBackend, EmptyCapabilityBackend, PendingRpcMap, RpcDispatcher};
pub use stream::{
    BlobMediaAttachment, CapabilityStreamFrame, CapabilityStreamInput, InlineMediaAttachment,
    MAX_INLINE_MEDIA_BYTES, MAX_PROVIDER_HEADER_BYTES, MediaAttachment, ProviderStreamHub,
    ProviderStreamPacket, StreamDirection, StreamFrameKind, StreamPublishFn,
    decode_provider_stream_packet, encode_provider_stream_packet,
};
pub use wire::{
    CapabilityCall, CapabilityDescriptor, CapabilityError, CapabilityNodeAction,
    CapabilityNodeSummary, CapabilityNodeSurface, CapabilityResult, CapabilityStreamCancel,
    NodeResources, PROVIDER_RPC_ZENOH, ProviderRpcKind, ProviderRpcPacket, ProviderRpcVerb,
    ScopedCallerContext, WireError, build_app_surface_url, descriptor_revision,
    descriptors_bundle_revision,
};
