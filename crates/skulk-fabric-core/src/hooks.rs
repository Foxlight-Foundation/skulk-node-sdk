//! Open-core extension hooks for trust, relay transport, and call policy.
//!
//! The MIT open-source node ships with PSK cluster authentication, direct
//! LAN/Tailscale connectivity, and allow-all call admission. Commercial or
//! enterprise extensions (managed PKI enrollment, cross-NAT WAN relays,
//! multi-tenant RBAC/quotas/metering) plug into these exact traits without
//! forking `skulk-fabric-core`.

use std::sync::Arc;

use async_trait::async_trait;

use crate::wire::{CapabilityCall, CapabilityError, ScopedCallerContext};

/// Resolved cluster trust configuration supplied before transport startup.
#[derive(Debug, Clone, Default)]
pub struct TrustMaterial {
    /// Optional cluster namespace token (`SKULK_LIBP2P_NAMESPACE`).
    pub namespace: Option<String>,
    /// Optional Zenoh key-expression namespace prefix.
    pub zenoh_namespace: Option<String>,
}

/// Provides cluster membership credentials and trust material for a node.
///
/// The open-source default ([`PskTrustProvider`]) matches Skulk's libp2p PSK +
/// HKDF-derived Zenoh mTLS authority. Enterprise implementations can override
/// this to fetch short-lived mTLS identities from a central enrollment CA.
#[async_trait]
pub trait TrustProvider: Send + Sync {
    /// Resolve trust material for the current node before joining the fabric.
    async fn resolve_trust(&self) -> Result<TrustMaterial, String>;
}

/// Default open-source trust provider using Skulk's cluster namespace / PSK.
#[derive(Debug, Clone, Default)]
pub struct PskTrustProvider {
    /// Optional cluster namespace (`SKULK_LIBP2P_NAMESPACE`).
    pub namespace: Option<String>,
    /// Optional Zenoh key-expression namespace prefix.
    pub zenoh_namespace: Option<String>,
}

#[async_trait]
impl TrustProvider for PskTrustProvider {
    async fn resolve_trust(&self) -> Result<TrustMaterial, String> {
        Ok(TrustMaterial {
            namespace: self.namespace.clone(),
            zenoh_namespace: self.zenoh_namespace.clone(),
        })
    }
}

/// Resolved connectivity endpoints for joining the fabric.
#[derive(Debug, Clone, Default)]
pub struct TransportEndpoints {
    /// Explicit libp2p bootstrap multiaddrs (e.g. LAN or Tailscale peers).
    pub libp2p_bootstrap_peers: Vec<String>,
    /// Optional Zenoh `tls/` listen endpoints.
    pub zenoh_listen_endpoints: Vec<String>,
    /// Explicit Zenoh `tls/` connect endpoints.
    pub zenoh_connect_endpoints: Vec<String>,
    /// Whether Zenoh UDP multicast scouting is enabled on the local LAN.
    pub multicast_scouting: bool,
}

/// Resolves peer connectivity (direct LAN/Tailscale or managed WAN relay).
#[async_trait]
pub trait RelayTransport: Send + Sync {
    /// Resolve bootstrap and Zenoh endpoints for the node.
    async fn resolve_endpoints(&self) -> Result<TransportEndpoints, String>;
}

/// Default open-source transport using direct LAN mDNS/multicast + optional static peers.
#[derive(Debug, Clone)]
pub struct DirectLanTransport {
    /// Explicit libp2p bootstrap multiaddrs.
    pub libp2p_bootstrap_peers: Vec<String>,
    /// Optional Zenoh `tls/` listen endpoints.
    pub zenoh_listen_endpoints: Vec<String>,
    /// Explicit Zenoh `tls/` connect endpoints.
    pub zenoh_connect_endpoints: Vec<String>,
    /// Enable local multicast scouting when `zenoh_connect_endpoints` is empty.
    pub multicast_scouting: bool,
}

impl Default for DirectLanTransport {
    fn default() -> Self {
        Self {
            libp2p_bootstrap_peers: Vec::new(),
            zenoh_listen_endpoints: Vec::new(),
            zenoh_connect_endpoints: Vec::new(),
            multicast_scouting: true,
        }
    }
}

#[async_trait]
impl RelayTransport for DirectLanTransport {
    async fn resolve_endpoints(&self) -> Result<TransportEndpoints, String> {
        Ok(TransportEndpoints {
            libp2p_bootstrap_peers: self.libp2p_bootstrap_peers.clone(),
            zenoh_listen_endpoints: self.zenoh_listen_endpoints.clone(),
            zenoh_connect_endpoints: self.zenoh_connect_endpoints.clone(),
            multicast_scouting: self.multicast_scouting
                && self.zenoh_connect_endpoints.is_empty(),
        })
    }
}

/// Policy decision returned by [`PolicyInterceptor`] before admitting a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyDecision {
    /// Admit the call.
    Allow,
    /// Reject the call with a typed [`CapabilityError`].
    Deny(CapabilityError),
}

/// Inspects inbound capability calls and multi-user [`ScopedCallerContext`].
///
/// The open-source default ([`AllowAllPolicy`]) admits every valid cluster call.
/// Enterprise implementations can enforce RBAC/ACLs, per-tenant quotas,
/// metering, and audit trails keyed on `(caller_node, caller_context)`.
#[async_trait]
pub trait PolicyInterceptor: Send + Sync {
    /// Authorize an inbound unary or streaming capability call before dispatch.
    async fn authorize_call(
        &self,
        source_node: &str,
        call: &CapabilityCall,
        caller_context: Option<&ScopedCallerContext>,
    ) -> PolicyDecision;
}

/// Default open-source policy that admits all cluster-authenticated calls.
#[derive(Debug, Default, Clone, Copy)]
pub struct AllowAllPolicy;

#[async_trait]
impl PolicyInterceptor for AllowAllPolicy {
    async fn authorize_call(
        &self,
        _source_node: &str,
        _call: &CapabilityCall,
        _caller_context: Option<&ScopedCallerContext>,
    ) -> PolicyDecision {
        PolicyDecision::Allow
    }
}

/// Convenience bundle of pluggable open-core hooks attached to a [`crate::FabricNode`].
#[derive(Clone)]
pub struct NodeHooks {
    pub trust: Arc<dyn TrustProvider>,
    pub transport: Arc<dyn RelayTransport>,
    pub policy: Arc<dyn PolicyInterceptor>,
}

impl Default for NodeHooks {
    fn default() -> Self {
        Self {
            trust: Arc::new(PskTrustProvider::default()),
            transport: Arc::new(DirectLanTransport::default()),
            policy: Arc::new(AllowAllPolicy),
        }
    }
}
