//! `skulk-capability-host`: Unified capability hosting backed by `skulk-capability-kernel`.

pub mod host;
pub mod supervised;

pub use host::{
    CapabilityHandler, HostError, InProcessCapabilityHost, StreamCapabilityHandler,
    StreamResponder,
};
pub use supervised::CompositeCapabilityHost;
#[cfg(unix)]
pub use supervised::SupervisedCapabilityHost;
