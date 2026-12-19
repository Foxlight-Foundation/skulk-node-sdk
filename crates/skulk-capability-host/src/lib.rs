//! `skulk-capability-host`: Unified capability hosting backed by `skulk-capability-kernel`.

pub mod host;

pub use host::{
    CapabilityHandler, HostError, InProcessCapabilityHost, StreamCapabilityHandler,
    StreamResponder,
};
