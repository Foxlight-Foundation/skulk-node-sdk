//! Byte-for-byte wire-compatible `PROVIDER_DATA` streaming frames and demux hub.
//!
//! Mirrors `src/skulk/routing/provider_streams.py` and `src/skulk/extensions/streams.py`:
//! 4-byte big-endian header length + canonical UTF-8 JSON envelope
//! `{"frame":{...},"owner_node":"..."}` + optional trailing raw inline media bytes
//! (up to 1 MiB).

use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::{Mutex, mpsc};

use crate::wire::{
    CapabilityError, MAX_CALL_PAYLOAD_BYTES, WireError, canonical_json_bytes,
};

const HEADER_LENGTH_BYTES: usize = 4;
const PROVIDER_HEADER_OVERHEAD_BYTES: usize = 65_536;

/// Maximum encoded byte length of one `PROVIDER_DATA` JSON header.
pub const MAX_PROVIDER_HEADER_BYTES: usize = MAX_CALL_PAYLOAD_BYTES + PROVIDER_HEADER_OVERHEAD_BYTES;

/// Maximum inline binary media attachment size per frame (1 MiB).
pub const MAX_INLINE_MEDIA_BYTES: usize = 1_048_576;

/// Direction of one `PROVIDER_DATA` frame.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum StreamDirection {
    ProviderToCaller,
    CallerToProvider,
}

/// Lifecycle kind of one `PROVIDER_DATA` frame.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StreamFrameKind {
    Started,
    Chunk,
    Completed,
    Failed,
    Cancelled,
}

impl StreamFrameKind {
    /// Whether this frame terminates its stream direction.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}

/// Inline binary media carried outside JSON at the tail of a `PROVIDER_DATA` packet.
#[derive(Debug, Clone, PartialEq)]
pub struct InlineMediaAttachment {
    pub media_type: String,
    pub data: Vec<u8>,
    pub codec: Option<String>,
    pub sample_rate: Option<u32>,
    pub channels: Option<u16>,
    pub timestamp_seconds: Option<f64>,
    pub duration_seconds: Option<f64>,
}

/// Reference to a staged immutable media blob.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BlobMediaAttachment {
    pub kind: String,
    pub blob_id: String,
    pub byte_size: u64,
    pub sha256: String,
    pub media_type: String,
}

/// Optional media attachment on a [`CapabilityStreamFrame`].
#[derive(Debug, Clone, PartialEq)]
pub enum MediaAttachment {
    Inline(InlineMediaAttachment),
    Blob(BlobMediaAttachment),
}

/// One typed streaming frame on `PROVIDER_DATA`.
#[derive(Debug, Clone, PartialEq)]
pub struct CapabilityStreamFrame {
    pub call_id: String,
    pub direction: StreamDirection,
    pub sequence: u64,
    pub kind: StreamFrameKind,
    pub synthetic: bool,
    pub payload: Option<Map<String, Value>>,
    pub media: Option<MediaAttachment>,
    pub error: Option<CapabilityError>,
}

impl CapabilityStreamFrame {
    /// Convenience constructor for a `started` frame (`sequence = 0`).
    pub fn started(call_id: impl Into<String>, direction: StreamDirection) -> Self {
        Self {
            call_id: call_id.into(),
            direction,
            sequence: 0,
            kind: StreamFrameKind::Started,
            synthetic: false,
            payload: None,
            media: None,
            error: None,
        }
    }

    /// Convenience constructor for a `chunk` frame.
    pub fn chunk(
        call_id: impl Into<String>,
        direction: StreamDirection,
        sequence: u64,
        payload: Option<Map<String, Value>>,
        media: Option<MediaAttachment>,
    ) -> Self {
        Self {
            call_id: call_id.into(),
            direction,
            sequence,
            kind: StreamFrameKind::Chunk,
            synthetic: false,
            payload,
            media,
            error: None,
        }
    }

    /// Convenience constructor for a `completed` terminal frame.
    pub fn completed(
        call_id: impl Into<String>,
        direction: StreamDirection,
        sequence: u64,
        payload: Option<Map<String, Value>>,
    ) -> Self {
        Self {
            call_id: call_id.into(),
            direction,
            sequence,
            kind: StreamFrameKind::Completed,
            synthetic: false,
            payload,
            media: None,
            error: None,
        }
    }

    /// Convenience constructor for a `failed` terminal frame.
    pub fn failed(
        call_id: impl Into<String>,
        direction: StreamDirection,
        sequence: u64,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            call_id: call_id.into(),
            direction,
            sequence,
            kind: StreamFrameKind::Failed,
            synthetic: false,
            payload: None,
            media: None,
            error: Some(CapabilityError {
                code: code.into(),
                message: message.into(),
            }),
        }
    }

    /// Convenience constructor for a `cancelled` terminal frame.
    pub fn cancelled(
        call_id: impl Into<String>,
        direction: StreamDirection,
        sequence: u64,
        message: Option<String>,
    ) -> Self {
        let mut payload = Map::new();
        if let Some(msg) = message {
            payload.insert("message".into(), Value::String(msg));
        }
        Self {
            call_id: call_id.into(),
            direction,
            sequence,
            kind: StreamFrameKind::Cancelled,
            synthetic: false,
            payload: if payload.is_empty() {
                None
            } else {
                Some(payload)
            },
            media: None,
            error: None,
        }
    }
}

/// Node-addressed `PROVIDER_DATA` packet matching `ProviderStreamPacket`.
#[derive(Debug, Clone, PartialEq)]
pub struct ProviderStreamPacket {
    pub owner_node: String,
    pub frame: CapabilityStreamFrame,
}

#[derive(Debug, Serialize, Deserialize)]
struct InlineMediaHeader {
    kind: String,
    media_type: String,
    codec: Option<String>,
    sample_rate: Option<u32>,
    channels: Option<u16>,
    timestamp_seconds: Option<f64>,
    duration_seconds: Option<f64>,
}

#[derive(Debug, Serialize, Deserialize)]
struct FrameHeader {
    call_id: String,
    direction: StreamDirection,
    sequence: u64,
    kind: StreamFrameKind,
    synthetic: bool,
    payload: Option<Map<String, Value>>,
    media: Option<Value>,
    error: Option<CapabilityError>,
}

#[derive(Debug, Serialize, Deserialize)]
struct PacketEnvelope {
    owner_node: String,
    frame: FrameHeader,
}

/// Encode a `ProviderStreamPacket` into Skulk's binary-preserving `PROVIDER_DATA` wire format.
pub fn encode_provider_stream_packet(packet: &ProviderStreamPacket) -> Result<Vec<u8>, WireError> {
    if packet.owner_node.is_empty() || packet.frame.call_id.is_empty() {
        return Err(WireError::InvalidField(
            "owner_node and call_id must be non-empty".into(),
        ));
    }

    let (media_val, inline_bytes): (Option<Value>, Option<&[u8]>) = match &packet.frame.media {
        None => (None, None),
        Some(MediaAttachment::Inline(inline)) => {
            if inline.data.len() > MAX_INLINE_MEDIA_BYTES {
                return Err(WireError::InvalidField(format!(
                    "inline media exceeds {MAX_INLINE_MEDIA_BYTES} bytes"
                )));
            }
            let header = InlineMediaHeader {
                kind: "inline".to_string(),
                media_type: inline.media_type.clone(),
                codec: inline.codec.clone(),
                sample_rate: inline.sample_rate,
                channels: inline.channels,
                timestamp_seconds: inline.timestamp_seconds,
                duration_seconds: inline.duration_seconds,
            };
            (Some(serde_json::to_value(header)?), Some(inline.data.as_slice()))
        }
        Some(MediaAttachment::Blob(blob)) => (Some(serde_json::to_value(blob)?), None),
    };

    let envelope = PacketEnvelope {
        owner_node: packet.owner_node.clone(),
        frame: FrameHeader {
            call_id: packet.frame.call_id.clone(),
            direction: packet.frame.direction,
            sequence: packet.frame.sequence,
            kind: packet.frame.kind,
            synthetic: packet.frame.synthetic,
            payload: packet.frame.payload.clone(),
            media: media_val,
            error: packet.frame.error.clone(),
        },
    };
    let header_bytes = canonical_json_bytes(&serde_json::to_value(envelope)?)?;
    if header_bytes.len() > MAX_PROVIDER_HEADER_BYTES {
        return Err(WireError::OversizedPacket);
    }
    let header_len = u32::try_from(header_bytes.len()).map_err(|_| WireError::OversizedPacket)?;
    let media_len = inline_bytes.map_or(0, <[u8]>::len);
    let mut wire = Vec::with_capacity(HEADER_LENGTH_BYTES + header_bytes.len() + media_len);
    wire.extend_from_slice(&header_len.to_be_bytes());
    wire.extend_from_slice(&header_bytes);
    if let Some(raw) = inline_bytes {
        wire.extend_from_slice(raw);
    }
    Ok(wire)
}

/// Decode and strictly validate one `PROVIDER_DATA` wire packet.
pub fn decode_provider_stream_packet(wire: &[u8]) -> Result<ProviderStreamPacket, WireError> {
    if wire.len() < HEADER_LENGTH_BYTES {
        return Err(WireError::MissingHeader);
    }
    let header_len = u32::from_be_bytes([wire[0], wire[1], wire[2], wire[3]]) as usize;
    if header_len > MAX_PROVIDER_HEADER_BYTES {
        return Err(WireError::OversizedPacket);
    }
    let header_end = HEADER_LENGTH_BYTES + header_len;
    if header_end > wire.len() {
        return Err(WireError::LengthMismatch);
    }
    let envelope: PacketEnvelope = serde_json::from_slice(&wire[HEADER_LENGTH_BYTES..header_end])?;
    if envelope.owner_node.is_empty() || envelope.frame.call_id.is_empty() {
        return Err(WireError::InvalidField(
            "owner_node and call_id must be non-empty".into(),
        ));
    }

    let trailing = &wire[header_end..];
    let media = match envelope.frame.media {
        None => {
            if !trailing.is_empty() {
                return Err(WireError::InvalidField(
                    "raw bytes require an inline provider media header".into(),
                ));
            }
            None
        }
        Some(val) => {
            let kind = val.get("kind").and_then(Value::as_str);
            if kind == Some("inline") {
                if trailing.len() > MAX_INLINE_MEDIA_BYTES {
                    return Err(WireError::InvalidField(format!(
                        "inline media exceeds {MAX_INLINE_MEDIA_BYTES} bytes"
                    )));
                }
                let hdr: InlineMediaHeader = serde_json::from_value(val)?;
                Some(MediaAttachment::Inline(InlineMediaAttachment {
                    media_type: hdr.media_type,
                    data: trailing.to_vec(),
                    codec: hdr.codec,
                    sample_rate: hdr.sample_rate,
                    channels: hdr.channels,
                    timestamp_seconds: hdr.timestamp_seconds,
                    duration_seconds: hdr.duration_seconds,
                }))
            } else {
                if !trailing.is_empty() {
                    return Err(WireError::InvalidField(
                        "raw bytes require an inline provider media header".into(),
                    ));
                }
                let blob: BlobMediaAttachment = serde_json::from_value(val)?;
                Some(MediaAttachment::Blob(blob))
            }
        }
    };

    Ok(ProviderStreamPacket {
        owner_node: envelope.owner_node,
        frame: CapabilityStreamFrame {
            call_id: envelope.frame.call_id,
            direction: envelope.frame.direction,
            sequence: envelope.frame.sequence,
            kind: envelope.frame.kind,
            synthetic: envelope.frame.synthetic,
            payload: envelope.frame.payload,
            media,
            error: envelope.frame.error,
        },
    })
}

/// Demultiplexes inbound `PROVIDER_DATA` packets into per-call bounded queues.
#[derive(Default)]
pub struct ProviderStreamHub {
    channels: Mutex<HashMap<(String, StreamDirection), mpsc::Sender<CapabilityStreamFrame>>>,
}

impl ProviderStreamHub {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a bounded receive queue for one `(call_id, direction)` stream.
    pub async fn register(
        &self,
        call_id: String,
        direction: StreamDirection,
        capacity: usize,
    ) -> mpsc::Receiver<CapabilityStreamFrame> {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        self.channels.lock().await.insert((call_id, direction), tx);
        rx
    }

    /// Unregister a stream queue (dropping its sender closes the receiver cleanly).
    pub async fn unregister(&self, call_id: &str, direction: StreamDirection) {
        self.channels
            .lock()
            .await
            .remove(&(call_id.to_string(), direction));
    }

    /// Deliver one inbound `PROVIDER_DATA` frame without blocking the Zenoh receive loop.
    pub async fn deliver(&self, frame: CapabilityStreamFrame) {
        let key = (frame.call_id.clone(), frame.direction);
        let is_terminal = frame.kind.is_terminal();
        let sender = {
            let mut guard = self.channels.lock().await;
            if is_terminal {
                guard.remove(&key)
            } else {
                guard.get(&key).cloned()
            }
        };
        if let Some(tx) = sender {
            // Bounded non-blocking delivery; if the consumer queue is full or
            // closed, remove the channel so a slow consumer never stalls Zenoh.
            if tx.try_send(frame).is_err() && !is_terminal {
                self.channels.lock().await.remove(&key);
            }
        }
    }
}

/// Callback used by [`CapabilityStreamSession`] to send a `PROVIDER_DATA` frame or cancel.
pub type StreamPublishFn =
    Arc<dyn Fn(ProviderStreamPacket) -> futures::future::BoxFuture<'static, Result<(), String>> + Send + Sync>;

/// Caller-side handle for sending input frames on `client_streaming` / `bidirectional` streams.
pub struct CapabilityStreamInput {
    call_id: String,
    target_node: String,
    publish: StreamPublishFn,
    sequence: Mutex<u64>,
    started: Mutex<bool>,
    closed: Mutex<bool>,
}

impl CapabilityStreamInput {
    pub(crate) fn new(call_id: String, target_node: String, publish: StreamPublishFn) -> Self {
        Self {
            call_id,
            target_node,
            publish,
            sequence: Mutex::new(0),
            started: Mutex::new(false),
            closed: Mutex::new(false),
        }
    }

    async fn ensure_started(&self) -> Result<(), String> {
        let mut started = self.started.lock().await;
        if !*started {
            let pkt = ProviderStreamPacket {
                owner_node: self.target_node.clone(),
                frame: CapabilityStreamFrame::started(
                    self.call_id.clone(),
                    StreamDirection::CallerToProvider,
                ),
            };
            (self.publish)(pkt).await?;
            *started = true;
            *self.sequence.lock().await = 1;
        }
        Ok(())
    }

    /// Send one caller-to-provider chunk (structured metadata and/or raw binary media).
    pub async fn send_chunk(
        &self,
        payload: Option<Map<String, Value>>,
        media: Option<MediaAttachment>,
    ) -> Result<(), String> {
        if *self.closed.lock().await {
            return Err("stream input is already closed".into());
        }
        self.ensure_started().await?;
        let mut seq = self.sequence.lock().await;
        let current = *seq;
        *seq += 1;
        drop(seq);
        let pkt = ProviderStreamPacket {
            owner_node: self.target_node.clone(),
            frame: CapabilityStreamFrame::chunk(
                self.call_id.clone(),
                StreamDirection::CallerToProvider,
                current,
                payload,
                media,
            ),
        };
        (self.publish)(pkt).await
    }

    /// Half-close caller input (`completed` frame) without terminating provider output.
    pub async fn complete(&self) -> Result<(), String> {
        let mut closed = self.closed.lock().await;
        if *closed {
            return Ok(());
        }
        *closed = true;
        drop(closed);
        self.ensure_started().await?;
        let mut seq = self.sequence.lock().await;
        let current = *seq;
        *seq += 1;
        drop(seq);
        let pkt = ProviderStreamPacket {
            owner_node: self.target_node.clone(),
            frame: CapabilityStreamFrame::completed(
                self.call_id.clone(),
                StreamDirection::CallerToProvider,
                current,
                None,
            ),
        };
        (self.publish)(pkt).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn provider_stream_wire_roundtrip_with_inline_binary_media() {
        let mut payload = Map::new();
        payload.insert("chunk_index".into(), json!(1));
        let pkt = ProviderStreamPacket {
            owner_node: "caller-node".into(),
            frame: CapabilityStreamFrame::chunk(
                "call-42",
                StreamDirection::ProviderToCaller,
                1,
                Some(payload),
                Some(MediaAttachment::Inline(InlineMediaAttachment {
                    media_type: "audio/pcm".into(),
                    data: vec![0, 1, 2, 3, 254, 255],
                    codec: Some("pcm_s16le".into()),
                    sample_rate: Some(24_000),
                    channels: Some(1),
                    timestamp_seconds: Some(0.0),
                    duration_seconds: Some(0.02),
                })),
            ),
        };
        let wire = encode_provider_stream_packet(&pkt).unwrap();
        let restored = decode_provider_stream_packet(&wire).unwrap();
        assert_eq!(restored, pkt);

        // Trailing bytes without inline media header must be rejected.
        let text_pkt = ProviderStreamPacket {
            owner_node: "caller-node".into(),
            frame: CapabilityStreamFrame::started("call-42", StreamDirection::ProviderToCaller),
        };
        let mut bad_wire = encode_provider_stream_packet(&text_pkt).unwrap();
        bad_wire.extend_from_slice(b"junk");
        assert!(decode_provider_stream_packet(&bad_wire).is_err());
    }
}
