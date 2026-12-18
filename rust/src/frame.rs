//! Logical protocol frames. Encoding belongs to transport adapters.
/// One logical protocol message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// Start an RPC operation.
    Request(RequestFrame),
    /// Complete an RPC operation.
    Reply(ReplyFrame),
    /// Carry incremental request data.
    Stream(StreamFrame),
    /// Request cancellation.
    Cancel(CancelTarget),
    /// Confirm cancellation processing.
    CancelAcknowledged(CancelTarget),
    /// End the session.
    Close(CloseFrame),
    /// Liveness request, optionally identified.
    Ping(Option<u16>),
    /// Liveness response mirroring Ping.
    Pong(Option<u16>),
}
/// Request frame fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestFrame {
    /// Request ID in sender's namespace.
    pub request_id: u16,
    /// Fire and forget flag.
    pub no_reply_or_streams: bool,
    /// Opaque application payload.
    pub payload: Vec<u8>,
}
/// Reply frame fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplyFrame {
    /// Matched request ID.
    pub request_id: u16,
    /// Application error flag.
    pub error: bool,
    /// Opaque application payload.
    pub payload: Vec<u8>,
}
/// Stream frame fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamFrame {
    /// Parent request ID.
    pub request_id: u16,
    /// Stream identifier under the request.
    pub stream_id: u16,
    /// First chunk flag.
    pub start: bool,
    /// Final chunk flag.
    pub end: bool,
    /// Opaque stream payload.
    pub payload: Vec<u8>,
}
/// A cancellation target, scoped to one peer's ID namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancelTarget {
    /// Request target.
    Request { request_id: u16 },
    /// Stream target.
    Stream { request_id: u16, stream_id: u16 },
    /// Session synchronization target.
    Session { cancel_id: u16 },
}
/// Terminal close metadata; code validation belongs to the binding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloseFrame {
    /// Binding-defined close code.
    pub code: u8,
    /// Error indicator.
    pub error: bool,
    /// Opaque payload.
    pub payload: Vec<u8>,
}
/// Application supplied stream chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamChunk {
    /// Stream identifier.
    pub stream_id: u16,
    /// First chunk.
    pub start: bool,
    /// Final chunk.
    pub end: bool,
    /// Opaque payload.
    pub payload: Vec<u8>,
}
