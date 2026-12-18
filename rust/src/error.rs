//! Public errors surfaced by the core.
use crate::{CloseFrame, TransportError};
use std::{error::Error as StdError, sync::Arc};
/// Transport operation that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportOperation {
    /// Initiation.
    Initiate,
    /// Sending.
    Send,
    /// Receiving.
    Receive,
    /// Closing.
    Close,
}
/// Peer lifecycle violation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolError {
    /// Explanation.
    pub reason: String,
}
impl std::fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ezenki protocol violation: {}", self.reason)
    }
}
impl StdError for ProtocolError {}
/// Core or transport failure.
#[derive(Debug, Clone)]
pub enum Error {
    /// Invalid local call.
    InvalidOperation(&'static str),
    /// Exhausted ID range.
    RequestIdsExhausted,
    /// Session cancel is awaiting acknowledgment.
    SessionCancelling,
    /// Operation cancelled.
    Cancelled,
    /// Application error Reply payload.
    Application(Vec<u8>),
    /// Peer protocol violation.
    Protocol(ProtocolError),
    /// Transport failure.
    Transport {
        operation: TransportOperation,
        source: Arc<TransportError>,
    },
    /// Terminal session state.
    Closed {
        frame: Option<CloseFrame>,
        cause: Option<Arc<Error>>,
    },
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidOperation(s) => write!(f, "invalid operation: {s}"),
            Self::RequestIdsExhausted => f.write_str("request ID space exhausted"),
            Self::SessionCancelling => f.write_str("session cancellation awaiting acknowledgment"),
            Self::Cancelled => f.write_str("operation cancelled"),
            Self::Application(_) => f.write_str("application error"),
            Self::Protocol(e) => e.fmt(f),
            Self::Transport { operation, .. } => write!(f, "transport {operation:?} failed"),
            Self::Closed { .. } => f.write_str("session closed"),
        }
    }
}
impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Protocol(e) => Some(e),
            Self::Transport { source, .. } => Some(source.as_ref()),
            Self::Closed { cause: Some(e), .. } => Some(e.as_ref()),
            _ => None,
        }
    }
}
