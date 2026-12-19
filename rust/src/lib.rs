#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]
//! Transport-independent Ezenki RPC protocol types and session core.
//!
//! A transport supplies complete logical [`Frame`] values; the core does not
//! define a wire encoding. For a complete in-memory transport and symmetric
//! request/reply example, see the `mock_peer` example shipped with the crate.
//!
//! ```
//! use ezenki_rpc::{Frame, RequestFrame};
//!
//! let request = Frame::Request(RequestFrame {
//!     request_id: 7,
//!     no_reply_or_streams: false,
//!     payload: b"hello".to_vec(),
//! });
//! assert!(matches!(request, Frame::Request(frame) if frame.request_id == 7));
//! ```
mod error;
mod frame;
mod transport;
pub use error::{Error, ProtocolError, TransportOperation};
pub use frame::{
    CancelTarget, CloseFrame, Frame, ReplyFrame, RequestFrame, StreamChunk, StreamFrame,
};
pub use transport::{Transport, TransportError, TransportFuture};
mod session;
pub use session::{IncomingRequest, IncomingRequests, OutgoingRequest, Session, SessionConfig};
#[cfg(feature = "tcp")]
pub mod tcp;
