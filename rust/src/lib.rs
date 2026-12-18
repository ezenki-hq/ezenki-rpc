#![forbid(unsafe_code)]
//! Transport independent Ezenki RPC protocol types and session core.
mod error;
mod frame;
mod transport;
pub use error::{Error, ProtocolError, TransportOperation};
pub use frame::{
    CancelTarget, CloseFrame, Frame, ReplyFrame, RequestFrame, StreamChunk, StreamFrame,
};
pub use transport::{Transport, TransportError, TransportFuture};
