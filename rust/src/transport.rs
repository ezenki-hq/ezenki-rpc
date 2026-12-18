//! Object safe transport contract.
use crate::Frame;
use std::{error::Error as StdError, future::Future, pin::Pin};
/// Boxed asynchronous transport operation.
pub type TransportFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, TransportError>> + Send + 'a>>;
/// Error returned by a transport adapter.
#[derive(Debug)]
pub struct TransportError(Box<dyn StdError + Send + Sync>);
impl TransportError {
    /// Preserve an adapter error as the source.
    pub fn new<E: StdError + Send + Sync + 'static>(source: E) -> Self {
        Self(Box::new(source))
    }
}
impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl StdError for TransportError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(self.0.as_ref())
    }
}
/// Exchanges ordered logical frames in both directions.
pub trait Transport: Send + Sync + 'static {
    /// Establish or adopt the underlying connection. No protocol handshake is implied.
    fn initiate(&self) -> TransportFuture<'_, ()>;
    /// Send one complete logical frame.
    fn send(&self, frame: Frame) -> TransportFuture<'_, ()>;
    /// Receive one complete logical frame.
    fn receive(&self) -> TransportFuture<'_, Frame>;
    /// Idempotently close and unblock pending I/O.
    fn close(&self) -> Result<(), TransportError>;
}
