mod codec;
#[cfg(test)]
mod codec_tests;

use crate::{Frame, Transport, TransportError, TransportFuture};
use std::{
    error::Error as _,
    io,
    sync::atomic::{AtomicBool, Ordering},
};
use tokio::{
    io::{split, AsyncRead, AsyncWrite, ReadHalf, WriteHalf},
    sync::{watch, Mutex},
};

trait AsyncStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncStream for T {}
type DynStream = Box<dyn AsyncStream>;
type Reader = ReadHalf<DynStream>;
type Writer = WriteHalf<DynStream>;

/// Transport over an established Tokio asynchronous bidirectional stream.
///
/// Constructing it consumes the stream. Connection setup, TLS handshakes, and
/// socket configuration remain the application's responsibility.
pub struct TcpTransport {
    reader: Mutex<Option<Reader>>,
    writer: Mutex<Option<Writer>>,
    terminal: watch::Sender<bool>,
    close_sent: AtomicBool,
}
impl TcpTransport {
    /// Adopt an established asynchronous stream.
    pub fn new<S>(stream: S) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (reader, writer) = split(Box::new(stream) as DynStream);
        let (terminal, _) = watch::channel(false);
        Self {
            reader: Mutex::new(Some(reader)),
            writer: Mutex::new(Some(writer)),
            terminal,
            close_sent: AtomicBool::new(false),
        }
    }
    fn terminate(&self) {
        self.terminal.send_replace(true);
        if let Ok(mut reader) = self.reader.try_lock() {
            reader.take();
        }
        if let Ok(mut writer) = self.writer.try_lock() {
            writer.take();
        }
    }
}
struct ActiveGuard<'a> {
    transport: &'a TcpTransport,
    armed: bool,
}
impl ActiveGuard<'_> {
    fn disarm(&mut self) {
        self.armed = false;
    }
}
impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.transport.terminate();
        }
    }
}
fn closed_error() -> TransportError {
    TransportError::new(io::Error::new(
        io::ErrorKind::BrokenPipe,
        "transport closed",
    ))
}
impl Transport for TcpTransport {
    fn initiate(&self) -> TransportFuture<'_, ()> {
        Box::pin(async move {
            if *self.terminal.borrow() {
                Err(closed_error())
            } else {
                Ok(())
            }
        })
    }
    fn send(&self, frame: Frame) -> TransportFuture<'_, ()> {
        Box::pin(async move {
            let bytes = codec::encode(&frame)?;
            let mut terminal = self.terminal.subscribe();
            if *terminal.borrow() || self.close_sent.load(Ordering::SeqCst) {
                return Err(closed_error());
            }
            let mut writer = tokio::select! {
                guard = self.writer.lock() => guard,
                _ = terminal.changed() => return Err(closed_error()),
            };
            if *terminal.borrow() || self.close_sent.load(Ordering::SeqCst) {
                return Err(closed_error());
            }
            let mut half = writer.take().ok_or_else(closed_error)?;
            drop(writer);
            let mut active = ActiveGuard {
                transport: self,
                armed: true,
            };
            let io_result = tokio::select! {
                result = async {
                    use tokio::io::AsyncWriteExt;
                    half.write_all(&bytes).await?;
                    half.flush().await
                } => result.map_err(TransportError::new),
                _ = terminal.changed() => Err(closed_error()),
            };
            if io_result.is_err() {
                drop(half);
                self.terminate();
                return io_result;
            }
            if matches!(frame, Frame::Close(_)) {
                self.close_sent.store(true, Ordering::SeqCst);
                drop(half);
                self.terminate();
                active.disarm();
                return Ok(());
            }
            let mut slot = tokio::select! {
                guard = self.writer.lock() => guard,
                _ = terminal.changed() => { drop(half); return Ok(()) },
            };
            if !*terminal.borrow() {
                *slot = Some(half);
            }
            active.disarm();
            Ok(())
        })
    }
    fn receive(&self) -> TransportFuture<'_, Frame> {
        Box::pin(async move {
            let mut terminal = self.terminal.subscribe();
            if *terminal.borrow() {
                return Err(closed_error());
            }
            let mut reader = tokio::select! {
                guard = self.reader.lock() => guard,
                _ = terminal.changed() => return Err(closed_error()),
            };
            let mut half = reader.take().ok_or_else(closed_error)?;
            drop(reader);
            let mut active = ActiveGuard {
                transport: self,
                armed: true,
            };
            let result = tokio::select! {
                frame = codec::decode(&mut half) => frame,
                _ = terminal.changed() => Err(closed_error()),
            };
            match result {
                Err(error) => {
                    // A peer can close as soon as it reads our final Close.
                    // The core publishes terminal state by calling close()
                    // after Send succeeds; wait for that transition so this
                    // EOF cannot win the race and erase Close metadata.
                    let clean_eof = error
                        .source()
                        .and_then(|source| source.downcast_ref::<io::Error>())
                        .is_some_and(|source| source.kind() == io::ErrorKind::UnexpectedEof);
                    if clean_eof && self.close_sent.load(Ordering::SeqCst) {
                        if !*terminal.borrow() {
                            let _ = terminal.changed().await;
                        }
                        drop(half);
                        active.disarm();
                        return Err(closed_error());
                    }
                    drop(half);
                    self.terminate();
                    Err(error)
                }
                Ok(frame) if matches!(frame, Frame::Close(_)) => {
                    drop(half);
                    self.terminate();
                    active.disarm();
                    Ok(frame)
                }
                Ok(frame) => {
                    let mut slot = tokio::select! {
                        guard = self.reader.lock() => guard,
                        _ = terminal.changed() => { drop(half); return Ok(frame) },
                    };
                    if !*terminal.borrow() {
                        *slot = Some(half);
                        active.disarm();
                        Ok(frame)
                    } else {
                        drop(half);
                        active.disarm();
                        Ok(frame)
                    }
                }
            }
        })
    }
    fn close(&self) -> Result<(), TransportError> {
        self.terminate();
        Ok(())
    }
}
#[cfg(test)]
mod io_tests;
