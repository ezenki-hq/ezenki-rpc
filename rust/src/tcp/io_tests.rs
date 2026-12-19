use super::TcpTransport;
use crate::{Frame, RequestFrame, Transport};
use std::time::Duration;
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

struct Capped<S> {
    inner: S,
    cap: usize,
}

struct Buffered<S> {
    inner: S,
    pending: Vec<u8>,
}

struct NonSync<S> {
    inner: S,
    marker: std::cell::Cell<u8>,
}
struct DropProbe<S> {
    inner: S,
    drops: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}
impl<S> Drop for DropProbe<S> {
    fn drop(&mut self) {
        self.drops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
impl<S: AsyncRead + Unpin> AsyncRead for DropProbe<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}
impl<S: AsyncWrite + Unpin> AsyncWrite for DropProbe<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
impl<S: AsyncRead + Unpin> AsyncRead for NonSync<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}
impl<S: AsyncWrite + Unpin> AsyncWrite for NonSync<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let _ = self.marker.get();
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
struct FlushFails<S>(S);
impl<S: AsyncRead + Unpin> AsyncRead for FlushFails<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}
impl<S: AsyncWrite + Unpin> AsyncWrite for FlushFails<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }
    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Err(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "flush failed",
        )))
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}
impl<S: AsyncRead + Unpin> AsyncRead for Buffered<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}
impl<S: AsyncWrite + Unpin> AsyncWrite for Buffered<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.pending.extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let this = self.as_mut().get_mut();
        while !this.pending.is_empty() {
            let (inner, pending) = (&mut this.inner, &mut this.pending);
            match Pin::new(inner).poll_write(cx, pending) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::WriteZero,
                        "buffered stream made no progress",
                    )))
                }
                Poll::Ready(Ok(n)) => {
                    pending.drain(..n);
                }
                other => return other.map(|result| result.map(|_| ())),
            }
        }
        Pin::new(&mut this.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.as_mut().poll_flush(cx) {
            Poll::Ready(Ok(())) => Pin::new(&mut self.get_mut().inner).poll_shutdown(cx),
            other => other,
        }
    }
}
impl<S: AsyncRead + Unpin> AsyncRead for Capped<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let n = buf.remaining().min(self.cap);
        if n == 0 {
            return Poll::Ready(Ok(()));
        }
        let dst = buf.initialize_unfilled_to(n);
        let mut limited = ReadBuf::new(dst);
        match Pin::new(&mut self.inner).poll_read(cx, &mut limited) {
            Poll::Ready(Ok(())) => {
                let n = limited.filled().len();
                buf.advance(n);
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}
impl<S: AsyncWrite + Unpin> AsyncWrite for Capped<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let n = buf.len().min(self.cap);
        Pin::new(&mut self.inner).poll_write(cx, &buf[..n])
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[tokio::test]
async fn one_byte_reads_and_writes_reassemble_frames() {
    let (a, mut peer) = duplex(64);
    let tr = TcpTransport::new(Capped { inner: a, cap: 1 });
    let frame = Frame::Request(RequestFrame {
        request_id: 41,
        no_reply_or_streams: false,
        payload: vec![0x70, 0x10, 0x80, 1, 2, 3],
    });
    tr.send(frame.clone()).await.unwrap();
    let mut wire = vec![0; 11];
    peer.read_exact(&mut wire).await.unwrap();
    assert_eq!(wire[0], 0x10);
    assert_eq!(&wire[5..], &[0x70, 0x10, 0x80, 1, 2, 3]);
    peer.write_all(&wire).await.unwrap();
    assert_eq!(tr.receive().await.unwrap(), frame);
}
#[tokio::test]
async fn send_flushes_buffered_async_output() {
    let (a, mut peer) = duplex(16);
    let tr = TcpTransport::new(Buffered {
        inner: a,
        pending: Vec::new(),
    });
    tr.send(Frame::Ping(Some(7))).await.unwrap();
    let mut bytes = [0; 3];
    tokio::time::timeout(Duration::from_secs(1), peer.read_exact(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bytes, [0x71, 0, 7]);
}
#[tokio::test]
async fn flush_failure_preserves_io_source_and_terminates() {
    let (a, _peer) = duplex(16);
    let tr = TcpTransport::new(FlushFails(a));
    let error = tr.send(Frame::Ping(None)).await.unwrap_err();
    let source = std::error::Error::source(&error)
        .unwrap()
        .downcast_ref::<std::io::Error>()
        .unwrap();
    assert_eq!(source.kind(), std::io::ErrorKind::BrokenPipe);
    assert!(tr.send(Frame::Ping(None)).await.is_err());
}
#[tokio::test]
async fn works_with_send_but_not_sync_stream() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TcpTransport>();
    let (a, mut peer) = duplex(16);
    let stream = NonSync {
        inner: a,
        marker: std::cell::Cell::new(0),
    };
    let tr = TcpTransport::new(stream);
    tr.send(Frame::Ping(None)).await.unwrap();
    let mut h = [0];
    peer.read_exact(&mut h).await.unwrap();
    assert_eq!(h, [0x70]);
}

#[tokio::test]
async fn blocked_write_keeps_receive_progress_independent() {
    let (a, mut peer) = duplex(1);
    let tr = std::sync::Arc::new(TcpTransport::new(a));
    let writer = tr.clone();
    let mut send = tokio::spawn(async move {
        writer
            .send(Frame::Request(RequestFrame {
                request_id: 2,
                no_reply_or_streams: false,
                payload: vec![5; 100],
            }))
            .await
    });
    let mut first = [0];
    peer.read_exact(&mut first).await.unwrap();
    assert_eq!(first[0], 0x10);
    let wire = super::codec::encode(&Frame::Ping(Some(17))).unwrap();
    let remote = tokio::spawn(async move {
        peer.write_all(&wire).await.unwrap();
        peer
    });
    assert_eq!(tr.receive().await.unwrap(), Frame::Ping(Some(17)));
    assert!(tokio::time::timeout(Duration::from_millis(5), &mut send)
        .await
        .is_err());
    let mut peer = remote.await.unwrap();
    let mut rest = vec![0; 104];
    peer.read_exact(&mut rest).await.unwrap();
    send.await.unwrap().unwrap();
}

#[tokio::test]
async fn concurrent_receivers_take_whole_frames() {
    let (a, mut peer) = duplex(32);
    let tr = std::sync::Arc::new(TcpTransport::new(a));
    let a = tr.clone();
    let b = tr.clone();
    let first = tokio::spawn(async move { a.receive().await });
    let second = tokio::spawn(async move { b.receive().await });
    let wire = [
        super::codec::encode(&Frame::Ping(Some(3))).unwrap(),
        super::codec::encode(&Frame::Pong(Some(9))).unwrap(),
    ]
    .concat();
    peer.write_all(&wire).await.unwrap();
    let x = first.await.unwrap().unwrap();
    let y = second.await.unwrap().unwrap();
    assert_ne!(x, y);
    assert!(matches!(
        (x, y),
        (Frame::Ping(Some(3)), Frame::Pong(Some(9))) | (Frame::Pong(Some(9)), Frame::Ping(Some(3)))
    ));
}
use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt};
#[tokio::test]
async fn duplex_send_receive_roundtrip() {
    let (a, b) = duplex(128);
    let tr = TcpTransport::new(a);
    let peer = tokio::spawn(async move {
        let mut b = b;
        let mut bytes = [0; 7];
        b.read_exact(&mut bytes).await.unwrap();
        b.write_all(&bytes).await.unwrap();
    });
    let f = Frame::Request(RequestFrame {
        request_id: 42,
        no_reply_or_streams: false,
        payload: vec![1, 2],
    });
    tr.send(f.clone()).await.unwrap();
    assert_eq!(tr.receive().await.unwrap(), f);
    peer.await.unwrap();
}
#[tokio::test]
async fn dropping_active_receive_closes_transport() {
    let (a, mut b) = duplex(32);
    let tr = TcpTransport::new(a);
    let task = tokio::spawn(async move { tr.receive().await });
    tokio::task::yield_now().await;
    task.abort();
    let _ = task.await;
    let mut byte = [0];
    tokio::time::timeout(Duration::from_secs(1), b.read(&mut byte))
        .await
        .unwrap()
        .unwrap();
}
#[tokio::test]
async fn close_unblocks_receive() {
    let (a, _b) = duplex(32);
    let tr = std::sync::Arc::new(TcpTransport::new(a));
    let read = tr.clone();
    let task = tokio::spawn(async move { read.receive().await });
    tokio::task::yield_now().await;
    tr.close().unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .is_err());
}
#[tokio::test]
async fn close_releases_idle_stream_while_transport_is_retained() {
    let (stream, _peer) = duplex(16);
    let drops = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let transport = TcpTransport::new(DropProbe {
        inner: stream,
        drops: drops.clone(),
    });
    transport.close().unwrap();
    assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 1);
}
#[tokio::test]
async fn close_unblocks_active_write() {
    let (a, mut peer) = duplex(1);
    let tr = std::sync::Arc::new(TcpTransport::new(a));
    let send = tr.clone();
    let task = tokio::spawn(async move {
        send.send(Frame::Request(RequestFrame {
            request_id: 1,
            no_reply_or_streams: false,
            payload: vec![3; 100],
        }))
        .await
    });
    let mut first = [0];
    peer.read_exact(&mut first).await.unwrap();
    tr.close().unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .is_err());
}
#[tokio::test]
async fn close_frame_is_flushed_and_final() {
    let (a, mut peer) = duplex(32);
    let tr = std::sync::Arc::new(TcpTransport::new(a));
    let reader = tr.clone();
    let receive = tokio::spawn(async move { reader.receive().await });
    tr.send(Frame::Close(crate::CloseFrame {
        code: 0,
        error: false,
        payload: vec![],
    }))
    .await
    .unwrap();
    let mut bytes = [0; 4];
    peer.read_exact(&mut bytes).await.unwrap();
    assert_eq!(bytes, [0x60, 0, 0, 0]);
    assert!(receive.await.unwrap().is_err());
    assert!(tr.send(Frame::Ping(None)).await.is_err());
    tr.close().unwrap();
    let mut extra = [0];
    assert_eq!(peer.read(&mut extra).await.unwrap(), 0);
}
#[tokio::test]
async fn remote_close_interrupts_blocked_writer() {
    let (a, mut peer) = duplex(1);
    let tr = std::sync::Arc::new(TcpTransport::new(a));
    let writer = tr.clone();
    let send = tokio::spawn(async move {
        writer
            .send(Frame::Request(RequestFrame {
                request_id: 1,
                no_reply_or_streams: false,
                payload: vec![8; 128],
            }))
            .await
    });
    let mut first = [0];
    peer.read_exact(&mut first).await.unwrap();
    let close = super::codec::encode(&Frame::Close(crate::CloseFrame {
        code: 0,
        error: false,
        payload: vec![],
    }))
    .unwrap();
    let write = tokio::spawn(async move {
        peer.write_all(&close).await.unwrap();
        peer
    });
    assert!(matches!(tr.receive().await.unwrap(), Frame::Close(_)));
    assert!(send.await.unwrap().is_err());
    let mut peer = write.await.unwrap();
    let mut extra = [0];
    assert_eq!(peer.read(&mut extra).await.unwrap(), 1); // One byte was already committed before remote Close.
    assert_eq!(peer.read(&mut extra).await.unwrap(), 0);
    assert!(tr.receive().await.is_err());
}
#[tokio::test]
async fn concurrent_sends_remain_whole_frames() {
    let (a, mut peer) = duplex(4096);
    let tr = std::sync::Arc::new(TcpTransport::new(a));
    let mut tasks = Vec::new();
    for id in 0..32u16 {
        let t = tr.clone();
        tasks.push(tokio::spawn(async move {
            t.send(Frame::Request(RequestFrame {
                request_id: id,
                no_reply_or_streams: false,
                payload: vec![id as u8; 17],
            }))
            .await
            .unwrap()
        }));
    }
    let reader = tokio::spawn(async move {
        let mut got = Vec::new();
        for _ in 0..32 {
            let mut h = [0; 5];
            peer.read_exact(&mut h).await.unwrap();
            let n = u16::from_be_bytes([h[3], h[4]]) as usize;
            let mut p = vec![0; n];
            peer.read_exact(&mut p).await.unwrap();
            got.push((u16::from_be_bytes([h[1], h[2]]), p));
        }
        got
    });
    for t in tasks {
        t.await.unwrap();
    }
    let got = reader.await.unwrap();
    for (id, p) in got {
        assert_eq!(p, vec![id as u8; 17]);
    }
}
#[tokio::test]
async fn dropping_blocked_send_terminates_both_directions() {
    let (a, mut peer) = duplex(1);
    let tr = TcpTransport::new(a);
    let task = tokio::spawn(async move {
        tr.send(Frame::Request(RequestFrame {
            request_id: 1,
            no_reply_or_streams: false,
            payload: vec![9; 100],
        }))
        .await
    });
    let mut first = [0; 1];
    tokio::time::timeout(Duration::from_secs(1), peer.read_exact(&mut first))
        .await
        .unwrap()
        .unwrap();
    task.abort();
    let _ = task.await;
    let mut buf = [0; 8];
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), peer.read(&mut buf))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn dropping_send_waiting_for_writer_gate_does_not_close_stream() {
    let (a, mut peer) = duplex(1);
    let tr = std::sync::Arc::new(TcpTransport::new(Capped { inner: a, cap: 1 }));
    let first = tr.clone();
    let active = tokio::spawn(async move {
        first
            .send(Frame::Request(RequestFrame {
                request_id: 1,
                no_reply_or_streams: false,
                payload: vec![9; 32],
            }))
            .await
    });
    let mut header = [0];
    peer.read_exact(&mut header).await.unwrap();
    assert_eq!(header[0], 0x10);
    let queued = tr.clone();
    let waiting = tokio::spawn(async move { queued.send(Frame::Ping(None)).await });
    tokio::task::yield_now().await;
    waiting.abort();
    let _ = waiting.await;
    let mut rest = vec![0; 36];
    peer.read_exact(&mut rest).await.unwrap();
    active.await.unwrap().unwrap();
    tr.send(Frame::Ping(None)).await.unwrap();
    let mut ping = [0];
    peer.read_exact(&mut ping).await.unwrap();
    assert_eq!(ping, [0x70]);
}

#[tokio::test]
async fn tcp_socket_roundtrip() {
    use tokio::net::{TcpListener, TcpStream};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (s, _) = listener.accept().await.unwrap();
        let tr = TcpTransport::new(s);
        let f = tr.receive().await.unwrap();
        tr.send(f).await.unwrap();
        tr.close().unwrap();
    });
    let c = TcpStream::connect(addr).await.unwrap();
    let tr = TcpTransport::new(c);
    let f = Frame::Ping(Some(88));
    tr.send(f.clone()).await.unwrap();
    assert_eq!(tr.receive().await.unwrap(), f);
    tr.close().unwrap();
    server.await.unwrap();
}
#[cfg(unix)]
#[tokio::test]
async fn unix_socket_roundtrip() {
    use tokio::net::UnixListener;
    use tokio::net::UnixStream;
    let path = std::env::temp_dir().join(format!(
        "ezenki-{}-{}.sock",
        std::process::id(),
        std::thread::current().name().unwrap_or("test")
    ));
    let _ = std::fs::remove_file(&path);
    let listener = UnixListener::bind(&path).unwrap();
    let server = tokio::spawn(async move {
        let (s, _) = listener.accept().await.unwrap();
        let tr = TcpTransport::new(s);
        let f = tr.receive().await.unwrap();
        tr.send(f).await.unwrap();
        tr.close().unwrap();
    });
    let c = UnixStream::connect(&path).await.unwrap();
    let tr = TcpTransport::new(c);
    let f = Frame::Pong(Some(9));
    tr.send(f.clone()).await.unwrap();
    assert_eq!(tr.receive().await.unwrap(), f);
    tr.close().unwrap();
    server.await.unwrap();
    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn invalid_oversized_frame_does_not_close_stream() {
    let (a, mut peer) = duplex(16);
    let tr = TcpTransport::new(a);
    let err = tr
        .send(Frame::Request(RequestFrame {
            request_id: 1,
            no_reply_or_streams: false,
            payload: vec![0; 65536],
        }))
        .await
        .unwrap_err();
    assert_eq!(
        std::error::Error::source(&err)
            .unwrap()
            .downcast_ref::<std::io::Error>()
            .unwrap()
            .kind(),
        std::io::ErrorKind::InvalidInput
    );
    tr.send(Frame::Ping(None)).await.unwrap();
    let mut h = [0];
    peer.read_exact(&mut h).await.unwrap();
    assert_eq!(h[0], 0x70);
}
#[tokio::test]
async fn partial_frame_eof_is_protocol_error() {
    let (a, mut peer) = duplex(16);
    let tr = TcpTransport::new(a);
    peer.write_all(&[0x10, 0]).await.unwrap();
    drop(peer);
    let err = tr.receive().await.unwrap_err();
    assert!(std::error::Error::source(&err)
        .unwrap()
        .downcast_ref::<crate::ProtocolError>()
        .is_some());
}
