#![cfg(feature = "tcp")]
use ezenki_rpc::{tcp::TcpTransport, CloseFrame, Error, Session, SessionConfig, StreamChunk};
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{timeout, Duration};
#[tokio::test]
async fn session_request_ping_and_close_over_tcp_binding() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (session, mut requests) = Session::initiate(
            Arc::new(TcpTransport::new(stream)),
            SessionConfig::default(),
        )
        .await
        .unwrap();
        let worker = tokio::spawn(async move {
            while let Ok(mut req) = requests.recv().await {
                if req.no_reply_or_streams() {
                    continue;
                }
                if req.payload() == b"cancel" {
                    req.cancel().await.unwrap();
                    continue;
                }
                if req.payload() == b"upload" {
                    let mut data = Vec::new();
                    loop {
                        let chunk = req.recv_stream().await.unwrap();
                        data.extend(chunk.payload);
                        if chunk.end {
                            break;
                        }
                    }
                    req.reply(data).await.unwrap();
                } else {
                    let p = req.payload().to_vec();
                    req.reply(p).await.unwrap();
                }
            }
        });
        timeout(Duration::from_secs(3), session.closed())
            .await
            .unwrap();
        worker.abort();
    });
    let stream = TcpStream::connect(address).await.unwrap();
    let (session, _incoming) = Session::initiate(
        Arc::new(TcpTransport::new(stream)),
        SessionConfig::default(),
    )
    .await
    .unwrap();
    assert_eq!(session.call(b"hello".to_vec()).await.unwrap(), b"hello");
    let upload = session.start_request(b"upload".to_vec()).await.unwrap();
    upload
        .send_stream(StreamChunk {
            stream_id: 3,
            start: true,
            end: false,
            payload: b"one".to_vec(),
        })
        .await
        .unwrap();
    upload
        .send_stream(StreamChunk {
            stream_id: 3,
            start: false,
            end: true,
            payload: b"two".to_vec(),
        })
        .await
        .unwrap();
    assert_eq!(upload.reply().await.unwrap(), b"onetwo");
    let cancelled = session.start_request(b"cancel".to_vec()).await.unwrap();
    assert!(matches!(cancelled.reply().await, Err(Error::Cancelled)));
    timeout(Duration::from_secs(2), session.ping(Some(65535)))
        .await
        .unwrap()
        .unwrap();
    session
        .close(CloseFrame {
            code: 0,
            error: false,
            payload: vec![],
        })
        .await
        .unwrap();
    server.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn session_request_reply_over_unix_binding() {
    use tokio::net::{UnixListener, UnixStream};
    let path = std::env::temp_dir().join(format!("ezenki-session-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let listener = UnixListener::bind(&path).unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (session, mut requests) = Session::initiate(
            Arc::new(TcpTransport::new(stream)),
            SessionConfig::default(),
        )
        .await
        .unwrap();
        let worker = tokio::spawn(async move {
            if let Ok(req) = requests.recv().await {
                req.reply(req.payload().to_vec()).await.unwrap();
            }
        });
        timeout(Duration::from_secs(2), session.closed())
            .await
            .unwrap();
        worker.abort();
    });
    let stream = UnixStream::connect(&path).await.unwrap();
    let (session, _) = Session::initiate(
        Arc::new(TcpTransport::new(stream)),
        SessionConfig::default(),
    )
    .await
    .unwrap();
    assert_eq!(session.call(b"unix".to_vec()).await.unwrap(), b"unix");
    session
        .close(CloseFrame {
            code: 0,
            error: false,
            payload: vec![],
        })
        .await
        .unwrap();
    server.await.unwrap();
    let _ = std::fs::remove_file(path);
}
