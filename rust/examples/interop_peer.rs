use ezenki_rpc::{
    tcp::TcpTransport, CancelTarget, CloseFrame, Error, Frame, Session, SessionConfig, StreamChunk,
    Transport, TransportError, TransportFuture,
};
use std::{
    env,
    io::{self, BufRead, Write},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};

trait Combined: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Combined for T {}

#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};

fn arg(name: &str, default: &str) -> String {
    let args: Vec<String> = env::args().collect();
    args.windows(2)
        .find(|w| w[0] == name)
        .map(|w| w[1].clone())
        .unwrap_or_else(|| default.into())
}
async fn control(label: &'static str) -> Result<(), String> {
    println!("EVENT {label}");
    let _ = io::stdout().flush();
    tokio::task::spawn_blocking(move || {
        let mut line = String::new();
        io::stdin().lock().read_line(&mut line).map(|_| line)
    })
    .await
    .map_err(|e| e.to_string())?
    .map_err(|e| e.to_string())
    .and_then(|s| {
        if s.trim() == format!("GO {label}") {
            Ok(())
        } else {
            Err(format!("unexpected control {s:?}"))
        }
    })
}

struct GatedTransport {
    inner: TcpTransport,
    gate: std::sync::Mutex<bool>,
}
impl Transport for GatedTransport {
    fn initiate(&self) -> TransportFuture<'_, ()> {
        self.inner.initiate()
    }
    fn send(&self, frame: Frame) -> TransportFuture<'_, ()> {
        Box::pin(async move {
            let gate = matches!(&frame, Frame::Cancel(CancelTarget::Session { .. })) && {
                let mut armed = self.gate.lock().unwrap();
                if *armed {
                    *armed = false;
                    true
                } else {
                    false
                }
            };
            if gate {
                println!("EVENT cancels-armed");
                let _ = io::stdout().flush();
                let line = tokio::task::spawn_blocking(|| {
                    let mut line = String::new();
                    io::stdin().lock().read_line(&mut line).map(|_| line)
                })
                .await
                .map_err(TransportError::new)?
                .map_err(TransportError::new)?;
                if line.trim() != "GO cancels-armed" {
                    return Err(TransportError::new(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "unexpected cancellation gate control",
                    )));
                }
            }
            self.inner.send(frame).await
        })
    }
    fn receive(&self) -> TransportFuture<'_, Frame> {
        self.inner.receive()
    }
    fn close(&self) -> Result<(), TransportError> {
        self.inner.close()
    }
}
#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("{e}");
        std::process::exit(1);
    }
}
async fn run() -> Result<(), String> {
    let role = arg("--role", "");
    let network = arg("--network", "tcp");
    let mut address = arg("--address", "");
    let scenario = arg("--scenario", "operations");
    let terminator = arg("--terminator", "listen");
    let mismatch = arg("--inject-mismatch", "false") == "true" && role == "connect";
    let boxed: Box<dyn Combined> = match (role.as_str(), network.as_str()) {
        ("listen", "tcp") => {
            let listener = TcpListener::bind(&address)
                .await
                .map_err(|e| e.to_string())?;
            address = listener
                .local_addr()
                .map_err(|e| e.to_string())?
                .to_string();
            println!("READY {address}");
            let _ = io::stdout().flush();
            Box::new(listener.accept().await.map_err(|e| e.to_string())?.0)
        }
        ("connect", "tcp") => Box::new(
            TcpStream::connect(&address)
                .await
                .map_err(|e| e.to_string())?,
        ),
        #[cfg(unix)]
        ("listen", "unix") => {
            let _ = std::fs::remove_file(&address);
            let listener = UnixListener::bind(&address).map_err(|e| e.to_string())?;
            println!("READY {address}");
            let _ = io::stdout().flush();
            Box::new(listener.accept().await.map_err(|e| e.to_string())?.0)
        }
        #[cfg(unix)]
        ("connect", "unix") => Box::new(
            UnixStream::connect(&address)
                .await
                .map_err(|e| e.to_string())?,
        ),
        _ => return Err("unsupported role or network".into()),
    };
    let gate = scenario == "session-cancel" || scenario == "concurrent-cancel";
    let (session, mut incoming) = Session::initiate(
        Arc::new(GatedTransport {
            inner: TcpTransport::new(boxed),
            gate: std::sync::Mutex::new(gate),
        }),
        SessionConfig {
            cancel_retry_interval: Duration::from_millis(20),
        },
    )
    .await
    .map_err(|e| e.to_string())?;
    let seen = Arc::new(AtomicBool::new(false));
    let s = session.clone();
    let mark = seen.clone();
    let worker = tokio::spawn(async move {
        while let Ok(mut r) = incoming.recv().await {
            let s = s.clone();
            let mark = mark.clone();
            tokio::spawn(async move {
                let p = r.payload().to_vec();
                let text = String::from_utf8_lossy(&p);
                if r.no_reply_or_streams() {
                    if p == b"notify:seen" {
                        mark.store(true, Ordering::SeqCst);
                    }
                    return;
                }
                if text.starts_with("cancel-request:") {
                    if let Err(e) = r.cancel().await {
                        eprintln!("request cancellation failed: {e:?}");
                    }
                    return;
                }
                if text == "hold" {
                    let _ = r.finished().await;
                    return;
                }
                if text.starts_with("error:") {
                    let _ = r.reply_error(p[6..].to_vec()).await;
                    return;
                }
                if text.starts_with("upload:") {
                    let mut out = Vec::new();
                    let mut ended = [false; 2];
                    while !ended[0] || !ended[1] {
                        match r.recv_stream().await {
                            Ok(c) => {
                                out.extend(c.payload);
                                if c.end && c.stream_id < 2 {
                                    ended[c.stream_id as usize] = true;
                                }
                            }
                            Err(_) => return,
                        }
                    }
                    let _ = r.reply(out).await;
                    return;
                }
                if text == "max-stream" {
                    if let Ok(chunk) = r.recv_stream().await {
                        let _ = r.reply(chunk.payload).await;
                    }
                    return;
                }
                if text.starts_with("nested:") {
                    if let Ok(out) = s.call([b"echo:".as_slice(), &p[7..]].concat()).await {
                        let _ = r.reply(out).await;
                    }
                    return;
                }
                if text.starts_with("stream-cancel:") {
                    loop {
                        match r.recv_stream().await {
                            Ok(c) if c.stream_id == 0 => break,
                            Ok(_) => {}
                            Err(_) => return,
                        }
                    }
                    if let Err(e) = r.cancel_stream(0).await {
                        eprintln!("cancel_stream failed: {e:?}");
                        return;
                    };
                    if s.ping(Some(0xcafe)).await.is_err() {
                        eprintln!("cancel barrier ping failed: {:?}", s.closed().await);
                        return;
                    };
                    if let Err(e) = r.reply(b"kept".to_vec()).await {
                        eprintln!(
                            "post cancel reply failed: {e:?}; terminal={:?}",
                            s.closed().await
                        );
                    }
                    return;
                }
                let out = if text.starts_with("echo:") {
                    p[5..].to_vec()
                } else {
                    p
                };
                let _ = r.reply(out).await;
            });
        }
    });
    control("session-ready").await?;
    let result = timeout(Duration::from_secs(15), async {
        match scenario.as_str() {
            "operations" => operations(&session, &seen, mismatch).await?,
            "session-cancel" | "concurrent-cancel" => {
                let hold = session
                    .start_request(b"hold".to_vec())
                    .await
                    .map_err(|e| e.to_string())?;
                session.cancel().await.map_err(|e| e.to_string())?;
                control("cancels-acked").await?;
                session
                    .ping(Some(0xcafe))
                    .await
                    .map_err(|e| e.to_string())?;
                if !matches!(hold.reply().await, Err(Error::Cancelled)) {
                    return Err("hold was not cancelled".into());
                };
                if session
                    .call(b"echo:after-cancel".to_vec())
                    .await
                    .map_err(|e| e.to_string())?
                    != b"after-cancel"
                {
                    return Err("post cancel mismatch".into());
                };
                control("post-cancel-verified").await?;
                session.cancel().await.map_err(|e| e.to_string())?;
            }
            "close" => {
                let hold = session
                    .start_request(b"hold".to_vec())
                    .await
                    .map_err(|e| e.to_string())?;
                control("termination-armed").await?;
                if role == terminator {
                    let payload = (0..65535).map(|i| (i % 256) as u8).collect();
                    session
                        .close(CloseFrame {
                            code: 2,
                            error: true,
                            payload,
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                } else {
                    let e = session.closed().await;
                    match e {
                        Error::Closed { frame: Some(f), .. }
                            if f.payload.len() == 65535 && f.payload[65534] == 254 => {}
                        _ => return Err(format!("unexpected close: {e}")),
                    }
                    if hold.reply().await.is_ok() {
                        return Err("pending Request survived Close".into());
                    }
                }
            }
            "disconnect" => {
                let hold = session
                    .start_request(b"hold".to_vec())
                    .await
                    .map_err(|e| e.to_string())?;
                control("termination-armed").await?;
                if role == terminator {
                    session.abort();
                } else {
                    let _ = session.closed().await;
                    if hold.reply().await.is_ok() {
                        return Err("pending Request survived disconnect".into());
                    }
                }
            }
            "oversize" => {
                if session.call(vec![7; 65536]).await.is_ok() {
                    return Err("oversized admitted Request succeeded".into());
                }
                let _ = session.closed().await;
            }
            _ => return Err("unknown scenario".into()),
        }
        Ok::<(), String>(())
    })
    .await
    .map_err(|_| "scenario timeout".to_string())?;
    result?;
    if scenario != "close" && scenario != "disconnect" {
        control("scenario-done").await?;
    }
    println!("PASS {scenario}");
    let _ = io::stdout().flush();
    if scenario != "close" && scenario != "disconnect" {
        session.abort();
    }
    worker.abort();
    Ok(())
}
async fn operations(s: &Session, seen: &AtomicBool, mismatch: bool) -> Result<(), String> {
    let req = s
        .start_request(b"echo:zero".to_vec())
        .await
        .map_err(|e| e.to_string())?;
    if req.id() != 0 {
        return Err("first request ID was not zero".into());
    };
    control("requests-armed").await?;
    let want = if mismatch {
        b"deliberate mismatch".as_slice()
    } else {
        b"zero".as_slice()
    };
    if req.reply().await.map_err(|e| e.to_string())? != want {
        return Err("echo mismatch".into());
    }
    if s.call(b"nested:roundtrip".to_vec())
        .await
        .map_err(|e| e.to_string())?
        != b"roundtrip"
    {
        return Err("nested mismatch".into());
    }
    match s.call(b"error:failure".to_vec()).await {
        Err(Error::Application(p)) if p == b"failure" => {}
        other => return Err(format!("error reply mismatch: {other:?}")),
    }
    s.notify(b"notify:seen".to_vec())
        .await
        .map_err(|e| e.to_string())?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !seen.load(Ordering::SeqCst) {
        if tokio::time::Instant::now() >= deadline {
            return Err("notify not seen".into());
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let up = s
        .start_request(b"upload:data".to_vec())
        .await
        .map_err(|e| e.to_string())?;
    for (i, p) in [
        b"AA".as_slice(),
        b"".as_slice(),
        b"BB".as_slice(),
        b"CC".as_slice(),
    ]
    .iter()
    .enumerate()
    {
        up.send_stream(StreamChunk {
            stream_id: 0,
            start: i == 0,
            end: i == 3,
            payload: p.to_vec(),
        })
        .await
        .map_err(|e| e.to_string())?;
    }
    up.send_stream(StreamChunk {
        stream_id: 1,
        start: true,
        end: true,
        payload: b"DD".to_vec(),
    })
    .await
    .map_err(|e| e.to_string())?;
    if up.reply().await.map_err(|e| e.to_string())? != b"AABBCCDD" {
        return Err("stream mismatch".into());
    }
    let max = (0..65535).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    if s.call(max.clone()).await.map_err(|e| e.to_string())? != max {
        return Err("maximum payload mismatch".into());
    }
    if !s
        .call(Vec::new())
        .await
        .map_err(|e| e.to_string())?
        .is_empty()
    {
        return Err("empty payload mismatch".into());
    }
    let max_stream = (0..65535).map(|i| (i % 256) as u8).collect::<Vec<_>>();
    let max_request = s
        .start_request(b"max-stream".to_vec())
        .await
        .map_err(|e| e.to_string())?;
    max_request
        .send_stream(StreamChunk {
            stream_id: 9,
            start: true,
            end: true,
            payload: max_stream.clone(),
        })
        .await
        .map_err(|e| e.to_string())?;
    if max_request.reply().await.map_err(|e| e.to_string())? != max_stream {
        return Err("maximum Stream/Reply mismatch".into());
    }
    for id in [None, Some(0), Some(65535)] {
        s.ping(id).await.map_err(|e| e.to_string())?;
    }
    match s.call(b"cancel-request:now".to_vec()).await {
        Err(Error::Cancelled) => {}
        other => {
            return Err(format!(
                "request cancel mismatch: {other:?}; terminal={:?}",
                s.closed().await
            ))
        }
    }
    let cs = s
        .start_request(b"stream-cancel:now".to_vec())
        .await
        .map_err(|e| e.to_string())?;
    cs.send_stream(StreamChunk {
        stream_id: 0,
        start: true,
        end: false,
        payload: b"discard".to_vec(),
    })
    .await
    .map_err(|e| e.to_string())?;
    cs.send_stream(StreamChunk {
        stream_id: 1,
        start: true,
        end: true,
        payload: b"keep".to_vec(),
    })
    .await
    .map_err(|e| e.to_string())?;
    let stream_reply = match cs.reply().await {
        Ok(reply) => reply,
        Err(error) => return Err(format!("{error}; terminal={:?}", s.closed().await)),
    };
    if stream_reply != b"kept" {
        return Err("stream cancel mismatch".into());
    }
    Ok(())
}
