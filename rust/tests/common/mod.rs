#![allow(dead_code)]
use ezenki_rpc::{Frame, Transport, TransportError, TransportFuture};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;

pub struct MockTransport {
    incoming: Mutex<VecDeque<Frame>>,
    received: Notify,
    sent: Mutex<Vec<Frame>>,
    closed: Mutex<bool>,
    init_failure: Mutex<Option<std::io::ErrorKind>>,
    init_blocked: std::sync::atomic::AtomicBool,
    init_started: Notify,
    init_release: Notify,
    send_failure: Mutex<Option<std::io::ErrorKind>>,
    receive_failure: Mutex<Option<std::io::ErrorKind>>,
    close_failure: Mutex<Option<std::io::ErrorKind>>,
    close_count: std::sync::atomic::AtomicUsize,
    initiate_count: std::sync::atomic::AtomicUsize,
    send_blocked: std::sync::atomic::AtomicBool,
    send_started: Notify,
    send_release: Notify,
}
impl MockTransport {
    pub fn new() -> Self {
        Self {
            incoming: Mutex::new(VecDeque::new()),
            received: Notify::new(),
            sent: Mutex::new(Vec::new()),
            closed: Mutex::new(false),
            init_failure: Mutex::new(None),
            init_blocked: false.into(),
            init_started: Notify::new(),
            init_release: Notify::new(),
            send_failure: Mutex::new(None),
            receive_failure: Mutex::new(None),
            close_failure: Mutex::new(None),
            close_count: 0.into(),
            initiate_count: 0.into(),
            send_blocked: false.into(),
            send_started: Notify::new(),
            send_release: Notify::new(),
        }
    }
    pub fn inject(&self, frame: Frame) {
        self.incoming.lock().unwrap().push_back(frame);
        self.received.notify_one();
    }
    pub fn sent(&self) -> Vec<Frame> {
        self.sent.lock().unwrap().clone()
    }
    pub fn fail_initiate(&self, kind: std::io::ErrorKind) {
        *self.init_failure.lock().unwrap() = Some(kind);
    }
    pub fn block_initiation(&self) {
        self.init_blocked
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
    pub async fn wait_initiation_started(&self) {
        self.init_started.notified().await;
    }
    pub fn release_initiation(&self) {
        self.init_blocked
            .store(false, std::sync::atomic::Ordering::SeqCst);
        self.init_release.notify_waiters();
    }
    pub fn fail_next_send(&self, kind: std::io::ErrorKind) {
        *self.send_failure.lock().unwrap() = Some(kind);
    }
    pub fn fail_receive(&self, kind: std::io::ErrorKind) {
        *self.receive_failure.lock().unwrap() = Some(kind);
        self.received.notify_one();
    }
    pub fn fail_close(&self, kind: std::io::ErrorKind) {
        *self.close_failure.lock().unwrap() = Some(kind);
    }
    pub fn close_count(&self) -> usize {
        self.close_count.load(std::sync::atomic::Ordering::SeqCst)
    }
    pub fn initiate_count(&self) -> usize {
        self.initiate_count
            .load(std::sync::atomic::Ordering::SeqCst)
    }
    pub fn block_sends(&self) {
        self.send_blocked
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
    pub async fn wait_send_started(&self) {
        self.send_started.notified().await;
    }
    pub fn release_sends(&self) {
        self.send_blocked
            .store(false, std::sync::atomic::Ordering::SeqCst);
        self.send_release.notify_waiters();
    }
}
impl Transport for MockTransport {
    fn initiate(&self) -> TransportFuture<'_, ()> {
        Box::pin(async {
            self.initiate_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.init_started.notify_one();
            loop {
                let released = self.init_release.notified();
                tokio::pin!(released);
                released.as_mut().enable();
                if !self.init_blocked.load(std::sync::atomic::Ordering::SeqCst) {
                    break;
                }
                released.await;
            }
            if *self.closed.lock().unwrap() {
                return Err(TransportError::new(std::io::Error::from(
                    std::io::ErrorKind::BrokenPipe,
                )));
            }
            if let Some(kind) = self.init_failure.lock().unwrap().take() {
                Err(TransportError::new(std::io::Error::from(kind)))
            } else {
                Ok(())
            }
        })
    }
    fn send(&self, frame: Frame) -> TransportFuture<'_, ()> {
        Box::pin(async move {
            self.send_started.notify_one();
            loop {
                let released = self.send_release.notified();
                tokio::pin!(released);
                released.as_mut().enable();
                if !self.send_blocked.load(std::sync::atomic::Ordering::SeqCst) {
                    break;
                }
                released.await;
            }
            if *self.closed.lock().unwrap() {
                return Err(TransportError::new(std::io::Error::from(
                    std::io::ErrorKind::BrokenPipe,
                )));
            }
            if let Some(kind) = self.send_failure.lock().unwrap().take() {
                return Err(TransportError::new(std::io::Error::from(kind)));
            }
            self.sent.lock().unwrap().push(frame);
            Ok(())
        })
    }
    fn receive(&self) -> TransportFuture<'_, Frame> {
        Box::pin(async {
            loop {
                if let Some(f) = self.incoming.lock().unwrap().pop_front() {
                    return Ok(f);
                }
                if let Some(kind) = self.receive_failure.lock().unwrap().take() {
                    return Err(TransportError::new(std::io::Error::from(kind)));
                }
                if *self.closed.lock().unwrap() {
                    return Err(TransportError::new(std::io::Error::from(
                        std::io::ErrorKind::BrokenPipe,
                    )));
                }
                self.received.notified().await;
            }
        })
    }
    fn close(&self) -> Result<(), TransportError> {
        let mut closed = self.closed.lock().unwrap();
        if !*closed {
            *closed = true;
            self.close_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        drop(closed);
        self.send_blocked
            .store(false, std::sync::atomic::Ordering::SeqCst);
        self.send_release.notify_waiters();
        self.received.notify_one();
        if let Some(kind) = self.close_failure.lock().unwrap().take() {
            return Err(TransportError::new(std::io::Error::from(kind)));
        }
        Ok(())
    }
}
pub fn erased() -> Arc<dyn Transport> {
    Arc::new(MockTransport::new())
}

struct PairClose {
    closed: std::sync::atomic::AtomicBool,
    notify: Notify,
}
pub struct PairTransport {
    incoming: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<Frame>>,
    outgoing: tokio::sync::mpsc::UnboundedSender<Frame>,
    shared: Arc<PairClose>,
}
impl PairTransport {
    pub fn pair() -> (Arc<Self>, Arc<Self>) {
        let (a_tx, a_rx) = tokio::sync::mpsc::unbounded_channel();
        let (b_tx, b_rx) = tokio::sync::mpsc::unbounded_channel();
        let shared = Arc::new(PairClose {
            closed: false.into(),
            notify: Notify::new(),
        });
        (
            Arc::new(Self {
                incoming: tokio::sync::Mutex::new(a_rx),
                outgoing: b_tx,
                shared: shared.clone(),
            }),
            Arc::new(Self {
                incoming: tokio::sync::Mutex::new(b_rx),
                outgoing: a_tx,
                shared,
            }),
        )
    }
}
impl Transport for PairTransport {
    fn initiate(&self) -> TransportFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn send(&self, frame: Frame) -> TransportFuture<'_, ()> {
        Box::pin(async move {
            if self.shared.closed.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(TransportError::new(std::io::Error::from(
                    std::io::ErrorKind::BrokenPipe,
                )));
            }
            self.outgoing.send(frame).map_err(|_| {
                TransportError::new(std::io::Error::from(std::io::ErrorKind::BrokenPipe))
            })
        })
    }
    fn receive(&self) -> TransportFuture<'_, Frame> {
        Box::pin(async move {
            loop {
                let closed = self.shared.notify.notified();
                tokio::pin!(closed);
                closed.as_mut().enable();
                if self.shared.closed.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(TransportError::new(std::io::Error::from(
                        std::io::ErrorKind::BrokenPipe,
                    )));
                }
                let mut incoming = self.incoming.lock().await;
                tokio::select! {
                    frame=incoming.recv()=> return frame.ok_or_else(|| TransportError::new(std::io::Error::from(std::io::ErrorKind::BrokenPipe))),
                    _=closed=> {}
                }
            }
        })
    }
    fn close(&self) -> Result<(), TransportError> {
        self.shared
            .closed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.shared.notify.notify_waiters();
        Ok(())
    }
}
