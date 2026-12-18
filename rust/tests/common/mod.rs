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
}
impl MockTransport {
    pub fn new() -> Self {
        Self {
            incoming: Mutex::new(VecDeque::new()),
            received: Notify::new(),
            sent: Mutex::new(Vec::new()),
            closed: Mutex::new(false),
        }
    }
    pub fn inject(&self, frame: Frame) {
        self.incoming.lock().unwrap().push_back(frame);
        self.received.notify_one();
    }
    pub fn sent(&self) -> Vec<Frame> {
        self.sent.lock().unwrap().clone()
    }
}
impl Transport for MockTransport {
    fn initiate(&self) -> TransportFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn send(&self, frame: Frame) -> TransportFuture<'_, ()> {
        Box::pin(async move {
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
        *self.closed.lock().unwrap() = true;
        self.received.notify_waiters();
        Ok(())
    }
}
pub fn erased() -> Arc<dyn Transport> {
    Arc::new(MockTransport::new())
}
