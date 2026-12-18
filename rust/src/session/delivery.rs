use super::*;

#[derive(Clone, Default)]
pub(super) struct StreamQueue {
    items: Arc<std::sync::Mutex<std::collections::VecDeque<StreamChunk>>>,
    wake: Arc<tokio::sync::Notify>,
    closed: Arc<AtomicBool>,
    cancelled: Arc<std::sync::Mutex<std::collections::HashSet<u16>>>,
}
impl StreamQueue {
    pub(super) fn push(&self, chunk: StreamChunk) {
        self.items.lock().unwrap().push_back(chunk);
        self.wake.notify_one();
    }
    pub(super) fn purge(&self, id: u16) {
        self.items
            .lock()
            .unwrap()
            .retain(|chunk| chunk.stream_id != id);
        self.cancelled.lock().unwrap().insert(id);
        self.wake.notify_one();
    }
    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.wake.notify_waiters();
    }
    pub(super) async fn recv(&self) -> Result<StreamChunk, Error> {
        loop {
            let notified = self.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(item) = self.items.lock().unwrap().pop_front() {
                return Ok(item);
            }
            if !self.cancelled.lock().unwrap().is_empty() {
                let id = *self.cancelled.lock().unwrap().iter().next().unwrap();
                self.cancelled.lock().unwrap().remove(&id);
                return Err(Error::Cancelled);
            }
            if self.closed.load(Ordering::SeqCst) {
                return Err(Error::Closed {
                    frame: None,
                    cause: None,
                });
            }
            notified.await;
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct RequestQueue {
    items: Arc<std::sync::Mutex<std::collections::VecDeque<IncomingRequest>>>,
    wake: Arc<tokio::sync::Notify>,
    closed: Arc<AtomicBool>,
}
impl RequestQueue {
    pub(super) fn push(&self, request: IncomingRequest) -> bool {
        let mut items = self.items.lock().unwrap();
        if self.closed.load(Ordering::SeqCst) {
            return false;
        }
        items.push_back(request);
        drop(items);
        self.wake.notify_one();
        true
    }
    pub(super) fn purge_all(&self) {
        let discarded: Vec<_> = self.items.lock().unwrap().drain(..).collect();
        drop(discarded);
        self.wake.notify_waiters();
    }
    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.purge_all();
        self.wake.notify_waiters();
    }
    pub(super) async fn recv(&self) -> Option<IncomingRequest> {
        loop {
            let notified = self.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(request) = self.items.lock().unwrap().pop_front() {
                return Some(request);
            }
            if self.closed.load(Ordering::SeqCst) {
                return None;
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn stream_queue_purges_only_cancelled_stream_and_wakes_consumer() {
        let queue = StreamQueue::default();
        queue.push(StreamChunk {
            stream_id: 1,
            start: true,
            end: false,
            payload: vec![1],
        });
        queue.push(StreamChunk {
            stream_id: 2,
            start: true,
            end: true,
            payload: vec![2],
        });
        queue.purge(1);
        assert_eq!(queue.recv().await.unwrap().stream_id, 2);
        assert!(matches!(queue.recv().await, Err(Error::Cancelled)));
    }
}
