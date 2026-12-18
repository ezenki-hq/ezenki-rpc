mod delivery;
mod driver;
use crate::{
    CancelTarget, CloseFrame, Error, Frame, ReplyFrame, RequestFrame, StreamChunk, StreamFrame,
    Transport, TransportError, TransportOperation,
};
use delivery::{RequestQueue, StreamQueue};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, watch};

#[derive(Debug, Clone)]
/// Session-wide policy for the transport-independent protocol core.
pub struct SessionConfig {
    /// Interval between retransmissions of unacknowledged cancellation commands.
    pub cancel_retry_interval: Duration,
}
impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            cancel_retry_interval: Duration::from_secs(1),
        }
    }
}
#[derive(Clone)]
/// A symmetric peer session over one application-supplied transport.
pub struct Session {
    tx: mpsc::UnboundedSender<Command>,
    terminal: watch::Receiver<Option<Error>>,
    _owner: Arc<Owner>,
}
struct Owner {
    alive: AtomicBool,
    transport: Arc<dyn Transport>,
    tx: mpsc::UnboundedSender<Command>,
}
impl Drop for Owner {
    fn drop(&mut self) {
        if self.alive.swap(false, Ordering::SeqCst) {
            let _ = self.transport.close();
            let _ = self.tx.send(Command::Abort);
        }
    }
}
/// A single-consumer queue of peer requests and notifications.
pub struct IncomingRequests {
    requests: RequestQueue,
    owner: Arc<Owner>,
    terminal: watch::Receiver<Option<Error>>,
}
/// A locally initiated request awaiting its terminal Reply.
pub struct OutgoingRequest {
    id: u16,
    generation: u64,
    reply: watch::Receiver<Option<ReplyResult>>,
    tx: mpsc::UnboundedSender<Command>,
    terminal: watch::Receiver<Option<Error>>,
    _owner: Arc<Owner>,
}
/// A request or notification delivered by the peer.
pub struct IncomingRequest {
    id: u16,
    generation: u64,
    payload: Vec<u8>,
    no_reply_or_streams: bool,
    finished: watch::Receiver<Option<Result<(), Error>>>,
    session_tx: mpsc::UnboundedSender<Command>,
    streams: StreamQueue,
    terminal: watch::Receiver<Option<Error>>,
    owner: Option<Arc<Owner>>,
}

type ReplyResult = Result<ReplyFrame, Error>;
type ReplyWaiter = watch::Sender<Option<ReplyResult>>;
type StartResponse = Result<(u16, u64, watch::Receiver<Option<ReplyResult>>), Error>;
type Completion = oneshot::Sender<Result<(), Error>>;
type IncomingState = (
    StreamQueue,
    HashMap<u16, bool>,
    watch::Sender<Option<Result<(), Error>>>,
);
type IncomingTable = HashMap<u16, IncomingState>;
type LocalBarrier = (CancelTarget, Vec<Completion>);

enum Command {
    Start(Vec<u8>, oneshot::Sender<StartResponse>),
    Reply(u16, u64, bool, Vec<u8>, Completion),
    Notify(Vec<u8>, Completion),
    Close(CloseFrame, Completion),
    Stream(u16, u64, StreamChunk, Completion),
    Cancel(u16, u64, Completion),
    DropCancel(u16, u64),
    CancelStream(u16, u64, u16, Completion),
    SessionCancel(Completion),
    Ping(Option<u16>, Completion),
    Abort,
}
struct InitiationGuard {
    transport: Arc<dyn Transport>,
    armed: bool,
}
impl Drop for InitiationGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.transport.close();
        }
    }
}
fn terminal_error(terminal: &watch::Receiver<Option<Error>>) -> Error {
    terminal.borrow().clone().unwrap_or(Error::Closed {
        frame: None,
        cause: None,
    })
}
impl Session {
    /// Initiate the transport and start a protocol session.
    pub async fn initiate(
        transport: Arc<dyn Transport>,
        config: SessionConfig,
    ) -> Result<(Self, IncomingRequests), Error> {
        if config.cancel_retry_interval.is_zero() {
            return Err(Error::InvalidOperation("zero cancel retry interval"));
        }
        let mut initiation = InitiationGuard {
            transport: transport.clone(),
            armed: true,
        };
        transport
            .initiate()
            .await
            .map_err(|e| transport_error(TransportOperation::Initiate, e))?;
        initiation.armed = false;
        let (tx, rx) = mpsc::unbounded_channel();
        let requests = RequestQueue::default();
        let (term, terminal) = watch::channel(None);
        let incoming_terminal = terminal.clone();
        let owner = Arc::new(Owner {
            alive: AtomicBool::new(true),
            transport: transport.clone(),
            tx: tx.clone(),
        });
        tokio::spawn(run(
            transport.clone(),
            rx,
            tx.clone(),
            requests.clone(),
            term,
            config.cancel_retry_interval,
        ));
        Ok((
            Self {
                tx,
                terminal,
                _owner: owner.clone(),
            },
            IncomingRequests {
                requests,
                owner,
                terminal: incoming_terminal,
            },
        ))
    }
    /// Start a request and return a handle that can send streams and await its reply.
    pub async fn start_request(&self, payload: Vec<u8>) -> Result<OutgoingRequest, Error> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Start(payload, tx))
            .map_err(|_| terminal_error(&self.terminal))?;
        let (id, generation, reply) = rx.await.map_err(|_| terminal_error(&self.terminal))??;
        Ok(OutgoingRequest {
            id,
            generation,
            reply,
            tx: self.tx.clone(),
            terminal: self.terminal.clone(),
            _owner: self._owner.clone(),
        })
    }
    /// Send a request and wait for its reply payload.
    pub async fn call(&self, payload: Vec<u8>) -> Result<Vec<u8>, Error> {
        self.start_request(payload).await?.reply().await
    }
    /// Send a fire-and-forget request.
    pub async fn notify(&self, payload: Vec<u8>) -> Result<(), Error> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Notify(payload, tx))
            .map_err(|_| terminal_error(&self.terminal))?;
        rx.await.map_err(|_| terminal_error(&self.terminal))?
    }
    /// Gracefully terminate the session with a final Close frame.
    pub async fn close(&self, frame: CloseFrame) -> Result<(), Error> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Close(frame, tx))
            .map_err(|_| terminal_error(&self.terminal))?;
        rx.await.map_err(|_| terminal_error(&self.terminal))?
    }
    /// Send Ping and wait for a Pong with the same optional identifier.
    pub async fn ping(&self, id: Option<u16>) -> Result<(), Error> {
        let (done, rx) = oneshot::channel();
        self.tx
            .send(Command::Ping(id, done))
            .map_err(|_| terminal_error(&self.terminal))?;
        rx.await.map_err(|_| terminal_error(&self.terminal))?
    }
    /// Cancel current operations in both directions until the matching acknowledgment.
    pub async fn cancel(&self) -> Result<(), Error> {
        let (done, rx) = oneshot::channel();
        self.tx
            .send(Command::SessionCancel(done))
            .map_err(|_| terminal_error(&self.terminal))?;
        rx.await.map_err(|_| terminal_error(&self.terminal))?
    }
    /// Terminate promptly without sending a Close frame.
    pub fn abort(&self) {
        let _ = self.tx.send(Command::Abort);
        let _ = self._owner.transport.close();
    }
    /// Wait for terminal session state and return its first recorded cause.
    pub async fn closed(&self) -> Error {
        let mut rx = self.terminal.clone();
        loop {
            if let Some(e) = rx.borrow().clone() {
                return e;
            }
            if rx.changed().await.is_err() {
                return Error::Closed {
                    frame: None,
                    cause: None,
                };
            }
        }
    }
}
impl Drop for IncomingRequests {
    fn drop(&mut self) {
        self.requests.close();
    }
}
impl IncomingRequests {
    /// Receive the next normal request or notification.
    pub async fn recv(&mut self) -> Result<IncomingRequest, Error> {
        let mut terminal = self.terminal.clone();
        loop {
            if let Some(error) = terminal.borrow().clone() {
                self.requests.close();
                return Err(error);
            }
            tokio::select! {
                biased;
                changed=terminal.changed()=> { if changed.is_err() { self.requests.close(); return Err(terminal_error(&terminal)); } }
                request=self.requests.recv()=> {
                    let Some(mut request)=request else { return Err(terminal_error(&terminal)); };
                    request.owner=Some(self.owner.clone());
                    return Ok(request);
                }
            }
        }
    }
}
impl OutgoingRequest {
    /// Return this request's sender-local identifier.
    pub fn id(&self) -> u16 {
        self.id
    }
    /// Send the next chunk for a stream associated with this request.
    pub async fn send_stream(&self, chunk: StreamChunk) -> Result<(), Error> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Stream(self.id, self.generation, chunk, tx))
            .map_err(|_| {
                self.terminal.borrow().clone().unwrap_or(Error::Closed {
                    frame: None,
                    cause: None,
                })
            })?;
        rx.await.map_err(|_| {
            self.terminal.borrow().clone().unwrap_or(Error::Closed {
                frame: None,
                cause: None,
            })
        })?
    }
    /// Wait for this request's terminal Reply.
    pub async fn reply(&self) -> Result<Vec<u8>, Error> {
        let mut response = self.reply.clone();
        loop {
            if let Some(result) = response.borrow().clone() {
                let reply = result?;
                return if reply.error {
                    Err(Error::Application(reply.payload))
                } else {
                    Ok(reply.payload)
                };
            }
            if response.changed().await.is_err() {
                return Err(terminal_error(&self.terminal));
            }
        }
    }
}
impl IncomingRequest {
    /// Return the request identifier assigned by its sender.
    pub fn id(&self) -> u16 {
        self.id
    }
    /// Return the opaque application payload.
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
    /// Report whether this is a fire-and-forget notification.
    pub fn no_reply_or_streams(&self) -> bool {
        self.no_reply_or_streams
    }
    /// Send a successful Reply.
    pub async fn reply(&self, payload: Vec<u8>) -> Result<(), Error> {
        self.respond(false, payload).await
    }
    /// Send an application-error Reply while preserving its payload.
    pub async fn reply_error(&self, payload: Vec<u8>) -> Result<(), Error> {
        self.respond(true, payload).await
    }
    async fn respond(&self, error: bool, payload: Vec<u8>) -> Result<(), Error> {
        if self.no_reply_or_streams {
            return Err(Error::InvalidOperation("notification cannot be replied to"));
        }
        let (done, rx) = oneshot::channel();
        self.session_tx
            .send(Command::Reply(
                self.id,
                self.generation,
                error,
                payload,
                done,
            ))
            .map_err(|_| terminal_error(&self.terminal))?;
        rx.await.map_err(|_| terminal_error(&self.terminal))?
    }
    /// Cancel this incoming request and its streams.
    pub async fn cancel(&self) -> Result<(), Error> {
        if self.no_reply_or_streams {
            return Err(Error::InvalidOperation("notification cannot be cancelled"));
        }
        let (done, rx) = oneshot::channel();
        self.session_tx
            .send(Command::Cancel(self.id, self.generation, done))
            .map_err(|_| terminal_error(&self.terminal))?;
        rx.await.map_err(|_| terminal_error(&self.terminal))?
    }
    /// Cancel one incoming stream while retaining the parent request.
    pub async fn cancel_stream(&self, stream_id: u16) -> Result<(), Error> {
        if self.no_reply_or_streams {
            return Err(Error::InvalidOperation("notification has no streams"));
        }
        let (done, rx) = oneshot::channel();
        self.session_tx
            .send(Command::CancelStream(
                self.id,
                self.generation,
                stream_id,
                done,
            ))
            .map_err(|_| terminal_error(&self.terminal))?;
        rx.await.map_err(|_| terminal_error(&self.terminal))?
    }
    /// Receive the next incoming stream chunk.
    pub async fn recv_stream(&mut self) -> Result<StreamChunk, Error> {
        if self.no_reply_or_streams {
            return Err(Error::InvalidOperation("notification has no streams"));
        }
        match self.streams.recv().await {
            Err(Error::Closed { .. }) => match self.finished.borrow().clone() {
                Some(Err(error)) => Err(error),
                _ => Err(terminal_error(&self.terminal)),
            },
            result => result,
        }
    }
    /// Wait for normal Reply completion, cancellation, or terminal session error.
    pub async fn finished(&self) -> Result<(), Error> {
        let mut finished = self.finished.clone();
        loop {
            if let Some(result) = finished.borrow().clone() {
                return result;
            }
            if finished.changed().await.is_err() {
                return Err(terminal_error(&self.terminal));
            }
        }
    }
}
impl Drop for IncomingRequest {
    fn drop(&mut self) {
        if !self.no_reply_or_streams {
            let _ = self
                .session_tx
                .send(Command::DropCancel(self.id, self.generation));
        }
    }
}
use driver::run;
fn transport_error(op: TransportOperation, e: TransportError) -> Error {
    Error::Transport {
        operation: op,
        source: Arc::new(e),
    }
}

fn allocate_id(
    next: &mut u16,
    active: &HashMap<u16, ReplyWaiter>,
    retired: &std::collections::HashSet<u16>,
) -> Option<u16> {
    for _ in 0..=u16::MAX {
        let candidate = *next;
        *next = next.wrapping_add(1);
        if !active.contains_key(&candidate) && !retired.contains(&candidate) {
            return Some(candidate);
        }
    }
    None
}

#[cfg(test)]
mod allocator_tests {
    use super::*;
    #[test]
    fn allocator_wraps_skips_retired_and_detects_exhaustion() {
        let pending: HashMap<u16, ReplyWaiter> = HashMap::new();
        let mut retired = std::collections::HashSet::from([u16::MAX, 0]);
        let mut next = u16::MAX;
        assert_eq!(allocate_id(&mut next, &pending, &retired), Some(1));
        assert_eq!(next, 2);
        let (active_sender, _active_receiver) = watch::channel(None);
        let active = HashMap::from([(2, active_sender)]);
        assert_eq!(allocate_id(&mut next, &active, &retired), Some(3));
        retired.extend(2..=u16::MAX);
        retired.insert(1);
        assert_eq!(allocate_id(&mut next, &pending, &retired), None);
    }

    #[test]
    fn allocator_uses_every_id_once_before_exhaustion() {
        let mut next = 0u16;
        let mut active: HashMap<u16, ReplyWaiter> = HashMap::new();
        let retired = std::collections::HashSet::new();
        for expected in 0..=u16::MAX {
            let id = allocate_id(&mut next, &active, &retired).unwrap();
            assert_eq!(id, expected);
            let (sender, receiver) = watch::channel(None);
            active.insert(id, sender);
            drop(receiver);
        }
        assert_eq!(allocate_id(&mut next, &active, &retired), None);
        active.remove(&1234);
        assert_eq!(allocate_id(&mut next, &active, &retired), Some(1234));
    }
}
