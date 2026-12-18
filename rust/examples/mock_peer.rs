use ezenki_rpc::{Frame, Session, SessionConfig, Transport, TransportError, TransportFuture};
use std::{error::Error, sync::Arc};
use tokio::sync::{mpsc, Mutex};

struct ChannelTransport {
    incoming: Mutex<mpsc::UnboundedReceiver<Frame>>,
    outgoing: mpsc::UnboundedSender<Frame>,
}
impl Transport for ChannelTransport {
    fn initiate(&self) -> TransportFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn send(&self, frame: Frame) -> TransportFuture<'_, ()> {
        Box::pin(async move { self.outgoing.send(frame).map_err(TransportError::new) })
    }
    fn receive(&self) -> TransportFuture<'_, Frame> {
        Box::pin(async move {
            self.incoming.lock().await.recv().await.ok_or_else(|| {
                TransportError::new(std::io::Error::from(std::io::ErrorKind::BrokenPipe))
            })
        })
    }
    fn close(&self) -> Result<(), TransportError> {
        Ok(())
    }
}
fn pair() -> (Arc<ChannelTransport>, Arc<ChannelTransport>) {
    let (a_to_b, b_rx) = mpsc::unbounded_channel();
    let (b_to_a, a_rx) = mpsc::unbounded_channel();
    (
        Arc::new(ChannelTransport {
            incoming: Mutex::new(a_rx),
            outgoing: a_to_b,
        }),
        Arc::new(ChannelTransport {
            incoming: Mutex::new(b_rx),
            outgoing: b_to_a,
        }),
    )
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let (left_transport, right_transport) = pair();
    let (left, _left_requests) =
        Session::initiate(left_transport, SessionConfig::default()).await?;
    let (right, mut right_requests) =
        Session::initiate(right_transport, SessionConfig::default()).await?;

    let caller = left.start_request(b"hello".to_vec()).await?;
    let request = right_requests.recv().await?;
    request.reply(b"world".to_vec()).await?;
    println!("{}", String::from_utf8(caller.reply().await?)?);
    left.abort();
    right.abort();
    Ok(())
}
