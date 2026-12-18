use ezenki_rpc::{CancelTarget, Frame, Transport, TransportError};
use std::sync::Arc;

#[test]
fn frames_are_typed_and_transport_is_dyn_compatible() {
    let mock = Arc::new(common::MockTransport::new());
    let erased: Arc<dyn Transport> = mock.clone();
    let frames = [
        Frame::Request(ezenki_rpc::RequestFrame {
            request_id: 1,
            no_reply_or_streams: false,
            payload: vec![1],
        }),
        Frame::Reply(ezenki_rpc::ReplyFrame {
            request_id: 1,
            error: true,
            payload: vec![2],
        }),
        Frame::Stream(ezenki_rpc::StreamFrame {
            request_id: 1,
            stream_id: 2,
            start: true,
            end: true,
            payload: vec![3],
        }),
        Frame::Cancel(CancelTarget::Request { request_id: 1 }),
        Frame::CancelAcknowledged(CancelTarget::Session { cancel_id: 0 }),
        Frame::Close(ezenki_rpc::CloseFrame {
            code: 0,
            error: false,
            payload: vec![],
        }),
        Frame::Ping(None),
        Frame::Pong(Some(0)),
    ];
    assert_eq!(frames.len(), 8);
    assert_ne!(Frame::Ping(None), Frame::Ping(Some(0)));
    assert_ne!(
        CancelTarget::Request { request_id: 1 },
        CancelTarget::Stream {
            request_id: 1,
            stream_id: 0
        }
    );
    let err = TransportError::new(std::io::Error::from(std::io::ErrorKind::BrokenPipe));
    assert!(std::error::Error::source(&err)
        .unwrap()
        .is::<std::io::Error>());
    drop(erased);
}

mod common;
