mod common;
use ezenki_rpc::{CancelTarget, Error, Frame, RequestFrame, Session, SessionConfig};
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

#[tokio::test]
async fn request_receiver_cancel_is_acked_and_retires_sender_id() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _incoming) = Session::initiate(
        transport.clone(),
        SessionConfig {
            cancel_retry_interval: Duration::from_millis(10),
        },
    )
    .await
    .unwrap();
    let operation = session.start_request(vec![]).await.unwrap();
    transport.inject(Frame::Cancel(CancelTarget::Request {
        request_id: operation.id(),
    }));
    assert!(matches!(
        timeout(Duration::from_secs(1), operation.reply())
            .await
            .unwrap(),
        Err(Error::Cancelled)
    ));
    assert!(transport.sent().iter().any(|f| matches!(
        f,
        Frame::CancelAcknowledged(CancelTarget::Request { request_id: 0 })
    )));
    session.abort();
}

#[tokio::test]
async fn local_request_cancel_commits_cancel_and_retries_until_ack() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(
        transport.clone(),
        SessionConfig {
            cancel_retry_interval: Duration::from_millis(10),
        },
    )
    .await
    .unwrap();
    transport.inject(Frame::Request(RequestFrame {
        request_id: 12,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    let request = incoming.recv().await.unwrap();
    request.cancel().await.unwrap();
    assert!(transport
        .sent()
        .iter()
        .any(|f| matches!(f, Frame::Cancel(CancelTarget::Request { request_id: 12 }))));
    timeout(Duration::from_secs(1), async {
        loop {
            if transport
                .sent()
                .iter()
                .filter(|f| matches!(f, Frame::Cancel(CancelTarget::Request { request_id: 12 })))
                .count()
                >= 2
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Request {
        request_id: 12,
    }));
    session.abort();
}

#[tokio::test]
async fn session_cancel_blocks_new_requests_until_ack() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let cancel_session = session.clone();
    let cancel = tokio::spawn(async move { cancel_session.cancel().await });
    timeout(Duration::from_secs(1), async {
        loop {
            if transport
                .sent()
                .iter()
                .any(|f| matches!(f, Frame::Cancel(CancelTarget::Session { cancel_id: 0 })))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        session.start_request(vec![]).await,
        Err(Error::SessionCancelling)
    ));
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Session {
        cancel_id: 0,
    }));
    cancel.await.unwrap().unwrap();
    assert_eq!(session.start_request(vec![]).await.unwrap().id(), 0);
    session.abort();
}

#[tokio::test]
async fn ping_correlates_optional_id_and_pongs() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let s = session.clone();
    let ping = tokio::spawn(async move { s.ping(Some(0)).await });
    timeout(Duration::from_secs(1), async {
        loop {
            if transport.sent().contains(&Frame::Ping(Some(0))) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    transport.inject(Frame::Pong(Some(0)));
    ping.await.unwrap().unwrap();
    session.abort();
}

#[tokio::test]
async fn stream_cancel_preserves_parent_request_and_is_acked() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(Frame::Request(RequestFrame {
        request_id: 8,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    transport.inject(Frame::Stream(ezenki_rpc::StreamFrame {
        request_id: 8,
        stream_id: 4,
        start: true,
        end: true,
        payload: b"x".to_vec(),
    }));
    let mut req = incoming.recv().await.unwrap();
    assert_eq!(req.recv_stream().await.unwrap().payload, b"x");
    req.cancel_stream(4).await.unwrap();
    assert!(transport.sent().iter().any(|f| matches!(
        f,
        Frame::Cancel(CancelTarget::Stream {
            request_id: 8,
            stream_id: 4
        })
    )));
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Stream {
        request_id: 8,
        stream_id: 4,
    }));
    timeout(Duration::from_secs(1), async {
        loop {
            match req.reply(vec![]).await {
                Ok(()) => break,
                Err(Error::InvalidOperation("stream cancellation is awaiting acknowledgment")) => {
                    tokio::task::yield_now().await
                }
                Err(error) => panic!("unexpected reply result: {error}"),
            }
        }
    })
    .await
    .unwrap();
    assert!(transport
        .sent()
        .iter()
        .any(|f| matches!(f,Frame::Reply(r) if r.request_id==8)));
    session.abort();
}

#[tokio::test]
async fn dropping_incoming_request_cancels_it() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(Frame::Request(RequestFrame {
        request_id: 19,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    drop(incoming.recv().await.unwrap());
    timeout(Duration::from_secs(1), async {
        loop {
            if transport.sent().iter().any(|frame| {
                matches!(
                    frame,
                    Frame::Cancel(CancelTarget::Request { request_id: 19 })
                )
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    session.abort();
}

#[tokio::test]
async fn unknown_cancel_ack_is_protocol_error() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Request {
        request_id: 77,
    }));
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Protocol(_)
    ));
}

#[tokio::test]
async fn blocked_writer_keeps_receive_progress_and_bounds_retries() {
    let transport = Arc::new(common::MockTransport::new());
    transport.block_sends();
    let (session, mut incoming) = Session::initiate(
        transport.clone(),
        SessionConfig {
            cancel_retry_interval: Duration::from_millis(5),
        },
    )
    .await
    .unwrap();
    session.notify(vec![1]).await.unwrap();
    transport.wait_send_started().await;
    transport.inject(Frame::Request(RequestFrame {
        request_id: 31,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    let request = incoming.recv().await.unwrap();
    request.cancel().await.unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;
    transport.release_sends();
    timeout(Duration::from_secs(1), async {
        loop {
            if transport
                .sent()
                .iter()
                .filter(|frame| {
                    matches!(
                        frame,
                        Frame::Cancel(CancelTarget::Request { request_id: 31 })
                    )
                })
                .count()
                >= 2
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Request {
        request_id: 31,
    }));
    tokio::time::sleep(Duration::from_millis(20)).await;
    let count = transport
        .sent()
        .iter()
        .filter(|frame| {
            matches!(
                frame,
                Frame::Cancel(CancelTarget::Request { request_id: 31 })
            )
        })
        .count();
    assert_eq!(count, 2, "one initial Cancel plus at most one queued retry");
    session.abort();
}

#[tokio::test]
async fn crossed_reply_is_discarded_until_request_cancel_ack_boundary() {
    let transport = Arc::new(common::MockTransport::new());
    transport.block_sends();
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let request = session.start_request(vec![]).await.unwrap();
    transport.wait_send_started().await;
    transport.inject(Frame::Cancel(CancelTarget::Request {
        request_id: request.id(),
    }));
    assert!(matches!(request.reply().await, Err(Error::Cancelled)));
    transport.inject(Frame::Reply(ezenki_rpc::ReplyFrame {
        request_id: request.id(),
        error: false,
        payload: vec![],
    }));
    tokio::task::yield_now().await;
    transport.release_sends();
    timeout(Duration::from_secs(1), async {
        loop {
            if transport.sent().iter().any(|frame| {
                matches!(
                    frame,
                    Frame::CancelAcknowledged(CancelTarget::Request { request_id: 0 })
                )
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    transport.inject(Frame::Reply(ezenki_rpc::ReplyFrame {
        request_id: request.id(),
        error: false,
        payload: vec![],
    }));
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Protocol(_)
    ));
}

#[tokio::test]
async fn incoming_receiver_drop_cancels_future_requests_without_disabling_outgoing() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    drop(incoming);
    transport.inject(Frame::Request(RequestFrame {
        request_id: 51,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    timeout(Duration::from_secs(1), async {
        loop {
            if transport.sent().iter().any(|frame| {
                matches!(
                    frame,
                    Frame::Cancel(CancelTarget::Request { request_id: 51 })
                )
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(session.start_request(vec![]).await.unwrap().id(), 0);
    session.abort();
}

#[tokio::test]
async fn dropped_outgoing_handle_does_not_cancel_request() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    drop(session.start_request(vec![]).await.unwrap());
    tokio::task::yield_now().await;
    assert!(transport
        .sent()
        .iter()
        .all(|frame| !matches!(frame, Frame::Cancel(_))));
    session.abort();
}

#[tokio::test]
async fn stream_data_is_discarded_before_ack_and_rejected_after() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(Frame::Request(RequestFrame {
        request_id: 63,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    transport.inject(Frame::Stream(ezenki_rpc::StreamFrame {
        request_id: 63,
        stream_id: 4,
        start: true,
        end: false,
        payload: vec![1],
    }));
    let request = incoming.recv().await.unwrap();
    request.cancel_stream(4).await.unwrap();
    transport.inject(Frame::Stream(ezenki_rpc::StreamFrame {
        request_id: 63,
        stream_id: 4,
        start: false,
        end: false,
        payload: vec![2],
    }));
    tokio::task::yield_now().await;
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Stream {
        request_id: 63,
        stream_id: 4,
    }));
    timeout(Duration::from_secs(1), async {
        loop {
            match request.reply(vec![]).await {
                Ok(()) => break,
                Err(Error::InvalidOperation("stream cancellation is awaiting acknowledgment")) => {
                    tokio::task::yield_now().await
                }
                Err(error) => panic!("unexpected reply result: {error}"),
            }
        }
    })
    .await
    .unwrap();
    transport.inject(Frame::Stream(ezenki_rpc::StreamFrame {
        request_id: 63,
        stream_id: 4,
        start: false,
        end: true,
        payload: vec![3],
    }));
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Protocol(_)
    ));
}

#[tokio::test]
async fn duplicate_cancel_ack_is_known_until_request_id_reuse_then_rejected() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(Frame::Request(RequestFrame {
        request_id: 70,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    transport.inject(Frame::Stream(ezenki_rpc::StreamFrame {
        request_id: 70,
        stream_id: 3,
        start: true,
        end: true,
        payload: vec![],
    }));
    let mut request = incoming.recv().await.unwrap();
    request.recv_stream().await.unwrap();
    request.cancel_stream(3).await.unwrap();
    let target = CancelTarget::Stream {
        request_id: 70,
        stream_id: 3,
    };
    transport.inject(Frame::CancelAcknowledged(target));
    timeout(Duration::from_secs(1), async {
        loop {
            if request.reply(vec![]).await.is_ok() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    transport.inject(Frame::CancelAcknowledged(target));
    tokio::task::yield_now().await;
    transport.inject(Frame::Request(RequestFrame {
        request_id: 70,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    let _next = incoming.recv().await.unwrap();
    transport.inject(Frame::CancelAcknowledged(target));
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Protocol(_)
    ));
}

#[tokio::test]
async fn duplicate_remote_cancel_repeats_ack_without_reapplying() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let request = session.start_request(vec![]).await.unwrap();
    let target = CancelTarget::Request {
        request_id: request.id(),
    };
    transport.inject(Frame::Cancel(target));
    assert!(matches!(request.reply().await, Err(Error::Cancelled)));
    transport.inject(Frame::Cancel(target));
    timeout(Duration::from_secs(1), async {
        loop {
            if transport
                .sent()
                .iter()
                .filter(|frame| **frame == Frame::CancelAcknowledged(target))
                .count()
                >= 2
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!matches!(
        timeout(Duration::from_millis(10), session.closed()).await,
        Ok(Error::Protocol(_))
    ));
    session.abort();
}
