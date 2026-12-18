mod common;
use ezenki_rpc::{CancelTarget, Error, Frame, RequestFrame, Session, SessionConfig};
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

async fn wait_sent(transport: &common::MockTransport, expected: Frame) {
    timeout(Duration::from_secs(1), async {
        loop {
            if transport.sent().contains(&expected) {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn local_barrier_retires_in_flight_request_ids() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let outgoing = session.start_request(vec![1]).await.unwrap();
    transport.inject(Frame::Request(RequestFrame {
        request_id: 23,
        no_reply_or_streams: false,
        payload: vec![2],
    }));
    let incoming_operation = incoming.recv().await.unwrap();
    let caller = session.clone();
    let cancel = tokio::spawn(async move { caller.cancel().await });
    wait_sent(
        &transport,
        Frame::Cancel(CancelTarget::Session { cancel_id: 0 }),
    )
    .await;
    transport.inject(Frame::Request(RequestFrame {
        request_id: 22,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Session {
        cancel_id: 0,
    }));
    cancel.await.unwrap().unwrap();
    assert!(matches!(outgoing.reply().await, Err(Error::Cancelled)));
    assert!(matches!(
        incoming_operation.finished().await,
        Err(Error::Cancelled)
    ));
    assert_eq!(session.start_request(vec![]).await.unwrap().id(), 1);
    transport.inject(Frame::Request(RequestFrame {
        request_id: 22,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Protocol(_)
    ));
    assert!(matches!(incoming.recv().await, Err(Error::Protocol(_))));
}

#[tokio::test]
async fn duplicate_remote_session_cancel_does_not_cancel_new_request() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(Frame::Cancel(CancelTarget::Session { cancel_id: 0 }));
    wait_sent(
        &transport,
        Frame::CancelAcknowledged(CancelTarget::Session { cancel_id: 0 }),
    )
    .await;
    transport.inject(Frame::Request(RequestFrame {
        request_id: 5,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    let request = timeout(Duration::from_secs(1), incoming.recv())
        .await
        .unwrap()
        .unwrap();
    transport.inject(Frame::Cancel(CancelTarget::Session { cancel_id: 0 }));
    wait_sent(
        &transport,
        Frame::CancelAcknowledged(CancelTarget::Session { cancel_id: 0 }),
    )
    .await;
    request.reply(vec![7]).await.unwrap();
    assert!(transport
        .sent()
        .iter()
        .any(|frame| matches!(frame, Frame::Reply(reply) if reply.request_id == 5)));
    session.abort();
}

#[tokio::test]
async fn remote_session_cancel_terminates_both_directions_and_keeps_session_usable() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let outgoing = session.start_request(vec![1]).await.unwrap();
    transport.inject(Frame::Request(RequestFrame {
        request_id: 24,
        no_reply_or_streams: false,
        payload: vec![2],
    }));
    let incoming_operation = incoming.recv().await.unwrap();
    transport.inject(Frame::Cancel(CancelTarget::Session { cancel_id: 0 }));
    wait_sent(
        &transport,
        Frame::CancelAcknowledged(CancelTarget::Session { cancel_id: 0 }),
    )
    .await;
    assert!(matches!(outgoing.reply().await, Err(Error::Cancelled)));
    assert!(matches!(
        incoming_operation.finished().await,
        Err(Error::Cancelled)
    ));
    assert_eq!(session.start_request(vec![]).await.unwrap().id(), 1);
    session.abort();
}

#[tokio::test]
async fn remote_cancel_ack_precedes_new_local_request() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(Frame::Cancel(CancelTarget::Session { cancel_id: 0 }));
    transport.inject(Frame::Request(RequestFrame {
        request_id: 18,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    let _request = timeout(Duration::from_secs(1), incoming.recv())
        .await
        .unwrap()
        .unwrap();
    let outgoing = session.start_request(vec![]).await.unwrap();
    assert_eq!(outgoing.id(), 0);
    wait_sent(
        &transport,
        Frame::Request(RequestFrame {
            request_id: 0,
            no_reply_or_streams: false,
            payload: vec![],
        }),
    )
    .await;
    let sent = transport.sent();
    let ack_position = sent
        .iter()
        .position(|frame| {
            *frame == Frame::CancelAcknowledged(CancelTarget::Session { cancel_id: 0 })
        })
        .unwrap();
    let request_position = sent
        .iter()
        .position(|frame| {
            *frame
                == Frame::Request(RequestFrame {
                    request_id: 0,
                    no_reply_or_streams: false,
                    payload: vec![],
                })
        })
        .unwrap();
    assert!(ack_position < request_position);
    session.abort();
}

#[tokio::test]
async fn remote_session_cancel_closes_old_stream_discard_boundary_but_keeps_ack_history() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(Frame::Request(RequestFrame {
        request_id: 30,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    transport.inject(Frame::Stream(ezenki_rpc::StreamFrame {
        request_id: 30,
        stream_id: 3,
        start: true,
        end: false,
        payload: vec![1],
    }));
    let request = incoming.recv().await.unwrap();
    request.cancel_stream(3).await.unwrap();
    let target = CancelTarget::Stream {
        request_id: 30,
        stream_id: 3,
    };
    wait_sent(&transport, Frame::Cancel(target)).await;

    transport.inject(Frame::Cancel(CancelTarget::Session { cancel_id: 0 }));
    wait_sent(
        &transport,
        Frame::CancelAcknowledged(CancelTarget::Session { cancel_id: 0 }),
    )
    .await;
    transport.inject(Frame::CancelAcknowledged(target));
    transport.inject(Frame::Ping(Some(30)));
    wait_sent(&transport, Frame::Pong(Some(30))).await;
    transport.inject(Frame::Stream(ezenki_rpc::StreamFrame {
        request_id: 30,
        stream_id: 3,
        start: false,
        end: true,
        payload: vec![2],
    }));
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Protocol(_)
    ));
}

#[tokio::test]
async fn invalid_session_cancel_sequence_is_protocol_error() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(Frame::Cancel(CancelTarget::Session { cancel_id: 1 }));
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Protocol(_)
    ));
}

#[tokio::test]
async fn simultaneous_local_barriers_ack_independently() {
    let left_transport = Arc::new(common::MockTransport::new());
    let right_transport = Arc::new(common::MockTransport::new());
    let (left, _) = Session::initiate(left_transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let (right, _) = Session::initiate(right_transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let l = left.clone();
    let r = right.clone();
    let lc = tokio::spawn(async move { l.cancel().await });
    let rc = tokio::spawn(async move { r.cancel().await });
    wait_sent(
        &left_transport,
        Frame::Cancel(CancelTarget::Session { cancel_id: 0 }),
    )
    .await;
    wait_sent(
        &right_transport,
        Frame::Cancel(CancelTarget::Session { cancel_id: 0 }),
    )
    .await;
    left_transport.inject(Frame::CancelAcknowledged(CancelTarget::Session {
        cancel_id: 0,
    }));
    lc.await.unwrap().unwrap();
    assert_eq!(left.start_request(vec![]).await.unwrap().id(), 0);
    assert!(matches!(
        right.start_request(vec![]).await,
        Err(Error::SessionCancelling)
    ));
    right_transport.inject(Frame::CancelAcknowledged(CancelTarget::Session {
        cancel_id: 0,
    }));
    rc.await.unwrap().unwrap();
    assert_eq!(right.start_request(vec![]).await.unwrap().id(), 0);
    left.abort();
    right.abort();
}

#[tokio::test]
async fn broader_cancel_keeps_narrow_retry_but_closes_discard_boundary() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(
        transport.clone(),
        SessionConfig {
            cancel_retry_interval: Duration::from_millis(5),
        },
    )
    .await
    .unwrap();
    transport.inject(Frame::Request(RequestFrame {
        request_id: 41,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    transport.inject(Frame::Stream(ezenki_rpc::StreamFrame {
        request_id: 41,
        stream_id: 2,
        start: true,
        end: false,
        payload: vec![1],
    }));
    let request = incoming.recv().await.unwrap();
    request.cancel_stream(2).await.unwrap();
    let caller = session.clone();
    let cancel = tokio::spawn(async move { caller.cancel().await });
    wait_sent(
        &transport,
        Frame::Cancel(CancelTarget::Session { cancel_id: 0 }),
    )
    .await;
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Session {
        cancel_id: 0,
    }));
    cancel.await.unwrap().unwrap();
    timeout(Duration::from_secs(1), async {
        loop {
            if transport
                .sent()
                .iter()
                .filter(|frame| {
                    matches!(
                        frame,
                        Frame::Cancel(CancelTarget::Stream {
                            request_id: 41,
                            stream_id: 2
                        })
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
    transport.inject(Frame::Stream(ezenki_rpc::StreamFrame {
        request_id: 41,
        stream_id: 2,
        start: false,
        end: true,
        payload: vec![2],
    }));
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Protocol(_)
    ));
}

#[tokio::test]
async fn previous_session_ack_is_ignored_while_next_barrier_waits() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let caller = session.clone();
    let first = tokio::spawn(async move { caller.cancel().await });
    wait_sent(
        &transport,
        Frame::Cancel(CancelTarget::Session { cancel_id: 0 }),
    )
    .await;
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Session {
        cancel_id: 0,
    }));
    first.await.unwrap().unwrap();
    let caller = session.clone();
    let second = tokio::spawn(async move { caller.cancel().await });
    wait_sent(
        &transport,
        Frame::Cancel(CancelTarget::Session { cancel_id: 1 }),
    )
    .await;
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Session {
        cancel_id: 0,
    }));
    assert!(matches!(
        session.start_request(vec![]).await,
        Err(Error::SessionCancelling)
    ));
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Session {
        cancel_id: 1,
    }));
    second.await.unwrap().unwrap();
    session.abort();
}

#[tokio::test]
async fn abandoned_session_cancel_wait_does_not_poison_later_barrier() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let caller = session.clone();
    let first = tokio::spawn(async move { caller.cancel().await });
    wait_sent(
        &transport,
        Frame::Cancel(CancelTarget::Session { cancel_id: 0 }),
    )
    .await;
    first.abort();
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Session {
        cancel_id: 0,
    }));
    tokio::task::yield_now().await;
    let caller = session.clone();
    let second = tokio::spawn(async move { caller.cancel().await });
    wait_sent(
        &transport,
        Frame::Cancel(CancelTarget::Session { cancel_id: 1 }),
    )
    .await;
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Session {
        cancel_id: 1,
    }));
    second.await.unwrap().unwrap();
    session.abort();
}

#[tokio::test]
async fn local_session_cancel_purges_undelivered_incoming_requests() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(Frame::Request(RequestFrame {
        request_id: 11,
        no_reply_or_streams: false,
        payload: vec![1],
    }));
    let caller = session.clone();
    let cancel = tokio::spawn(async move { caller.cancel().await });
    wait_sent(
        &transport,
        Frame::Cancel(CancelTarget::Session { cancel_id: 0 }),
    )
    .await;
    transport.inject(Frame::CancelAcknowledged(CancelTarget::Session {
        cancel_id: 0,
    }));
    cancel.await.unwrap().unwrap();
    transport.inject(Frame::Request(RequestFrame {
        request_id: 12,
        no_reply_or_streams: false,
        payload: vec![2],
    }));
    let next = timeout(Duration::from_secs(1), incoming.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.id(), 12);
    session.abort();
}
