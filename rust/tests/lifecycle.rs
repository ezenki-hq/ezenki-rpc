mod common;
use ezenki_rpc::{CloseFrame, Error, Session, SessionConfig, TransportOperation};
use std::{error::Error as StdError, sync::Arc, time::Duration};
use tokio::time::timeout;

#[tokio::test]
async fn initiation_calls_adapter_once_without_sending_protocol_frames() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    assert_eq!(transport.initiate_count(), 1);
    assert!(transport.sent().is_empty());
    session.abort();
}

#[tokio::test]
async fn zero_cancel_retry_interval_is_rejected_before_initiation() {
    let transport = Arc::new(common::MockTransport::new());
    assert!(matches!(
        Session::initiate(
            transport.clone(),
            SessionConfig {
                cancel_retry_interval: Duration::ZERO,
            },
        )
        .await,
        Err(Error::InvalidOperation(_))
    ));
    assert_eq!(transport.initiate_count(), 0);
    assert_eq!(transport.close_count(), 0);
}

#[tokio::test]
async fn initiation_failure_preserves_source_and_closes_transport() {
    let transport = Arc::new(common::MockTransport::new());
    transport.fail_initiate(std::io::ErrorKind::ConnectionRefused);
    let error = match Session::initiate(transport.clone(), SessionConfig::default()).await {
        Ok(_) => panic!("initiation unexpectedly succeeded"),
        Err(error) => error,
    };
    assert!(matches!(
        &error,
        Error::Transport {
            operation: TransportOperation::Initiate,
            ..
        }
    ));
    assert_eq!(
        error
            .source()
            .unwrap()
            .source()
            .unwrap()
            .downcast_ref::<std::io::Error>()
            .unwrap()
            .kind(),
        std::io::ErrorKind::ConnectionRefused
    );
    assert_eq!(transport.close_count(), 1);
}

#[tokio::test]
async fn send_failure_fans_out_to_pending_call_and_closed_observer() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.fail_next_send(std::io::ErrorKind::BrokenPipe);
    let request = session.start_request(vec![]).await.unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(1), request.reply())
            .await
            .unwrap(),
        Err(Error::Transport {
            operation: TransportOperation::Send,
            ..
        })
    ));
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Transport {
            operation: TransportOperation::Send,
            ..
        }
    ));
}

#[tokio::test]
async fn receive_failure_is_reported_by_closed() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.fail_receive(std::io::ErrorKind::ConnectionReset);
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Transport {
            operation: TransportOperation::Receive,
            ..
        }
    ));
}

#[tokio::test]
async fn graceful_close_sends_final_frame_and_closes_transport() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let frame = CloseFrame {
        code: 3,
        error: false,
        payload: b"done".to_vec(),
    };
    session.close(frame.clone()).await.unwrap();
    assert!(transport
        .sent()
        .iter()
        .any(|item| item == &ezenki_rpc::Frame::Close(frame.clone())));
    assert_eq!(transport.close_count(), 1);
}

#[tokio::test]
async fn dropped_close_wait_keeps_final_frame_after_started_send() {
    let transport = Arc::new(common::MockTransport::new());
    transport.block_sends();
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    session.notify(vec![1]).await.unwrap();
    transport.wait_send_started().await;
    let close_frame = CloseFrame {
        code: 0,
        error: false,
        payload: b"last".to_vec(),
    };
    let expected_close = close_frame.clone();
    let closer = session.clone();
    let close_wait = tokio::spawn(async move { closer.close(close_frame.clone()).await });
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Closed { frame: Some(_), .. }
    ));
    close_wait.abort();
    assert!(transport.sent().is_empty());
    transport.release_sends();
    timeout(Duration::from_secs(1), async {
        loop {
            if transport.close_count() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let sent = transport.sent();
    assert!(
        matches!(sent.as_slice(), [ezenki_rpc::Frame::Request(_), ezenki_rpc::Frame::Close(frame)] if frame == &expected_close)
    );
}

#[tokio::test]
async fn dropping_pending_initiation_closes_transport() {
    let transport = Arc::new(common::MockTransport::new());
    transport.block_initiation();
    let mut initiation = Box::pin(Session::initiate(
        transport.clone(),
        SessionConfig::default(),
    ));
    tokio::select! {
        _ = transport.wait_initiation_started() => {},
        _result = &mut initiation => panic!("initiation unexpectedly completed"),
    }
    drop(initiation);
    assert_eq!(transport.close_count(), 1);
}

#[tokio::test]
async fn last_request_handle_keeps_session_alive_until_dropped() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let request = session.start_request(vec![]).await.unwrap();
    drop(session);
    drop(incoming);
    assert_eq!(transport.close_count(), 0);
    drop(request);
    assert_eq!(transport.close_count(), 1);
}

#[tokio::test]
async fn queued_incoming_records_do_not_keep_session_owner_alive() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(ezenki_rpc::Frame::Request(ezenki_rpc::RequestFrame {
        request_id: 45,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    transport.inject(ezenki_rpc::Frame::Ping(Some(45)));
    timeout(Duration::from_secs(1), async {
        loop {
            if transport
                .sent()
                .contains(&ezenki_rpc::Frame::Pong(Some(45)))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(session);
    drop(incoming);
    timeout(Duration::from_secs(1), async {
        loop {
            if transport.close_count() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn abort_interrupts_a_blocked_graceful_close() {
    let transport = Arc::new(common::MockTransport::new());
    transport.block_sends();
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    session.notify(vec![]).await.unwrap();
    transport.wait_send_started().await;
    let closer = session.clone();
    let close = tokio::spawn(async move {
        closer
            .close(CloseFrame {
                code: 0,
                error: false,
                payload: vec![],
            })
            .await
    });
    tokio::task::yield_now().await;
    close.abort();
    session.abort();
    transport.release_sends();
    assert!(timeout(Duration::from_secs(1), async {
        loop {
            if transport.close_count() > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok());
    assert!(!transport
        .sent()
        .iter()
        .any(|frame| matches!(frame, ezenki_rpc::Frame::Close(_))));
}

#[tokio::test]
async fn close_operation_failure_is_returned() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.fail_close(std::io::ErrorKind::PermissionDenied);
    let error = session
        .close(CloseFrame {
            code: 1,
            error: false,
            payload: vec![],
        })
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Transport {
            operation: TransportOperation::Close,
            ..
        }
    ));
    assert_eq!(
        error
            .source()
            .unwrap()
            .source()
            .unwrap()
            .downcast_ref::<std::io::Error>()
            .unwrap()
            .kind(),
        std::io::ErrorKind::PermissionDenied
    );
    for _ in 0..2 {
        assert!(matches!(
            timeout(Duration::from_secs(1), session.closed())
                .await
                .unwrap(),
            Error::Closed {
                frame: Some(_),
                cause: None
            }
        ));
    }
}

#[tokio::test]
async fn remote_close_interrupts_blocked_writer_without_followup_frames() {
    let transport = Arc::new(common::MockTransport::new());
    transport.block_sends();
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    session.notify(vec![1]).await.unwrap();
    transport.wait_send_started().await;
    transport.inject(ezenki_rpc::Frame::Close(CloseFrame {
        code: 4,
        error: true,
        payload: vec![],
    }));
    let close_error = timeout(Duration::from_secs(1), session.closed())
        .await
        .unwrap();
    assert!(
        matches!(close_error, Error::Closed { frame: Some(_), .. }),
        "unexpected terminal error: {close_error:?}"
    );
    transport.release_sends();
    tokio::task::yield_now().await;
    assert!(transport.sent().is_empty());
}

#[tokio::test]
async fn terminal_transport_error_reaches_incoming_receive_and_finished_waits() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.fail_receive(std::io::ErrorKind::ConnectionReset);
    assert!(matches!(
        timeout(Duration::from_secs(1), incoming.recv())
            .await
            .unwrap(),
        Err(Error::Transport {
            operation: TransportOperation::Receive,
            ..
        })
    ));
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Transport {
            operation: TransportOperation::Receive,
            ..
        }
    ));

    let transport = Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(ezenki_rpc::Frame::Request(ezenki_rpc::RequestFrame {
        request_id: 44,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    let request = incoming.recv().await.unwrap();
    let failed = request.finished();
    transport.fail_receive(std::io::ErrorKind::ConnectionReset);
    assert!(matches!(
        timeout(Duration::from_secs(1), failed).await.unwrap(),
        Err(Error::Transport {
            operation: TransportOperation::Receive,
            ..
        })
    ));
    session.abort();
}
