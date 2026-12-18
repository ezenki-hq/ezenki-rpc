mod common;
use ezenki_rpc::{Error, Session, SessionConfig};
use tokio::time::{timeout, Duration};

#[tokio::test]
async fn peers_can_make_simultaneous_requests_with_equal_ids() {
    let (ta, tb) = common::PairTransport::pair();
    let (a, mut ain) = Session::initiate(ta, SessionConfig::default())
        .await
        .unwrap();
    let (b, mut bin) = Session::initiate(tb, SessionConfig::default())
        .await
        .unwrap();
    let ao = a.start_request(b"a".to_vec()).await.unwrap();
    let bo = b.start_request(b"b".to_vec()).await.unwrap();
    assert_eq!((ao.id(), bo.id()), (0, 0));
    let ar = timeout(Duration::from_secs(1), ain.recv())
        .await
        .unwrap()
        .unwrap();
    let br = timeout(Duration::from_secs(1), bin.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ar.payload(), b"b");
    assert_eq!(br.payload(), b"a");
    ar.reply(b"reply-b".to_vec()).await.unwrap();
    br.reply(b"reply-a".to_vec()).await.unwrap();
    assert_eq!(ao.reply().await.unwrap(), b"reply-a");
    assert_eq!(bo.reply().await.unwrap(), b"reply-b");
    a.abort();
    b.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn symmetric_request_reply_runs_on_multithread_runtime() {
    let (ta, tb) = common::PairTransport::pair();
    let (a, _) = Session::initiate(ta, SessionConfig::default())
        .await
        .unwrap();
    let (b, mut incoming) = Session::initiate(tb, SessionConfig::default())
        .await
        .unwrap();
    let caller = tokio::spawn(async move { a.call(b"multithread".to_vec()).await });
    let request = timeout(Duration::from_secs(1), incoming.recv())
        .await
        .unwrap()
        .unwrap();
    request.reply(b"ok".to_vec()).await.unwrap();
    assert_eq!(caller.await.unwrap().unwrap(), b"ok");
    b.abort();
}

#[tokio::test]
async fn application_error_reply_keeps_payload() {
    let (ta, tb) = common::PairTransport::pair();
    let (a, _ain) = Session::initiate(ta, SessionConfig::default())
        .await
        .unwrap();
    let (_b, mut bin) = Session::initiate(tb, SessionConfig::default())
        .await
        .unwrap();
    let req = a.start_request(vec![]).await.unwrap();
    bin.recv()
        .await
        .unwrap()
        .reply_error(b"bad".to_vec())
        .await
        .unwrap();
    assert!(matches!(req.reply().await, Err(Error::Application(bytes)) if bytes == b"bad"));
    a.abort();
}

#[tokio::test]
async fn incoming_finished_reports_reply_completion() {
    let (ta, tb) = common::PairTransport::pair();
    let (sender, _) = Session::initiate(ta, SessionConfig::default())
        .await
        .unwrap();
    let (_receiver, mut requests) = Session::initiate(tb, SessionConfig::default())
        .await
        .unwrap();
    let out = sender.start_request(vec![1]).await.unwrap();
    let request = requests.recv().await.unwrap();
    assert!(timeout(Duration::from_millis(1), out.reply())
        .await
        .is_err());
    request.reply(vec![2]).await.unwrap();
    request.finished().await.unwrap();
    request.finished().await.unwrap();
    assert_eq!(out.reply().await.unwrap(), vec![2]);
    assert_eq!(out.reply().await.unwrap(), vec![2]);
    sender.abort();
}

#[tokio::test]
async fn large_opaque_payload_round_trips_without_core_limit() {
    let (ta, tb) = common::PairTransport::pair();
    let (a, _) = Session::initiate(ta, SessionConfig::default())
        .await
        .unwrap();
    let (b, mut incoming) = Session::initiate(tb, SessionConfig::default())
        .await
        .unwrap();
    let payload = (0..=255).cycle().take(65_536).collect::<Vec<u8>>();
    let expected = payload.clone();
    let caller = tokio::spawn(async move { a.call(payload).await });
    let request = incoming.recv().await.unwrap();
    assert_eq!(request.payload(), expected);
    request.reply(expected.clone()).await.unwrap();
    assert_eq!(caller.await.unwrap().unwrap(), expected);
    b.abort();
}

#[tokio::test]
async fn peer_can_make_nested_call_while_handling_request() {
    let (ta, tb) = common::PairTransport::pair();
    let (a, mut a_incoming) = Session::initiate(ta, SessionConfig::default())
        .await
        .unwrap();
    let (b, mut b_incoming) = Session::initiate(tb, SessionConfig::default())
        .await
        .unwrap();
    let original = tokio::spawn({
        let a = a.clone();
        async move { a.call(b"outer".to_vec()).await }
    });
    let outer = b_incoming.recv().await.unwrap();
    assert_eq!(outer.payload(), b"outer");
    let inner_call = tokio::spawn({
        let b = b.clone();
        async move { b.call(b"inner".to_vec()).await }
    });
    let inner = a_incoming.recv().await.unwrap();
    assert_eq!(inner.payload(), b"inner");
    inner.reply(b"inner reply".to_vec()).await.unwrap();
    assert_eq!(inner_call.await.unwrap().unwrap(), b"inner reply");
    outer.reply(b"outer reply".to_vec()).await.unwrap();
    assert_eq!(original.await.unwrap().unwrap(), b"outer reply");
    a.abort();
    b.abort();
}

#[tokio::test]
async fn notifications_are_delivered_without_request_lifecycle() {
    let transport = std::sync::Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(ezenki_rpc::Frame::Request(ezenki_rpc::RequestFrame {
        request_id: 10,
        no_reply_or_streams: true,
        payload: b"notice".to_vec(),
    }));
    let mut notification = incoming.recv().await.unwrap();
    assert!(notification.no_reply_or_streams());
    assert_eq!(notification.payload(), b"notice");
    assert!(matches!(
        notification.reply(vec![]).await,
        Err(Error::InvalidOperation(_))
    ));
    assert!(matches!(
        notification.recv_stream().await,
        Err(Error::InvalidOperation(_))
    ));
    assert!(matches!(
        notification.cancel().await,
        Err(Error::InvalidOperation(_))
    ));
    assert!(matches!(
        notification.cancel_stream(1).await,
        Err(Error::InvalidOperation(_))
    ));
    assert!(notification.finished().await.is_ok());
    drop(notification);
    assert!(transport.sent().iter().all(|frame| !matches!(
        frame,
        ezenki_rpc::Frame::Cancel(_) | ezenki_rpc::Frame::Reply(_)
    )));
    session.abort();
}

#[tokio::test]
async fn notification_id_can_overlap_opposite_direction_request() {
    let transport = std::sync::Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let outgoing = session.start_request(b"outgoing".to_vec()).await.unwrap();
    assert_eq!(outgoing.id(), 0);
    transport.inject(ezenki_rpc::Frame::Request(ezenki_rpc::RequestFrame {
        request_id: 0,
        no_reply_or_streams: true,
        payload: b"incoming notification".to_vec(),
    }));
    let notification = incoming.recv().await.unwrap();
    assert_eq!(notification.payload(), b"incoming notification");
    assert!(notification.no_reply_or_streams());
    transport.inject(ezenki_rpc::Frame::Reply(ezenki_rpc::ReplyFrame {
        request_id: 0,
        error: false,
        payload: b"reply".to_vec(),
    }));
    assert_eq!(outgoing.reply().await.unwrap(), b"reply");
    session.abort();
}

#[tokio::test]
async fn incoming_cancel_does_not_discard_opposite_direction_reply() {
    let transport = std::sync::Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let outgoing = session.start_request(vec![]).await.unwrap();
    assert_eq!(outgoing.id(), 0);
    transport.inject(ezenki_rpc::Frame::Request(ezenki_rpc::RequestFrame {
        request_id: 0,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    let request = incoming.recv().await.unwrap();
    request.cancel().await.unwrap();
    timeout(Duration::from_secs(1), async {
        loop {
            if transport.sent().contains(&ezenki_rpc::Frame::Cancel(
                ezenki_rpc::CancelTarget::Request { request_id: 0 },
            )) {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    transport.inject(ezenki_rpc::Frame::Reply(ezenki_rpc::ReplyFrame {
        request_id: 0,
        error: false,
        payload: b"opposite direction".to_vec(),
    }));
    assert_eq!(
        timeout(Duration::from_secs(1), outgoing.reply())
            .await
            .unwrap()
            .unwrap(),
        b"opposite direction"
    );
    transport.inject(ezenki_rpc::Frame::CancelAcknowledged(
        ezenki_rpc::CancelTarget::Request { request_id: 0 },
    ));
    session.abort();
}

#[tokio::test]
async fn duplicate_active_notification_id_is_a_protocol_error() {
    for second_is_notification in [false, true] {
        let transport = std::sync::Arc::new(common::MockTransport::new());
        let (session, mut incoming) =
            Session::initiate(transport.clone(), SessionConfig::default())
                .await
                .unwrap();
        transport.inject(ezenki_rpc::Frame::Request(ezenki_rpc::RequestFrame {
            request_id: 9,
            no_reply_or_streams: false,
            payload: vec![],
        }));
        let _active = incoming.recv().await.unwrap();
        transport.inject(ezenki_rpc::Frame::Request(ezenki_rpc::RequestFrame {
            request_id: 9,
            no_reply_or_streams: second_is_notification,
            payload: vec![],
        }));
        assert!(matches!(
            timeout(Duration::from_secs(1), session.closed())
                .await
                .unwrap(),
            Error::Protocol(_)
        ));
    }
}

#[tokio::test]
async fn cancelled_incoming_receive_keeps_the_next_request() {
    let transport = std::sync::Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    {
        let receive = incoming.recv();
        tokio::pin!(receive);
        tokio::select! {
            _result = &mut receive => panic!("unexpected receive result"),
            _ = tokio::task::yield_now() => {},
        }
    }
    transport.inject(ezenki_rpc::Frame::Request(ezenki_rpc::RequestFrame {
        request_id: 11,
        no_reply_or_streams: false,
        payload: b"retained".to_vec(),
    }));
    let request = timeout(Duration::from_secs(1), incoming.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(request.payload(), b"retained");
    request.reply(vec![]).await.unwrap();
    session.abort();
}

#[tokio::test]
async fn old_incoming_handle_drop_does_not_cancel_reused_request_id() {
    let transport = std::sync::Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(ezenki_rpc::Frame::Request(ezenki_rpc::RequestFrame {
        request_id: 3,
        no_reply_or_streams: false,
        payload: vec![1],
    }));
    let old = incoming.recv().await.unwrap();
    old.reply(vec![]).await.unwrap();
    transport.inject(ezenki_rpc::Frame::Request(ezenki_rpc::RequestFrame {
        request_id: 3,
        no_reply_or_streams: false,
        payload: vec![2],
    }));
    let new = incoming.recv().await.unwrap();
    drop(old);
    new.reply(vec![]).await.unwrap();
    assert!(transport.sent().iter().all(|frame| !matches!(
        frame,
        ezenki_rpc::Frame::Cancel(ezenki_rpc::CancelTarget::Request { request_id: 3 })
    )));
    session.abort();
}

#[tokio::test]
async fn unmatched_reply_is_a_protocol_error() {
    let transport = std::sync::Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(ezenki_rpc::Frame::Reply(ezenki_rpc::ReplyFrame {
        request_id: 4,
        error: false,
        payload: vec![],
    }));
    assert!(matches!(
        tokio::time::timeout(std::time::Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Protocol(_)
    ));
}

#[tokio::test]
async fn duplicate_reply_is_a_protocol_error() {
    let transport = std::sync::Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let outgoing = session.start_request(vec![]).await.unwrap();
    transport.inject(ezenki_rpc::Frame::Reply(ezenki_rpc::ReplyFrame {
        request_id: outgoing.id(),
        error: false,
        payload: vec![],
    }));
    outgoing.reply().await.unwrap();
    transport.inject(ezenki_rpc::Frame::Reply(ezenki_rpc::ReplyFrame {
        request_id: outgoing.id(),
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
