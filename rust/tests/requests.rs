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
    let notification = incoming.recv().await.unwrap();
    assert!(notification.no_reply_or_streams());
    assert_eq!(notification.payload(), b"notice");
    assert!(matches!(
        notification.reply(vec![]).await,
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
