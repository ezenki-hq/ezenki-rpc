mod common;
use ezenki_rpc::{Error, Frame, Session, SessionConfig};
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

#[tokio::test]
async fn optional_ping_ids_are_distinct_and_pong_is_automatic() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    for id in [None, Some(0), Some(42)] {
        let s = session.clone();
        let ping = tokio::spawn(async move { s.ping(id).await });
        timeout(Duration::from_secs(1), async {
            loop {
                if transport.sent().contains(&Frame::Ping(id)) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        transport.inject(Frame::Pong(id));
        ping.await.unwrap().unwrap();
    }
    transport.inject(Frame::Ping(None));
    timeout(Duration::from_secs(1), async {
        loop {
            if transport.sent().contains(&Frame::Pong(None)) {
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
async fn unmatched_pong_is_a_protocol_error() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(Frame::Pong(Some(9)));
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Protocol(_)
    ));
}

#[tokio::test]
async fn receive_failure_releases_pending_ping_and_reply_waiters() {
    let transport = std::sync::Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let outgoing = session.start_request(vec![]).await.unwrap();
    let reply_wait = tokio::spawn(async move { outgoing.reply().await });
    let caller = session.clone();
    let ping_wait = tokio::spawn(async move { caller.ping(Some(27)).await });
    timeout(Duration::from_secs(1), async {
        loop {
            if transport.sent().contains(&Frame::Ping(Some(27))) {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    transport.fail_receive(std::io::ErrorKind::ConnectionReset);
    assert!(matches!(
        timeout(Duration::from_secs(1), reply_wait)
            .await
            .unwrap()
            .unwrap(),
        Err(Error::Transport {
            operation: ezenki_rpc::TransportOperation::Receive,
            ..
        })
    ));
    assert!(matches!(
        timeout(Duration::from_secs(1), ping_wait)
            .await
            .unwrap()
            .unwrap(),
        Err(Error::Transport {
            operation: ezenki_rpc::TransportOperation::Receive,
            ..
        })
    ));
}

#[tokio::test]
async fn dropped_ping_wait_keeps_identifier_reserved_until_pong() {
    let transport = Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let caller = session.clone();
    let ping = tokio::spawn(async move { caller.ping(Some(5)).await });
    timeout(Duration::from_secs(1), async {
        loop {
            if transport.sent().contains(&Frame::Ping(Some(5))) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    ping.abort();
    assert!(matches!(
        session.ping(Some(5)).await,
        Err(Error::InvalidOperation(_))
    ));
    let caller = session.clone();
    let independent = tokio::spawn(async move { caller.ping(Some(6)).await });
    timeout(Duration::from_secs(1), async {
        loop {
            if transport.sent().contains(&Frame::Ping(Some(6))) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    transport.inject(Frame::Pong(Some(6)));
    independent.await.unwrap().unwrap();
    transport.inject(Frame::Pong(Some(5)));
    let mut next = None;
    timeout(Duration::from_secs(1), async {
        'attempts: loop {
            let caller = session.clone();
            let attempt = tokio::spawn(async move { caller.ping(Some(5)).await });
            loop {
                if transport
                    .sent()
                    .iter()
                    .filter(|frame| **frame == Frame::Ping(Some(5)))
                    .count()
                    >= 2
                {
                    next = Some(attempt);
                    break 'attempts;
                }
                if attempt.is_finished() {
                    assert!(matches!(
                        attempt.await.unwrap(),
                        Err(Error::InvalidOperation(_))
                    ));
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
    })
    .await
    .unwrap();
    transport.inject(Frame::Pong(Some(5)));
    next.unwrap().await.unwrap().unwrap();
    session.abort();
}
