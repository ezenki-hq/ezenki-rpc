mod common;
use ezenki_rpc::{Error, Frame, Session, SessionConfig, StreamChunk, StreamFrame};
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
async fn stream_chunks_preserve_start_data_end_order() {
    let (ta, tb) = common::PairTransport::pair();
    let (a, _ain) = Session::initiate(ta, SessionConfig::default())
        .await
        .unwrap();
    let (_b, mut bin) = Session::initiate(tb, SessionConfig::default())
        .await
        .unwrap();
    let out = a.start_request(vec![]).await.unwrap();
    let mut input = bin.recv().await.unwrap();
    for (start, end, payload) in [
        (true, false, b"a".to_vec()),
        (false, false, b"b".to_vec()),
        (false, true, b"c".to_vec()),
    ] {
        out.send_stream(StreamChunk {
            stream_id: 7,
            start,
            end,
            payload: payload.clone(),
        })
        .await
        .unwrap();
        let got = timeout(Duration::from_secs(1), input.recv_stream())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (got.stream_id, got.start, got.end, got.payload),
            (7, start, end, payload)
        );
    }
    input.reply(vec![]).await.unwrap();
    out.reply().await.unwrap();
    a.abort();
}

#[tokio::test]
async fn invalid_stream_sequence_is_a_protocol_error() {
    let mock = std::sync::Arc::new(common::MockTransport::new());
    let (session, _incoming) = Session::initiate(mock.clone(), SessionConfig::default())
        .await
        .unwrap();
    mock.inject(Frame::Request(ezenki_rpc::RequestFrame {
        request_id: 9,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    mock.inject(Frame::Stream(StreamFrame {
        request_id: 9,
        stream_id: 1,
        start: false,
        end: false,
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
async fn duplicate_start_post_end_and_unknown_stream_are_protocol_errors() {
    let scenarios = [
        vec![Frame::Stream(StreamFrame {
            request_id: 9,
            stream_id: 1,
            start: true,
            end: true,
            payload: vec![],
        })],
        vec![
            Frame::Request(ezenki_rpc::RequestFrame {
                request_id: 9,
                no_reply_or_streams: true,
                payload: vec![],
            }),
            Frame::Stream(StreamFrame {
                request_id: 9,
                stream_id: 1,
                start: true,
                end: true,
                payload: vec![],
            }),
        ],
        vec![
            Frame::Request(ezenki_rpc::RequestFrame {
                request_id: 9,
                no_reply_or_streams: false,
                payload: vec![],
            }),
            Frame::Stream(StreamFrame {
                request_id: 9,
                stream_id: 1,
                start: true,
                end: false,
                payload: vec![],
            }),
            Frame::Stream(StreamFrame {
                request_id: 9,
                stream_id: 1,
                start: true,
                end: false,
                payload: vec![],
            }),
        ],
        vec![
            Frame::Request(ezenki_rpc::RequestFrame {
                request_id: 9,
                no_reply_or_streams: false,
                payload: vec![],
            }),
            Frame::Stream(StreamFrame {
                request_id: 9,
                stream_id: 1,
                start: true,
                end: true,
                payload: vec![],
            }),
            Frame::Stream(StreamFrame {
                request_id: 9,
                stream_id: 1,
                start: false,
                end: false,
                payload: vec![],
            }),
        ],
    ];
    for scenario in scenarios {
        let transport = std::sync::Arc::new(common::MockTransport::new());
        let (session, mut _incoming) =
            Session::initiate(transport.clone(), SessionConfig::default())
                .await
                .unwrap();
        for frame in scenario {
            transport.inject(frame);
        }
        assert!(matches!(
            timeout(Duration::from_secs(1), session.closed())
                .await
                .unwrap(),
            Error::Protocol(_)
        ));
    }
}

#[tokio::test]
async fn dropped_stream_wait_keeps_the_next_chunk() {
    let (ta, tb) = common::PairTransport::pair();
    let (a, _) = Session::initiate(ta, SessionConfig::default())
        .await
        .unwrap();
    let (_b, mut requests) = Session::initiate(tb, SessionConfig::default())
        .await
        .unwrap();
    let out = a.start_request(vec![]).await.unwrap();
    let mut input = requests.recv().await.unwrap();
    {
        let wait = input.recv_stream();
        tokio::pin!(wait);
        tokio::select! { _= &mut wait => panic!("unexpected stream"), _=tokio::task::yield_now()=>{} }
    }
    out.send_stream(StreamChunk {
        stream_id: 1,
        start: true,
        end: true,
        payload: b"one".to_vec(),
    })
    .await
    .unwrap();
    let got = timeout(Duration::from_secs(1), input.recv_stream())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((got.stream_id, got.payload), (1, b"one".to_vec()));
    input.reply(vec![]).await.unwrap();
    out.reply().await.unwrap();
    a.abort();
}

#[tokio::test]
async fn local_stream_misuse_is_rejected_without_ending_request() {
    let (ta, tb) = common::PairTransport::pair();
    let (a, _) = Session::initiate(ta, SessionConfig::default())
        .await
        .unwrap();
    let (_b, mut incoming) = Session::initiate(tb, SessionConfig::default())
        .await
        .unwrap();
    let outgoing = a.start_request(vec![]).await.unwrap();
    let mut request = incoming.recv().await.unwrap();
    assert!(matches!(
        outgoing
            .send_stream(StreamChunk {
                stream_id: 1,
                start: false,
                end: false,
                payload: vec![]
            })
            .await,
        Err(Error::InvalidOperation(_))
    ));
    outgoing
        .send_stream(StreamChunk {
            stream_id: 1,
            start: true,
            end: true,
            payload: vec![],
        })
        .await
        .unwrap();
    let chunk = request.recv_stream().await.unwrap();
    assert!(chunk.start && chunk.end && chunk.payload.is_empty());
    assert!(matches!(
        outgoing
            .send_stream(StreamChunk {
                stream_id: 1,
                start: true,
                end: true,
                payload: vec![]
            })
            .await,
        Err(Error::InvalidOperation(_))
    ));
    request.reply(vec![]).await.unwrap();
    outgoing.reply().await.unwrap();
    a.abort();
}

#[tokio::test]
async fn incoming_reply_waits_for_open_stream_to_terminate() {
    let transport = std::sync::Arc::new(common::MockTransport::new());
    let (session, mut incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(Frame::Request(ezenki_rpc::RequestFrame {
        request_id: 15,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    transport.inject(Frame::Stream(StreamFrame {
        request_id: 15,
        stream_id: 2,
        start: true,
        end: false,
        payload: vec![1],
    }));
    let mut request = incoming.recv().await.unwrap();
    request.recv_stream().await.unwrap();
    assert!(matches!(
        request.reply(vec![]).await,
        Err(Error::InvalidOperation(_))
    ));
    transport.inject(Frame::Stream(StreamFrame {
        request_id: 15,
        stream_id: 2,
        start: false,
        end: true,
        payload: vec![2],
    }));
    request.recv_stream().await.unwrap();
    request.reply(vec![]).await.unwrap();
    session.abort();
}

#[tokio::test]
async fn unread_streams_do_not_block_remote_close() {
    let transport = std::sync::Arc::new(common::MockTransport::new());
    let (session, _incoming) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    transport.inject(Frame::Request(ezenki_rpc::RequestFrame {
        request_id: 16,
        no_reply_or_streams: false,
        payload: vec![],
    }));
    for stream_id in 0..128 {
        transport.inject(Frame::Stream(StreamFrame {
            request_id: 16,
            stream_id,
            start: true,
            end: true,
            payload: vec![stream_id as u8],
        }));
    }
    let close = ezenki_rpc::CloseFrame {
        code: 0,
        error: false,
        payload: vec![],
    };
    transport.inject(Frame::Close(close.clone()));
    assert!(matches!(
        timeout(Duration::from_secs(1), session.closed())
            .await
            .unwrap(),
        Error::Closed { frame: Some(frame), .. } if frame == close
    ));
}

#[tokio::test]
async fn reply_from_peer_while_outgoing_stream_open_is_protocol_error() {
    let transport = std::sync::Arc::new(common::MockTransport::new());
    let (session, _) = Session::initiate(transport.clone(), SessionConfig::default())
        .await
        .unwrap();
    let outgoing = session.start_request(vec![]).await.unwrap();
    outgoing
        .send_stream(StreamChunk {
            stream_id: 4,
            start: true,
            end: false,
            payload: vec![1],
        })
        .await
        .unwrap();
    transport.inject(Frame::Reply(ezenki_rpc::ReplyFrame {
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
