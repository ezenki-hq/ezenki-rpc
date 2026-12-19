use super::codec::{decode, encode};
use crate::{CancelTarget, CloseFrame, Frame, ReplyFrame, RequestFrame, StreamFrame};
use std::io::Cursor;
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use tokio::runtime::Builder;
struct Fails;
impl tokio::io::AsyncRead for Fails {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Err(std::io::Error::new(
            std::io::ErrorKind::Other,
            "injected read failure",
        )))
    }
}
fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn number(s: &str) -> u16 {
    if s == "-" {
        0
    } else {
        s.parse().unwrap()
    }
}
fn expected(row: &[&str]) -> Frame {
    let flags = number(row[2]);
    let id = number(row[3]);
    let payload = if row[5] == "-" { vec![] } else { hex(row[5]) };
    match row[1] {
        "request" => Frame::Request(RequestFrame {
            request_id: id,
            no_reply_or_streams: flags == 1,
            payload,
        }),
        "reply" => Frame::Reply(ReplyFrame {
            request_id: id,
            error: flags == 1,
            payload,
        }),
        "stream" => Frame::Stream(StreamFrame {
            request_id: id,
            stream_id: number(row[4]),
            start: flags & 1 != 0,
            end: flags & 2 != 0,
            payload,
        }),
        "cancel" | "ack" => {
            let t = match flags {
                1 => CancelTarget::Request { request_id: id },
                2 => CancelTarget::Stream {
                    request_id: id,
                    stream_id: number(row[4]),
                },
                _ => CancelTarget::Session { cancel_id: id },
            };
            if row[1] == "cancel" {
                Frame::Cancel(t)
            } else {
                Frame::CancelAcknowledged(t)
            }
        }
        "close" => Frame::Close(CloseFrame {
            code: id as u8,
            error: flags == 1,
            payload,
        }),
        "ping" => Frame::Ping(if flags == 1 { Some(id) } else { None }),
        "pong" => Frame::Pong(if flags == 1 { Some(id) } else { None }),
        _ => panic!("kind"),
    }
}
#[test]
fn canonical_wire_vectors() {
    let rt = Builder::new_current_thread().build().unwrap();
    for row in include_str!("../../tests/fixtures/wire.tsv")
        .lines()
        .skip(1)
    {
        let fields: Vec<_> = row.split('\t').collect();
        let want = expected(&fields);
        let bytes = hex(fields[6]);
        assert_eq!(encode(&want).unwrap(), bytes, "{}", fields[0]);
        let mut input = Cursor::new([bytes.clone(), vec![0x70]].concat());
        let got = rt.block_on(decode(&mut input)).unwrap();
        assert_eq!(got, want, "{}", fields[0]);
        assert_eq!(input.position() as usize, bytes.len());
    }
}
#[test]
fn cancellation_ordering_wire_fixtures() {
    let rt = Builder::new_current_thread().build().unwrap();
    let mut steps = std::collections::HashMap::<&str, usize>::new();
    for row in include_str!("../../tests/fixtures/ordering.tsv")
        .lines()
        .skip(1)
    {
        let fields: Vec<_> = row.split('\t').collect();
        assert_eq!(fields.len(), 4);
        let step: usize = fields[1].parse().unwrap();
        let expected = steps.get(fields[0]).copied().unwrap_or(0) + 1;
        assert_eq!(step, expected, "{}", row);
        steps.insert(fields[0], step);
        let wire = hex(fields[3]);
        let frame = rt.block_on(decode(&mut Cursor::new(wire.clone()))).unwrap();
        assert_eq!(encode(&frame).unwrap(), wire, "{row}");
    }
    assert_eq!(steps.len(), 4);
}
#[test]
fn validates_headers_close_codes_and_payload_boundaries() {
    let rt = Builder::new_current_thread().build().unwrap();
    for h in 0u16..=255 {
        let typ = (h >> 4) as u8;
        let fl = (h & 15) as u8;
        let valid = match typ {
            1 | 2 | 6 | 7 | 8 => fl <= 1,
            3 => fl <= 3,
            4 | 5 => fl == 1 || fl == 2 || fl == 4,
            _ => false,
        };
        if !valid {
            let e = rt
                .block_on(decode(&mut Cursor::new(vec![h as u8])))
                .unwrap_err();
            assert!(
                std::error::Error::source(&e)
                    .unwrap()
                    .downcast_ref::<crate::ProtocolError>()
                    .is_some(),
                "header {h:02x}"
            );
        }
    }
    for c in 0u16..=255 {
        for err in [false, true] {
            let ok = c == 1 || c >= 128 || c == 0 && !err || (2..=5).contains(&c) && err;
            let f = Frame::Close(CloseFrame {
                code: c as u8,
                error: err,
                payload: vec![],
            });
            assert_eq!(encode(&f).is_ok(), ok, "close {c} {err}");
        }
    }
    for n in [0usize, 65535, 65536] {
        let frames = [
            Frame::Request(RequestFrame {
                request_id: 1,
                no_reply_or_streams: false,
                payload: vec![7; n],
            }),
            Frame::Reply(ReplyFrame {
                request_id: 1,
                error: false,
                payload: vec![7; n],
            }),
            Frame::Stream(StreamFrame {
                request_id: 1,
                stream_id: 2,
                start: true,
                end: false,
                payload: vec![7; n],
            }),
            Frame::Close(CloseFrame {
                code: 2,
                error: true,
                payload: vec![7; n],
            }),
        ];
        for f in frames {
            let encoded = encode(&f);
            assert_eq!(encoded.is_ok(), n <= 65535, "{f:?} size {n}");
            if let Ok(bytes) = encoded {
                let offset = match f {
                    Frame::Request(_) | Frame::Reply(_) => 3,
                    Frame::Stream(_) => 5,
                    Frame::Close(_) => 2,
                    _ => unreachable!(),
                };
                assert_eq!(
                    u16::from_be_bytes([bytes[offset], bytes[offset + 1]]) as usize,
                    n
                );
                let mut input = Cursor::new(bytes);
                assert_eq!(rt.block_on(decode(&mut input)).unwrap(), f);
            }
        }
    }
}
#[test]
fn truncation_is_protocol_error_and_clean_eof_is_io_error() {
    let rt = Builder::new_current_thread().build().unwrap();
    for row in include_str!("../../../tests/interop/wire.tsv")
        .lines()
        .skip(1)
    {
        let fields: Vec<_> = row.split('\t').collect();
        let wire = hex(fields[6]);
        for n in 1..wire.len() {
            let e = rt
                .block_on(decode(&mut Cursor::new(wire[..n].to_vec())))
                .unwrap_err();
            assert!(
                std::error::Error::source(&e)
                    .unwrap()
                    .downcast_ref::<crate::ProtocolError>()
                    .is_some(),
                "{} prefix {n}: {e}",
                fields[0]
            );
        }
        let mut with_trailing = Cursor::new([wire.clone(), vec![0x70]].concat());
        assert_eq!(
            rt.block_on(decode(&mut with_trailing)).unwrap(),
            expected(&fields)
        );
        assert_eq!(with_trailing.position() as usize, wire.len());
    }
    let e = rt.block_on(decode(&mut Cursor::new(vec![]))).unwrap_err();
    assert_eq!(
        std::error::Error::source(&e)
            .unwrap()
            .downcast_ref::<std::io::Error>()
            .unwrap()
            .kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn non_eof_read_failure_preserves_io_source() {
    let rt = Builder::new_current_thread().build().unwrap();
    let err = rt.block_on(decode(&mut Fails)).unwrap_err();
    let source = std::error::Error::source(&err)
        .unwrap()
        .downcast_ref::<std::io::Error>()
        .unwrap();
    assert_eq!(source.to_string(), "injected read failure");
}
