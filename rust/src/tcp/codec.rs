use crate::{
    CancelTarget, CloseFrame, Frame, ProtocolError, ReplyFrame, RequestFrame, StreamFrame,
    TransportError,
};
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt};
fn invalid(msg: &'static str) -> TransportError {
    TransportError::new(io::Error::new(io::ErrorKind::InvalidInput, msg))
}
fn protocol(msg: &'static str) -> TransportError {
    TransportError::new(ProtocolError { reason: msg.into() })
}
fn put16(b: &mut Vec<u8>, n: u16) {
    b.extend_from_slice(&n.to_be_bytes())
}
fn payload_frame(h: u8, fields: &[u16], p: &[u8]) -> Result<Vec<u8>, TransportError> {
    if p.len() > 65535 {
        return Err(invalid("payload exceeds 65535 bytes"));
    }
    let mut b = vec![h];
    for x in fields {
        put16(&mut b, *x)
    }
    put16(&mut b, p.len() as u16);
    b.extend_from_slice(p);
    Ok(b)
}
fn valid_close(c: u8, e: bool) -> bool {
    if c == 0 {
        !e
    } else if (2..=5).contains(&c) {
        e
    } else {
        c == 1 || c >= 128
    }
}
pub(super) fn encode(f: &Frame) -> Result<Vec<u8>, TransportError> {
    match f {
        Frame::Request(v) => payload_frame(
            0x10 | u8::from(v.no_reply_or_streams),
            &[v.request_id],
            &v.payload,
        ),
        Frame::Reply(v) => payload_frame(0x20 | u8::from(v.error), &[v.request_id], &v.payload),
        Frame::Stream(v) => payload_frame(
            0x30 | u8::from(v.start) | (u8::from(v.end) << 1),
            &[v.request_id, v.stream_id],
            &v.payload,
        ),
        Frame::Cancel(t) | Frame::CancelAcknowledged(t) => {
            let ack = matches!(f, Frame::CancelAcknowledged(_));
            let base = if ack { 0x50 } else { 0x40 };
            match t {
                CancelTarget::Request { request_id } => {
                    let mut b = vec![base | 1];
                    put16(&mut b, *request_id);
                    Ok(b)
                }
                CancelTarget::Stream {
                    request_id,
                    stream_id,
                } => {
                    let mut b = vec![base | 2];
                    put16(&mut b, *request_id);
                    put16(&mut b, *stream_id);
                    Ok(b)
                }
                CancelTarget::Session { cancel_id } => {
                    let mut b = vec![base | 4];
                    put16(&mut b, *cancel_id);
                    Ok(b)
                }
            }
        }
        Frame::Close(v) => {
            if !valid_close(v.code, v.error) {
                return Err(invalid("invalid Close code/error"));
            }
            if v.payload.len() > 65535 {
                return Err(invalid("payload exceeds 65535 bytes"));
            }
            let mut b = vec![0x60 | u8::from(v.error), v.code];
            put16(&mut b, v.payload.len() as u16);
            b.extend_from_slice(&v.payload);
            Ok(b)
        }
        Frame::Ping(id) | Frame::Pong(id) => {
            let pong = matches!(f, Frame::Pong(_));
            let mut b = vec![(if pong { 0x80 } else { 0x70 }) | u8::from(id.is_some())];
            if let Some(id) = id {
                put16(&mut b, *id)
            }
            Ok(b)
        }
    }
}
async fn read_exact<R: AsyncRead + Unpin>(r: &mut R, n: usize) -> Result<Vec<u8>, TransportError> {
    let mut b = vec![0; n];
    if let Err(e) = r.read_exact(&mut b).await {
        return if e.kind() == io::ErrorKind::UnexpectedEof {
            Err(protocol("truncated frame"))
        } else {
            Err(TransportError::new(e))
        };
    }
    Ok(b)
}
async fn u16read<R: AsyncRead + Unpin>(r: &mut R) -> Result<u16, TransportError> {
    let b = read_exact(r, 2).await?;
    Ok(u16::from_be_bytes([b[0], b[1]]))
}
pub(super) async fn decode<R: AsyncRead + Unpin>(r: &mut R) -> Result<Frame, TransportError> {
    let mut h = [0];
    match r.read(&mut h).await {
        Ok(0) => {
            return Err(TransportError::new(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed",
            )))
        }
        Ok(_) => {}
        Err(e) => return Err(TransportError::new(e)),
    }
    let t = h[0] >> 4;
    let fl = h[0] & 15;
    match t {
        1 | 2 | 6 | 7 | 8 if fl <= 1 => {}
        3 if fl <= 3 => {}
        4 | 5 if fl == 1 || fl == 2 || fl == 4 => {}
        1..=8 => return Err(protocol("invalid frame flags")),
        _ => return Err(protocol("undefined frame type")),
    }
    Ok(match t {
        1 | 2 => {
            let id = u16read(r).await?;
            let n = u16read(r).await? as usize;
            let p = read_exact(r, n).await?;
            if t == 1 {
                Frame::Request(RequestFrame {
                    request_id: id,
                    no_reply_or_streams: fl == 1,
                    payload: p,
                })
            } else {
                Frame::Reply(ReplyFrame {
                    request_id: id,
                    error: fl == 1,
                    payload: p,
                })
            }
        }
        3 => {
            let id = u16read(r).await?;
            let sid = u16read(r).await?;
            let n = u16read(r).await? as usize;
            Frame::Stream(StreamFrame {
                request_id: id,
                stream_id: sid,
                start: fl & 1 != 0,
                end: fl & 2 != 0,
                payload: read_exact(r, n).await?,
            })
        }
        4 | 5 => {
            let a = u16read(r).await?;
            let target = match fl {
                1 => CancelTarget::Request { request_id: a },
                2 => CancelTarget::Stream {
                    request_id: a,
                    stream_id: u16read(r).await?,
                },
                _ => CancelTarget::Session { cancel_id: a },
            };
            if t == 4 {
                Frame::Cancel(target)
            } else {
                Frame::CancelAcknowledged(target)
            }
        }
        6 => {
            let c = read_exact(r, 1).await?[0];
            let n = u16read(r).await? as usize;
            let p = read_exact(r, n).await?;
            if !valid_close(c, fl == 1) {
                return Err(protocol("invalid Close code/error"));
            }
            Frame::Close(CloseFrame {
                code: c,
                error: fl == 1,
                payload: p,
            })
        }
        7 | 8 => {
            let id = if fl == 1 {
                Some(u16read(r).await?)
            } else {
                None
            };
            if t == 7 {
                Frame::Ping(id)
            } else {
                Frame::Pong(id)
            }
        }
        _ => return Err(protocol("invalid frame")),
    })
}
