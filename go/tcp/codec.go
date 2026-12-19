package tcp

import (
	"encoding/binary"
	"fmt"
	ezenki "github.com/ezenki-hq/ezenki-rpc/go"
	"io"
)

func localError(s string) error           { return fmt.Errorf("%w: %s", ezenki.ErrAPI, s) }
func protocolError(s string) error        { return &ezenki.ProtocolError{Reason: s} }
func appendU16(b []byte, n uint16) []byte { return binary.BigEndian.AppendUint16(b, n) }
func payloadFrame(header byte, fields []uint16, payload []byte) ([]byte, error) {
	if len(payload) > 65535 {
		return nil, localError("payload exceeds 65535 bytes")
	}
	b := []byte{header}
	for _, f := range fields {
		b = appendU16(b, f)
	}
	b = appendU16(b, uint16(len(payload)))
	return append(b, payload...), nil
}
func encodeFrame(f ezenki.Frame) ([]byte, error) {
	switch v := f.(type) {
	case *ezenki.Request:
		if v == nil {
			return nil, localError("nil Request")
		}
		flag := byte(0)
		if v.NoReplyOrStreams {
			flag = 1
		}
		return payloadFrame(0x10|flag, []uint16{v.RequestID}, v.Payload)
	case *ezenki.Reply:
		if v == nil {
			return nil, localError("nil Reply")
		}
		flag := byte(0)
		if v.Error {
			flag = 1
		}
		return payloadFrame(0x20|flag, []uint16{v.RequestID}, v.Payload)
	case *ezenki.Stream:
		if v == nil {
			return nil, localError("nil Stream")
		}
		flag := byte(0)
		if v.Start {
			flag |= 1
		}
		if v.End {
			flag |= 2
		}
		return payloadFrame(0x30|flag, []uint16{v.RequestID, v.StreamID}, v.Payload)
	case *ezenki.Cancel:
		if v == nil {
			return nil, localError("nil Cancel")
		}
		return encodeCancel(0x40, v.Target)
	case *ezenki.CancelAcknowledged:
		if v == nil {
			return nil, localError("nil CancelAcknowledged")
		}
		return encodeCancel(0x50, v.Target)
	case *ezenki.Close:
		if v == nil {
			return nil, localError("nil Close")
		}
		if !validClose(v.Code, v.Error) {
			return nil, localError("invalid Close code/error")
		}
		flag := byte(0)
		if v.Error {
			flag = 1
		}
		if len(v.Payload) > 65535 {
			return nil, localError("payload exceeds 65535 bytes")
		}
		b := []byte{0x60 | flag, v.Code}
		b = appendU16(b, uint16(len(v.Payload)))
		return append(b, v.Payload...), nil
	case *ezenki.Ping:
		if v == nil {
			return nil, localError("nil Ping")
		}
		return encodePing(0x70, v.HasID, v.ID)
	case *ezenki.Pong:
		if v == nil {
			return nil, localError("nil Pong")
		}
		return encodePing(0x80, v.HasID, v.ID)
	default:
		return nil, localError("unknown or nil frame")
	}
}
func validClose(code uint8, isErr bool) bool {
	if code == 0 {
		return !isErr
	}
	if code >= 2 && code <= 5 {
		return isErr
	}
	return code == 1 || code >= 128
}
func encodePing(typ byte, has bool, id uint16) ([]byte, error) {
	if !has {
		return []byte{typ}, nil
	}
	return appendU16([]byte{typ | 1}, id), nil
}
func encodeCancel(typ byte, t ezenki.CancelTarget) ([]byte, error) {
	switch v := t.(type) {
	case *ezenki.RequestTarget:
		if v != nil {
			return appendU16([]byte{typ | 1}, v.RequestID), nil
		}
	case *ezenki.StreamTarget:
		if v != nil {
			b := appendU16([]byte{typ | 2}, v.RequestID)
			return appendU16(b, v.StreamID), nil
		}
	case *ezenki.SessionTarget:
		if v != nil {
			return appendU16([]byte{typ | 4}, v.CancelID), nil
		}
	}
	return nil, localError("invalid cancellation target")
}
func decodeFrame(r io.Reader) (ezenki.Frame, error) {
	var h [1]byte
	n, e := io.ReadFull(r, h[:])
	if e != nil {
		if n == 0 && e == io.EOF {
			return nil, io.EOF
		}
		if e != io.EOF && e != io.ErrUnexpectedEOF {
			return nil, e
		}
		return nil, protocolError("truncated frame header")
	}
	t, fl := h[0]>>4, h[0]&15
	read := func(n int) ([]byte, error) {
		b := make([]byte, n)
		_, err := io.ReadFull(r, b)
		if err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil, protocolError("truncated frame")
			}
			return nil, err
		}
		return b, nil
	}
	u16 := func() (uint16, error) {
		b, e := read(2)
		if e != nil {
			return 0, e
		}
		return binary.BigEndian.Uint16(b), nil
	}
	lengthPayload := func() ([]byte, error) {
		n, e := u16()
		if e != nil {
			return nil, e
		}
		return read(int(n))
	}
	switch t {
	case 1, 2, 6, 7, 8:
		if fl > 1 {
			return nil, protocolError("reserved flags")
		}
	case 3:
		if fl&^byte(3) != 0 {
			return nil, protocolError("reserved Stream flags")
		}
	case 4, 5:
		if fl != 1 && fl != 2 && fl != 4 {
			return nil, protocolError("invalid cancellation flags")
		}
	default:
		return nil, protocolError("undefined frame type")
	}
	switch t {
	case 1, 2:
		id, e := u16()
		if e != nil {
			return nil, e
		}
		p, e := lengthPayload()
		if e != nil {
			return nil, e
		}
		if t == 1 {
			return &ezenki.Request{RequestID: id, NoReplyOrStreams: fl == 1, Payload: p}, nil
		}
		return &ezenki.Reply{RequestID: id, Error: fl == 1, Payload: p}, nil
	case 3:
		id, e := u16()
		if e != nil {
			return nil, e
		}
		sid, e := u16()
		if e != nil {
			return nil, e
		}
		p, e := lengthPayload()
		if e != nil {
			return nil, e
		}
		return &ezenki.Stream{RequestID: id, StreamID: sid, Start: fl&1 != 0, End: fl&2 != 0, Payload: p}, nil
	case 4, 5:
		a, e := u16()
		if e != nil {
			return nil, e
		}
		var target ezenki.CancelTarget
		switch fl {
		case 1:
			target = &ezenki.RequestTarget{RequestID: a}
		case 2:
			b, e := u16()
			if e != nil {
				return nil, e
			}
			target = &ezenki.StreamTarget{RequestID: a, StreamID: b}
		case 4:
			target = &ezenki.SessionTarget{CancelID: a}
		}
		if t == 4 {
			return &ezenki.Cancel{Target: target}, nil
		}
		return &ezenki.CancelAcknowledged{Target: target}, nil
	case 6:
		codeBytes, e := read(1)
		if e != nil {
			return nil, e
		}
		code := uint16(codeBytes[0])
		p, e := lengthPayload()
		if e != nil {
			return nil, e
		}
		if code > 255 || !validClose(uint8(code), fl == 1) {
			return nil, protocolError("invalid Close code/error")
		}
		return &ezenki.Close{Code: uint8(code), Error: fl == 1, Payload: p}, nil
	case 7, 8:
		var id uint16
		if fl == 1 {
			id, e = u16()
			if e != nil {
				return nil, e
			}
		}
		if t == 7 {
			return &ezenki.Ping{HasID: fl == 1, ID: id}, nil
		}
		return &ezenki.Pong{HasID: fl == 1, ID: id}, nil
	}
	return nil, protocolError("invalid frame")
}
