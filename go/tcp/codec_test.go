package tcp

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	ezenki "github.com/ezenki-hq/ezenki-rpc/go"
	"io"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func TestCanonicalWire(t *testing.T) {
	contents, err := os.ReadFile("../../tests/interop/wire.tsv")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(contents)), "\n")
	for _, line := range lines[1:] {
		fields := strings.Split(line, "\t")
		if len(fields) != 7 {
			t.Fatalf("bad fixture row: %q", line)
		}
		want, err := hex.DecodeString(fields[6])
		if err != nil {
			t.Fatal(err)
		}
		got, err := encodeFrame(fixtureFrame(t, fields))
		if err != nil {
			t.Fatalf("%s: %v", fields[0], err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s: got %x want %x", fields[0], got, want)
		}
		decoded, err := decodeFrame(bytes.NewReader(want))
		if err != nil {
			t.Errorf("%s decode: %v", fields[0], err)
			continue
		}
		expected := fixtureFrame(t, fields)
		if !reflect.DeepEqual(decoded, expected) {
			t.Errorf("%s decoded %#v, expected %#v", fields[0], decoded, expected)
		}
		roundtrip, err := encodeFrame(decoded)
		if err != nil || !bytes.Equal(roundtrip, want) {
			t.Errorf("%s decode/encode mismatch: %x %v", fields[0], roundtrip, err)
		}
	}
}

func TestCancellationOrderingWireFixtures(t *testing.T) {
	contents, err := os.ReadFile("../../tests/interop/ordering.tsv")
	if err != nil {
		t.Fatal(err)
	}
	steps := map[string]int{}
	for _, line := range strings.Split(strings.TrimSpace(string(contents)), "\n")[1:] {
		fields := strings.Split(line, "\t")
		if len(fields) != 4 {
			t.Fatalf("bad ordering row %q", line)
		}
		n, e := strconv.Atoi(fields[1])
		if e != nil || n != steps[fields[0]]+1 {
			t.Fatalf("%s step sequence at %q", fields[0], line)
		}
		steps[fields[0]] = n
		wire, e := hex.DecodeString(fields[3])
		if e != nil {
			t.Fatal(e)
		}
		frame, e := decodeFrame(bytes.NewReader(wire))
		if e != nil {
			t.Fatalf("%s step %s: %v", fields[0], fields[1], e)
		}
		encoded, e := encodeFrame(frame)
		if e != nil || !bytes.Equal(encoded, wire) {
			t.Fatalf("%s step %s changed wire: %x %v", fields[0], fields[1], encoded, e)
		}
	}
	if len(steps) != 4 {
		t.Fatalf("ordering scenarios=%v", steps)
	}
}
func fixtureFrame(t *testing.T, f []string) ezenki.Frame {
	t.Helper()
	num := func(s string) uint16 {
		if s == "-" {
			return 0
		}
		n, e := strconv.ParseUint(s, 10, 16)
		if e != nil {
			t.Fatal(e)
		}
		return uint16(n)
	}
	payload := []byte{}
	if f[5] != "-" {
		var e error
		payload, e = hex.DecodeString(f[5])
		if e != nil {
			t.Fatal(e)
		}
	}
	flags := num(f[2])
	id := num(f[3])
	switch f[1] {
	case "request":
		return &ezenki.Request{RequestID: id, NoReplyOrStreams: flags == 1, Payload: payload}
	case "reply":
		return &ezenki.Reply{RequestID: id, Error: flags == 1, Payload: payload}
	case "stream":
		return &ezenki.Stream{RequestID: id, StreamID: num(f[4]), Start: flags&1 != 0, End: flags&2 != 0, Payload: payload}
	case "cancel", "ack":
		var target ezenki.CancelTarget
		switch flags {
		case 1:
			target = &ezenki.RequestTarget{RequestID: id}
		case 2:
			target = &ezenki.StreamTarget{RequestID: id, StreamID: num(f[4])}
		case 4:
			target = &ezenki.SessionTarget{CancelID: id}
		}
		if f[1] == "cancel" {
			return &ezenki.Cancel{Target: target}
		}
		return &ezenki.CancelAcknowledged{Target: target}
	case "close":
		return &ezenki.Close{Code: uint8(id), Error: flags == 1, Payload: payload}
	case "ping":
		if flags == 0 {
			return &ezenki.Ping{}
		}
		return &ezenki.Ping{HasID: true, ID: id}
	case "pong":
		if flags == 0 {
			return &ezenki.Pong{}
		}
		return &ezenki.Pong{HasID: true, ID: id}
	}
	t.Fatalf("unknown fixture kind %q", f[1])
	return nil
}

func TestTruncationAndPartialReads(t *testing.T) {
	contents, err := os.ReadFile("../../tests/interop/wire.tsv")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(contents)), "\n")[1:] {
		fields := strings.Split(line, "\t")
		frame, err := hex.DecodeString(fields[6])
		if err != nil {
			t.Fatal(err)
		}
		for i := 1; i < len(frame); i++ {
			_, err := decodeFrame(bytes.NewReader(frame[:i]))
			var pe *ezenki.ProtocolError
			if !errors.As(err, &pe) {
				t.Errorf("%s prefix %d error=%v, want ProtocolError", fields[0], i, err)
			}
		}
		if _, err = decodeFrame(&oneByteReader{r: bytes.NewReader(frame)}); err != nil {
			t.Errorf("%s one-byte read: %v", fields[0], err)
		}
	}
	frame := []byte{0x10, 0, 42, 0, 3, 0x70, 0x10, 0x80}
	decoded, err := decodeFrame(bytes.NewReader(frame))
	if err != nil || !bytes.Equal(decoded.(*ezenki.Request).Payload, frame[5:]) {
		t.Fatalf("header-like payload decoded %#v, %v", decoded, err)
	}
	if _, err := decodeFrame(bytes.NewReader(nil)); err != io.EOF {
		t.Fatalf("empty stream: %v", err)
	}
	f, err := decodeFrame(&oneByteReader{r: bytes.NewReader(frame)})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := f.(*ezenki.Request); !ok {
		t.Fatalf("got %T", f)
	}
}

type oneByteReader struct{ r *bytes.Reader }

func (r *oneByteReader) Read(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1]
	}
	return r.r.Read(p)
}

func TestHeaderValidation(t *testing.T) {
	for h := 0; h < 256; h++ {
		typ, fl := byte(h>>4), byte(h&15)
		valid := false
		switch typ {
		case 1, 2, 6, 7, 8:
			valid = fl <= 1
		case 3:
			valid = fl <= 3
		case 4, 5:
			valid = fl == 1 || fl == 2 || fl == 4
		}
		if valid {
			continue
		}
		_, err := decodeFrame(bytes.NewReader([]byte{byte(h)}))
		var pe *ezenki.ProtocolError
		if !errors.As(err, &pe) {
			t.Errorf("header %02x error=%v", h, err)
		}
	}
}
func TestPayloadBoundaries(t *testing.T) {
	for _, n := range []int{0, 65535, 65536} {
		frames := []ezenki.Frame{
			&ezenki.Request{RequestID: 1, Payload: make([]byte, n)},
			&ezenki.Reply{RequestID: 1, Payload: make([]byte, n)},
			&ezenki.Stream{RequestID: 1, StreamID: 2, Start: true, Payload: make([]byte, n)},
			&ezenki.Close{Code: 2, Error: true, Payload: make([]byte, n)},
		}
		for _, f := range frames {
			b, err := encodeFrame(f)
			if n <= 65535 {
				if err != nil {
					t.Errorf("%T size %d: %v", f, n, err)
					continue
				}
				lengthOffset := 3
				if _, ok := f.(*ezenki.Stream); ok {
					lengthOffset = 5
				}
				if _, ok := f.(*ezenki.Close); ok {
					lengthOffset = 2
				}
				if len(b) != lengthOffset+2+n || int(binary.BigEndian.Uint16(b[lengthOffset:lengthOffset+2])) != n {
					t.Errorf("%T size %d length/encoding mismatch", f, n)
				}
				got, e := decodeFrame(bytes.NewReader(b))
				if e != nil || !reflect.DeepEqual(got, f) {
					t.Errorf("%T size %d decode %#v %v", f, n, got, e)
				}
			} else if !errors.Is(err, ezenki.ErrAPI) || len(b) != 0 {
				t.Errorf("%T oversize len=%d err=%v", f, len(b), err)
			}
		}
	}
}
func TestCloseValidation(t *testing.T) {
	for c := 0; c < 256; c++ {
		for _, e := range []bool{false, true} {
			got := validClose(uint8(c), e)
			want := c == 1 || c >= 128 || c == 0 && !e || c >= 2 && c <= 5 && e
			if got != want {
				t.Errorf("code=%d error=%v got=%v", c, e, got)
			}
		}
	}
}

func TestNilFramesAndTargets(t *testing.T) {
	var nilFrame ezenki.Frame
	req := (*ezenki.Request)(nil)
	cancel := (*ezenki.Cancel)(nil)
	ack := (*ezenki.CancelAcknowledged)(nil)
	var nilRequestTarget *ezenki.RequestTarget
	var nilStreamTarget *ezenki.StreamTarget
	var nilSessionTarget *ezenki.SessionTarget
	for _, f := range []ezenki.Frame{nilFrame, req, cancel, ack, (*ezenki.Reply)(nil), (*ezenki.Stream)(nil), (*ezenki.Close)(nil), (*ezenki.Ping)(nil), (*ezenki.Pong)(nil), &ezenki.Cancel{}, &ezenki.CancelAcknowledged{}, &ezenki.Cancel{Target:nilRequestTarget}, &ezenki.Cancel{Target:nilStreamTarget}, &ezenki.Cancel{Target:nilSessionTarget}, &ezenki.CancelAcknowledged{Target:nilRequestTarget}, &ezenki.CancelAcknowledged{Target:nilStreamTarget}, &ezenki.CancelAcknowledged{Target:nilSessionTarget}} {
		if _, err := encodeFrame(f); !errors.Is(err, ezenki.ErrAPI) {
			t.Errorf("%T err=%v", f, err)
		}
	}
}

type sentinelReader struct{ err error }

func (r sentinelReader) Read([]byte) (int, error) { return 0, r.err }
func TestDecoderPreservesNonEOFReadError(t *testing.T) {
	sentinel := errors.New("injected read failure")
	_, err := decodeFrame(sentinelReader{sentinel})
	if !errors.Is(err, sentinel) {
		t.Fatalf("got %v", err)
	}
}
