package xrce

import (
	"bytes"
	"encoding/hex"
	"testing"
	"time"
)

// Captured from tests/client with the default key.
const hello = "8000000000011000585243450100010f123456788100fc01"
const ping = "8000000002010800000afffd02000000"
const logout = "81000000030104000002fffe"

var now = time.Unix(123, 456)

func wire(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}

func receive(t *testing.T, s *Session, p string) Batch {
	t.Helper()
	out, err := s.Receive(now, wire(p))
	if err != nil {
		t.Fatalf("receive %s: %v", p, err)
	}
	return out
}

func wantPacket(t *testing.T, out Batch, want string) {
	t.Helper()
	if len(out.Packets) != 1 || !bytes.Equal(out.Packets[0], wire(want)) {
		t.Fatalf("packets %x, want %s", out.Packets, want)
	}
}

func openSession(t *testing.T) *Session {
	t.Helper()
	s := new(Session)
	out := receive(t, s, hello)
	if out.Change != Started || s.Client() != (Client{Key: 0x12345678, ID: 0x81, MTU: 508}) {
		t.Fatalf("handshake: %+v, client %+v", out, s.Client())
	}
	return s
}

func TestSessionLifecycle(t *testing.T) {
	var s Session
	wantPacket(t, receive(t, &s, ping), "8000000006011000000afffd000000010d00010000000000")
	if s.Client().ID != 0 {
		t.Fatal("ping admitted client")
	}
	out := receive(t, &s, hello)
	wantPacket(t, out, "8100000004010b000000585243450100000000")
	if out.Change != Started || receive(t, &s, hello).Change != Unchanged {
		t.Fatal("expected one session start")
	}
	wantPacket(t, receive(t, &s, "8100000002010800000afffd02000000"), "8100000006011000000afffd000100010d00010000000000")
	out = receive(t, &s, logout)
	wantPacket(t, out, "81000000050106000002fffe0000")
	if out.Change != Ended || s.Client().ID != 0 {
		t.Fatal("still active")
	}
	wantPacket(t, receive(t, &s, logout), "81000000050106000002fffe0000")
	if receive(t, &s, hello).Change != Started {
		t.Fatal("cannot reconnect")
	}
}

func TestKeyedTimeSync(t *testing.T) {
	var s Session
	receive(t, &s, "000000001234567800011000585243450100010f123456780100fc01")
	if _, err := s.Receive(now, wire("01000000123456790e0008000000001100000012")); err != ErrSession {
		t.Fatalf("foreign key: %v", err)
	}
	// The request is big endian; both agent stamps are supplied by the driver.
	wantPacket(t, receive(t, &s, "01000000123456780e0008000000001100000012"), "01000000123456780f0118007b000000c80100007b000000c80100001100000012000000")
}
