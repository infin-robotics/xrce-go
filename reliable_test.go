package xrce

import (
	"bytes"
	"testing"
	"time"
)

const del = "03010400002a0013"

func TestGapAndDuplicate(t *testing.T) {
	s := openSession(t)
	late := wire("8180020003010400002c0013")
	out, err := s.Receive(now.Add(-time.Second), late)
	clear(late)
	if err != nil || len(out.Requests) != 0 {
		t.Fatal(out, err)
	}
	wantPacket(t, out, "810000000a0105000000000380")
	wantPacket(t, receive(t, s, "810000000b0105000000030080"), "810000000a0105000000000b80")
	out = receive(t, s, "81800000"+del)
	wantPacket(t, out, "810000000a0105000100000580")
	if len(out.Requests) != 1 {
		t.Fatal(out)
	}
	receive(t, s, hello)
	dup := receive(t, s, "81800000"+del)
	if len(dup.Requests) != 0 {
		t.Fatal("duplicate re-executed")
	}
	wantPacket(t, dup, "810000000a0105000100000580")
	out = receive(t, s, "8180010003010400002b0013")
	wantPacket(t, out, "810000000a0105000300000180")
	if len(out.Requests) != 2 || out.Requests[0].ID != 43 || out.Requests[1].ID != 44 || !out.Requests[1].ReceivedAt.Equal(now.Add(-time.Second)) {
		t.Fatal(out)
	}
}

func TestReliableFragments(t *testing.T) {
	s := openSession(t)
	// Fragmented WRITE_DATA spans two consecutive messages. The final one
	// arrives first, on a different stream from the complete operation.
	last := "818101000d0306000015deadbeef"
	if len(receive(t, s, last).Requests) != 0 {
		t.Fatal("early delivery")
	}
	if len(receive(t, s, "81800000"+del).Requests) != 1 {
		t.Fatal("blocked unrelated stream")
	}
	out := receive(t, s, "818100000d010600070108000013")
	wantPacket(t, out, "810000000a0105000200000081")
	if len(out.Requests) != 1 || string(out.Requests[0].Data) != string(wire("deadbeef")) {
		t.Fatal(out)
	}
	if len(receive(t, s, last).Requests) != 0 {
		t.Fatal("fragment replayed")
	}
}

func TestLostStatus(t *testing.T) {
	s := openSession(t)
	out := receive(t, s, setup)
	wantPacket(t, out, "810000000a0105000100000080")
	if len(out.Requests) != 4 || !s.Deadline().IsZero() {
		t.Fatal("receipt incorrectly reported success")
	}
	for i, req := range out.Requests {
		result := OK
		if i == 1 {
			result = Denied
		}
		packet, err := s.Complete(now, req, result)
		if err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			wantPacket(t, reply(packet), "8180010005010600000b00128300")
		}
		clear(packet)
	}
	due := s.Deadline()
	if !due.After(now) || len(s.Tick(due.Add(-1))) != 0 {
		t.Fatal("early heartbeat", due)
	}
	wantPacket(t, Batch{Packets: s.Tick(due)}, "810000000b0105000000030080")
	if !s.Deadline().After(due) {
		t.Fatal("heartbeat not rescheduled")
	}
	// Cumulative ACK of 0; only 1 and 3 are missing. The caller reused the
	// original output buffer, and no operation may run a second time.
	repair := receive(t, s, "810000000a0105000100000580")
	if len(repair.Requests) != 0 || len(repair.Packets) != 2 || !bytes.Equal(repair.Packets[0], wire("8180010005010600000b00128300")) || !bytes.Equal(repair.Packets[1], wire("8180030005010600000d00150000")) {
		t.Fatalf("repair: %x", repair.Packets)
	}
	if len(receive(t, s, setup).Requests) != 0 {
		t.Fatal("duplicate create")
	}
	receive(t, s, "810000000a0105000400000080")
	if !s.Deadline().IsZero() || len(s.Tick(due.Add(time.Hour))) > 0 {
		t.Fatal("heartbeat after ACK")
	}
}

func TestStaleResult(t *testing.T) {
	s := openSession(t)
	r := receive(t, s, "81800000"+del).Requests[0]
	if out := receive(t, s, "810000000c010000"); out.Change != Started {
		t.Fatal("RESET not reported")
	}
	if _, err := s.Complete(now, r, OK); err != ErrRequest {
		t.Fatalf("stale result: %v", err)
	}
	r = receive(t, s, "81800000"+del).Requests[0]
	p, err := s.Complete(now, r, UnknownReference)
	if err != nil {
		t.Fatal(err)
	}
	wantPacket(t, reply(p), "8180000005010600002a00138400")
	if _, err := s.Complete(now, r, OK); err != ErrRequest {
		t.Fatalf("duplicate completion: %v", err)
	}
}

func TestSequenceWrap(t *testing.T) {
	s := openSession(t)
	// Start just before wrap in both directions. Zero is one packet ahead.
	s.input(0x80).next = 0xffff
	s.output.first = 0xffff
	wantPacket(t, receive(t, s, "81800000"+del), "810000000a010500ffff000180")
	out := receive(t, s, "8180ffff03010400002b0013")
	wantPacket(t, out, "810000000a0105000100000080")
	if len(out.Requests) != 2 || out.Requests[0].ID != 43 || out.Requests[1].ID != 42 {
		t.Fatal(out)
	}
	for _, r := range out.Requests {
		if _, err := s.Complete(now, r, OK); err != nil {
			t.Fatal(err)
		}
	}
	wantPacket(t, receive(t, s, "810000000a0105000000000180"), "8180000005010600002a00130000")
	if len(receive(t, s, "8180ffff03010400002b0013").Requests) != 0 {
		t.Fatal("pre-wrap duplicate")
	}
}

func TestWindowBackpressure(t *testing.T) {
	s := openSession(t)
	var r Request
	for i := 0; i <= window; i++ {
		b := wire("81800000" + del)
		b[2] = byte(i)
		out, err := s.Receive(now, b)
		if err != nil {
			t.Fatal(err)
		}
		r = out.Requests[0]
		_, err = s.Complete(now, r, OK)
		if i < window && err != nil || i == window && err != ErrWindowFull {
			t.Fatalf("completion %d: %v", i, err)
		}
	}
	if _, err := s.Receive(now, wire("810000000a0105001100000080")); err == nil {
		t.Fatal("ACK for unsent packet accepted")
	}
	wantPacket(t, receive(t, s, "810000000a0105000000000180"), "8180000005010600002a00130000")
	receive(t, s, "810000000a0105001000000080")
	packet, err := s.Complete(now, r, OK)
	if err != nil {
		t.Fatal(err)
	}
	wantPacket(t, reply(packet), "8180100005010600002a00130000")
}

func TestMalformedGapCannotDisplaceValidRetransmission(t *testing.T) {
	s := openSession(t)
	if _, err := s.Receive(now, wire("8180010003010800002a0013")); err == nil {
		t.Fatal("buffered truncated DELETE")
	}
	receive(t, s, "81800100"+del)
	if out := receive(t, s, "81800000"+del); len(out.Requests) != 2 {
		t.Fatal(out)
	}
}
