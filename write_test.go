package xrce

import (
	"testing"
)

// FORMAT_DATA, little endian: request 0x0012 writes aabbcc with writer 0x0015.
const formatDataWrite = "0701070000120015aabbcc"

// §8.3.5.8: the agent responds to WRITE_DATA with STATUS, also on success.
func TestWriteStatus(t *testing.T) {
	s := openSession(t)
	r := receive(t, s, "81010000"+formatDataWrite).Requests[0]
	p, err := s.Complete(now, r, OK)
	if err != nil {
		t.Fatal(err)
	}
	wantPacket(t, reply(p), "8101000005010600001200150000")
	if !s.Deadline().IsZero() {
		t.Fatal("best-effort status kept for retransmission")
	}

	r = receive(t, s, "81800000"+formatDataWrite).Requests[0]
	p, err = s.Complete(now, r, OK)
	if err != nil {
		t.Fatal(err)
	}
	wantPacket(t, reply(p), "8180000005010600001200150000")
	if s.Deadline().IsZero() {
		t.Fatal("reliable status not kept")
	}
}

// A driver may deliberately leave a request unanswered.
func TestRelease(t *testing.T) {
	s := openSession(t)
	r := receive(t, s, "81010000"+formatDataWrite).Requests[0]
	if err := s.Release(r); err != nil {
		t.Fatal(err)
	}
	if err := s.Release(r); err != ErrRequest {
		t.Fatalf("second release: %v", err)
	}
	if _, err := s.Complete(now, r, OK); err != ErrRequest {
		t.Fatalf("complete after release: %v", err)
	}
	if err := s.Release(Request{}); err != ErrRequest {
		t.Fatalf("foreign request: %v", err)
	}
	// Releasing a reliable request uses no output sequence number.
	r = receive(t, s, "81800000"+formatDataWrite).Requests[0]
	if err := s.Release(r); err != nil || !s.Deadline().IsZero() {
		t.Fatal(err)
	}
	r = receive(t, s, "81800100"+formatDataWrite).Requests[0]
	p, err := s.Complete(now, r, InvalidData)
	if err != nil {
		t.Fatal(err)
	}
	wantPacket(t, reply(p), "8180000005010600001200158500")
}
