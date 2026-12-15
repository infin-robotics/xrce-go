package xrce

import (
	"encoding/hex"
	"testing"
)

// patch returns the hex packet p with octet i replaced.
func patch(p string, i int, b byte) string {
	return p[:2*i] + hex.EncodeToString([]byte{b}) + p[2*i+2:]
}

func wantEvent(t *testing.T, out Batch, want Event) {
	t.Helper()
	if out.Event != want {
		t.Fatalf("event %+v, want %+v", out.Event, want)
	}
}

var client = Client{Key: 0x12345678, ID: 0x81, MTU: 508}

func TestHandshakeEvents(t *testing.T) {
	accept := Event{Kind: EventHandshake, Status: OK, Major: 1, Client: client}
	var s Session
	out := receive(t, &s, hello)
	wantEvent(t, out, accept)
	if out.Change != Started {
		t.Fatal("not started")
	}
	// A retry is accepted without restarting the streams.
	if out = receive(t, &s, hello); out.Change != Unchanged {
		t.Fatal("retry restarted")
	}
	wantEvent(t, out, accept)

	other := client
	other.Key = 0xaa345678
	refused := map[string]Event{
		patch(hello, 8, 'Y'):                 {Status: InvalidData, Cause: CauseCookie, Major: 1, Client: client},
		hello[:32] + "00000000" + hello[40:]: {Status: InvalidData, Cause: CauseKey, Major: 1, Client: Client{ID: 0x81, MTU: 508}},
		patch(hello, 12, 2):                  {Status: Incompatible, Cause: CauseVersion, Major: 2, Client: client},
		hello[:44] + "2000":                  {Status: Incompatible, Cause: CauseMTU, Major: 1, Client: Client{Key: client.Key, ID: 0x81, MTU: 32}},
		patch(hello, 16, 0xaa):               {Status: Denied, Cause: CauseClient, Major: 1, Client: other},
	}
	for p, want := range refused {
		s := openSession(t)
		want.Kind = EventHandshake
		out := receive(t, s, p)
		wantEvent(t, out, want)
		if out.Change != Unchanged || len(out.Packets) != 1 || out.Packets[0][8] != byte(want.Status) || s.Client() != client {
			t.Fatalf("%s: %+v, client %+v", p, out, s.Client())
		}
	}
}

func TestAdmissionEvents(t *testing.T) {
	var s Session
	out := receive(t, &s, helloProps)
	wantEvent(t, out, Event{}) // pending: see Batch.Admission
	refused, err := s.Admit(out.Admission, Resources)
	if err != nil {
		t.Fatal(err)
	}
	wantEvent(t, refused, Event{Kind: EventHandshake, Status: Resources, Cause: CauseDriver, Major: 1, Client: client})

	out, err = s.Admit(admission(t, &s, helloProps), OK)
	if err != nil || out.Change != Started {
		t.Fatal(out, err)
	}
	wantEvent(t, out, Event{Kind: EventHandshake, Status: OK, Major: 1, Client: client})

	// Consent for another key that arrives after this session started.
	s = Session{}
	pending := admission(t, &s, patch(helloProps, 16, 0xaa))
	receive(t, &s, hello)
	out, err = s.Admit(pending, OK)
	if err != nil {
		t.Fatal(err)
	}
	other := client
	other.Key = 0xaa345678
	wantEvent(t, out, Event{Kind: EventHandshake, Status: Denied, Cause: CauseClient, Major: 1, Client: other})
}

func TestControlEvents(t *testing.T) {
	s := openSession(t)
	out := receive(t, s, "810000000c010000")
	wantEvent(t, out, Event{Kind: EventReset})
	if out.Change != Started {
		t.Fatal("reset not reported")
	}
	wantEvent(t, receive(t, s, "810000000b0105000000030080"), Event{Kind: EventHeartbeat, Stream: 0x80, Seq: 3})
	wantEvent(t, receive(t, s, "8100000002010800000afffd02000000"), Event{})
	out = receive(t, s, logout)
	if out.Change != Ended {
		t.Fatal("not ended")
	}
	wantEvent(t, out, Event{})

	var k Session
	receive(t, &k, "000000001234567800011000585243450100010f123456780100fc01")
	wantEvent(t, receive(t, &k, "01000000123456780e0008000000001100000012"), Event{Kind: EventTimeSync})
}

func TestRepairEvents(t *testing.T) {
	s := openSession(t)
	for _, r := range receive(t, s, setup).Requests {
		if _, err := s.Complete(now, r, OK); err != nil {
			t.Fatal(err)
		}
	}
	out := receive(t, s, "810000000a0105000100000580")
	wantEvent(t, out, Event{Kind: EventAckNack, Stream: 0x80, Seq: 1})
	if len(out.Packets) != 2 {
		t.Fatalf("retransmissions: %x", out.Packets)
	}
	// A late ACKNACK acknowledges and repairs nothing.
	out = receive(t, s, "810000000a0105000000ffff80")
	wantEvent(t, out, Event{Kind: EventAckNack, Stream: 0x80, Seq: 0, Expected: 1})
	if len(out.Packets) != 0 {
		t.Fatal("late repair")
	}
}

func bestEffort(seq uint16) string {
	return "8101" + hex.EncodeToString([]byte{byte(seq), byte(seq >> 8)}) + del
}

func TestBestEffortEvents(t *testing.T) {
	s := openSession(t)
	steps := []struct {
		seq  uint16
		want Event
		n    int
	}{
		{5, Event{}, 1}, // the first packet sets the baseline
		{6, Event{}, 1},
		{9, Event{Kind: EventGap, Stream: 1, Seq: 9, Expected: 7}, 1},
		{9, Event{Kind: EventDuplicate, Stream: 1, Seq: 9, Expected: 10}, 0},
		{7, Event{Kind: EventOld, Stream: 1, Seq: 7, Expected: 10}, 0},
	}
	for _, step := range steps {
		out := receive(t, s, bestEffort(step.seq))
		wantEvent(t, out, step.want)
		if len(out.Requests) != step.n {
			t.Fatalf("seq %d: %d requests", step.seq, len(out.Requests))
		}
	}
}

func TestBestEffortWrapEvents(t *testing.T) {
	s := openSession(t)
	receive(t, s, bestEffort(0xfffe))
	wantEvent(t, receive(t, s, bestEffort(1)), Event{Kind: EventGap, Stream: 1, Seq: 1, Expected: 0xffff})
	wantEvent(t, receive(t, s, bestEffort(0xffff)), Event{Kind: EventOld, Stream: 1, Seq: 0xffff, Expected: 2})
}

func reliableDel(seq uint16) string {
	return "8180" + hex.EncodeToString([]byte{byte(seq), byte(seq >> 8)}) + del
}

func TestReliableEvents(t *testing.T) {
	s := openSession(t)
	steps := []struct {
		seq  uint16
		want Event
		n    int
	}{
		{2, Event{Kind: EventGap, Stream: 0x80, Seq: 2}, 0},
		{2, Event{Kind: EventDuplicate, Stream: 0x80, Seq: 2}, 0}, // already held
		{0, Event{}, 1},
		{0, Event{Kind: EventOld, Stream: 0x80, Seq: 0, Expected: 1}, 0},
		{1, Event{}, 2},
		// Beyond the window: not held, so a repeat is not a certain duplicate.
		{3 + window, Event{Kind: EventGap, Stream: 0x80, Seq: 3 + window, Expected: 3}, 0},
		{3 + window, Event{Kind: EventGap, Stream: 0x80, Seq: 3 + window, Expected: 3}, 0},
	}
	for _, step := range steps {
		out := receive(t, s, reliableDel(step.seq))
		wantEvent(t, out, step.want)
		if len(out.Requests) != step.n {
			t.Fatalf("seq %d: %d requests", step.seq, len(out.Requests))
		}
	}
}

func TestReliableWrapEvents(t *testing.T) {
	s := openSession(t)
	s.input(0x80).next = 0xffff
	wantEvent(t, receive(t, s, reliableDel(0)), Event{Kind: EventGap, Stream: 0x80, Seq: 0, Expected: 0xffff})
	wantEvent(t, receive(t, s, reliableDel(0)), Event{Kind: EventDuplicate, Stream: 0x80, Seq: 0, Expected: 0xffff})
	if out := receive(t, s, reliableDel(0xffff)); len(out.Requests) != 2 || out.Event != (Event{}) {
		t.Fatal(out)
	}
	wantEvent(t, receive(t, s, reliableDel(0xffff)), Event{Kind: EventOld, Stream: 0x80, Seq: 0xffff, Expected: 1})
}

func TestWindowFull(t *testing.T) {
	s := openSession(t)
	for i := range window {
		if s.WindowFull() {
			t.Fatalf("full after %d", i)
		}
		r := receive(t, s, reliableDel(uint16(i))).Requests[0]
		if _, err := s.Complete(now, r, OK); err != nil {
			t.Fatal(err)
		}
	}
	if !s.WindowFull() {
		t.Fatal("window not full")
	}
	receive(t, s, "810000000a0105000100000080")
	if s.WindowFull() {
		t.Fatal("still full after ACK")
	}
}
