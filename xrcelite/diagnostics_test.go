package xrcelite

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/infin-robotics/xrce-go"
)

// diagnosed returns a harness whose listener reports to a buffered channel.
func diagnosed(t *testing.T, size int) (*harness, chan Diagnostic) {
	ch := make(chan Diagnostic, size)
	return newHarness(t, WithDiagnostics(ch)), ch
}

// drain returns the diagnostics sent so far, checking the fields common to
// those about the harness client.
func (h *harness) drain(ch chan Diagnostic) []Event {
	h.t.Helper()
	var out []Event
	for {
		select {
		case d := <-ch:
			if d.LocalAddr != unmap(addrPort(h.l.LocalAddr())) || d.Time.IsZero() || d.SessionGeneration != h.r.generation {
				h.t.Fatalf("diagnostic %+v", d)
			}
			out = append(out, d.Event)
		default:
			return out
		}
	}
}

func wantEvents(t *testing.T, got []Event, want ...Event) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("events\n%+v\nwant\n%+v", got, want)
	}
}

const (
	helloProperties = "8000000000012800585243450100010f1234567881010000" +
		"01000000070000007578725f736d0000020000003100fc01" // uxr_sm=1
	logout = "81000000" + "03010400" + "0002fffe"
)

func TestSessionDiagnostics(t *testing.T) {
	h, ch := diagnosed(t, 16)
	client := xrce.Client{Key: 0x12345678, ID: 0x81, MTU: 0x01fc}
	h.exchange(helloRequest)
	h.exchange(helloRequest)
	wantEvents(t, h.drain(ch),
		SessionEvent{Change: SessionStarted, Client: client, Major: 1},
		SessionEvent{Change: SessionRetried, Client: client, Major: 1})
	h.exchange(helloProperties)
	wantEvents(t, h.drain(ch), SessionEvent{Change: SessionRefused, Client: client, Major: 1, Status: xrce.Incompatible, Cause: xrce.CauseDriver})
	h.exchange(sessionRst)
	wantEvents(t, h.drain(ch), SessionEvent{Change: SessionReset, Client: client})
	h.exchange(logout)
	wantEvents(t, h.drain(ch), SessionEvent{Change: SessionEnded, Client: client})

	st := h.l.Stats()
	if st.SessionAttempts != 3 || st.SessionRetries != 1 || st.SessionsRefused != 1 || st.SessionResets != 1 ||
		st.SessionsEnded != 1 || st.LastSessionGeneration != 2 || st.SessionActive || st.DroppedDiagnostics != 0 {
		t.Fatalf("stats: %+v", st)
	}
}

func TestEntityDiagnostics(t *testing.T) {
	h, ch := diagnosed(t, 32)
	h.exchange(writePolicyHello)
	h.drain(ch)
	h.exchange(writePolicySetup)
	create := func(id, object uint16) RequestRef {
		return RequestRef{Kind: xrce.Create, ID: id, ObjectID: object, Stream: 0x80}
	}
	wantEvents(t, h.drain(ch),
		EntityEvent{Change: EntityCreated, ObjectID: 0x11, Kind: xrce.Participant, Request: create(0x0a, 0x11)},
		EntityEvent{Change: EntityCreated, ObjectID: 0x12, Kind: xrce.Topic, Topic: sampleTopic, TypeName: sampleType, Request: create(0x0b, 0x12)},
		EntityEvent{Change: EntityCreated, ObjectID: 0x13, Kind: xrce.Publisher, Request: create(0x0c, 0x13)},
		EntityEvent{Change: EntityCreated, ObjectID: 0x15, Kind: xrce.DataWriter, Topic: sampleTopic, TypeName: sampleType, Request: create(0x0d, 0x15)})

	writer := func(c EntityChange, r RequestRef) EntityEvent {
		return EntityEvent{Change: c, ObjectID: 0x15, Kind: xrce.DataWriter, Topic: sampleTopic, TypeName: sampleType, Request: r}
	}
	h.exchange(reliable(1, createWriter("000e", "07", "00", "0100")))
	h.exchange(reliable(2, createWriter("000f", "03", "78", "0200")))
	h.exchange(reliable(3, createWriter("0010", "05", "78", "0200")))
	wantEvents(t, h.drain(ch),
		writer(EntityReused, create(0x0e, 0x15)),
		RequestRejected{Request: create(0x0f, 0x15), Status: xrce.Mismatch, Reason: ReasonMismatch, EntityKind: xrce.DataWriter, EntityFormat: xrce.Binary},
		writer(EntityReplaced, create(0x10, 0x15)))

	// Rejected writes: a disposal and a write to a publisher.
	h.exchange("81010000" + "07030c0000220015" + "0200" + "112233641900")
	h.exchange(write(1, "01", "0013", "aa"))
	written := func(id, object uint16) RequestRef {
		return RequestRef{Kind: xrce.WriteData, ID: id, ObjectID: object, Stream: 1}
	}
	wantEvents(t, h.drain(ch),
		RequestRejected{Request: written(0x22, 0x15), Status: xrce.Incompatible, Reason: ReasonFormat, DataFormat: xrce.FormatSample},
		RequestRejected{Request: written(1, 0x13), Status: xrce.UnknownReference, Reason: ReasonObject})

	// Deleting the topic deletes the writer with it.
	del := RequestRef{Kind: xrce.Delete, ID: 0x12, ObjectID: 0x12, Stream: 0x80}
	h.exchange(reliable(4, "0301040000120012"))
	wantEvents(t, h.drain(ch),
		EntityEvent{Change: EntityDeleted, ObjectID: 0x12, Kind: xrce.Topic, Topic: sampleTopic, TypeName: sampleType, Request: del},
		writer(EntityDeleted, del))
	st := h.l.Stats()
	if st.EntitiesCreated != 5 || st.EntitiesDeleted != 3 || st.RequestsRejected != 3 {
		t.Fatalf("stats: %+v", st)
	}
}

func TestIgnoredDiagnostics(t *testing.T) {
	h, ch := diagnosed(t, 16)
	h.exchange("00")
	h.exchange(write(0, "01", "0015", "aa")) // no session
	events := h.drain(ch)
	if len(events) != 2 {
		t.Fatalf("events %+v", events)
	}
	malformed, _ := events[0].(DatagramIgnored)
	session, _ := events[1].(DatagramIgnored)
	if malformed.Reason != ReasonMalformed || !errors.Is(malformed.Err, xrce.ErrMalformed) ||
		session.Reason != ReasonSession || !errors.Is(session.Err, xrce.ErrSession) {
		t.Fatalf("events %+v", events)
	}

	h.exchange(writePolicyHello)
	h.drain(ch)
	other := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 2), Port: 9}
	if err := h.r.datagram(h.now, hexBytes(helloRequest), other); err != nil {
		t.Fatal(err)
	}
	if err := h.r.datagram(h.now, hexBytes(helloRequest), &net.IPAddr{}); err != nil {
		t.Fatal(err)
	}
	var got []Diagnostic
	for len(ch) > 0 {
		got = append(got, <-ch)
	}
	if len(got) != 2 || got[0].Peer != netip.MustParseAddrPort("127.0.0.2:9") || got[0].Event != (DatagramIgnored{Reason: ReasonPeer}) ||
		got[1].Peer.IsValid() || got[1].Event != (DatagramIgnored{Reason: ReasonPeer}) {
		t.Fatalf("other hosts: %+v", got)
	}
	st := h.l.Stats()
	if st.Malformed != 1 || st.Ignored != 3 {
		t.Fatalf("stats: %+v", st)
	}
}

func TestSequenceDiagnostics(t *testing.T) {
	h, ch := diagnosed(t, 16)
	h.exchange(writePolicyHello)
	h.exchange(writePolicySetup)
	h.drain(ch)
	for _, seq := range []uint16{0, 3, 3, 2} {
		h.exchange(write(seq, "01", "0015", "aa"))
	}
	// A reliable gap is answered with an ACK, which is not a retransmission.
	if got := h.exchange(reliable(2, write(0, "01", "0015", "aa")[8:])); len(got) != 1 {
		t.Fatalf("replies %x", got)
	}
	wantEvents(t, h.drain(ch),
		SequenceEvent{Kind: xrce.EventGap, Stream: 1, Seq: 3, Expected: 1},
		SequenceEvent{Kind: xrce.EventDuplicate, Stream: 1, Seq: 3, Expected: 4},
		SequenceEvent{Kind: xrce.EventOld, Stream: 1, Seq: 2, Expected: 4},
		SequenceEvent{Kind: xrce.EventGap, Stream: 0x80, Seq: 2, Expected: 1})
	st := h.l.Stats()
	if st.SequenceGaps != 2 || st.Duplicates != 1 || st.OldMessages != 1 || st.SamplesReceived != 2 || st.Retransmissions != 0 {
		t.Fatalf("stats: %+v", st)
	}
}

// acknack acknowledges the listener's reliable replies before first and
// requests those in mask again.
func acknack(first, mask uint16) string {
	return fmt.Sprintf("81000000"+"0a010500"+"%04x%04x80", first<<8|first>>8, mask)
}

// The reliable reply window fills, results wait and then are dropped, and
// the client's acknowledgements free it again.
func TestReplyWindowDiagnostics(t *testing.T) {
	h, ch := diagnosed(t, 512)
	h.exchange(writePolicyHello)
	h.drain(ch)
	// A single batch can fill both the transmit window and the backlog.
	const window = 16
	const accepted = window + maxPending
	const n = accepted + 3
	var deletes strings.Builder
	for i := range n {
		fmt.Fprintf(&deletes, "03010400%04x0011", i) // unknown participant
	}
	h.exchange(reliable(0, deletes.String()))
	events := h.drain(ch)
	if len(events) != n+1 || events[n] != (ReplyWindow{Full: true, Pending: maxPending}) {
		t.Fatalf("%d events, stats %+v", len(events), h.l.Stats())
	}
	st := h.l.Stats()
	if !st.WindowFull || st.WindowFills != 1 || st.PendingReplies != maxPending || st.DroppedReplies != 3 || st.RequestsRejected != n {
		t.Fatalf("stats: %+v", st)
	}

	if got := h.exchange(acknack(0, 1)); len(got) != 1 {
		t.Fatalf("retransmission %x", got)
	}
	wantEvents(t, h.drain(ch), SequenceEvent{Kind: xrce.EventAckNack, Stream: 0x80, Seq: 0, Resent: 1})
	for first := uint16(window); first < accepted; first += window {
		h.exchange(acknack(first, 0))
	}
	if st := h.l.Stats(); !st.WindowFull || st.PendingReplies != 0 || st.WindowFills != 1 {
		t.Fatalf("all sent, last window unacknowledged: %+v", st)
	}
	h.exchange(acknack(accepted, 0))
	wantEvents(t, h.drain(ch), ReplyWindow{Dropped: 3})
	st = h.l.Stats()
	if st.WindowFull || st.WindowFills != 1 || st.AckNacks != 1+accepted/window || st.Retransmissions != 1 {
		t.Fatalf("stats: %+v", st)
	}
}

func TestBestEffortReplyWhileReliableWindowFull(t *testing.T) {
	h := newHarness(t)
	h.exchange(writePolicyHello)
	// Each DELETE needs a status. Leave one waiting for an acknowledgement.
	const del = "03010400002a0011"
	h.exchange(reliable(0, strings.Repeat(del, 17)))
	if st := h.l.Stats(); !st.WindowFull || st.PendingReplies != 1 {
		t.Fatalf("expected a pending reliable reply: %+v", st)
	}
	got := h.exchange("81010000" + del)
	if len(got) != 1 || !bytes.Equal(got[0], hexBytes("8101000005010600002a00118400")) {
		t.Fatalf("best-effort DELETE status: %x", got)
	}
}

// writes is a best-effort datagram of count 4-octet samples for writer 0x15.
func writes(seq uint16, count int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "8101%04x", seq<<8|seq>>8)
	for i := range count {
		fmt.Fprintf(&b, "07010800%04x0015aabbccdd", i)
	}
	return b.String()
}

func TestSampleQueueDiagnostics(t *testing.T) {
	h, ch := diagnosed(t, 16)
	h.exchange(writePolicyHello)
	h.exchange(writePolicySetup)
	h.drain(ch)
	h.exchange(writes(0, queueCapacity+2))
	wantEvents(t, h.drain(ch), SampleQueue{Full: true})
	h.exchange(writes(1, 1)) // still full: no event
	h.l.Next(context.Background())
	h.exchange(writes(2, 2))
	wantEvents(t, h.drain(ch), SampleQueue{Dropped: 3}, SampleQueue{Full: true})
	st := h.l.Stats()
	if st.DroppedFull != 4 || !coherent(st) {
		t.Fatalf("stats: %+v", st)
	}
	if w := h.l.Writers(); w[0].DroppedFull != 4 || w[0].SamplesReceived != queueCapacity+5 {
		t.Fatalf("writers: %+v", w)
	}
}

// A full channel loses diagnostics without blocking, a nil one disables
// them, and nothing is sent once Close returns, Stopped being the last.
func TestDiagnosticsDelivery(t *testing.T) {
	full := make(chan Diagnostic)
	h := newHarness(t, WithDiagnostics(full))
	h.exchange(writePolicyHello)
	h.l.Close()
	if st := h.l.Stats(); st.DroppedDiagnostics != 2 { // the start and Stopped
		t.Fatalf("stats: %+v", st)
	}

	h = newHarness(t, WithDiagnostics(nil))
	h.exchange(writePolicyHello)
	h.l.Close()
	if st := h.l.Stats(); st.DroppedDiagnostics != 0 {
		t.Fatalf("disabled: %+v", st)
	}

	ch := make(chan Diagnostic, 8)
	l, err := Listen("127.0.0.1:0", WithDiagnostics(ch))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	c := udpAt(t, "udp4", "127.0.0.1:0")
	wantReply(t, exchange(t, c, addrPort(l.LocalAddr()), helloRequest, answered), hexBytes(helloReply))
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if len(ch) != 2 {
		t.Fatalf("%d diagnostics", len(ch))
	}
	<-ch
	if d := <-ch; d.Event != (Stopped{Err: net.ErrClosed}) || d.SessionGeneration != 1 || d.Peer != unmap(addrPort(c.LocalAddr())) {
		t.Fatalf("last %+v", d)
	}
	time.Sleep(10 * time.Millisecond)
	if len(ch) != 0 {
		t.Fatal("sent after Close")
	}
}
