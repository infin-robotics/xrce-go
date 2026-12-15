package xrcelite

import (
	"context"
	"errors"
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/infin-robotics/xrce-go"
)

func listen(t *testing.T) *Listener {
	t.Helper()
	l, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func TestNextWaitsUntilCancelledOrClosed(t *testing.T) {
	l := listen(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := l.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %v", err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := l.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timed out: %v", err)
	}

	// Cancelling a wait leaves the listener running.
	l.admit(Sample{Topic: "a"})
	if s, err := l.Next(context.Background()); err != nil || s.Topic != "a" {
		t.Fatalf("after cancellation: %+v, %v", s, err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := l.Next(context.Background())
		done <- err
	}()
	for range 2 {
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-done; !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Next during Close: %v", err)
	}
}

func TestNextBatchWaitsForFirstSample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &Listener{ready: make(chan struct{}, 1), queue: make([]Sample, 2)}
		go func() {
			synctest.Wait() // NextBatch is waiting on the empty queue.
			l.admit(Sample{Topic: "first"})
		}()
		batch, err := l.NextBatch(t.Context())
		if err != nil || len(batch) != 1 || batch[0].Topic != "first" {
			t.Fatalf("first batch: %+v, %v", batch, err)
		}
	})
}

func TestNextBatchDrainsWrappedQueue(t *testing.T) {
	l := listen(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for i := range queueCapacity {
		l.admit(Sample{WriterID: uint16(i)})
	}
	if s, err := l.Next(ctx); err != nil || s.WriterID != 0 {
		t.Fatalf("first sample: %+v, %v", s, err)
	}
	l.admit(Sample{WriterID: queueCapacity})
	batch, err := l.NextBatch(ctx)
	if err != nil || len(batch) != queueCapacity {
		t.Fatalf("got %d samples, %v", len(batch), err)
	}
	if st := l.Stats(); st.QueueDepth != 0 || st.SamplesDelivered != queueCapacity+1 || !coherent(st) {
		t.Fatalf("after drain: %+v", st)
	}
	// Reusing the queue must not overwrite the caller's batch.
	l.admit(Sample{Topic: "new"})
	for i, s := range batch {
		if s.WriterID != uint16(i+1) {
			t.Fatalf("sample %d: writer %d", i, s.WriterID)
		}
	}
}

func TestIterBreakLeavesNextSampleQueued(t *testing.T) {
	l := listen(t)
	for _, topic := range []string{"a", "b", "c"} {
		l.admit(Sample{Topic: topic})
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	var topics []string
	for s, err := range l.Iter(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		topics = append(topics, s.Topic)
		if len(topics) == 2 {
			break
		}
	}
	if !slices.Equal(topics, []string{"a", "b"}) {
		t.Fatalf("topics: %v", topics)
	}
	if s, err := l.Next(ctx); err != nil || s.Topic != "c" {
		t.Fatalf("after break: %+v, %v", s, err)
	}
}

func TestIterBatchesCancellation(t *testing.T) {
	l := listen(t)
	l.admit(Sample{Topic: "a"})
	l.admit(Sample{Topic: "b"})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	yields := 0
	for batch, err := range l.IterBatches(ctx) {
		yields++
		switch yields {
		case 1:
			if err != nil || len(batch) != 2 || batch[0].Topic != "a" || batch[1].Topic != "b" {
				t.Fatalf("first batch: %+v, %v", batch, err)
			}
			l.admit(Sample{Topic: "c"})
		case 2:
			if err != nil || len(batch) != 1 || batch[0].Topic != "c" {
				t.Fatalf("second batch: %+v, %v", batch, err)
			}
			cancel()
		case 3:
			if batch != nil || !errors.Is(err, context.Canceled) {
				t.Fatalf("after cancellation: %+v, %v", batch, err)
			}
		default:
			t.Fatal("continued after cancellation")
		}
	}
	if yields != 3 {
		t.Fatalf("got %d yields, want two batches and cancellation", yields)
	}
}

func TestQueueKeepsOldestAndCloseDiscards(t *testing.T) {
	l := listen(t)
	for i := range queueCapacity + 3 {
		l.admit(Sample{SessionGeneration: uint64(i)})
	}
	for want := range uint64(2) {
		if s, err := l.Next(context.Background()); err != nil || s.SessionGeneration != want {
			t.Fatalf("sample %d: %+v, %v", want, s, err)
		}
	}
	// Two slots are free again; the drops already counted stay counted.
	l.admit(Sample{})
	l.admit(Sample{})
	l.admit(Sample{})
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if st := l.Stats(); st.DroppedFull != 4 || st.DiscardedOnStop != queueCapacity {
		t.Fatalf("stats: %+v", st)
	}
	if s, err := l.Next(context.Background()); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Next after Close: %+v, %v", s, err)
	}
}

func TestListenOnKeepsRefusedSocket(t *testing.T) {
	conn, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := ListenOn(conn); err == nil {
		t.Fatal("accepted a connected socket")
	}
	if _, err := conn.Write([]byte{0}); err != nil {
		t.Fatalf("refused socket was closed: %v", err)
	}
}

func entity(kind byte, format byte, parent uint16, representation string) *xrce.Entity {
	e := &xrce.Entity{Kind: kind, Format: format, Parent: parent, Representation: []byte(representation)}
	if kind == xrce.Topic && format == xrce.Binary {
		e.Topic = &xrce.TopicBinary{Name: representation}
	}
	return e
}

func TestRefuseUnsupportedClientProperties(t *testing.T) {
	l, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	to := addrPort(l.LocalAddr())
	first := udpAt(t, "udp4", "127.0.0.1:0")
	second := udpAt(t, "udp4", "127.0.0.1:0")
	// CREATE_CLIENT with shared memory requested (uxr_sm=1).
	const request = "8000000000012800585243450100010f1234567881010000" +
		"01000000070000007578725f736d0000020000003100fc01"
	refused := hexBytes("8100000004010b008600585243450100000000")
	wantReply(t, exchange(t, first, to, request, answered), refused)
	if l.Stats().LastSessionGeneration != 0 {
		t.Fatal("admitted an unsupported client")
	}
	wantReply(t, exchange(t, first, to, helloRequest, answered), hexBytes(helloReply))
	wantReply(t, exchange(t, second, to, request, answered), refused)
	wantReply(t, exchange(t, first, to, sessionPing, answered), hexBytes(sessionPong))
}

func TestObjects(t *testing.T) {
	const participant, topic, publisher, writer = 0x11, 0x12, 0x13, 0x15
	w := entity(xrce.DataWriter, xrce.Binary, publisher, "w")
	w.TopicID = topic
	reuse := entity(xrce.Topic, xrce.Binary, participant, "a")
	reuse.Reuse = true
	// Same decoded fields, different CDR padding or byte order.
	reuse.Representation = []byte("different encoding")
	invalid := entity(xrce.Topic, xrce.Binary, participant, "bad")
	invalid.Invalid, invalid.Replace = true, true
	mismatch := entity(xrce.Topic, xrce.Binary, participant, "b")
	mismatch.Reuse = true

	o := objects{}
	for i, c := range []struct {
		id     uint16
		e      *xrce.Entity
		want   xrce.Status
		reason Reason
	}{
		{topic, entity(xrce.Topic, xrce.Binary, participant, "a"), xrce.UnknownReference, ReasonReference},
		{participant, entity(xrce.Participant, xrce.XML, 0, "<dds/>"), xrce.OK, 0},
		{topic, entity(xrce.Topic, xrce.Binary, participant, "a"), xrce.OK, 0},
		{publisher, entity(xrce.Publisher, xrce.Binary, participant, ""), xrce.OK, 0},
		{writer, w, xrce.OK, 0},
		{topic, entity(xrce.Topic, xrce.Binary, participant, "b"), xrce.AlreadyExists, ReasonExists},
		{topic, invalid, xrce.InvalidData, ReasonInvalid},
		{topic, reuse, xrce.OKMatched, 0},
		{topic, mismatch, xrce.Mismatch, ReasonMismatch},
		{0x21, entity(xrce.Participant, xrce.Reference, 0, "px4_participant"), xrce.UnknownReference, ReasonRepresentation},
		{0x22, entity(xrce.Topic, xrce.XML, participant, "<topic/>"), xrce.Incompatible, ReasonRepresentation},
		{0x27, entity(xrce.Requester, xrce.Binary, participant, ""), xrce.Incompatible, ReasonUnsupported},
	} {
		if got, reason := o.create(c.id, c.e, nil); got != c.want || reason != c.reason {
			t.Fatalf("create %d (%04x): status %#x reason %d, want %#x %d", i, c.id, got, reason, c.want, c.reason)
		}
	}

	if o[writer] != w {
		t.Fatal("a refused replacement or a matching reuse removed the writer")
	}

	// Replacing the topic deletes the writer created for it.
	replacement := entity(xrce.Topic, xrce.Binary, participant, "b")
	replacement.Replace = true
	var gone []uint16
	record := func(id uint16, _ *xrce.Entity) { gone = append(gone, id) }
	if got, _ := o.create(topic, replacement, record); got != xrce.OK || o[writer] != nil || o[publisher] == nil ||
		!slices.Equal(gone, []uint16{topic, writer}) {
		t.Fatalf("replace: status %#x, objects %v, gone %x", got, o, gone)
	}
	gone = nil
	if !o.remove(participant, record) || len(o) != 0 || o.remove(participant, nil) || len(gone) != 3 || gone[0] != participant {
		t.Fatalf("objects after deleting the participant: %v", o)
	}
}
