package xrcelite

import (
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

const (
	sampleTopic = "rt/xrce_go/sample"
	sampleType  = "xrce_go::msg::dds_::Sample_"
	sessionRst  = "81000000" + "0c010000" // RESET of session 0x81
)

// write is a best-effort WRITE_DATA datagram of data for object, with seq
// as the stream sequence number and request ID. flags 01 is little endian.
func write(seq uint16, flags, object, data string) string {
	n := uint16(4 + len(data)/2)
	return fmt.Sprintf("8101%04x07%s%04x%04x%s%s", seq<<8|seq>>8, flags, n<<8|n>>8, seq, object, data)
}

// reliable is a datagram on reliable stream 0x80.
func reliable(seq uint16, body string) string {
	return fmt.Sprintf("8180%04x%s", seq<<8|seq>>8, body)
}

// coherent checks the sample identity and queue gauges of a snapshot.
func coherent(st Stats) bool {
	return st.SamplesReceived == st.SamplesDelivered+uint64(st.QueueDepth)+st.DroppedFull+st.DiscardedOnStop &&
		st.QueueCapacity == queueCapacity && st.QueueDepth <= st.QueueHighWater && st.QueueHighWater <= st.QueueCapacity
}

func TestWriterLifetime(t *testing.T) {
	h := newHarness(t)
	l := h.l
	check := func(want ...WriterInfo) {
		t.Helper()
		got := l.Writers()
		if !slices.Equal(got, want) {
			t.Fatalf("writers %+v\nwant    %+v", got, want)
		}
		if st := l.Stats(); st.ActiveWriters != len(want) {
			t.Fatalf("active writers %d, want %d", st.ActiveWriters, len(want))
		}
	}
	check()
	h.exchange(writePolicyHello)
	w := WriterInfo{ObjectID: 0x15, Topic: sampleTopic, TypeName: sampleType, SessionGeneration: 1, CreatedAt: h.now}
	h.exchange(writePolicySetup)
	check(w) // silent writers are listed

	h.exchange(write(0, "01", "0015", "aabbcc"))
	w.LastSampleAt = h.now
	h.exchange(write(1, "00", "0015", "0102030405"))
	h.exchange(write(2, "01", "0016", "ff")) // not a writer
	w.SamplesReceived, w.PayloadBytes = 2, 8
	check(w)
	for _, order := range []binary.ByteOrder{binary.LittleEndian, binary.BigEndian} {
		s, err := l.Next(context.Background())
		if err != nil || s.Order != order || s.WriterID != 0x15 || s.SessionGeneration != 1 {
			t.Fatalf("sample %+v, %v", s, err)
		}
	}

	// A RESET starts generation 2 without entities.
	h.exchange(sessionRst)
	check()
	if st := l.Stats(); st.LastSessionGeneration != 2 || !st.LastSampleAt.IsZero() || st.SamplesReceived != 2 {
		t.Fatalf("after reset: %+v", st)
	}
	w = WriterInfo{ObjectID: 0x15, Topic: sampleTopic, TypeName: sampleType, SessionGeneration: 2, CreatedAt: h.now}
	h.exchange(writePolicySetup)
	h.exchange(write(0, "01", "0015", "aabb"))
	w.LastSampleAt, w.SamplesReceived, w.PayloadBytes = h.now.Add(-time.Millisecond), 1, 2

	// A matching reuse and a refused mismatch keep the writer and its counters.
	h.exchange(reliable(1, createWriter("000e", "07", "00", "0100")))
	h.exchange(reliable(2, createWriter("000f", "03", "78", "0200")))
	check(w)
	// A replacement starts again.
	w = WriterInfo{ObjectID: 0x15, Topic: sampleTopic, TypeName: sampleType, SessionGeneration: 2, CreatedAt: h.now}
	h.exchange(reliable(3, createWriter("0010", "05", "78", "0200")))
	check(w)
	// Deleting the topic deletes the writer.
	h.exchange(reliable(4, "0301040000120012"))
	check()
	h.exchange(write(1, "01", "0015", "aabb"))
	st := l.Stats()
	if st.SamplesReceived != 3 || st.PayloadBytes != 10 || st.SamplesDelivered != 2 || st.QueueDepth != 1 || !coherent(st) {
		t.Fatalf("stats: %+v", st)
	}
}

// A reliable write held for reordering keeps its own arrival time, which
// must not move LastSampleAt backwards.
func TestLastSampleAtIsNewest(t *testing.T) {
	h := newHarness(t)
	h.exchange(writePolicyHello)
	h.exchange(writePolicySetup)
	early := h.now
	h.exchange(reliable(2, write(2, "01", "0015", "02")[8:])) // held
	late := h.now
	h.exchange(reliable(1, write(1, "01", "0015", "01")[8:]))
	for _, want := range []time.Time{late, early} {
		if s, err := h.l.Next(context.Background()); err != nil || s.ReceivedAt != want {
			t.Fatalf("sample %+v, %v; want arrival %v", s, err, want)
		}
	}
	if st, w := h.l.Stats(), h.l.Writers(); st.LastSampleAt != late || len(w) != 1 || w[0].LastSampleAt != late {
		t.Fatalf("stats %+v, writers %+v", st, w)
	}
}

func TestTrafficCounters(t *testing.T) {
	h := newHarness(t)
	at := h.now
	h.exchange("00") // not XRCE
	h.exchange(writePolicyHello)
	st := h.l.Stats()
	if st.DatagramsReceived != 2 || st.BytesReceived != 1+24 || st.DatagramsSent != 1 || st.BytesSent != 19 ||
		st.LastDatagramAt != at.Add(time.Millisecond) || st.LastPeerPacketAt != st.LastDatagramAt ||
		st.SessionStartedAt != st.LastDatagramAt || !st.SessionActive || st.ClientKey != 0x12345678 ||
		st.Peer != unmap(addrPort(h.client.LocalAddr())) {
		t.Fatalf("stats: %+v", st)
	}
	h.exchange("81000000" + "03010400" + "0002fffe") // DELETE the session
	if st := h.l.Stats(); st.SessionActive || st.SessionsEnded != 1 || st.LastSessionGeneration != 1 {
		t.Fatalf("after logout: %+v", st)
	}
}

func TestQueueAccounting(t *testing.T) {
	l := listen(t)
	for range queueCapacity + 3 {
		l.admit(Sample{Payload: make([]byte, 3)})
	}
	for range 2 {
		l.Next(context.Background())
	}
	st := l.Stats()
	if st.SamplesReceived != queueCapacity+3 || st.SamplesDelivered != 2 || st.DroppedFull != 3 || !coherent(st) ||
		st.QueueDepth != queueCapacity-2 || st.QueueHighWater != queueCapacity || st.PayloadBytes != 3*(queueCapacity+3) {
		t.Fatalf("stats: %+v", st)
	}
	l.Close()
	st = l.Stats()
	if st.QueueDepth != 0 || st.DiscardedOnStop != queueCapacity-2 || st.QueueHighWater != queueCapacity || !coherent(st) {
		t.Fatalf("after Close: %+v", st)
	}
}

// Snapshots taken while the receiver, a consumer and Close run are coherent.
func TestSnapshotsUnderLoad(t *testing.T) {
	l := listen(t)
	agent := addrPort(l.LocalAddr())
	c := udpAt(t, "udp4", "127.0.0.1:0")
	wantReply(t, exchange(t, c, agent, writePolicyHello, answered), hexBytes(helloReply))
	if exchange(t, c, agent, writePolicySetup, answered) == nil {
		t.Fatal("no setup reply")
	}
	// The first reply is the stream ACK, sent before the entities exist.
	for deadline := time.Now().Add(answered); len(l.Writers()) != 1; {
		if time.Now().After(deadline) {
			t.Fatalf("writer not created: %+v", l.Stats())
		}
		time.Sleep(time.Millisecond)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	shutdown := sync.OnceFunc(func() {
		l.Close()
		close(stop)
		wg.Wait()
	})
	t.Cleanup(shutdown)
	wg.Add(2)
	go func() { // consumer
		defer wg.Done()
		for {
			if _, err := l.Next(context.Background()); err != nil {
				return
			}
		}
	}()
	go func() { // observer
		defer wg.Done()
		for {
			// Listener totals only grow, so they bound earlier writer counts.
			ws := l.Writers()
			st := l.Stats()
			if !coherent(st) || len(ws) != 1 || ws[0].SamplesReceived > st.SamplesReceived {
				t.Errorf("incoherent snapshot: %+v, writers %+v", st, ws)
				return
			}
			select {
			case <-stop:
				return
			default:
			}
		}
	}()
	const n = 2000
	deadline := time.Now().Add(10 * time.Second)
	for i := range n {
		if _, err := c.WriteToUDPAddrPort(hexBytes(write(uint16(i), "01", "0015", "00112233")), agent); err != nil {
			t.Fatal(err)
		}
		if i%100 == 99 { // pace the sender so loopback does not drop
			for l.Stats().SamplesReceived < uint64(i+1) {
				if time.Now().After(deadline) {
					t.Fatalf("listener did not keep up: %+v", l.Stats())
				}
				time.Sleep(time.Millisecond)
			}
		}
	}
	shutdown()
	st := l.Stats()
	if st.SamplesReceived != n || st.QueueDepth != 0 || !coherent(st) {
		t.Fatalf("after Close: %+v", st)
	}
	if ws := l.Writers(); len(ws) != 1 || ws[0].SamplesReceived != n || ws[0].PayloadBytes != 4*n {
		t.Fatalf("writers after Close: %+v", ws)
	}
}
