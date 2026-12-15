//go:build interop

package tests

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/infin-robotics/xrce-go/xrcelite"
)

func startListener(t *testing.T) (*xrcelite.Listener, string) {
	t.Helper()
	l, err := xrcelite.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l, strconv.Itoa(l.LocalAddr().(*net.UDPAddr).Port)
}

func runClient(t *testing.T, args ...string) {
	t.Helper()
	if r := startClient(t, args...)(); r.code != 0 {
		t.Fatalf("client %v: %+v", args, r)
	}
}

// wantPayload is sample n of the test client, as its README describes.
func wantPayload(n uint32) []byte {
	b := binary.LittleEndian.AppendUint64(nil, uint64(n)*1000)
	b = binary.LittleEndian.AppendUint32(b, n)
	return binary.LittleEndian.AppendUint32(b, math.Float32bits(float32(n)*0.25))
}

func nextResult(l *xrcelite.Listener) (xrcelite.Sample, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return l.Next(ctx)
}

func next(t *testing.T, l *xrcelite.Listener) xrcelite.Sample {
	t.Helper()
	s, err := nextResult(l)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func checkPublished(t *testing.T, s xrcelite.Sample, n uint32, generation uint64, after time.Time) {
	t.Helper()
	if s.Topic != "rt/xrce_go/sample" || s.TypeName != "xrce_go::msg::dds_::Sample_" ||
		!bytes.Equal(s.Payload, wantPayload(n)) || s.SessionGeneration != generation ||
		s.ReceivedAt.Before(after) || s.ReceivedAt.After(time.Now()) {
		t.Fatalf("sample %d of generation %d: %+v", n, generation, s)
	}
}

// wantNoSession checks that answered traffic left no peer or session. The
// request is counted before it is answered, so the count is not racy.
func wantNoSession(t *testing.T, l *xrcelite.Listener, what string) {
	t.Helper()
	st := l.Stats()
	if st.DatagramsReceived == 0 || st.Peer.IsValid() || st.ClientKey != 0 || st.LastSessionGeneration != 0 ||
		st.SessionActive || st.SessionAttempts != 0 || !st.SessionStartedAt.IsZero() || !st.LastPeerPacketAt.IsZero() {
		t.Fatalf("%s admitted a peer: %+v", what, st)
	}
}

func TestListenerDiscovery(t *testing.T) {
	l, port := startListener(t)
	// The C client must find the listener's address and port in INFO.
	runClient(t, "-w", "2000", "discover", "127.0.0.1", port)
	wantNoSession(t, l, "discovery")
}

func TestListenerPublish(t *testing.T) {
	l, port := startListener(t)
	runClient(t, "-w", "2000", "ping", "127.0.0.1", port)
	wantNoSession(t, l, "ping")
	runClient(t, "-w", "2000", "sync", "127.0.0.1", port)
	if g := l.Stats().LastSessionGeneration; g != 1 {
		t.Fatalf("generation after sync: %d", g)
	}
	// Each run is a new process on a new port with the same key.
	for generation := uint64(2); generation <= 3; generation++ {
		start := time.Now()
		runClient(t, "-r", "-w", "2000", "-n", "3", "publish", "127.0.0.1", port)
		for n := uint32(1); n <= 3; n++ {
			checkPublished(t, next(t, l), n, generation, start)
		}
		st := l.Stats()
		if st.LastSessionGeneration != generation || st.LastSampleAt.Before(start) || st.LastPeerPacketAt.Before(st.LastSampleAt) {
			t.Fatalf("stats after generation %d: %+v", generation, st)
		}
	}
}

func TestListenerStalledConsumer(t *testing.T) {
	const capacity, published = 1024, 1100
	l, port := startListener(t)
	// Nobody calls Next. The client still creates its entities, publishes,
	// deletes its session and synchronises time in a new one.
	runClient(t, "-w", "2000", "-n", strconv.Itoa(published), "-i", "1", "publish", "127.0.0.1", port)
	before := l.Stats()
	if before.DroppedFull == 0 || before.LastSampleAt.IsZero() {
		t.Fatalf("loss not observable at end of burst: %+v", before)
	}
	runClient(t, "-w", "2000", "sync", "127.0.0.1", port)
	st := l.Stats()
	if st.DroppedFull != before.DroppedFull || st.DroppedFull > published-capacity || st.LastSessionGeneration != 2 || !st.LastSampleAt.IsZero() {
		t.Fatalf("stats: %+v", st)
	}
	// One batch drains the whole backlog, even across the session change.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	batch, err := l.NextBatch(ctx)
	if err != nil || len(batch) != capacity {
		t.Fatalf("got %d queued samples, want %d: %v", len(batch), capacity, err)
	}
	var last uint32
	for _, s := range batch {
		if len(s.Payload) != 16 {
			t.Fatalf("sample after %d: %+v", last, s)
		}
		n := binary.LittleEndian.Uint32(s.Payload[8:])
		if n <= last {
			t.Fatalf("sample %d after %d", n, last)
		}
		checkPublished(t, s, n, 1, time.Time{})
		last = n
	}
}

// A killed client never deletes its session. Other clients cannot join it,
// but the client's replacement starts a new one from another port.
func TestListenerPeerIsolationAndRestart(t *testing.T) {
	l, port := startListener(t)
	start := time.Now()
	ctx, kill := context.WithCancel(t.Context())
	defer kill()
	wait := startClientContext(t, ctx, "-n", "1000000", "-i", "10", "publish", "127.0.0.1", port)
	checkPublished(t, next(t, l), 1, 1, start)

	runClient(t, "-w", "200", "ping", "127.0.0.1", port)
	wantFailure(t, startClient(t, "-k", "0x0badf00d", "-a", "1", "publish", "127.0.0.1", port)(), 1, "create session: no reply")
	if s := next(t, l); s.SessionGeneration != 1 || l.Stats().LastSessionGeneration != 1 {
		t.Fatalf("session disturbed: %+v, %+v", s, l.Stats())
	}

	kill()
	if r := wait(); r.code >= 0 {
		t.Fatalf("expected a killed client, got %+v", r)
	}
	start = time.Now()
	runClient(t, "-w", "2000", "-n", "3", "publish", "127.0.0.1", port)
	s := next(t, l)
	for s.SessionGeneration == 1 {
		s = next(t, l)
	}
	for n := uint32(1); n <= 3; n++ {
		checkPublished(t, s, n, 2, start)
		if n < 3 {
			s = next(t, l)
		}
	}
}

var errInjected = errors.New("injected socket failure")

// faultConn fails reads once failReads is set and writes while failWrites
// is set.
type faultConn struct {
	net.PacketConn
	failReads, failWrites atomic.Bool
}

func (c *faultConn) ReadFrom(b []byte) (int, net.Addr, error) {
	n, from, err := c.PacketConn.ReadFrom(b)
	if c.failReads.Load() {
		return 0, nil, errInjected
	}
	return n, from, err
}

func (c *faultConn) WriteTo(b []byte, to net.Addr) (int, error) {
	if c.failWrites.Load() {
		return 0, errInjected
	}
	return c.PacketConn.WriteTo(b, to)
}

func listenFaulty(t *testing.T) (*xrcelite.Listener, *faultConn, string) {
	t.Helper()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// A write deadline left by the previous owner must not stop replies.
	if err := conn.SetWriteDeadline(time.Unix(1, 0)); err != nil {
		t.Fatal(err)
	}
	fc := &faultConn{PacketConn: conn}
	l, err := xrcelite.ListenOn(fc)
	if err != nil {
		conn.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l, fc, strconv.Itoa(conn.LocalAddr().(*net.UDPAddr).Port)
}

func TestListenerReceiveFailure(t *testing.T) {
	l, fc, port := listenFaulty(t)
	start := time.Now()
	runClient(t, "-w", "2000", "-n", "3", "publish", "127.0.0.1", port)
	fc.failReads.Store(true)
	wantFailure(t, startClient(t, "-a", "1", "-w", "200", "ping", "127.0.0.1", port)(), 1, "ping: no reply")

	// Samples queued before the failure are still delivered.
	for n := uint32(1); n <= 3; n++ {
		checkPublished(t, next(t, l), n, 1, start)
	}
	if _, err := nextResult(l); !errors.Is(err, errInjected) {
		t.Fatalf("after failure: %v", err)
	}
	l.Close()
	if _, err := nextResult(l); !errors.Is(err, errInjected) || errors.Is(err, net.ErrClosed) {
		t.Fatalf("after Close: %v", err)
	}
}

func TestListenerSendFailure(t *testing.T) {
	l, fc, port := listenFaulty(t)
	fc.failWrites.Store(true)
	wantFailure(t, startClient(t, "-a", "1", "-w", "200", "ping", "127.0.0.1", port)(), 1, "ping: no reply")
	if _, err := nextResult(l); !errors.Is(err, errInjected) {
		t.Fatalf("Next: %v", err)
	}
}
