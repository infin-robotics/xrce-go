//go:build interop

package tests

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/infin-robotics/xrce-go/xrcelite"
)

// A participant name long enough that its CREATE spans several reliable
// fragments, as a long PX4 namespace would.
var fragmentedParticipant = "xrce_go/" + strings.Repeat("n", 990) + "/px4_micro_xrce_dds"

func hasFragment(m message) bool { return has(m, submessageFragment, 0) }

// once applies v to the first client datagram that matches and records
// that it did.
func once(fired *bool, match func(message) bool, v verdict) func(message) verdict {
	return func(m message) verdict {
		if *fired || !match(m) {
			return deliver
		}
		*fired = true
		return v
	}
}

// Each scenario runs the whole PX4 workload with deterministic faults on
// the client's datagrams. The client must recover by itself, and the
// listener must deliver every sample exactly once.
func TestPX4Faults(t *testing.T) {
	for _, x := range []struct {
		name    string
		inbound func(fired *bool) func(message) verdict
	}{
		{"lost fragment", func(fired *bool) func(message) verdict {
			return once(fired, hasFragment, drop)
		}},
		{"reordered fragments", func(fired *bool) func(message) verdict {
			return once(fired, hasFragment, hold)
		}},
		{"duplicated datagrams", func(fired *bool) func(message) verdict {
			return func(message) verdict {
				*fired = true
				return duplicate
			}
		}},
		{"lost writer group", func(fired *bool) func(message) verdict {
			return once(fired, func(m message) bool { return has(m, submessageCreate, kindDataWriter) }, drop)
		}},
		{"lost READ_DATA", func(fired *bool) func(message) verdict {
			return once(fired, func(m message) bool { return has(m, submessageReadData, 0) }, drop)
		}},
	} {
		t.Run(x.name, func(t *testing.T) {
			var fired bool // written on the listener's goroutine, under the tap's lock
			l, tp, port := listenTap(t, x.inbound(&fired), nil)
			writers := px4Writers()
			c := startScripted(t, t.Context(), port, "-w", "2000")
			setupPX4(t, c, fragmentedParticipant, writers)
			const rounds = 3
			for round := 1; round <= rounds; round++ {
				s := px4Round(writers, round)
				c.write(s...)
				expectSamples(t, l, 1, s...)
				c.ping()
				c.sync()
			}
			c.quit()

			tp.mu.Lock()
			ok := fired
			tp.mu.Unlock()
			if !ok {
				t.Fatal("fault never applied")
			}
			events := tp.events()
			checkPX4Wire(t, events, writers, rounds)
			fragments := map[uint16]bool{}
			for _, e := range events {
				if !e.reply && hasFragment(e.m) {
					fragments[e.m.seq] = true
				}
			}
			if len(fragments) < 3 {
				t.Errorf("participant CREATE in %d fragments, want at least 3", len(fragments))
			}
			if st := l.Stats(); st.LastSessionGeneration != 1 || st.DroppedFull != 0 {
				t.Errorf("stats: %+v", st)
			}
		})
	}
}

// Between commands the client keeps its session running: with no input,
// it still retransmits a lost READ_DATA until the listener has it.
func TestScriptServicesSessionWhileIdle(t *testing.T) {
	var fired bool
	_, tp, port := listenTap(t, once(&fired, func(m message) bool { return has(m, submessageReadData, 0) }, drop), nil)
	c := startScripted(t, t.Context(), port, "-w", "2000")
	c.session()
	c.participant("xrce_go/idle")
	r := px4Readers[0]
	c.reader(r)

	stop := time.Now().Add(5 * time.Second)
	for {
		var sent, acked int
		events := tp.events()
		for _, f := range find(events, false, submessageReadData) {
			if object(f.sub) == raw(r.id, kindDataReader) {
				sent++
				acked = f.at
			}
		}
		// The listener acknowledges the retransmission.
		if sent >= 2 {
			for _, e := range events[acked:] {
				if e.reply && has(e.m, submessageAckNack, 0) {
					c.quit()
					return
				}
			}
		}
		if time.Now().After(stop) {
			t.Fatalf("READ_DATA sent %d times while idle", sent)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A retried handshake comes from the same port and continues the session;
// a restarted client comes from a new port and starts a new generation
// that must recreate its entities.
func TestPX4RetryThenRestart(t *testing.T) {
	var fired bool
	dropStatusAgent := once(&fired, func(m message) bool { return has(m, submessageStatusAgent, 0) }, drop)
	diags := make(chan xrcelite.Diagnostic, 1024)
	l, tp, port := listenTap(t, nil, dropStatusAgent, xrcelite.WithDiagnostics(diags))
	writers := px4Writers()[:4]

	ctx, kill := context.WithCancel(t.Context())
	defer kill()
	a := startScripted(t, ctx, port, "-w", "2000")
	a.session()
	a.participant("xrce_go/px4_micro_xrce_dds")
	for _, w := range writers {
		a.writer(w)
	}
	s := px4Round(writers, 1)
	a.write(s...)
	expectSamples(t, l, 1, s...)
	handshakes := find(tp.events(), false, submessageCreateClient)
	if len(handshakes) != 2 || handshakes[0].ev.addr != handshakes[1].ev.addr {
		t.Fatalf("handshakes %+v, want a retry from one address", handshakes)
	}
	if st := l.Stats(); st.LastSessionGeneration != 1 {
		t.Fatalf("retry changed the session: %+v", st)
	}

	// Reserve a different source port before killing a. Otherwise the OS
	// can reuse its port and make the restart indistinguishable from a retry.
	b := startScripted(t, t.Context(), port, "-w", "2000")
	b.ping()
	kill()
	if r := a.wait(); r.code >= 0 {
		t.Fatalf("expected a killed client, got %+v", r)
	}
	setupPX4(t, b, "xrce_go/px4_micro_xrce_dds", writers)
	s = px4Round(writers, 2)
	b.write(s...)
	expectSamples(t, l, 2, s...)
	b.ping()
	b.sync()
	b.quit()

	handshakes = find(tp.events(), false, submessageCreateClient)
	if len(handshakes) != 3 || handshakes[2].ev.addr == handshakes[0].ev.addr {
		t.Fatalf("restart handshake from %s, first client %s", handshakes[len(handshakes)-1].ev.addr, handshakes[0].ev.addr)
	}
	if st := l.Stats(); st.LastSessionGeneration != 2 {
		t.Fatalf("stats after restart: %+v", st)
	}

	// Diagnostics name each handshake's generation and client address.
	type handshake struct {
		change     xrcelite.SessionChange
		generation uint64
		peer       string
	}
	var got []handshake
	for _, d := range closeDiagnostics(t, l, diags) {
		if e, ok := d.Event.(xrcelite.SessionEvent); ok {
			got = append(got, handshake{e.Change, d.SessionGeneration, d.Peer.String()})
		}
	}
	first, second := handshakes[0].ev.addr, handshakes[2].ev.addr
	want := []handshake{
		{xrcelite.SessionStarted, 1, first},
		{xrcelite.SessionRetried, 1, first},
		{xrcelite.SessionStarted, 2, second},
		{xrcelite.SessionEnded, 2, second},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("session diagnostics %+v, want %+v", got, want)
	}
	if st := l.Stats(); st.SessionAttempts != 3 || st.SessionRetries != 1 || st.SessionsEnded != 1 || st.DroppedDiagnostics != 0 {
		t.Fatalf("session stats: %+v", st)
	}
}
