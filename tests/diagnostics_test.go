//go:build interop

package tests

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/infin-robotics/xrce-go/xrcelite"
)

// closeDiagnostics closes l, then the caller-owned ch. A send after Close
// returned would panic. It returns what ch still held.
func closeDiagnostics(t *testing.T, l *xrcelite.Listener, ch chan xrcelite.Diagnostic) []xrcelite.Diagnostic {
	t.Helper()
	if err := l.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Close: %v", err)
	}
	close(ch)
	var out []xrcelite.Diagnostic
	for d := range ch {
		out = append(out, d)
	}
	return out
}

// A diagnostics channel nobody drains does not hold up the protocol: the
// client recovers a reordered fragment and a lost writer status, and its
// sample arrives once despite a duplicate. Every diagnostic that did not
// fit is counted.
func TestListenerDiagnosticsSaturated(t *testing.T) {
	w := topic{2, "rt/xrce_go/diagnostics", "xrce_go::msg::dds_::Diagnostics_"}
	writer := raw(w.id, kindDataWriter)
	// The faults target this writer, not the orphan's.
	about := func(m message, id byte) bool {
		for _, s := range m.subs {
			if s.id == id && len(s.payload) >= 4 && object(s) == writer {
				return true
			}
		}
		return false
	}
	var held, doubled, lost bool // under the tap's lock
	inbound := func(m message) verdict {
		switch {
		case !held && hasFragment(m):
			held = true
			return hold
		case !doubled && about(m, submessageWriteData):
			doubled = true
			return duplicate
		}
		return deliver
	}
	outbound := once(&lost, func(m message) bool { return about(m, submessageStatus) }, drop)
	ch := make(chan xrcelite.Diagnostic, 2)
	start := time.Now()
	l, tp, port := listenTap(t, inbound, outbound, xrcelite.WithDiagnostics(ch))

	c := startScripted(t, t.Context(), port, "-w", "2000")
	c.ping()
	c.session()
	if r := c.do("writer 1 rt/xrce_go/orphan xrce_go::msg::dds_::Orphan_"); r == "ok writer topic=ok publisher=ok datawriter=ok" {
		t.Fatal("writer without a participant succeeded")
	}
	c.participant(fragmentedParticipant)
	c.writer(w)
	payload := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	c.write(sample{w, payload})
	s := next(t, l)
	// The C client writes in its native order and flags it.
	if s.WriterID != writer || s.Topic != w.name || s.SessionGeneration != 1 || s.Order != binary.LittleEndian || !bytes.Equal(s.Payload, payload) {
		t.Fatalf("sample %+v", s)
	}
	if ws := l.Writers(); len(ws) != 1 || ws[0].ObjectID != writer || ws[0].Topic != w.name || ws[0].SamplesReceived != 1 || !ws[0].LastSampleAt.Equal(s.ReceivedAt) {
		t.Fatalf("writers %+v", ws)
	}
	c.sync()
	c.quit()

	tp.mu.Lock()
	fired := held && doubled && lost
	tp.mu.Unlock()
	if !fired {
		t.Fatal("a fault was never applied")
	}
	got := closeDiagnostics(t, l, ch)
	st := l.Stats()
	if st.SamplesReceived != 1 || st.SamplesDelivered != 1 || st.TimeSyncs != 1 || st.SessionsEnded != 1 ||
		st.SequenceGaps == 0 || st.Duplicates == 0 || st.Retransmissions == 0 || st.RequestsRejected == 0 {
		t.Fatalf("stats: %+v", st)
	}
	// Each counted occurrence below has its own diagnostic, plus Stopped.
	least := st.SessionAttempts + st.SessionsEnded + st.EntitiesCreated + st.RequestsRejected +
		st.SequenceGaps + st.Duplicates + st.OldMessages + 1
	if len(got) != cap(ch) || uint64(len(got))+st.DroppedDiagnostics < least {
		t.Fatalf("received %d, dropped %d, want %d and at least %d in total", len(got), st.DroppedDiagnostics, cap(ch), least)
	}

	// The channel kept the oldest diagnostics: the handshake comes first.
	client, err := netip.ParseAddrPort(tp.events()[0].addr)
	if err != nil {
		t.Fatal(err)
	}
	e, ok := got[0].Event.(xrcelite.SessionEvent)
	if d := got[0]; !ok || e.Change != xrcelite.SessionStarted || d.SessionGeneration != 1 || d.Peer != client ||
		d.LocalAddr != l.LocalAddr().(*net.UDPAddr).AddrPort() || d.Time.Before(start) {
		t.Fatalf("first diagnostic %+v", got[0])
	}
}
