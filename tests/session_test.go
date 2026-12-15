//go:build interop

package tests

import (
	"bytes"
	"errors"
	"math"
	"net"
	"os"
	"testing"
	"time"

	"github.com/infin-robotics/xrce-go"
)

// Exercise the public API against the pinned client. The second publish
// reconnects on the same socket with the same key, starting at sequence 0.
func TestSession(t *testing.T) {
	p := newPeer(t)
	var s xrce.Session
	for _, cmd := range []string{"ping", "sync", "publish", "publish"} {
		t.Run(cmd, func(t *testing.T) {
			exercise(t, p, &s, cmd)
		})
	}
}

func exercise(t *testing.T, p *peer, s *xrce.Session, cmd string) {
	wait := startClient(t, "-w", "2000", "-n", "3", cmd, "127.0.0.1", p.port())
	var from *net.UDPAddr
	send := func(b []byte) {
		if _, err := p.conn.WriteToUDP(b, from); err != nil {
			t.Fatal(err)
		}
	}
	var creates, samples int
	var dropped []byte
	var repaired bool
	stop := time.Now().Add(5 * time.Second)
	for {
		deadline := s.Deadline()
		if deadline.IsZero() || stop.Before(deadline) {
			deadline = stop
		}
		if err := p.conn.SetReadDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		var buf [2048]byte
		n, addr, err := p.conn.ReadFromUDP(buf[:])
		now := time.Now()
		if errors.Is(err, os.ErrDeadlineExceeded) && now.Before(stop) {
			for _, b := range s.Tick(now) {
				send(b)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		from = addr
		out, err := s.Receive(now, buf[:n])
		if err != nil {
			t.Fatalf("%x: %v", buf[:n], err)
		}
		for _, b := range out.Packets {
			if bytes.Equal(b, dropped) {
				repaired = true
			}
			send(b)
		}
		for _, r := range out.Requests {
			switch r.Kind {
			case xrce.Create:
				creates++
				if r.Entity.Kind == xrce.Topic && (r.Entity.TopicName != "rt/xrce_go/sample" || r.Entity.TypeName != "xrce_go::msg::dds_::Sample_") {
					t.Fatal(r.Entity)
				}
			case xrce.WriteData:
				samples++
				checkSample(t, r, samples)
			default:
				t.Fatalf("unexpected request %+v", r)
			}
			b, err := s.Complete(now, r, xrce.OK)
			if err != nil {
				t.Fatal(err)
			}
			// Lose the final status, so only the agent's heartbeat can reveal
			// the gap. A replay must not require another Create operation.
			if r.Kind == xrce.Create && r.Entity.Kind == xrce.DataWriter {
				dropped = b
				continue
			}
			if b != nil {
				send(b)
			}
		}
		if cmd == "ping" || out.Change == xrce.Ended {
			break
		}
	}
	if r := wait(); r.code != 0 {
		t.Fatalf("client: %+v", r)
	}
	if cmd == "publish" && (creates != 4 || samples != 3 || !repaired) {
		t.Fatalf("creates=%d samples=%d repaired=%t", creates, samples, repaired)
	}
}

func checkSample(t *testing.T, r xrce.Request, n int) {
	t.Helper()
	if r.Object != 0x15 || len(r.Data) != 16 {
		t.Fatalf("unexpected write to %04x: %x", r.Object, r.Data)
	}
	stamp := r.Order.Uint64(r.Data)
	seq := r.Order.Uint32(r.Data[8:])
	value := math.Float32frombits(r.Order.Uint32(r.Data[12:]))
	if stamp != uint64(n)*1000 || seq != uint32(n) || value != float32(n)*0.25 {
		t.Fatalf("sample %d: timestamp=%d seq=%d value=%v", n, stamp, seq, value)
	}
}
