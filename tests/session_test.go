//go:build interop

package tests

import (
	"testing"
	"time"

	"github.com/infin-robotics/xrce-go/internal/xrce"
)

func TestClientPingAndSync(t *testing.T) {
	p := newPeer(t)
	var s xrce.Session
	for _, cmd := range []string{"ping", "sync"} {
		wait := startClient(t, cmd, "127.0.0.1", p.port())
		for {
			if err := p.conn.SetReadDeadline(time.Now().Add(4 * time.Second)); err != nil {
				t.Fatal(err)
			}
			var buf [2048]byte
			n, addr, err := p.conn.ReadFromUDP(buf[:])
			if err != nil {
				t.Fatal(cmd, err)
			}
			out, err := s.Receive(time.Now(), buf[:n])
			if err != nil {
				t.Fatalf("%s: %x: %v", cmd, buf[:n], err)
			}
			for _, packet := range out.Packets {
				if _, err := p.conn.WriteToUDP(packet, addr); err != nil {
					t.Fatal(err)
				}
			}
			if cmd == "ping" || out.Change == xrce.Ended {
				break
			}
		}
		if r := wait(); r.code != 0 {
			t.Fatalf("%s: %+v", cmd, r)
		}
	}
}
