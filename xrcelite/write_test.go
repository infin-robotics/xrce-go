package xrcelite

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/infin-robotics/xrce-go"
)

// Session setup and the reliable creation of participant 0x11, topic 0x12
// rt/xrce_go/sample, publisher 0x13 and writer 0x15, as tests/client sends.
const (
	writePolicyHello = "8000000000011000585243450100010f123456788100fc01"
	writePolicySetup = "81800000" +
		"01056000000a001101020000510000003c6464733e3c7061727469636970616e743e3c727470733e" +
		"3c6e616d653e787263655f746573745f636c69656e743c2f6e616d653e3c2f727470733e3c2f7061" +
		"727469636970616e743e3c2f6464733e0000000001054600000b0012020300003800000012000000" +
		"72742f787263655f676f2f73616d706c650000011c000000787263655f676f3a3a6d73673a3a6464" +
		"735f3a3a53616d706c655f000011000001051000000c001303030000020000000000001101051c00" +
		"000d0015050300000e00000000120100020001780100000000000013"
)

// harness drives a receiver of a running listener directly, so a test
// controls arrival times and sees the replies to each datagram. The
// listener's own receiver sees no traffic.
type harness struct {
	t      *testing.T
	l      *Listener
	r      *receiver
	client net.PacketConn
	now    time.Time // arrival time of the next datagram; each advances it 1ms
}

func newHarness(t *testing.T, opts ...Option) *harness {
	t.Helper()
	l, err := Listen("127.0.0.1:0", opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	client, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	r := &receiver{l: l, session: new(xrce.Session), objects: objects{}}
	return &harness{t: t, l: l, r: r, client: client, now: time.Unix(1000, 0)}
}

// exchange delivers a hex datagram from the client and returns the replies.
func (h *harness) exchange(datagram string) [][]byte {
	h.t.Helper()
	p, err := hex.DecodeString(datagram)
	if err != nil {
		h.t.Fatal(err)
	}
	if err := h.r.datagram(h.now, p, h.client.LocalAddr()); err != nil {
		h.t.Fatal(err)
	}
	h.now = h.now.Add(time.Millisecond)
	// Replies are sent before datagram returns.
	var out [][]byte
	buf := make([]byte, 2048)
	for {
		h.client.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
		n, _, err := h.client.ReadFrom(buf)
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return out
		}
		if err != nil {
			h.t.Fatal(err)
		}
		out = append(out, bytes.Clone(buf[:n]))
	}
}

// The listener delivers FORMAT_DATA without replying. It refuses the other
// formats, which it cannot delimit or label, with a status and never queues
// them: in particular, a disposal is not delivered as a sample.
func TestWritePolicy(t *testing.T) {
	h := newHarness(t)
	l, exchange := h.l, h.exchange
	exchange(writePolicyHello)
	if got := exchange(writePolicySetup); len(got) != 5 {
		t.Fatalf("setup replies %x", got)
	}
	// status is the best-effort STATUS sequence number and result, if any.
	for i, c := range []struct{ write, status string }{
		{"0701070000210015aabbcc", ""},                         // FORMAT_DATA
		{"07030c0000220015" + "0200" + "112233641900", "0086"}, // disposal, B.3.4
		{"070b0d0000230015" + "01000000" + "0000" + "aabbcc", "0186"},
		{"0709100000240015" + "04000000" + "1400" + "1100" + "1a00" + "2400", "0286"},
		{"070f100000250015" + "0000000001000000" + "00000000", "0386"},
		{"0705070000260015aabbcc", "0485"}, // format outside Table 11
		{"07030700002700151000aa", "0585"}, // undefined state bit
		{"0701070000280016aabbcc", "0684"}, // not a writer
		{"07010700002900150123ff", ""},     // FORMAT_DATA again
		{"070d0700002a0015aabbcc", "0785"}, // format 0x0c
		{"07010800002b0015aabb", ""},       // truncated submessage, ignored
	} {
		got := exchange("8101" + hex.EncodeToString([]byte{byte(i), 0}) + c.write)
		want := ""
		if c.status != "" {
			want = "8101" + c.status[:2] + "00" + "05010600" + c.write[8:16] + c.status[2:] + "00"
		}
		if len(got) > 1 || want == "" && len(got) != 0 || want != "" && (len(got) != 1 || hex.EncodeToString(got[0]) != want) {
			t.Fatalf("write %d: replies %x, want %q", i, got, want)
		}
	}
	for _, want := range []string{"aabbcc", "0123ff"} {
		s, err := l.Next(context.Background())
		if err != nil || hex.EncodeToString(s.Payload) != want || s.Topic != "rt/xrce_go/sample" ||
			s.WriterID != 0x15 || s.Order != binary.LittleEndian {
			t.Fatalf("sample %+v, %v; want %s", s, err, want)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if s, err := l.Next(ctx); err == nil {
		t.Fatalf("refused write queued: %+v", s)
	}
}
