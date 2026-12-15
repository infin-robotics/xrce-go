package xrcelite

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/infin-robotics/xrce-go"
)

// benchReceiver returns a receiver with writer 0x15 created, reporting
// diagnostics as mode says: "disabled", "draining" to a reader, or "full"
// to a channel nobody reads, so that every event is built and dropped.
func benchReceiver(b *testing.B, mode string) (*receiver, net.Addr) {
	b.Helper()
	var opts []Option
	var ch chan Diagnostic
	switch mode {
	case "draining":
		ch = make(chan Diagnostic, 64)
		opts = append(opts, WithDiagnostics(ch))
	case "full":
		opts = append(opts, WithDiagnostics(make(chan Diagnostic)))
	}
	l, err := Listen("127.0.0.1:0", opts...)
	if err != nil {
		b.Fatal(err)
	}
	client, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	done := make(chan struct{})
	if ch != nil {
		go func() {
			for range ch {
			}
			close(done)
		}()
	}
	b.Cleanup(func() {
		l.Close() // no more sends
		if ch != nil {
			close(ch)
			<-done
		}
		client.Close()
	})
	r := &receiver{l: l, session: new(xrce.Session), objects: objects{}}
	for _, p := range []string{writePolicyHello, writePolicySetup} {
		if err := r.datagram(time.Now(), hexBytes(p), client.LocalAddr()); err != nil {
			b.Fatal(err)
		}
	}
	return r, client.LocalAddr()
}

// BenchmarkListener measures the receive path from datagram to Next.
// "pressure" keeps the queue full, so that each datagram reports the
// queue recovering and overflowing again.
func BenchmarkListener(b *testing.B) {
	workloads := []struct {
		name     string
		datagram string
		samples  int // taken by Next per datagram
		bytes    int
	}{
		{"steady", write(0, "01", "0015", strings.Repeat("ab", 32)), 1, 32},
		{"batched", writes(0, 16), 16, 16 * 4},
		{"large", write(0, "01", "0015", strings.Repeat("ab", 8192)), 1, 8192},
		{"pressure", writes(0, 2), 1, 2 * 4},
	}
	for _, w := range workloads {
		for _, mode := range []string{"disabled", "draining", "full"} {
			b.Run(w.name+"/"+mode, func(b *testing.B) {
				r, from := benchReceiver(b, mode)
				l, ctx := r.l, context.Background()
				p := hexBytes(w.datagram)
				seq := uint16(1)
				if w.name == "pressure" {
					if err := r.datagram(time.Now(), hexBytes(writes(seq, queueCapacity)), from); err != nil {
						b.Fatal(err)
					}
					seq++
				}
				b.SetBytes(int64(w.bytes))
				b.ReportAllocs()
				for b.Loop() {
					p[2], p[3] = byte(seq), byte(seq>>8)
					seq++
					if err := r.datagram(time.Now(), p, from); err != nil {
						b.Fatal(err)
					}
					for range w.samples {
						if _, err := l.Next(ctx); err != nil {
							b.Fatal(err)
						}
					}
				}
				b.StopTimer()
				if st := l.Stats(); !coherent(st) || st.Malformed+st.Ignored+st.SequenceGaps+st.Duplicates+st.OldMessages != 0 {
					b.Fatalf("stats: %+v", st)
				}
			})
		}
	}
}
