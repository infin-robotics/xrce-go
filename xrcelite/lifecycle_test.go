package xrcelite

import (
	"fmt"
	"testing"
	"time"

	"github.com/infin-robotics/xrce-go"
)

// createWriter is a CREATE submessage, request id, for data writer 0x15 on
// topic 0x12 and publisher 0x13, with the given flags, CDR padding octet
// and history depth.
func createWriter(id, flags, pad, depth string) string {
	return "01" + flags + "1c00" + id + "0015" + "0503" + "0000" + "0e000000" +
		"0012" + "01" + "00" + "0200" + "01" + pad + depth + "00000000" + "0013"
}

func TestEntityLifecycle(t *testing.T) {
	s := new(xrce.Session)
	now := time.Unix(123, 0)
	if out, err := receive(s, now, hexBytes(helloRequest)); err != nil || out.Change != xrce.Started {
		t.Fatalf("start: %+v %v", out, err)
	}
	driver := receiver{l: listen(t), session: s, objects: objects{}}
	seq := 0
	// run delivers a reliable datagram and checks the statuses it yields,
	// each echoing the request and object IDs.
	run := func(body string, want ...string) {
		t.Helper()
		out, err := receive(s, now, hexBytes(fmt.Sprintf("8180%02x00", seq)+body))
		if err != nil {
			t.Fatal(err)
		}
		if len(out.Requests) != len(want) {
			t.Fatalf("seq %d: %d requests", seq, len(out.Requests))
		}
		for i, r := range out.Requests {
			status, _ := driver.apply(r)
			p, err := s.Complete(now, r, status)
			if err != nil || len(p) != 14 || fmt.Sprintf("%x", p[8:]) != want[i] {
				t.Fatalf("seq %d request %d: status %x, want %s (%v)", seq, i, p, want[i], err)
			}
		}
		seq++
	}
	// The C client's setup: participant, topic, publisher and writer.
	run(writePolicySetup[8:], "000a00110000", "000b00120000", "000c00130000", "000d00150000")

	writer := createWriter
	// The client retries with other padding: still the same writer.
	run(writer("000e", "07", "00", "0100"), "000e00150100")
	run(writer("000f", "03", "78", "0200"), "000f00158100") // reuse, other depth
	run(writer("0010", "01", "78", "0100"), "001000158200") // no flags
	run(writer("0011", "05", "78", "0200"), "001100150000") // replace
	if *driver.objects[0x15].Writer.QoS.HistoryDepth != 2 {
		t.Fatal("not replaced")
	}
	// Deleting the topic deletes its writer.
	run("0301040000120012"+"0301040000130015"+"0301040000140012",
		"001200120000", "001300158400", "001400128400")
	if g := driver.objects; len(g) != 2 || g[0x11] == nil || g[0x13] == nil {
		t.Fatalf("remaining: %v", g)
	}
	if out, err := receive(s, now, hexBytes("81000000030104000002fffe")); err != nil || out.Change != xrce.Ended {
		t.Fatalf("logout: %+v", out)
	}
}
