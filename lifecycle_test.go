package xrce

import (
	"fmt"
	"testing"
)

// registry is a minimal driver: Table 5 of §7.8.3.1 for CREATE and
// §7.8.3.4 for DELETE, which also deletes the entities created from the
// deleted one.
type registry map[uint16]*Entity

func (g registry) apply(r Request) Status {
	switch r.Kind {
	case Create:
		e := r.Entity
		if e.Invalid {
			return InvalidData
		}
		if old, ok := g[r.Object]; ok {
			switch {
			case e.Reuse && old.Matches(e):
				return OKMatched
			case e.Reuse && !e.Replace:
				return Mismatch
			case !e.Replace:
				return AlreadyExists
			}
			g.remove(r.Object)
		}
		g[r.Object] = e
		return OK
	case Delete:
		if g.remove(r.Object) {
			return OK
		}
	}
	return UnknownReference
}

func (g registry) remove(id uint16) bool {
	if _, ok := g[id]; !ok {
		return false
	}
	delete(g, id)
	for child, e := range g {
		if e.Kind != Participant && e.Parent == id || e.TopicID == id && (e.Kind == DataWriter || e.Kind == DataReader) {
			g.remove(child)
		}
	}
	return true
}

func TestEntityLifecycle(t *testing.T) {
	var s Session
	if out, err := s.Admit(admission(t, &s, helloProps), OK); err != nil || out.Change != Started {
		t.Fatalf("admit: %+v %v", out, err)
	}
	g := registry{}
	seq := 0
	// run delivers a reliable datagram and checks the statuses it yields,
	// each echoing the request and object IDs.
	run := func(body string, want ...string) {
		t.Helper()
		out := receive(t, &s, fmt.Sprintf("8180%02x00", seq)+body)
		if len(out.Requests) != len(want) {
			t.Fatalf("seq %d: %d requests", seq, len(out.Requests))
		}
		for i, r := range out.Requests {
			p, err := s.Complete(now, r, g.apply(r))
			if err != nil || fmt.Sprintf("%x", p[len(p)-6:]) != want[i] {
				t.Fatalf("seq %d request %d: status %x, want %s (%v)", seq, i, p, want[i], err)
			}
		}
		seq++
	}
	// The C client's setup: participant, topic, publisher and writer.
	run(setup[8:], "000a00110000", "000b00120000", "000c00130000", "000d00150000")

	writer := func(id, flags, pad, depth string) string {
		return "01" + flags + "1c00" + id + "0015" + "0503" + "0000" + "0e000000" +
			"0012" + "01" + "00" + "0200" + "01" + pad + depth + "00000000" + "0013"
	}
	// The client retries with other padding: still the same writer.
	run(writer("000e", "07", "00", "0100"), "000e00150100")
	run(writer("000f", "03", "78", "0200"), "000f00158100") // reuse, other depth
	run(writer("0010", "01", "78", "0100"), "001000158200") // no flags
	run(writer("0011", "05", "78", "0200"), "001100150000") // replace
	if *g[0x15].Writer.QoS.HistoryDepth != 2 {
		t.Fatal("not replaced")
	}
	// Deleting the topic deletes its writer.
	run(sub(deleteObject, 1, "00120012")+sub(deleteObject, 1, "00130015")+sub(deleteObject, 1, "00140012"),
		"001200120000", "001300158400", "001400128400")
	if len(g) != 2 || g[0x11] == nil || g[0x13] == nil {
		t.Fatalf("remaining: %v", g)
	}
	if out := receive(t, &s, logout); out.Change != Ended {
		t.Fatalf("logout: %+v", out)
	}
}
