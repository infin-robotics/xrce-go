//go:build interop

package tests

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"unicode"

	"github.com/infin-robotics/xrce-go/xrcelite"
)

// XRCE submessages and object kinds used below, beyond those in client_test.go.
const (
	submessageStatus    = 0x05
	submessageWriteData = 0x07
	submessageReadData  = 0x08
	submessageAckNack   = 0x0a
	submessageFragment  = 0x0d

	kindSubscriber = 0x04
	kindDataReader = 0x06
	kindReplier    = 0x08

	streamBestEffort = 0x01
)

// raw is an object ID as it appears on the wire.
func raw(id uint16, kind byte) uint16 { return id<<4 | uint16(kind) }

// The synthetic PX4-like workload. PX4 derives a writer group's object ID
// from the uORB ID plus instance × topic count, appends a message version
// to some topic names, and numbers readers and repliers from 0x800.
const (
	px4TopicCount = 64
	px4InputBase  = 0x800
)

func px4Writers() []topic {
	subsystems := []string{"nav", "imu", "gnss", "power", "motor", "link", "mission", "payload", "thermal"}
	kinds := []string{"state", "status", "estimate", "setpoint", "health"}
	extra := map[string]int{"imu_state": 2, "motor_state": 3, "power_state": 1} // further instances
	var out []topic
	for i := range len(subsystems) * len(kinds) {
		base := subsystems[i%len(subsystems)] + "_" + kinds[i/len(subsystems)]
		orbID := uint16(i + 1)
		name := "rt/fmu/out/" + base
		if i%7 == 3 {
			name += "_v" + strconv.Itoa(1+i%3)
		}
		typ := "px4_msgs::msg::dds_::" + camel(base) + "_"
		out = append(out, topic{orbID, name, typ})
		for instance := 1; instance <= extra[base]; instance++ {
			out = append(out, topic{orbID + uint16(instance)*px4TopicCount, fmt.Sprintf("%s_%d", name, instance), typ})
		}
	}
	return out
}

func camel(s string) string {
	var b strings.Builder
	for _, w := range strings.Split(s, "_") {
		r := []rune(w)
		b.WriteRune(unicode.ToUpper(r[0]))
		b.WriteString(string(r[1:]))
	}
	return b.String()
}

var (
	px4Readers = []topic{
		{px4InputBase, "rt/fmu/in/nav_setpoint_input", "px4_msgs::msg::dds_::NavSetpointInput_"},
		{px4InputBase + 1, "rt/fmu/in/mission_request_v1", "px4_msgs::msg::dds_::MissionRequest_"},
	}
	px4Replier = []string{
		strconv.Itoa(px4InputBase), "demo_command",
		"px4_msgs::srv::dds_::DemoCommand_Request_", "px4_msgs::srv::dds_::DemoCommand_Response_",
		"rq/fmu/demo_commandRequest", "rr/fmu/demo_commandReply",
	}
)

// px4Round is one sample per writer, with sizes from 1 to 600 bytes, more
// than one best-effort datagram holds. Like a PX4 message, each sample of
// at least 8 bytes starts with a timestamp.
func px4Round(writers []topic, round int) []sample {
	sizes := []int{1, 2, 3, 4, 5, 7, 8, 9, 12, 13, 16, 17, 24, 31, 32, 40, 48, 63, 64, 100}
	out := make([]sample, len(writers))
	for i, w := range writers {
		n := sizes[i%len(sizes)]
		if i == len(writers)/2 {
			n = 600
		}
		p := make([]byte, n)
		for j := range p {
			p[j] = byte(i*7 + round + j)
		}
		if n >= 8 {
			binary.LittleEndian.PutUint64(p, uint64(round)*1_000_000+uint64(i))
		}
		out[i] = sample{w, p}
	}
	return out
}

// tap is a fixture-owned socket between the listener and the client. It
// records every datagram in both directions, in the order the listener
// handled them, and lets a test drop, duplicate or delay client datagrams
// and drop replies. Filters run on the listener's goroutine.
type tap struct {
	net.PacketConn
	mu       sync.Mutex
	inbound  func(m message) verdict
	outbound func(m message) verdict
	log      []event
	queue    []datagram // delivered to the listener before reading again
	held     []datagram // delivered after the next datagram
}

type verdict int

const (
	deliver verdict = iota
	drop
	duplicate
	hold // deliver after the next delivered datagram
)

type datagram struct {
	b    []byte
	from net.Addr
}

type event struct {
	reply bool
	addr  string // client address
	m     message
}

func listenTap(t *testing.T, inbound, outbound func(message) verdict, opts ...xrcelite.Option) (*xrcelite.Listener, *tap, string) {
	t.Helper()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c := &tap{PacketConn: conn, inbound: inbound, outbound: outbound}
	l, err := xrcelite.ListenOn(c, opts...)
	if err != nil {
		conn.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l, c, strconv.Itoa(conn.LocalAddr().(*net.UDPAddr).Port)
}

func (c *tap) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		c.mu.Lock()
		if len(c.queue) > 0 {
			d := c.queue[0]
			c.queue = c.queue[1:]
			c.mu.Unlock()
			return copy(b, d.b), d.from, nil
		}
		c.mu.Unlock()
		n, from, err := c.PacketConn.ReadFrom(b)
		if err != nil {
			return n, from, err
		}
		d := datagram{bytes.Clone(b[:n]), from}
		m, err := parseMessage(d.b)
		c.mu.Lock()
		v := deliver
		if err == nil {
			c.log = append(c.log, event{addr: from.String(), m: m})
			if c.inbound != nil {
				v = c.inbound(m)
			}
		}
		switch v {
		case deliver, duplicate:
			c.queue = append(c.queue, d)
			if v == duplicate {
				c.queue = append(c.queue, d)
			}
			c.queue = append(c.queue, c.held...)
			c.held = nil
		case hold:
			c.held = append(c.held, d)
		}
		c.mu.Unlock()
	}
}

func (c *tap) WriteTo(b []byte, to net.Addr) (int, error) {
	m, err := parseMessage(b)
	c.mu.Lock()
	v := deliver
	if err == nil {
		c.log = append(c.log, event{reply: true, addr: to.String(), m: m})
		if c.outbound != nil {
			v = c.outbound(m)
		}
	}
	c.mu.Unlock()
	if v == drop {
		return len(b), nil
	}
	return c.PacketConn.WriteTo(b, to)
}

func (c *tap) events() []event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]event(nil), c.log...)
}

// find returns the index in events of each submessage with the given ID,
// and the submessages themselves.
type found struct {
	at  int
	ev  event
	sub submessage
}

func find(events []event, reply bool, id byte) []found {
	var out []found
	for i, e := range events {
		if e.reply != reply {
			continue
		}
		for _, s := range e.m.subs {
			if s.id == id {
				out = append(out, found{i, e, s})
			}
		}
	}
	return out
}

func object(s submessage) uint16 { return binary.BigEndian.Uint16(s.payload[2:4]) }

// has reports whether a message contains a submessage with the given ID
// and, unless kind is zero, an object of that kind.
func has(m message, id byte, kind byte) bool {
	for _, s := range m.subs {
		if s.id == id && len(s.payload) >= 4 && (kind == 0 || byte(object(s)&15) == kind) {
			return true
		}
	}
	return false
}

// checkPX4Wire checks what the client sent for each writer group, reader
// and the replier, and that the listener never reported an error.
func checkPX4Wire(t *testing.T, events []event, writers []topic, rounds int) {
	t.Helper()
	creates := map[uint16]submessage{}
	firstCreate := map[uint16]int{}
	for _, f := range find(events, false, submessageCreate) {
		o := object(f.sub)
		if _, ok := creates[o]; !ok {
			creates[o], firstCreate[o] = f.sub, f.at
		}
	}
	lastStatus := map[uint16]int{}
	for _, f := range find(events, true, submessageStatus) {
		if f.sub.payload[4] != 0 {
			t.Errorf("status 0x%02x for object %04x", f.sub.payload[4], object(f.sub))
		}
		lastStatus[object(f.sub)] = f.at
	}

	for i, w := range writers {
		ids := []uint16{raw(w.id, kindTopic), raw(w.id, kindPublisher), raw(w.id, kindDataWriter)}
		for _, o := range ids {
			if _, ok := creates[o]; !ok {
				t.Fatalf("%s: no CREATE for %04x", w.name, o)
			}
			if _, ok := lastStatus[o]; !ok {
				t.Fatalf("%s: no STATUS for %04x", w.name, o)
			}
		}
		if p := creates[ids[0]].payload; !bytes.Contains(p, []byte(w.name+"\x00")) || !bytes.Contains(p, []byte(w.typ+"\x00")) {
			t.Errorf("%s: topic CREATE %q", w.name, p)
		}
		// Writer representation: topic ID, QoS present, then flags for
		// best-effort, keep-last and transient-local without a depth.
		p := creates[ids[2]].payload
		n := binary.LittleEndian.Uint32(p[8:12])
		rep := p[12 : 12+n]
		topicID := binary.BigEndian.AppendUint16(nil, ids[0])
		if n != 11 || !bytes.Equal(rep[:2], topicID) || rep[2] != 1 || !bytes.Equal(rep[4:], []byte{0x0a, 0, 0, 0, 0, 0, 0}) {
			t.Errorf("%s: datawriter representation % x", w.name, rep)
		}
		// Each group waits for its own three statuses before the next.
		if i > 0 {
			prev := writers[i-1]
			done := max(lastStatus[raw(prev.id, kindTopic)], lastStatus[raw(prev.id, kindPublisher)], lastStatus[raw(prev.id, kindDataWriter)])
			if firstCreate[ids[0]] < done {
				t.Errorf("%s created before %s was confirmed", w.name, prev.name)
			}
		}
	}

	reads := map[uint16]byte{}
	for _, f := range find(events, false, submessageReadData) {
		reads[object(f.sub)] = f.sub.payload[4] // preferred input stream
	}
	for _, r := range px4Readers {
		if s := reads[raw(r.id, kindDataReader)]; s != streamBestEffort {
			t.Errorf("%s: READ_DATA stream 0x%02x", r.name, s)
		}
	}
	if s := reads[raw(px4InputBase, kindReplier)]; s != streamReliable {
		t.Errorf("replier: READ_DATA stream 0x%02x", s)
	}

	// Several samples share a datagram, including after unaligned ones.
	var packed, unaligned int
	for _, e := range events {
		if e.reply || e.m.streamID != streamBestEffort {
			continue
		}
		var writes int
		for i, s := range e.m.subs {
			if s.id == submessageWriteData {
				writes++
				if len(s.payload)%4 != 0 && i < len(e.m.subs)-1 {
					unaligned++
				}
			}
		}
		if writes > 1 {
			packed++
		}
	}
	// A round exceeds the best-effort buffer, so the client flushes early.
	if packed <= rounds || unaligned == 0 {
		t.Errorf("%d datagrams with several samples in %d rounds, %d unaligned samples followed by another", packed, rounds, unaligned)
	}
}

// setupPX4 performs PX4's startup sequence against the listener.
func setupPX4(t *testing.T, c *scripted, participant string, writers []topic) {
	t.Helper()
	c.ping()
	c.session()
	c.participant(participant)
	for range 3 {
		c.sync()
	}
	for _, w := range writers {
		c.writer(w)
	}
	for _, r := range px4Readers {
		c.reader(r)
	}
	c.expect("replier "+strings.Join(px4Replier, " "), "ok replier replier=ok")
}

func TestPX4Workload(t *testing.T) {
	writers := px4Writers()
	if len(writers) != 51 {
		t.Fatalf("%d writers", len(writers))
	}
	l, tp, port := listenTap(t, nil, nil)
	c := startScripted(t, t.Context(), port, "-w", "2000")
	setupPX4(t, c, "xrce_go/px4_micro_xrce_dds", writers)

	round := 0
	publish := func() []sample {
		round++
		s := px4Round(writers, round)
		c.write(s...)
		return s
	}
	for range 3 {
		expectSamples(t, l, 1, publish()...)
		c.ping()
		c.sync()
	}

	// Stop consuming. The session keeps answering pings and time sync
	// while the queue fills and then drops whole rounds' tails.
	const capacity = 1024
	var backlog []sample
	for range 21 {
		backlog = append(backlog, publish()...)
		c.ping() // also orders the round before the next on the socket
	}
	c.sync()
	st := l.Stats()
	if want := uint64(len(backlog) - capacity); st.DroppedFull != want || st.LastSessionGeneration != 1 {
		t.Fatalf("stats %+v, want %d dropped in generation 1", st, want)
	}
	expectSamples(t, l, 1, backlog[:capacity]...)
	expectSamples(t, l, 1, publish()...)
	c.quit()

	checkPX4Wire(t, tp.events(), writers, round)
	if st := l.Stats(); st.LastSessionGeneration != 1 || st.DroppedFull != uint64(len(backlog)-capacity) {
		t.Fatalf("stats after quit: %+v", st)
	}
}
