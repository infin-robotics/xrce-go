//go:build interop

package tests

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/infin-robotics/xrce-go/xrcelite"
)

// scripted is a client in script mode: the test writes one command per
// line and reads one reply line for each. See tests/client/README.md.
type scripted struct {
	t     *testing.T
	stdin *os.File
	out   *os.File
	lines *bufio.Reader
	wait  func() result
}

// startScripted starts a script-mode client for 127.0.0.1:port. Cancel ctx
// to kill it without deleting its session.
func startScripted(t *testing.T, ctx context.Context, port string, args ...string) *scripted {
	t.Helper()
	inR, inW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	// Registered first, so this runs after the client has been reaped.
	t.Cleanup(func() {
		inW.Close()
		outR.Close()
	})
	args = append(args, "script", "127.0.0.1", port)
	wait := startClientIO(t, ctx, inR, outW, args...)
	inR.Close()
	outW.Close()
	return &scripted{t: t, stdin: inW, out: outR, lines: bufio.NewReader(outR), wait: wait}
}

// do sends a command and returns its reply line.
func (c *scripted) do(command string) string {
	c.t.Helper()
	if _, err := io.WriteString(c.stdin, command+"\n"); err != nil {
		c.t.Fatalf("%.60s: %v", command, err)
	}
	return c.reply(command)
}

func (c *scripted) reply(command string) string {
	c.t.Helper()
	if err := c.out.SetReadDeadline(time.Now().Add(20 * time.Second)); err != nil {
		c.t.Fatal(err)
	}
	line, err := c.lines.ReadString('\n')
	if errors.Is(err, io.EOF) {
		c.t.Fatalf("%.60s: client exited: %+v", command, c.wait())
	}
	if err != nil {
		c.t.Fatalf("%.60s: %v", command, err)
	}
	return strings.TrimSuffix(line, "\n")
}

// expect sends a command and requires the exact reply.
func (c *scripted) expect(command, want string) {
	c.t.Helper()
	if got := c.do(command); got != want {
		c.t.Fatalf("%.60s: reply %q, want %q", command, got, want)
	}
}

func (c *scripted) ping()    { c.t.Helper(); c.expect("ping", "ok ping") }
func (c *scripted) session() { c.t.Helper(); c.expect("session", "ok session") }
func (c *scripted) sync()    { c.t.Helper(); c.expect("sync", "ok sync") }
func (c *scripted) participant(name string) {
	c.t.Helper()
	c.expect("participant "+name, "ok participant participant=ok")
}

func (c *scripted) writer(w topic) {
	c.t.Helper()
	c.expect(fmt.Sprintf("writer %d %s %s", w.id, w.name, w.typ), "ok writer topic=ok publisher=ok datawriter=ok")
}

func (c *scripted) reader(r topic) {
	c.t.Helper()
	c.expect(fmt.Sprintf("reader %d %s %s", r.id, r.name, r.typ), "ok reader topic=ok subscriber=ok datareader=ok")
}

// write publishes the samples best-effort with one command, so the client
// packs as many as fit into each datagram.
func (c *scripted) write(samples ...sample) {
	c.t.Helper()
	var b strings.Builder
	b.WriteString("write")
	for _, s := range samples {
		fmt.Fprintf(&b, " %d:%s", s.topic.id, hex.EncodeToString(s.payload))
	}
	c.expect(b.String(), fmt.Sprintf("ok write %d", len(samples)))
}

// quit deletes the session and requires a clean exit.
func (c *scripted) quit() {
	c.t.Helper()
	c.expect("quit", "ok quit")
	if r := c.wait(); r.code != 0 {
		c.t.Fatalf("client after quit: %+v", r)
	}
}

// topic is a writer or reader group: PX4 gives its topic, publisher or
// subscriber, and endpoint one object ID.
type topic struct {
	id        uint16
	name, typ string
}

type sample struct {
	topic   topic
	payload []byte
}

// expectSamples requires the listener's next samples to be exactly these,
// in order, from one session generation.
func expectSamples(t *testing.T, l *xrcelite.Listener, generation uint64, want ...sample) {
	t.Helper()
	for i, w := range want {
		s := next(t, l)
		if s.Topic != w.topic.name || s.TypeName != w.topic.typ || !bytes.Equal(s.Payload, w.payload) || s.SessionGeneration != generation {
			t.Fatalf("sample %d: got %s %s generation %d % x\nwant %s %s generation %d % x", i,
				s.Topic, s.TypeName, s.SessionGeneration, s.Payload, w.topic.name, w.topic.typ, generation, w.payload)
		}
	}
}

// The first checkpoint: one process pings without a session, then pings,
// synchronises and publishes repeatedly within a single session.
func TestScriptSameSession(t *testing.T) {
	l, port := startListener(t)
	c := startScripted(t, t.Context(), port, "-w", "2000")
	c.ping()
	if st := l.Stats(); st.LastSessionGeneration != 0 {
		t.Fatalf("ping started a session: %+v", st)
	}
	c.session()
	c.participant("xrce_go_script")
	c.sync()
	w := topic{id: 7, name: "rt/fmu/out/script_probe", typ: "px4_msgs::msg::dds_::ScriptProbe_"}
	c.writer(w)
	first := []sample{{w, []byte{1}}, {w, []byte{2, 3, 4, 5, 6}}, {w, bytes.Repeat([]byte{0xa5}, 33)}}
	c.write(first...)
	expectSamples(t, l, 1, first...)

	c.ping()
	c.sync()
	second := []sample{{w, []byte("in the same session")}}
	c.write(second...)
	expectSamples(t, l, 1, second...)
	if st := l.Stats(); st.LastSessionGeneration != 1 {
		t.Fatalf("stats: %+v", st)
	}
	c.quit()
}

// Every complete line gets one reply, including mistakes, and the client
// waits for more until its input ends.
func TestScriptRepliesToEveryLine(t *testing.T) {
	p := newPeer(t)
	c := startScripted(t, t.Context(), p.port(), "-a", "1", "-w", "100")
	for _, x := range []struct{ command, reply string }{
		{"", "err usage: empty command"},
		{"bogus 1", "err usage: unknown command bogus"},
		{"sync", "err sync: no session"},
		{"write 1:00", "err write: no session"},
		{"ping now", "err ping: expected 0-0 arguments"},
		{"ping", "err ping: no reply"},
		{"session", "err session: no-reply"},
	} {
		c.expect(x.command, x.reply)
	}
	c.stdin.Close()
	if r := c.wait(); r.code != 0 || !strings.Contains(r.stderr, "create session: no reply") {
		t.Fatalf("after end of input: %+v", r)
	}
}

func TestScriptInputIsBounded(t *testing.T) {
	p := newPeer(t)
	for _, x := range []struct {
		name, input, stderr string
	}{
		{"long", strings.Repeat("x", 16384), "command longer than 16383 bytes"},
		{"unterminated", "ping", "unterminated command at end of input"},
	} {
		t.Run(x.name, func(t *testing.T) {
			c := startScripted(t, t.Context(), p.port())
			if _, err := io.WriteString(c.stdin, x.input); err != nil {
				t.Fatal(err)
			}
			c.stdin.Close()
			wantFailure(t, c.wait(), 2, x.stderr)
		})
	}
}
