//go:build interop

package tests

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// clientPath is the xrce-test-client binary built once by TestMain.
var clientPath string

func TestMain(m *testing.M) {
	os.Exit(runTests(m))
}

func runTests(m *testing.M) int {
	dir, err := os.MkdirTemp("", "xrce-test-client-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer os.RemoveAll(dir)

	clientPath, err = buildClient(dir)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

// buildClient configures and builds tests/client, which downloads and builds
// the pinned Micro XRCE-DDS Client and Micro-CDR before the test client.
func buildClient(dir string) (string, error) {
	build := filepath.Join(dir, "build")
	steps := [][]string{
		{"cmake", "-S", "client", "-B", build, "-DCMAKE_BUILD_TYPE=Release"},
		{"cmake", "--build", build, "--parallel"},
	}
	for _, args := range steps {
		cmd := exec.Command(args[0], args[1:]...)
		if out, err := cmd.CombinedOutput(); err != nil {
			return "", fmt.Errorf("%s: %w\n%s", strings.Join(args, " "), err, out)
		}
	}
	return filepath.Join(build, "install", "bin", "xrce-test-client"), nil
}

// XRCE submessage identifiers and object kinds from the DDS-XRCE specification.
const (
	submessageCreateClient = 0x00
	submessageCreate       = 0x01
	submessageGetInfo      = 0x02
	submessageDelete       = 0x03
	submessageStatusAgent  = 0x04
	submessageTimestamp    = 0x0e

	kindParticipant = 0x01
	kindTopic       = 0x02
	kindPublisher   = 0x03
	kindDataWriter  = 0x05

	representationXML    = 0x02
	representationBinary = 0x03

	// The client opens its session with session ID 0x81, whose headers
	// carry no client key.
	sessionID      = 0x81
	streamNone     = 0x00
	streamReliable = 0x80
)

type submessage struct {
	id      byte
	payload []byte
}

type message struct {
	sessionID byte
	streamID  byte
	seq       uint16
	subs      []submessage
}

// parseMessage decodes an XRCE message header and its submessages.
func parseMessage(b []byte) (message, error) {
	if len(b) < 4 {
		return message{}, fmt.Errorf("message of %d bytes is shorter than a header", len(b))
	}
	m := message{sessionID: b[0], streamID: b[1], seq: binary.LittleEndian.Uint16(b[2:4])}
	off := 4
	if m.sessionID < 0x80 {
		off = 8
	}
	for off < len(b) {
		if len(b)-off < 4 {
			return message{}, fmt.Errorf("truncated submessage header at offset %d", off)
		}
		id, n := b[off], int(binary.LittleEndian.Uint16(b[off+2:off+4]))
		start := off + 4
		if start+n > len(b) {
			return message{}, fmt.Errorf("submessage 0x%02x at offset %d claims %d bytes, %d remain", id, off, n, len(b)-start)
		}
		m.subs = append(m.subs, submessage{id: id, payload: b[start : start+n]})
		off = (start + n + 3) &^ 3
	}
	return m, nil
}

// peer is a UDP socket standing in for an agent on a dynamically bound
// loopback port.
type peer struct {
	t    *testing.T
	conn *net.UDPConn
}

func newPeer(t *testing.T) *peer {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return &peer{t: t, conn: conn}
}

func (p *peer) port() string {
	return strconv.Itoa(p.conn.LocalAddr().(*net.UDPAddr).Port)
}

// receive returns the next datagram and its sender, failing the test if none
// arrives within five seconds.
func (p *peer) receive() (message, *net.UDPAddr) {
	p.t.Helper()
	buf := make([]byte, 2048)
	if err := p.conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		p.t.Fatal(err)
	}
	n, from, err := p.conn.ReadFromUDP(buf)
	if err != nil {
		p.t.Fatalf("waiting for a datagram from the client: %v", err)
	}
	m, err := parseMessage(buf[:n])
	if err != nil {
		p.t.Fatalf("datagram % x: %v", buf[:n], err)
	}
	return m, from
}

// receiveUntil returns datagrams up to and including the first containing a
// submessage with the given ID.
func (p *peer) receiveUntil(id byte) []message {
	p.t.Helper()
	var got []message
	for {
		m, _ := p.receive()
		got = append(got, m)
		for _, s := range m.subs {
			if s.id == id {
				return got
			}
		}
	}
}

// acceptSession waits for CREATE_CLIENT and answers with a successful
// STATUS_AGENT, which is all the client needs to consider its session open.
func (p *peer) acceptSession() {
	p.t.Helper()
	m, from := p.receive()
	if len(m.subs) != 1 || m.subs[0].id != submessageCreateClient {
		p.t.Fatalf("first message has submessages %v, want one CREATE_CLIENT", m.subs)
	}
	reply := []byte{
		sessionID, streamNone, 0x00, 0x00,
		submessageStatusAgent, 0x01, 0x0b, 0x00,
		0x00, 0x00, // ResultStatus: STATUS_OK
		'X', 'R', 'C', 'E', 0x01, 0x00, 0x01, 0x0f, // AGENT_Representation
		0x00, // no optional properties
	}
	if _, err := p.conn.WriteToUDP(reply, from); err != nil {
		p.t.Fatal(err)
	}
}

type result struct {
	code    int
	stdout  string
	stderr  string
	elapsed time.Duration
}

// startClient starts the client. wait reaps it and reports the result; a
// client the test did not wait for is killed and reaped at cleanup.
func startClient(t *testing.T, args ...string) func() result {
	t.Helper()
	return startClientContext(t, t.Context(), args...)
}

// Cancel parent to kill the client without sending a session DELETE.
func startClientContext(t *testing.T, parent context.Context, args ...string) (wait func() result) {
	t.Helper()
	return startClientIO(t, parent, nil, nil, args...)
}

// startClientIO is startClientContext with the client's stdin and, unless
// nil, its stdout, which result then omits.
func startClientIO(t *testing.T, parent context.Context, stdin, out *os.File, args ...string) (wait func() result) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, clientPath, args...)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if stdin != nil {
		cmd.Stdin = stdin
	}
	if out != nil {
		cmd.Stdout = out
	}
	start := time.Now()
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	wait = sync.OnceValue(func() result {
		err := cmd.Wait()
		r := result{code: cmd.ProcessState.ExitCode(), stdout: stdout.String(), stderr: stderr.String(), elapsed: time.Since(start)}
		if r.code < 0 {
			r.stderr += "\n" + err.Error()
		}
		return r
	})
	t.Cleanup(func() {
		cancel()
		wait()
	})
	return wait
}

func wantFailure(t *testing.T, r result, code int, stderr string) {
	t.Helper()
	if r.code != code || !strings.Contains(r.stderr, stderr) {
		t.Fatalf("exit %d, stderr %q; want exit %d and stderr containing %q\nstdout:\n%s", r.code, r.stderr, code, stderr, r.stdout)
	}
}

func TestPingRetriesGetInfoThenFails(t *testing.T) {
	p := newPeer(t)
	wait := startClient(t, "-a", "2", "-w", "200", "ping", "127.0.0.1", p.port())

	for attempt := 1; attempt <= 2; attempt++ {
		m, _ := p.receive()
		if m.sessionID != 0x80 || len(m.subs) != 1 || m.subs[0].id != submessageGetInfo {
			t.Fatalf("attempt %d: session 0x%02x submessages %v, want one session-less GET_INFO", attempt, m.sessionID, m.subs)
		}
	}
	r := wait()
	wantFailure(t, r, 1, "ping: no reply from agent at 127.0.0.1:"+p.port()+" after 2 attempts")
	if r.elapsed > 5*time.Second {
		t.Errorf("client took %v to give up after two 200 ms attempts", r.elapsed)
	}
}

func TestClientKeyIsStableAcrossRestarts(t *testing.T) {
	p := newPeer(t)
	for run := 1; run <= 2; run++ {
		wait := startClient(t, "-k", "0xA1B2C3D4", "-a", "1", "publish", "127.0.0.1", p.port())
		m, _ := p.receive()
		if m.sessionID != 0x80 || len(m.subs) != 1 || m.subs[0].id != submessageCreateClient {
			t.Fatalf("run %d: session 0x%02x submessages %v, want one CREATE_CLIENT", run, m.sessionID, m.subs)
		}
		// CLIENT_Representation: cookie, version, vendor, key, session ID.
		got := m.subs[0].payload
		want := []byte{'X', 'R', 'C', 'E', 0x01, 0x00, 0x01, 0x0f, 0xa1, 0xb2, 0xc3, 0xd4, sessionID}
		if !bytes.HasPrefix(got, want) {
			t.Fatalf("run %d: CREATE_CLIENT payload % x, want prefix % x", run, got, want)
		}
		wantFailure(t, wait(), 1, "create session: no reply from agent at 127.0.0.1:"+p.port()+" after 1 attempt")
	}
}

func TestPublishCreatesEntitiesThenDeletesSessionWhenUnconfirmed(t *testing.T) {
	p := newPeer(t)
	wait := startClient(t, "-k", "0x01020304", "-t", "rt/fmu/out/test_topic", "-a", "1", "-w", "300",
		"publish", "127.0.0.1", p.port())
	p.acceptSession()

	creates := map[byte][]byte{}
	for _, m := range p.receiveUntil(submessageDelete) {
		for _, s := range m.subs {
			if s.id != submessageCreate {
				continue
			}
			if m.sessionID != sessionID || m.streamID != streamReliable {
				t.Fatalf("CREATE on session 0x%02x stream 0x%02x, want session 0x%02x reliable stream 0x%02x", m.sessionID, m.streamID, sessionID, streamReliable)
			}
			// BaseObjectRequest (request ID, object ID), then the object kind
			// and its representation format.
			if len(s.payload) < 6 {
				t.Fatalf("CREATE payload % x too short", s.payload)
			}
			creates[s.payload[4]] = s.payload
		}
	}

	for _, c := range []struct {
		kind     byte
		format   byte
		contains []string
	}{
		{kindParticipant, representationXML, []string{"<name>xrce_test_client</name>"}},
		{kindTopic, representationBinary, []string{"rt/fmu/out/test_topic\x00", "xrce_go::msg::dds_::Sample_\x00"}},
		{kindPublisher, representationBinary, nil},
		{kindDataWriter, representationBinary, nil},
	} {
		payload, ok := creates[c.kind]
		if !ok {
			t.Errorf("no CREATE for object kind 0x%02x", c.kind)
			continue
		}
		if payload[5] != c.format {
			t.Errorf("object kind 0x%02x has representation 0x%02x, want 0x%02x", c.kind, payload[5], c.format)
		}
		for _, s := range c.contains {
			if !bytes.Contains(payload, []byte(s)) {
				t.Errorf("object kind 0x%02x payload %q lacks %q", c.kind, payload, s)
			}
		}
	}

	r := wait()
	wantFailure(t, r, 1, "create entities: participant=no-reply topic=no-reply publisher=no-reply datawriter=no-reply")
	if !strings.Contains(r.stdout, "session created key=0x01020304") {
		t.Errorf("stdout %q does not report the created session", r.stdout)
	}
}

func TestSyncSendsTimestampThenFails(t *testing.T) {
	p := newPeer(t)
	wait := startClient(t, "-a", "1", "-w", "300", "sync", "127.0.0.1", p.port())
	p.acceptSession()

	m, _ := p.receive()
	if m.sessionID != sessionID || len(m.subs) != 1 || m.subs[0].id != submessageTimestamp {
		t.Fatalf("session 0x%02x submessages %v, want one TIMESTAMP", m.sessionID, m.subs)
	}
	wantFailure(t, wait(), 1, "time sync: no reply from agent within 300 ms")
}

// discoveryReply is a session-less INFO carrying the agent configuration
// and one IPv4 locator, in the client's little-endian layout.
func discoveryReply(ip net.IP, port uint16) []byte {
	b := []byte{
		0x80, streamNone, 0x00, 0x00,
		0x06, 0x01, 36, 0x00, // INFO, little endian
		0x00, 0x09, 0xff, 0xfd, // discovery request ID, agent object ID
		0x00, 0x00, // STATUS_OK
		0x01, 0x0d, 'X', 'R', 'C', 'E', 0x01, 0x00, 0x0f, 0x0f, 0x00, // agent configuration
		0x01, 0x0d, 0x00, 0x01, 0x00, 0x00, 0x00, // agent activity, availability 1
		0x01, 0x00, 0x00, 0x00, // one locator
		0x01, // medium format
	}
	b = append(b, ip.To4()...)
	b = append(b, 0x00)
	return binary.LittleEndian.AppendUint16(b, port)
}

// discover sends to the given endpoint and accepts only a reply naming it.
// The agent behind a real endpoint is tested elsewhere.
func TestDiscoverRequiresExactLocator(t *testing.T) {
	p := newPeer(t)
	port, _ := strconv.Atoi(p.port())
	for _, x := range []struct {
		name   string
		reply  []byte
		code   int
		stderr string
	}{
		{"exact", discoveryReply(net.IPv4(127, 0, 0, 1), uint16(port)), 0, ""},
		{"other port", discoveryReply(net.IPv4(127, 0, 0, 1), uint16(port+1)), 1,
			fmt.Sprintf("discover: agent at 127.0.0.1:%d reported 127.0.0.1:%d, not its own address", port, port+1)},
		{"other address", discoveryReply(net.IPv4(127, 0, 0, 2), uint16(port)), 1, "reported 127.0.0.2:"},
		{"no reply", nil, 1, "discover: no reply from agent at 127.0.0.1:" + p.port() + " after 1 attempt of 300 ms"},
	} {
		t.Run(x.name, func(t *testing.T) {
			wait := startClient(t, "-a", "1", "-w", "300", "discover", "127.0.0.1", p.port())
			m, from := p.receive()
			if m.sessionID != 0x80 || len(m.subs) != 1 || m.subs[0].id != submessageGetInfo || !bytes.Equal(m.subs[0].payload, []byte{0x00, 0x09, 0xff, 0xfd, 0x03, 0x00, 0x00, 0x00}) {
				t.Fatalf("session 0x%02x submessages %v, want one discovery GET_INFO", m.sessionID, m.subs)
			}
			if x.reply != nil {
				if _, err := p.conn.WriteToUDP(x.reply, from); err != nil {
					t.Fatal(err)
				}
			}
			r := wait()
			if x.code == 0 {
				if r.code != 0 || r.stdout != "agent found 127.0.0.1:"+p.port()+"\n" {
					t.Fatalf("%+v", r)
				}
				return
			}
			wantFailure(t, r, x.code, x.stderr)
		})
	}
}

func TestInvalidArgumentsAreUsageErrors(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"ping", "127.0.0.1"},
		{"listen", "127.0.0.1", "7400"},
		{"ping", "localhost", "7400"},
		{"ping", "127.0.0.1", "0"},
		{"ping", "127.0.0.1", "65536"},
		{"-k", "0", "ping", "127.0.0.1", "7400"},
		{"-k", "0x100000000", "ping", "127.0.0.1", "7400"},
		{"-n", "-1", "publish", "127.0.0.1", "7400"},
		{"-n", "0", "publish", "127.0.0.1", "7400"},
		{"-a", "0", "ping", "127.0.0.1", "7400"},
		{"-t", "", "publish", "127.0.0.1", "7400"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			wantFailure(t, startClient(t, args...)(), 2, "usage:")
		})
	}
}
