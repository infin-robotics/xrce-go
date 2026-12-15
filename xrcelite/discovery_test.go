package xrcelite

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"
)

// Requests as Micro XRCE-DDS Client 2.4 writes them, and the agent replies,
// derived by hand from DDS-XRCE 1.0 Annex A.
const (
	discoverRequest = "80000000" + "02010800" + "0009fffd03000000" // uxr_discovery_agents
	pingRequest     = "80000000" + "02010800" + "000afffd02000000" // uxr_ping_agent
	helloRequest    = "8000000000011000585243450100010f123456788100fc01"
	helloReply      = "8100000004010b000000585243450100000000"
	sessionPing     = "8100000002010800000afffd02000000"
	sessionPong     = "8100000006011000000afffd000100010d00010000000000"
	// INFO up to the locator sequence: STATUS_OK, AGENT_Representation, availability 1.
	discoverInfo = "0009fffd0000" + "010d585243450100000000" + "010d00" + "0100" + "0000"
)

func hexBytes(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}

// infoV4 is the expected discovery reply advertising one IPv4 locator.
func infoV4(ap netip.AddrPort) []byte {
	b := hexBytes("80000000" + "06012400" + discoverInfo + "01000000" + "01")
	b = append(b, ap.Addr().AsSlice()...)
	b = append(b, 0)
	return binary.LittleEndian.AppendUint16(b, ap.Port())
}

func udpAt(t *testing.T, network, addr string) *net.UDPConn {
	t.Helper()
	c, err := net.ListenPacket(network, addr)
	if err != nil {
		t.Skipf("no local %s socket at %s: %v", network, addr, err)
	}
	t.Cleanup(func() { c.Close() })
	return c.(*net.UDPConn)
}

func addrPort(a net.Addr) netip.AddrPort { return a.(*net.UDPAddr).AddrPort() }

// exchange sends request and returns the next reply, or nil after wait.
func exchange(t *testing.T, c *net.UDPConn, to netip.AddrPort, request string, wait time.Duration) []byte {
	t.Helper()
	if _, err := c.WriteToUDPAddrPort(hexBytes(request), to); err != nil {
		t.Fatal(err)
	}
	c.SetReadDeadline(time.Now().Add(wait))
	buf := make([]byte, 512)
	n, _, err := c.ReadFromUDPAddrPort(buf)
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return buf[:n]
}

const (
	answered = 2 * time.Second
	ignored  = 200 * time.Millisecond
)

func wantReply(t *testing.T, got, want []byte) {
	t.Helper()
	if !bytes.Equal(got, want) {
		t.Fatalf("reply %x\nwant  %x", got, want)
	}
}

func TestUnicastDiscoveryAdvertisesListener(t *testing.T) {
	l := listen(t)
	agent := addrPort(l.LocalAddr())
	c := udpAt(t, "udp4", "127.0.0.1:0")
	wantReply(t, exchange(t, c, agent, discoverRequest, answered), infoV4(agent))
	// A sessionless ping gets the same activity, now with the locator.
	want := append(hexBytes("80000000"+"06011800"+"000afffd000000010d000100"+"01000000"+"01"), 127, 0, 0, 1, 0)
	wantReply(t, exchange(t, c, agent, pingRequest, answered), binary.LittleEndian.AppendUint16(want, agent.Port()))
}

func TestUnicastDiscoveryIPv6(t *testing.T) {
	l, err := Listen("[::1]:0")
	if err != nil {
		t.Skipf("no IPv6 loopback: %v", err)
	}
	defer l.Close()
	agent := addrPort(l.LocalAddr())
	c := udpAt(t, "udp6", "[::1]:0")
	want := hexBytes("80000000" + "06013400" + discoverInfo + "01000000" + "02" + "00000000000000000000000000000001" + "000000")
	want = binary.LittleEndian.AppendUint32(want, uint32(agent.Port()))
	wantReply(t, exchange(t, c, agent, discoverRequest, answered), want)
}

// wildcardConn reports a wildcard local address for a loopback socket, as a
// listener bound to all addresses would, without accepting outside traffic.
type wildcardConn struct {
	*net.UDPConn
	local net.Addr
}

func (c wildcardConn) LocalAddr() net.Addr { return c.local }

func TestWildcardDiscoveryAdvertisesRouteToClient(t *testing.T) {
	for _, wildcard := range []string{"0.0.0.0", "::"} {
		t.Run(wildcard, func(t *testing.T) {
			conn := udpAt(t, "udp4", "127.0.0.1:0")
			port := addrPort(conn.LocalAddr()).Port()
			local := net.UDPAddrFromAddrPort(netip.AddrPortFrom(netip.MustParseAddr(wildcard), port))
			l, err := ListenOn(wildcardConn{conn, local})
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			c := udpAt(t, "udp4", "127.0.0.1:0")
			agent := addrPort(conn.LocalAddr())
			// The client reaches the agent at the address it routes from, never 0.0.0.0 or ::.
			wantReply(t, exchange(t, c, agent, discoverRequest, answered), infoV4(agent))
		})
	}
}

func TestDiscoveryKeepsSingleClientAffinity(t *testing.T) {
	l := listen(t)
	agent := addrPort(l.LocalAddr())
	other := udpAt(t, "udp4", "127.0.0.2:0")
	client := udpAt(t, "udp4", "127.0.0.1:0")
	restarted := udpAt(t, "udp4", "127.0.0.1:0")

	// Before a client is admitted, any host may discover the agent.
	wantReply(t, exchange(t, other, agent, discoverRequest, answered), infoV4(agent))
	wantReply(t, exchange(t, client, agent, helloRequest, answered), hexBytes(helloReply))
	wantReply(t, exchange(t, client, agent, sessionPing, answered), hexBytes(sessionPong))
	wantReply(t, exchange(t, client, agent, discoverRequest, answered), infoV4(agent))
	wantReply(t, exchange(t, restarted, agent, discoverRequest, answered), infoV4(agent))
	if got := exchange(t, other, agent, discoverRequest, ignored); got != nil {
		t.Fatalf("answered another host after pinning: %x", got)
	}
	if st := l.Stats(); st.LastSessionGeneration != 1 {
		t.Fatalf("discovery changed the session: %+v", st)
	}
}

func TestJoinDiscoveryRejectsGroups(t *testing.T) {
	l := listen(t)
	for _, group := range []string{"127.0.0.1:7400", "239.255.0.2:0", "[::ffff:239.255.0.2]:7400", "239.255.0.2", "nonsense"} {
		if err := l.JoinDiscovery(nil, group); err == nil {
			t.Errorf("joined %q", group)
		}
	}
	l.Close()
	if err := l.JoinDiscovery(nil, DiscoveryGroup); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("after Close: %v", err)
	}
	if DiscoveryGroup != "239.255.0.2:7400" {
		t.Fatal(DiscoveryGroup)
	}
}

func loopback(t *testing.T) *net.Interface {
	t.Helper()
	ifs, err := net.Interfaces()
	if err != nil {
		t.Skip(err)
	}
	for _, ifi := range ifs {
		if ifi.Flags&net.FlagLoopback != 0 && ifi.Flags&net.FlagUp != 0 {
			return &ifi
		}
	}
	t.Skip("no loopback interface")
	return nil
}

// freePort returns a UDP port that is unused on 127.0.0.1 right now.
func freePort(t *testing.T) uint16 {
	t.Helper()
	c, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	return addrPort(c.LocalAddr()).Port()
}

// multicastOnLoopback skips the test unless a datagram sent from 127.0.0.1
// to group reaches a member that joined it on lo. The source address keeps
// the datagram on lo.
func multicastOnLoopback(t *testing.T, lo *net.Interface, group netip.AddrPort) {
	t.Helper()
	m, err := net.ListenMulticastUDP("udp4", lo, net.UDPAddrFromAddrPort(group))
	if err != nil {
		t.Skipf("cannot join %v on %s: %v", group, lo.Name, err)
	}
	defer m.Close()
	c := udpAt(t, "udp4", "127.0.0.1:0")
	if _, err := c.WriteToUDPAddrPort([]byte{0}, group); err != nil {
		t.Skipf("cannot send to %v from loopback: %v", group, err)
	}
	m.SetReadDeadline(time.Now().Add(answered))
	if _, _, err := m.ReadFrom(make([]byte, 8)); err != nil {
		t.Skipf("no multicast delivery on %s: %v", lo.Name, err)
	}
}

func TestMulticastDiscoveryOnLoopback(t *testing.T) {
	lo := loopback(t)
	group := netip.AddrPortFrom(netip.MustParseAddr("239.255.0.2"), freePort(t))
	multicastOnLoopback(t, lo, group)

	l, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	agent := addrPort(l.LocalAddr())
	client := udpAt(t, "udp4", "127.0.0.1:0")
	other := udpAt(t, "udp4", "127.0.0.2:0")

	// Listening alone does not join the group.
	if got := exchange(t, client, group, discoverRequest, ignored); got != nil {
		t.Fatalf("answered before joining: %x", got)
	}
	if err := l.JoinDiscovery(lo, group.String()); err != nil {
		t.Fatal(err)
	}
	wantReply(t, exchange(t, client, group, discoverRequest, answered), infoV4(agent))
	wantReply(t, exchange(t, other, group, discoverRequest, answered), infoV4(agent))
	// The group answers discovery only; sessions use the advertised locator.
	if got := exchange(t, client, group, helloRequest, ignored); got != nil {
		t.Fatalf("group answered a handshake: %x", got)
	}
	if st := l.Stats(); st.LastSessionGeneration != 0 {
		t.Fatalf("group started a session: %+v", st)
	}

	wantReply(t, exchange(t, client, agent, helloRequest, answered), hexBytes(helloReply))
	wantReply(t, exchange(t, client, group, discoverRequest, answered), infoV4(agent))
	if got := exchange(t, other, group, discoverRequest, ignored); got != nil {
		t.Fatalf("answered another host after pinning: %x", got)
	}
	wantReply(t, exchange(t, client, agent, sessionPing, answered), hexBytes(sessionPong))

	// Close releases the group port. While the discovery socket holds it,
	// a socket without SO_REUSEADDR cannot bind it.
	port := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), group.Port()).String()
	if c, err := net.ListenPacket("udp4", port); err == nil {
		c.Close()
		t.Fatal("discovery socket is not bound to the group port")
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := net.ListenPacket("udp4", port)
	if err != nil {
		t.Fatalf("group port still bound after Close: %v", err)
	}
	c.Close()
}
