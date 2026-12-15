package xrcelite

import (
	"fmt"
	"net"
	"net/netip"
	"time"

	"github.com/infin-robotics/xrce-go"
)

// DiscoveryGroup is the multicast group and port that DDS-XRCE 1.0 §11.2.4
// sets as the default for agent discovery. No group is joined unless
// [Listener.JoinDiscovery] is called.
const DiscoveryGroup = "239.255.0.2:7400"

// JoinDiscovery answers agent discovery that clients send to a multicast
// group and port, such as [DiscoveryGroup], until the listener stops. It
// joins the group on ifi, or on the system's default multicast interface if
// ifi is nil.
//
// Replies come from a separate socket that, as with [net.ListenMulticastUDP],
// is bound to the group's port on all addresses, so unicast discovery sent
// to that port is answered too. It answers nothing but discovery, follows
// the same peer rules as the listener's socket and replies only when it has
// an address to advertise. Sessions use the advertised listener address.
// Each call adds a socket; joining a group twice answers twice.
func (l *Listener) JoinDiscovery(ifi *net.Interface, group string) error {
	g, err := netip.ParseAddrPort(group)
	if err != nil {
		return fmt.Errorf("xrcelite: discovery group: %w", err)
	}
	if !g.Addr().IsMulticast() || g.Addr().Is4In6() || g.Port() == 0 {
		return fmt.Errorf("xrcelite: discovery group %s is not a multicast address and port", group)
	}
	if err := l.stopErr(); err != nil {
		return err
	}
	network := "udp4"
	if g.Addr().Is6() {
		network = "udp6"
	}
	conn, err := net.ListenMulticastUDP(network, ifi, net.UDPAddrFromAddrPort(g))
	if err != nil {
		return fmt.Errorf("xrcelite: join discovery group: %w", err)
	}
	l.mu.Lock()
	if err := l.err; err != nil {
		l.mu.Unlock()
		conn.Close()
		return err
	}
	l.groups = append(l.groups, conn)
	l.discovery.Add(1)
	l.mu.Unlock()
	go func() {
		defer l.discovery.Done()
		l.serveGroup(conn)
	}()
	return nil
}

// serveGroup answers discovery on a group socket until it is closed. Send
// failures affect only the requester, so they are only reported.
func (l *Listener) serveGroup(conn *net.UDPConn) {
	local := unmap(conn.LocalAddr().(*net.UDPAddr).AddrPort())
	buf := make([]byte, 1<<16)
	for {
		n, from, err := conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			if l.stopErr() == nil {
				l.discoveryFailed(local, netip.AddrPort{}, err)
			}
			return
		}
		p := buf[:n]
		if _, ok := xrce.Discover(p, nil); !ok {
			continue
		}
		peer := from.Addr().Unmap()
		if pinned := l.pinned(); pinned.IsValid() && peer != pinned {
			continue
		}
		locators := l.locators(peer)
		if len(locators) == 0 {
			l.discoveryFailed(local, unmap(from), nil)
			continue
		}
		reply, _ := xrce.Discover(p, locators)
		if _, err := conn.WriteToUDPAddrPort(reply, from); err != nil {
			l.discoveryFailed(local, unmap(from), err)
		}
	}
}

// discoveryFailed reports a failure on a discovery socket.
func (l *Listener) discoveryFailed(local, peer netip.AddrPort, err error) {
	if l.diag == nil {
		return
	}
	l.mu.Lock()
	generation := l.stats.LastSessionGeneration
	l.mu.Unlock()
	l.emit(Diagnostic{Time: time.Now(), LocalAddr: local, Peer: peer, SessionGeneration: generation, Event: DiscoveryFailed{Err: err}})
}

// locators returns where a client at peer can create a session: the
// listener's address, or, if it is bound to all addresses, the local
// address the system routes to peer from. A loopback address is offered
// only to a loopback peer. The route lookup sends nothing.
func (l *Listener) locators(peer netip.Addr) []netip.AddrPort {
	local := l.conn.LocalAddr().(*net.UDPAddr).AddrPort()
	a := local.Addr().Unmap()
	if !a.IsUnspecified() {
		if a.IsLoopback() && !peer.IsLoopback() {
			return nil
		}
		return []netip.AddrPort{netip.AddrPortFrom(a, local.Port())}
	}
	c, err := net.DialUDP("udp", nil, net.UDPAddrFromAddrPort(netip.AddrPortFrom(peer, local.Port())))
	if err != nil {
		return nil
	}
	src := c.LocalAddr().(*net.UDPAddr).AddrPort().Addr().Unmap()
	c.Close()
	// A socket bound to 0.0.0.0 cannot receive IPv6; one bound to :: is
	// taken to be dual-stack, as net.ListenPacket makes it.
	if a.Is4() && !src.Is4() || src.IsUnspecified() {
		return nil
	}
	return []netip.AddrPort{netip.AddrPortFrom(src, local.Port())}
}

func (l *Listener) pin(peer netip.Addr) {
	l.mu.Lock()
	l.peer = peer
	l.mu.Unlock()
}

func (l *Listener) pinned() netip.Addr {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.peer
}

func (l *Listener) stopErr() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

// leaveGroups closes the group sockets once l.err is set, so that no more
// can be added.
func (l *Listener) leaveGroups() {
	l.mu.Lock()
	groups := l.groups
	l.groups = nil
	l.mu.Unlock()
	for _, c := range groups {
		c.Close()
	}
}
