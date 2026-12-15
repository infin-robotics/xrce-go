package xrce

import (
	"bytes"
	"net/netip"
	"testing"
)

// Fixtures are derived by hand from DDS-XRCE 1.0 Annex A and the field order
// that Micro XRCE-DDS Client 2.4 reads INFO in (config before activity).
const (
	// uxr_discovery_agents: GET_INFO(OBJECTID_AGENT, CONFIGURATION|ACTIVITY), request 0x0009.
	discover = "80000000" + "02010800" + "0009fffd03000000"
	// INFO header fields up to the optional members: request, object, STATUS_OK, implementation status 0.
	infoBase = "0009fffd" + "0000"
	// optional config: OBJK_AGENT, AGENT_Representation{XRCE, 1.0, vendor 0, no properties}.
	agentConfig = "01" + "0d" + "58524345" + "0100" + "0000" + "00"
	// optional activity: OBJK_AGENT, pad, availability 1, pad to the sequence length.
	agentActivity = "01" + "0d" + "00" + "0100" + "0000"
	// TransportLocatorMedium 127.0.0.1:8888 at payload offset 28: format, address, pad, port.
	medium8888 = "01" + "7f000001" + "00" + "b822"
)

func TestDiscoverEncodesLocators(t *testing.T) {
	v4 := netip.MustParseAddrPort("127.0.0.1:8888")
	v6 := netip.MustParseAddrPort("[::1]:7400")
	for _, c := range []struct {
		name     string
		request  string
		locators []netip.AddrPort
		want     string
	}{
		{"ipv4", discover, []netip.AddrPort{v4},
			"80000000" + "06012400" + infoBase + agentConfig + agentActivity + "01000000" + medium8888},
		// TransportLocatorLarge at offset 28: format, 16 octets, pad to 48, 32-bit port.
		{"ipv6", discover, []netip.AddrPort{v6},
			"80000000" + "06013400" + infoBase + agentConfig + agentActivity + "01000000" +
				"02" + "00000000000000000000000000000001" + "000000" + "e81c0000"},
		// The large locator follows the medium one at offset 36; alignment is relative to the payload.
		{"both", discover, []netip.AddrPort{v4, v6},
			"80000000" + "06013c00" + infoBase + agentConfig + agentActivity + "02000000" + medium8888 +
				"02" + "00000000000000000000000000000001" + "000000" + "e81c0000"},
		// Mapped addresses are IPv4; zones cannot be encoded; wildcards, multicast and port 0 are never advertised.
		{"filtered", discover, []netip.AddrPort{
			netip.MustParseAddrPort("0.0.0.0:8888"),
			netip.MustParseAddrPort("[::]:8888"),
			netip.MustParseAddrPort("127.0.0.1:0"),
			netip.MustParseAddrPort("239.255.0.2:7400"),
			{},
			netip.MustParseAddrPort("[::ffff:127.0.0.1]:8888"),
			netip.MustParseAddrPort("[fe80::1%lo]:7400"),
		}, "80000000" + "06013c00" + infoBase + agentConfig + agentActivity + "02000000" + medium8888 +
			"02" + "fe800000000000000000000000000001" + "000000" + "e81c0000"},
		// The uxr_ping_agent request asks for activity only and needs no locators.
		{"ping", ping, nil, "8000000006011000000afffd000000010d00010000000000"},
		{"ping with locator", ping, []netip.AddrPort{v4},
			"8000000006011800000afffd000000010d000100" + "01000000" + medium8888},
		// A big endian request with a client key header (CLIENTKEY_INVALID) and configuration only.
		{"keyed config", "00000700" + "00000000" + "02000800" + "0102fffd00000001", []netip.AddrPort{v4},
			"00000700" + "00000000" + "06011200" + "0102fffd0000" + agentConfig + "00"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, ok := Discover(wire(c.request), c.locators)
			if !ok || !bytes.Equal(got, wire(c.want)) {
				t.Fatalf("got %x %v\nwant %s", got, ok, c.want)
			}
		})
	}
}

func TestDiscoverSendsAtMostFourLocators(t *testing.T) {
	var many []netip.AddrPort
	for i := range 6 {
		many = append(many, netip.AddrPortFrom(netip.IPv6Loopback(), uint16(7400+i)))
	}
	got, ok := Discover(wire(discover), many)
	// Four large locators fit the 200-octet discovery buffer of Micro XRCE-DDS.
	if !ok || len(got) != 8+28+4*24 || got[8+24] != 4 || len(got) > 200 {
		t.Fatalf("%x %v", got, ok)
	}
}

func TestDiscoverLeavesOtherPacketsToSession(t *testing.T) {
	v4 := []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:8888")}
	for _, p := range []string{
		"8100000002010800000afffd02000000", // in-session ping
		"0100000012345678" + "02010800000afffd02000000",
		hello,
		logout,
		"8000000002010800000afffe02000000",   // not the agent object
		"8000000002010800000afffd04000000",   // unknown InfoMask bit
		"8000000002010900000afffd0200000000", // trailing octet
		"8000000002010700000afffd020000",
		"8001000002010800000afffd02000000", // not the control stream
		"8000000002010800000afffd02000000" + "02010800000afffd02000000",
		"800000",
	} {
		if got, ok := Discover(wire(p), v4); ok || got != nil {
			t.Errorf("%s: answered %x", p, got)
		}
	}
}

func FuzzDiscover(f *testing.F) {
	for _, seed := range []string{discover, ping, hello, "00000700" + "00000000" + "02000800" + "0102fffd00000001"} {
		f.Add(wire(seed))
	}
	locators := []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:8888"), netip.MustParseAddrPort("[::1]:7400")}
	f.Fuzz(func(t *testing.T, packet []byte) {
		before := bytes.Clone(packet)
		got, ok := Discover(packet, locators)
		if !bytes.Equal(packet, before) {
			t.Fatal("input mutated")
		}
		// A fresh Session answers the same requests, without the locators.
		var s Session
		out, err := s.Receive(now, packet)
		bare, _ := Discover(packet, nil)
		switch {
		case ok != (got != nil) || ok && len(got) > 200:
			t.Fatalf("%x: %x", packet, got)
		case ok && (err != nil || len(out.Packets) != 1 || !bytes.Equal(out.Packets[0], bare)):
			t.Fatalf("%x: session %x %v, want %x", packet, out.Packets, err, bare)
		}
	})
}

func TestSessionAnswersInfoMask(t *testing.T) {
	var s Session
	// Without locators the session still answers discovery, with an empty address_seq.
	wantPacket(t, receive(t, &s, discover),
		"80000000"+"06011c00"+infoBase+agentConfig+agentActivity+"00000000")
	s = *openSession(t)
	// In session, implementation_status 1 reports an active session, as for the ping.
	wantPacket(t, receive(t, &s, "8100000002010800000afffd03000000"),
		"81000000"+"06011c00"+"000afffd0001"+agentConfig+agentActivity+"00000000")
	if _, err := s.Receive(now, wire("8100000002010800000afffd08000000")); err != ErrMalformed {
		t.Fatalf("unknown mask bit: %v", err)
	}
}
