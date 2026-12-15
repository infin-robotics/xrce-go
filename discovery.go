package xrce

import "net/netip"

// maxLocators is the longest address_seq a Micro XRCE-DDS client reads
// (UXR_TRANSPORT_LOCATOR_SEQUENCE_MAX); four IPv6 locators keep the INFO
// within its 200-octet discovery buffer.
const maxLocators = 4

// Discover answers agent discovery, DDS-XRCE 1.0 §11.2.4: a GET_INFO for the
// agent object outside a session, sent by a client to a configured unicast
// address or to a multicast group. It reports ok false for any other packet,
// including an in-session GET_INFO, which belongs to the client's [Session].
//
// The INFO reply advertises the locators where the agent accepts
// CREATE_CLIENT, in order, as UDPv4 (ADDRESS_FORMAT_MEDIUM) or UDPv6
// (ADDRESS_FORMAT_LARGE) locators (§11.2.1). Locators without an address or
// port, unspecified (wildcard) and multicast addresses are left out, as is
// any zone, and at most four are sent. Choosing addresses the client can
// reach is up to the driver; a Session answers discovery with no locators.
func Discover(packet []byte, locators []netip.AddrPort) (reply []byte, ok bool) {
	h, body, err := parseHeader(packet)
	if err != nil || h.stream != 0 || h.id&0x7f != 0 {
		return nil, false
	}
	m, rest, err := split(body)
	if err != nil || len(rest) != 0 || m.kind != getInfo {
		return nil, false
	}
	data, ok := agentInfo(m, false, locators)
	if !ok {
		return nil, false
	}
	return h.packet(info, data), true
}

// agentInfo returns the INFO_Payload for a GET_INFO_Payload naming the agent
// (Root::get_info, §7.8.2.2), or false if the request is not one. active sets
// implementation_status, which Micro XRCE-DDS reads as an in-session pong.
func agentInfo(m submessage, active bool, locators []netip.AddrPort) ([]byte, bool) {
	p := m.data
	if len(p) != 8 || big.Uint16(p[2:]) != 0xfffd {
		return nil, false
	}
	mask := m.order().Uint32(p[4:]) // INFO_CONFIGURATION | INFO_ACTIVITY
	if mask&^3 != 0 {
		return nil, false
	}
	b := append(make([]byte, 0, 32+24*maxLocators), p[:4]...)
	b = append(b, byte(OK), 0)
	if active {
		b[5] = 1
	}
	// Annex A lists activity before config; Micro XRCE-DDS Client 2.4
	// reads config first, and its discovery reads the version from it.
	if mask&1 != 0 {
		// AGENT_Representation as in STATUS_AGENT, without properties.
		b = append(b, 1, 0x0d, 'X', 'R', 'C', 'E', 1, 0, 0, 0, 0)
	} else {
		b = append(b, 0)
	}
	if mask&2 == 0 {
		return append(b, 0), true
	}
	// AGENT_ActivityInfo: availability 1, then the TransportLocatorSeq.
	b = append(b, 1, 0x0d)
	b = little.AppendUint16(pad(b, 2), 1)
	b = pad(b, 4)
	count := len(b)
	b = append(b, 0, 0, 0, 0)
	n := uint32(0)
	for _, l := range locators {
		a := l.Addr().Unmap().WithZone("")
		if n == maxLocators || !a.IsValid() || a.IsUnspecified() || a.IsMulticast() || l.Port() == 0 {
			continue
		}
		if a.Is4() {
			b = append(b, 1) // ADDRESS_FORMAT_MEDIUM
			b = append(b, a.AsSlice()...)
			b = little.AppendUint16(pad(b, 2), l.Port())
		} else {
			b = append(b, 2) // ADDRESS_FORMAT_LARGE
			b = append(b, a.AsSlice()...)
			b = little.AppendUint32(pad(b, 4), uint32(l.Port()))
		}
		n++
	}
	little.PutUint32(b[count:], n)
	return b, true
}

// pad aligns XCDR data relative to the payload, which starts at a multiple
// of four in every message header.
func pad(b []byte, n int) []byte {
	for len(b)%n != 0 {
		b = append(b, 0)
	}
	return b
}
