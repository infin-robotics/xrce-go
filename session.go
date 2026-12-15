package xrce

import (
	"bytes"
	"time"
)

// Session holds one client's protocol state. Use the zero value for a new
// peer. Do not copy a Session after first use or call it concurrently.
type Session struct {
	client     *Client
	output     sender
	lastDelete []byte
	best       [128]uint16
	seen       [128]bool
	inputs     [128]*receiver
	buffered   int
}

// Client identifies the active session. ID zero means there is no session.
type Client struct {
	Key uint32
	ID  byte
	MTU uint16
}

// Client returns a snapshot of the current session, or the zero value.
func (s *Session) Client() Client {
	if s.client == nil {
		return Client{}
	}
	return *s.client
}

func (c Client) header() header { return header{id: c.ID, key: c.Key} }

// Change reports the effect of a packet on the driver’s entity lifetime.
type Change byte

const (
	Unchanged Change = iota
	Started          // New or reset session: discard any previous entity state.
	Ended            // The client closed the session.
)

// Batch is the result of one datagram. Send Packets promptly, then handle
// Requests in order and pass their results to [Session.Complete]. A stream
// ACK in Packets confirms receipt, not success. A retransmission may have
// packets but no requests. A CREATE_CLIENT with properties yields an
// Admission for [Session.Admit] instead of a reply. Event observes the
// protocol decision. The driver owns all returned bytes.
type Batch struct {
	Change    Change
	Packets   [][]byte
	Requests  []Request
	Admission *Admission
	Event     Event
}

func reply(packet []byte) Batch { return Batch{Packets: [][]byte{packet}} }

// Receive processes one XRCE datagram, without retaining the caller's buffer.
// Supply its arrival time, including wall time for TIMESTAMP replies. An
// error returns an empty batch. Duplicates are not errors. Repeating a
// CREATE_CLIENT with the same key and session ID preserves stream state.
func (s *Session) Receive(now time.Time, packet []byte) (Batch, error) {
	h, body, err := parseHeader(packet)
	if err != nil {
		return Batch{}, err
	}
	active := s.client != nil && h.id == s.client.ID && (h.id >= 0x80 || h.key == s.client.Key)
	if h.stream == 0 {
		return s.control(now, h, body, active)
	}
	if !active {
		return Batch{}, ErrSession
	}
	out, err := s.stream(now, h, body)
	for i := range out.Requests {
		r := &out.Requests[i]
		r.receipt = &receipt{client: s.client, id: r.ID, object: r.Object, stream: r.Stream, kind: r.Kind}
	}
	return out, err
}

func (s *Session) stream(now time.Time, h header, body []byte) (Batch, error) {
	if h.stream >= 0x80 {
		return s.reliable(now, h, body)
	}
	last := s.best[h.stream]
	if s.seen[h.stream] {
		switch d := int16(h.seq - last); {
		case d == 0:
			return Batch{}.observe(EventDuplicate, h.stream, h.seq, last+1), nil
		case d < 0:
			return Batch{}.observe(EventOld, h.stream, h.seq, last+1), nil
		}
	}
	ops, err := requests(now, h.stream, body)
	if err != nil {
		return Batch{}, err
	}
	out := Batch{Requests: ops}
	if s.seen[h.stream] && h.seq != last+1 {
		out = out.observe(EventGap, h.stream, h.seq, last+1)
	}
	s.best[h.stream], s.seen[h.stream] = h.seq, true
	return out, nil
}

func (s *Session) control(now time.Time, h header, body []byte, active bool) (Batch, error) {
	m, rest, err := split(body)
	if err == nil && h.id&0x7f == 0 && m.kind == createClient {
		return s.connect(h, m, body[4:])
	}
	if err != nil || len(rest) != 0 {
		return Batch{}, ErrMalformed
	}
	p := m.data
	if m.kind == getInfo && (active || h.id&0x7f == 0) {
		// Agent information without locators; see Discover for those.
		data, ok := agentInfo(m, active, nil)
		if !ok {
			return Batch{}, ErrMalformed
		}
		return reply(h.packet(info, data)), nil
	}
	if m.kind == deleteObject && len(p) == 4 && big.Uint16(p[2:]) == 0xfffe {
		response := h.packet(status, append(p, 0, 0))
		if !active {
			if bytes.Equal(response, s.lastDelete) {
				return reply(response), nil
			}
			return Batch{}, ErrSession
		}
		*s = Session{lastDelete: bytes.Clone(response)}
		return Batch{Change: Ended, Packets: [][]byte{response}}, nil
	}
	if !active {
		return Batch{}, ErrSession
	}
	if m.kind == reset && len(p) == 0 {
		c := *s.client
		*s = Session{client: &c}
		return Batch{Change: Started, Event: Event{Kind: EventReset}}, nil
	}
	if m.kind == ackNack && len(p) == 5 && p[4] >= 0x80 {
		if p[4] != 0x80 {
			return Batch{}, nil
		}
		first, expected := m.order().Uint16(p), s.output.first
		out, err := s.output.repair(first, big.Uint16(p[2:]))
		if err != nil {
			return out, err
		}
		return out.observe(EventAckNack, 0x80, first, expected), nil
	}
	if m.kind == heartbeat && len(p) == 5 && p[4] >= 0x80 {
		r, last := s.input(p[4]), m.order().Uint16(p[2:])
		r.announce(last)
		return reply(r.ack(*s.client, p[4])).observe(EventHeartbeat, p[4], last, r.next), nil
	}
	if m.kind == timestamp && len(p) == 8 {
		order := m.order()
		if order.Uint32(p[4:]) >= 1e9 {
			return Batch{}, ErrMalformed
		}
		// Receive and reply are one logical instant in this machine.
		var b [24]byte
		little.PutUint32(b[:], uint32(now.Unix()))
		little.PutUint32(b[4:], uint32(now.Nanosecond()))
		copy(b[8:16], b[:8])
		little.PutUint32(b[16:], order.Uint32(p))
		little.PutUint32(b[20:], order.Uint32(p[4:]))
		return Batch{Packets: [][]byte{h.packet(timestampReply, b[:])}, Event: Event{Kind: EventTimeSync}}, nil
	}
	return Batch{}, ErrMalformed
}

// connect handles CREATE_CLIENT. whole is the rest of the datagram after
// the submessage header; see parseClient.
func (s *Session) connect(h header, m submessage, whole []byte) (Batch, error) {
	r, err := parseClient(m, whole)
	if err != nil {
		return Batch{}, err
	}
	c := r.Client
	if c.ID&0x7f == 0 || c.ID&0x80 != h.id || h.id == 0 && h.key != c.Key {
		return Batch{}, ErrMalformed
	}
	var result Status
	var cause Cause
	switch {
	case !r.cookie:
		result, cause = InvalidData, CauseCookie
	case c.Key == 0:
		result, cause = InvalidData, CauseKey
	case r.major != 1:
		result, cause = Incompatible, CauseVersion
	case c.MTU != 0 && c.MTU < 36:
		result, cause = Incompatible, CauseMTU
	case s.client != nil && s.client.Key != c.Key:
		result, cause = Denied, CauseClient
	case len(r.Properties) > 0:
		// Properties may carry credentials or options: only the driver can accept them.
		r.ticket.session = s
		return Batch{Admission: &r.Admission}, nil
	default:
		return s.accept(c).handshake(c, r.major, OK, NoCause), nil
	}
	return reply(agentStatus(c, result)).handshake(c, r.major, result, cause), nil
}

// accept creates the session, unless the same key and session ID are
// already active: §7.8.2.1 says a retry must not rewind the streams.
func (s *Session) accept(c Client) Batch {
	change := Unchanged
	if s.client == nil || s.client.ID != c.ID {
		*s = Session{client: &c}
		change = Started
	}
	out := reply(agentStatus(c, OK))
	out.Change = change
	return out
}

// agentStatus is STATUS_AGENT: the result, then an AGENT_Representation
// for version 1.0 with no vendor ID and no properties.
func agentStatus(c Client, result Status) []byte {
	return c.header().packet(statusAgent, []byte{byte(result), 0, 'X', 'R', 'C', 'E', 1, 0, 0, 0, 0})
}
