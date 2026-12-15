// Package xrce implements the agent side of the Micro XRCE-DDS datagram
// profile. The driver owns endpoint admission, all I/O and the clock.
package xrce

import (
	"bytes"
	"time"
)

// Session holds one client's protocol state. Use the zero value for a new
// peer. Calls on a Session must be serialised by its driver.
type Session struct {
	client     Client
	lastDelete []byte
}

// Client identifies the active session. ID zero means there is no session.
type Client struct {
	Key uint32
	ID  byte
	MTU uint16
}

func (s *Session) Client() Client { return s.client }
func (c Client) header() header   { return header{id: c.ID, key: c.Key} }

type Change byte

const (
	Unchanged Change = iota
	Started          // Discard any previous entity state, including on RESET.
	Ended
)

// Batch owns its bytes. The driver can reuse the input buffer immediately.
type Batch struct {
	Change  Change
	Packets [][]byte
}

func reply(packet []byte) Batch { return Batch{Packets: [][]byte{packet}} }

// Receive processes one complete XRCE datagram.
func (s *Session) Receive(now time.Time, packet []byte) (Batch, error) {
	h, body, err := parseHeader(packet)
	if err != nil {
		return Batch{}, err
	}
	active := s.client.ID != 0 && h.id == s.client.ID && (h.id >= 0x80 || h.key == s.client.Key)
	if h.stream != 0 {
		return Batch{}, ErrSession
	}
	m, rest, err := split(body)
	if err != nil || len(rest) != 0 {
		return Batch{}, errMalformed
	}
	p := m.data
	if h.id&0x7f == 0 && m.kind == createClient {
		return s.connect(h, m)
	}
	if m.kind == getInfo && (active || h.id&0x7f == 0) {
		if len(p) != 8 || big.Uint16(p[2:]) != 0xfffd || m.order().Uint32(p[4:]) != 2 {
			return Batch{}, errMalformed
		}
		// Agent activity: no config, availability 1 and no locator list.
		// Micro XRCE-DDS uses implementation_status for in-session pongs.
		data := append(p[:4:4], 0, 0, 0, 1, 0x0d, 0, 1, 0, 0, 0, 0, 0)
		if active {
			data[5] = 1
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
	if m.kind == timestamp && len(p) == 8 {
		order := m.order()
		if order.Uint32(p[4:]) >= 1e9 {
			return Batch{}, errMalformed
		}
		// Receive and reply are one logical instant in this machine.
		var b [24]byte
		little.PutUint32(b[:], uint32(now.Unix()))
		little.PutUint32(b[4:], uint32(now.Nanosecond()))
		copy(b[8:16], b[:8])
		little.PutUint32(b[16:], order.Uint32(p))
		little.PutUint32(b[20:], order.Uint32(p[4:]))
		return reply(h.packet(timestampReply, b[:])), nil
	}
	return Batch{}, errMalformed
}

func (s *Session) connect(h header, m submessage) (Batch, error) {
	p := m.data
	if len(p) != 14 && len(p) != 16 {
		return Batch{}, errMalformed
	}
	c := Client{Key: big.Uint32(p[8:]), ID: p[12]}
	if c.ID&0x7f == 0 || c.ID&0x80 != h.id || h.id == 0 && h.key != c.Key {
		return Batch{}, errMalformed
	}
	// Micro XRCE-DDS extends the 1.0 representation with an MTU.
	if len(p) == 16 {
		c.MTU = m.order().Uint16(p[14:])
	}
	var result byte
	change := Unchanged
	switch {
	case string(p[:4]) != "XRCE" || c.Key == 0:
		result = 0x85
	case p[4] != 1 || p[13] != 0 || c.MTU != 0 && c.MTU < 36:
		result = 0x86
	case s.client.ID != 0 && s.client.Key != c.Key:
		result = 0x83
	case s.client.ID != c.ID:
		// §7.8.2.1: retrying the same key/session must not rewind streams.
		*s = Session{client: c}
		change = Started
	}
	out := reply(c.header().packet(statusAgent, []byte{result, 0, 'X', 'R', 'C', 'E', 1, 0, 0, 0, 0}))
	out.Change = change
	return out, nil
}
