package xrce

import (
	"bytes"
	"time"
)

// ACKNACK can describe the next sixteen sequence numbers. Keep at most
// that window per stream and a single shared budget for reordered packets.
const (
	window        = 16
	maxBuffered   = 1 << 20
	maxReassembly = 4 + 65536 // subheader, uint16 payload and alignment
)

type receiver struct {
	next    uint16
	span    uint16 // announced but not yet delivered, relative to next
	pending map[uint16]arrival
	partial []byte
}

type arrival struct {
	at   time.Time
	body []byte
}

func (s *Session) input(stream byte) *receiver {
	slot := &s.inputs[stream-0x80]
	if *slot == nil {
		*slot = &receiver{pending: make(map[uint16]arrival)}
	}
	return *slot
}

func (r *receiver) announce(seq uint16) {
	// Serial number arithmetic (RFC 1982): exclude the ambiguous half range.
	if d := seq - r.next; d < 0x8000 {
		r.span = max(r.span, d+1)
	}
}

func (r *receiver) ack(c Client, stream byte) []byte {
	var mask uint16
	for i := uint16(0); i < min(r.span, window); i++ {
		if _, ok := r.pending[r.next+i]; !ok {
			mask |= 1 << i
		}
	}
	var data [5]byte
	little.PutUint16(data[:], r.next)
	big.PutUint16(data[2:], mask) // Micro XRCE-DDS encodes the bitmap as two octets.
	data[4] = stream
	return c.header().packet(ackNack, data[:])
}

func (s *Session) reliable(now time.Time, h header, body []byte) (Batch, error) {
	r := s.input(h.stream)
	if h.seq != r.next {
		if err := validatePending(now, h.stream, body); err != nil {
			return Batch{}, err
		}
		r.announce(h.seq)
		kind := EventGap
		if d := h.seq - r.next; d >= 0x8000 {
			kind = EventOld
		} else if _, ok := r.pending[h.seq]; ok {
			kind = EventDuplicate
		} else if d < window && s.buffered+len(body) <= maxBuffered {
			r.pending[h.seq] = arrival{now, bytes.Clone(body)}
			s.buffered += len(body)
		}
		return reply(r.ack(*s.client, h.stream)).observe(kind, h.stream, h.seq, r.next), nil
	}
	var out Batch
	for {
		ops, partial, err := assemble(now, h.stream, body, r.partial)
		if err != nil {
			// A damaged queued message cannot invalidate the ones before it.
			if h.seq == r.next {
				return Batch{}, err
			}
			break
		}
		r.announce(r.next)
		r.partial = partial
		out.Requests = append(out.Requests, ops...)
		r.next++
		r.span--
		next, ok := r.pending[r.next]
		if !ok {
			break
		}
		delete(r.pending, r.next)
		s.buffered -= len(next.body)
		now, body = next.at, next.body
	}
	out.Packets = [][]byte{r.ack(*s.client, h.stream)}
	return out, nil
}

// Micro XRCE-DDS may fill the tail of a packet with the first fragment
// or append another operation after the final one. A fragment contains
// submessages, not another message header. Nested fragments are invalid.
func assemble(at time.Time, stream byte, body, partial []byte) ([]Request, []byte, error) {
	var out []Request
	for {
		m, rest, err := split(body)
		if err != nil {
			return nil, nil, err
		}
		if m.kind == fragment {
			if len(partial)+len(m.data) > maxReassembly {
				return nil, nil, ErrMalformed
			}
			partial = append(partial, m.data...)
			if m.flags&2 != 0 {
				ops, err := requests(at, stream, partial)
				if err != nil {
					return nil, nil, err
				}
				out = append(out, ops...)
				partial = nil
			}
		} else {
			if len(partial) > 0 {
				return nil, nil, ErrMalformed
			}
			op, err := parseRequest(at, stream, m)
			if err != nil {
				return nil, nil, err
			}
			out = append(out, op)
		}
		if len(rest) == 0 {
			return out, partial, nil
		}
		body = rest
	}
}

// A truncated packet must remain missing in the selective ACK bitmap.
// Fragment contents can only be decoded after the gap closes.
func validatePending(at time.Time, stream byte, body []byte) error {
	for {
		m, rest, err := split(body)
		if err != nil {
			return err
		}
		if m.kind != fragment {
			if _, err := parseRequest(at, stream, m); err != nil {
				return err
			}
		}
		if len(rest) == 0 {
			return nil
		}
		body = rest
	}
}
