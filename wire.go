package xrce

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// DDS-XRCE 1.0 §8.3.5. Only submessages used by the agent profile.
const (
	createClient   = 0
	create         = 1
	getInfo        = 2
	deleteObject   = 3
	statusAgent    = 4
	status         = 5
	info           = 6
	writeData      = 7
	readData       = 8
	ackNack        = 10
	heartbeat      = 11
	reset          = 12
	fragment       = 13
	timestamp      = 14
	timestampReply = 15
)

var (
	little = binary.LittleEndian
	big    = binary.BigEndian
	// ErrMalformed indicates invalid framing or a payload outside the supported profile.
	ErrMalformed = errors.New("xrce: malformed message")
	// ErrSession indicates traffic for a missing or different session.
	ErrSession = errors.New("xrce: no matching session")
)

// Sequence numbers and lengths are always little endian. Keys, request IDs
// and object IDs are octet arrays, displayed most significant octet first.
type header struct {
	id, stream byte
	seq        uint16
	key        uint32
}

func parseHeader(b []byte) (header, []byte, error) {
	if len(b) < 8 || len(b) > 65535 {
		return header{}, nil, ErrMalformed
	}
	h := header{id: b[0], stream: b[1], seq: little.Uint16(b[2:])}
	b = b[4:]
	if h.id < 0x80 {
		h.key = big.Uint32(b)
		b = b[4:]
	}
	return h, b, nil
}

func (h header) packet(kind byte, p []byte) []byte {
	b := make([]byte, 0, 12+len(p))
	b = append(b, h.id, h.stream)
	b = little.AppendUint16(b, h.seq)
	if h.id < 0x80 {
		b = big.AppendUint32(b, h.key)
	}
	b = append(b, kind, 1)
	b = little.AppendUint16(b, uint16(len(p)))
	return append(b, p...)
}

type submessage struct {
	kind, flags byte
	data        []byte
}

func (m submessage) order() binary.ByteOrder {
	if m.flags&1 != 0 {
		return little
	}
	return big
}

func split(b []byte) (submessage, []byte, error) {
	if len(b) < 4 {
		return submessage{}, nil, ErrMalformed
	}
	kind, flags := b[0], b[1]
	n := int(little.Uint16(b[2:]))
	b = b[4:]
	if n > len(b) {
		return submessage{}, nil, fmt.Errorf("%w: submessage %d bytes, have %d", ErrMalformed, n, len(b))
	}
	// The final submessage need not be padded.
	rest := b[min(len(b), (n+3)&^3):]
	if kind == fragment && (n == 0 || flags&2 == 0 && len(rest) != 0) {
		return submessage{}, nil, ErrMalformed
	}
	return submessage{kind: kind, flags: flags, data: b[:n:n]}, rest, nil
}
