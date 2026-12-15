package xrce

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"time"
)

// Request is an operation for the driver, not an assertion that the
// referenced object exists. Object IDs include the low four kind bits.
type Request struct {
	ID, Object uint16
	Stream     byte
	ReceivedAt time.Time
	Order      binary.ByteOrder
	Kind       Operation
	Entity     *Entity   // Create
	Read       *ReadSpec // ReadData
	// Data is the unencapsulated sample of a FormatData write, sharing
	// Write.Bytes. It is nil for other formats: decode those with
	// [DataRepresentation.Samples].
	Data  []byte
	Write *DataRepresentation // WriteData, in every format

	receipt *receipt
}

// Operation identifies the request submessage.
type Operation byte

const (
	Create    Operation = create
	Delete    Operation = deleteObject
	WriteData Operation = writeData
	ReadData  Operation = readData
)

// Entity describes a CREATE request. The driver decides whether to honour
// Reuse and Replace, resolves the parent and interprets representation-specific
// details such as QoS. XML and reference strings omit the terminating NUL.
// Binary topics expose their advertised names; binary endpoints expose the
// TopicID. The original binary representation remains available in both cases.
type Entity struct {
	Kind, Format                       byte
	Reuse, Replace                     bool
	Parent                             uint16 // Parent object ID, except for participants.
	Domain                             int16  // Domain ID for participants.
	Representation                     []byte
	TopicID                            uint16
	TopicName, TypeName, TypeReference string
}

// ReadSpec is the requested stream, data format and optional delivery policy.
// A nil Control requests a single read.
type ReadSpec struct {
	Stream, Format byte
	Filter         string
	Control        *DeliveryControl
}

// DeliveryControl preserves the wire limits, including zero sentinel values.
type DeliveryControl struct {
	MaxSamples        uint16
	MaxElapsedTime    uint16 // seconds
	MaxBytesPerSecond uint16
	MinPacePeriod     uint16 // milliseconds
}

// Entity kinds, as encoded in the low nibble of the object ID.
const (
	Participant = 1
	Topic       = 2
	Publisher   = 3
	Subscriber  = 4
	DataWriter  = 5
	DataReader  = 6
	Requester   = 7
	Replier     = 8
)

// Entity representation formats.
const (
	Reference = 1
	XML       = 2
	Binary    = 3
)

func requests(now time.Time, stream byte, body []byte) ([]Request, error) {
	var out []Request
	for {
		m, rest, err := split(body)
		if err != nil {
			return nil, err
		}
		r, err := parseRequest(now, stream, m)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
		if len(rest) == 0 {
			return out, nil
		}
		body = rest
	}
}

func parseRequest(now time.Time, stream byte, m submessage) (Request, error) {
	var err error
	p := m.data
	if len(p) < 4 {
		return Request{}, ErrMalformed
	}
	r := Request{
		ReceivedAt: now, Stream: stream, Order: m.order(), Kind: Operation(m.kind),
		ID: big.Uint16(p), Object: big.Uint16(p[2:]),
	}
	switch r.Kind {
	case Create:
		r.Entity, err = parseEntity(m, r.Object)
	case Delete:
		if len(p) != 4 || r.Object == 0xfffe {
			return Request{}, ErrMalformed
		}
	case ReadData:
		r.Read, err = parseRead(p[4:], r.Order)
	case WriteData:
		// An invalid representation is the driver's InvalidData result
		// (§7.8.4.1), not a reason to drop the message.
		r.Write = &DataRepresentation{Format: DataFormat(m.flags & 0x0e), Order: r.Order, Bytes: bytes.Clone(p[4:])}
		if r.Write.Format == FormatData {
			r.Data = r.Write.Bytes
		}
	default:
		return Request{}, fmt.Errorf("%w: unexpected stream submessage %d", ErrMalformed, m.kind)
	}
	if err != nil {
		return Request{}, err
	}
	return r, nil
}

func parseEntity(m submessage, object uint16) (*Entity, error) {
	p := m.data
	if len(p) < 14 || p[4] != byte(object&15) || p[4] < Participant || p[4] > Replier || p[5] < Reference || p[5] > Binary {
		return nil, ErrMalformed
	}
	e := &Entity{Kind: p[4], Format: p[5], Reuse: m.flags&2 != 0, Replace: m.flags&4 != 0}
	n := m.order().Uint32(p[8:])
	if n > uint32(len(p)-14) {
		return nil, ErrMalformed
	}
	end := 12 + int(n)
	// The domain is a CDR short; other parents are two opaque octets.
	if e.Kind == Participant {
		if (end+1)&^1 != len(p)-2 {
			return nil, ErrMalformed
		}
		e.Domain = int16(m.order().Uint16(p[len(p)-2:]))
	} else {
		if end != len(p)-2 {
			return nil, ErrMalformed
		}
		e.Parent = big.Uint16(p[end:])
	}
	v := p[12:end]
	if e.Format != Binary {
		if len(v) == 0 || v[len(v)-1] != 0 {
			return nil, ErrMalformed
		}
		v = v[:len(v)-1]
	} else {
		switch e.Kind {
		case Topic:
			c := cdr{b: v, order: m.order()}
			e.TopicName = c.text()
			if c.present() {
				e.TypeReference = c.text()
			}
			if c.present() {
				e.TypeName = c.text()
			}
			if c.pos != len(v) {
				return nil, ErrMalformed
			}
		case DataWriter, DataReader:
			if len(v) < 3 || v[2] > 1 {
				return nil, ErrMalformed
			}
			e.TopicID = big.Uint16(v)
		}
	}
	// Keep the representation, including QoS, for the operation handler.
	e.Representation = bytes.Clone(v)
	return e, nil
}

func parseRead(p []byte, order binary.ByteOrder) (*ReadSpec, error) {
	if len(p) < 4 {
		return nil, ErrMalformed
	}
	r := &ReadSpec{Stream: p[0], Format: p[1]}
	c := cdr{b: p, order: order, pos: 2}
	if c.present() {
		r.Filter = c.text()
	}
	if c.present() {
		off := (c.pos + 1) &^ 1
		if len(p)-off != 8 {
			return nil, ErrMalformed
		}
		b := p[off:]
		r.Control = &DeliveryControl{order.Uint16(b), order.Uint16(b[2:]), order.Uint16(b[4:]), order.Uint16(b[6:])}
	} else if c.pos != len(p) {
		return nil, ErrMalformed
	}
	return r, nil
}

// A failed CDR read leaves pos past the end. Callers require exact consumption.
type cdr struct {
	b     []byte
	order binary.ByteOrder
	pos   int
}

func (c *cdr) present() bool {
	if c.pos >= len(c.b) || c.b[c.pos] > 1 {
		c.pos = len(c.b) + 1
		return false
	}
	c.pos++
	return c.b[c.pos-1] != 0
}

func (c *cdr) text() string {
	i := (c.pos + 3) &^ 3
	c.pos = len(c.b) + 1
	if len(c.b)-i < 4 {
		return ""
	}
	n := c.order.Uint32(c.b[i:])
	i += 4
	if n == 0 || n > uint32(len(c.b)-i) || c.b[i+int(n)-1] != 0 {
		return ""
	}
	c.pos = i + int(n)
	return string(c.b[i : c.pos-1])
}
