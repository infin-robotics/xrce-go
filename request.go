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

// Entity describes a CREATE request (DDS-XRCE 1.0 §7.8.3.1). The driver
// applies Reuse and Replace (Table 5, see [Entity.Matches]), resolves the
// parent and interprets the representation, including any QoS and nested
// XML. It replies UnknownReference for a missing parent or reference.
//
// Representation holds the reference or XML string without its
// terminating NUL, or the binary octets exactly as received. A binary
// representation is decoded in the Micro XRCE-DDS form into the field for
// its Kind: Participant, Topic, Group (publisher or subscriber), Writer,
// Reader or Service (requester or replier). Binary topics and endpoints
// also fill the TopicName, TypeName, TypeReference and TopicID shortcuts;
// they are empty otherwise. A binary that is not in that form sets Invalid
// instead. A driver that accepts the standard DDS-XRCE 1.0 forms can try
// [Entity.DecodeStandard]; otherwise it should reply InvalidData.
//
// The Annex B examples put a DHEADER with bit 31 set where the sequence
// length belongs. Such a CREATE is accepted, Invalid, and its
// Representation starts with that DHEADER, ready for the Delimited framing.
type Entity struct {
	Kind, Format                       byte
	Reuse, Replace                     bool
	Parent                             uint16 // Parent object ID, except for participants.
	Domain                             int16  // Domain ID for participants.
	Representation                     []byte
	TopicID                            uint16
	TopicName, TypeName, TypeReference string

	Participant *ParticipantBinary
	Topic       *TopicBinary
	Group       *GroupBinary
	Writer      *WriterBinary
	Reader      *ReaderBinary
	Service     *ServiceBinary
	Invalid     bool // binary representation not in the Micro XRCE-DDS form for Kind

	order binary.ByteOrder // of the CREATE submessage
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

// parseEntity decodes CREATE_Payload: the object ID, an ObjectVariant of
// kind 1 to 8 holding a representation of any format (§7.7.3.1), then the
// parent's object ID, or a CDR short domain ID for participants. Errors in
// this framing make the submessage malformed. The binary representation is
// a nested encoding, so a failure to decode it only marks the entity Invalid.
func parseEntity(m submessage, object uint16) (*Entity, error) {
	p := m.data
	if len(p) < 6 || p[4] != byte(object&15) || p[4] < Participant || p[4] > Replier || p[5] < Reference || p[5] > Binary {
		return nil, ErrMalformed
	}
	e := &Entity{Kind: p[4], Format: p[5], Reuse: m.flags&2 != 0, Replace: m.flags&4 != 0}
	e.order = m.order()
	c := cdr{b: p, order: e.order, pos: 6}
	annexB := false
	if e.Format == Binary {
		// Annex B draws a DHEADER with bit 31 set in place of the sequence
		// length. No sequence can be that long, so keep it as a DHEADER.
		n := c.u32()
		annexB = n>>31 != 0
		v := c.take(n&^(1<<31), 1)
		if annexB && c.pos <= len(p) {
			e.Representation = append(bytes.Clone(p[8:12]), v...)
		} else {
			e.Representation = append([]byte{}, v...)
		}
	} else {
		e.Representation = []byte(c.text())
	}
	if e.Kind == Participant {
		e.Domain = int16(c.u16())
	} else {
		e.Parent = c.id()
	}
	if !c.done() {
		return nil, ErrMalformed
	}
	if annexB {
		e.Invalid = true // not the Micro XRCE-DDS form
	} else if e.Format == Binary {
		e.decode(e.Representation, m.order())
	}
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

// cdr reads plain CDR, aligning primitives to their size from the start of
// b. A failed read leaves pos past the end and returns a zero value, so
// later reads fail too. Callers require exact consumption with done.
type cdr struct {
	b     []byte
	order binary.ByteOrder
	pos   int
}

func (c *cdr) done() bool { return c.pos == len(c.b) }

// take returns the next n octets after aligning to a power of two.
func (c *cdr) take(n uint32, align int) []byte {
	i := (c.pos + align - 1) &^ (align - 1)
	if i > len(c.b) || n > uint32(len(c.b)-i) {
		c.pos = len(c.b) + 1
		return nil
	}
	c.pos = i + int(n)
	return c.b[i:c.pos:c.pos]
}

func (c *cdr) u16() uint16 {
	if b := c.take(2, 2); b != nil {
		return c.order.Uint16(b)
	}
	return 0
}

func (c *cdr) u32() uint32 {
	if b := c.take(4, 4); b != nil {
		return c.order.Uint32(b)
	}
	return 0
}

func (c *cdr) u64() uint64 {
	if b := c.take(8, 8); b != nil {
		return c.order.Uint64(b)
	}
	return 0
}

// id reads an ObjectId, which is two octets most significant first.
func (c *cdr) id() uint16 {
	if b := c.take(2, 1); b != nil {
		return big.Uint16(b)
	}
	return 0
}

func (c *cdr) present() bool {
	if c.pos >= len(c.b) || c.b[c.pos] > 1 {
		c.pos = len(c.b) + 1
		return false
	}
	c.pos++
	return c.b[c.pos-1] != 0
}

// text reads a string, which must be NUL-terminated and contain no other NUL.
func (c *cdr) text() string {
	n := c.u32()
	b := c.take(n, 1)
	if len(b) == 0 || bytes.IndexByte(b, 0) != len(b)-1 {
		c.pos = len(c.b) + 1
		return ""
	}
	return string(b[:len(b)-1])
}

// octets reads a sequence<octet> into a new, non-nil slice.
func (c *cdr) octets() []byte {
	n := c.u32()
	return append([]byte{}, c.take(n, 1)...)
}

// texts reads a sequence<string> into a non-nil slice.
func (c *cdr) texts() []string {
	n := c.u32()
	out := []string{}
	for i := uint32(0); i < n && c.pos <= len(c.b); i++ {
		out = append(out, c.text())
	}
	return out
}
