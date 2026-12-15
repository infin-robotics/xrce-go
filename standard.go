package xrce

import (
	"errors"
	"fmt"
)

// Framing says how a standard binary representation is delimited. The
// specification is ambiguous, and the Bare framing is byte-for-byte the
// Micro XRCE-DDS layout for participants, publishers, subscribers and
// topics without a type identifier. The driver therefore chooses the
// framing it expects from its clients; nothing is detected.
type Framing byte

const (
	// Delimited: Representation starts with the XCDR2 DHEADER of the
	// APPENDABLE struct, as the Annex A IDL implies for a sequence<octet>
	// holding it, and as the Annex B examples send it (see [Entity]). Bit
	// 31 of the DHEADER, which Annex B sets for little endian, is ignored;
	// the submessage flags give the byte order.
	Delimited Framing = iota + 1
	// Bare: Representation holds the members only, so the sequence length
	// doubles as the DHEADER. This matches the Annex B drawings with a
	// plain DHEADER and the topic example of §7.7.3.1.3.
	Bare
)

// StandardBinary is a binary representation decoded with the Annex A IDL
// of DDS-XRCE 1.0. One kind-specific field is set. Participants,
// publishers and subscribers have the same members as in Micro XRCE-DDS.
// Appended holds any octets that follow the known members within the
// extent, which an APPENDABLE type allows for later revisions.
type StandardBinary struct {
	Participant *ParticipantBinary
	Topic       *StandardTopic
	Group       *GroupBinary
	Writer      *StandardWriter
	Reader      *StandardReader
	Appended    []byte
}

// StandardTopic is OBJK_Topic_Binary. TypeIdentifier holds the XTypes
// TypeIdentifier, which this package does not interpret: it extends to the
// end of the extent, so a present identifier absorbs any appended members.
// It is nil when absent.
type StandardTopic struct {
	Name           string
	TypeReference  *string
	TypeIdentifier []byte
}

// StandardWriter is OBJK_DataWriter_Binary.
type StandardWriter struct {
	TopicName string
	QoS       *StandardWriterQoS
}

// StandardWriterQoS is OBJK_DataWriter_Binary_Qos. Annex A names bit 1 of
// the flags is_history_keep_all, where §7.7.3.10.2 and Micro XRCE-DDS use
// is_history_keep_last; see [QoSKeepLast].
type StandardWriterQoS struct {
	EndpointQoS
	OwnershipStrength *uint32
}

// StandardReader is OBJK_DataReader_Binary.
type StandardReader struct {
	TopicName string
	QoS       *StandardReaderQoS
}

// StandardReaderQoS is OBJK_DataReader_Binary_Qos. Flags are as for
// [StandardWriterQoS].
type StandardReaderQoS struct {
	EndpointQoS
	TimeBasedFilterMsec *uint32
	ContentBasedFilter  *string
}

var errStandard = fmt.Errorf("%w: not a DDS-XRCE 1.0 binary representation", ErrMalformed)

// DecodeStandard decodes a binary representation of a participant, topic,
// publisher, subscriber, data writer or data reader with the Annex A IDL
// of DDS-XRCE 1.0, in the given framing. It enforces the IDL string bounds.
// Use it for entities from [Session.Receive]; requesters, repliers and
// other formats have no standard binary form. Errors wrap ErrMalformed.
//
// The specification's other versions of these types are not decoded: the
// FINAL ones in §7.7.3, where a participant starts with a 32-bit domain_id
// and the endpoint QoS is not optional.
func (e *Entity) DecodeStandard(f Framing) (*StandardBinary, error) {
	if e.Format != Binary || e.order == nil || e.Kind < Participant || e.Kind > DataReader {
		return nil, errStandard
	}
	v := e.Representation
	if f == Delimited {
		c := cdr{b: v, order: e.order}
		v = c.take(c.u32()&^(1<<31), 1)
		if !c.done() {
			return nil, errStandard
		}
	} else if f != Bare {
		return nil, errors.New("xrce: unknown framing")
	}
	c := &cdr{b: v, order: e.order}
	out := &StandardBinary{}
	switch e.Kind {
	case Participant:
		p := &ParticipantBinary{DomainReference: optional(c, c.bounded(128))}
		p.QoSProfileReference = optional(c, c.bounded(128))
		out.Participant = p
	case Topic:
		t := &StandardTopic{Name: c.bounded(256)()}
		t.TypeReference = optional(c, c.bounded(256))
		if c.present() {
			t.TypeIdentifier = append([]byte{}, c.take(uint32(max(0, len(v)-c.pos)), 1)...)
		}
		out.Topic = t
	case Publisher, Subscriber:
		// Identical to Micro XRCE-DDS.
		g := &GroupBinary{Name: optional(c, c.text)}
		g.QoS = optional(c, c.groupQoS)
		out.Group = g
	case DataWriter:
		w := &StandardWriter{TopicName: c.text()}
		w.QoS = optional(c, func() StandardWriterQoS {
			q := StandardWriterQoS{EndpointQoS: c.endpoint()}
			q.OwnershipStrength = optional(c, c.u32)
			return q
		})
		out.Writer = w
	case DataReader:
		r := &StandardReader{TopicName: c.text()}
		r.QoS = optional(c, func() StandardReaderQoS {
			q := StandardReaderQoS{EndpointQoS: c.endpoint()}
			q.TimeBasedFilterMsec = optional(c, c.u32)
			q.ContentBasedFilter = optional(c, c.text)
			return q
		})
		out.Reader = r
	}
	if c.pos > len(v) {
		return nil, errStandard
	}
	if c.pos < len(v) {
		out.Appended = append([]byte{}, v[c.pos:]...)
	}
	return out, nil
}

// bounded returns a reader for a string<n>.
func (c *cdr) bounded(n int) func() string {
	return func() string {
		s := c.text()
		if len(s) > n {
			c.pos = len(c.b) + 1
			return ""
		}
		return s
	}
}
