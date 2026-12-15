package xrce

import (
	"encoding/binary"
	"reflect"
)

// Binary entity representations as sent by Micro XRCE-DDS Client 2.4. Each
// is plain CDR in the byte order of the CREATE submessage, aligned from the
// start of the representation, with no DHEADER. Optional members are a
// boolean followed by the value when present, as in DDS-XRCE 1.0 §7.7.3.
// A nil pointer is an absent member. A nil slice is an absent sequence; a
// present but empty sequence is a non-nil empty slice.
//
// Micro XRCE-DDS deviates from the specification's IDL: endpoints name
// their topic by object ID rather than by topic_name, the topic's
// type_identifier is a type name string, ownership_strength and
// timebasedfilter_msec are 64-bit, and requesters and repliers are
// vendor extensions. Both XML and binary forms are exposed unchanged in
// [Entity.Representation] for anything this package does not decode.

// ParticipantBinary is OBJK_DomainParticipant_Binary. Micro XRCE-DDS sends
// the participant name passed to uxr_buffer_create_participant_bin as
// QoSProfileReference.
type ParticipantBinary struct {
	DomainReference     *string
	QoSProfileReference *string
}

// TopicBinary is OBJK_Topic_Binary.
type TopicBinary struct {
	Name          string
	TypeReference *string
	TypeName      *string // Micro XRCE-DDS, in place of the XTypes type_identifier
}

// GroupBinary is OBJK_Publisher_Binary or OBJK_Subscriber_Binary.
type GroupBinary struct {
	Name *string
	QoS  *GroupQoS
}

// GroupQoS is the publisher or subscriber QoS.
type GroupQoS struct {
	Partitions []string
	GroupData  []byte
}

// EndpointFlags is the EndpointQosFlags bitmask.
type EndpointFlags uint16

// Endpoint QoS flags, in Micro XRCE-DDS bit order.
const (
	QoSReliable EndpointFlags = 1 << iota
	QoSKeepLast
	QoSExclusiveOwnership
	QoSTransientLocal
	QoSTransient
	QoSPersistent
)

// EndpointQoS is OBJK_Endpoint_QosBinary. Flags may carry bits this
// package does not name. Durations are milliseconds.
type EndpointQoS struct {
	Flags        EndpointFlags
	HistoryDepth *uint16
	DeadlineMsec *uint32
	LifespanMsec *uint32
	UserData     []byte
}

// WriterBinary is the Micro XRCE-DDS OBJK_DataWriter_Binary.
type WriterBinary struct {
	TopicID uint16 // object ID of the topic, including its kind bits
	QoS     *WriterQoS
}

// WriterQoS is OBJK_DataWriter_Binary_Qos.
type WriterQoS struct {
	EndpointQoS
	OwnershipStrength *uint64
}

// ReaderBinary is the Micro XRCE-DDS OBJK_DataReader_Binary.
type ReaderBinary struct {
	TopicID uint16 // object ID of the topic, including its kind bits
	QoS     *ReaderQoS
}

// ReaderQoS is OBJK_DataReader_Binary_Qos.
type ReaderQoS struct {
	EndpointQoS
	TimeBasedFilterMsec *uint64
	ContentBasedFilter  *string
}

// ServiceBinary is the Micro XRCE-DDS OBJK_Requester_Binary or
// OBJK_Replier_Binary.
type ServiceBinary struct {
	ServiceName, RequestType, ReplyType string
	RequestTopic, ReplyTopic            *string
}

// Matches reports whether e and o request the same object, for a CREATE
// with Reuse: the same kind, format, parent or domain and representation.
// Decoded binary representations are compared by value, so byte order and
// padding do not matter. Other representations, including undecodable
// binaries, are compared octet by octet.
func (e *Entity) Matches(o *Entity) bool {
	if e.Kind != o.Kind || e.Format != o.Format || e.Parent != o.Parent || e.Domain != o.Domain || e.Invalid != o.Invalid {
		return false
	}
	if e.Format == Binary && !e.Invalid {
		return reflect.DeepEqual(e.decoded(), o.decoded())
	}
	return string(e.Representation) == string(o.Representation)
}

func (e *Entity) decoded() [6]any {
	return [6]any{e.Participant, e.Topic, e.Group, e.Writer, e.Reader, e.Service}
}

// decode sets the decoded form of a binary representation, or Invalid if
// it does not consume v exactly.
func (e *Entity) decode(v []byte, order binary.ByteOrder) {
	c := &cdr{b: v, order: order}
	switch e.Kind {
	case Participant:
		p := &ParticipantBinary{DomainReference: optional(c, c.text)}
		p.QoSProfileReference = optional(c, c.text)
		if c.done() {
			e.Participant = p
		}
	case Topic:
		t := &TopicBinary{Name: c.text()}
		t.TypeReference = optional(c, c.text)
		t.TypeName = optional(c, c.text)
		if c.done() {
			e.Topic = t
			e.TopicName = t.Name
			e.TypeReference = deref(t.TypeReference)
			e.TypeName = deref(t.TypeName)
		}
	case Publisher, Subscriber:
		g := &GroupBinary{Name: optional(c, c.text)}
		g.QoS = optional(c, c.groupQoS)
		if c.done() {
			e.Group = g
		}
	case DataWriter:
		w := &WriterBinary{TopicID: c.id()}
		w.QoS = optional(c, func() WriterQoS {
			q := WriterQoS{EndpointQoS: c.endpoint()}
			q.OwnershipStrength = optional(c, c.u64)
			return q
		})
		if c.done() {
			e.Writer, e.TopicID = w, w.TopicID
		}
	case DataReader:
		r := &ReaderBinary{TopicID: c.id()}
		r.QoS = optional(c, func() ReaderQoS {
			q := ReaderQoS{EndpointQoS: c.endpoint()}
			q.TimeBasedFilterMsec = optional(c, c.u64)
			q.ContentBasedFilter = optional(c, c.text)
			return q
		})
		if c.done() {
			e.Reader, e.TopicID = r, r.TopicID
		}
	case Requester, Replier:
		s := &ServiceBinary{ServiceName: c.text()}
		s.RequestType = c.text()
		s.ReplyType = c.text()
		s.RequestTopic = optional(c, c.text)
		s.ReplyTopic = optional(c, c.text)
		if c.done() {
			e.Service = s
		}
	}
	e.Invalid = !c.done()
}

func (c *cdr) groupQoS() GroupQoS {
	var q GroupQoS
	if c.present() {
		q.Partitions = c.texts()
	}
	if c.present() {
		q.GroupData = c.octets()
	}
	return q
}

func (c *cdr) endpoint() EndpointQoS {
	q := EndpointQoS{Flags: EndpointFlags(c.u16())}
	q.HistoryDepth = optional(c, c.u16)
	q.DeadlineMsec = optional(c, c.u32)
	q.LifespanMsec = optional(c, c.u32)
	if c.present() {
		q.UserData = c.octets()
	}
	return q
}

// optional reads an @optional member: a boolean, then the value if true.
func optional[T any](c *cdr, read func() T) *T {
	if !c.present() {
		return nil
	}
	v := read()
	return &v
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
