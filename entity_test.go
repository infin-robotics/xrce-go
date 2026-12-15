package xrce

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
)

// The vectors below are CREATE payloads assembled by hand from the layouts
// in DDS-XRCE 1.0 §7.7.3 and the Micro XRCE-DDS Client 2.4 serializers:
// request ID, object ID, kind, format, padding, sequence length, the
// representation and finally the parent ID or domain.

// DataWriter, little endian, every optional member present.
const writerLE = "000a0015" + "0503" + "0000" + "30000000" +
	"0012" + "01" + "00" + "0b00" + // topic 0x0012, qos, pad, reliable|keep_last|transient_local
	"01" + "00" + "0a00" + // history_depth 10
	"01" + "00" + "e8030000" + // deadline 1000 ms
	"01" + "000000" + "d0070000" + // lifespan 2000 ms
	"01" + "000000" + "03000000" + "aabbcc" + // user_data
	"01" + "00000000" + "0700000000000000" + // ownership_strength 7, a uint64 on this wire
	"0013" // publisher

// The same DataWriter in big endian. Padding is uninitialised in the C
// client, so it is filled with junk here.
const writerBE = "000a0015" + "0503" + "ffff" + "00000030" +
	"0012" + "01" + "ff" + "000b" +
	"01" + "ff" + "000a" +
	"01" + "ff" + "000003e8" +
	"01" + "ffffff" + "000007d0" +
	"01" + "ffffff" + "00000003" + "aabbcc" +
	"01" + "ffffffff" + "0000000000000007" +
	"0013"

// DataReader, big endian, with a deadline and both reader filters.
const readerBE = "000b0016" + "0603" + "0000" + "00000026" +
	"0012" + "01" + "00" + "0001" + // topic, qos, pad, reliable
	"00" + "01" + "000493e0" + // no history_depth; deadline 300000 ms
	"00" + "00" + // no lifespan or user_data
	"01" + "00" + "00000000000000fa" + // timebasedfilter 250 ms, a uint64 on this wire
	"01" + "000000" + "00000006" + "783e31303000" + // contentbased_filter "x>100"
	"0014" // subscriber

// DomainParticipant with both references, domain 42.
const participantLE = "000c0021" + "0103" + "0000" + "1d000000" +
	"01" + "000000" + "09000000" + "646f6d3a3a6c696200" + // domain_reference "dom::lib"
	"01" + "0000" + "05000000" + "716f733100" + // qos_profile_reference "qos1"
	"00" + "2a00" // pad, domain_id

// Topic, using the 36 octets of the example in §7.7.3.1.3.
const topicSpec = "000d0022" + "0203" + "0000" + "24000000" +
	"07000000" + "53717565726500" + "01" + // "Squere" (sic), type_reference present
	"13000000" + "4d7954797065733a3a536861706554797065" + "00" + // "MyTypes::ShapeType"
	"00" + // no type identifier
	"0021" // participant

// Publisher with a name, two partitions and group data.
const publisherLE = "000e0023" + "0303" + "0000" + "2a000000" +
	"01" + "000000" + "04000000" + "70756200" + // publisher_name "pub"
	"01" + "01" + "0000" + "02000000" + // qos, partitions, pad, two strings
	"02000000" + "6100" + "0000" + "03000000" + "626300" + // "a", "bc"
	"01" + "02000000" + "0102" + // group_data
	"0021"

// Subscriber as created by uxr_buffer_create_subscriber_bin.
const subscriberLE = "000f0024" + "0403" + "0000" + "02000000" + "0000" + "0021"

// Micro XRCE-DDS replier with a request topic name only.
const replierLE = "00100028" + "0803" + "0000" + "24000000" +
	"04000000" + "73766300" + "04000000" + "52657100" + "04000000" + "52657000" + // svc, Req, Rep
	"01" + "000000" + "03000000" + "727100" + // request_topic_name "rq"
	"00" + // no reply_topic_name
	"0021"

// Micro XRCE-DDS requester with a reply topic name only.
const requesterLE = "00110027" + "0703" + "0000" + "23000000" +
	"04000000" + "73766300" + "04000000" + "52657100" + "04000000" + "52657000" +
	"00" + "01" + "0000" + "03000000" + "727000" + // reply_topic_name "rp"
	"0021"

// DataWriter as an XML string.
const writerXML = "00120035" + "0502" + "0000" + "06000000" + "3c64772f3e00" + "0023"

// Annex B.2.1: a DomainParticipant by reference, little endian.
const participantRef = "aa01ddd1" + "0101" + "0000" + "19000000" +
	"4d794c6962726172793a3a4d795061727469636970616e7400" + "00" + "0000"

// sub frames a submessage around a hex payload.
func sub(id, flags byte, payload string) string {
	n := len(payload) / 2
	return fmt.Sprintf("%02x%02x%02x%02x", id, flags, n&0xff, n>>8) + payload
}

// decodeCreate delivers one CREATE on a new session's best-effort stream.
func decodeCreate(t *testing.T, flags byte, payload string) (*Entity, error) {
	t.Helper()
	s := openSession(t)
	out, err := s.Receive(now, wire("81010000"+sub(create, flags, payload)))
	if err != nil {
		return nil, err
	}
	if len(out.Requests) != 1 || out.Requests[0].Kind != Create {
		t.Fatalf("requests: %+v", out.Requests)
	}
	return out.Requests[0].Entity, nil
}

func ptr[T any](v T) *T { return &v }

// inner returns the representation of a little-endian binary CREATE vector.
func inner(v string) string {
	b := wire(v[16:24])
	return v[24 : 24+2*(int(b[0])|int(b[1])<<8)]
}

// rebuild replaces the representation of a little-endian binary CREATE
// vector, keeping its parent ID or domain correctly aligned.
func rebuild(v, inner string) string {
	n := len(inner) / 2
	s := v[:16] + fmt.Sprintf("%02x%02x0000", n&0xff, n>>8) + inner
	if v[8:10] == "01" && n%2 == 1 {
		s += "00"
	}
	return s + v[len(v)-4:]
}

func mustCreate(t *testing.T, flags byte, payload string) *Entity {
	t.Helper()
	e, err := decodeCreate(t, flags, payload)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if e.Invalid {
		t.Fatalf("invalid binary representation: %+v", e)
	}
	return e
}

func TestBinaryEndpoints(t *testing.T) {
	w := mustCreate(t, 0x07, writerLE)
	want := &WriterBinary{TopicID: 0x12, QoS: &WriterQoS{
		EndpointQoS: EndpointQoS{
			Flags:        QoSReliable | QoSKeepLast | QoSTransientLocal,
			HistoryDepth: ptr[uint16](10),
			DeadlineMsec: ptr[uint32](1000),
			LifespanMsec: ptr[uint32](2000),
			UserData:     []byte{0xaa, 0xbb, 0xcc},
		},
		OwnershipStrength: ptr[uint64](7),
	}}
	if !reflect.DeepEqual(w.Writer, want) || w.Kind != DataWriter || w.Parent != 0x13 || w.TopicID != 0x12 || !w.Reuse || !w.Replace {
		t.Fatalf("writer: %+v %+v", w, w.Writer)
	}
	if len(w.Representation) != 0x30 {
		t.Fatalf("raw representation: %x", w.Representation)
	}

	r := mustCreate(t, 0x00, readerBE)
	wantR := &ReaderBinary{TopicID: 0x12, QoS: &ReaderQoS{
		EndpointQoS:         EndpointQoS{Flags: QoSReliable, DeadlineMsec: ptr[uint32](300000)},
		TimeBasedFilterMsec: ptr[uint64](250),
		ContentBasedFilter:  ptr("x>100"),
	}}
	if !reflect.DeepEqual(r.Reader, wantR) || r.Parent != 0x14 || r.TopicID != 0x12 || r.Reuse || r.Replace {
		t.Fatalf("reader: %+v %+v", r, r.Reader)
	}
}

func TestBinaryContainers(t *testing.T) {
	p := mustCreate(t, 0x01, participantLE)
	if !reflect.DeepEqual(p.Participant, &ParticipantBinary{DomainReference: ptr("dom::lib"), QoSProfileReference: ptr("qos1")}) || p.Domain != 42 {
		t.Fatalf("participant: %+v %+v", p, p.Participant)
	}
	tp := mustCreate(t, 0x01, topicSpec)
	if !reflect.DeepEqual(tp.Topic, &TopicBinary{Name: "Squere", TypeReference: ptr("MyTypes::ShapeType")}) ||
		tp.TopicName != "Squere" || tp.TypeReference != "MyTypes::ShapeType" || tp.TypeName != "" || tp.Parent != 0x21 {
		t.Fatalf("topic: %+v %+v", tp, tp.Topic)
	}
	pub := mustCreate(t, 0x01, publisherLE)
	if !reflect.DeepEqual(pub.Group, &GroupBinary{Name: ptr("pub"), QoS: &GroupQoS{Partitions: []string{"a", "bc"}, GroupData: []byte{1, 2}}}) {
		t.Fatalf("publisher: %+v", pub.Group)
	}
	s := mustCreate(t, 0x01, subscriberLE)
	if !reflect.DeepEqual(s.Group, &GroupBinary{}) || s.Kind != Subscriber || s.Parent != 0x21 {
		t.Fatalf("subscriber: %+v", s.Group)
	}
	rp := mustCreate(t, 0x01, replierLE)
	if !reflect.DeepEqual(rp.Service, &ServiceBinary{ServiceName: "svc", RequestType: "Req", ReplyType: "Rep", RequestTopic: ptr("rq")}) {
		t.Fatalf("replier: %+v", rp.Service)
	}
	rq := mustCreate(t, 0x01, requesterLE)
	if !reflect.DeepEqual(rq.Service, &ServiceBinary{ServiceName: "svc", RequestType: "Req", ReplyType: "Rep", ReplyTopic: ptr("rp")}) || rq.Kind != Requester {
		t.Fatalf("requester: %+v", rq.Service)
	}
}

func TestTextRepresentations(t *testing.T) {
	x := mustCreate(t, 0x01, writerXML)
	if x.Format != XML || string(x.Representation) != "<dw/>" || x.Writer != nil || x.Parent != 0x23 {
		t.Fatalf("xml: %+v", x)
	}
	s := openSession(t)
	out := receive(t, s, "81800000"+sub(create, 0x07, participantRef))
	e := out.Requests[0].Entity
	if out.Requests[0].ID != 0xaa01 || out.Requests[0].Object != 0xddd1 || e.Format != Reference ||
		string(e.Representation) != "MyLibrary::MyParticipant" || e.Domain != 0 || !e.Reuse || !e.Replace {
		t.Fatalf("reference: %+v", out.Requests[0])
	}
}

// Every strict prefix of a CREATE breaks its framing.
func TestTruncatedCreate(t *testing.T) {
	for _, v := range []string{writerLE, readerBE, participantLE, topicSpec, publisherLE, subscriberLE, replierLE, requesterLE, writerXML, participantRef} {
		flags := byte(1)
		if v == readerBE {
			flags = 0
		}
		for n := 0; n < len(v); n += 2 {
			if _, err := decodeCreate(t, flags, v[:n]); !errors.Is(err, ErrMalformed) {
				t.Fatalf("%s truncated to %d octets: %v", v, n/2, err)
			}
		}
	}
}

// A well-framed CREATE whose binary representation cannot be decoded is
// still delivered, so the driver can reply InvalidData.
func TestInvalidBinary(t *testing.T) {
	cases := map[string]string{
		"boolean 2":        rebuild(writerLE, "001202"),
		"trailing octet":   rebuild(subscriberLE, "000000"),
		"missing NUL":      rebuild(topicSpec, "0200000061620000"),
		"interior NUL":     rebuild(topicSpec, "04000000"+"61006200"+"0000"),
		"empty string":     rebuild(topicSpec, "000000000000"),
		"huge sequence":    rebuild(publisherLE, "00010001"+"ffffffff"),
		"huge partitions":  rebuild(publisherLE, "000101"+"00"+"ffffff7f"+"02000000"+"6100"),
		"truncated uint64": rebuild(writerLE, inner(writerLE)[:90]),
		"empty writer":     rebuild(writerLE, ""),
	}
	for _, v := range []string{writerLE, participantLE, topicSpec, publisherLE, subscriberLE, replierLE, requesterLE} {
		for n := 0; n < len(inner(v)); n += 2 {
			cases[fmt.Sprintf("%s/%d", v[:8], n/2)] = rebuild(v, inner(v)[:n])
		}
	}
	for name, v := range cases {
		e, err := decodeCreate(t, 1, v)
		if err != nil || !e.Invalid || e.Format != Binary {
			t.Fatalf("%s: %+v, %v", name, e, err)
		}
		if e.Participant != nil || e.Topic != nil || e.Group != nil || e.Writer != nil || e.Reader != nil || e.Service != nil || e.TopicName != "" || e.TopicID != 0 {
			t.Fatalf("%s: partially decoded %+v", name, e)
		}
		if len(e.Representation) != len(inner(v))/2 {
			t.Fatalf("%s: raw representation %x", name, e.Representation)
		}
	}
}

func TestMalformedCreate(t *testing.T) {
	for name, v := range map[string]string{
		"format 0":         writerXML[:10] + "00" + writerXML[12:],
		"format 4":         writerXML[:10] + "04" + writerXML[12:],
		"kind mismatch":    writerXML[:8] + "06" + writerXML[10:],
		"kind 9":           "00120039" + "09" + writerXML[10:],
		"kind 10":          "0012003a" + "0a" + writerXML[10:],
		"xml no NUL":       "00120035" + "0502" + "0000" + "05000000" + "3c64772f3e" + "0023",
		"xml inner NUL":    "00120035" + "0502" + "0000" + "06000000" + "3c00772f3e00" + "0023",
		"xml empty":        "00120035" + "0502" + "0000" + "00000000" + "0023",
		"trailing octet":   writerXML + "00",
		"domain unpadded":  "000c0021" + "0101" + "0000" + "03000000" + "616200" + "2a00",
		"annex B too long": "aa01ddd1" + "0103" + "0000" + "03000080" + "0000" + "0000",
		"huge sequence":    "aa01ddd1" + "0103" + "0000" + "ffffff7f" + "0000" + "0000",
	} {
		if _, err := decodeCreate(t, 1, v); !errors.Is(err, ErrMalformed) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestEntityMatches(t *testing.T) {
	le, be := mustCreate(t, 0x07, writerLE), mustCreate(t, 0x02, writerBE)
	if string(le.Representation) == string(be.Representation) || !le.Matches(be) || !be.Matches(le) {
		t.Fatal("byte order or padding affected the comparison")
	}
	other := mustCreate(t, 0x01, writerLE[:len(writerLE)-4]+"0023")
	if le.Matches(other) {
		t.Fatal("parent ignored")
	}
	qos := mustCreate(t, 0x01, writerLE[:len(writerLE)-20]+"08"+writerLE[len(writerLE)-18:])
	if le.Matches(qos) || qos.Writer == nil || *qos.Writer.QoS.OwnershipStrength != 8 {
		t.Fatalf("qos ignored: %+v", qos.Writer)
	}
	x := mustCreate(t, 0x01, writerXML)
	if le.Matches(x) || !x.Matches(mustCreate(t, 0x01, writerXML)) {
		t.Fatal("xml comparison")
	}
	// Undecodable binaries compare by their octets.
	bad := writerLE[:16] + "03000000" + "001202" + "0013"
	a, b := mustDecodeInvalid(t, bad), mustDecodeInvalid(t, bad)
	if !a.Matches(b) || a.Matches(le) {
		t.Fatal("invalid comparison")
	}
}

func mustDecodeInvalid(t *testing.T, payload string) *Entity {
	t.Helper()
	e, err := decodeCreate(t, 1, payload)
	if err != nil || !e.Invalid {
		t.Fatalf("%+v %v", e, err)
	}
	return e
}

// The C client's own datagram decodes completely, including its QoS.
func TestClientWriterQoS(t *testing.T) {
	s := openSession(t)
	out := receive(t, s, "81010000"+setup[8:])
	w := out.Requests[3].Entity
	if w.Invalid || !reflect.DeepEqual(w.Writer, &WriterBinary{TopicID: 0x12, QoS: &WriterQoS{EndpointQoS: EndpointQoS{Flags: QoSKeepLast, HistoryDepth: ptr[uint16](1)}}}) {
		t.Fatalf("writer: %+v", w.Writer)
	}
	if tp := out.Requests[1].Entity; !reflect.DeepEqual(tp.Topic, &TopicBinary{Name: "rt/xrce_go/sample", TypeName: ptr("xrce_go::msg::dds_::Sample_")}) {
		t.Fatalf("topic: %+v", tp.Topic)
	}
	if g := out.Requests[2].Entity.Group; !reflect.DeepEqual(g, &GroupBinary{}) {
		t.Fatalf("publisher: %+v", g)
	}
}

func TestDeleteStatus(t *testing.T) {
	s := openSession(t)
	out := receive(t, s, "81010000"+sub(deleteObject, 1, "002a0016"))
	r := out.Requests[0]
	if r.Kind != Delete || r.ID != 0x2a || r.Object != 0x16 || r.Entity != nil {
		t.Fatalf("delete: %+v", r)
	}
	// The status echoes the request and object IDs on the best-effort output.
	p, err := s.Complete(now, r, UnknownReference)
	if err != nil || fmt.Sprintf("%x", p) != "81010000"+"05010600"+"002a0016"+"8400" {
		t.Fatalf("status %x, %v", p, err)
	}
	for _, v := range []string{"002a00", "002a001600", "002afffe"} {
		if _, err := s.Receive(now, wire("81010100"+sub(deleteObject, 1, v))); !errors.Is(err, ErrMalformed) {
			t.Fatalf("delete %s: %v", v, err)
		}
	}
}
