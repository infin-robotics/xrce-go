package xrce

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// Annex B examples, as drawn: the DHEADER, with bit 31 set for little
// endian, stands where the sequence<octet> length would be. B.2.4 and
// B.2.7 label octet 35 padding, but the IDL puts the deadline_msec
// presence flag there, so it is 1 here.
const (
	annexB22 = "aa01ddd1" + "0103" + "0000" + "02000080" + "0000" + "0000"
	annexB23 = "aa01ddd5" + "0503" + "0000" + "0c000080" + "07000000" + "53717561726500" + "00" + "bbb3"
	annexB24 = "aa01ddd5" + "0503" + "0000" + "18000080" + "07000000" + "53717561726500" + "01" +
		"0300" + "00" + "01" + "c0d40100" + "00" + "00" + "00" + "00" + "bbb3"
	// B.2.6 prints a nonsensical DHEADER and kind; this uses 0x8000000c and 6.
	annexB26 = "aa01ddd6" + "0603" + "0000" + "0c000080" + "07000000" + "53717561726500" + "00" + "ccc4"
	annexB27 = "aa01ddd6" + "0603" + "0000" + "22000080" + "07000000" + "53717561726500" + "01" +
		"0200" + "00" + "01" + "20bf0200" + "00" + "00" + "00" + "01" + "06000000" + "783e31303000" + "bbb3"
)

func standard(t *testing.T, flags byte, payload string, f Framing) (*Entity, *StandardBinary) {
	t.Helper()
	e, err := decodeCreate(t, flags, payload)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	b, err := e.DecodeStandard(f)
	if err != nil {
		t.Fatalf("standard: %v", err)
	}
	return e, b
}

func TestAnnexB(t *testing.T) {
	e, b := standard(t, 7, annexB22, Delimited)
	if !e.Invalid || e.Participant != nil || !reflect.DeepEqual(b, &StandardBinary{Participant: &ParticipantBinary{}}) || e.Domain != 0 {
		t.Fatalf("B.2.2: %+v %+v", e, b)
	}
	if string(e.Representation) != string(wire("020000800000")) {
		t.Fatalf("B.2.2 representation %x", e.Representation)
	}
	e, b = standard(t, 7, annexB23, Delimited)
	if !reflect.DeepEqual(b, &StandardBinary{Writer: &StandardWriter{TopicName: "Square"}}) || e.Parent != 0xbbb3 {
		t.Fatalf("B.2.3: %+v", b)
	}
	// The drawing pads the representation before publisher_id. Inside the
	// DHEADER extent, that octet is an appended member.
	_, b = standard(t, 7, annexB24, Delimited)
	want := &StandardBinary{
		Writer: &StandardWriter{TopicName: "Square", QoS: &StandardWriterQoS{
			EndpointQoS: EndpointQoS{Flags: 3, DeadlineMsec: ptr[uint32](120000)},
		}},
		Appended: []byte{0},
	}
	if !reflect.DeepEqual(b, want) {
		t.Fatalf("B.2.4: %+v %+v", b.Writer.QoS, b)
	}
	_, b = standard(t, 7, annexB26, Delimited)
	if !reflect.DeepEqual(b, &StandardBinary{Reader: &StandardReader{TopicName: "Square"}}) {
		t.Fatalf("B.2.6: %+v", b)
	}
	_, b = standard(t, 7, annexB27, Delimited)
	wantR := &StandardBinary{Reader: &StandardReader{TopicName: "Square", QoS: &StandardReaderQoS{
		EndpointQoS:        EndpointQoS{Flags: 2, DeadlineMsec: ptr[uint32](180000)},
		ContentBasedFilter: ptr("x>100"),
	}}}
	if !reflect.DeepEqual(b, wantR) {
		t.Fatalf("B.2.7: %+v", b.Reader.QoS)
	}
}

func TestStandardFramings(t *testing.T) {
	// The Annex A IDL: the APPENDABLE struct, DHEADER included, inside the
	// sequence<octet>. Big endian, with an appended member.
	e, b := standard(t, 0, "000a0015"+"0503"+"0000"+"00000012"+"0000000e"+"00000007"+"53717561726500"+"00"+"ffff"+"0013", Delimited)
	if !e.Invalid || !reflect.DeepEqual(b, &StandardBinary{Writer: &StandardWriter{TopicName: "Square"}, Appended: []byte{0xff, 0xff}}) {
		t.Fatalf("delimited: %+v", b)
	}
	if _, err := e.DecodeStandard(Bare); err == nil {
		t.Fatal("bare decoding of a delimited form")
	}

	// §7.7.3.1.3 is bare, and identical to the Micro XRCE-DDS form when
	// type_identifier is absent: only the driver can choose.
	e, b = standard(t, 1, topicSpec, Bare)
	if e.Invalid || e.Topic == nil || !reflect.DeepEqual(b, &StandardBinary{Topic: &StandardTopic{Name: "Squere", TypeReference: ptr("MyTypes::ShapeType")}}) {
		t.Fatalf("bare topic: %+v", b)
	}

	// An XTypes type_identifier is kept opaque, to the end of the extent.
	e, b = standard(t, 1, rebuild(topicSpec, "07000000"+"53717565726500"+"00"+"01"+"f10a0b"), Bare)
	if !e.Invalid || !reflect.DeepEqual(b, &StandardBinary{Topic: &StandardTopic{Name: "Squere", TypeIdentifier: []byte{0xf1, 0x0a, 0x0b}}}) {
		t.Fatalf("type identifier: %+v", b)
	}
	e, b = standard(t, 1, rebuild(topicSpec, "0b000000"+"05000000"+"6e616d6500"+"00"+"01"), Delimited)
	if !reflect.DeepEqual(b, &StandardBinary{Topic: &StandardTopic{Name: "name", TypeIdentifier: []byte{}}}) {
		t.Fatalf("empty type identifier: %+v", b)
	}

	// Publishers and participants are laid out as in Micro XRCE-DDS.
	_, b = standard(t, 1, publisherLE, Bare)
	if !reflect.DeepEqual(b.Group, mustCreate(t, 1, publisherLE).Group) {
		t.Fatalf("publisher: %+v", b.Group)
	}
	_, b = standard(t, 1, participantLE, Bare)
	if !reflect.DeepEqual(b.Participant, &ParticipantBinary{DomainReference: ptr("dom::lib"), QoSProfileReference: ptr("qos1")}) {
		t.Fatalf("participant: %+v", b)
	}
}

func TestStandardErrors(t *testing.T) {
	long := func(n int) string {
		return fmt.Sprintf("%02x%02x0000", (n+1)&0xff, (n+1)>>8) + strings.Repeat("61", n) + "00"
	}
	cases := map[string]struct {
		payload string
		f       Framing
	}{
		"xml":               {writerXML, Bare},
		"replier":           {replierLE, Bare},
		"requester":         {requesterLE, Delimited},
		"short DHEADER":     {rebuild(subscriberLE, "0000"), Delimited},
		"DHEADER too long":  {rebuild(subscriberLE, "03000000"+"0000"), Delimited},
		"DHEADER too short": {rebuild(writerLE, "0b000000"+"07000000"+"53717561726500"+"00"), Delimited},
		"name 257":          {rebuild(topicSpec, long(257)+"0000"), Bare},
		"reference 257":     {rebuild(topicSpec, long(1)+"01"+"00"+long(257)+"00"), Bare},
		"domain ref 129":    {rebuild(participantLE, "01000000"+long(129)+"00"), Bare},
		"qos ref 129":       {rebuild(participantLE, "00"+"01"+"0000"+long(129)), Bare},
		"boolean 2":         {rebuild(writerLE, "07000000"+"53717561726500"+"02"), Bare},
	}
	// Every truncation of the extent, with a matching DHEADER.
	for _, v := range []string{annexB23, annexB27} {
		members := v[24 : len(v)-4]
		for n := 0; n < len(members); n += 2 {
			cases[fmt.Sprintf("%s/%d", v[:12], n/2)] = struct {
				payload string
				f       Framing
			}{v[:16] + fmt.Sprintf("%02x000080", n/2) + members[:n] + v[len(v)-4:], Delimited}
		}
	}
	for name, c := range cases {
		e, err := decodeCreate(t, 1, c.payload)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if b, err := e.DecodeStandard(c.f); err == nil || !errors.Is(err, ErrMalformed) || b != nil {
			t.Fatalf("%s: %+v, %v", name, b, err)
		}
	}
	// Bounds are inclusive.
	e, err := decodeCreate(t, 1, rebuild(topicSpec, long(256)+"0000"))
	if err != nil {
		t.Fatal(err)
	}
	if b, err := e.DecodeStandard(Bare); err != nil || len(b.Topic.Name) != 256 {
		t.Fatalf("name 256: %v", err)
	}
	if _, err := (&Entity{Kind: Topic, Format: Binary}).DecodeStandard(Bare); err == nil {
		t.Fatal("decoded an entity without a byte order")
	}
}
