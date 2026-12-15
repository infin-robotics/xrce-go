package xrce

import (
	"errors"
	"reflect"
	"testing"
)

// CREATE_CLIENT from a Micro XRCE-DDS client built with
// UCLIENT_PROFILE_SHARED_MEMORY. The client declares a 16-octet payload but
// sends the whole representation: properties, then its MTU.
const helloProps = "80000000" + "00011000" + "58524345" + "0100" + "010f" + "12345678" + "81" + "01" +
	"0000" + "01000000" + // pad, one property
	"07000000" + "7578725f736d00" + "00" + // "uxr_sm", pad
	"02000000" + "3100" + // "1"
	"fc01" // MTU 508

// The same representation with a submessage length that covers it.
var helloPropsFramed = helloProps[:12] + "2800" + helloProps[16:]

const accepted = "8100000004010b000000585243450100000000"

func admission(t *testing.T, s *Session, p string) *Admission {
	t.Helper()
	out := receive(t, s, p)
	if out.Admission == nil || len(out.Packets) != 0 || len(out.Requests) != 0 || out.Change != Unchanged {
		t.Fatalf("batch: %+v", out)
	}
	return out.Admission
}

func TestAdmission(t *testing.T) {
	for _, p := range []string{helloProps, helloPropsFramed} {
		var s Session
		a := admission(t, &s, p)
		if a.Client != (Client{Key: 0x12345678, ID: 0x81, MTU: 508}) || a.Vendor != [2]byte{1, 0x0f} ||
			!reflect.DeepEqual(a.Properties, []Property{{"uxr_sm", "1"}}) || s.Client().ID != 0 {
			t.Fatalf("admission: %+v, session %+v", a, s.Client())
		}
		out, err := s.Admit(a, OK)
		if err != nil || out.Change != Started || s.Client() != a.Client {
			t.Fatalf("admit: %+v %v", out, err)
		}
		wantPacket(t, out, accepted)
		if _, err := s.Admit(a, OK); !errors.Is(err, ErrRequest) {
			t.Fatalf("second answer: %v", err)
		}
		// A retry needs consent again, but keeps the session's streams.
		out, err = s.Admit(admission(t, &s, p), OK)
		if err != nil || out.Change != Unchanged {
			t.Fatalf("retry: %+v %v", out, err)
		}
		wantPacket(t, out, accepted)
	}
}

func TestAdmissionRefused(t *testing.T) {
	var s Session
	a := admission(t, &s, helloProps)
	out, err := s.Admit(a, Denied)
	if err != nil || out.Change != Unchanged || s.Client().ID != 0 {
		t.Fatalf("refused: %+v %v", out, err)
	}
	wantPacket(t, out, "8100000004010b008300585243450100000000")

	// Answers belong to the session that received the request.
	var other Session
	if _, err := other.Admit(admission(t, &s, helloProps), OK); !errors.Is(err, ErrRequest) {
		t.Fatalf("foreign admission: %v", err)
	}
	if _, err := s.Admit(nil, OK); !errors.Is(err, ErrRequest) {
		t.Fatalf("nil admission: %v", err)
	}

	// Refusals need no consent.
	bad := wire(helloProps)
	bad[8] = 'Y'
	out, err = s.Receive(now, bad)
	if err != nil || out.Admission != nil {
		t.Fatalf("bad cookie: %+v %v", out, err)
	}
	wantPacket(t, out, "8100000004010b008500585243450100000000")

	// Another key cannot take over an active session, before or after consent.
	s2 := openSession(t)
	pending := admission(t, s2, helloProps)
	foreign := wire(helloProps)
	foreign[16] = 0xaa
	out = receive(t, s2, "8000000000011000585243450100010f"+"aa345678"+"8200fc01")
	wantPacket(t, out, "8200000004010b008300585243450100000000")
	if out, err := s2.Receive(now, foreign); err != nil || out.Admission != nil || out.Packets[0][8] != byte(Denied) {
		t.Fatalf("foreign key: %+v %v", out, err)
	}
	*s2 = Session{}
	receive(t, s2, "8000000000011000585243450100010f"+"aa345678"+"8200fc01")
	out, err = s2.Admit(pending, OK)
	if err != nil || out.Change != Unchanged || s2.Client().Key != 0xaa345678 || out.Packets[0][8] != byte(Denied) {
		t.Fatalf("stale consent: %+v %v", out, err)
	}
}

func TestEmptyPropertiesNeedNoConsent(t *testing.T) {
	var s Session
	out := receive(t, &s, "80000000"+"00011600"+"58524345"+"0100"+"010f"+"12345678"+"81"+"01"+"0000"+"00000000"+"fc01")
	if out.Admission != nil || out.Change != Started || s.Client().MTU != 508 {
		t.Fatalf("empty properties: %+v", out)
	}
	wantPacket(t, out, accepted)
}

func TestMalformedProperties(t *testing.T) {
	cases := map[string]string{
		"properties flag 2": helloProps[:42] + "02" + helloProps[44:],
		"trailing octet":    helloProps + "00",
		"framed trailing":   helloProps[:12] + "2900" + helloProps[16:] + "00",
		"huge count":        helloProps[:48] + "ffffffff" + helloProps[56:],
		"no NUL":            helloProps[:76] + "73" + helloProps[78:],
		"truncated value":   helloPropsFramed[:12] + "2500" + helloPropsFramed[16:len(helloPropsFramed)-6],
		"odd MTU":           helloPropsFramed[:12] + "2700" + helloPropsFramed[16:len(helloPropsFramed)-2],
	}
	// Every truncation of the Micro XRCE-DDS form past the declared length.
	for n := 48; n < len(helloProps); n += 2 {
		cases[helloProps[:n]] = helloProps[:n]
	}
	for name, p := range cases {
		var s Session
		if out, err := s.Receive(now, wire(p)); !errors.Is(err, ErrMalformed) || out.Admission != nil {
			t.Fatalf("%s: %+v, %v", name, out, err)
		}
	}
	// The representation may end after the properties, without an MTU.
	var s Session
	a := admission(t, &s, helloPropsFramed[:12]+"2600"+helloPropsFramed[16:len(helloPropsFramed)-4])
	if a.Client.MTU != 0 || len(a.Properties) != 1 {
		t.Fatalf("no MTU: %+v", a)
	}
}
