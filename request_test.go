package xrce

import (
	"bytes"
	"testing"
)

// One datagram from xrce-test-client publish, including CDR alignment.
const setup = "81800000" +
	"01056000000a001101020000510000003c6464733e3c7061727469636970616e743e3c727470733e" +
	"3c6e616d653e787263655f746573745f636c69656e743c2f6e616d653e3c2f727470733e3c2f7061" +
	"727469636970616e743e3c2f6464733e0000000001054600000b0012020300003800000012000000" +
	"72742f787263655f676f2f73616d706c650000011c000000787263655f676f3a3a6d73673a3a6464" +
	"735f3a3a53616d706c655f000011000001051000000c001303030000020000000000001101051c00" +
	"000d0015050300000e00000000120100020001780100000000000013"

func TestClientOperations(t *testing.T) {
	s := openSession(t)
	out := receive(t, s, "81010000"+setup[8:])
	if len(out.Requests) != 4 {
		t.Fatalf("requests: %+v", out)
	}
	for i, r := range out.Requests {
		if r.Kind != Create || !r.Entity.Replace || r.Entity.Reuse || r.ID != uint16(10+i) {
			t.Fatalf("operation %d: %+v", i, r)
		}
	}
	a, b, c, d := out.Requests[0].Entity, out.Requests[1].Entity, out.Requests[2].Entity, out.Requests[3].Entity
	if a.Domain != 0 || !bytes.Contains(a.Representation, []byte("xrce_test_client")) || b.Parent != 0x11 || b.TopicName != "rt/xrce_go/sample" || b.TypeName != "xrce_go::msg::dds_::Sample_" || c.Parent != 0x11 || d.Parent != 0x13 || d.TopicID != 0x12 {
		t.Fatalf("entities: %+v %+v %+v %+v", a, b, c, d)
	}
}

func TestBestEffortDelivery(t *testing.T) {
	s := openSession(t)
	const sample = "0701070000120015aabbcc"
	b := wire("81010500" + sample)
	out, err := s.Receive(now, b)
	clear(b)
	if err != nil || len(out.Requests) != 1 {
		t.Fatalf("sample: %+v, %v", out, err)
	}
	r := out.Requests[0]
	if r.Kind != WriteData || r.Object != 0x15 || !r.ReceivedAt.Equal(now) || !bytes.Equal(r.Data, wire("aabbcc")) {
		t.Fatal(r)
	}
	for _, seq := range []string{"0500", "0400"} {
		if len(receive(t, s, "8101"+seq+sample).Requests) != 0 {
			t.Fatal("duplicate or late sample")
		}
	}
	if len(receive(t, s, "81020000"+sample).Requests) != 1 {
		t.Fatal("another stream was affected")
	}
	if _, err := s.Receive(now, wire("81010600"+sample+"0007010100")); err == nil {
		t.Fatal("accepted truncated second submessage")
	}
	if len(receive(t, s, "81010600"+sample).Requests) != 1 {
		t.Fatal("malformed datagram advanced stream")
	}
}

func TestReadAndDelete(t *testing.T) {
	s := openSession(t)
	out := receive(t, s, "8101000008011000001200160100000102000300040005000301040000130018")
	if len(out.Requests) != 2 {
		t.Fatal(out)
	}
	r, d := out.Requests[0], out.Requests[1]
	if r.Kind != ReadData || r.Read.Stream != 1 || *r.Read.Control != (DeliveryControl{2, 3, 4, 5}) || d.Kind != Delete || d.Object != 0x18 {
		t.Fatal(out)
	}
}
