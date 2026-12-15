package xrce

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func wantInfo(state SampleState, seq *uint32, ms *int) SampleInfo {
	i := SampleInfo{State: state}
	if seq != nil {
		i.HasSequence, i.Sequence = true, *seq
	}
	if ms != nil {
		i.HasSessionTime, i.SessionTime = true, time.Duration(*ms)*time.Millisecond
	}
	return i
}

func wantSeq(v uint32) *uint32 { return &v }
func wantMS(v int) *int        { return &v }

// WRITE_DATA submessages from Annex B.3 for writer {0x44, 0x05} and request
// {0xAA, 0x01}, with these errata corrected: submessageLength in B.3.2-B.3.4
// (stated as 6 and 13), and the B.3.2 values, whose bytes encode 20, 17, 26
// and 36. B.3.3 leaves the time offset open; 1500 ms is used. The SAMPLE_SEQ
// and PACKED_SAMPLES vectors are derived from the IDL in Annex A. Each has a
// little and a big endian encoding.
var writeVectors = []struct {
	name    string
	le, be  string
	format  DataFormat
	size    Sizer
	offsets []int // payload offsets passed to the sizer
	want    []Sample
}{{
	name:    "B.3.1 single sample",
	le:      "07010600" + "aa014405" + "1900",
	be:      "07000600" + "aa014405" + "0019",
	format:  FormatData,
	size:    FixedSize(2),
	offsets: []int{4},
	want:    []Sample{{Data: []byte{0x19, 0}}},
}, {
	name:    "B.3.2 data sequence",
	le:      "07091000" + "aa014405" + "04000000" + "1400" + "1100" + "1a00" + "2400",
	be:      "07081000" + "aa014405" + "00000004" + "0014" + "0011" + "001a" + "0024",
	format:  FormatDataSeq,
	size:    FixedSize(2),
	offsets: []int{8, 10, 12, 14},
	want:    []Sample{{Data: []byte{20, 0}}, {Data: []byte{17, 0}}, {Data: []byte{26, 0}}, {Data: []byte{36, 0}}},
}, {
	name:    "B.3.3 timestamp",
	le:      "07030e00" + "aa014405" + "00020000" + "dc050000" + "1900",
	be:      "07020e00" + "aa014405" + "00020000" + "000005dc" + "0019",
	format:  FormatSample,
	size:    FixedSize(2),
	offsets: []int{12},
	want:    []Sample{{Info: wantInfo(0, nil, wantMS(1500)), Data: []byte{0x19, 0}}},
}, {
	name:    "B.3.4 disposed",
	le:      "07030c00" + "aa014405" + "0200" + "112233641900",
	be:      "07020c00" + "aa014405" + "0200" + "112233640019",
	format:  FormatSample,
	size:    FixedSize(6),
	offsets: []int{6},
	want:    []Sample{{Info: wantInfo(StateDisposed, nil, nil), Data: []byte{0x11, 0x22, 0x33, 0x64, 0x19, 0}}},
}, {
	// Info detail SEQN_TIMS then SEQNUM. Each info aligns its detail.
	name: "sample sequence",
	le: "070b1e00" + "aa014405" + "02000000" + "04030000" + "07000000" + "e8030000" + "1400" +
		"0001" + "08000000" + "1100",
	be: "070a1e00" + "aa014405" + "00000002" + "04030000" + "00000007" + "000003e8" + "0014" +
		"0001" + "00000008" + "0011",
	format:  FormatSampleSeq,
	size:    FixedSize(2),
	offsets: []int{20, 28},
	want: []Sample{
		{Info: wantInfo(StateViewNew, wantSeq(7), wantMS(1000)), Data: []byte{20, 0}},
		{Info: wantInfo(0, wantSeq(8), nil), Data: []byte{17, 0}},
	},
}, {
	// Deltas in deciseconds; the last sample disposes its instance.
	name: "packed samples",
	le: "070f2600" + "aa014405" + "00030000" + "64000000" + "88130000" + "03000000" +
		"00000000" + "1400" + "00010a00" + "1100" + "02021400" + "1a00",
	be: "070e2600" + "aa014405" + "00030000" + "00000064" + "00001388" + "00000003" +
		"00000000" + "0014" + "0001000a" + "0011" + "02020014" + "001a",
	format:  FormatPackedSamples,
	size:    FixedSize(2),
	offsets: []int{24, 30, 36},
	want: []Sample{
		{Info: wantInfo(0, wantSeq(100), wantMS(5000)), Data: []byte{20, 0}},
		{Info: wantInfo(0, wantSeq(101), wantMS(6000)), Data: []byte{17, 0}},
		{Info: wantInfo(StateDisposed, wantSeq(102), wantMS(7000)), Data: []byte{26, 0}},
	},
}, {
	// One-octet samples: the second delta is padded to align its time
	// delta, and its sequence number wraps. The base has no time.
	name:    "packed odd alignment",
	le:      "070f1b00" + "aa014405" + "0001" + "0000" + "ffffffff" + "02000000" + "0000" + "0000" + "61" + "0102" + "00" + "0000" + "62",
	be:      "070e1b00" + "aa014405" + "0001" + "0000" + "ffffffff" + "00000002" + "0000" + "0000" + "61" + "0102" + "00" + "0000" + "62",
	format:  FormatPackedSamples,
	size:    FixedSize(1),
	offsets: []int{20, 26},
	want: []Sample{
		{Info: wantInfo(0, wantSeq(0xffffffff), nil), Data: []byte{'a'}},
		{Info: wantInfo(StateUnregistered, wantSeq(1), nil), Data: []byte{'b'}},
	},
}}

func TestWriteVectors(t *testing.T) {
	for _, v := range writeVectors {
		for _, order := range []binary.ByteOrder{little, big} {
			sub := v.le
			if order == big {
				sub = v.be
			}
			t.Run(fmt.Sprintf("%s/%v", v.name, order), func(t *testing.T) {
				for _, stream := range []string{"81010000", "81800000"} {
					s := openSession(t)
					out := receive(t, s, stream+sub)
					if len(out.Requests) != 1 {
						t.Fatal(out)
					}
					r := out.Requests[0]
					w := r.Write
					if r.Kind != WriteData || r.ID != 0xaa01 || r.Object != 0x4405 || r.Order != order || w == nil || w.Format != v.format || w.Order != order {
						t.Fatalf("request %+v, write %+v", r, w)
					}
					if (v.format == FormatData) != (r.Data != nil) || r.Data != nil && !bytes.Equal(r.Data, w.Bytes) {
						t.Fatalf("Data %x for format %#x", r.Data, v.format)
					}
					var offsets []int
					got, err := w.Samples(func(b []byte, offset int, o binary.ByteOrder) (int, error) {
						if o != order {
							t.Fatalf("sizer order %v", o)
						}
						offsets = append(offsets, offset)
						return v.size(b, offset, o)
					})
					want := v.want
					if order == big {
						want = bigEndianSamples(want)
					}
					if err != nil || !reflect.DeepEqual(got, want) || !reflect.DeepEqual(offsets, v.offsets) {
						t.Fatalf("samples %+v, %v, sizer offsets %v\nwant %+v, offsets %v", got, err, offsets, want, v.offsets)
					}
					// Without a sizer only a single sample can be delimited.
					got, err = w.Samples(nil)
					if len(want) > 1 && !errors.Is(err, ErrUnsized) || len(want) == 1 && (err != nil || !reflect.DeepEqual(got, want)) {
						t.Fatalf("without sizer: %+v, %v", got, err)
					}
				}
			})
		}
	}
}

// The big endian vectors end each sample with the same short in big endian.
func bigEndianSamples(samples []Sample) []Sample {
	out := make([]Sample, len(samples))
	for i, s := range samples {
		out[i] = s
		if n := len(s.Data); n >= 2 {
			d := bytes.Clone(s.Data)
			d[n-2], d[n-1] = d[n-1], d[n-2]
			out[i].Data = d
		}
	}
	return out
}

func TestSamplesMalformed(t *testing.T) {
	sentinel := errors.New("sentinel")
	fixed := func(n int, err error) Sizer {
		return func([]byte, int, binary.ByteOrder) (int, error) { return n, err }
	}
	for i, c := range []struct {
		format DataFormat
		hex    string
		size   Sizer
		want   error
	}{
		{0x04, "", nil, ErrMalformed}, // not in Table 11
		{0x06, "00000000", nil, ErrMalformed},
		{0x0c, "00000000", nil, ErrMalformed},
		{FormatSample, "", nil, ErrMalformed},
		{FormatSample, "00", nil, ErrMalformed},
		{FormatSample, "1000", nil, ErrMalformed}, // undefined state bit
		{FormatSample, "0004", nil, ErrMalformed}, // undefined info detail
		{FormatSample, "000100", nil, ErrMalformed},
		{FormatSample, "0001000001", nil, ErrMalformed},
		{FormatSample, "000300000100000002", nil, ErrMalformed},
		{FormatDataSeq, "", nil, ErrMalformed},
		{FormatDataSeq, "010000", nil, ErrMalformed},
		{FormatDataSeq, "ffffffff", nil, ErrMalformed},
		{FormatDataSeq, "04000000aabb", FixedSize(1), ErrMalformed}, // longer than its data
		{FormatDataSeq, "00000000aa", nil, ErrMalformed},            // trailing after empty sequence
		{FormatDataSeq, "02000000aabb", nil, ErrUnsized},
		{FormatDataSeq, "02000000aabb", FixedSize(3), ErrMalformed},
		{FormatDataSeq, "02000000aabb", fixed(3, nil), ErrMalformed},
		{FormatDataSeq, "02000000aabb", fixed(-1, nil), ErrMalformed},
		{FormatDataSeq, "02000000aabb", fixed(0, sentinel), sentinel},
		{FormatSampleSeq, "01000000", nil, ErrMalformed},
		{FormatSampleSeq, "020000000000", FixedSize(0), ErrMalformed},
		{FormatSampleSeq, "02000000000000", nil, ErrUnsized},
		{FormatSampleSeq, "02000000" + "0000" + "aa" + "0001", FixedSize(1), ErrMalformed},
		{FormatPackedSamples, "0000", nil, ErrMalformed},
		{FormatPackedSamples, "000000000100000000", nil, ErrMalformed},
		{FormatPackedSamples, "0000000001000000" + "00010000", nil, ErrMalformed}, // sequence delta, no base
		{FormatPackedSamples, "0000000001000000" + "00000100", nil, ErrMalformed}, // time delta, no base
		{FormatPackedSamples, "0000000001000000" + "20000000", nil, ErrMalformed}, // undefined state bit
		{FormatPackedSamples, "0000000002000000" + "00000000" + "aa", nil, ErrUnsized},

		// A sizer also delimits the last sample, which must end the data:
		// truncated or overlong final samples are errors in every format.
		{FormatData, "aa", FixedSize(2), ErrMalformed},
		{FormatData, "aabbcc", FixedSize(2), ErrMalformed},
		{FormatData, "aabb", fixed(0, sentinel), sentinel},
		{FormatSample, "0000aa", FixedSize(2), ErrMalformed},
		{FormatSample, "0000aabbcc", FixedSize(2), ErrMalformed},
		{FormatDataSeq, "01000000", FixedSize(2), ErrMalformed},
		{FormatDataSeq, "02000000aabbcc", FixedSize(2), ErrMalformed},
		{FormatDataSeq, "02000000aabbccddee", FixedSize(2), ErrMalformed},
		{FormatSampleSeq, "02000000" + "0000aabb" + "0000cc", FixedSize(2), ErrMalformed},
		{FormatSampleSeq, "02000000" + "0000aabb" + "0000ccddee", FixedSize(2), ErrMalformed},
		{FormatPackedSamples, "0000000002000000" + "00000000aabb" + "00000000cc", FixedSize(2), ErrMalformed},
		{FormatPackedSamples, "0000000002000000" + "00000000aabb" + "00000000ccddee", FixedSize(2), ErrMalformed},
	} {
		d := DataRepresentation{Format: c.format, Order: little, Bytes: wire(c.hex)}
		got, err := d.Samples(c.size)
		if !errors.Is(err, c.want) || got != nil {
			t.Errorf("case %d: %+v, %v; want %v", i, got, err, c.want)
		}
		if c.want != ErrUnsized && errors.Is(err, ErrUnsized) {
			t.Errorf("case %d: unsized and malformed", i)
		}
	}
}

// Empty sequences are valid. Without a sizer, a single sample runs to the
// end of the representation.
func TestSamplesUnsizedLast(t *testing.T) {
	for _, c := range []struct {
		format DataFormat
		hex    string
		n      int
	}{
		{FormatDataSeq, "00000000", 0},
		{FormatSampleSeq, "00000000", 0},
		{FormatPackedSamples, "0000000000000000", 0},
		{FormatData, "", 1},
		{FormatDataSeq, "01000000", 1},
		{FormatSample, "0000aabbcc", 1},
		{FormatSampleSeq, "01000000" + "0000aabbcc", 1},
		{FormatPackedSamples, "0000000001000000" + "00000000aabbcc", 1},
	} {
		d := DataRepresentation{Format: c.format, Order: little, Bytes: wire(c.hex)}
		got, err := d.Samples(nil)
		if err != nil || len(got) != c.n || c.n == 1 && !bytes.HasSuffix(d.Bytes, got[0].Data) {
			t.Fatalf("%#x %s: %+v, %v", c.format, c.hex, got, err)
		}
	}
}

// Samples alias the request's own copy of the datagram and cannot grow
// into each other.
func TestSamplesOwnership(t *testing.T) {
	s := openSession(t)
	p := wire("81010000" + writeVectors[1].le)
	out, err := s.Receive(now, p)
	if err != nil {
		t.Fatal(err)
	}
	clear(p)
	got, err := out.Requests[0].Write.Samples(FixedSize(2))
	if err != nil {
		t.Fatal(err)
	}
	_ = append(got[0].Data, 0xff)
	if !bytes.Equal(got[0].Data, []byte{20, 0}) || !bytes.Equal(got[1].Data, []byte{17, 0}) {
		t.Fatalf("samples %+v", got)
	}
}

// A compound write reaches the driver whole even when fragmented across
// reliable messages that arrive out of order.
func TestFragmentedPackedWrite(t *testing.T) {
	v := writeVectors[5]
	for _, sub := range []string{v.le, v.be} {
		s := openSession(t)
		m := wire(sub)
		chunks := [][]byte{m[:7], m[7:20], m[20:]}
		frag := func(seq int) string {
			flags := byte(1)
			if seq == len(chunks)-1 {
				flags |= 2
			}
			h := []byte{0x81, 0x80, byte(seq), 0, fragment, flags, byte(len(chunks[seq])), 0}
			return fmt.Sprintf("%x", append(h, chunks[seq]...))
		}
		if len(receive(t, s, frag(2)).Requests)+len(receive(t, s, frag(1)).Requests) != 0 {
			t.Fatal("early delivery")
		}
		out := receive(t, s, frag(0))
		if len(out.Requests) != 1 {
			t.Fatal(out)
		}
		w := out.Requests[0].Write
		got, err := w.Samples(FixedSize(2))
		want := v.want
		if w.Order == big {
			want = bigEndianSamples(want)
		}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%+v, %v", got, err)
		}
	}
}

func FuzzSamples(f *testing.F) {
	for _, v := range writeVectors {
		for _, sub := range []string{v.le, v.be} {
			b := wire(sub)
			f.Add(b[1], b[8:], 2)
		}
	}
	f.Fuzz(func(t *testing.T, flags byte, p []byte, n int) {
		d := DataRepresentation{Format: DataFormat(flags & 0x0e), Order: little, Bytes: p}
		if flags&1 == 0 {
			d.Order = big
		}
		before := bytes.Clone(p)
		for _, size := range []Sizer{nil, FixedSize(n & 7)} {
			got, err := d.Samples(size)
			if !bytes.Equal(p, before) {
				t.Fatal("input mutated")
			}
			if err != nil && got != nil {
				t.Fatal("partial result")
			}
			total := 0
			for _, s := range got {
				total += len(s.Data)
				if size != nil && len(s.Data) != n&7 {
					t.Fatal("sample not sized", len(s.Data))
				}
				if s.Info.State&^(StateUnregistered|StateDisposed|StateViewNew|StateRead) != 0 {
					t.Fatal("undefined state", s.Info.State)
				}
			}
			if total > len(p) {
				t.Fatal("samples exceed the representation")
			}
			if size != nil && len(got) > 0 && !bytes.HasSuffix(p, got[len(got)-1].Data) {
				t.Fatal("last sample does not end the representation")
			}
		}
	})
}
