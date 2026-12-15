package xrce

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"
)

// DataFormat selects the representation of written data, from bits 1 to 3
// of the WRITE_DATA flags (DDS-XRCE 1.0 §8.3.5.8.1, Table 11).
type DataFormat byte

const (
	FormatData          DataFormat = 0x00 // one SampleData
	FormatSample        DataFormat = 0x02 // one Sample: SampleInfo and SampleData
	FormatDataSeq       DataFormat = 0x08 // sequence<SampleData>
	FormatSampleSeq     DataFormat = 0x0a // sequence<Sample>
	FormatPackedSamples DataFormat = 0x0e // PackedSamples: a base SampleInfo and deltas
)

// DataRepresentation is the undecoded data of a WRITE_DATA request (§7.7.2).
// Bytes follows the request and object IDs, so it starts four octets into the
// CDR payload; its 2- and 4-octet alignment is that of the payload. Format
// may be a value outside Table 11, which [DataRepresentation.Samples] rejects.
type DataRepresentation struct {
	Format DataFormat
	Order  binary.ByteOrder
	Bytes  []byte
}

// A Sizer returns the length of the serialized sample at the start of b,
// which runs to the end of the representation. The XCDR serialized data of
// a sample carries no length (§7.7.1), so only its data type determines
// where it ends. offset is the position of b[0] in the WRITE_DATA payload,
// counting from the request ID, should the type's alignment depend on it.
// The payload is 4-aligned within the message. order is the payload's
// byte order. A Sizer must not retain or modify b.
type Sizer func(b []byte, offset int, order binary.ByteOrder) (int, error)

// FixedSize returns a Sizer for a data type whose serialized size is always
// n octets, whatever its content and alignment.
func FixedSize(n int) Sizer {
	return func(b []byte, _ int, _ binary.ByteOrder) (int, error) {
		if n < 0 || len(b) < n {
			return 0, fmt.Errorf("%w: %d-octet sample in %d octets", ErrMalformed, n, len(b))
		}
		return n, nil
	}
}

// ErrUnsized means a representation holds more than one sample and no
// [Sizer] was supplied to find where they end.
var ErrUnsized = errors.New("xrce: sample boundary needs a Sizer for the data type")

// SampleState is the SampleInfoFlags bitmask. Zero is a live instance.
type SampleState byte

const (
	StateUnregistered SampleState = 1 << iota // the writer unregistered the instance
	StateDisposed                             // the writer disposed of the instance
	StateViewNew                              // VIEW_STATE_NEW
	StateRead                                 // SAMPLE_STATE_READ
)

// SampleInfo is the information accompanying a sample in the FormatSample,
// FormatSampleSeq and FormatPackedSamples formats. The zero value describes
// a live sample without a sequence number or time.
type SampleInfo struct {
	State          SampleState
	HasSequence    bool
	Sequence       uint32
	HasSessionTime bool
	// SessionTime is the session_time_offset: milliseconds since the
	// client's session timestamp, which the Micro XRCE-DDS handshake omits.
	SessionTime time.Duration
}

// Sample is one written sample. Data is its XCDR serialized value, without
// an encapsulation header, in the representation's byte order.
type Sample struct {
	Info SampleInfo
	Data []byte
}

// Samples decodes the representation into its samples, in order. Each
// Data aliases Bytes, with capacity limited to its length.
//
// With size, Samples sizes every sample and the last must end exactly at
// the end of Bytes, so truncated or trailing data is an error. Without size,
// the last sample runs to the end of Bytes, and any earlier sample makes
// Samples return [ErrUnsized]. Invalid input, including an unknown format, an undefined state bit or a
// packed delta for a field that the base SampleInfo omits, returns an error
// wrapping [ErrMalformed]; [Status] InvalidData is the matching result.
// Errors from size are wrapped. On error, Samples returns no samples.
//
// A disposed or unregistered sample is a request to dispose of or
// unregister its instance (§7.8.4.1), not a value to write. A packed sample
// adds the deltas to the base sequence number, modulo 2³², and time.
func (d *DataRepresentation) Samples(size Sizer) ([]Sample, error) {
	r := &sampleDecoder{b: d.Bytes, order: d.Order}
	var base SampleInfo
	n := 1
	switch d.Format {
	case FormatData, FormatSample:
	case FormatDataSeq, FormatSampleSeq:
		n = r.count()
	case FormatPackedSamples:
		base = r.info()
		n = r.count()
	default:
		return nil, fmt.Errorf("%w: data format %#x", ErrMalformed, byte(d.Format))
	}
	var out []Sample
	for i := 0; i < n && r.err == nil; i++ {
		var s Sample
		switch d.Format {
		case FormatSample, FormatSampleSeq:
			s.Info = r.info()
		case FormatPackedSamples:
			s.Info = r.delta(base)
		}
		s.Data = r.data(size, i, i == n-1)
		out = append(out, s)
	}
	if r.err == nil && n == 0 && r.pos != len(r.b) {
		r.fail()
	}
	if r.err != nil {
		return nil, r.err
	}
	return out, nil
}

// sampleDecoder decodes CDR from b. Positions in b have the payload's alignment.
type sampleDecoder struct {
	b     []byte
	order binary.ByteOrder
	pos   int
	err   error
}

func (r *sampleDecoder) fail() {
	if r.err == nil {
		r.err = fmt.Errorf("%w: data representation truncated or invalid at octet %d", ErrMalformed, r.pos)
	}
}

// next returns n octets, aligned to n.
func (r *sampleDecoder) next(n int) []byte {
	if r.err != nil {
		return nil
	}
	r.pos = (r.pos + n - 1) &^ (n - 1)
	if len(r.b)-r.pos < n {
		r.fail()
		return nil
	}
	r.pos += n
	return r.b[r.pos-n : r.pos]
}

func (r *sampleDecoder) octet() byte {
	if b := r.next(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *sampleDecoder) u16() uint16 {
	if b := r.next(2); b != nil {
		return r.order.Uint16(b)
	}
	return 0
}

func (r *sampleDecoder) u32() uint32 {
	if b := r.next(4); b != nil {
		return r.order.Uint32(b)
	}
	return 0
}

// count reads a sequence length. Every element but the last occupies at
// least one octet, which bounds the work done for a forged length.
func (r *sampleDecoder) count() int {
	n := r.u32()
	if r.err == nil && uint64(n) > uint64(len(r.b)-r.pos)+1 {
		r.fail()
	}
	return int(n)
}

func (r *sampleDecoder) state() SampleState {
	s := SampleState(r.octet())
	if s&^(StateUnregistered|StateDisposed|StateViewNew|StateRead) != 0 {
		r.fail()
	}
	return s
}

// info reads a SampleInfo: the state and a SampleInfoDetail union.
func (r *sampleDecoder) info() SampleInfo {
	i := SampleInfo{State: r.state()}
	detail := r.octet()
	if detail > 3 {
		r.fail()
	}
	if detail&1 != 0 { // FORMAT_SEQNUM or FORMAT_SEQN_TIMS
		i.HasSequence, i.Sequence = true, r.u32()
	}
	if detail&2 != 0 { // FORMAT_TIMESTAMP or FORMAT_SEQN_TIMS
		i.HasSessionTime, i.SessionTime = true, time.Duration(r.u32())*time.Millisecond
	}
	return i
}

// delta reads a SampleInfoDelta and applies it to base (§7.7.2, Table 1).
func (r *sampleDecoder) delta(base SampleInfo) SampleInfo {
	i := base
	i.State = r.state()
	seq := r.octet()
	deci := r.u16()
	if seq != 0 && !base.HasSequence || deci != 0 && !base.HasSessionTime {
		r.fail()
	}
	i.Sequence += uint32(seq)
	i.SessionTime += time.Duration(deci) * 100 * time.Millisecond
	return i
}

// data reads a SampleData. With size, the last must end the representation.
func (r *sampleDecoder) data(size Sizer, index int, last bool) []byte {
	if r.err != nil {
		return nil
	}
	rest := r.b[r.pos:]
	n := len(rest)
	if size == nil && !last {
		r.err = ErrUnsized
		return nil
	}
	if size != nil {
		var err error
		n, err = size(rest, 4+r.pos, r.order)
		if err != nil {
			r.err = fmt.Errorf("xrce: size of sample %d: %w", index, err)
			return nil
		}
		if n < 0 || n > len(rest) || last && n != len(rest) {
			r.err = fmt.Errorf("%w: sample %d of %d octets where %d remain", ErrMalformed, index, n, len(rest))
			return nil
		}
	}
	r.pos += n
	return rest[:n:n]
}
