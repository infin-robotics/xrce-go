package xrce

import (
	"bytes"
	"errors"
	"time"
)

// Status is the XRCE result of an operation, distinct from stream receipt.
type Status byte

const (
	OK               Status = 0
	OKMatched        Status = 1
	DDSError         Status = 0x80
	Mismatch         Status = 0x81
	AlreadyExists    Status = 0x82
	Denied           Status = 0x83
	UnknownReference Status = 0x84
	InvalidData      Status = 0x85
	Incompatible     Status = 0x86
	Resources        Status = 0x87
)

var (
	// ErrWindowFull means all 16 reliable reply slots are awaiting acknowledgement.
	ErrWindowFull = errors.New("xrce: reliable output window full")
	// ErrRequest indicates a foreign, expired or already completed request.
	ErrRequest = errors.New("xrce: invalid, stale or completed request")
)

// Copies of a Request share this single-use receipt. A new handshake
// after teardown gets a distinct identity even when the key is reused.
type receipt struct {
	client     *Client
	id, object uint16
	stream     byte
	kind       Operation
}

// Replies use the two built-in output streams, independent of the client's
// input stream numbers. Only the reliable stream needs a history.
type sender struct {
	best    uint16
	first   uint16
	history [][]byte
	due     time.Time
}

const heartbeatPeriod = 100 * time.Millisecond

// Complete reports the driver's result and returns the STATUS packet to send.
// A successful read returns a nil packet: its reply is DATA, which this
// package does not send. Every other result, including a successful write,
// gets a status. Use [Session.Release] to omit one deliberately.
// On ErrWindowFull, keep the result and retry after processing an ACKNACK;
// do not execute the operation again. Other errors invalidate the request.
func (s *Session) Complete(now time.Time, r Request, result Status) ([]byte, error) {
	t, err := s.receiptOf(r)
	if err != nil {
		return nil, err
	}
	if t.kind == ReadData && result == OK {
		t.client = nil
		return nil, nil
	}
	var payload [6]byte
	big.PutUint16(payload[:], t.id)
	big.PutUint16(payload[2:], t.object)
	payload[4] = byte(result)
	h := s.client.header()
	tx := &s.output
	if t.stream < 0x80 && t.kind != ReadData {
		h.stream, h.seq = 1, tx.best
		tx.best++
		t.client = nil
		return h.packet(status, payload[:]), nil
	}
	if len(tx.history) == window {
		return nil, ErrWindowFull
	}
	h.stream, h.seq = 0x80, tx.first+uint16(len(tx.history))
	packet := h.packet(status, payload[:])
	if len(tx.history) == 0 {
		tx.due = now.Add(heartbeatPeriod)
	}
	tx.history = append(tx.history, bytes.Clone(packet))
	t.client = nil
	return packet, nil
}

// Release retires r without a status, for a driver that deliberately leaves
// it unanswered, such as successful best-effort writes on a high-rate path.
// The client learns nothing of the result. Release uses no output sequence
// number, so it cannot fail with ErrWindowFull.
func (s *Session) Release(r Request) error {
	t, err := s.receiptOf(r)
	if err == nil {
		t.client = nil
	}
	return err
}

func (s *Session) receiptOf(r Request) (*receipt, error) {
	t := r.receipt
	if t == nil || t.client == nil || t.client != s.client {
		return nil, ErrRequest
	}
	return t, nil
}

// Deadline returns the next time to call [Session.Tick], or zero if idle.
func (s *Session) Deadline() time.Time { return s.output.due }

// Tick returns any due heartbeats. Only a peer's NACK resends a status.
func (s *Session) Tick(now time.Time) [][]byte {
	tx := &s.output
	if len(tx.history) == 0 || now.Before(tx.due) {
		return nil
	}
	var p [5]byte
	little.PutUint16(p[:], tx.first)
	little.PutUint16(p[2:], tx.first+uint16(len(tx.history))-1)
	p[4] = 0x80
	tx.due = now.Add(heartbeatPeriod)
	return [][]byte{s.client.header().packet(heartbeat, p[:])}
}

func (tx *sender) repair(first, mask uint16) (Batch, error) {
	n := first - tx.first
	if n >= 0x8000 { // late ACK
		return Batch{}, nil
	}
	if int(n) > len(tx.history) {
		return Batch{}, ErrMalformed
	}
	tx.first = first
	tx.history = tx.history[n:]
	if len(tx.history) == 0 {
		tx.due = time.Time{}
		tx.history = nil
	}
	var out Batch
	for i, p := range tx.history {
		if mask&(1<<i) != 0 {
			out.Packets = append(out.Packets, bytes.Clone(p))
		}
	}
	return out, nil
}
