package xrcelite

import (
	"net/netip"
	"time"
)

// Stats is a snapshot of the listener's counters, taken at one instant.
// Totals count from Listen and never decrease; the fields documented as
// gauges describe the present. Session fields describe the latest session
// generation, and their times are zero until the event has happened in it.
type Stats struct {
	Peer                  netip.AddrPort // client address of the latest session
	ClientKey             uint32         // client key of the latest session
	LastSessionGeneration uint64         // latest session generation, or 0 before the first session; also the number of sessions started
	SessionActive         bool           // gauge: the latest session has neither ended nor been replaced
	SessionStartedAt      time.Time      // start of the latest session generation
	LastPeerPacketAt      time.Time      // latest datagram accepted for that session
	LastSampleAt          time.Time      // newest arrival of a sample from that session, whether or not queued
	ActiveWriters         int            // gauge: data writers in the current session

	// Every FORMAT_DATA write to a known data writer is a received sample,
	// even if the queue is full. At every snapshot SamplesReceived equals
	// SamplesDelivered + QueueDepth + DroppedFull + DiscardedOnStop.
	SamplesReceived  uint64
	SamplesDelivered uint64 // samples returned individually or in batches
	PayloadBytes     uint64 // payload octets of received samples
	DroppedFull      uint64 // samples dropped because the queue was full
	DiscardedOnStop  uint64 // queued samples discarded by Close
	QueueDepth       int    // gauge: samples waiting for delivery
	QueueCapacity    int    // size of the sample queue
	QueueHighWater   int    // greatest QueueDepth so far

	// Datagrams on the listener's socket, not the discovery sockets.
	LastDatagramAt    time.Time // latest datagram received from any sender
	DatagramsReceived uint64
	BytesReceived     uint64
	DatagramsSent     uint64
	BytesSent         uint64

	SessionAttempts uint64 // CREATE_CLIENT handshakes answered, including retries and refusals
	SessionRetries  uint64 // accepted handshakes that repeated the active session
	SessionsRefused uint64 // handshakes refused with an error status
	SessionResets   uint64 // sessions restarted by a RESET, counted in LastSessionGeneration too
	SessionsEnded   uint64 // sessions the client deleted

	Malformed        uint64 // datagrams the protocol could not decode
	Ignored          uint64 // other datagrams not acted on: no matching session, another host or client
	RequestsRejected uint64 // operations refused with an error status, whether or not it could be sent
	EntitiesCreated  uint64 // entities created, including replacements
	EntitiesDeleted  uint64 // entities deleted or replaced, including those created from them
	Heartbeats       uint64 // client heartbeats answered with an acknowledgement
	TimeSyncs        uint64 // TIMESTAMP requests answered

	// Sequence counters observe input streams. A gap is not loss: the
	// missing messages may arrive late or be resent.
	SequenceGaps uint64 // messages that arrived ahead of the next expected one
	Duplicates   uint64 // messages received before and ignored
	OldMessages  uint64 // messages older than the next expected one, ignored

	AckNacks        uint64 // acknowledgements of the listener's reliable replies
	Retransmissions uint64 // replies resent at the client's request
	WindowFull      bool   // gauge: all 16 reliable reply slots await acknowledgement
	WindowFills     uint64 // times WindowFull became true, whether or not results then had to wait
	PendingReplies  int    // gauge: results waiting for reliable window space
	DroppedReplies  uint64 // results dropped because too many were pending

	DroppedDiagnostics uint64 // diagnostics not sent because the channel was full
}

// WriterInfo describes a data writer of the current session. Its counters
// start when the writer is created, are kept when a CREATE reuses it, and
// start again when it is replaced.
type WriterInfo struct {
	ObjectID          uint16    // object ID, including the kind bits
	Topic             string    // DDS topic name of the writer's topic
	TypeName          string    // DDS type name the topic advertised, if any
	SessionGeneration uint64    // session that created the writer
	CreatedAt         time.Time // arrival of the CREATE
	LastSampleAt      time.Time // newest arrival of a sample, or zero
	SamplesReceived   uint64    // samples written, including those dropped
	PayloadBytes      uint64    // payload octets written
	DroppedFull       uint64    // samples dropped because the queue was full
}
