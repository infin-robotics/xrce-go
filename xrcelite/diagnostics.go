package xrcelite

import (
	"net/netip"
	"time"

	"github.com/infin-robotics/xrce-go"
)

// An Option configures a [Listener].
type Option func(*options)

type options struct {
	diagnostics chan<- Diagnostic
}

// WithDiagnostics sends a [Diagnostic] to ch for each notable protocol
// decision, state change and failure. A nil ch disables diagnostics.
//
// The caller owns ch. The listener never closes it or sends after
// [Listener.Close] returns. Do not close ch until Close has returned for
// every listener using it. Sends never block: if the channel is not ready,
// the listener drops the event and increments [Stats.DroppedDiagnostics].
//
// Diagnostics carry no client properties, raw datagrams or payloads.
// [Stats] counts routine traffic such as successful writes and heartbeats
// without emitting a diagnostic for each one.
func WithDiagnostics(ch chan<- Diagnostic) Option {
	return func(o *options) { o.diagnostics = ch }
}

// Diagnostic is one observation of the listener, sent on the channel given
// to [WithDiagnostics].
type Diagnostic struct {
	Time              time.Time      // arrival of the datagram concerned, or when the listener noticed
	LocalAddr         netip.AddrPort // socket that saw it: the listener's or a discovery socket
	Peer              netip.AddrPort // remote address concerned, or zero
	SessionGeneration uint64         // session generation the event belongs to, or 0 before the first
	Event             Event          // one of the event types in this package
}

// Event is the content of a [Diagnostic]: one of [SessionEvent],
// [EntityEvent], [RequestRejected], [DatagramIgnored], [SequenceEvent],
// [ReplyWindow], [SampleQueue], [DiscoveryFailed] or [Stopped].
type Event interface{ event() }

// SessionChange classifies a [SessionEvent].
type SessionChange byte

const (
	SessionStarted SessionChange = iota + 1 // a handshake started a new generation
	SessionRetried                          // a handshake repeated the active session; nothing changed
	SessionRefused                          // a handshake was answered with an error status
	SessionReset                            // a RESET started a new generation with the same client
	SessionEnded                            // the client deleted the session
)

// SessionEvent reports a handshake or a change of session. A new
// generation discards the previous generation's entities without an
// [EntityEvent] for each.
type SessionEvent struct {
	Change SessionChange
	Client xrce.Client // key, session ID and MTU, as proposed for a handshake
	Major  byte        // XRCE major version a handshake proposed
	Status xrce.Status // STATUS_AGENT result of a handshake
	// Cause explains a refusal. xrce.CauseDriver means the client proposed
	// properties, which this listener does not support.
	Cause xrce.Cause
}

// EntityChange classifies an [EntityEvent].
type EntityChange byte

const (
	EntityCreated  EntityChange = iota + 1 // a new object
	EntityReused                           // a CREATE matched the existing object, which is kept
	EntityReplaced                         // a CREATE replaced the object; its counters start again
	EntityDeleted                          // deleted by request, or with the object it was created from
)

// EntityEvent reports a change to one object of the session. Deleting or
// replacing an object deletes those created from it: each gets its own
// EntityDeleted with the Request that caused it.
type EntityEvent struct {
	Change   EntityChange
	ObjectID uint16
	Kind     byte   // xrce.Participant to xrce.Replier
	Topic    string // DDS topic name, for topics and data writers
	TypeName string // DDS type name, for topics and data writers
	Request  RequestRef
}

// RequestRef identifies the operation behind an event.
type RequestRef struct {
	Kind     xrce.Operation
	ID       uint16 // request ID
	ObjectID uint16
	Stream   byte
}

// Reason explains a [RequestRejected] or a [DatagramIgnored].
type Reason byte

const (
	ReasonUnknown Reason = iota

	ReasonRepresentation // the representation format is not supported for the entity kind, including any reference
	ReasonInvalid        // the binary representation could not be decoded
	ReasonUnsupported    // the entity kind is not supported (requesters)
	ReasonReference      // the parent or topic does not exist or has another kind
	ReasonExists         // the object exists and the CREATE neither reuses nor replaces it
	ReasonMismatch       // the CREATE reuses the object but does not match it
	ReasonObject         // the operation's object does not exist or has another kind
	ReasonFormat         // a WRITE_DATA format other than FORMAT_DATA
	ReasonData           // a WRITE_DATA whose data is malformed

	ReasonMalformed // the datagram could not be decoded
	ReasonSession   // the datagram is for a session that does not exist
	ReasonPeer      // the datagram came from another host than the pinned client
	ReasonClient    // a handshake from the pinned host carried another client key
)

// RequestRejected reports an operation refused with an error status. The
// status may not reach the client if too many replies are pending.
type RequestRejected struct {
	Request RequestRef
	Status  xrce.Status
	Reason  Reason

	EntityKind   byte            // for a CREATE: xrce.Participant to xrce.Replier
	EntityFormat byte            // for a CREATE: xrce.Reference, xrce.XML or xrce.Binary
	DataFormat   xrce.DataFormat // for a WRITE_DATA in an unsupported or malformed format
}

// DatagramIgnored reports a datagram the listener did not act on.
type DatagramIgnored struct {
	Reason Reason
	Err    error // decoding error, for ReasonMalformed and ReasonSession
}

// SequenceEvent reports input stream traffic out of order, or a
// retransmission the client requested. See xrce.EventKind for Kind:
// xrce.EventGap, xrce.EventDuplicate, xrce.EventOld or xrce.EventAckNack.
type SequenceEvent struct {
	Kind     xrce.EventKind
	Stream   byte
	Seq      uint16
	Expected uint16
	Resent   int // replies resent, for xrce.EventAckNack; zero otherwise
}

// ReplyWindow reports that all 16 reliable reply slots await the client's
// acknowledgement, or that one is free again, including when a new session
// starts. While it is full, results wait; Dropped counts those lost in the
// episode that ended because too many were pending.
type ReplyWindow struct {
	Full    bool
	Pending int
	Dropped uint64
}

// SampleQueue reports that the sample queue overflowed, or that a sample
// fitted again. Dropped is the number of samples dropped in the overflow
// that ended.
type SampleQueue struct {
	Full    bool
	Dropped uint64
}

// DiscoveryFailed reports that agent discovery could not be answered:
// there is no address to advertise to Peer, or a discovery socket failed.
// A failed discovery socket stops answering; the listener keeps running.
type DiscoveryFailed struct {
	Err error // nil when there is no address to advertise
}

// Stopped is the last diagnostic: the listener stopped because of Err,
// which is net.ErrClosed after Close.
type Stopped struct {
	Err error
}

func (SessionEvent) event()    {}
func (EntityEvent) event()     {}
func (RequestRejected) event() {}
func (DatagramIgnored) event() {}
func (SequenceEvent) event()   {}
func (ReplyWindow) event()     {}
func (SampleQueue) event()     {}
func (DiscoveryFailed) event() {}
func (Stopped) event()         {}

// emit sends d without blocking. Callers check l.diag first, so that a
// disabled listener builds no events.
func (l *Listener) emit(d Diagnostic) {
	select {
	case l.diag <- d:
	default:
		l.update(func(st *Stats) { st.DroppedDiagnostics++ })
	}
}
