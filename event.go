package xrce

// Event observes the protocol decision behind a [Batch] that the driver
// cannot see from its other fields. It is a plain value for logging and
// counters: it implies no action and holds no properties or credentials.
// Errors and ordinary in-order traffic leave it zero. Fields that do not
// apply to the Kind are zero.
type Event struct {
	Kind EventKind

	// EventHandshake only. Status is the STATUS_AGENT result sent and
	// Cause why it is not OK. Major and Client are as proposed by the
	// CREATE_CLIENT, so a refused key, session ID or MTU is visible. On
	// OK, Batch.Change is Started for a new session and Unchanged for a
	// retry of the active one.
	Status Status
	Cause  Cause
	Major  byte
	Client Client

	// Stream and Seq identify the input message, or for EventHeartbeat
	// the last sequence number the client announced. Expected is the next
	// sequence number in order: for best-effort, one past the last
	// accepted; for EventAckNack, the oldest reply still unacknowledged
	// before this ACKNACK.
	Stream   byte
	Seq      uint16
	Expected uint16
}

// EventKind classifies an [Event].
type EventKind byte

const (
	NoEvent EventKind = iota

	// EventHandshake: a CREATE_CLIENT, or the answer to an [Admission],
	// was accepted or refused. A CREATE_CLIENT that needs consent leaves
	// the event zero and sets Batch.Admission instead.
	EventHandshake
	// EventReset: a RESET restarted the session (Batch.Change is Started).
	// A teardown is reported only as Batch.Change Ended.
	EventReset

	// EventGap: Seq is ahead of Expected and that many messages are
	// missing for now. Best-effort requests are delivered and anything
	// older that arrives later is discarded. A reliable message is held
	// for reordering when within the 16-message window and the buffer
	// budget, otherwise it is dropped for the client to resend. Neither
	// means the gap is permanent.
	EventGap
	// EventDuplicate: Seq was certainly received before, as the last
	// accepted best-effort message or a reliable message already held.
	// It is not delivered again.
	EventDuplicate
	// EventOld: Seq precedes Expected (serial arithmetic) and is ignored.
	// On a reliable stream it was most likely delivered already.
	EventOld

	// EventAckNack: the client acknowledged replies before Seq on Stream,
	// the agent's reliable output. Batch.Packets holds the requested
	// retransmissions, if any.
	EventAckNack
	// EventHeartbeat: a client HEARTBEAT was answered with an ACKNACK.
	EventHeartbeat
	// EventTimeSync: a TIMESTAMP was answered.
	EventTimeSync
)

// Cause is the machine-readable reason a handshake was refused.
type Cause byte

const (
	NoCause      Cause = iota
	CauseCookie        // InvalidData: the cookie is not "XRCE"
	CauseKey           // InvalidData: the client key is zero
	CauseVersion       // Incompatible: Major is not 1
	CauseMTU           // Incompatible: the MTU is below 36
	CauseClient        // Denied: another client key holds the session
	CauseDriver        // the driver answered the Admission with Status
)

// WindowFull reports whether every reliable reply slot awaits
// acknowledgement, so [Session.Complete] would return ErrWindowFull for a
// reply on the reliable output stream until an ACKNACK frees a slot.
func (s *Session) WindowFull() bool { return len(s.output.history) == window }

// handshake records a STATUS_AGENT answer to a proposed client.
func (out Batch) handshake(c Client, major byte, result Status, cause Cause) Batch {
	out.Event = Event{Kind: EventHandshake, Status: result, Cause: cause, Major: major, Client: c}
	return out
}

// observe records an input message that is not the next in order.
func (out Batch) observe(kind EventKind, stream byte, seq, expected uint16) Batch {
	out.Event = Event{Kind: kind, Stream: stream, Seq: seq, Expected: expected}
	return out
}
