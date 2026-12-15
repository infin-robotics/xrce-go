package xrcelite

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/infin-robotics/xrce-go"
)

// queueCapacity bounds the samples waiting for delivery.
const queueCapacity = 1024

// maxPending bounds operation results waiting for space in the reliable
// output window. A client that never acknowledges loses further statuses.
const maxPending = 256

// Sample is one WRITE_DATA received from the client's data writer.
type Sample struct {
	Topic             string           // DDS topic name the writer's topic was created with
	TypeName          string           // DDS type name the topic advertised, if any
	Payload           []byte           // serialized data exactly as written; owned by the caller
	Order             binary.ByteOrder // byte order of Payload, from the WRITE_DATA flags
	WriterID          uint16           // object ID of the data writer, as in [WriterInfo]
	ReceivedAt        time.Time        // arrival of the datagram that carried the sample
	SessionGeneration uint64           // session that delivered the sample, starting at 1
}

// Listener acts as a DDS-XRCE agent for one client over UDP. See the package
// documentation for its behaviour. Use a single goroutine to consume samples.
type Listener struct {
	conn      net.PacketConn
	local     netip.AddrPort
	diag      chan<- Diagnostic // nil if disabled
	ready     chan struct{}     // capacity 1: a sample was queued
	stopped   chan struct{}     // closed when the receiver has returned
	closeOnce sync.Once
	closeErr  error
	discovery sync.WaitGroup // group sockets being served

	mu       sync.Mutex
	queue    []Sample // ring of queueCapacity
	head     int
	n        int
	stats    Stats
	writers  map[uint16]*WriterInfo // data writers of the current session
	overflow uint64                 // samples dropped since the queue last had room
	closed   bool
	err      error          // net.ErrClosed or the receive failure, whichever came first
	peer     netip.Addr     // the pinned client's IP address, once admitted
	groups   []*net.UDPConn // multicast discovery sockets, until err is set
}

// Listen binds a UDP socket with net.ListenPacket and starts serving it.
// It does not wait for a client.
func Listen(addr string, opts ...Option) (*Listener, error) {
	conn, err := net.ListenPacket("udp", addr)
	if err != nil {
		return nil, err
	}
	l, err := ListenOn(conn, opts...)
	if err != nil {
		conn.Close()
		return nil, err
	}
	return l, nil
}

// ListenOn starts serving a bound, unconnected UDP socket. On success the
// Listener owns conn and closes it in Close; on error the caller keeps it.
// It does not wait for a client.
func ListenOn(conn net.PacketConn, opts ...Option) (*Listener, error) {
	if conn == nil {
		return nil, errors.New("xrcelite: nil connection")
	}
	local, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok {
		return nil, fmt.Errorf("xrcelite: local address %v is not UDP", conn.LocalAddr())
	}
	if c, ok := conn.(interface{ RemoteAddr() net.Addr }); ok && c.RemoteAddr() != nil {
		return nil, fmt.Errorf("xrcelite: socket is connected to %v", c.RemoteAddr())
	}
	// The receiver sets read deadlines itself; a stale write deadline would
	// fail every reply.
	if err := conn.SetWriteDeadline(time.Time{}); err != nil {
		return nil, fmt.Errorf("xrcelite: clear write deadline: %w", err)
	}
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	l := &Listener{
		conn:    conn,
		local:   unmap(local.AddrPort()),
		diag:    o.diagnostics,
		ready:   make(chan struct{}, 1),
		stopped: make(chan struct{}),
		queue:   make([]Sample, queueCapacity),
		writers: map[uint16]*WriterInfo{},
	}
	r := &receiver{l: l, session: new(xrce.Session), objects: objects{}}
	go func() {
		defer close(l.stopped)
		err := r.run()
		l.mu.Lock()
		if l.err == nil {
			l.err = err
		}
		err = l.err
		l.mu.Unlock()
		l.leaveGroups()
		if l.diag != nil {
			// No discovery socket is added once l.err is set. Waiting for
			// those running makes Stopped the last diagnostic.
			l.discovery.Wait()
			r.emit(time.Now(), r.peer, Stopped{Err: err})
		}
	}()
	return l, nil
}

// LocalAddr returns the socket's local address.
func (l *Listener) LocalAddr() net.Addr { return l.conn.LocalAddr() }

// Next returns the oldest queued sample, waiting for one if necessary.
// Cancelling ctx ends only the wait. After Close, Next returns net.ErrClosed
// unless the socket failed first. In that case Next returns any queued
// samples, then the transport error. Close discards the backlog but
// preserves that error.
func (l *Listener) Next(ctx context.Context) (Sample, error) {
	var one [1]Sample
	_, err := l.next(ctx, one[:])
	return one[0], err
}

// NextBatch waits for at least one sample, then returns all currently queued
// samples in FIFO order. The caller owns the slice and its samples. On error
// it returns a nil slice. Cancellation and shutdown work as for [Listener.Next].
func (l *Listener) NextBatch(ctx context.Context) ([]Sample, error) {
	return l.next(ctx, nil)
}

// Iter yields successive results of [Listener.Next]. It yields the first
// error, including ctx.Err(), once and stops. Breaking out of the loop
// leaves the listener open and does not consume another sample.
func (l *Listener) Iter(ctx context.Context) iter.Seq2[Sample, error] {
	return iterate(ctx, l.Next)
}

// IterBatches yields successive results of [Listener.NextBatch], with the
// same stopping behaviour as [Listener.Iter].
func (l *Listener) IterBatches(ctx context.Context) iter.Seq2[[]Sample, error] {
	return iterate(ctx, l.NextBatch)
}

func iterate[T any](ctx context.Context, next func(context.Context) (T, error)) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		for {
			v, err := next(ctx)
			if !yield(v, err) || err != nil {
				return
			}
		}
	}
}

func (l *Listener) next(ctx context.Context, dst []Sample) ([]Sample, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		l.mu.Lock()
		samples, err := l.take(dst)
		l.mu.Unlock()
		if samples != nil || err != nil {
			return samples, err
		}
		select {
		case <-l.ready:
		case <-l.stopped:
		case <-ctx.Done():
		}
	}
}

// Next supplies storage for one sample. A nil destination drains the queue.
func (l *Listener) take(dst []Sample) ([]Sample, error) {
	if l.closed || l.n == 0 {
		return nil, l.err
	}
	if dst == nil {
		dst = make([]Sample, l.n)
	}
	for i := range dst {
		dst[i] = l.queue[l.head]
		l.queue[l.head] = Sample{}
		l.head = (l.head + 1) % len(l.queue)
	}
	l.n -= len(dst)
	l.stats.SamplesDelivered += uint64(len(dst))
	return dst, nil
}

// Stats returns a coherent snapshot of the listener's counters. It may be
// called from any goroutine, including after Close.
func (l *Listener) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.stats
	st.QueueDepth = l.n
	st.QueueCapacity = len(l.queue)
	st.ActiveWriters = len(l.writers)
	return st
}

// Writers returns a snapshot of the current session's data writers,
// including those that have not written, ordered by object ID. It is empty
// when no session is active. It may be called from any goroutine; after
// the listener stops it describes the session at that time.
func (l *Listener) Writers() []WriterInfo {
	l.mu.Lock()
	out := make([]WriterInfo, 0, len(l.writers))
	for _, w := range l.writers {
		out = append(out, *w)
	}
	l.mu.Unlock()
	slices.SortFunc(out, func(a, b WriterInfo) int { return int(a.ObjectID) - int(b.ObjectID) })
	return out
}

// Close closes the socket and any discovery sockets, wakes the consumer,
// waits for the listener's goroutines to exit and discards queued samples.
// Further calls return the first call's result.
func (l *Listener) Close() error {
	l.closeOnce.Do(func() {
		l.mu.Lock()
		l.closed = true
		if l.err == nil {
			l.err = net.ErrClosed
		}
		l.mu.Unlock()
		l.closeErr = l.conn.Close()
		<-l.stopped
		l.discovery.Wait()
		l.mu.Lock()
		l.stats.DiscardedOnStop += uint64(l.n)
		clear(l.queue)
		l.n = 0
		l.mu.Unlock()
	})
	return l.closeErr
}

// admit queues a sample from a known data writer, or counts it as dropped
// if the queue is full. It reports whether the queue started or stopped
// overflowing, and the samples dropped in an overflow that ended.
func (l *Listener) admit(s Sample) (changed bool, dropped uint64) {
	l.mu.Lock()
	st := &l.stats
	size := uint64(len(s.Payload))
	st.SamplesReceived++
	st.PayloadBytes += size
	if s.ReceivedAt.After(st.LastSampleAt) {
		st.LastSampleAt = s.ReceivedAt
	}
	w := l.writers[s.WriterID]
	if w != nil {
		w.SamplesReceived++
		w.PayloadBytes += size
		if s.ReceivedAt.After(w.LastSampleAt) {
			w.LastSampleAt = s.ReceivedAt
		}
	}
	if l.n == len(l.queue) {
		st.DroppedFull++
		if w != nil {
			w.DroppedFull++
		}
		l.overflow++
		changed = l.overflow == 1
	} else {
		l.queue[(l.head+l.n)%len(l.queue)] = s
		l.n++
		st.QueueHighWater = max(st.QueueHighWater, l.n)
		changed, dropped = l.overflow > 0, l.overflow
		l.overflow = 0
	}
	l.mu.Unlock()
	select {
	case l.ready <- struct{}{}:
	default:
	}
	return changed, dropped
}

// update applies f to the counters under the lock.
func (l *Listener) update(f func(*Stats)) {
	l.mu.Lock()
	f(&l.stats)
	l.mu.Unlock()
}

// receiver runs the protocol on its own goroutine and owns all its state.
type receiver struct {
	l          *Listener
	session    *xrce.Session
	peer       netip.AddrPort // pinned once the first session starts
	peerAddr   net.Addr
	key        uint32
	generation uint64
	objects    objects
	pending    []completion
	published  gauges // as last copied to Stats
	dropped    uint64 // replies dropped since the window was last not full

	// For diagnostics: the arrival of the datagram being handled and the
	// request that is changing objects.
	now time.Time
	req RequestRef
}

type completion struct {
	req    xrce.Request
	status xrce.Status
}

// gauges are the receiver's state that Stats reports.
type gauges struct {
	pending    int
	windowFull bool
}

// emit sends a diagnostic about the current session. Callers check
// r.l.diag first, so that a disabled listener builds no events.
func (r *receiver) emit(at time.Time, peer netip.AddrPort, e Event) {
	r.l.emit(Diagnostic{Time: at, LocalAddr: r.l.local, Peer: peer, SessionGeneration: r.generation, Event: e})
}

// run serves the socket until reading or sending fails. Heartbeats are due
// on schedule even while datagrams keep arriving.
func (r *receiver) run() error {
	buf := make([]byte, 1<<16)
	for {
		if err := r.send(r.peerAddr, r.session.Tick(time.Now())); err != nil {
			return err
		}
		if err := r.l.conn.SetReadDeadline(r.session.Deadline()); err != nil {
			return fmt.Errorf("xrcelite: set read deadline: %w", err)
		}
		n, from, err := r.l.conn.ReadFrom(buf)
		if errors.Is(err, os.ErrDeadlineExceeded) {
			continue
		}
		if err != nil {
			return fmt.Errorf("xrcelite: receive: %w", err)
		}
		if err := r.datagram(time.Now(), buf[:n], from); err != nil {
			return err
		}
	}
}

// receive applies the same admission policy to new and returning clients.
// This listener cannot honour optional facilities such as shared memory.
func receive(s *xrce.Session, now time.Time, p []byte) (xrce.Batch, error) {
	out, err := s.Receive(now, p)
	if out.Admission != nil {
		return s.Admit(out.Admission, xrce.Incompatible)
	}
	return out, err
}

func (r *receiver) datagram(now time.Time, p []byte, from net.Addr) error {
	r.now = now
	r.l.update(func(st *Stats) {
		st.DatagramsReceived++
		st.BytesReceived += uint64(len(p))
		st.LastDatagramAt = now
	})
	u, ok := from.(*net.UDPAddr)
	if !ok {
		r.ignore(netip.AddrPort{}, ReasonPeer, nil)
		return nil
	}
	ap := unmap(u.AddrPort())
	if r.peer.IsValid() && ap.Addr() != r.peer.Addr() {
		r.ignore(ap, ReasonPeer, nil)
		return nil
	}
	if _, ok := xrce.Discover(p, nil); ok {
		// Unicast agent discovery needs no session and changes none.
		locators := r.l.locators(ap.Addr())
		if len(locators) == 0 && r.l.diag != nil {
			r.emit(now, ap, DiscoveryFailed{})
		}
		reply, _ := xrce.Discover(p, locators)
		return r.send(from, [][]byte{reply})
	}
	if r.peer.IsValid() && (ap != r.peer || r.session.Client().ID == 0) {
		// Once a client is pinned, only a handshake with its key starts a
		// session: from a new port after the client restarts, or on the
		// pinned port after the session ended. Trying the handshake on a
		// fresh session leaves the current one untouched if it is refused.
		probe := new(xrce.Session)
		out, err := receive(probe, now, p)
		switch {
		case err == nil && out.Change == xrce.Started:
			if probe.Client().Key != r.key {
				r.ignore(ap, ReasonClient, nil)
				return nil
			}
			r.session = probe
			return r.handle(now, p, from, ap, xrce.Client{}, out)
		case ap != r.peer && err == nil:
			// Agent discovery or a refused handshake.
			r.observe(ap, out)
			return r.send(from, out.Packets)
		case ap != r.peer:
			r.ignore(ap, 0, err)
			return nil
		}
		// The ended session still answers a retried DELETE.
	}
	before := r.session.Client()
	out, err := receive(r.session, now, p)
	if err != nil {
		r.ignore(ap, 0, err)
		return nil
	}
	return r.handle(now, p, from, ap, before, out)
}

// ignore counts a datagram the listener does not act on. A session error
// determines the reason.
func (r *receiver) ignore(peer netip.AddrPort, reason Reason, err error) {
	switch {
	case errors.Is(err, xrce.ErrMalformed):
		reason = ReasonMalformed
	case errors.Is(err, xrce.ErrSession):
		reason = ReasonSession
	}
	r.l.update(func(st *Stats) {
		if reason == ReasonMalformed {
			st.Malformed++
		} else {
			st.Ignored++
		}
	})
	if r.l.diag != nil {
		r.emit(r.now, peer, DatagramIgnored{Reason: reason, Err: err})
	}
}

// observe counts the protocol event of a batch and reports the notable ones.
func (r *receiver) observe(peer netip.AddrPort, out xrce.Batch) {
	e := out.Event
	if e.Kind == xrce.NoEvent {
		return
	}
	r.l.update(func(st *Stats) {
		switch e.Kind {
		case xrce.EventHandshake:
			st.SessionAttempts++
			switch {
			case e.Status != xrce.OK:
				st.SessionsRefused++
			case out.Change == xrce.Unchanged:
				st.SessionRetries++
			}
		case xrce.EventReset:
			st.SessionResets++
		case xrce.EventGap:
			st.SequenceGaps++
		case xrce.EventDuplicate:
			st.Duplicates++
		case xrce.EventOld:
			st.OldMessages++
		case xrce.EventAckNack:
			st.AckNacks++
			st.Retransmissions += uint64(len(out.Packets))
		case xrce.EventHeartbeat:
			st.Heartbeats++
		case xrce.EventTimeSync:
			st.TimeSyncs++
		}
	})
	if r.l.diag == nil {
		return
	}
	var ev Event
	switch e.Kind {
	case xrce.EventHandshake:
		change := SessionStarted
		switch {
		case e.Status != xrce.OK:
			change = SessionRefused
		case out.Change == xrce.Unchanged:
			change = SessionRetried
		}
		ev = SessionEvent{Change: change, Client: e.Client, Major: e.Major, Status: e.Status, Cause: e.Cause}
	case xrce.EventReset:
		ev = SessionEvent{Change: SessionReset, Client: r.session.Client()}
	case xrce.EventGap, xrce.EventDuplicate, xrce.EventOld, xrce.EventAckNack:
		if e.Kind == xrce.EventAckNack && len(out.Packets) == 0 {
			return // an acknowledgement without retransmission
		}
		s := SequenceEvent{Kind: e.Kind, Stream: e.Stream, Seq: e.Seq, Expected: e.Expected}
		if e.Kind == xrce.EventAckNack {
			s.Resent = len(out.Packets) // otherwise Packets holds only the stream's ACK
		}
		ev = s
	default:
		return
	}
	r.emit(r.now, peer, ev)
}

// handle acts on a batch accepted by r.session. before is the session's
// client before the datagram.
func (r *receiver) handle(now time.Time, p []byte, from net.Addr, ap netip.AddrPort, before xrce.Client, out xrce.Batch) error {
	if err := r.send(from, out.Packets); err != nil {
		return err
	}
	if out.Change != xrce.Unchanged {
		r.objects = objects{}
		r.pending = nil
	}
	switch {
	case out.Change == xrce.Started:
		r.peer, r.peerAddr, r.key = ap, from, r.session.Client().Key
		r.l.pin(ap.Addr())
		r.generation++
		r.l.mu.Lock()
		st := &r.l.stats
		st.Peer, st.ClientKey = ap, r.key
		st.LastSessionGeneration = r.generation
		st.SessionActive = true
		st.SessionStartedAt, st.LastPeerPacketAt = now, now
		st.LastSampleAt = time.Time{}
		clear(r.l.writers)
		r.l.mu.Unlock()
	case out.Change == xrce.Ended:
		r.l.mu.Lock()
		st := &r.l.stats
		st.SessionActive = false
		st.SessionsEnded++
		st.LastPeerPacketAt = now
		clear(r.l.writers)
		r.l.mu.Unlock()
		if r.l.diag != nil {
			r.emit(now, ap, SessionEvent{Change: SessionEnded, Client: before})
		}
	case before.ID != 0 && p[0] == before.ID:
		// The core accepted a datagram addressed to the session, so it
		// also carried the session's key where the header has one.
		r.l.update(func(st *Stats) { st.LastPeerPacketAt = now })
	}
	r.observe(ap, out) // after a start, so that it reports the new generation
	if err := r.flush(now); err != nil {
		return err
	}
	for _, req := range out.Requests {
		status, reason := r.apply(req)
		if err := r.complete(now, req, status, reason); err != nil {
			return err
		}
	}
	r.publish()
	return nil
}

// apply executes req and returns its result, with the reason for a refusal.
func (r *receiver) apply(req xrce.Request) (xrce.Status, Reason) {
	switch req.Kind {
	case xrce.Create:
		r.req = reference(req)
		old := r.objects[req.Object]
		status, reason := r.objects.create(req.Object, req.Entity, r.removed)
		switch {
		case status == xrce.OK:
			r.created(req.Object, req.Entity, req.ReceivedAt, old != nil)
		case status == xrce.OKMatched && r.l.diag != nil:
			r.entityEvent(EntityReused, req.Object, old, nil)
		}
		return status, reason
	case xrce.Delete:
		r.req = reference(req)
		if r.objects.remove(req.Object, r.removed) {
			return xrce.OK, 0
		}
	case xrce.ReadData:
		// Accept the subscription; the listener never has data to send.
		if e, ok := r.objects[req.Object]; ok && (e.Kind == xrce.DataReader || e.Kind == xrce.Replier) {
			return xrce.OK, 0
		}
	case xrce.WriteData:
		if w, ok := r.objects[req.Object]; ok && w.Kind == xrce.DataWriter {
			if req.Write.Format != xrce.FormatData {
				return refuse(req.Write)
			}
			t := r.objects[w.TopicID]
			changed, dropped := r.l.admit(Sample{
				Topic:             t.TopicName,
				TypeName:          t.TypeName,
				Payload:           req.Data,
				Order:             req.Order,
				WriterID:          req.Object,
				ReceivedAt:        req.ReceivedAt,
				SessionGeneration: r.generation,
			})
			if changed && r.l.diag != nil {
				r.emit(r.now, r.peer, SampleQueue{Full: dropped == 0, Dropped: dropped})
			}
			return xrce.OK, 0
		}
	}
	return xrce.UnknownReference, ReasonObject
}

func unmap(a netip.AddrPort) netip.AddrPort { return netip.AddrPortFrom(a.Addr().Unmap(), a.Port()) }

func reference(req xrce.Request) RequestRef {
	return RequestRef{Kind: req.Kind, ID: req.ID, ObjectID: req.Object, Stream: req.Stream}
}

// created records a new or replacing entity.
func (r *receiver) created(id uint16, e *xrce.Entity, at time.Time, replaced bool) {
	var w *WriterInfo
	if e.Kind == xrce.DataWriter {
		t := r.objects[e.TopicID]
		w = &WriterInfo{ObjectID: id, Topic: t.TopicName, TypeName: t.TypeName, SessionGeneration: r.generation, CreatedAt: at}
	}
	r.l.mu.Lock()
	r.l.stats.EntitiesCreated++
	if w != nil {
		r.l.writers[id] = w
	}
	r.l.mu.Unlock()
	if r.l.diag != nil {
		change := EntityCreated
		if replaced {
			change = EntityReplaced
		}
		r.entityEvent(change, id, e, w)
	}
}

// removed records a deleted entity, including the one a CREATE replaces,
// which is reported as replaced instead.
func (r *receiver) removed(id uint16, e *xrce.Entity) {
	r.l.mu.Lock()
	r.l.stats.EntitiesDeleted++
	w := r.l.writers[id]
	delete(r.l.writers, id)
	r.l.mu.Unlock()
	if r.l.diag != nil && (r.req.Kind != xrce.Create || id != r.req.ObjectID) {
		r.entityEvent(EntityDeleted, id, e, w)
	}
}

// entityEvent reports a change to e. A data writer is labelled from w,
// if known, since its topic may already be gone.
func (r *receiver) entityEvent(change EntityChange, id uint16, e *xrce.Entity, w *WriterInfo) {
	ev := EntityEvent{Change: change, ObjectID: id, Kind: e.Kind, Request: r.req}
	switch {
	case w != nil:
		ev.Topic, ev.TypeName = w.Topic, w.TypeName
	case e.Kind == xrce.Topic:
		ev.Topic, ev.TypeName = e.TopicName, e.TypeName
	case e.Kind == xrce.DataWriter:
		if t, ok := r.objects[e.TopicID]; ok {
			ev.Topic, ev.TypeName = t.TopicName, t.TypeName
		}
	}
	r.emit(r.now, r.peer, ev)
}

// refuse answers a write in a format other than FORMAT_DATA. Without data
// types the listener cannot delimit samples in a sequence, and a Sample
// cannot carry instance state, so it never queues these: a disposal or
// unregistration must not look like a written value.
func refuse(d *xrce.DataRepresentation) (xrce.Status, Reason) {
	if _, err := d.Samples(nil); errors.Is(err, xrce.ErrMalformed) {
		return xrce.InvalidData, ReasonData
	}
	return xrce.Incompatible, ReasonFormat
}

// rejection reports why req was refused, with the formats concerned.
func rejection(req xrce.Request, status xrce.Status, reason Reason) RequestRejected {
	ev := RequestRejected{Request: reference(req), Status: status, Reason: reason}
	switch {
	case req.Entity != nil:
		ev.EntityKind, ev.EntityFormat = req.Entity.Kind, req.Entity.Format
	case req.Write != nil && reason != ReasonObject:
		ev.DataFormat = req.Write.Format
	}
	return ev
}

// Only reliable replies need window space. Let the session choose the
// output stream before deciding whether a result has to wait.
func (r *receiver) complete(now time.Time, req xrce.Request, status xrce.Status, reason Reason) error {
	if status == xrce.OK && req.Kind == xrce.WriteData {
		// Like Micro XRCE-DDS agents, omit a status per successful sample.
		return r.session.Release(req)
	}
	if status >= xrce.DDSError {
		r.l.update(func(st *Stats) { st.RequestsRejected++ })
		if r.l.diag != nil {
			r.emit(r.now, r.peer, rejection(req, status, reason))
		}
	}
	c := completion{req, status}
	if err := r.reply(now, c); err != xrce.ErrWindowFull {
		return err
	}
	if len(r.pending) == maxPending {
		r.dropped++
		r.l.update(func(st *Stats) { st.DroppedReplies++ })
		return r.session.Release(req)
	}
	r.pending = append(r.pending, c)
	return nil
}

func (r *receiver) reply(now time.Time, c completion) error {
	packet, err := r.session.Complete(now, c.req, c.status)
	if err != nil || packet == nil {
		return err // a successful READ_DATA has no status packet
	}
	return r.send(r.peerAddr, [][]byte{packet})
}

// An ACKNACK frees reliable slots. Retry results in order, not operations.
func (r *receiver) flush(now time.Time) error {
	for len(r.pending) > 0 && !r.session.WindowFull() {
		if err := r.reply(now, r.pending[0]); err != nil {
			return err
		}
		r.pending[0] = completion{}
		r.pending = r.pending[1:]
	}
	return nil
}

// publish copies the reply gauges to Stats when they change and reports
// the reliable window filling or freeing.
func (r *receiver) publish() {
	g := gauges{pending: len(r.pending), windowFull: r.session.WindowFull()}
	if g == r.published {
		return
	}
	turned := g.windowFull != r.published.windowFull
	r.published = g
	r.l.update(func(st *Stats) {
		st.PendingReplies, st.WindowFull = g.pending, g.windowFull
		if turned && g.windowFull {
			st.WindowFills++
		}
	})
	if !turned {
		return
	}
	if r.l.diag != nil {
		ev := ReplyWindow{Full: g.windowFull, Pending: g.pending}
		if !g.windowFull {
			ev.Dropped = r.dropped
		}
		r.emit(r.now, r.peer, ev)
	}
	if !g.windowFull {
		r.dropped = 0
	}
}

// send treats any write failure as terminal: reads may still succeed, but
// a listener that cannot reply cannot keep a session.
func (r *receiver) send(to net.Addr, packets [][]byte) error {
	if len(packets) == 0 {
		return nil
	}
	var sent, size uint64
	var err error
	for _, p := range packets {
		if _, err = r.l.conn.WriteTo(p, to); err != nil {
			err = fmt.Errorf("xrcelite: send: %w", err)
			break
		}
		sent++
		size += uint64(len(p))
	}
	r.l.update(func(st *Stats) {
		st.DatagramsSent += sent
		st.BytesSent += size
	})
	return err
}
