package xrcelite

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"sync"
	"time"

	"github.com/infin-robotics/xrce-go"
)

// queueCapacity bounds the samples waiting for Next.
const queueCapacity = 1024

// maxPending bounds operation results waiting for space in the reliable
// output window. A client that never acknowledges loses further statuses.
const maxPending = 256

// Sample is one WRITE_DATA received from the client's data writer.
type Sample struct {
	Topic             string    // DDS topic name the writer's topic was created with
	TypeName          string    // DDS type name the topic advertised, if any
	Payload           []byte    // serialized data exactly as written; owned by the caller
	ReceivedAt        time.Time // arrival of the datagram that carried the sample
	SessionGeneration uint64    // session that delivered the sample, starting at 1
}

// Stats is a snapshot of the listener's counters. Times are zero until the
// event has happened in the latest session generation.
type Stats struct {
	LastSessionGeneration uint64    // latest session generation, or 0 before the first session
	LastPeerPacketAt      time.Time // latest datagram accepted for that session
	LastSampleAt          time.Time // latest sample from that session, whether or not queued
	DroppedFull           uint64    // samples dropped because the queue was full
	DiscardedOnStop       uint64    // queued samples discarded by Close
}

// Listener acts as a DDS-XRCE agent for one client over UDP. See the package
// documentation for its behaviour.
type Listener struct {
	conn      net.PacketConn
	ready     chan struct{} // capacity 1: a sample was queued
	stopped   chan struct{} // closed when the receiver has returned
	closeOnce sync.Once
	closeErr  error
	discovery sync.WaitGroup // group sockets being served

	mu     sync.Mutex
	queue  []Sample // ring of queueCapacity
	head   int
	n      int
	stats  Stats
	closed bool
	err    error          // net.ErrClosed or the receive failure, whichever came first
	peer   netip.Addr     // the pinned client's IP address, once admitted
	groups []*net.UDPConn // multicast discovery sockets, until err is set
}

// Listen binds a UDP socket with net.ListenPacket and starts serving it.
// It does not wait for a client.
func Listen(addr string) (*Listener, error) {
	conn, err := net.ListenPacket("udp", addr)
	if err != nil {
		return nil, err
	}
	l, err := ListenOn(conn)
	if err != nil {
		conn.Close()
		return nil, err
	}
	return l, nil
}

// ListenOn starts serving a bound, unconnected UDP socket. On success the
// Listener owns conn and closes it in Close; on error the caller keeps it.
// It does not wait for a client.
func ListenOn(conn net.PacketConn) (*Listener, error) {
	if conn == nil {
		return nil, errors.New("xrcelite: nil connection")
	}
	if _, ok := conn.LocalAddr().(*net.UDPAddr); !ok {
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
	l := &Listener{
		conn:    conn,
		ready:   make(chan struct{}, 1),
		stopped: make(chan struct{}),
		queue:   make([]Sample, queueCapacity),
	}
	r := &receiver{l: l, session: new(xrce.Session), objects: objects{}}
	go func() {
		defer close(l.stopped)
		err := r.run()
		l.mu.Lock()
		if l.err == nil {
			l.err = err
		}
		l.mu.Unlock()
		l.leaveGroups()
	}()
	return l, nil
}

// LocalAddr returns the socket's local address.
func (l *Listener) LocalAddr() net.Addr { return l.conn.LocalAddr() }

// Next returns the oldest queued sample, waiting for one if necessary. Use a
// single goroutine to call Next. Cancelling ctx ends only the wait. After
// Close, Next returns net.ErrClosed unless the socket failed first. In that
// case Next returns any queued samples, then the transport error. Close
// discards the backlog but preserves that error.
func (l *Listener) Next(ctx context.Context) (Sample, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Sample{}, err
		}
		l.mu.Lock()
		s, ok, err := l.take()
		l.mu.Unlock()
		if ok || err != nil {
			return s, err
		}
		select {
		case <-l.ready:
		case <-l.stopped:
		case <-ctx.Done():
		}
	}
}

func (l *Listener) take() (Sample, bool, error) {
	if l.closed || l.n == 0 {
		return Sample{}, false, l.err
	}
	s := l.queue[l.head]
	l.queue[l.head] = Sample{}
	l.head = (l.head + 1) % len(l.queue)
	l.n--
	return s, true, nil
}

// Stats returns a snapshot of the listener's counters.
func (l *Listener) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.stats
}

// Close closes the socket and any discovery sockets, wakes Next, waits for
// their goroutines to exit and discards queued samples. Further calls
// return the first call's result.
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

func (l *Listener) admit(s Sample) {
	l.mu.Lock()
	l.stats.LastSampleAt = s.ReceivedAt
	if l.n == len(l.queue) {
		l.stats.DroppedFull++
	} else {
		l.queue[(l.head+l.n)%len(l.queue)] = s
		l.n++
	}
	l.mu.Unlock()
	select {
	case l.ready <- struct{}{}:
	default:
	}
}

func (l *Listener) record(generation uint64, at time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if generation != l.stats.LastSessionGeneration {
		l.stats.LastSessionGeneration = generation
		l.stats.LastSampleAt = time.Time{}
	}
	l.stats.LastPeerPacketAt = at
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
}

type completion struct {
	req    xrce.Request
	status xrce.Status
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
	u, ok := from.(*net.UDPAddr)
	if !ok {
		return nil
	}
	ap := netip.AddrPortFrom(u.AddrPort().Addr().Unmap(), u.AddrPort().Port())
	if r.peer.IsValid() && ap.Addr() != r.peer.Addr() {
		return nil
	}
	if _, ok := xrce.Discover(p, nil); ok {
		// Unicast agent discovery needs no session and changes none.
		reply, _ := xrce.Discover(p, r.l.locators(ap.Addr()))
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
				return nil // another client
			}
			r.session = probe
			return r.handle(now, p, from, ap, xrce.Client{}, out)
		case ap != r.peer && err == nil:
			return r.send(from, out.Packets) // agent discovery or a refused handshake
		case ap != r.peer:
			return nil
		}
		// The ended session still answers a retried DELETE.
	}
	before := r.session.Client()
	out, err := receive(r.session, now, p)
	if err != nil {
		return nil
	}
	return r.handle(now, p, from, ap, before, out)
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
		r.l.record(r.generation, now)
	case before.ID != 0 && p[0] == before.ID:
		// The core accepted a datagram addressed to the session, so it
		// also carried the session's key where the header has one.
		r.l.record(r.generation, now)
	}
	for _, req := range out.Requests {
		r.complete(now, req, r.apply(req))
	}
	return r.flush(now)
}

func (r *receiver) apply(req xrce.Request) xrce.Status {
	switch req.Kind {
	case xrce.Create:
		return r.objects.create(req.Object, req.Entity)
	case xrce.Delete:
		if r.objects.remove(req.Object) {
			return xrce.OK
		}
	case xrce.ReadData:
		// Accept the subscription; the listener never has data to send.
		if e, ok := r.objects[req.Object]; ok && (e.Kind == xrce.DataReader || e.Kind == xrce.Replier) {
			return xrce.OK
		}
	case xrce.WriteData:
		if w, ok := r.objects[req.Object]; ok && w.Kind == xrce.DataWriter {
			if req.Write.Format != xrce.FormatData {
				return refuse(req.Write)
			}
			t := r.objects[w.TopicID]
			r.l.admit(Sample{
				Topic:             t.TopicName,
				TypeName:          t.TypeName,
				Payload:           req.Data,
				ReceivedAt:        req.ReceivedAt,
				SessionGeneration: r.generation,
			})
			return xrce.OK
		}
	}
	return xrce.UnknownReference
}

// refuse answers a write in a format other than FORMAT_DATA. Without data
// types the listener cannot delimit samples in a sequence, and a Sample
// cannot carry instance state, so it never queues these: a disposal or
// unregistration must not look like a written value.
func refuse(d *xrce.DataRepresentation) xrce.Status {
	if _, err := d.Samples(nil); errors.Is(err, xrce.ErrMalformed) {
		return xrce.InvalidData
	}
	return xrce.Incompatible
}

// complete reports a result, keeping statuses in order behind any that are
// waiting for the client to acknowledge the reliable output window.
func (r *receiver) complete(now time.Time, req xrce.Request, status xrce.Status) {
	switch {
	case status == xrce.OK && req.Kind == xrce.WriteData:
		// Deliberately unanswered, as Micro XRCE-DDS agents do: a status per
		// sample would double high-rate traffic and, on a reliable stream,
		// exhaust the output window. Errors are still reported.
		_ = r.session.Release(req)
		return
	case status == xrce.OK && req.Kind == xrce.ReadData:
		_, _ = r.session.Complete(now, req, status) // no status to send
		return
	}
	if len(r.pending) < maxPending {
		r.pending = append(r.pending, completion{req, status})
	}
}

// flush sends pending statuses until the reliable window is full. Only an
// acknowledgement from the client frees it; nothing is executed again.
func (r *receiver) flush(now time.Time) error {
	for len(r.pending) > 0 {
		c := r.pending[0]
		packet, err := r.session.Complete(now, c.req, c.status)
		if errors.Is(err, xrce.ErrWindowFull) {
			return nil
		}
		r.pending = r.pending[1:]
		if packet != nil {
			if err := r.send(r.peerAddr, [][]byte{packet}); err != nil {
				return err
			}
		}
	}
	r.pending = nil
	return nil
}

// send treats any write failure as terminal: reads may still succeed, but
// a listener that cannot reply cannot keep a session.
func (r *receiver) send(to net.Addr, packets [][]byte) error {
	for _, p := range packets {
		if _, err := r.l.conn.WriteTo(p, to); err != nil {
			return fmt.Errorf("xrcelite: send: %w", err)
		}
	}
	return nil
}
