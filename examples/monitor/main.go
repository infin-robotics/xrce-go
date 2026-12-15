// Command monitor serves one Micro XRCE-DDS client with xrcelite, discards
// its samples and prints the listener's diagnostics and periodic counters.
// It never prints payloads.
//
//	go run ./examples/monitor -listen :8888
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/infin-robotics/xrce-go"
	"github.com/infin-robotics/xrce-go/xrcelite"
)

func main() {
	listen := flag.String("listen", ":8888", "UDP address to serve, such as 127.0.0.1:0")
	flag.Parse()
	log.SetFlags(0)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// The channel is ours: the listener never closes it and stops sending
	// once Close returns.
	diags := make(chan xrcelite.Diagnostic, 256)
	l, err := xrcelite.Listen(*listen, xrcelite.WithDiagnostics(diags))
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("%s listening on %s", stamp(time.Now()), l.LocalAddr())

	printed := make(chan struct{})
	go func() {
		defer close(printed)
		for d := range diags {
			log.Printf("%s gen=%d peer=%s %s", stamp(d.Time), d.SessionGeneration, d.Peer, describe(d.Event))
		}
	}()

	// Consume samples until interrupted or the listener fails.
	consumed := make(chan error, 1)
	go func() {
		defer stop()
		for {
			if _, err := l.Next(ctx); err != nil {
				consumed <- err
				return
			}
		}
	}()

	r := reporter{prev: l.Stats(), at: time.Now()}
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for done := false; !done; {
		select {
		case <-ctx.Done():
			done = true
		case <-tick.C:
			r.report(l.Stats(), l.Writers())
		}
	}

	l.Close() // wakes Next; nothing is sent on diags after this
	err = <-consumed
	close(diags)
	<-printed
	r.report(l.Stats(), l.Writers())
	if !errors.Is(err, context.Canceled) && !errors.Is(err, net.ErrClosed) {
		log.Printf("listener failed: %v", err)
		os.Exit(1)
	}
}

func stamp(t time.Time) string { return t.Format("15:04:05.000") }

// reporter prints counters with rates over the time since the last report.
type reporter struct {
	prev xrcelite.Stats
	at   time.Time
}

func (r *reporter) report(st xrcelite.Stats, ws []xrcelite.WriterInfo) {
	now := time.Now()
	dt := now.Sub(r.at).Seconds()
	rate := func(cur, prev uint64) float64 { return float64(cur-prev) / dt }
	p := &r.prev

	session := "none"
	if st.LastSessionGeneration > 0 {
		state := "ended"
		if st.SessionActive {
			state = "active"
		}
		session = fmt.Sprintf("gen=%d %s peer=%s key=%#08x writers=%d", st.LastSessionGeneration, state, st.Peer, st.ClientKey, st.ActiveWriters)
		if !st.LastPeerPacketAt.IsZero() {
			session += fmt.Sprintf(" idle=%s", now.Sub(st.LastPeerPacketAt).Round(time.Millisecond))
		}
	}
	log.Printf("%s session %s", stamp(now), session)
	log.Printf("  samples %d (%.1f/s, %.1f KiB/s) queue %d/%d high=%d dropped=%d discarded=%d",
		st.SamplesReceived, rate(st.SamplesReceived, p.SamplesReceived), rate(st.PayloadBytes, p.PayloadBytes)/1024,
		st.QueueDepth, st.QueueCapacity, st.QueueHighWater, st.DroppedFull, st.DiscardedOnStop)
	log.Printf("  datagrams in %.1f/s out %.1f/s, retransmits=%d gaps=%d duplicates=%d old=%d",
		rate(st.DatagramsReceived, p.DatagramsReceived), rate(st.DatagramsSent, p.DatagramsSent),
		st.Retransmissions, st.SequenceGaps, st.Duplicates, st.OldMessages)
	log.Printf("  reply window full=%t pending=%d fills=%d dropped=%d",
		st.WindowFull, st.PendingReplies, st.WindowFills, st.DroppedReplies)
	log.Printf("  rejected=%d refused=%d ignored=%d malformed=%d diagnostics-lost=%d",
		st.RequestsRejected, st.SessionsRefused, st.Ignored, st.Malformed, st.DroppedDiagnostics)

	for _, w := range ws {
		log.Printf("  writer %#03x %q samples=%d bytes=%d dropped=%d", w.ObjectID, w.Topic, w.SamplesReceived, w.PayloadBytes, w.DroppedFull)
	}
	r.prev, r.at = st, now
}

func describe(e xrcelite.Event) string {
	switch e := e.(type) {
	case xrcelite.SessionEvent:
		c := e.Client
		s := fmt.Sprintf("session %s key=%#08x id=%#02x mtu=%d", sessionChanges[e.Change], c.Key, c.ID, c.MTU)
		if e.Change == xrcelite.SessionRefused {
			s += fmt.Sprintf(": %s, %s", status(e.Status), causes[e.Cause])
		}
		return s
	case xrcelite.EntityEvent:
		s := fmt.Sprintf("%s %s %#03x", kinds[e.Kind], entityChanges[e.Change], e.ObjectID)
		if e.Topic != "" {
			s += fmt.Sprintf(" topic=%q type=%q", e.Topic, e.TypeName)
		}
		if e.Request.ObjectID != e.ObjectID { // created or deleted along with another object
			s += " by " + request(e.Request)
		}
		return s
	case xrcelite.RequestRejected:
		return fmt.Sprintf("rejected %s: %s, %s", request(e.Request), status(e.Status), reasons[e.Reason])
	case xrcelite.DatagramIgnored:
		if e.Err != nil {
			return fmt.Sprintf("ignored datagram: %s: %v", reasons[e.Reason], e.Err)
		}
		return "ignored datagram: " + reasons[e.Reason]
	case xrcelite.SequenceEvent:
		switch e.Kind {
		case xrce.EventGap:
			return fmt.Sprintf("stream %#02x: seq %d arrived while expecting %d (may still arrive)", e.Stream, e.Seq, e.Expected)
		case xrce.EventDuplicate:
			return fmt.Sprintf("stream %#02x: duplicate seq %d ignored", e.Stream, e.Seq)
		case xrce.EventOld:
			return fmt.Sprintf("stream %#02x: old seq %d ignored, expecting %d", e.Stream, e.Seq, e.Expected)
		case xrce.EventAckNack:
			return fmt.Sprintf("client asked for replies again: resent %d", e.Resent)
		}
		return fmt.Sprintf("sequence event %d on stream %#02x", e.Kind, e.Stream)
	case xrcelite.ReplyWindow:
		if e.Full {
			return fmt.Sprintf("reply window full, %d results waiting for acknowledgement", e.Pending)
		}
		return fmt.Sprintf("reply window has room again, %d results dropped meanwhile", e.Dropped)
	case xrcelite.SampleQueue:
		if e.Full {
			return "sample queue full, dropping samples"
		}
		return fmt.Sprintf("sample queue has room again, %d samples dropped", e.Dropped)
	case xrcelite.DiscoveryFailed:
		if e.Err == nil {
			return "discovery not answered: no address to advertise"
		}
		return fmt.Sprintf("discovery failed: %v", e.Err)
	case xrcelite.Stopped:
		if errors.Is(e.Err, net.ErrClosed) {
			return "listener closed"
		}
		return fmt.Sprintf("listener stopped: %v", e.Err)
	}
	return fmt.Sprintf("%T", e)
}

func request(r xrcelite.RequestRef) string {
	op := map[xrce.Operation]string{xrce.Create: "CREATE", xrce.Delete: "DELETE", xrce.WriteData: "WRITE_DATA", xrce.ReadData: "READ_DATA"}[r.Kind]
	if op == "" {
		op = fmt.Sprintf("operation %#02x", byte(r.Kind))
	}
	return fmt.Sprintf("%s of %#03x (request %d, stream %#02x)", op, r.ObjectID, r.ID, r.Stream)
}

func status(s xrce.Status) string {
	if name, ok := statuses[s]; ok {
		return name
	}
	return fmt.Sprintf("status %#02x", byte(s))
}

var (
	sessionChanges = map[xrcelite.SessionChange]string{
		xrcelite.SessionStarted: "started", xrcelite.SessionRetried: "handshake retried",
		xrcelite.SessionRefused: "refused", xrcelite.SessionReset: "reset", xrcelite.SessionEnded: "ended",
	}
	entityChanges = map[xrcelite.EntityChange]string{
		xrcelite.EntityCreated: "created", xrcelite.EntityReused: "reused",
		xrcelite.EntityReplaced: "replaced", xrcelite.EntityDeleted: "deleted",
	}
	kinds = map[byte]string{
		xrce.Participant: "participant", xrce.Topic: "topic", xrce.Publisher: "publisher", xrce.Subscriber: "subscriber",
		xrce.DataWriter: "writer", xrce.DataReader: "reader", xrce.Requester: "requester", xrce.Replier: "replier",
	}
	statuses = map[xrce.Status]string{
		xrce.OK: "ok", xrce.OKMatched: "ok (matched)", xrce.DDSError: "DDS error", xrce.Mismatch: "mismatch",
		xrce.AlreadyExists: "already exists", xrce.Denied: "denied", xrce.UnknownReference: "unknown reference",
		xrce.InvalidData: "invalid data", xrce.Incompatible: "incompatible", xrce.Resources: "out of resources",
	}
	causes = map[xrce.Cause]string{
		xrce.NoCause:      "no cause given",
		xrce.CauseCookie:  "cookie is not XRCE",
		xrce.CauseKey:     "client key is zero",
		xrce.CauseVersion: "unsupported XRCE major version",
		xrce.CauseMTU:     "MTU below 36 bytes",
		xrce.CauseClient:  "another client key holds the session",
		xrce.CauseDriver:  "client proposed properties, which are not supported",
	}
	reasons = map[xrcelite.Reason]string{
		xrcelite.ReasonUnknown:        "unknown reason",
		xrcelite.ReasonRepresentation: "reference and XML representations are not supported",
		xrcelite.ReasonInvalid:        "binary representation could not be decoded",
		xrcelite.ReasonUnsupported:    "entity kind is not supported",
		xrcelite.ReasonReference:      "parent or topic is missing or of another kind",
		xrcelite.ReasonExists:         "object exists and the CREATE neither reuses nor replaces it",
		xrcelite.ReasonMismatch:       "CREATE reuses the object but does not match it",
		xrcelite.ReasonObject:         "object is missing or of another kind",
		xrcelite.ReasonFormat:         "only FORMAT_DATA writes are supported",
		xrcelite.ReasonData:           "malformed WRITE_DATA",
		xrcelite.ReasonMalformed:      "malformed datagram",
		xrcelite.ReasonSession:        "no such session",
		xrcelite.ReasonPeer:           "not from the client's host",
		xrcelite.ReasonClient:         "handshake with another client key from the client's host",
	}
)
