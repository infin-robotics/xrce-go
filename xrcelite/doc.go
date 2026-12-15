// Package xrcelite receives the samples that a PX4 uxrce_dds_client
// publishes over UDP, without a separate agent or DDS middleware.
//
// A [Listener] serves one bound UDP socket as the DDS-XRCE agent for one
// client, using the sans-I/O session in the parent package. It answers agent
// discovery, session setup, time synchronisation and the entity creation PX4
// performs, and queues the samples written by data writers.
// A [Sample] carries the topic name, type name and serialised payload.
// The listener returns the payload exactly as written,
// without an encapsulation header. The advertised type name is a lookup
// key, not a guarantee of schema compatibility. The listener sends protocol
// replies but no application data.
//
// # Peers
//
// The listener refuses non-empty CREATE_CLIENT properties with an
// incompatible status. It cannot negotiate optional client features.
// The first client to create a session is admitted. Its IP and key are pinned
// for the life of the listener. Datagrams from other IP addresses are
// ignored. From the pinned IP address on another port, the listener answers
// agent discovery and accepts only a new session handshake with the pinned
// key, which is how a restarted client reconnects. On the pinned port, a new
// handshake with another key is ignored after the session ends and refused
// while it is active. A client key identifies a client; it does not
// authenticate the sender.
//
// Each new session, including a reset by the client, starts a new
// generation, numbered from 1. A retried handshake for the current session
// does not. Without a session DELETE or RESET, a restart on the same
// port with the same key and session ID is indistinguishable from a retry.
// The client must recreate its entities in each new generation.
//
// # Discovery
//
// The listener answers DDS-XRCE agent discovery (a GET_INFO for the agent
// outside a session, §11.2.4) from any host until a client is admitted,
// and then only from the pinned IP address. Discovery neither starts nor
// changes a session. The INFO reply advertises where to create a session:
// the listener's address, or, when it is bound to all addresses, the local
// address the system routes to the requester from, with the listener's
// port. A wildcard address is never advertised, and a loopback address only
// to a loopback requester. Behind NAT, or with asymmetric routing, the
// advertised address may not be one the client can reach.
//
// Listening does not join a multicast group. [Listener.JoinDiscovery] opts
// in to multicast discovery, for example on [DiscoveryGroup], the default
// group 239.255.0.2 and port 7400. Multicast replies follow the same rules
// and are sent only when there is an address to advertise.
//
// # Entities
//
// The listener accepts participants in XML or binary form, binary topics,
// publishers, subscribers, binary data writers and readers, and repliers,
// with the DDS-XRCE reuse and replace rules. It accepts READ_DATA for data
// readers and repliers but never delivers anything. Other representations,
// requesters, unknown parents and operations on unknown objects get an
// error status. Deleting or replacing an entity also deletes the entities
// created from it, so a sample is never labelled with a replaced topic.
//
// # Delivery
//
// The listener queues only FORMAT_DATA, the single-sample format PX4 uses.
// It omits STATUS for successful writes but still acknowledges reliable
// delivery. It refuses other write formats rather than treating a batch or
// a disposal as a raw sample.
//
// The protocol runs on the listener's own goroutine, so replies,
// acknowledgements and time sync continue while the consumer is slow.
// Use [Listener.Next] for one sample or [Listener.NextBatch] for everything
// currently queued. Both wait if the queue is empty. To consume the same
// FIFO queue in a range loop, use [Listener.Iter] or [Listener.IterBatches].
// A batch reflects the queue contents, not datagram or session boundaries.
//
// The queue holds 1024 samples. When full, it drops new samples and counts
// them in [Stats]. Queued samples keep their labels and generation when the
// client reconnects. Queue counters measure local loss only, not datagrams
// lost in transit.
//
// When all 16 reliable reply slots await acknowledgement, the listener
// queues up to 256 more reliable results. It continues processing requests
// but drops further reliable results until space is available. Best-effort
// replies do not wait for reliable acknowledgements.
//
// # Observability
//
// [Listener.Stats] returns a coherent snapshot of counters, gauges and the
// latest session. Every sample from a known writer is counted once:
// SamplesReceived is always SamplesDelivered + QueueDepth + DroppedFull +
// DiscardedOnStop. [Listener.Writers] lists the current session's data
// writers, including silent ones, with per-writer counters that survive a
// matching reuse but not a replacement. A [Sample] carries the WriterID to
// join the two. Both may be called from any goroutine at any time.
//
// [WithDiagnostics] reports typed events on a channel the caller owns:
// session handshakes and changes, entity changes, rejected requests with
// the [xrce.Status] and a [Reason], ignored datagrams, out-of-order input,
// and the reply window and sample queue as they fill and recover. Sends
// never block; a full channel loses the event and counts it. Nothing is
// sent for successful samples, datagrams or heartbeats, nothing contains
// properties or payloads. [Stopped] is the last event when the listener
// stops, and nothing is sent after Close returns. The channel is never
// closed.
//
// # Shutdown and errors
//
// [Listener.Close] closes the socket and any discovery sockets, waits for
// their goroutines to exit and discards the queued samples. Reads then
// return [net.ErrClosed]. If reading from or writing to the socket fails
// first, the listener stops, closes its discovery sockets, and delivers
// any queued samples followed by that error. Calling Close discards any
// remaining samples without replacing the error. A failed discovery socket
// stops answering without stopping the listener.
package xrcelite
