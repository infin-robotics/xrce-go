// Package xrcelite receives the samples that a PX4 uxrce_dds_client
// publishes over UDP, without a separate agent or DDS middleware.
//
// A [Listener] serves one bound UDP socket as the DDS-XRCE agent for one
// client, using the sans-I/O session in the parent package. It answers agent
// discovery, session setup, time synchronisation and the entity creation PX4
// performs, and returns each sample written by a data writer from
// [Listener.Next]. A [Sample] carries the topic and type names the writer's
// topic was created with and the serialised payload exactly as written,
// without an encapsulation header. The advertised type name is a lookup
// key, not a guarantee of schema compatibility. The listener sends protocol
// replies but no application data.
//
// # Peers
//
// The listener neither waits for nor contacts a client. The first client to
// create a session is admitted, and its IP address and client key are pinned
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
// The protocol runs on the listener's own goroutine, so replies,
// acknowledgements and time sync continue while the consumer is slow. Next
// returns samples in FIFO order from a queue of 1024. When the queue is
// full, new samples are dropped and counted in [Stats]. Queued samples keep
// their labels and generation when the client reconnects. Queue counters
// measure local loss only, not datagrams lost in transit.
//
// If the client stops acknowledging reliable replies, the listener keeps
// up to 256 additional operation results pending. Beyond that it continues
// processing requests but drops further results until space is available.
//
// # Shutdown and errors
//
// [Listener.Close] closes the socket, waits for the receiving goroutine to
// exit and discards the queued samples; Next then returns [net.ErrClosed].
// If reading from or writing to the socket fails first, the listener stops,
// and Next returns any queued samples followed by that error. Calling Close
// discards any remaining samples without replacing the error.
package xrcelite
