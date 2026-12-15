// Package xrce implements the agent side of the Micro XRCE-DDS datagram
// protocol without sockets, goroutines or an internal clock.
//
// # Driving a session
//
// Keep one [Session] per peer. Route each incoming datagram to [Session.Receive],
// send the returned packets and execute the requests in order. Report each
// result with [Session.Complete] and send any packet it returns. A reliable
// stream acknowledges delivery independently of the operation's result.
//
// After each step, use [Session.Deadline] to schedule [Session.Tick] even if
// no packets arrive. Supply time from the same clock throughout. The wall
// component is used for synchronisation; Go's monotonic component, when
// present, is used for scheduling. The driver owns admission and cleanup:
// a client key identifies a client, it does not authenticate a sender.
//
// # Protocol profile
//
// The wire protocol targets DDS-XRCE 1.0 and eProsima Micro XRCE-DDS Client
// 2.4. Use [Discover] before routing to a session to advertise UDP locators.
// A session answers agent queries, time sync, reset and teardown. If a client
// proposes non-empty properties, inspect [Batch.Admission] and call
// [Session.Admit] before continuing. No properties means automatic admission.
// [Batch.Event] observes handshake, ordering and repair decisions for logs
// and counters, and [Session.WindowFull] reports reply backpressure.
//
// CREATE and DELETE describe changes for the driver to apply. [Entity]
// decodes Micro XRCE-DDS binary representations. For clients using the
// DDS-XRCE 1.0 Annex A layout, use [Entity.DecodeStandard] instead. The
// driver resolves references, interprets XML and applies QoS.
//
// For a single FORMAT_DATA write, [Request.Data] holds the sample bytes.
// [DataRepresentation.Samples] handles all five WRITE_DATA formats, including
// disposal and unregistration flags. For batches, supply a [Sizer] for the
// writer's type: the wire format does not delimit individual sample values.
// The driver applies the operations and reports one result for the request.
// READ_DATA exposes the request only. There is no outbound application DATA
// or DDS backend, and no claim of full profile conformance.
//
// Stream zero carries one control submessage per datagram. Numbered streams
// accept multiple operations. Reliable input supports a 16-packet window per
// stream, up to 1 MiB of reordered data per session, and fragment reassembly
// up to one maximum-sized submessage per stream. Packets outside the window
// must be retransmitted. Replies use the built-in best-effort and reliable
// streams. This package does not frame a byte stream or expire inactive peers.
package xrce
