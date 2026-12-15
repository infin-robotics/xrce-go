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
// The target is the DDS-XRCE 1.0 subset used by eProsima Micro XRCE-DDS
// Client 2.4. It covers session setup without optional properties, agent
// activity queries, time sync, reset and teardown, CREATE, DELETE, READ_DATA
// and WRITE_DATA (FORMAT_DATA). The driver interprets entity representations
// and sample data. There is no DDS backend or outbound application data.
//
// Stream zero carries one control submessage per datagram. Numbered streams
// accept multiple operations. Reliable input supports a 16-packet window per
// stream, up to 1 MiB of reordered data per session, and fragment reassembly
// up to one maximum-sized submessage per stream. Packets outside the window
// must be retransmitted. Replies use the built-in best-effort and reliable
// streams. This package does not frame a byte stream or expire inactive peers.
package xrce
