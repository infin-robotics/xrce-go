// Package xrce will implement the OMG DDS-XRCE wire protocol as used by PX4's
// uxrce_dds_client.
//
// The protocol core is planned as a sans-I/O state machine: the caller passes in
// each received datagram together with the current time, and gets back the
// datagrams to send and the events to act on, such as a created session, a
// created entity or a received sample. It performs no network I/O and starts no
// goroutines, so the same code can sit behind UDP, a serial link or a test
// harness.
//
// The package does not export an API yet. The module's tests directory holds a
// C test client, built from the eProsima Micro XRCE-DDS Client revision that
// PX4 uses. It is the planned peer for compatibility tests of this package.
package xrce
