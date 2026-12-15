package xrce_test

import (
	"encoding/hex"
	"fmt"
	"time"

	"github.com/infin-robotics/xrce-go"
)

// This driver accepts the session but has no entity with ID 0x0013.
// Acknowledge delivery of the DELETE, then report that the object is missing.
func ExampleSession() {
	var session xrce.Session
	now := time.Unix(123, 0)
	for _, datagram := range []string{
		"8000000000011000585243450100010f123456788100fc01", // CREATE_CLIENT
		"8180000003010400002a0013",                         // reliable DELETE
	} {
		packet, err := hex.DecodeString(datagram)
		if err != nil {
			panic(err)
		}
		batch, err := session.Receive(now, packet)
		if err != nil {
			panic(err)
		}
		for _, p := range batch.Packets {
			fmt.Printf("send %x\n", p)
		}
		for _, request := range batch.Requests {
			fmt.Printf("delete object %04x\n", request.Object)
			status, err := session.Complete(now, request, xrce.UnknownReference)
			if err != nil {
				panic(err)
			}
			if status != nil {
				fmt.Printf("send %x\n", status)
			}
		}
	}
	// No ACK arrived before the deadline. Announce the outstanding status.
	for _, p := range session.Tick(session.Deadline()) {
		fmt.Printf("send %x\n", p)
	}
	// Output:
	// send 8100000004010b000000585243450100000000
	// send 810000000a0105000100000080
	// delete object 0013
	// send 8180000005010600002a00138400
	// send 810000000b0105000000000080
}
