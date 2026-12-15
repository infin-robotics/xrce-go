package xrce_test

import (
	"encoding/hex"
	"fmt"
	"time"

	"github.com/infin-robotics/xrce-go"
)

// The driver knows that writer 0x4405 writes a single short, so every
// sample is two octets. Three packed samples arrive: two values, then the
// disposal of the instance the last sample's data identifies. The driver
// executes them and reports one result for the request.
func ExampleDataRepresentation_Samples() {
	var session xrce.Session
	now := time.Unix(123, 0)
	for _, datagram := range []string{
		"8000000000011000585243450100010f123456788100fc01", // CREATE_CLIENT
		"81010000" + "070f2600" + "aa014405" + // best-effort WRITE_DATA, FORMAT_PACKED_SAMPLES
			"00030000" + "64000000" + "88130000" + // base: sequence 100, time 5 s
			"03000000" + "000000001400" + "00010a001100" + "020214001a00", // three deltas
	} {
		packet, err := hex.DecodeString(datagram)
		if err != nil {
			panic(err)
		}
		batch, err := session.Receive(now, packet)
		if err != nil {
			panic(err)
		}
		// Send batch.Packets here.
		for _, request := range batch.Requests {
			w := request.Write
			samples, err := w.Samples(xrce.FixedSize(2))
			result := xrce.OK
			if err != nil {
				result = xrce.InvalidData
			}
			for _, s := range samples {
				switch {
				case s.Info.State&xrce.StateDisposed != 0:
					fmt.Printf("#%d at %v: dispose\n", s.Info.Sequence, s.Info.SessionTime)
				case s.Info.State&xrce.StateUnregistered != 0:
					fmt.Printf("#%d at %v: unregister\n", s.Info.Sequence, s.Info.SessionTime)
				default:
					fmt.Printf("#%d at %v: write %d\n", s.Info.Sequence, s.Info.SessionTime, int16(w.Order.Uint16(s.Data)))
				}
			}
			status, err := session.Complete(now, request, result)
			if err != nil {
				panic(err)
			}
			fmt.Printf("send %x\n", status)
		}
	}
	// Output:
	// #100 at 5s: write 20
	// #101 at 6s: write 17
	// #102 at 7s: dispose
	// send 8101000005010600aa0144050000
}
