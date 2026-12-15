package xrcelite_test

import (
	"context"
	"log"
	"os"
	"os/signal"

	"github.com/infin-robotics/xrce-go/xrcelite"
)

// Print the samples PX4 publishes to an agent on its default port until
// interrupted.
func Example() {
	l, err := xrcelite.Listen(":8888")
	if err != nil {
		log.Fatal(err)
	}
	defer l.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	for s, err := range l.Iter(ctx) {
		if err != nil {
			if ctx.Err() == nil {
				log.Print(err)
			}
			break
		}
		log.Printf("session %d: %s (%s), %d bytes", s.SessionGeneration, s.Topic, s.TypeName, len(s.Payload))
	}
	log.Printf("dropped %d samples while the queue was full", l.Stats().DroppedFull)
}
