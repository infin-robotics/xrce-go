# Changelog

## 0.1.0 (2026-12-15)

This first release lets a Go application receive telemetry directly from PX4
without running a separate XRCE agent or DDS stack. The library requires Go
1.25 or later, uses only the standard library and doesn't need cgo. The API
is experimental.

### Receiving PX4 telemetry with `xrcelite`

`xrcelite.Listen` serves one PX4 client over UDP. It handles discovery,
session setup, time synchronisation and reconnection. The listener sends
protocol replies but no application data to PX4.

- Read one sample with `Next` or drain the queue with `NextBatch`. Both wait
  if the queue is empty. Use `Iter` or `IterBatches` in a `for range` loop.
- Each sample includes the topic, advertised type, raw payload, byte order,
  receive time and session generation. Your application decodes the payload.
- The listener keeps servicing the protocol even when your application falls
  behind. Once the queue holds 1,024 samples, it drops new arrivals and
  counts them in `Stats().DroppedFull`.

See the [listener example](https://github.com/infin-robotics/xrce-go/blob/main/xrcelite/example_test.go)
or run the [monitor](https://github.com/infin-robotics/xrce-go/tree/main/examples/monitor)
to inspect sessions, active writers and queue drops.

### Building your own agent with `xrce`

The `xrce` package handles sessions, reliable streams, retransmission and
fragment reassembly without doing any I/O. Your application supplies the
transport, clock and operation results, as in the
[session example](https://github.com/infin-robotics/xrce-go/blob/main/example_test.go).

### Compatibility

The core can decode all five `WRITE_DATA` formats. The receive-only
`xrcelite` listener accepts just the single-sample `FORMAT_DATA` used by
PX4. Neither package includes a DDS backend.

We tested interoperability over UDP with the standalone
[eProsima Micro XRCE-DDS C client](https://github.com/infin-robotics/xrce-go/tree/main/tests/client),
including client restarts and recovery from a lost reliable reply.
