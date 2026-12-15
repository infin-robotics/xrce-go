# xrce-go

[![CI][ci-badge]][ci]
[![Go Reference][reference-badge]][go-reference]
[![License: Apache-2.0][license-badge]][license]

A pure-Go, sans-I/O [DDS-XRCE][spec] agent core. Use it to receive raw
samples from a Micro XRCE-DDS client without running a separate agent or
a DDS stack.

```go
import "github.com/infin-robotics/xrce-go"
```

Keep one `xrce.Session` per peer. Pass each datagram and its arrival time to
`Receive`. Send the returned packets, handle the requests, then call `Complete`
with the actual result of each operation. `Deadline` tells you when to call
`Tick` for reliable delivery, even when the peer is silent.

See the [runnable example](example_test.go) and [package documentation][go-reference]
for the driver contract and supported profile. The API is experimental.

## xrcelite

```go
import "github.com/infin-robotics/xrce-go/xrcelite"
```

`xrcelite` serves one [PX4][px4] `uxrce_dds_client` over UDP on top of the
core session. `Listen` binds the agent port, and `Next` returns each
published sample with its topic, type name and raw payload. It sets up the
session and entities PX4 asks for, but sends no data to the vehicle. See the
[example](xrcelite/example_test.go) and [package documentation][xrcelite-reference]
for peer admission, queueing and shutdown. To watch a client's sessions,
diagnostics and throughput, run `go run ./examples/monitor -listen :8888`
([source](examples/monitor/main.go)).

## Testing

```console
go test -race ./...
go test -race -tags=interop ./...
```

Requires Go 1.25 or later. The `interop` tag builds
[`xrce-test-client`](tests/client) from the pinned eProsima Micro XRCE-DDS
Client sources, which also needs CMake, a C compiler and network access. It
exercises the Go core and `xrcelite` over loopback UDP, including recovery
from a lost reliable reply, client restarts and a stalled consumer. The
library itself does not use cgo.

## Licence

Apache-2.0. See [LICENSE](LICENSE).

[ci]: https://github.com/infin-robotics/xrce-go/actions/workflows/ci.yml
[ci-badge]: https://github.com/infin-robotics/xrce-go/actions/workflows/ci.yml/badge.svg
[go-reference]: https://pkg.go.dev/github.com/infin-robotics/xrce-go
[license]: LICENSE
[license-badge]: https://img.shields.io/badge/license-Apache--2.0-blue.svg
[px4]: https://docs.px4.io/main/en/middleware/uxrce_dds.html
[reference-badge]: https://pkg.go.dev/badge/github.com/infin-robotics/xrce-go.svg
[spec]: https://www.omg.org/spec/DDS-XRCE/
[xrcelite-reference]: https://pkg.go.dev/github.com/infin-robotics/xrce-go/xrcelite