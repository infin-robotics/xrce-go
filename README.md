# xrce-go

[![CI][ci-badge]][ci]
[![Go Reference][reference-badge]][go-reference]
[![License: Apache-2.0][license-badge]][license]

A pure-Go implementation of [DDS-XRCE][spec] for receiving the uORB topics
that [PX4's uXRCE-DDS client][px4] publishes over UDP, without running the
Micro XRCE-DDS Agent or a DDS stack.

The project is in early development and does not yet export a usable API.

## Planned scope

- `xrce`: the wire protocol as a sans-I/O state machine. Callers supply
  received datagrams and the current time; it returns datagrams to send and
  protocol events. No network I/O or goroutines.
- `xrcelite`: a receive-only UDP listener for PX4 built on `xrce`. It accepts
  PX4's session and entity creation and delivers published samples.

Compatibility targets the eProsima Micro XRCE-DDS Client revision that PX4
builds, over UDP on IPv4.

## Testing

```console
go test -race ./...
go test -race -tags=interop ./...
```

Requires Go 1.25 or later. The `interop` tag builds
[`xrce-test-client`](tests/client) from the pinned eProsima Micro XRCE-DDS
Client sources, which also needs CMake, a C compiler and network access. It
then runs the client against loopback UDP sockets to check its datagrams and
failure handling. The library itself does not use cgo.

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
