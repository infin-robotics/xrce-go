# xrce-test-client

A small command-line DDS-XRCE client for testing agents over IPv4 UDP. It is
built on the eProsima Micro XRCE-DDS Client at commit
[`70924f2`][client] with Micro-CDR v2.0.1. PX4's fork of the client matches
that revision except for its clock source.

## Build

```console
cmake -S tests/client -B /tmp/xrce-test-client
cmake --build /tmp/xrce-test-client --parallel
/tmp/xrce-test-client/install/bin/xrce-test-client -h
```

This needs CMake 3.16 or later, a C compiler and network access. The build
downloads pinned source archives from GitHub and checks their SHA-256 hashes.
`go test -tags=interop ./...` performs the same build in a temporary directory.

## Usage

```text
xrce-test-client [options] ping|sync|publish HOST PORT

  -r           also set up a data reader and replier (publish only)
  -k KEY       nonzero 32-bit client key (default 0x12345678)
  -t TOPIC     topic name (default rt/xrce_go/sample)
  -n COUNT     samples to publish, 1-1000000 (default 10)
  -i MS        interval between samples (default 10)
  -a ATTEMPTS  attempts to ping, create and delete the session, 1-255 (default 3)
  -w MS        timeout for each ping attempt, entity status and time sync (default 1000)
```

`HOST` must be an IPv4 address.

- `ping` sends a session-less `GET_INFO` and waits `-w` ms for a reply,
  up to `-a` times.
- `sync` creates a session, sends `TIMESTAMP` and waits `-w` ms for a reply,
  then deletes the session.
- `publish` creates a session, then opens reliable and best-effort streams in
  each direction. On the reliable output stream it creates, all with
  `REPLACE`, these entities:
  - a participant from XML (domain 0, name `xrce_test_client`)
  - a binary topic (`-t`, type `xrce_go::msg::dds_::Sample_`)
  - a binary publisher
  - a binary data writer with best-effort, volatile, keep-last 1 QoS

  It waits `-w` ms for all four statuses. Then it writes `COUNT` samples
  as `WRITE_DATA` on best-effort output stream 1, `-i` ms apart, and
  deletes the session. With `-r`, before publishing it also creates a
  subscriber, data reader and replier, checks their creation statuses and
  waits for reliable delivery of both `READ_DATA` requests. It does not
  expect any samples or service requests back.

The session ID is always 0x81. Each create or delete attempt waits about 1 s
for the agent's status, the upstream default. Restarting with the same `-k`
presents the same client key and session ID, so to the agent it looks like
the same client reconnecting.

## Sample payload

Sample *n* runs from 1 to `COUNT`. Each sample follows the 4-byte request and
object ID in its `WRITE_DATA` payload, as 16 bytes of little-endian CDR with
no encapsulation header:

| Offset | Type    | Value      |
| -----: | ------- | ---------- |
|      0 | uint64  | *n* × 1000 |
|      8 | uint32  | *n*        |
|     12 | float32 | *n* × 0.25 |

Sample 1 is `e803000000000000 01000000 0000803e`.

## Output and exit status

Progress goes to stdout as one line per completed step:

```text
session created key=0x12345678
entities created topic=rt/xrce_go/sample type=xrce_go::msg::dds_::Sample_
published count=10
session deleted
```

`ping` prints `ping ok`, and `sync` prints `time synced offset_ns=N`.

Each failure writes one line to stderr naming the stage and what the agent
reported. For example:
`create entities: participant=ok topic=no-reply publisher=no-reply datawriter=no-reply`.
The client still deletes an open session before it exits. Exit status 0 means
success, 1 means a failure and 2 means a usage error.

[client]: https://github.com/eProsima/Micro-XRCE-DDS-Client/tree/70924f28b4ce1e0251f5119a0bca610ad06413bb
