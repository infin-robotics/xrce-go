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
xrce-test-client [options] ping|discover|sync|publish|script HOST PORT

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
- `discover` runs the client's unicast agent discovery
  (`uxr_discovery_agents`) against `HOST:PORT` from its own socket, sending
  up to `-a` requests `-w` ms apart. It succeeds only when a reply lists
  exactly `HOST:PORT` as an IPv4 locator, and reports any other locator it
  received. The build enables the client's discovery profile for this.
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

- `script` reads commands from stdin, described below.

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

## Script mode

`script` runs one command per line from stdin and writes exactly one reply
line to stdout for each: `ok COMMAND ...` or `err COMMAND: DETAIL`. Tokens
are separated by spaces. `-k`, `-a` and `-w` apply as for the other
commands. Object IDs are 1-4095, decimal or `0x` hexadecimal.

| Command | Effect |
| ------- | ------ |
| `ping` | without a session, a session-less `GET_INFO`; with one, a `GET_INFO` inside it |
| `session` | create a session and the four streams `publish` uses |
| `participant NAME` | create participant 1 from XML in domain 0 with RTPS name `NAME`, then wait for its status |
| `sync` | send `TIMESTAMP` and wait for the reply |
| `writer ID TOPIC TYPE` | create topic, publisher and data writer `ID` (best-effort, transient-local, keep-last) and wait for all three statuses |
| `reader ID TOPIC TYPE` | create topic, subscriber and data reader `ID`, wait for their statuses, then queue `READ_DATA` for the best-effort input stream |
| `replier ID SERVICE REQUEST_TYPE REPLY_TYPE REQUEST_TOPIC REPLY_TOPIC` | create replier `ID` (reliable, persistent, keep-last 1), wait for its status, then queue `READ_DATA` for the reliable input stream |
| `write ID:HEX ...` | queue each sample of 1-1024 bytes for data writer `ID` on the best-effort stream, flushing early only when the buffer is full, then flush |
| `quit` | delete any session and exit |

Status replies name each entity, for example
`ok writer topic=ok publisher=ok datawriter=ok`. A failed command leaves
the client running. Between commands the client runs the session when a
datagram arrives and otherwise every heartbeat interval (about 110 ms), so
it acknowledges, retransmits and sends heartbeats while idle. The client
library postpones its next heartbeat whenever the session runs, so
servicing it more often would suppress heartbeats. At the end
of input it deletes any session and exits like `quit`, without a reply.
A line longer than 16383 bytes or an unterminated final line is a usage
error.

## Output and exit status

Progress goes to stdout as one line per completed step:

```text
session created key=0x12345678
entities created topic=rt/xrce_go/sample type=xrce_go::msg::dds_::Sample_
published count=10
session deleted
```

`ping` prints `ping ok`, `discover` prints `agent found HOST:PORT`, and
`sync` prints `time synced offset_ns=N`.

Each failure writes one line to stderr naming the stage and what the agent
reported. For example:
`create entities: participant=ok topic=no-reply publisher=no-reply datawriter=no-reply`.
The client still deletes an open session before it exits. Exit status 0 means
success, 1 means a failure and 2 means a usage error.

[client]: https://github.com/eProsima/Micro-XRCE-DDS-Client/tree/70924f28b4ce1e0251f5119a0bca610ad06413bb
