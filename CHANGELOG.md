# Changelog

All notable changes to grpc are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- `grpc.server.Options` and `grpc_tls.ServeOptions` accept `read_buffer_bytes` and HTTP/2 `session` options. Plaintext servers also accept `write_buffer_bytes`.
- `grpc_tls.ServeOptions.message_limit` and the readiness server's
  `initLimited` and `initStreamingLimited` limit each request message on TLS
  servers. Messages past the limit answer RESOURCE_EXHAUSTED.

## [0.4.1] - 2026-12-28

### Changed

- The `http` and `tls` pins move to v0.9.1 and v0.12.0. `grpc_tls` consumers
  get one copy each of `stdx`, `http`, `tls`, `crypto`, and `arch`.

## [0.4.0] - 2026-12-27

### Changed

- Public data structs name their constructor and require every field:
  `status.Status` literals need `message` (`Status.init(code)` builds a code-only
  status), `message.Iterator.initLimited(bytes, limit)` sets the receive limit,
  and `server.Response.empty()` is the handler's starting value. `Request`,
  `UnaryRequest`, `KeepAlive`, `Stream.Driver`, and the `*Options` structs keep
  their field defaults as call options.

- `grpc_tls` follows `http` into its folded TLS module: the `http` pin is the
  commit that exposes `http.tls`, and the `tls` pin is v0.6.1. The separate
  `http_tls` import is gone.
- `grpc_tls` builds `baskingspot/tls` with the `auto` crypto backend by
  default, as tls v0.4.5 did, and takes a `-Dcrypto` option (`auto`, `native`,
  `openssl`, `aws-lc`, `boringssl`). `-Dcrypto=native` needs no libcrypto but
  cannot sign RSA.

### Fixed

- grpc compiles again: the `http` pin moves to the commit that uses `stdx
  v0.10.0`, the version grpc already uses.
- The conformance TLS server signs with the credentials the runner supplies
  again. tls v0.5 made `native` its default backend, and native rejects the
  runner's RSA key with `error.RsaUnsupported`, so the server exited before it
  reported an address and every TLS server-mode case failed.
- `server.Options.message_limit` bounds every buffered request message.
  Messages past the limit answer RESOURCE_EXHAUSTED, and limits above 4 MiB
  take effect.
- Buffered and streaming servers grow compressed-message decode buffers from
  at least 64 KiB up to `message_limit`, then shrink them to the decoded size.

## [0.3.3] - 2026-11-23

### Fixed

- `grpc_tls` and the conformance client take libcrypto from the modules they
  import instead of naming `crypto`. With `http v0.8.2` and `tls v0.4.5`, a
  consumer whose aws-lc installs `libcrypto-awslc` and `libssl-awslc` links;
  build that package with `symbolPrefix = null`.

## [0.3.2] - 2026-11-23

### Fixed

- `grpc_tls` and the conformance suite align with `tls v0.4.5` and `http
  v0.8.1`. tls v0.4.5 resolves the libcrypto family through pkg-config, so a
  consumer whose aws-lc installs `libcrypto-awslc` and `libssl-awslc` links;
  build that package with `symbolPrefix = null`.

## [0.3.1] - 2026-11-22

### Fixed

- `grpc_tls` and the conformance suite now align with `http v0.8.0` and
  `tls v0.4.4` (`http_tls.client.Connection.Options.trust` and
  `tls_std.Server.accept`'s scratch argument).

## [0.3.0] - 2026-11-21

### Added

- `KeepAlive` (`idle_time`, `timeout`) and `Client.setKeepAlive` /
  `Client.IoOptions.keepalive` / `readiness.Session.setKeepAlive` send HTTP/2
  PING frames on idle connections and fail open calls with `UNAVAILABLE` when a
  PING goes unanswered past `timeout`.
- `Client.stepUntil`, `Stream.advanceUntil`, and `readiness.Session.waitUntil`
  bound a step by a caller-supplied deadline without expiring open calls.

## [0.2.0] - 2026-11-16

### Added

- The wire compression registry, `grpc.compression`: `gzip`, `deflate` (the
  zlib container, RFC 1950), `snappy` (Google's framed stream format), and
  `zstd`, over `baskingspot/compress`, which is now a required dependency.
  A request sets `encoding_codec` on `Client.unary` or `Client.open` and its
  messages are compressed on the wire under the named `grpc-encoding`; a
  response names its encoding in the head and `Call.nextMessage` decodes it,
  bounded by the call's `message_limit` (the plaintext budget; compressed
  wire bytes stay bounded by the framing limit). The server decodes request
  messages the same way, in both the buffered `server.Handler` path and
  `server.Stream` (whose `initLimited` also threads the limit into the
  framing checks), answers UNIMPLEMENTED with a `grpc-accept-encoding` list
  for a name outside the registry, and answers INTERNAL for a compressed
  frame under identity or bytes that fail their codec. A caller with its own
  bytes keeps the raw primitive: `Call.writeMessageFlagged` writes a
  compressed-flagged frame untouched, `allow_compressed` hands a compressed
  response back whole, and `server.Stream.write` takes framed bytes as-is.
  The connectrpc conformance claim now covers all five registered
  compressions in both directions, cleartext and TLS.

### Fixed

- `Client.open` (and the streaming `ServerStream`) with `encoding_codec` set
  but `encoding` left at the default sent compressed messages with no
  `grpc-encoding` head. The head now derives the field from the codec, as
  the unary path always did.

## [0.1.1] - 2026-11-15

### Changed

- The `http` pin is v0.5.0 and the `tls` pin is v0.4.2, both releases rather
  than commit pins. http renamed the h2 engine module from `blocking` to
  `direct`; the internal call sites follow, and no grpc API changes.

- The client writes a call's HEADERS and DATA frames in one `sendmsg`: both
  drivers (`Client.unary`'s pump and the multiplexed `Client.step`) now queue
  the request body behind the head before the first flush, instead of
  flushing between the two frames. Multiplexed calls coalesce further, so a
  batch of concurrent calls can share one write. One syscall per call less
  on the wire, and a peer that coalesced frames (nghttp2) no longer wins the
  comparison.

### Fixed

- Long-lived connections with heavy call churn no longer slow down as the
  connection ages, and busy connections carry less CPU per call. Both fixes
  ride the `http` pin (`baskingspot/http` `0144d33`, `0266fef`, and `0fcded6`,
  whose slot pool is `stdx.slot`, with `stdx` moving to the same commit): the
  session's stream table rebuilds once removals outnumber live streams (each
  gRPC call leaves one tombstone otherwise), and the engine walks live
  streams through a used list instead of scanning every configured slot.
  Per-request server cycles fell 63% (9,840 → 3,606) across the five fixes
  below, and single-connection capacity rose 60% (8-byte payloads): the
  stream-table rebuild (`0144d33`), the engine's live-only slot walk
  (`0266fef`), the one-block request-head copy (`5ce1d35`), and the stream
  table that grows with the live count instead of a pre-reserved
  `max_streams` (`4f44384`) — the pre-reserve made every lookup probe long
  chains and every rebuild walk an oversized table — the scatter append
  into the output queue (`465a956`) that stopped staging every outgoing
  frame through a second buffer, and the SIMD field validation
  (`e459b83`..`5acc5c5`) that validates wide header sets a block at a time.
  grpc's own dispatch walks request messages on the stack for the common
  unary case, spilling to the arena only past four messages.

## [0.1.0] - 2026-11-12

### Added

- `message`, `status`, `timeout`, and `head`: the framing layer.
  `message.parseHeader` and `write` handle one length-prefixed frame with no
  allocator; `status` carries the seventeen codes with `parse`, `Code.fromInt`,
  and `decode` for the percent-escaped `grpc-message`; `timeout` reads and
  writes `grpc-timeout` in the coarsest exact unit; `head` builds the request
  fields and validates metadata.
- `Call`: one call over one HTTP/2 stream. It frames the request, reassembles
  response messages across DATA frames, and ends on `grpc-status`, a
  trailers-only head, an HTTP error status, a reset, or a GOAWAY.
- `grpc.Client`: one connection across calls. `unary` and `unaryCaptured`
  return the response, status, and metadata; `open` and `step` run several
  calls at once; `ServerStream` pulls a server-streaming response; `Stream` is
  the byte-oriented facade over a call, shared with the readiness client.
- `server.serve` and `server.serveStreaming` accept on the caller's `Io`, one
  task per connection, so a handler can block and take locks.
  `server.Handler` buffers the request; `server.Stream` answers incrementally,
  full-duplex included, and retains unsent bytes across backpressure.
- `grpc_tls`: the opt-in TLS module. `grpc_tls.Connection` presents a client
  over the plaintext side; `grpc_tls.serve` and `serveStreaming` run the same
  handlers over TLS. The core module links no crypto.
- The experimental readiness surfaces, with removal intended:
  `server.ReadinessServer`, `grpc_tls.ReadinessServer`, and `readiness`.
- The connectrpc conformance suite passes in full: 2,025 cases over the client
  and the server, cleartext and TLS, identity and gzip, and all five stream
  types.
