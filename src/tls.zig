//! TLS client and server adapters for gRPC, in an opt-in module.
//!
//! The core `grpc` module links no crypto: `message`, `status`, and `Call` carry
//! bytes and know nothing about a socket. This module is the opt-in half. It
//! names `http.tls`, which names `tls`.
//!
//! The TLS integration owns records, the handshake, and read deadlines.
//! HTTP enforces ALPN. gRPC reports call expiry as DEADLINE_EXCEEDED.
//! `serve` and `serveStreaming` accept on the caller's `Io`, handshakes each
//! connection through the blocking `tls_std` server, and run the same handlers
//! as `grpc.server.serve` over the plaintext side. The `ReadinessServer` below
//! is the experimental readiness engine path.

const std = @import("std");
const Io = std.Io;
const mem = std.mem;
const Allocator = std.mem.Allocator;
const builtin = @import("builtin");

const grpc = @import("grpc");
const http = @import("http");
const h2_engine = http.h2.engine;
/// The TLS engines are `http.tls` since the fold; the local name keeps the
/// rest of this file reading as it did under the separate module.
const http_tls = http.tls;
const time = @import("stdx").time;
const tls = @import("tls");
const tls_std = @import("tls_std");

/// `trust`, `host_name`, `now_sec`, and `alpn`. PEM bytes or a trust store the
/// caller holds, and the clock the caller supplies.
pub const Options = http_tls.client.Connection.Options;

pub const Connection = struct {
    io: Io,
    socket: Io.net.Stream,
    tls: http_tls.client.Connection,
    client: grpc.Client,
    open: bool,

    /// Handshakes, then presents a gRPC client over the plaintext side.
    /// On success, this connection owns the socket and `deinit` closes it.
    /// On failure, the caller retains the socket.
    ///
    /// `init` takes a pointer because the gRPC client holds the addresses of the
    /// transport's reader and writer.
    pub fn init(
        self: *Connection,
        allocator: Allocator,
        io: Io,
        socket: Io.net.Stream,
        options: Options,
    ) !void {
        self.io = io;
        self.socket = socket;
        try self.tls.init(allocator, io, socket, options);
        errdefer self.tls.deinit();
        try self.client.initIo(
            allocator,
            io,
            self.tls.reader(),
            self.tls.writer(),
            .{
                .fd = .init(socket.socket.handle),
                // The record layer is between the socket and the bytes, so the
                // transport owns the deadline. Polling the fd here would read
                // ciphertext.
                .deadline_by = .reader,
                .read_deadline = self.tls.readDeadline(),
            },
        );
        self.open = true;
    }

    pub fn deinit(self: *Connection) void {
        if (self.open) {
            self.open = false;
            self.client.deinit();
            self.tls.deinit();
            self.socket.close(self.io);
        }
        self.* = undefined;
    }

    /// Set an absolute awake-clock deadline, or clear it with `.none`.
    /// A gRPC call replaces this deadline with its own before each read wait.
    pub fn setDeadline(self: *Connection, deadline: time.OptionalTimestamp) void {
        self.tls.setDeadline(deadline);
    }

    /// True when the most recent TLS read failed because its deadline passed.
    /// This cause survives the deadline cleanup at the end of `unary`.
    pub fn expired(self: *const Connection) bool {
        const cause = self.tls.readError() orelse return false;
        return cause == error.TimedOut;
    }

    /// One unary call. A deadline that expires is DEADLINE_EXCEEDED, not the
    /// read failure the transport surfaces, because `Io.Reader.Error` has no
    /// timeout to report.
    pub fn unary(
        self: *Connection,
        request: grpc.UnaryRequest,
        reply: []u8,
    ) !grpc.Response {
        defer self.tls.setDeadline(.none);
        return self.client.unary(request, reply);
    }

    /// `unary`, keeping headers, trailers, and error details. The caller
    /// must `deinit` the result.
    pub fn unaryCaptured(
        self: *Connection,
        request: grpc.UnaryRequest,
        reply: []u8,
    ) !grpc.Captured {
        defer self.tls.setDeadline(.none);
        return self.client.unaryCaptured(request, reply);
    }
};

const ServerEngine = switch (builtin.os.tag) {
    .linux => http_tls.h2.engine.tls.epoll,
    .macos => http_tls.h2.engine.tls.kqueue,
    else => @compileError("The TLS readiness server requires Linux or macOS"),
};

/// The HTTP/2 engine configuration, including the TLS transport policy.
/// The caller supplies a certificate chain, a signer, and ALPN `h2`.
/// `common.body_bytes` defaults to 64 KiB of unread streaming input.
/// Buffered mode applies this limit to the complete request body.
pub const ServerOptions = ServerEngine.Config;

/// Buffered or streaming gRPC handlers on the HTTP/2 TLS readiness engine.
/// The server borrows the certificate chain and signer until `deinit`.
///
/// Experimental: this surface will be removed once the `Io`-based `serve`
/// path carries TLS. The readiness engines stay in `baskingspot/http`.
pub const ReadinessServer = struct {
    adapter: grpc.server.Adapter,
    engine: ServerEngine.Server,

    /// Keep `self` at one address after initialization. The HTTP handler
    /// holds a pointer to its adapter. This initializer forces buffered body mode.
    pub fn init(
        self: *ReadinessServer,
        io: Io,
        bind_address: Io.net.IpAddress,
        handler: grpc.server.Handler,
        options: ServerOptions,
    ) !void {
        return self.initLimited(
            io,
            bind_address,
            handler,
            options,
            grpc.message.default_limit,
        );
    }

    /// `init` with the per-message wire and plaintext bound.
    /// `message_limit` bounds each request message, as in `grpc.server.Options`.
    pub fn initLimited(
        self: *ReadinessServer,
        io: Io,
        bind_address: Io.net.IpAddress,
        handler: grpc.server.Handler,
        options: ServerOptions,
        message_limit: u32,
    ) !void {
        var buffered = options;
        buffered.body_mode = .buffered;
        return self.initAdapter(
            io,
            bind_address,
            .initLimited(io, handler, message_limit),
            buffered,
        );
    }

    /// Keep `self` at a stable address until `deinit`. `common.body_bytes`
    /// caps unread input. `Stream.message_limit` bounds message assembly;
    /// `initStreamingLimited` sets that bound to `message_limit`.
    pub fn initStreaming(
        self: *ReadinessServer,
        io: Io,
        bind_address: Io.net.IpAddress,
        handler: grpc.server.StreamingHandler,
        options: ServerOptions,
    ) !void {
        return self.initStreamingLimited(
            io,
            bind_address,
            handler,
            options,
            grpc.message.default_limit,
        );
    }

    /// `initStreaming` with the per-message wire and plaintext bound.
    /// `message_limit` bounds each request message, as in `grpc.server.Options`.
    pub fn initStreamingLimited(
        self: *ReadinessServer,
        io: Io,
        bind_address: Io.net.IpAddress,
        handler: grpc.server.StreamingHandler,
        options: ServerOptions,
        message_limit: u32,
    ) !void {
        var streaming = options;
        streaming.body_mode = .stream;
        return self.initAdapter(
            io,
            bind_address,
            .initStreamingLimited(io, handler, message_limit),
            streaming,
        );
    }

    fn initAdapter(
        self: *ReadinessServer,
        io: Io,
        bind_address: Io.net.IpAddress,
        adapter: grpc.server.Adapter,
        options: ServerOptions,
    ) !void {
        self.adapter = adapter;
        self.engine = try ServerEngine.Server.init(
            io,
            bind_address,
            self.adapter.engine(),
            options,
        );
    }

    pub fn deinit(self: *ReadinessServer) void {
        self.engine.deinit();
        self.* = undefined;
    }

    pub fn address(self: *const ReadinessServer) Io.net.IpAddress {
        return self.engine.address();
    }

    pub fn requestStop(self: *ReadinessServer) void {
        self.engine.requestStop();
    }

    pub fn run(self: *ReadinessServer) !void {
        try self.engine.run();
    }
};

/// Options for `serve` and `serveStreaming`.
// ast-grep-ignore: public-struct-field-default -- options bag: serve sets the transport policy
pub const ServeOptions = struct {
    allocator: Allocator,
    /// Certificate chain, leaf first, DER. Borrowed until `serve` returns.
    /// `tls.CertificateChain.fromPem` builds one from PEM.
    cert_chain: []const []const u8,
    /// Signs CertificateVerify. The private key that produced it must outlive
    /// `serve`. Borrowed.
    signer: tls.signature.Signer,
    /// Maximum unread request bytes in streaming mode, including prefixes.
    /// Buffered mode applies this limit to the complete request body.
    body_bytes: usize = 64 * 1024,
    max_streams: u16 = 64,
    /// Bytes per connection for the HTTP/2 reader. Must be nonzero.
    /// The TLS transport owns the record buffers and the writer.
    read_buffer_bytes: u32 = 16 * 1024,
    /// The HTTP/2 engine sets `session.role` to `.server` and uses the
    /// top-level `max_streams` for both its slots and the session.
    session: http.h2.session.Options = .{ .role = .server },
    /// The largest one request message may be on the wire or decode to.
    /// `body_bytes` bounds unread input; this bounds each message and the
    /// plaintext a compressed message may expand to. A message past it answers
    /// RESOURCE_EXHAUSTED.
    message_limit: u32 = grpc.message.default_limit,
};

/// Accept connections until an unrecoverable accept error. Each connection
/// handshakes on its own task, then runs buffered handlers over the plaintext
/// side, so a handler may block, take locks, and call back into a client.
///
/// The handshake offers and requires ALPN `h2`; a peer that picks anything
/// else, or nothing, ends its connection quietly.
pub fn serve(
    io: Io,
    listener: *Io.net.Server,
    handler: grpc.server.Handler,
    options: ServeOptions,
) Io.net.Server.AcceptError!void {
    return serveLoop(
        io,
        listener,
        grpc.server.Adapter.initLimited(io, handler, options.message_limit),
        options,
    );
}

/// The same loop with streaming handlers.
pub fn serveStreaming(
    io: Io,
    listener: *Io.net.Server,
    handler: grpc.server.StreamingHandler,
    options: ServeOptions,
) Io.net.Server.AcceptError!void {
    return serveLoop(
        io,
        listener,
        grpc.server.Adapter.initStreamingLimited(io, handler, options.message_limit),
        options,
    );
}

/// The accept loop behind `serve` and `serveStreaming`. A connection's own
/// failure, including a refused handshake, ends its task quietly; the error
/// set is the listener's accept errors, the same contract `grpc.server.serve`
/// gives.
fn serveLoop(
    io: Io,
    listener: *Io.net.Server,
    adapter: grpc.server.Adapter,
    options: ServeOptions,
) Io.net.Server.AcceptError!void {
    var group: Io.Group = .init;
    defer group.await(io) catch |err| switch (err) {
        error.Canceled => {},
    };

    while (true) {
        const stream = listener.accept(io) catch |err| switch (err) {
            error.ConnectionAborted, error.WouldBlock => continue,
            error.Canceled => return,
            else => return err,
        };
        group.concurrent(io, serveConnectionTask, .{
            io,
            stream,
            adapter,
            options,
        }) catch |err| switch (err) {
            error.ConcurrencyUnavailable => serveConnection(
                io,
                stream,
                adapter,
                options,
            ) catch continue,
        };
    }
}

fn serveConnectionTask(
    io: Io,
    stream: Io.net.Stream,
    adapter: grpc.server.Adapter,
    options: ServeOptions,
) Io.Cancelable!void {
    serveConnection(io, stream, adapter, options) catch return;
}

/// One TLS connection: handshake, then the h2 engine over the plaintext pair.
fn serveConnection(
    io: Io,
    stream: Io.net.Stream,
    adapter: grpc.server.Adapter,
    options: ServeOptions,
) !void {
    var conn: tls_std.Server = undefined;
    var scratch: tls_std.Server.Scratch = .init;
    try conn.accept(io, stream, .{
        .cert_chain = options.cert_chain,
        .signer = options.signer,
        .alpn = &.{"h2"},
    }, &scratch);
    defer conn.deinit();
    defer conn.close();

    const alpn = conn.selectedAlpn() orelse return error.NoAlpn;
    if (!mem.eql(u8, alpn, "h2")) return error.WrongAlpn;

    const read_buffer = try options.allocator.alloc(u8, options.read_buffer_bytes);
    defer options.allocator.free(read_buffer);
    // `serveIo` writes through the TLS writer, not the config buffer.
    var write_buffer: [1]u8 = undefined;

    var conn_adapter = adapter;
    try h2_engine.direct.serveIo(
        io,
        conn.reader(),
        conn.writer(),
        conn_adapter.engine(),
        .{
            .allocator = options.allocator,
            .read_buffer = read_buffer,
            .write_buffer = &write_buffer,
            .wait_fd = .init(conn.socketHandle()),
            .max_streams = options.max_streams,
            .session = options.session,
            .common = .{ .body_bytes = options.body_bytes },
            .body_mode = switch (adapter.handler) {
                .buffered => .buffered,
                .streaming => .stream,
            },
        },
    );
}

test {
    _ = Connection;
    _ = ReadinessServer;
}
