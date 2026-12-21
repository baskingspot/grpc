//! A gRPC client over `std.Io`.
//!
//! This is the convenience over `Call`: it runs the socket-facing loop, and the
//! caller owns the stream. `unary` frames one serialized request and returns
//! one response message. `ServerStream` pulls one message at a time.
//! A streaming caller uses `Client.open`, `Call`, and `Client.step`.
//!
//! The `io` value carries the concurrency model. Under `Io.Threaded` a socket
//! wait blocks the calling thread; under an evented `Io` the same call suspends
//! and resumes. Socket calls enforce one absolute deadline across all reads and
//! response messages. `unaryIo` has no clock or socket, so its caller enforces
//! deadlines.

const std = @import("std");
const Io = std.Io;
const math = std.math;
const mem = std.mem;
const Allocator = mem.Allocator;
const posix = std.posix;
const testing = std.testing;

const http = @import("http");
const h2 = http.h2;
const Driver = h2.client.Driver;
const OptionalFd = @import("stdx").posix.OptionalFd;
const time = @import("stdx").time;

const Call = @import("Call.zig");
const compression = @import("compression.zig");
const head = @import("head.zig");
const message = @import("message.zig");
const sim = @import("sim.zig");
const status = @import("status.zig");
/// The module is called `status`, so a method of that name needs a type alias
/// to stay unambiguous.
const Status = status.Status;
const Stream = @import("Stream.zig");
const timeout = @import("timeout.zig");

/// One transport read. A DATA frame carries at most 16 KiB, so most reads end
/// on a frame boundary.
const read_capacity = 16 * 1024;
/// The transport writer's buffer.
const write_capacity = 4 * 1024;
/// h2 caps an outbound frame at 16 KiB, so one frame and its nine-byte header
/// fit. A buffer smaller than a queued frame makes `nextFrame` fail rather than
/// overrun.
const frame_capacity = 16 * 1024 + 9;

// ast-grep-ignore: public-struct-field-default -- per-call options: a call sets only its fields
pub const Request = struct {
    /// `:authority`, as in `host:port`.
    authority: []const u8,
    service: []const u8,
    method: []const u8,
    /// Framed request messages, from `message.write`.
    body: []const u8 = &.{},
    /// `.https` when the transport under the reader and writer is TLS.
    scheme: http.client.Scheme = .http,
    /// The caller writes the request messages itself with `Call.writeMessage`
    /// and finishes with `Call.closeSend`, so the send side stays open.
    /// When false, `body` is the complete framed request.
    streaming: bool = false,
    /// Compress each request message with this codec: the frame flag is set,
    /// and `grpc-encoding` names the codec. `body` and the streaming writes
    /// go through `Call.writeMessage`, which applies it; a caller with
    /// pre-compressed bytes leaves this null and writes through
    /// `writeMessageFlagged` itself, with `encoding` naming what it sent.
    encoding_codec: ?*const compression.Codec = null,
    /// `grpc-encoding`, when this call compresses its messages. Derived from
    /// `encoding_codec` when both would apply.
    encoding: []const u8 = "identity",
    /// `grpc-accept-encoding`: every encoding this client can read. The
    /// default advertises the whole registry, because the library decodes
    /// every member of it.
    accept_encoding: []const u8 = "identity," ++ compression.accept_all,
    /// The largest response message this call accepts, before decompression.
    /// Null uses the message frame's default.
    message_limit: ?u32 = null,
    /// Relative call timeout. `.none` leaves the call without a deadline.
    timeout: time.OptionalDuration = .none,
    metadata: []const http.Header = &.{},
};

/// One request message for the unary helpers. The codec supplies the bytes.
// ast-grep-ignore: public-struct-field-default -- per-call options: a call sets only its fields
pub const UnaryRequest = struct {
    authority: []const u8,
    service: []const u8,
    method: []const u8,
    /// Serialized message bytes without the five-byte gRPC prefix.
    /// The helper copies these bytes before its first transport write.
    message: []const u8 = &.{},
    /// The message already uses `encoding`. The helper does not compress it.
    compressed: bool = false,
    scheme: http.client.Scheme = .http,
    /// Compress the request message with this codec; the helper frames and
    /// flags it. Without one, `message` is delivered as the caller's bytes
    /// through the raw primitive.
    encoding_codec: ?*const compression.Codec = null,
    encoding: []const u8 = "identity",
    accept_encoding: []const u8 = "identity," ++ compression.accept_all,
    /// The largest response message this call accepts, before decompression.
    message_limit: ?u32 = null,
    /// Relative call timeout. `.none` leaves the call without a deadline.
    timeout: time.OptionalDuration = .none,
    metadata: []const http.Header = &.{},

    fn validate(self: UnaryRequest) !void {
        if (self.message.len > message.max_length) return error.MessageTooLarge;
        _ = math.add(usize, message.prefix_len, self.message.len) catch
            return error.MessageTooLarge;
    }

    fn callRequest(self: UnaryRequest) Request {
        return .{
            .authority = self.authority,
            .service = self.service,
            .method = self.method,
            .scheme = self.scheme,
            .streaming = true,
            .encoding_codec = self.encoding_codec,
            .encoding = if (self.encoding_codec) |codec| codec.name else self.encoding,
            .accept_encoding = self.accept_encoding,
            .message_limit = self.message_limit,
            .timeout = self.timeout,
            .metadata = self.metadata,
        };
    }

    fn writeTo(self: UnaryRequest, call: *Call) !void {
        // With a codec, `writeMessage` compresses and flags. Without one the
        // bytes are the caller's, delivered through the raw primitive.
        if (self.encoding_codec != null) {
            try call.writeMessage(self.message);
        } else {
            try call.writeMessageFlagged(self.message, self.compressed);
        }
        call.closeSend();
    }
};

pub const Config = struct {
    allocator: Allocator,
    /// Destination for the response: the message first, then the status text.
    /// Both `Response.message` and `Response.status.message` borrow it. A
    /// message that does not fit is `error.MessageTooLarge`; the message is
    /// never truncated. The status text takes only the space left after the
    /// message and is cut to fit, possibly to empty, while `status.code` is
    /// always the peer's. Size it for the message plus the longest status text
    /// you need whole.
    message: []u8,
};

pub const Response = struct {
    status: Status,
    /// The response message with the length prefix removed, a prefix of
    /// `Config.message`. Empty when the call carried no message.
    message: []const u8,
    // `status.message` borrows `Config.message` after `message` and is
    // truncated to the space left there.
};

/// A unary response that keeps the metadata `Response` drops.
///
/// The status text, the message bytes, and nothing else live in the caller's
/// reply buffer. The status text is truncated to the space left after the
/// message; for the whole text give the reply buffer room for it, or read the
/// untruncated `grpc-message` field from `headers` or `trailers`. Those, and
/// the error details, are copies in this capture's own arena, so they stay
/// valid until `deinit` and not past it.
/// Copy anything that must outlive the capture.
pub const Captured = struct {
    arena: std.heap.ArenaAllocator,
    /// The first status the peer sent, or the local transport status.
    /// `status.message` borrows the reply buffer after `message`, truncated to
    /// the space left there. `status.code` is never altered.
    status: Status,
    /// The response message with its prefix removed, a prefix of the reply
    /// buffer. Empty when the call carried no message.
    message: []const u8,
    /// The response head's fields, or null when no head arrived. A
    /// trailers-only answer keeps its `grpc-status` and custom fields here and
    /// has no `trailers`.
    headers: ?http.Headers,
    /// The trailing fields, or null when the peer sent none.
    trailers: ?http.Headers,
    /// The decoded `grpc-status-details-bin` value: a serialized
    /// `google.rpc.Status`, or empty. Parsing it is the caller's codec's job.
    error_details: []const u8,

    pub fn deinit(self: *Captured) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

pub const Error = error{
    /// A unary call got a second message. The RPC is not unary.
    TooManyMessages,
    /// The request exceeds the wire length, or the response does not fit its destination.
    MessageTooLarge,
    /// The connection stopped accepting input.
    InputFull,
};

/// Send one request and read one response over a caller-owned stream.
pub fn unary(io: Io, stream: Io.net.Stream, request: UnaryRequest, config: Config) !Response {
    var write_buffer: [write_capacity]u8 = undefined;
    var stream_reader = stream.reader(io, &.{});
    var stream_writer = stream.writer(io, &write_buffer);
    return runUnary(&stream_reader.interface, &stream_writer.interface, request, config, .{
        .socket = .{ .io = io, .fd = stream.socket.handle },
    });
}

/// The same call over plaintext reader and writer interfaces. A TLS adapter
/// calls this after its handshake, which is why this takes no stream.
pub fn unaryIo(
    reader: *Io.Reader,
    writer: *Io.Writer,
    request: UnaryRequest,
    config: Config,
) !Response {
    return runUnary(reader, writer, request, config, .reader);
}

fn runUnary(
    reader: *Io.Reader,
    writer: *Io.Writer,
    request: UnaryRequest,
    config: Config,
    wait: Driver.Wait,
) !Response {
    const io: ?Io = switch (wait) {
        .socket => |socket| socket.io,
        .reader => null,
    };
    const deadline = try absoluteDeadline(io, request.timeout);
    try request.validate();
    var read_buffer: [read_capacity]u8 = undefined;
    const frame_buffer = try config.allocator.alloc(u8, frame_capacity);
    defer config.allocator.free(frame_buffer);

    var conn: h2.client.Connection = undefined;
    try conn.init(.{ .allocator = config.allocator });
    defer conn.deinit();

    const raw_request = request.callRequest();
    const stream = try openCall(&conn, config.allocator, raw_request);
    var call: Call = try .init(
        config.allocator,
        stream.call,
        stream.body,
        callOptions(raw_request),
    );
    defer call.deinit();
    call.deadline = deadline;
    try request.writeTo(&call);

    var driver: Driver = undefined;
    driver.init(&conn, reader, writer, .{
        .read_buffer = &read_buffer,
        .frame_buffer = frame_buffer,
        .wait = wait,
    });
    var pump: Pump = .{ .io = io, .driver = &driver, .call = &call };
    try pump.run(.status);
    return collect(&call, config.message);
}

/// Connection-level HTTP/2 PING keepalive policy.
///
/// When `idle_time` is set, the client sends an HTTP/2 PING frame whenever no
/// inbound connection event has been observed for that long while calls are
/// running. If no matching PING ACK (or other inbound peer event) arrives
/// within `timeout`, the connection is treated as dead and open calls fail with
/// `UNAVAILABLE`.
// ast-grep-ignore: public-struct-field-default -- policy bag: a client sets only the knob it tunes
pub const KeepAlive = struct {
    /// How long the connection may sit silently before sending a PING.
    /// `.none` disables keepalive pings.
    idle_time: time.OptionalDuration = .none,
    /// How long to wait for the peer to answer a PING before failing the
    /// connection. Ignored when `idle_time` is `.none`.
    timeout: time.Duration = .fromSecondsComptime(10),
};

pub const KeepAliveState = struct {
    policy: KeepAlive,
    last_activity: time.OptionalTimestamp,
    ping_deadline: time.OptionalTimestamp,
    ping_read_attempted: bool,
    ping_payload: [8]u8,
    ping_seq: u64,
    failed: bool,

    pub fn init() KeepAliveState {
        return .{
            .policy = .{},
            .last_activity = .none,
            .ping_deadline = .none,
            .ping_read_attempted = false,
            .ping_payload = @splat(0),
            .ping_seq = 0,
            .failed = false,
        };
    }

    pub fn configure(self: *KeepAliveState, policy: KeepAlive, now: time.Timestamp) !void {
        if (self.failed) return error.ConnectionClosed;
        if (policy.idle_time.get()) |idle| {
            if (idle.nanoseconds == 0) return error.InvalidKeepAlive;
            if (policy.timeout.nanoseconds == 0) return error.InvalidKeepAlive;
        }
        self.policy = policy;
        self.last_activity = try .init(now);
        self.ping_deadline = .none;
        self.ping_read_attempted = false;
    }

    /// Record an inbound peer event. Locally generated `.closed` events and
    /// mismatched `.ping_ack` payloads do not prove peer liveness and are
    /// ignored.
    pub fn noteEvent(self: *KeepAliveState, event: h2.client.Event, now: time.Timestamp) !void {
        switch (event) {
            .closed => |closed| if (closed.reason == .local) return,
            .ping_ack => |payload| {
                const pending = self.ping_deadline.get() != null;
                if (pending and !mem.eql(u8, &payload, &self.ping_payload)) {
                    return;
                }
            },
            else => {},
        }
        self.last_activity = try .init(now);
        self.ping_deadline = .none;
        self.ping_read_attempted = false;
    }

    /// Mark that a transport read was attempted since the current PING went out.
    pub fn noteReadAttempt(self: *KeepAliveState) void {
        if (self.ping_deadline.get() != null) self.ping_read_attempted = true;
    }

    /// The next keepalive deadline to supply to `Driver.read`. If a PING's
    /// deadline already elapsed while the caller was busy between steps and no
    /// read has been attempted yet, return a short grace deadline in the future
    /// so the driver drains any ACK already buffered before declaring a timeout.
    pub fn nextDeadline(self: *const KeepAliveState, now: time.Timestamp) !time.OptionalTimestamp {
        const idle = self.policy.idle_time.get() orelse return .none;
        if (self.ping_deadline.get()) |deadline| {
            if (!self.ping_read_attempted and now.compare(deadline) != .lt) {
                const grace_ns = @min(
                    self.policy.timeout.nanoseconds,
                    time.Duration.fromMillisecondsComptime(1).nanoseconds,
                );
                const grace: time.OptionalTimestamp = try .init(
                    try now.add(.fromNanoseconds(grace_ns)),
                );
                return grace;
            }
            return self.ping_deadline;
        }
        const last = self.last_activity.get() orelse return .none;
        const next: time.OptionalTimestamp = try .init(try last.add(idle));
        return next;
    }

    /// Send a PING if the connection has been idle for `idle_time` and no PING
    /// is already in flight. Never declares expiry.
    pub fn maybeSendPing(self: *KeepAliveState, now: time.Timestamp) !?[8]u8 {
        const idle = self.policy.idle_time.get() orelse return null;
        if (self.ping_deadline.get() != null) return null;
        const last = self.last_activity.get() orelse {
            self.last_activity = try .init(now);
            return null;
        };
        const due = try last.add(idle);
        if (now.compare(due) == .lt) return null;

        self.ping_seq +%= 1;
        var payload: [8]u8 = undefined;
        mem.writeInt(u64, &payload, self.ping_seq, .big);
        self.ping_payload = payload;
        self.ping_deadline = try .init(try now.add(self.policy.timeout));
        self.ping_read_attempted = false;
        return payload;
    }

    /// Check whether an in-flight PING timed out after a read actually timed out.
    pub fn checkExpired(self: *KeepAliveState, now: time.Timestamp) bool {
        if (self.policy.idle_time.get() == null) return false;
        const deadline = self.ping_deadline.get() orelse return false;
        if (!self.ping_read_attempted) return false;
        if (now.compare(deadline) == .lt) return false;
        self.failed = true;
        return true;
    }
};

pub fn earlierTimestamp(
    current: time.OptionalTimestamp,
    candidate: time.OptionalTimestamp,
) !time.OptionalTimestamp {
    const next = candidate.get() orelse return current;
    if (current.get()) |existing| {
        if (next.compare(existing) == .lt) {
            const value: time.OptionalTimestamp = try .init(next);
            return value;
        }
        return current;
    }
    const value: time.OptionalTimestamp = try .init(next);
    return value;
}

/// A connection that stays open across calls.
///
/// `unary` completes one call before it returns. `open` creates concurrent
/// calls, and `step` drives them through the shared HTTP connection driver.
/// `init` takes a pointer because the h2 stream inside a call points at the
/// connection, and a moved struct would break that pointer.
pub const Client = struct {
    io: Io,
    allocator: Allocator,
    /// Owned and closed by `deinit` when this client opened it.
    socket: ?Io.net.Stream,
    transport_reader: Io.net.Stream.Reader,
    transport_writer: Io.net.Stream.Writer,
    /// The bytes this client reads and writes. A socket client points these at
    /// its own transport pair; a caller with a TLS transport points them at
    /// whatever that transport exposes as plaintext.
    reader: *Io.Reader,
    writer: *Io.Writer,
    /// The socket behind `reader` and `writer`, when there is one to poll for a
    /// deadline. A transport that decrypts in memory has none.
    fd: OptionalFd,
    /// Whether the deadline is enforced by polling the fd or by the reader.
    deadline_by: DeadlineBy,
    read_deadline: ?Driver.ReadDeadline,
    read_buffer: [read_capacity]u8,
    write_buffer: [write_capacity]u8,
    frame: []u8,
    conn: h2.client.Connection,
    driver: Driver,
    keepalive: KeepAliveState,

    /// On success, the client owns the socket and `deinit` closes it.
    /// On failure, the caller retains the socket.
    pub fn init(
        self: *Client,
        allocator: Allocator,
        io: Io,
        socket: Io.net.Stream,
    ) !void {
        self.* = .{
            .io = io,
            .allocator = allocator,
            .socket = socket,
            .transport_reader = socket.reader(io, &.{}),
            .transport_writer = socket.writer(io, &self.write_buffer),
            .reader = &self.transport_reader.interface,
            .writer = &self.transport_writer.interface,
            .fd = .init(socket.socket.handle),
            .deadline_by = .fd,
            .read_deadline = null,
            .read_buffer = undefined,
            .write_buffer = undefined,
            .frame = &.{},
            .conn = undefined,
            .driver = undefined,
            .keepalive = .init(),
        };
        self.frame = try allocator.alloc(u8, frame_capacity);
        errdefer allocator.free(self.frame);
        try self.conn.init(.{ .allocator = allocator });
        self.initDriver();
    }

    /// A client over any byte pair, such as a TLS transport's plaintext side.
    /// The caller owns the reader and the writer, and nothing here closes them.
    ///
    // ast-grep-ignore: public-struct-field-default -- options bag: initIo call sites set one knob
    pub const IoOptions = struct {
        /// The raw socket for every read in `.fd` mode.
        /// The driver consumes prefetched bytes before the next socket read.
        /// A decrypting reader requires `.reader` mode.
        fd: OptionalFd = .none,
        /// Who enforces a deadline. `fd` is right when the reader hands over
        /// the socket's own bytes. `reader` is required when it decrypts,
        /// because reading the fd would feed ciphertext to the connection and
        /// the parser reads the first three bytes as a frame length.
        deadline_by: DeadlineBy = .fd,
        /// The plaintext reader owner's deadline operations. The context must
        /// outlive this client. Required for reader-enforced call deadlines.
        read_deadline: ?Driver.ReadDeadline = null,
        /// Optional HTTP/2 PING keepalive policy for this connection.
        keepalive: KeepAlive = .{},
    };

    pub const DeadlineBy = enum { fd, reader };

    pub fn initIo(
        self: *Client,
        allocator: Allocator,
        io: Io,
        reader: *Io.Reader,
        writer: *Io.Writer,
        options: IoOptions,
    ) !void {
        self.* = .{
            .io = io,
            .allocator = allocator,
            .socket = null,
            .transport_reader = undefined,
            .transport_writer = undefined,
            .reader = reader,
            .writer = writer,
            .fd = options.fd,
            .deadline_by = options.deadline_by,
            .read_deadline = options.read_deadline,
            .read_buffer = undefined,
            .write_buffer = undefined,
            .frame = &.{},
            .conn = undefined,
            .driver = undefined,
            .keepalive = .init(),
        };
        self.frame = try allocator.alloc(u8, frame_capacity);
        errdefer allocator.free(self.frame);
        try self.conn.init(.{ .allocator = allocator });
        errdefer self.conn.deinit();
        self.initDriver();
        if (options.keepalive.idle_time.get() != null) {
            try self.setKeepAlive(options.keepalive);
        }
    }

    /// Configure HTTP/2 PING keepalive on this connection.
    pub fn setKeepAlive(self: *Client, policy: KeepAlive) !void {
        if (policy.idle_time.get() != null and !self.driver.supportsDeadline()) {
            return error.DeadlineUnsupported;
        }
        const now: time.Timestamp = try .fromStd(Io.Clock.now(.awake, self.io));
        try self.keepalive.configure(policy, now);
    }

    pub fn deinit(self: *Client) void {
        self.conn.deinit();
        self.allocator.free(self.frame);
        if (self.socket) |socket| socket.close(self.io);
        self.* = undefined;
    }

    /// The HTTP/2 error code the session reported for this connection, if it
    /// failed. Null means the connection has not failed.
    pub fn connectionError(self: *const Client) ?h2.frame.ErrorCode {
        return self.conn.connectionErrorCode();
    }

    pub fn isPoisoned(self: *const Client) bool {
        return self.driver.isClosed() or self.conn.isPoisoned() or self.keepalive.failed;
    }

    /// Lend a call the byte-stream facade shared with readiness sessions.
    /// The stream borrows this client, `call`, and `calls`; it owns neither the
    /// client nor its socket. `calls` must contain every live call, including
    /// this one, because each `Stream.advance` is exactly `Client.step(calls)`.
    /// `Stream.deinit` deinitializes `call`, not the client. Keep every entry
    /// in the shared `calls` slice initialized until no stream will advance
    /// that group again; entry removal remains the caller's scheduling job.
    pub fn stream(self: *Client, call: *Call, calls: []Call) Stream {
        return .init(call, .{
            .context = self,
            .calls = calls,
            .advance = advanceStream,
            .advance_until = advanceStreamUntil,
            .close = closeStream,
        });
    }

    fn advanceStream(context: *anyopaque, calls: []Call) !bool {
        const self: *Client = @ptrCast(@alignCast(context));
        return self.step(calls);
    }

    fn advanceStreamUntil(
        context: *anyopaque,
        calls: []Call,
        deadline: time.OptionalTimestamp,
    ) !bool {
        const self: *Client = @ptrCast(@alignCast(context));
        return self.stepUntil(calls, deadline);
    }

    fn closeStream(_: *anyopaque, call: *Call) void {
        call.deinit();
    }

    /// Open a call without waiting for its status. The call borrows this
    /// client's connection, so it must be dropped before the client.
    pub fn open(self: *Client, request: Request) !Call {
        if (self.driver.isClosed() or self.keepalive.failed) return error.ConnectionClosed;
        if (request.timeout.get() != null and !self.driver.supportsDeadline()) {
            return error.DeadlineUnsupported;
        }
        const deadline = try absoluteDeadline(self.io, request.timeout);
        const opened = try openCall(&self.conn, self.allocator, request);
        var call: Call = try .init(
            self.allocator,
            opened.call,
            opened.body,
            callOptions(request),
        );
        call.deadline = deadline;
        return call;
    }

    /// Drive every call one step: flush output, pump each request, hand each
    /// queued event to each call, and read when the connection wants input.
    ///
    /// False means no call can make progress right now. An event for a stream
    /// that is not in `calls` is dropped, so the slice must hold every call the
    /// connection carries.
    pub fn step(self: *Client, calls: []Call) !bool {
        return self.stepUntil(calls, .none);
    }

    /// Like `step`, but returns true without expiring calls if `wait_deadline`
    /// elapses while waiting for peer bytes. The caller must check its own
    /// clock to distinguish a deadline wake from protocol progress.
    pub fn stepUntil(
        self: *Client,
        calls: []Call,
        wait_deadline: time.OptionalTimestamp,
    ) !bool {
        if (self.driver.isClosed() or self.keepalive.failed) {
            try self.endCalls(calls);
            return false;
        }
        // The wait ends at the earliest deadline among the calls, keepalive
        // timers, and the caller's optional poll bound.
        var earliest: time.OptionalTimestamp = wait_deadline;
        var handled = false;
        var active_count: u32 = 0;
        const now: time.Timestamp = try .fromStd(Io.Clock.now(.awake, self.io));
        for (calls) |*call| {
            handled = expireCall(call, now) or handled;
            if (call.result() != null) continue;
            active_count += 1;
            earliest = try earlierTimestamp(earliest, call.deadline);
        }

        const driver = &self.driver;

        // Every call's body queues behind its head before the first flush,
        // so HEADERS and DATA coalesce into one write per step; the old
        // order flushed between the frames. Flow control still makes
        // progress: `pump` queues what each stream's credit allows and the
        // flush sends head and partial body together.
        for (calls) |*call| _ = try call.pump();
        const wrote = self.conn.hasPendingOutput();
        if (!try self.flush(calls)) return false;

        while (try self.conn.poll()) |event| {
            const observed: time.Timestamp = try .fromStd(Io.Clock.now(.awake, self.io));
            try self.keepalive.noteEvent(event, observed);
            var matched = false;
            for (calls) |*call| {
                _ = expireCall(call, observed);
                if (event == .data and event.data.stream == call.stream.id) matched = true;
                try call.handle(event);
            }
            if (event == .data and !matched) try event.data.lease.release();
            handled = true;
        }
        if (!try self.flush(calls)) return false;
        if (handled) return true;
        if (active_count == 0) return false;
        if (wrote) return true;

        if (try self.keepalive.maybeSendPing(now)) |payload| {
            try self.conn.ping(&payload);
            return self.flush(calls);
        }

        if (wait_deadline.get()) |wd| {
            if (now.compare(wd) != .lt) return true;
        }

        if (!self.conn.wantsInput() and !driver.hasPendingInput()) {
            try self.endCalls(calls);
            return false;
        }

        earliest = try earlierTimestamp(earliest, try self.keepalive.nextDeadline(now));
        if (earliest.get() != null and !driver.supportsDeadline()) {
            return error.DeadlineUnsupported;
        }
        const read = driver.read(earliest) catch |err| {
            if (!driver.isClosed()) return err;
            try self.endCalls(calls);
            return false;
        };
        return switch (read) {
            .ready => blk: {
                self.keepalive.noteReadAttempt();
                break :blk true;
            },
            .timeout => result: {
                self.keepalive.noteReadAttempt();
                const expired_at: time.Timestamp = try .fromStd(
                    Io.Clock.now(.awake, self.io),
                );
                for (calls) |*call| _ = expireCall(call, expired_at);
                if (self.keepalive.checkExpired(expired_at)) {
                    try self.failKeepAlive(calls);
                    break :result false;
                }
                if (try self.keepalive.maybeSendPing(expired_at)) |payload| {
                    try self.conn.ping(&payload);
                }
                if (!try self.flush(calls)) break :result false;
                break :result true;
            },
            .eof => result: {
                try self.endCalls(calls);
                break :result false;
            },
        };
    }

    fn failKeepAlive(self: *Client, calls: []Call) !void {
        const now = Io.Clock.now(.awake, self.io).nanoseconds;
        for (calls) |*call| {
            const current: time.Timestamp = try .fromStd(.fromNanoseconds(now));
            _ = expireCall(call, current);
            call.abandon(.unavailable, "keepalive ping timeout");
        }
    }

    /// Flush the driver. A terminal write failure ends every unfinished call
    /// as a closed connection, like a terminal read failure, and returns false.
    fn flush(self: *Client, calls: []Call) !bool {
        self.driver.flush() catch |err| {
            if (!self.driver.isClosed()) return err;
            try self.endCalls(calls);
            return false;
        };
        return true;
    }

    fn endCalls(self: *Client, calls: []Call) !void {
        const now = Io.Clock.now(.awake, self.io).nanoseconds;
        for (calls) |*call| {
            const current: time.Timestamp = try .fromStd(.fromNanoseconds(now));
            _ = expireCall(call, current);
            call.abandon(.unavailable, "connection closed");
        }
    }

    /// Write everything queued, and each call's request, without reading. It is
    /// the send half of `step`, for a caller that has to do something between
    /// sending and waiting, such as cancelling after a delay.
    pub fn send(self: *Client, calls: []Call) !void {
        const now = Io.Clock.now(.awake, self.io).nanoseconds;
        const current: time.Timestamp = try .fromStd(.fromNanoseconds(now));
        for (calls) |*call| _ = expireCall(call, current);
        if (!try self.flush(calls)) return;
        for (calls) |*call| _ = try call.pump();
        _ = try self.flush(calls);
    }

    /// Send one serialized message and return one response on this connection.
    /// No other call can remain active. Use `open` and `step` for concurrent calls.
    pub fn unary(self: *Client, request: UnaryRequest, reply: []u8) !Response {
        var call = try self.finishUnary(request);
        defer call.deinit();
        return collect(&call, reply);
    }

    /// `unary`, keeping the response headers, trailers, and error details.
    /// The message and status text go in `reply`; the metadata goes in the
    /// result's arena, so the caller must `deinit` it.
    pub fn unaryCaptured(self: *Client, request: UnaryRequest, reply: []u8) !Captured {
        var call = try self.finishUnary(request);
        defer call.deinit();
        return capture(self.allocator, &call, reply);
    }

    /// Open a unary call, send it, and drive it to its status. The caller
    /// owns the returned call.
    fn finishUnary(self: *Client, request: UnaryRequest) !Call {
        try request.validate();
        var call = try self.open(request.callRequest());
        errdefer call.deinit();
        try request.writeTo(&call);
        var pump: Pump = .{
            .io = self.io,
            .driver = &self.driver,
            .call = &call,
            .keepalive = &self.keepalive,
        };
        try pump.run(.status);
        return call;
    }

    fn initDriver(self: *Client) void {
        const wait: Driver.Wait = if (self.deadline_by == .fd and self.fd.get() != null)
            .{ .socket = .{ .io = self.io, .fd = self.fd.get().? } }
        else
            .reader;
        self.driver.init(&self.conn, self.reader, self.writer, .{
            .read_buffer = &self.read_buffer,
            .frame_buffer = self.frame,
            .wait = wait,
            .read_deadline = self.read_deadline,
        });
    }
};

/// A server-streaming call in progress: the connection, the call, and the
/// socket, so the caller pulls one message at a time.
///
/// `init` takes a pointer because the h2 stream inside the call points at the
/// connection, and a moved struct would break that pointer. The caller keeps it
/// in place and calls `deinit`.
pub const ServerStream = struct {
    io: Io,
    allocator: Allocator,
    socket: Io.net.Stream,
    transport_reader: Io.net.Stream.Reader,
    transport_writer: Io.net.Stream.Writer,
    read_buffer: [read_capacity]u8,
    write_buffer: [write_capacity]u8,
    frame_buffer: []u8,
    conn: h2.client.Connection,
    driver: Driver,
    call: Call,

    /// On success, the stream owns the socket and `deinit` closes it.
    /// If initialization fails, the caller retains the socket.
    pub fn init(
        self: *ServerStream,
        allocator: Allocator,
        io: Io,
        socket: Io.net.Stream,
        request: Request,
    ) !void {
        const deadline = try absoluteDeadline(io, request.timeout);
        self.* = .{
            .io = io,
            .allocator = allocator,
            .socket = socket,
            .transport_reader = socket.reader(io, &.{}),
            .transport_writer = socket.writer(io, &self.write_buffer),
            .read_buffer = undefined,
            .write_buffer = undefined,
            .frame_buffer = &.{},
            .conn = undefined,
            .driver = undefined,
            .call = undefined,
        };
        self.frame_buffer = try allocator.alloc(u8, frame_capacity);
        errdefer allocator.free(self.frame_buffer);

        try self.conn.init(.{ .allocator = allocator });
        errdefer self.conn.deinit();
        self.driver.init(
            &self.conn,
            &self.transport_reader.interface,
            &self.transport_writer.interface,
            .{
                .read_buffer = &self.read_buffer,
                .frame_buffer = self.frame_buffer,
                .wait = .{ .socket = .{ .io = io, .fd = socket.socket.handle } },
            },
        );

        const opened = try openCall(&self.conn, allocator, request);
        self.call = try .init(allocator, opened.call, opened.body, callOptions(request));
        self.call.deadline = deadline;
    }

    pub fn deinit(self: *ServerStream) void {
        self.call.deinit();
        self.conn.deinit();
        self.allocator.free(self.frame_buffer);
        self.socket.close(self.io);
        self.* = undefined;
    }

    /// The next message, or null when the stream ended. Read `status` after
    /// null: it is the answer, and it is UNIMPLEMENTED when the peer sent a
    /// compressed message this layer cannot read.
    ///
    /// The message borrows the call's buffer and is valid until the next
    /// `next` call.
    pub fn next(self: *ServerStream) !?message.Message {
        while (true) {
            if (try self.call.nextMessage()) |found| return found;
            if (self.call.result() != null) return null;

            var pump: Pump = .{
                .io = self.io,
                .driver = &self.driver,
                .call = &self.call,
            };
            try pump.run(.event);
        }
    }

    /// The answer, or null while messages are still arriving.
    pub fn status(self: *const ServerStream) ?Status {
        return self.call.result();
    }
};

/// Internal: shared with `readiness.zig`. A request head waiting for its call.
pub const Opened = struct {
    call: h2.client.Stream,
    body: []const u8,
};

/// Internal: shared with `readiness.zig`.
/// The policy a call needs from the request it belongs to.
pub fn callOptions(request: Request) Call.Options {
    const accept = request.accept_encoding;
    return .{
        .send_closed = !request.streaming,
        .encoding_codec = request.encoding_codec,
        .accepted_encodings = accept,
        .allow_compressed = !mem.eql(u8, accept, "identity"),
        .message_limit = request.message_limit orelse message.default_limit,
    };
}

/// Internal: shared with `readiness.zig`.
pub fn openCall(
    conn: *h2.client.Connection,
    allocator: Allocator,
    request: Request,
) !Opened {
    const path_len = try math.add(
        usize,
        try math.add(usize, request.service.len, request.method.len),
        2,
    );
    // One buffer for the `:path` and the base64 of every binary metadata value.
    var binary_len: usize = 0;
    for (request.metadata) |field| {
        binary_len += field.name.len;
        if (head.isBinary(field.name)) binary_len += head.binaryEncodedLen(field.value);
    }
    const scratch = try allocator.alloc(u8, path_len + binary_len);
    defer allocator.free(scratch);

    const target = try head.path(scratch[0..path_len], .{
        .service = request.service,
        .method = request.method,
    });

    // A codec implies its wire name, so the head matches what `writeMessage`
    // frames. The unary path derives this on its request; deriving here too
    // keeps a direct `open` coherent without the caller passing both fields.
    const encoding: []const u8 = if (request.encoding_codec) |codec|
        codec.name
    else
        request.encoding;
    const field_count = head.fieldCount(.{
        .service = request.service,
        .method = request.method,
        .encoding = encoding,
        .accept_encoding = request.accept_encoding,
        .timeout = request.timeout,
        .metadata = request.metadata,
    });
    const fields = try allocator.alloc(http.Header, field_count);
    defer allocator.free(fields);

    var timeout_buf: [timeout.max_digits + 1]u8 = undefined;
    const written = try head.fields(fields, scratch[path_len..][0..binary_len], &timeout_buf, .{
        .service = request.service,
        .method = request.method,
        .encoding = encoding,
        .accept_encoding = request.accept_encoding,
        .timeout = request.timeout,
        .metadata = request.metadata,
    });

    const stream = try conn.open(.{
        .method = .POST,
        .scheme = request.scheme,
        .authority = request.authority,
        .target = target,
        .headers = written,
    }, false);

    return .{ .call = stream, .body = request.body };
}

/// Internal: shared with `readiness.zig`.
/// When the call must give up, on the clock the wait uses.
pub fn absoluteDeadline(
    io: ?Io,
    budget: time.OptionalDuration,
) time.Timestamp.Error!time.OptionalTimestamp {
    const duration = budget.get() orelse return .none;
    const handle = io orelse return .none;
    const started: time.Timestamp = try .fromStd(Io.Clock.now(.awake, handle));
    return .init(try started.add(duration));
}

/// Internal: shared with `readiness.zig`. Check expiry before request writes
/// and event dispatch. A completed call keeps its first status.
pub fn expireCall(call: *Call, now: time.Timestamp) bool {
    if (call.result() != null) return false;
    const deadline = call.deadline.get() orelse return false;
    if (now.compare(deadline) == .lt) return false;
    call.expire();
    return true;
}

/// One gRPC call over the shared HTTP connection driver.
const Pump = struct {
    io: ?Io,
    driver: *Driver,
    call: *Call,
    keepalive: ?*KeepAliveState = null,

    /// Drive until the status or the next event batch. Read only when the
    /// connection wants input. A null poll means no event is queued.
    fn run(self: *Pump, until: enum { status, event }) !void {
        while (self.call.result() == null) {
            if (try self.advance()) {
                if (until == .event) return;
                continue;
            }
            if (self.keepalive) |ka| {
                if (self.io) |io| {
                    const now: time.Timestamp = try .fromStd(Io.Clock.now(.awake, io));
                    if (try ka.maybeSendPing(now)) |payload| {
                        try self.call.stream.conn.ping(&payload);
                        if (!try self.flush()) return;
                        continue;
                    }
                }
            }
            if (!self.call.stream.conn.wantsInput() and !self.driver.hasPendingInput()) {
                try self.endCall();
                return;
            }
            var deadline = self.call.deadline;
            if (self.keepalive) |ka| {
                if (self.io) |io| {
                    const now: time.Timestamp = try .fromStd(Io.Clock.now(.awake, io));
                    deadline = try earlierTimestamp(deadline, try ka.nextDeadline(now));
                }
            }
            if (deadline.get() != null and !self.driver.supportsDeadline()) {
                return error.DeadlineUnsupported;
            }
            const read = self.driver.read(deadline) catch |err| {
                if (!self.driver.isClosed()) return err;
                try self.endCall();
                return;
            };
            switch (read) {
                .ready => {
                    if (self.keepalive) |ka| ka.noteReadAttempt();
                },
                .timeout => {
                    if (self.keepalive) |ka| ka.noteReadAttempt();
                    if (self.io) |io| {
                        const now: time.Timestamp = try .fromStd(Io.Clock.now(.awake, io));
                        if (expireCall(self.call, now)) {
                            _ = try self.flush();
                            return;
                        }
                        if (self.keepalive) |ka| {
                            if (ka.checkExpired(now)) {
                                self.call.abandon(.unavailable, "keepalive ping timeout");
                                _ = try self.flush();
                                return;
                            }
                            if (try ka.maybeSendPing(now)) |payload| {
                                try self.call.stream.conn.ping(&payload);
                                if (!try self.flush()) return;
                            }
                        }
                    } else {
                        self.call.expire();
                        _ = try self.flush();
                        return;
                    }
                },
                .eof => {
                    try self.endCall();
                    return;
                },
            }
        }
    }

    fn endCall(self: *Pump) !void {
        if (self.io) |io| {
            _ = expireCall(self.call, try .fromStd(Io.Clock.now(.awake, io)));
        }
        self.call.abandon(.unavailable, "connection closed");
    }

    /// Flush the driver. A terminal write failure ends the call as a closed
    /// connection and returns false.
    fn flush(self: *Pump) !bool {
        self.driver.flush() catch |err| {
            if (!self.driver.isClosed()) return err;
            try self.endCall();
            return false;
        };
        return true;
    }

    /// Push queued bytes out and take queued events in. True when an event was
    /// handled: the caller must re-check messages and status before reading.
    fn advance(self: *Pump) !bool {
        var handled = false;
        if (self.io) |io| {
            handled = expireCall(
                self.call,
                try .fromStd(Io.Clock.now(.awake, io)),
            );
        }
        // Queue the request body behind the head before the first flush, so
        // HEADERS and DATA leave in one write. The old order flushed between
        // the two frames, which cost a syscall per call; a peer that coalesced
        // them set the bar this matches. A body too large for the peer's
        // window still makes progress: `pump` queues what credit allows, the
        // flush sends head and partial body together, and the read loop in
        // `run` waits for the window updates that release the rest.
        _ = try self.call.pump();
        if (!try self.flush()) return true;

        while (try self.call.stream.conn.poll()) |event| {
            if (self.io) |io| {
                const observed: time.Timestamp = try .fromStd(Io.Clock.now(.awake, io));
                if (self.keepalive) |ka| try ka.noteEvent(event, observed);
                _ = expireCall(self.call, observed);
            }
            if (event == .data and event.data.stream != self.call.stream.id) {
                try event.data.lease.release();
            } else {
                try self.call.handle(event);
            }
            handled = true;
        }
        if (!try self.flush()) return true;
        return handled;
    }
};

/// Internal: shared with `readiness.zig`.
pub fn collect(call: *Call, reply: []u8) !Response {
    const closed: Status = .{ .code = .unavailable, .message = "connection closed" };

    const first = (try call.nextMessage()) orelse {
        var result: Response = .{ .status = call.result() orelse closed, .message = &.{} };
        copyStatusText(&result.status, reply, 0);
        return result;
    };
    if (first.bytes.len > reply.len) return error.MessageTooLarge;
    // Copy before asking for a second message: the next walk may clear the
    // buffer this slice points into.
    @memcpy(reply[0..first.bytes.len], first.bytes);
    const body = reply[0..first.bytes.len];
    if ((try call.nextMessage()) != null) return error.TooManyMessages;

    var result: Response = .{ .status = call.result() orelse closed, .message = body };
    copyStatusText(&result.status, reply, body.len);
    return result;
}

/// `collect`, plus copies of the call's metadata that outlive it.
fn capture(allocator: Allocator, call: *Call, reply: []u8) !Captured {
    var arena: std.heap.ArenaAllocator = .init(allocator);
    errdefer arena.deinit();
    const response = try collect(call, reply);
    const copies = arena.allocator();
    const head_fields = call.responseHeaders();
    const headers = if (head_fields) |fields| try copyHeaders(copies, fields) else null;
    const trailer_fields = call.responseTrailers();
    const trailers = if (trailer_fields) |fields| try copyHeaders(copies, fields) else null;
    return .{
        .headers = headers,
        .trailers = trailers,
        .error_details = try copies.dupe(u8, call.errorDetails()),
        .arena = arena,
        .status = response.status,
        .message = response.message,
    };
}

fn copyHeaders(arena: Allocator, fields: http.Headers) !http.Headers {
    const items = try arena.alloc(http.Header, fields.items.len);
    for (fields.items, items) |field, *copy| {
        copy.* = .{
            .name = try arena.dupe(u8, field.name),
            .value = try arena.dupe(u8, field.value),
        };
    }
    return .{ .items = items };
}

/// Move the status text into caller storage, after the message, cut to the
/// space left. The call's own arena is freed when it returns, so a status that
/// borrowed it would leave the caller holding a dangling slice. A received
/// status stays a status when its text does not fit.
fn copyStatusText(call_status: *Status, reply: []u8, offset: usize) void {
    const text = call_status.message;
    const kept = @min(text.len, reply.len - offset);
    @memcpy(reply[offset..][0..kept], text[0..kept]);
    call_status.message = reply[offset..][0..kept];
}

test "a unary call over a loopback socket" {
    const address: Io.net.IpAddress = try .parseLiteral("127.0.0.1:0");
    var listener = try address.listen(testing.io, .{ .mode = .stream, .reuse_address = true });
    defer listener.deinit(testing.io);

    var client_address = address;
    client_address.setPort(listener.socket.address.getPort());

    var reply_buffer: [64]u8 = undefined;
    const reply_body = try message.write(&reply_buffer, "world", false);

    var server: sim.Server = .init(
        testing.allocator,
        testing.io,
        &listener,
        .{ .body = reply_body, .code = "0" },
    );
    const thread: std.Thread = try .spawn(.{}, sim.Server.run, .{&server});

    const stream = try client_address.connect(testing.io, .{ .mode = .stream });
    var joined = false;
    defer if (!joined) {
        stream.close(testing.io);
        thread.join();
    };

    var request_buffer: [64]u8 = undefined;
    const request_body = try message.write(&request_buffer, "hello", false);
    var response_message: [256]u8 = undefined;

    const response = try unary(testing.io, stream, .{
        .authority = "127.0.0.1",
        .service = "helloworld.Greeter",
        .method = "SayHello",
        .message = "hello",
    }, .{ .allocator = testing.allocator, .message = &response_message });

    try testing.expectEqual(status.Code.ok, response.status.code);
    try testing.expectEqualStrings("world", response.message);
    try testing.expectEqualStrings("/helloworld.Greeter/SayHello", server.received.targetPath());
    try testing.expectEqualSlices(u8, request_body, server.received.bodyBytes());

    stream.close(testing.io);
    thread.join();
    joined = true;
    try testing.expect(server.result == null);
}

test "captured unary keeps a trailers-only head over a loopback socket" {
    const address: Io.net.IpAddress = try .parseLiteral("127.0.0.1:0");
    var listener = try address.listen(testing.io, .{ .mode = .stream, .reuse_address = true });
    defer listener.deinit(testing.io);
    var client_address = address;
    client_address.setPort(listener.socket.address.getPort());

    const details = "\x08\x05\x12\x04gone\x00\xff";
    var encoded: [64]u8 = undefined;
    const details_text = try head.encodeBinary(&encoded, details);
    const fields = [_]http.Header{
        .{ .name = "grpc-status", .value = "5" },
        .{ .name = "grpc-message", .value = "no such key" },
        .{ .name = "grpc-status-details-bin", .value = details_text },
        .{ .name = "x-only", .value = "head" },
    };
    var server: sim.Server = .init(
        testing.allocator,
        testing.io,
        &listener,
        .{ .trailers_only = true, .headers = &fields },
    );
    const thread: std.Thread = try .spawn(.{}, sim.Server.run, .{&server});

    const socket = try client_address.connect(testing.io, .{ .mode = .stream });
    var client: Client = undefined;
    try client.init(testing.allocator, testing.io, socket);
    var closed = false;
    defer if (!closed) {
        client.deinit();
        thread.join();
    };

    var reply: [64]u8 = undefined;
    var captured = try client.unaryCaptured(.{
        .authority = "127.0.0.1",
        .service = "probe.Probe",
        .method = "Missing",
        .message = "hello",
    }, &reply);
    defer captured.deinit();
    // Another call recycles the connection's event storage and the first
    // call's arena is already gone; the capture owns its bytes.
    var second_reply: [64]u8 = undefined;
    var second = try client.unaryCaptured(.{
        .authority = "127.0.0.1",
        .service = "probe.Probe",
        .method = "Missing",
    }, &second_reply);
    defer second.deinit();
    @memset(&second_reply, 0xaa);

    try testing.expectEqual(status.Code.not_found, captured.status.code);
    try testing.expectEqualStrings("no such key", captured.status.message);
    try testing.expectEqual(@as(usize, 0), captured.message.len);
    try testing.expect(captured.trailers == null);
    try testing.expectEqualStrings("head", captured.headers.?.get("x-only").?);
    try testing.expectEqualStrings("5", captured.headers.?.get("grpc-status").?);
    try testing.expectEqualStrings(details, captured.error_details);
    try testing.expectEqual(status.Code.not_found, second.status.code);
    try testing.expectEqualStrings(details, second.error_details);

    client.deinit();
    closed = true;
    thread.join();
    try testing.expect(server.result == null);
}

test "a status whose text does not fit the reply buffer stays a status" {
    const Case = struct { reply: sim.Reply, body: []const u8, text: []const u8 };
    var framed: [16]u8 = undefined;
    const body = try message.write(&framed, "pong", false);
    const cases = [_]Case{
        .{
            .reply = .{ .trailers_only = true, .headers = &.{
                .{ .name = "grpc-status", .value = "7" },
                .{ .name = "grpc-message", .value = "permission denied" },
            } },
            .body = "",
            .text = "perm",
        },
        .{ .reply = .{ .code = "7", .text = "permission denied" }, .body = "", .text = "perm" },
        // The message fills the buffer, so no status text remains.
        .{ .reply = .{ .body = body, .code = "7", .text = "denied" }, .body = "pong", .text = "" },
    };
    for (cases) |case| {
        for ([_]bool{ false, true }) |captured| {
            const address: Io.net.IpAddress = try .parseLiteral("127.0.0.1:0");
            var listener = try address.listen(testing.io, .{
                .mode = .stream,
                .reuse_address = true,
            });
            defer listener.deinit(testing.io);
            var client_address = address;
            client_address.setPort(listener.socket.address.getPort());
            var server: sim.Server = .init(
                testing.allocator,
                testing.io,
                &listener,
                case.reply,
            );
            const thread: std.Thread = try .spawn(.{}, sim.Server.run, .{&server});
            const socket = try client_address.connect(testing.io, .{ .mode = .stream });
            var client: Client = undefined;
            try client.init(testing.allocator, testing.io, socket);

            var reply: [4]u8 = undefined;
            const request: UnaryRequest = .{
                .authority = "127.0.0.1",
                .service = "probe.Probe",
                .method = "Denied",
            };
            if (captured) {
                var got = try client.unaryCaptured(request, &reply);
                defer got.deinit();
                try testing.expectEqual(status.Code.permission_denied, got.status.code);
                try testing.expectEqualStrings(case.text, got.status.message);
                try testing.expectEqualStrings(case.body, got.message);
            } else {
                const got = try client.unary(request, &reply);
                try testing.expectEqual(status.Code.permission_denied, got.status.code);
                try testing.expectEqualStrings(case.text, got.status.message);
                try testing.expectEqualStrings(case.body, got.message);
            }
            client.deinit();
            thread.join();
        }
    }
}

test "captured unary reports a transport failure without metadata" {
    var reader = Io.Reader.failing;
    var output: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    var reply: [64]u8 = undefined;
    var captured = try client.unaryCaptured(.{
        .authority = "localhost",
        .service = "test.Service",
        .method = "Unary",
    }, &reply);
    defer captured.deinit();
    try testing.expectEqual(status.Code.unavailable, captured.status.code);
    try testing.expectEqualStrings("connection closed", captured.status.message);
    try testing.expect(captured.headers == null);
    try testing.expect(captured.trailers == null);
    try testing.expectEqual(@as(usize, 0), captured.error_details.len);
}

test "unary helpers emit the same bytes as a hand-framed call" {
    for ([_][]const u8{ "", "hello", "\x00\xff\x03" }) |payload| {
        for ([_]bool{ false, true }) |compressed| {
            var expected: [4096]u8 = undefined;
            const framed = try unaryRequestWire(&expected, payload, compressed, .framed);
            var client_wire: [4096]u8 = undefined;
            const client = try unaryRequestWire(&client_wire, payload, compressed, .client);
            try testing.expectEqualSlices(u8, framed, client);
            var interface_wire: [4096]u8 = undefined;
            const interfaces = try unaryRequestWire(
                &interface_wire,
                payload,
                compressed,
                .interfaces,
            );
            try testing.expectEqualSlices(u8, framed, interfaces);
        }
    }
}

fn unaryRequestWire(
    output: []u8,
    payload: []const u8,
    compressed: bool,
    mode: enum { framed, client, interfaces },
) ![]const u8 {
    var reader = Io.Reader.fixed("");
    var writer = Io.Writer.fixed(output);
    const request: UnaryRequest = .{
        .authority = "example.com",
        .service = "test.Service",
        .method = "Unary",
        .message = payload,
        .compressed = compressed,
        .scheme = .https,
        .encoding = if (compressed) "gzip" else "identity",
        .accept_encoding = "gzip,identity",
        .metadata = &.{
            .{ .name = "x-test", .value = "unary" },
            .{ .name = "value-bin", .value = "\x00\xff" },
        },
    };
    var reply: [64]u8 = undefined;
    if (mode == .interfaces) {
        const response = try unaryIo(&reader, &writer, request, .{
            .allocator = testing.allocator,
            .message = &reply,
        });
        try testing.expectEqual(status.Code.unavailable, response.status.code);
        return writer.buffered();
    }
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    if (mode == .client) {
        const response = try client.unary(request, &reply);
        try testing.expectEqual(status.Code.unavailable, response.status.code);
    } else {
        var frame_buffer: [128]u8 = undefined;
        const frame = try message.write(&frame_buffer, payload, compressed);
        var calls: [1]Call = .{try client.open(.{
            .authority = request.authority,
            .service = request.service,
            .method = request.method,
            .body = frame,
            .scheme = request.scheme,
            .encoding = request.encoding,
            .accept_encoding = request.accept_encoding,
            .metadata = request.metadata,
        })};
        defer calls[0].deinit();
        try client.send(&calls);
    }
    return writer.buffered();
}

test "unary keeps its response limit when it opens the raw call" {
    const request: UnaryRequest = .{
        .authority = "localhost",
        .service = "test.Service",
        .method = "Unary",
        .message_limit = 7,
    };
    try testing.expectEqual(@as(u32, 7), callOptions(request.callRequest()).message_limit);
}

test "a server stream yields each message and then the status" {
    const address: Io.net.IpAddress = try .parseLiteral("127.0.0.1:0");
    var listener = try address.listen(testing.io, .{ .mode = .stream, .reuse_address = true });
    defer listener.deinit(testing.io);

    var client_address = address;
    client_address.setPort(listener.socket.address.getPort());

    var reply_buffer: [128]u8 = undefined;
    var reply_len: usize = 0;
    for ([_][]const u8{ "one", "two" }) |text| {
        const frame = try message.write(reply_buffer[reply_len..], text, false);
        reply_len += frame.len;
    }

    var server: sim.Server = .init(
        testing.allocator,
        testing.io,
        &listener,
        .{ .body = reply_buffer[0..reply_len], .code = "0" },
    );
    const thread: std.Thread = try .spawn(.{}, sim.Server.run, .{&server});

    const socket = try client_address.connect(testing.io, .{ .mode = .stream });

    var request_buffer: [64]u8 = undefined;
    const request_body = try message.write(&request_buffer, "hello", false);

    var streaming: ServerStream = undefined;
    try streaming.init(testing.allocator, testing.io, socket, .{
        .authority = "127.0.0.1",
        .service = "helloworld.Greeter",
        .method = "SayHello",
        .body = request_body,
        .timeout = try .init(.fromSecondsComptime(2)),
    });
    const deadline = streaming.call.deadline.get().?;

    const first = (try streaming.next()).?;
    try testing.expectEqualStrings("one", first.bytes);
    const second = (try streaming.next()).?;
    try testing.expectEqualStrings("two", second.bytes);
    try testing.expectEqual(deadline, streaming.call.deadline.get().?);
    try testing.expect((try streaming.next()) == null);
    try testing.expectEqual(status.Code.ok, streaming.status().?.code);

    streaming.deinit();
    thread.join();
    try testing.expect(server.result == null);
}

test "Client.step retains unaccepted input across calls" {
    var reader = Io.Reader.fixed("");
    var sent: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&sent);
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    var calls: [1]Call = .{try client.open(.{
        .authority = "example.com",
        .service = "test.Service",
        .method = "Large",
    })};
    defer calls[0].deinit();
    try client.send(&calls);

    var peer: h2.Session = try .init(testing.allocator, .{ .role = .server });
    defer peer.deinit(testing.allocator);
    try testing.expectEqual(writer.buffered().len, peer.receive(writer.buffered()));
    while (try peer.nextEvent(testing.allocator)) |_| {}
    try peer.submitResponse(testing.allocator, calls[0].stream.id, .{
        .status = .ok,
        .content_type = "application/grpc",
    }, false);
    const payload: [32 * 1024]u8 = @splat(0xa7);
    var framed: [payload.len + message.prefix_len]u8 = undefined;
    const body = try message.write(&framed, &payload, false);
    var body_offset: usize = 0;
    while (body_offset < body.len) {
        const accepted = try peer.submitData(
            testing.allocator,
            calls[0].stream.id,
            body[body_offset..],
            false,
        );
        try testing.expect(accepted != 0);
        body_offset += accepted;
    }
    const trailers = [_]http.Header{.{ .name = "grpc-status", .value = "0" }};
    try peer.submitTrailers(testing.allocator, calls[0].stream.id, &trailers);

    var wire: [40 * 1024]u8 = undefined;
    var wire_len: usize = 0;
    while (true) {
        const n = peer.send(wire[wire_len..]);
        if (n == 0) break;
        wire_len += n;
    }
    reader = .fixed(wire[0..wire_len]);

    // Full-size DATA frames cross the driver's reads. One read must retain
    // the next frame while the connection waits for its caller to poll.
    var saw_pending = false;
    var turns: usize = 0;
    while (calls[0].result() == null and turns < 20) : (turns += 1) {
        _ = try client.step(&calls);
        saw_pending = saw_pending or client.driver.hasPendingInput();
    }
    try testing.expect(calls[0].result() != null);
    try testing.expectEqual(status.Code.ok, calls[0].result().?.code);
    const found = (try calls[0].nextMessage()).?;
    try testing.expectEqualSlices(u8, &payload, found.bytes);
    try testing.expect(saw_pending);
}

test "one connection serves two calls in sequence" {
    const address: Io.net.IpAddress = try .parseLiteral("127.0.0.1:0");
    var listener = try address.listen(testing.io, .{ .mode = .stream, .reuse_address = true });
    defer listener.deinit(testing.io);

    var client_address = address;
    client_address.setPort(listener.socket.address.getPort());

    var reply_buffer: [64]u8 = undefined;
    const reply_body = try message.write(&reply_buffer, "world", false);

    var server: sim.Server = .init(
        testing.allocator,
        testing.io,
        &listener,
        .{ .body = reply_body, .code = "0" },
    );
    const thread: std.Thread = try .spawn(.{}, sim.Server.run, .{&server});

    const socket = try client_address.connect(testing.io, .{ .mode = .stream });

    var client: Client = undefined;
    try client.init(testing.allocator, testing.io, socket);

    var first_reply: [256]u8 = undefined;
    var second_reply: [256]u8 = undefined;

    const first = try client.unary(.{
        .authority = "127.0.0.1",
        .service = "helloworld.Greeter",
        .method = "SayHello",
        .message = "hello",
    }, &first_reply);
    const second = try client.unary(.{
        .authority = "127.0.0.1",
        .service = "helloworld.Greeter",
        .method = "SayHello",
        .message = "hello",
    }, &second_reply);

    try testing.expectEqual(status.Code.ok, first.status.code);
    try testing.expectEqualStrings("world", first.message);
    try testing.expectEqual(status.Code.ok, second.status.code);
    try testing.expectEqualStrings("world", second.message);

    client.deinit();
    thread.join();
    try testing.expect(server.result == null);
}

test "two calls in flight on one connection" {
    const address: Io.net.IpAddress = try .parseLiteral("127.0.0.1:0");
    var listener = try address.listen(testing.io, .{ .mode = .stream, .reuse_address = true });
    defer listener.deinit(testing.io);

    var client_address = address;
    client_address.setPort(listener.socket.address.getPort());

    var reply_buffer: [64]u8 = undefined;
    const reply_body = try message.write(&reply_buffer, "world", false);

    var server: sim.Server = .init(
        testing.allocator,
        testing.io,
        &listener,
        .{ .body = reply_body, .code = "0" },
    );
    const thread: std.Thread = try .spawn(.{}, sim.Server.run, .{&server});

    const socket = try client_address.connect(testing.io, .{ .mode = .stream });

    var client: Client = undefined;
    try client.init(testing.allocator, testing.io, socket);

    var request_buffer: [64]u8 = undefined;
    const request_body = try message.write(&request_buffer, "hello", false);
    var calls: [2]Call = .{
        try client.open(.{
            .authority = "127.0.0.1",
            .service = "helloworld.Greeter",
            .method = "First",
            .body = request_body,
        }),
        try client.open(.{
            .authority = "127.0.0.1",
            .service = "helloworld.Greeter",
            .method = "Second",
            .body = request_body,
        }),
    };
    var streams = [2]Stream{
        client.stream(&calls[0], &calls),
        client.stream(&calls[1], &calls),
    };
    defer for (&streams) |*stream| stream.deinit();

    // Both calls are open before either finishes: one poll feeds both.
    var rounds: usize = 0;
    while (true) {
        rounds += 1;
        try testing.expect(rounds < 1000);
        if (try streams[0].advance()) continue;

        var pending = false;
        for (&streams) |*stream| {
            if (stream.result() == null) pending = true;
        }
        if (!pending) break;
        // No progress and a call still waiting means the driver lost an event.
        return error.NoProgress;
    }

    for (&streams) |*stream| {
        try testing.expectEqual(status.Code.ok, stream.result().?.code);
        try testing.expect(stream.responseHeaders() != null);
        try testing.expect(stream.responseTrailers() != null);
        const found = (try stream.nextMessage()).?;
        try testing.expectEqualStrings("world", found.bytes);
    }

    client.deinit();
    thread.join();
    try testing.expect(server.result == null);
}

test "a client over an injected reader and writer pair" {
    const address: Io.net.IpAddress = try .parseLiteral("127.0.0.1:0");
    var listener = try address.listen(testing.io, .{ .mode = .stream, .reuse_address = true });
    defer listener.deinit(testing.io);

    var client_address = address;
    client_address.setPort(listener.socket.address.getPort());

    var reply_buffer: [64]u8 = undefined;
    const reply_body = try message.write(&reply_buffer, "world", false);

    var server: sim.Server = .init(
        testing.allocator,
        testing.io,
        &listener,
        .{ .body = reply_body, .code = "0" },
    );
    const thread: std.Thread = try .spawn(.{}, sim.Server.run, .{&server});

    const socket = try client_address.connect(testing.io, .{ .mode = .stream });
    var socket_closed = false;
    defer if (!socket_closed) socket.close(testing.io);
    var write_buffer: [4 * 1024]u8 = undefined;
    var stream_reader = socket.reader(testing.io, &.{});
    var stream_writer = socket.writer(testing.io, &write_buffer);

    // The pair is the caller's, which is the shape a TLS transport presents.
    var client: Client = undefined;
    try client.initIo(
        testing.allocator,
        testing.io,
        &stream_reader.interface,
        &stream_writer.interface,
        .{ .fd = .init(socket.socket.handle) },
    );
    var closed = false;
    defer if (!closed) client.deinit();

    var response_buffer: [64]u8 = undefined;

    const response = try client.unary(.{
        .authority = "127.0.0.1",
        .service = "probe.Probe",
        .method = "Echo",
        .message = "hello",
    }, &response_buffer);
    try testing.expectEqual(status.Code.ok, response.status.code);
    try testing.expectEqualStrings("world", response.message);

    client.deinit();
    closed = true;
    // The client does not own this socket, so this test closes it and the
    // server's read loop sees EOF.
    socket.close(testing.io);
    socket_closed = true;
    thread.join();
    try testing.expect(server.result == null);
}

test "queued resets lose only to deadlines that actually expired" {
    const cases = [_]struct {
        remaining: Io.Duration,
        existing: ?status.Code = null,
        expected: status.Code,
    }{
        .{ .remaining = .fromNanoseconds(-1), .expected = .deadline_exceeded },
        .{ .remaining = .fromSeconds(2), .expected = .cancelled },
        .{ .remaining = .fromNanoseconds(-1), .existing = .internal, .expected = .internal },
    };
    for (cases) |case| {
        var reader: Io.Reader = .fixed("");
        var output: [4096]u8 = undefined;
        var writer: Io.Writer = .fixed(&output);
        var client: Client = undefined;
        try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
        defer client.deinit();
        var calls: [1]Call = .{try client.open(.{
            .authority = "localhost",
            .service = "probe.Probe",
            .method = "Echo",
        })};
        defer calls[0].deinit();
        try client.send(&calls);

        // A peer SETTINGS frame followed by RST_STREAM(CANCEL) on stream 1.
        const incoming = "\x00\x00\x00\x04\x00\x00\x00\x00\x00" ++
            "\x00\x00\x04\x03\x00\x00\x00\x00\x01\x00\x00\x00\x08";
        try testing.expectEqual(incoming.len, client.conn.receive(incoming));
        calls[0].deadline = try .init(try .fromStd(
            Io.Clock.now(.awake, testing.io).addDuration(case.remaining),
        ));
        if (case.existing) |code| calls[0].abandon(code, "original status");
        try testing.expect(try client.step(&calls));
        try testing.expectEqual(case.expected, calls[0].result().?.code);
        if (case.existing != null) {
            try testing.expectEqualStrings("original status", calls[0].result().?.message);
        }
    }
}

test "expired calls need no input and finished deadlines do not govern other calls" {
    var reader: Io.Reader = .fixed("");
    var output: [4096]u8 = undefined;
    var writer: Io.Writer = .fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    var calls: [2]Call = .{
        try client.open(.{
            .authority = "localhost",
            .service = "probe.Probe",
            .method = "First",
        }),
        try client.open(.{
            .authority = "localhost",
            .service = "probe.Probe",
            .method = "Second",
        }),
    };
    defer for (&calls) |*call| call.deinit();
    calls[0].deadline = try .init(try .fromStd(
        Io.Clock.now(.awake, testing.io).subDuration(.fromNanoseconds(1)),
    ));
    try testing.expect(try client.step(calls[0..1]));
    try testing.expectEqual(status.Code.deadline_exceeded, calls[0].result().?.code);
    // The reader reports EOF. A completed deadline must not select a timed
    // socket read or spin instead of letting the other call read its input.
    try client.send(&calls);
    try testing.expect(!try client.step(&calls));
    try testing.expectEqual(status.Code.unavailable, calls[1].result().?.code);
    try testing.expectEqual(status.Code.deadline_exceeded, calls[0].result().?.code);
}

test "step yields after outbound progress before it reads EOF" {
    var reader: Io.Reader = .fixed("\x00\x00\x00\x04\x00\x00\x00\x00\x00");
    var wire: [4096]u8 = undefined;
    var writer: Io.Writer = .fixed(&wire);
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    _ = try client.driver.read(.none);
    while (try client.conn.poll()) |_| {}
    try client.driver.flush();
    var calls: [1]Call = .{try client.open(.{
        .authority = "localhost",
        .service = "test.Service",
        .method = "Echo",
        .streaming = true,
    })};
    var stream = client.stream(&calls[0], &calls);
    defer stream.deinit();
    try testing.expect(try stream.send("ping"));
    try testing.expectEqual(message.prefix_len + "ping".len, stream.pendingBytes());
    try testing.expect(!try stream.send("not queued behind a pending message"));
    try testing.expectEqual(message.prefix_len + "ping".len, stream.pendingBytes());
    try testing.expect(try stream.advance());
    try testing.expect(stream.result() == null);
    try testing.expectEqual(@as(usize, 0), stream.pendingBytes());
    stream.closeSend();
    try testing.expect(try stream.advance());
    try testing.expect(stream.result() == null);
    try testing.expect(!try stream.advance());
    try testing.expectEqual(status.Code.unavailable, stream.result().?.code);
}

test "unsupported deadlines are rejected before a call opens" {
    const options = [_]Client.IoOptions{ .{}, .{ .deadline_by = .reader, .fd = .none } };
    for (options) |io_options| {
        var reader = Io.Reader.failing;
        var output: [4096]u8 = undefined;
        var writer = Io.Writer.fixed(&output);
        var client: Client = undefined;
        try client.initIo(testing.allocator, testing.io, &reader, &writer, io_options);
        defer client.deinit();
        if (client.open(.{
            .authority = "localhost",
            .service = "test.Service",
            .method = "Rejected",
            .timeout = try .init(.fromSecondsComptime(1)),
        })) |opened| {
            var call = opened;
            call.deinit();
            return error.ExpectedDeadlineUnsupported;
        } else |err| try testing.expectEqual(error.DeadlineUnsupported, err);
        try testing.expectEqual(@as(usize, 0), writer.buffered().len);
        var call = try client.open(.{
            .authority = "localhost",
            .service = "test.Service",
            .method = "First",
        });
        defer call.deinit();
        try testing.expectEqual(@as(u31, 1), call.stream.id);
    }
}

test "a terminal reader failure resolves unfinished calls and forbids reuse" {
    var reader = Io.Reader.failing;
    var output: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    var calls: [2]Call = .{
        try client.open(.{ .authority = "localhost", .service = "test.Service", .method = "Live" }),
        try client.open(.{ .authority = "localhost", .service = "test.Service", .method = "Done" }),
    };
    defer for (&calls) |*call| call.deinit();
    calls[1].abandon(.internal, "already resolved");
    try client.send(&calls);
    try testing.expect(!try client.step(&calls));
    try testing.expectEqual(status.Code.unavailable, calls[0].result().?.code);
    try testing.expectEqual(status.Code.internal, calls[1].result().?.code);
    try testing.expect(client.isPoisoned());
    try testing.expectError(error.ConnectionClosed, client.open(.{
        .authority = "localhost",
        .service = "test.Service",
        .method = "AfterFailure",
    }));
}

test "unary reports a terminal reader failure as unavailable" {
    var reader = Io.Reader.failing;
    var output: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    var reply: [64]u8 = undefined;
    const response = try client.unary(.{
        .authority = "localhost",
        .service = "test.Service",
        .method = "Unary",
    }, &reply);
    try testing.expectEqual(status.Code.unavailable, response.status.code);
    try testing.expect(client.isPoisoned());
}

const ReadDeadlineProbe = struct {
    now_ns: u64 = 1000,
    now_count: usize = 0,
    observed: time.OptionalTimestamp = .none,
    expired_flag: bool = false,
    set_count: usize = 0,

    fn now(context: ?*anyopaque, clock: Io.Clock) Io.Timestamp {
        const self: *ReadDeadlineProbe = @ptrCast(@alignCast(context.?));
        const assert = std.debug.assert;
        assert(clock == .awake);
        self.now_count += 1;
        return .fromNanoseconds(self.now_ns);
    }

    fn set(context: *anyopaque, deadline: time.OptionalTimestamp) void {
        const self: *ReadDeadlineProbe = @ptrCast(@alignCast(context));
        self.observed = deadline;
        self.set_count += 1;
        if (deadline.get()) |at| self.now_ns = at.nanoseconds;
        self.expired_flag = deadline.get() != null;
    }

    fn cause(context: *const anyopaque) ?anyerror {
        const self: *const ReadDeadlineProbe = @ptrCast(@alignCast(context));
        return if (self.expired_flag) error.TimedOut else null;
    }

    fn hooks(self: *ReadDeadlineProbe) Driver.ReadDeadline {
        return .{ .context = self, .set = set, .cause = cause };
    }
};

test "one-shot unary starts its deadline before its first allocation" {
    var probe: ReadDeadlineProbe = .{};
    var vtable = testing.io.vtable.*;
    vtable.now = ReadDeadlineProbe.now;
    const io: Io = .{ .userdata = &probe, .vtable = &vtable };
    var reader = Io.Reader.failing;
    var writer = Io.Writer.failing;
    try testing.expectError(error.OutOfMemory, runUnary(&reader, &writer, .{
        .authority = "localhost",
        .service = "test.Service",
        .method = "Unary",
        .timeout = try .init(.fromNanoseconds(100)),
    }, .{
        .allocator = testing.failing_allocator,
        .message = &.{},
    }, .{ .socket = .{ .io = io, .fd = -1 } }));
    try testing.expectEqual(@as(usize, 1), probe.now_count);
}

test "ServerStream starts its deadline before its first allocation" {
    const address: Io.net.IpAddress = try .parse("127.0.0.1", 0);
    var listener = try address.listen(testing.io, .{ .mode = .stream });
    defer listener.deinit(testing.io);
    const socket = try listener.socket.address.connect(testing.io, .{ .mode = .stream });
    defer socket.close(testing.io);
    var probe: ReadDeadlineProbe = .{};
    var vtable = testing.io.vtable.*;
    vtable.now = ReadDeadlineProbe.now;
    const io: Io = .{ .userdata = &probe, .vtable = &vtable };
    var stream: ServerStream = undefined;
    try testing.expectError(error.OutOfMemory, stream.init(testing.failing_allocator, io, socket, .{
        .authority = "localhost",
        .service = "test.Service",
        .method = "Watch",
        .timeout = try .init(.fromNanoseconds(100)),
    }));
    try testing.expectEqual(@as(usize, 1), probe.now_count);
}

test "reader waits share the call deadline across delayed steps and skip finished calls" {
    var probe: ReadDeadlineProbe = .{};
    var vtable = testing.io.vtable.*;
    vtable.now = ReadDeadlineProbe.now;
    const io: Io = .{ .userdata = &probe, .vtable = &vtable };
    var reader = Io.Reader.failing;
    var output: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, io, &reader, &writer, .{
        .deadline_by = .reader,
        .read_deadline = probe.hooks(),
    });
    defer client.deinit();
    var calls: [2]Call = .{
        try client.open(.{
            .authority = "localhost",
            .service = "test.Service",
            .method = "First",
            .timeout = try .init(.fromNanoseconds(100)),
        }),
        try client.open(.{
            .authority = "localhost",
            .service = "test.Service",
            .method = "Second",
            .timeout = try .init(.fromNanoseconds(300)),
        }),
    };
    defer for (&calls) |*call| call.deinit();
    try testing.expectEqual(@as(u64, 1100), calls[0].deadline.get().?.nanoseconds);
    try testing.expectEqual(@as(u64, 1300), calls[1].deadline.get().?.nanoseconds);

    // Advance the clock between open and read. The transport must not start
    // another relative budget or use the finished call on the second wait.
    probe.now_ns = 1050;
    try client.send(&calls);
    try testing.expect(try client.step(&calls));
    try testing.expectEqual(calls[0].deadline, probe.observed);
    try testing.expectEqual(status.Code.deadline_exceeded, calls[0].result().?.code);
    try testing.expect(calls[1].result() == null);
    try client.send(&calls);
    // The first call's expiry reset reports its local close before any read.
    try testing.expect(try client.step(&calls));
    try testing.expectEqual(@as(usize, 1), probe.set_count);
    try testing.expect(try client.step(&calls));
    try testing.expectEqual(calls[1].deadline, probe.observed);
    try testing.expectEqual(status.Code.deadline_exceeded, calls[1].result().?.code);
    try testing.expectEqual(@as(usize, 2), probe.set_count);
}

test "direct Client.unary passes its one absolute deadline to the reader owner" {
    var probe: ReadDeadlineProbe = .{};
    var vtable = testing.io.vtable.*;
    vtable.now = ReadDeadlineProbe.now;
    const io: Io = .{ .userdata = &probe, .vtable = &vtable };
    var reader = Io.Reader.failing;
    var output: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, io, &reader, &writer, .{
        .deadline_by = .reader,
        .read_deadline = probe.hooks(),
    });
    defer client.deinit();
    var reply: [64]u8 = undefined;
    const response = try client.unary(.{
        .authority = "localhost",
        .service = "test.Service",
        .method = "Unary",
        .timeout = try .init(.fromNanoseconds(100)),
    }, &reply);
    try testing.expectEqual(status.Code.deadline_exceeded, response.status.code);
    try testing.expectEqual(@as(u64, 1100), probe.observed.get().?.nanoseconds);
    try testing.expectEqual(@as(usize, 1), probe.set_count);
}

test "late DATA releases leases with an omitted or retained expired call" {
    try lateDataAfterExpiry(false);
    try lateDataAfterExpiry(true);
}

fn lateDataAfterExpiry(retain_expired: bool) !void {
    var reader = Io.Reader.fixed("");
    var output: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    var calls: [2]Call = .{
        try client.open(.{
            .authority = "localhost",
            .service = "test.Service",
            .method = "Expired",
        }),
        try client.open(.{
            .authority = "localhost",
            .service = "test.Service",
            .method = "Next",
        }),
    };
    defer for (&calls) |*call| call.deinit();
    try client.send(&calls);
    calls[0].abandon(.deadline_exceeded, "");
    var peer: h2.Session = try .init(testing.allocator, .{ .role = .server });
    defer peer.deinit(testing.allocator);
    try testing.expectEqual(writer.buffered().len, peer.receive(writer.buffered()));
    while (try peer.nextEvent(testing.allocator)) |_| {}
    var framed: [64]u8 = undefined;
    const body = try message.write(&framed, "response", false);
    const trailers = [_]http.Header{.{ .name = "grpc-status", .value = "0" }};
    for (&calls) |*call| {
        try peer.submitResponse(testing.allocator, call.stream.id, .{
            .status = .ok,
            .content_type = "application/grpc",
        }, false);
        try testing.expectEqual(
            body.len,
            try peer.submitData(testing.allocator, call.stream.id, body, false),
        );
        try peer.submitTrailers(testing.allocator, call.stream.id, &trailers);
    }
    var wire: [4096]u8 = undefined;
    var used: usize = 0;
    while (true) {
        const n = peer.send(wire[used..]);
        if (n == 0) break;
        used += n;
    }
    reader = .fixed(wire[0..used]);
    for (0..16) |_| {
        if (calls[1].result() != null) break;
        _ = try client.step(if (retain_expired) &calls else calls[1..]);
    }
    try testing.expectEqual(status.Code.deadline_exceeded, calls[0].result().?.code);
    try testing.expectEqual(status.Code.ok, calls[1].result().?.code);
    try testing.expectEqualStrings("response", (try calls[1].nextMessage()).?.bytes);
}

test "Client.step resolves unfinished calls at EOF and forbids connection reuse" {
    var reader = Io.Reader.fixed("");
    var output: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    const request: Request = .{
        .authority = "example.com",
        .service = "test.Service",
        .method = "Eof",
    };
    var calls: [2]Call = .{ try client.open(request), try client.open(request) };
    defer calls[0].deinit();
    defer calls[1].deinit();
    calls[1].abandon(.internal, "first status");
    try client.send(&calls);
    try testing.expect(!try client.step(&calls));
    try testing.expect(calls[0].result() != null);
    try testing.expectEqual(status.Code.unavailable, calls[0].result().?.code);
    try testing.expectEqual(status.Code.internal, calls[1].result().?.code);
    try testing.expect(client.isPoisoned());
    try testing.expect(!try client.step(&calls));
    try testing.expectError(error.ConnectionClosed, client.open(request));
}

test "cancel before closeSend still ends the call as cancelled" {
    var reader: Io.Reader = .fixed("");
    var output: [4096]u8 = undefined;
    var writer: Io.Writer = .fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    var request: [64]u8 = undefined;
    var calls: [1]Call = .{try client.open(.{
        .authority = "localhost",
        .service = "probe.Probe",
        .method = "Echo",
        .streaming = true,
        .body = try message.write(&request, "hello", false),
    })};
    defer calls[0].deinit();
    try client.send(&calls);
    try testing.expectEqual(@as(usize, 0), calls[0].pendingBytes());

    try calls[0].cancel();
    calls[0].closeSend();
    var turns: usize = 0;
    while (calls[0].result() == null and turns < 4) : (turns += 1) {
        _ = try client.step(&calls);
    }
    try testing.expectEqual(status.Code.cancelled, calls[0].result().?.code);
    try testing.expectError(error.SendClosed, calls[0].writeMessage("late"));
}

const cancel_frame_tail = "\x00\x00\x00\x08";

/// Count RST_STREAM(CANCEL) frames for `stream` in what a client wrote.
fn countCancels(written: []const u8, stream: u8) usize {
    const frame = "\x00\x00\x04\x03\x00\x00\x00\x00" ++ [1]u8{stream} ++ cancel_frame_tail;
    return mem.count(u8, written, frame);
}

/// Feed the peer's empty SETTINGS so opened streams reach the wire.
fn receiveSettings(client: *Client) !void {
    const incoming = "\x00\x00\x00\x04\x00\x00\x00\x00\x00";
    try testing.expectEqual(incoming.len, client.conn.receive(incoming));
    while (try client.conn.poll()) |_| {}
}

test "an expired call resets its stream once" {
    var reader: Io.Reader = .fixed("");
    var output: [4096]u8 = undefined;
    var writer: Io.Writer = .fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    var calls: [1]Call = .{try client.open(.{
        .authority = "localhost",
        .service = "probe.Probe",
        .method = "Echo",
    })};
    defer calls[0].deinit();
    try client.send(&calls);
    try receiveSettings(&client);
    try client.send(&calls);
    try testing.expectEqual(@as(usize, 0), countCancels(writer.buffered(), 1));

    calls[0].deadline = try .init(try .fromStd(
        Io.Clock.now(.awake, testing.io).subDuration(.fromNanoseconds(1)),
    ));
    try client.send(&calls);
    try testing.expectEqual(status.Code.deadline_exceeded, calls[0].result().?.code);
    try testing.expectEqual(@as(usize, 1), countCancels(writer.buffered(), 1));
    _ = try client.step(&calls);
    try testing.expectEqual(@as(usize, 1), countCancels(writer.buffered(), 1));
}

test "dropping an unresolved call resets it and a resolved call does not" {
    var reader: Io.Reader = .fixed("");
    var output: [4096]u8 = undefined;
    var writer: Io.Writer = .fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    const request: Request = .{
        .authority = "localhost",
        .service = "probe.Probe",
        .method = "Echo",
    };
    var calls: [3]Call = .{
        try client.open(request),
        try client.open(request),
        try client.open(request),
    };
    defer calls[2].deinit();
    try client.send(&calls);
    try receiveSettings(&client);
    try client.send(&calls);
    calls[1].abandon(.internal, "first status");
    calls[0].deinit();
    calls[1].deinit();
    try client.send(calls[2..]);
    try testing.expectEqual(@as(usize, 1), countCancels(writer.buffered(), 1));
    try testing.expectEqual(@as(usize, 0), countCancels(writer.buffered(), 3));
    try testing.expectEqual(@as(usize, 0), countCancels(writer.buffered(), 5));
}

test "cancel resets once, ends the call, and loses to an earlier status" {
    var reader: Io.Reader = .fixed("");
    var output: [4096]u8 = undefined;
    var writer: Io.Writer = .fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    const request: Request = .{
        .authority = "localhost",
        .service = "probe.Probe",
        .method = "Echo",
    };
    var calls: [2]Call = .{ try client.open(request), try client.open(request) };
    defer for (&calls) |*call| call.deinit();
    try client.send(&calls);
    try receiveSettings(&client);
    try client.send(&calls);
    calls[1].abandon(.internal, "first status");
    try calls[0].cancel();
    try calls[0].cancel();
    try calls[1].cancel();
    try client.send(&calls);
    try testing.expectEqual(status.Code.cancelled, calls[0].result().?.code);
    try testing.expectEqual(status.Code.internal, calls[1].result().?.code);
    try testing.expectEqual(@as(usize, 1), countCancels(writer.buffered(), 1));
    try testing.expectEqual(@as(usize, 0), countCancels(writer.buffered(), 3));
}

test "a terminal write failure resolves unfinished calls and forbids reuse" {
    for ([_]bool{ true, false }) |stepping| {
        var reader: Io.Reader = .fixed("");
        var writer = Io.Writer.failing;
        var client: Client = undefined;
        try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
        defer client.deinit();
        const request: Request = .{
            .authority = "localhost",
            .service = "test.Service",
            .method = "Write",
        };
        var calls: [3]Call = .{
            try client.open(request),
            try client.open(request),
            try client.open(request),
        };
        defer for (&calls) |*call| call.deinit();
        calls[1].abandon(.internal, "already resolved");
        calls[2].deadline = try .init(try .fromStd(
            Io.Clock.now(.awake, testing.io).subDuration(.fromNanoseconds(1)),
        ));
        if (stepping) {
            try testing.expect(!try client.step(&calls));
        } else {
            try client.send(&calls);
        }
        try testing.expectEqual(status.Code.unavailable, calls[0].result().?.code);
        try testing.expectEqualStrings("connection closed", calls[0].result().?.message);
        try testing.expectEqual(status.Code.internal, calls[1].result().?.code);
        try testing.expectEqual(status.Code.deadline_exceeded, calls[2].result().?.code);
        try testing.expect(client.isPoisoned());
        try testing.expectError(error.ConnectionClosed, client.open(request));
    }
}

test "unary reports a terminal write failure as unavailable" {
    var reader: Io.Reader = .fixed("");
    var writer = Io.Writer.failing;
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{});
    defer client.deinit();
    var reply: [64]u8 = undefined;
    const response = try client.unary(.{
        .authority = "localhost",
        .service = "test.Service",
        .method = "Unary",
    }, &reply);
    try testing.expectEqual(status.Code.unavailable, response.status.code);
    try testing.expect(client.isPoisoned());
}

test "keepalive sends PING after idle_time and fails when unanswered past timeout" {
    var probe: ReadDeadlineProbe = .{};
    var vtable = testing.io.vtable.*;
    vtable.now = ReadDeadlineProbe.now;
    const io: Io = .{ .userdata = &probe, .vtable = &vtable };
    var reader = Io.Reader.failing;
    var output: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, io, &reader, &writer, .{
        .deadline_by = .reader,
        .read_deadline = probe.hooks(),
        .keepalive = .{
            .idle_time = try .init(.fromNanoseconds(500)),
            .timeout = .fromNanoseconds(200),
        },
    });
    defer client.deinit();

    var calls: [1]Call = .{try client.open(.{
        .authority = "localhost",
        .service = "test.Service",
        .method = "Watch",
        .streaming = true,
    })};
    defer calls[0].deinit();

    // Flush the preface and HEADERS.
    try testing.expect(try client.step(&calls));
    const wrote_before_ping = writer.end;

    // First idle wait arms the idle deadline (1000 + 500 = 1500), wakes on
    // timeout, and flushes an outbound PING frame (9-byte header + 8-byte payload).
    try testing.expect(try client.step(&calls));
    try testing.expectEqual(@as(u64, 1500), probe.observed.get().?.nanoseconds);
    try testing.expectEqual(@as(usize, 17), writer.end - wrote_before_ping);
    const ping_type: u8 = @backingInt(h2.frame.FrameType.ping);
    try testing.expectEqual(ping_type, output[wrote_before_ping + 3]);
    try testing.expectEqual(@as(u8, 0), output[wrote_before_ping + 4]);
    try testing.expect(calls[0].result() == null);

    // Second wait arms the ping timeout (1500 + 200 = 1700); with no ACK,
    // keepalive fails the connection and resolves the open call as UNAVAILABLE.
    try testing.expect(!try client.step(&calls));
    try testing.expectEqual(@as(u64, 1700), probe.observed.get().?.nanoseconds);
    try testing.expectEqual(status.Code.unavailable, calls[0].result().?.code);
    try testing.expectEqualStrings("keepalive ping timeout", calls[0].result().?.message);
    try testing.expect(client.isPoisoned());
    try testing.expectError(error.ConnectionClosed, client.open(.{
        .authority = "localhost",
        .service = "test.Service",
        .method = "After",
    }));
}

test "keepalive resets when the peer answers PING with a matching ACK" {
    var probe: ReadDeadlineProbe = .{};
    var vtable = testing.io.vtable.*;
    vtable.now = ReadDeadlineProbe.now;
    const io: Io = .{ .userdata = &probe, .vtable = &vtable };

    var server: h2.Session = try .init(testing.allocator, .{ .role = .server });
    defer server.deinit(testing.allocator);

    var reader = Io.Reader.failing;
    var output: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, io, &reader, &writer, .{
        .deadline_by = .reader,
        .read_deadline = probe.hooks(),
        .keepalive = .{
            .idle_time = try .init(.fromNanoseconds(500)),
            .timeout = .fromNanoseconds(200),
        },
    });
    defer client.deinit();

    var calls: [1]Call = .{try client.open(.{
        .authority = "localhost",
        .service = "test.Service",
        .method = "Watch",
        .streaming = true,
    })};
    defer calls[0].deinit();

    // Flush preface + HEADERS, then trigger the idle PING at t=1500.
    try testing.expect(try client.step(&calls));
    try testing.expect(try client.step(&calls));
    try testing.expectEqual(@as(u64, 1500), probe.observed.get().?.nanoseconds);

    // Feed client bytes (including the PING) to the h2 server and collect its
    // SETTINGS + PING ACK reply into the client connection.
    const accepted = server.receive(output[0..writer.end]);
    try testing.expectEqual(writer.end, accepted);
    while (try server.nextEvent(testing.allocator)) |_| {}
    var server_reply: [4096]u8 = undefined;
    const reply_len = server.send(&server_reply);
    try testing.expectEqual(reply_len, client.conn.receive(server_reply[0..reply_len]));

    // Advance the clock to t=1600 (before the 1700 ping deadline) and poll the ACK.
    probe.now_ns = 1600;
    try testing.expect(try client.step(&calls));
    try testing.expect(calls[0].result() == null);
    try testing.expect(!client.isPoisoned());

    // Next idle deadline is now 1600 + 500 = 2100, not 1700.
    try testing.expect(try client.step(&calls));
    try testing.expectEqual(@as(u64, 2100), probe.observed.get().?.nanoseconds);
    try testing.expect(calls[0].result() == null);
}

test "stepUntil and Stream.advanceUntil wake on a caller deadline without expiring calls" {
    var probe: ReadDeadlineProbe = .{};
    var vtable = testing.io.vtable.*;
    vtable.now = ReadDeadlineProbe.now;
    const io: Io = .{ .userdata = &probe, .vtable = &vtable };
    var reader = Io.Reader.failing;
    var output: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, io, &reader, &writer, .{
        .deadline_by = .reader,
        .read_deadline = probe.hooks(),
    });
    defer client.deinit();

    var calls: [1]Call = .{try client.open(.{
        .authority = "localhost",
        .service = "test.Service",
        .method = "Watch",
        .streaming = true,
    })};
    var stream = client.stream(&calls[0], &calls);
    defer stream.deinit();

    // Flush preface + HEADERS.
    try testing.expect(try stream.advance());
    // Wait until t=1250; the wake leaves the open call alive.
    const wake: time.OptionalTimestamp = try .init(.fromNanoseconds(1250));
    try testing.expect(try stream.advanceUntil(wake));
    try testing.expectEqual(@as(u64, 1250), probe.observed.get().?.nanoseconds);
    try testing.expect(stream.result() == null);
    try testing.expect(!client.isPoisoned());
}

test "setKeepAlive rejects unsupported deadlines and invalid durations" {
    var reader = Io.Reader.failing;
    var output: [1024]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, testing.io, &reader, &writer, .{
        .deadline_by = .reader,
    });
    defer client.deinit();
    try testing.expectError(error.DeadlineUnsupported, client.setKeepAlive(.{
        .idle_time = try .init(.fromSecondsComptime(10)),
    }));

    var probe: ReadDeadlineProbe = .{};
    var with_deadline: Client = undefined;
    try with_deadline.initIo(testing.allocator, testing.io, &reader, &writer, .{
        .deadline_by = .reader,
        .read_deadline = probe.hooks(),
    });
    defer with_deadline.deinit();
    try testing.expectError(error.InvalidKeepAlive, with_deadline.setKeepAlive(.{
        .idle_time = try .init(.fromNanoseconds(0)),
    }));
    try testing.expectError(error.InvalidKeepAlive, with_deadline.setKeepAlive(.{
        .idle_time = try .init(.fromSecondsComptime(10)),
        .timeout = .fromNanoseconds(0),
    }));
}

test "slow caller reads a buffered PING ACK instead of falsely timing out" {
    var probe: ReadDeadlineProbe = .{};
    var vtable = testing.io.vtable.*;
    vtable.now = ReadDeadlineProbe.now;
    const io: Io = .{ .userdata = &probe, .vtable = &vtable };

    var server: h2.Session = try .init(testing.allocator, .{ .role = .server });
    defer server.deinit(testing.allocator);

    var reader = Io.Reader.failing;
    var output: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, io, &reader, &writer, .{
        .deadline_by = .reader,
        .read_deadline = probe.hooks(),
        .keepalive = .{
            .idle_time = try .init(.fromNanoseconds(500)),
            .timeout = .fromNanoseconds(200),
        },
    });
    defer client.deinit();

    var calls: [1]Call = .{try client.open(.{
        .authority = "localhost",
        .service = "test.Service",
        .method = "Watch",
        .streaming = true,
    })};
    defer calls[0].deinit();

    // Flush preface + HEADERS, then trigger the idle PING at t=1500 (deadline 1700).
    try testing.expect(try client.step(&calls));
    try testing.expect(try client.step(&calls));
    try testing.expectEqual(@as(u64, 1500), probe.observed.get().?.nanoseconds);

    // Server produces SETTINGS + PING ACK; place them in the reader (not conn).
    try testing.expectEqual(writer.end, server.receive(output[0..writer.end]));
    while (try server.nextEvent(testing.allocator)) |_| {}
    var server_reply: [4096]u8 = undefined;
    const reply_len = server.send(&server_reply);
    var reply_reader: Io.Reader = .fixed(server_reply[0..reply_len]);
    client.reader = &reply_reader;
    client.driver.reader = &reply_reader;

    // Caller arrives late at t=1800 (past the 1700 ping deadline). Because no
    // read has been attempted since the PING went out, step reads the buffered
    // ACK first and keeps the connection healthy.
    probe.now_ns = 1800;
    try testing.expect(try client.step(&calls));
    try testing.expect(try client.step(&calls));
    try testing.expect(calls[0].result() == null);
    try testing.expect(!client.isPoisoned());
}

test "local call cancel does not clear an in-flight keepalive PING deadline" {
    var probe: ReadDeadlineProbe = .{};
    var vtable = testing.io.vtable.*;
    vtable.now = ReadDeadlineProbe.now;
    const io: Io = .{ .userdata = &probe, .vtable = &vtable };
    var reader = Io.Reader.failing;
    var output: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, io, &reader, &writer, .{
        .deadline_by = .reader,
        .read_deadline = probe.hooks(),
        .keepalive = .{
            .idle_time = try .init(.fromNanoseconds(500)),
            .timeout = .fromNanoseconds(200),
        },
    });
    defer client.deinit();

    var calls: [2]Call = .{
        try client.open(.{
            .authority = "localhost",
            .service = "test.Service",
            .method = "Watch",
            .streaming = true,
        }),
        try client.open(.{
            .authority = "localhost",
            .service = "test.Service",
            .method = "CancelMe",
            .streaming = true,
        }),
    };
    defer for (&calls) |*call| call.deinit();

    try testing.expect(try client.step(&calls));
    // Trigger PING at t=1500 (ping_deadline = 1700).
    try testing.expect(try client.step(&calls));
    try testing.expectEqual(@as(u64, 1700), client.keepalive.ping_deadline.get().?.nanoseconds);

    // Locally cancel the second call and poll its local .closed event.
    try calls[1].cancel();
    probe.now_ns = 1550;
    try testing.expect(try client.step(&calls));
    // The local close must NOT clear ping_deadline.
    try testing.expectEqual(@as(u64, 1700), client.keepalive.ping_deadline.get().?.nanoseconds);

    // Next wait hits the original 1700 ping deadline and fails the first call.
    try testing.expect(!try client.step(&calls));
    try testing.expectEqual(status.Code.unavailable, calls[0].result().?.code);
    try testing.expectEqualStrings("keepalive ping timeout", calls[0].result().?.message);
    try testing.expect(client.isPoisoned());
    // Re-configuring keepalive must not un-poison a failed connection.
    try testing.expectError(error.ConnectionClosed, client.setKeepAlive(.{}));
    try testing.expect(client.isPoisoned());
}

test "unary respects connection keepalive PING timeout" {
    var probe: ReadDeadlineProbe = .{};
    var vtable = testing.io.vtable.*;
    vtable.now = ReadDeadlineProbe.now;
    const io: Io = .{ .userdata = &probe, .vtable = &vtable };
    var reader = Io.Reader.failing;
    var output: [4096]u8 = undefined;
    var writer = Io.Writer.fixed(&output);
    var client: Client = undefined;
    try client.initIo(testing.allocator, io, &reader, &writer, .{
        .deadline_by = .reader,
        .read_deadline = probe.hooks(),
        .keepalive = .{
            .idle_time = try .init(.fromNanoseconds(500)),
            .timeout = .fromNanoseconds(200),
        },
    });
    defer client.deinit();

    var reply: [64]u8 = undefined;
    const response = try client.unary(.{
        .authority = "localhost",
        .service = "test.Service",
        .method = "SlowUnary",
    }, &reply);
    try testing.expectEqual(status.Code.unavailable, response.status.code);
    try testing.expectEqualStrings("keepalive ping timeout", response.status.message);
    try testing.expect(client.isPoisoned());
}
