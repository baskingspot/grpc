//! A server under test for the connectrpc conformance runner.
//!
//! In server mode the runner writes one `ServerCompatRequest` to this program's
//! stdin and then expects one length-prefixed `ServerCompatResponse` on stdout,
//! carrying the host and port it should dial. This program starts a gRPC server,
//! reports where it listens, and serves the conformance service until the
//! runner terminates the process. TLS credentials come from the runner.

const std = @import("std");
const ascii = std.ascii;
const assert = std.debug.assert;
const ArenaAllocator = std.heap.ArenaAllocator;
const Io = std.Io;
const mem = std.mem;
const Allocator = mem.Allocator;
const stringToEnum = std.meta.stringToEnum;
const testing = std.testing;

const grpc = @import("grpc");
const grpc_tls = @import("grpc_tls");
const http = @import("http");
const pb = @import("protobuf");
const time = @import("stdx").time;
const tls = @import("tls");

const messages = @import("messages.zig");

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const gpa = init.arena.allocator();

    var in_buffer: [16 * 1024]u8 = undefined;
    var stdin_reader = Io.File.stdin().reader(io, &in_buffer);
    const reader = &stdin_reader.interface;

    var out_buffer: [16 * 1024]u8 = undefined;
    var stdout_writer = Io.File.stdout().writer(io, &out_buffer);
    const writer = &stdout_writer.interface;

    var length_bytes: [4]u8 = undefined;
    try reader.readSliceAll(&length_bytes);
    const length = mem.readInt(u32, &length_bytes, .big);
    const body = try gpa.alloc(u8, length);
    try reader.readSliceAll(body);

    var request_reader: Io.Reader = .fixed(body);
    const request = try pb.decodeLeaky(messages.ServerCompatRequest, gpa, &request_reader, .{});

    if (request.protocol != messages.protocol_grpc) return error.UnsupportedProtocol;
    var app: StreamingApp = .{ .app = .{ .limit = request.message_receive_limit } };
    const handler: grpc.server.StreamingHandler = .init(&app, StreamingApp.handle);
    const bind_address: Io.net.IpAddress = try .parseLiteral("127.0.0.1:0");

    // Several legal messages can share one HTTP body. The handler enforces
    // the per-message limit independently of this aggregate body budget.
    const body_bytes = 1024 * 1024;
    if (request.use_tls) {
        if (request.client_tls_cert.len != 0) return error.UnsupportedClientCertificate;
        const creds = request.server_creds orelse return error.MissingTlsCredentials;
        const der = try gpa.alloc(u8, creds.cert.len);
        // The harness accepts at most 16 certificates, including the leaf.
        var chain_storage: [16][]const u8 = undefined;
        const chain: tls.CertificateChain = try .fromPem(creds.cert, der, &chain_storage);
        var key: tls.signature.PrivateKey = try .fromPemAuto(creds.key);
        defer key.deinit();
        try key.pairsWith(chain.slice[0]);

        var listener: Io.net.Server = try bind_address.listen(
            io,
            .{ .mode = .stream, .reuse_address = true },
        );
        defer listener.deinit(io);
        try reportServer(gpa, writer, listener.socket.address, "localhost", creds.cert);
        try grpc_tls.serveStreaming(io, &listener, handler, .{
            .allocator = init.gpa,
            .cert_chain = chain.slice,
            .signer = key.signer(),
            .body_bytes = body_bytes,
        });
        return;
    }

    var listener: Io.net.Server = try bind_address.listen(
        io,
        .{ .mode = .stream, .reuse_address = true },
    );
    defer listener.deinit(io);
    try reportServer(gpa, writer, listener.socket.address, "127.0.0.1", "");
    try grpc.server.serveStreaming(io, &listener, handler, .{
        .allocator = init.gpa,
        .body_bytes = body_bytes,
    });
}

/// Report the listening address to the runner, size-prefixed, as its first
/// message expects. `serve` blocks after this, so the runner connects and
/// drives its cases; the process ends when the runner ends it.
fn reportServer(
    allocator: Allocator,
    writer: *Io.Writer,
    address: Io.net.IpAddress,
    host: []const u8,
    pem_cert: []const u8,
) !void {
    const response: messages.ServerCompatResponse = .{
        .host = host,
        .port = address.getPort(),
        .pem_cert = pem_cert,
    };
    var encoded: Io.Writer.Allocating = .init(allocator);
    defer encoded.deinit();
    try pb.encode(messages.ServerCompatResponse, response, .{}, &encoded.writer);
    var size: [4]u8 = undefined;
    mem.writeInt(u32, &size, @intCast(encoded.written().len), .big);
    try writer.writeAll(&size);
    try writer.writeAll(encoded.written());
    try writer.flush();
}

/// The response payloads and errors, independent of transport scheduling.
const App = struct {
    /// The largest message the runner says it will send. A bigger one must be
    /// rejected with RESOURCE_EXHAUSTED, which several cases check.
    limit: usize = 0,

    const ResponsePhase = enum { before_response, after_response };

    fn handle(
        self: *App,
        request: grpc.server.Request,
        response: *grpc.server.Response,
    ) anyerror!void {
        if (!accept(request, response)) return;
        return self.route(request, response);
    }

    fn accept(request: grpc.server.Request, response: *grpc.server.Response) bool {
        const content_type = request.metadata.get("content-type") orelse "";
        const end = mem.findScalar(u8, content_type, ';') orelse content_type.len;
        const media = mem.trim(u8, content_type[0..end], " \t");
        if (!ascii.eqlIgnoreCase(media, "application/grpc") and
            !ascii.eqlIgnoreCase(media, "application/grpc+proto"))
        {
            response.status = .{ .code = .unimplemented, .message = "unsupported codec" };
            return false;
        }
        return true;
    }

    fn route(self: *App, request: grpc.server.Request, response: *grpc.server.Response) !void {
        const slash = mem.findScalarLast(u8, request.path, '/');
        const method = if (slash) |at| request.path[at + 1 ..] else request.path;

        const Route = enum {
            Unary,
            IdempotentUnary,
            ClientStream,
            ServerStream,
            BidiStream,
            Unimplemented,
        };

        return switch (stringToEnum(Route, method) orelse {
            response.status = .{ .code = .unimplemented, .message = "not implemented yet" };
            return;
        }) {
            .Unary, .IdempotentUnary => self.unary(request, response),
            .ClientStream => self.clientStream(request, response),
            .ServerStream => self.serverStream(request, response),
            .BidiStream => self.bidiStream(request, response),
            .Unimplemented => {
                response.status = .{
                    .code = .unimplemented,
                    .message = "unimplemented on purpose",
                };
                return;
            },
        };
    }

    fn unary(self: *App, request: grpc.server.Request, response: *grpc.server.Response) !void {
        const kind = "UnaryRequest";

        if (request.messages.len != 1) {
            response.status = .{ .code = .unimplemented, .message = "unary takes one message" };
            return;
        }
        const arena = request.arena;
        if (try self.overLimit(request, response)) return;

        // The library decoded any compressed message before the handler saw
        // it, so the bytes here are plaintext.
        const wire = request.messages[0].bytes;

        var reader: Io.Reader = .fixed(wire);
        const decoded = try pb.decodeLeaky(messages.UnaryRequest, arena, &reader, .{});
        const definition: messages.UnaryResponseDefinition =
            decoded.response_definition orelse .{};

        response.headers = try convert(arena, definition.response_headers);
        response.metadata = try convert(arena, definition.response_trailers);

        if (definition.err) |failure| {
            return failWith(
                kind,
                arena,
                request,
                response,
                @fromBackingInt(@intCast(@as(u8, @intCast(failure.code)))),
                failure.message orelse "",
                failure.details,
                .before_response,
            );
        }

        const requests = try arena.alloc(messages.Any, 1);
        requests[0] = .{
            .type_url = "type.googleapis.com/connectrpc.conformance.v1.UnaryRequest",
            .value = wire,
        };

        const reply: messages.UnaryResponse = .{
            .payload = .{
                .data = definition.response_data,
                .request_info = .{
                    .request_headers = try headersOf(arena, request.metadata),
                    .timeout_ms = timeoutOf(request),
                    .requests = requests,
                },
            },
        };

        var encoded: Io.Writer.Allocating = .init(arena);
        try pb.encode(messages.UnaryResponse, reply, .{}, &encoded.writer);
        const messages_out = try arena.alloc([]const u8, 1);
        messages_out[0] = encoded.written();
        response.messages = messages_out;
    }

    /// Build one answer from the first request's definition after upload completion.
    fn clientStream(
        self: *App,
        request: grpc.server.Request,
        response: *grpc.server.Response,
    ) !void {
        const kind = "ClientStreamRequest";

        const arena = request.arena;
        if (try self.overLimit(request, response)) return;
        const definition: messages.UnaryResponseDefinition = blk: {
            if (request.messages.len == 0) break :blk .{};
            const wire = request.messages[0].bytes;
            var reader: Io.Reader = .fixed(wire);
            const decoded = try pb.decodeLeaky(messages.ClientStreamRequest, arena, &reader, .{});
            break :blk decoded.response_definition orelse .{};
        };

        response.headers = try convert(arena, definition.response_headers);
        response.metadata = try convert(arena, definition.response_trailers);
        if (definition.err) |failure| {
            return failWith(
                kind,
                arena,
                request,
                response,
                @fromBackingInt(@intCast(@as(u8, @intCast(failure.code)))),
                failure.message orelse "",
                failure.details,
                .before_response,
            );
        }

        const requests = try arena.alloc(messages.Any, request.messages.len);
        for (request.messages, 0..) |one, at| {
            requests[at] = .{
                .type_url = "type.googleapis.com/connectrpc.conformance.v1.ClientStreamRequest",
                .value = one.bytes,
            };
        }

        const payload: messages.ConformancePayload = .{
            .data = definition.response_data,
            .request_info = .{
                .request_headers = try headersOf(arena, request.metadata),
                .timeout_ms = timeoutOf(request),
                .requests = requests,
            },
        };
        const reply: messages.UnaryResponse = .{ .payload = payload };
        var encoded: Io.Writer.Allocating = .init(arena);
        try pb.encode(messages.UnaryResponse, reply, .{}, &encoded.writer);
        const out = try arena.alloc([]const u8, 1);
        out[0] = encoded.written();
        response.messages = out;
    }

    /// One request, many replies: every entry in the definition becomes a
    /// response message.
    fn serverStream(
        self: *App,
        request: grpc.server.Request,
        response: *grpc.server.Response,
    ) !void {
        const kind = "ServerStreamRequest";

        const arena = request.arena;
        if (try self.overLimit(request, response)) return;
        if (request.messages.len != 1) {
            response.status = .{
                .code = .unimplemented,
                .message = "server stream takes one message",
            };
            return;
        }
        const wire = request.messages[0].bytes;

        var reader: Io.Reader = .fixed(wire);
        const decoded = try pb.decodeLeaky(messages.ServerStreamRequest, arena, &reader, .{});
        const definition: messages.StreamResponseDefinition =
            decoded.response_definition orelse .{};

        response.headers = try convert(arena, definition.response_headers);
        response.metadata = try convert(arena, definition.response_trailers);

        // No entries means no response messages. The suite has a case for it.
        const datas = definition.response_data;
        const out = try arena.alloc([]const u8, datas.len);
        for (datas, 0..) |data, at| {
            var encoded: Io.Writer.Allocating = .init(arena);
            const reply: messages.UnaryResponse = .{ .payload = .{
                .data = data,
                .request_info = if (at == 0)
                    .{
                        .request_headers = try headersOf(arena, request.metadata),
                        .timeout_ms = timeoutOf(request),
                        .requests = try oneAny("ServerStreamRequest", arena, wire),
                    }
                else
                    .{},
            } };
            try pb.encode(messages.UnaryResponse, reply, .{}, &encoded.writer);
            out[at] = try arena.dupe(u8, encoded.written());
        }
        response.messages = out;

        // An error and its messages travel together: the definition can ask for
        // both, and the suite checks the count of each.
        if (definition.err) |failure| {
            return failWith(
                kind,
                arena,
                request,
                response,
                @fromBackingInt(@intCast(@as(u8, @intCast(failure.code)))),
                failure.message orelse "",
                failure.details,
                if (response.messages.len == 0) .before_response else .after_response,
            );
        }
    }

    /// Build half-duplex replies after upload completion. StreamingApp owns full-duplex.
    fn bidiStream(
        self: *App,
        request: grpc.server.Request,
        response: *grpc.server.Response,
    ) !void {
        const kind = "BidiStreamRequest";

        const arena = request.arena;
        if (try self.overLimit(request, response)) return;
        if (request.messages.len == 0) return;
        const bodies = try arena.alloc([]const u8, request.messages.len);
        for (request.messages, 0..) |one, at| {
            bodies[at] = one.bytes;
        }

        var first_reader: Io.Reader = .fixed(bodies[0]);
        const first = try pb.decodeLeaky(messages.BidiStreamRequest, arena, &first_reader, .{});
        const definition: messages.StreamResponseDefinition =
            first.response_definition orelse .{};

        response.headers = try convert(arena, definition.response_headers);
        response.metadata = try convert(arena, definition.response_trailers);

        // No entries means no response messages, the same rule the server
        // stream follows.
        const datas = definition.response_data;

        const described = try arena.alloc(messages.Any, request.messages.len);
        for (bodies, 0..) |body, at| {
            described[at] = .{
                .type_url = "type.googleapis.com/connectrpc.conformance.v1.BidiStreamRequest",
                .value = body,
            };
        }

        const out = try arena.alloc([]const u8, datas.len);
        for (datas, 0..) |data, at| {
            var encoded: Io.Writer.Allocating = .init(arena);
            const reply: messages.UnaryResponse = .{ .payload = .{
                .data = data,
                .request_info = if (at == 0)
                    .{
                        .request_headers = try headersOf(arena, request.metadata),
                        .timeout_ms = timeoutOf(request),
                        .requests = described,
                    }
                else
                    .{},
            } };
            try pb.encode(messages.UnaryResponse, reply, .{}, &encoded.writer);
            out[at] = try arena.dupe(u8, encoded.written());
        }
        response.messages = out;

        // An error and its messages travel together: the definition can ask for
        // both, and the suite checks the count of each.
        if (definition.err) |failure| {
            return failWith(
                kind,
                arena,
                request,
                response,
                @fromBackingInt(@intCast(@as(u8, @intCast(failure.code)))),
                failure.message orelse "",
                failure.details,
                if (response.messages.len == 0) .before_response else .after_response,
            );
        }
    }

    /// The wrapped request bytes the suite expects in `request_info`.
    fn oneAny(
        comptime kind: []const u8,
        arena: Allocator,
        wire: []const u8,
    ) ![]const messages.Any {
        const requests = try arena.alloc(messages.Any, 1);
        requests[0] = .{
            .type_url = "type.googleapis.com/connectrpc.conformance.v1." ++ kind,
            .value = wire,
        };
        return requests;
    }

    /// Enforce the limit on the plaintext messages, which the library has
    /// already decoded. A transport rejection has no application error
    /// details; the library's own limit answer covers the compressed case.
    /// Enforce the limit on the plaintext messages, which the library has
    /// already decoded. A transport rejection has no application error
    /// details; the library's own limit answer covers the compressed case.
    fn overLimit(
        self: *App,
        request: grpc.server.Request,
        response: *grpc.server.Response,
    ) !bool {
        if (self.limit == 0) return false;
        for (request.messages) |one| {
            if (one.bytes.len > self.limit) {
                response.status = .{
                    .code = .resource_exhausted,
                    .message = "message is larger than the server limit",
                };
                return true;
            }
        }
        return false;
    }

    fn failWith(
        comptime kind: []const u8,
        arena: Allocator,
        request: grpc.server.Request,
        response: *grpc.server.Response,
        code: grpc.status.Code,
        message: []const u8,
        given: []const messages.Any,
        phase: ResponsePhase,
    ) !void {
        response.status = .{ .code = code, .message = message };

        var details = given;
        // service.proto requires request info in an error only when no payload
        // carried it. Preserve the requested details and append the info.
        if (phase == .before_response) {
            const requests = try arena.alloc(messages.Any, request.messages.len);
            for (request.messages, 0..) |one, at| {
                requests[at] = .{
                    .type_url = "type.googleapis.com/connectrpc.conformance.v1." ++ kind,
                    .value = one.bytes,
                };
            }
            const info = try oneAnyPayload(arena, .{
                .request_headers = try headersOf(arena, request.metadata),
                .timeout_ms = timeoutOf(request),
                .requests = requests,
            });
            const combined = try arena.alloc(messages.Any, given.len + info.len);
            @memcpy(combined[0..given.len], given);
            @memcpy(combined[given.len..], info);
            details = combined;
        }
        const status_message: messages.RpcStatus = .{
            .code = @intCast(@backingInt(code)),
            .message = message,
            .details = details,
        };
        var encoded: Io.Writer.Allocating = .init(arena);
        try pb.encode(messages.RpcStatus, status_message, .{}, &encoded.writer);
        response.details = try arena.dupe(u8, encoded.written());
    }

    /// The deadline the client asked for, in milliseconds, as the suite wants it
    /// echoed back.
    fn timeoutOf(request: grpc.server.Request) ?i64 {
        const raw = request.metadata.get("grpc-timeout") orelse return null;
        const parsed = grpc.timeout.parse(raw) catch return null;
        return @intCast(parsed.toNanos() / std.time.ns_per_ms);
    }

    /// `request_info` wrapped as the single detail the suite looks for.
    fn oneAnyPayload(
        arena: Allocator,
        request_info: messages.ConformancePayload.RequestInfo,
    ) ![]const messages.Any {
        var encoded: Io.Writer.Allocating = .init(arena);
        try pb.encode(messages.ConformancePayload.RequestInfo, request_info, .{}, &encoded.writer);
        const out = try arena.alloc(messages.Any, 1);
        out[0] = .{
            .type_url = "type.googleapis.com/connectrpc.conformance.v1." ++
                "ConformancePayload.RequestInfo",
            .value = try arena.dupe(u8, encoded.written()),
        };
        return out;
    }

    /// The request message with any compression removed, or null when the answer
    /// is already an error status.
    fn convert(arena: Allocator, fields: []const messages.Header) ![]const http.Header {
        var count: usize = 0;
        for (fields) |field| count += @max(field.value.len, 1);
        const out = try arena.alloc(http.Header, count);
        var index: usize = 0;
        for (fields) |field| {
            if (field.value.len == 0) {
                out[index] = .{ .name = field.name, .value = "" };
                index += 1;
                continue;
            }
            for (field.value) |value| {
                out[index] = .{ .name = field.name, .value = value };
                index += 1;
            }
        }
        return out;
    }

    fn headersOf(arena: Allocator, fields: http.Headers) ![]const messages.Header {
        var out: std.ArrayList(messages.Header) = .empty;
        var index: usize = 0;
        while (index < fields.items.len) : (index += 1) {
            const name = fields.items[index].name;
            var values: std.ArrayList([]const u8) = .empty;
            var scan = index;
            while (scan < fields.items.len and
                mem.eql(u8, fields.items[scan].name, name)) : (scan += 1)
            {
                try values.append(arena, fields.items[scan].value);
            }
            try out.append(arena, .{ .name = name, .value = values.items });
            index = scan - 1;
        }
        return out.items;
    }
};

fn testRequest(
    arena: Allocator,
    path: []const u8,
    bodies: []const grpc.server.Message,
) grpc.server.Request {
    return .{
        .path = path,
        .messages = bodies,
        .metadata = .{ .items = &.{.{
            .name = "content-type",
            .value = "application/grpc+proto",
        }} },
        .deadline = .none,
        .arena = arena,
    };
}

fn encodeTest(comptime T: type, arena: Allocator, value: T) ![]const u8 {
    var out: Io.Writer.Allocating = .init(arena);
    try pb.encode(T, value, .{}, &out.writer);
    return out.written();
}

test "a PEM without a certificate returns an error before key access" {
    var der: [128]u8 = undefined;
    var chain: [16][]const u8 = undefined;
    for ([_][]const u8{ "", "not pem", "-----BEGIN PRIVATE KEY-----" }) |pem| {
        try testing.expectError(
            error.NoCertificate,
            tls.CertificateChain.fromPem(pem, &der, &chain),
        );
    }
}

test "the TLS client public methods compile" {
    testing.refAllDecls(grpc_tls.Connection);
}

test "a failed TLS client initializer leaves its socket with the caller" {
    const address: Io.net.IpAddress = try .parse("127.0.0.1", 0);
    var listener = try address.listen(testing.io, .{ .mode = .stream });
    defer listener.deinit(testing.io);
    const socket = try listener.socket.address.connect(testing.io, .{ .mode = .stream });
    defer socket.close(testing.io);
    var connection: grpc_tls.Connection = undefined;
    try testing.expectError(error.MissingEndCertificateMarker, connection.init(
        testing.allocator,
        testing.io,
        socket,
        .{
            .trust = .{ .pem = "-----BEGIN CERTIFICATE-----\n" },
            .host_name = "localhost",
            .now_sec = 0,
            .deadline = try .init(.fromNanoseconds(0)),
        },
    ));
    const peer = try listener.accept(testing.io);
    defer peer.close(testing.io);
    var writer = socket.writer(testing.io, &.{});
    try writer.interface.writeAll("kept");
    try writer.interface.flush();
    var buffer: [4]u8 = undefined;
    var reader = peer.reader(testing.io, &buffer);
    try testing.expectEqualStrings("kept", try reader.interface.take(4));
}

// The same test CA and leaf as `baskingspot/http`'s TLS tests. Not a
// deployment identity. Valid from 2026-11-08 to 2036-11-05.
const tls_test_ca_b64 =
    "MIIBoTCCAUegAwIBAgIUYElwU9zW7k8K0l+/pLW0cooLRu4wCgYIKoZIzj0EAwIwHjEcMBoG" ++
    "A1UEAwwTYmFza2luZ3Nwb3QgdGVzdCBDQTAeFw0yNjExMDgyMTI5MTJaFw0zNjExMDUyMTI5" ++
    "MTJaMB4xHDAaBgNVBAMME2Jhc2tpbmdzcG90IHRlc3QgQ0EwWTATBgcqhkjOPQIBBggqhkjO" ++
    "PQMBBwNCAAQ0i5xrrCogTXE8NieIB6Q7I6nEDRlhFy9+cBAdvE1N2bear/26RFwRfy85TCQQ" ++
    "1pfy7joeEJ7OMs6S5HqmLZMfo2MwYTAdBgNVHQ4EFgQUXklNCmBTwvBUBxWWUG+P3HMlic0w" ++
    "HwYDVR0jBBgwFoAUXklNCmBTwvBUBxWWUG+P3HMlic0wDwYDVR0TAQH/BAUwAwEB/zAOBgNV" ++
    "HQ8BAf8EBAMCAQYwCgYIKoZIzj0EAwIDSAAwRQIgGhkKrs3Ti7XbyHnHAbXeGoxoBEavp5ye" ++
    "DfHcnzBQxGUCIQDMLiQu6kV+FqRNS/inwPosu4qRRJe8Po7dHxEsMkDXhQ==";

const tls_test_leaf_b64 =
    "MIIB0DCCAXWgAwIBAgIUEDqD3Y5azscjzRoDRLEJpxijgyswCgYIKoZIzj0EAwIwHjEcMBoG" ++
    "A1UEAwwTYmFza2luZ3Nwb3QgdGVzdCBDQTAeFw0yNjExMDgyMTI5MTJaFw0zNjExMDUyMTI5" ++
    "MTJaMBsxGTAXBgNVBAMMEHp0bHMuc2VydmVyLnRlc3QwWTATBgcqhkjOPQIBBggqhkjOPQMB" ++
    "BwNCAARRbBYdrnrz6oaIU2defGKr1Trlm1NL6+qqa+mmSG3AOiQoFD4BZtorlv1FBKDwgXZT" ++
    "MNwzzEoU7QNmBOUbhuRto4GTMIGQMBsGA1UdEQQUMBKCEHp0bHMuc2VydmVyLnRlc3QwDAYD" ++
    "VR0TAQH/BAIwADAOBgNVHQ8BAf8EBAMCB4AwEwYDVR0lBAwwCgYIKwYBBQUHAwEwHQYDVR0O" ++
    "BBYEFP9OTNiyuMqZKCiKd4UydrqVCmfcMB8GA1UdIwQYMBaAFF5JTQpgU8LwVAcVllBvj9xz" ++
    "JYnNMAoGCCqGSM49BAMCA0kAMEYCIQCtVJEtDQDDtmk6t6p5ahEhI7iA1Mipc7uY9z7DAd8B" ++
    "5QIhAIBubxJiTeZbKG6jZxYpzFEvdksUhZRqUS6RzKkI7AVz";

const tls_test_leaf_scalar_b64 = "CH5wDP96TpNJK4U/29zPZbad1B24GBkqcNqakuC0e1g=";
const tls_test_ca_pem = "-----BEGIN CERTIFICATE-----\n" ++
    tls_test_ca_b64 ++ "\n-----END CERTIFICATE-----\n";
const tls_test_host = "ztls.server.test";
const tls_test_now_sec: i64 = 1_798_761_600;

fn tlsTestLeaf(buffer: []u8) ![]const u8 {
    const len = try std.base64.standard.Decoder.calcSizeForSlice(tls_test_leaf_b64);
    if (len > buffer.len) return error.BufferTooSmall;
    try std.base64.standard.Decoder.decode(buffer[0..len], tls_test_leaf_b64);
    return buffer[0..len];
}

fn tlsTestScalar() ![32]u8 {
    var scalar: [32]u8 = undefined;
    try std.base64.standard.Decoder.decode(&scalar, tls_test_leaf_scalar_b64);
    return scalar;
}

fn tlsTestDeadline() !time.OptionalTimestamp {
    const now: time.Timestamp = try .fromStd(Io.Clock.now(.awake, testing.io));
    const deadline: time.OptionalTimestamp = try .init(
        try now.add(time.Duration.fromSecondsComptime(5)),
    );
    return deadline;
}

fn tlsTestCall(address: Io.net.IpAddress, message: []const u8) !grpc.status.Code {
    return (try testServerCall(grpc_tls.Connection, address, message)).code;
}

fn testServerCall(
    comptime Connection: type,
    address: Io.net.IpAddress,
    message: []const u8,
) !struct { code: grpc.status.Code, settings: http.h2.settings.Values } {
    var connection: Connection = undefined;
    {
        const socket = try address.connect(testing.io, .{ .mode = .stream });
        errdefer socket.close(testing.io);
        if (Connection == grpc_tls.Connection) {
            try connection.init(testing.allocator, testing.io, socket, .{
                .trust = .{ .pem = tls_test_ca_pem },
                .host_name = tls_test_host,
                .now_sec = tls_test_now_sec,
                .deadline = try tlsTestDeadline(),
            });
        } else {
            try connection.init(testing.allocator, testing.io, socket);
        }
    }
    defer connection.deinit();
    var reply: [64]u8 = undefined;
    const response = try connection.unary(.{
        .authority = tls_test_host,
        .service = "probe.Probe",
        .method = "Ping",
        .message = message,
        .timeout = try .init(.fromSecondsComptime(5)),
    }, &reply);
    const client = if (Connection == grpc_tls.Connection) &connection.client else &connection;
    return .{ .code = response.status.code, .settings = client.conn.session.remote };
}

const TlsTestBuffered = struct {
    fn handle(
        _: *TlsTestBuffered,
        _: grpc.server.Request,
        response: *grpc.server.Response,
    ) anyerror!void {
        response.messages = &.{"ok"};
    }
};

const TlsTestStreaming = struct {
    fn handle(_: *TlsTestStreaming, stream: *grpc.server.Stream) !void {
        const found = stream.next() catch |err| switch (err) {
            // Do not arm the RPC deadline while waiting for the request body:
            // http's direct TLS engine polls the raw socket before reading
            // records already buffered by tls_std (baskingspot/http#86).
            error.Pending => {
                stream.exchange.waitForProgress();
                return;
            },
            else => return err,
        };
        _ = found;
        try stream.finish(grpc.status.Status.init(.ok), &.{}, &.{});
    }
};

fn cancelTestServe(io: Io, future: *Io.Future(Io.net.Server.AcceptError!void)) void {
    future.cancel(io) catch |err| switch (err) {
        error.Canceled => return,
        else => @panic(@errorName(err)),
    };
}

// One connection per probe. The transport allocates its buffers before HTTP/2
// allocates the session. A successful RPC alone cannot detect a hardcoded size.
const BufferProbe = struct {
    sizes: [2]u32,
    count: u8,

    const init: BufferProbe = .{ .sizes = .{ 0, 0 }, .count = 0 };

    fn allocator(self: *BufferProbe) Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = record,
            .resize = Allocator.noResize,
            .remap = Allocator.noRemap,
            .free = free,
        } };
    }

    fn record(raw: *anyopaque, len: usize, alignment: mem.Alignment, ra: usize) ?[*]u8 {
        const self: *BufferProbe = @ptrCast(@alignCast(raw));
        if (self.count < self.sizes.len) {
            self.sizes[self.count] = @intCast(len);
            self.count += 1;
        }
        return testing.allocator.rawAlloc(len, alignment, ra);
    }

    fn free(_: *anyopaque, bytes: []u8, alignment: mem.Alignment, ra: usize) void {
        testing.allocator.rawFree(bytes, alignment, ra);
    }
};

fn expectDirectOptions(comptime serve: anytype, handler: anytype, options: anytype) !void {
    const secure = @TypeOf(options) == grpc_tls.ServeOptions;
    const Connection = if (secure) grpc_tls.Connection else grpc.Client;
    const address: Io.net.IpAddress = try .parseLiteral("127.0.0.1:0");
    var listener = try address.listen(testing.io, .{ .mode = .stream });
    defer listener.deinit(testing.io);

    var probe: BufferProbe = .init;
    var config = options;
    config.allocator = probe.allocator();
    const reply = blk: {
        var task = try testing.io.concurrent(serve, .{ testing.io, &listener, handler, config });
        defer cancelTestServe(testing.io, &task);
        break :blk try testServerCall(Connection, listener.socket.address, "ping");
    };
    try testing.expectEqual(grpc.status.Code.ok, reply.code);
    try testing.expectEqual(options.read_buffer_bytes, probe.sizes[0]);
    if (!secure) try testing.expectEqual(options.write_buffer_bytes, probe.sizes[1]);
    const remote = reply.settings;
    try testing.expectEqual(@as(?u32, options.max_streams), remote.max_concurrent_streams);
    try testing.expectEqual(options.session.max_header_list_size, remote.max_header_list_size);
    try testing.expectEqual(options.session.initial_window_size, remote.initial_window_size);
}

test "direct servers use the requested buffers and advertise HTTP/2 session limits" {
    var leaf_buffer: [512]u8 = undefined;
    const leaf = try tlsTestLeaf(&leaf_buffer);
    const scalar = try tlsTestScalar();
    var key: tls.signature.PrivateKey = try .fromP256Scalar(&scalar);
    defer key.deinit();

    var buffered_app: TlsTestBuffered = .{};
    var streaming_app: TlsTestStreaming = .{};
    const buffered: grpc.server.Handler = .init(&buffered_app, TlsTestBuffered.handle);
    const streaming: grpc.server.StreamingHandler = .init(&streaming_app, TlsTestStreaming.handle);
    const plain: grpc.server.Options = .{ .allocator = testing.allocator };
    const secure: grpc_tls.ServeOptions = .{
        .allocator = testing.allocator,
        .cert_chain = &.{leaf},
        .signer = key.signer(),
    };
    inline for (.{ plain, secure }) |defaults| {
        const is_tls = @TypeOf(defaults) == grpc_tls.ServeOptions;
        const server = if (is_tls) grpc_tls else grpc.server;
        try testing.expectEqual(16 * 1024, defaults.read_buffer_bytes);
        if (!is_tls) try testing.expectEqual(16 * 1024, defaults.write_buffer_bytes);
        const session: http.h2.session.Options = .{ .role = .server };
        try testing.expectEqualDeep(session, defaults.session);
        try testing.expectEqual(64, defaults.max_streams);

        var options = defaults;
        options.read_buffer_bytes = 17;
        if (!is_tls) options.write_buffer_bytes = 31;
        options.max_streams = 7;
        options.session = .{
            .role = .server,
            .max_header_list_size = 8192,
            .initial_window_size = 32 * 1024,
        };
        try expectDirectOptions(server.serve, buffered, options);
        try expectDirectOptions(server.serveStreaming, streaming, options);
    }
}

test "TLS serve enforces configured message_limit on both handler modes" {
    const Mode = enum { buffered, streaming };
    for ([_]Mode{ .buffered, .streaming }) |mode| {
        var leaf_buffer: [512]u8 = undefined;
        const leaf = try tlsTestLeaf(&leaf_buffer);
        const scalar = try tlsTestScalar();
        var key: tls.signature.PrivateKey = try .fromP256Scalar(&scalar);
        defer key.deinit();

        const address: Io.net.IpAddress = try .parseLiteral("127.0.0.1:0");
        var listener = try address.listen(testing.io, .{
            .mode = .stream,
            .reuse_address = true,
        });
        defer listener.deinit(testing.io);
        var client_address = address;
        client_address.setPort(listener.socket.address.getPort());

        var buffered_app: TlsTestBuffered = .{};
        var streaming_app: TlsTestStreaming = .{};
        const options: grpc_tls.ServeOptions = .{
            .allocator = testing.allocator,
            .cert_chain = &.{leaf},
            .signer = key.signer(),
            .message_limit = 4,
        };
        const future: Io.Future(Io.net.Server.AcceptError!void) = switch (mode) {
            .buffered => try testing.io.concurrent(grpc_tls.serve, .{
                testing.io,
                &listener,
                grpc.server.Handler.init(&buffered_app, TlsTestBuffered.handle),
                options,
            }),
            .streaming => try testing.io.concurrent(grpc_tls.serveStreaming, .{
                testing.io,
                &listener,
                grpc.server.StreamingHandler.init(&streaming_app, TlsTestStreaming.handle),
                options,
            }),
        };
        var server_future = future;
        defer cancelTestServe(testing.io, &server_future);

        try testing.expectEqual(
            grpc.status.Code.ok,
            try tlsTestCall(client_address, "1234"),
        );
        try testing.expectEqual(
            grpc.status.Code.resource_exhausted,
            try tlsTestCall(client_address, "12345"),
        );
        cancelTestServe(testing.io, &server_future);
    }
}

test "TLS readiness server enforces configured message_limit on both handler modes" {
    const Mode = enum { buffered, streaming };
    for ([_]Mode{ .buffered, .streaming }) |mode| {
        var leaf_buffer: [512]u8 = undefined;
        const leaf = try tlsTestLeaf(&leaf_buffer);
        const scalar = try tlsTestScalar();
        var key: tls.signature.PrivateKey = try .fromP256Scalar(&scalar);
        defer key.deinit();

        var buffered_app: TlsTestBuffered = .{};
        var streaming_app: TlsTestStreaming = .{};
        var server: grpc_tls.ReadinessServer = undefined;
        const options: grpc_tls.ServerOptions = .{
            .allocator = testing.allocator,
            .max_connections = 4,
            .transport = .{
                .handshake = .{ .alpn_protocols = &.{"h2"} },
                .cert_chain = &.{leaf},
                .signer = key.signer(),
            },
        };
        const bind: Io.net.IpAddress = try .parseLiteral("127.0.0.1:0");
        switch (mode) {
            .buffered => try server.initLimited(
                testing.io,
                bind,
                grpc.server.Handler.init(&buffered_app, TlsTestBuffered.handle),
                options,
                4,
            ),
            .streaming => try server.initStreamingLimited(
                testing.io,
                bind,
                grpc.server.StreamingHandler.init(&streaming_app, TlsTestStreaming.handle),
                options,
                4,
            ),
        }
        defer server.deinit();

        const Runner = struct {
            const Self = @This();

            server: *grpc_tls.ReadinessServer,
            result: ?anyerror = null,

            fn run(self: *Self) void {
                self.server.run() catch |err| {
                    self.result = err;
                };
            }
        };
        var runner: Runner = .{ .server = &server };
        const thread: std.Thread = try .spawn(.{}, Runner.run, .{&runner});
        var joined = false;
        defer if (!joined) {
            server.requestStop();
            thread.join();
        };

        try testing.expectEqual(
            grpc.status.Code.ok,
            try tlsTestCall(server.address(), "1234"),
        );
        try testing.expectEqual(
            grpc.status.Code.resource_exhausted,
            try tlsTestCall(server.address(), "12345"),
        );
        server.requestStop();
        thread.join();
        joined = true;
        try testing.expect(runner.result == null);
    }
}

test "the conformance codec accepts media type parameters and mixed case" {
    const supported = [_][]const u8{
        "application/grpc",
        "application/grpc+proto",
        "application/grpc; charset=utf-8",
        "application/grpc+proto; charset=utf-8",
        "Application/GRPC",
        "APPLICATION/GRPC+PROTO; charset=utf-8",
    };
    for (supported) |content_type| {
        var arena: ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var request = testRequest(arena.allocator(), "/test/Unary", &.{.{
            .compressed = false,
            .bytes = "",
        }});
        request.metadata = .{ .items = &.{.{ .name = "content-type", .value = content_type }} };
        var app: App = .{};
        var response: grpc.server.Response = .empty();
        try app.handle(request, &response);
        try testing.expectEqual(grpc.status.Code.ok, response.status.code);
        try testing.expectEqual(@as(usize, 1), response.messages.len);
    }
}

test "an unsupported codec stays an application error rather than HTTP 415" {
    for ([_][]const u8{ "application/grpc+json", "application/grpc+foo; charset=utf-8" }) |media| {
        var arena: ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var app: App = .{};
        var request = testRequest(arena.allocator(), "/test/Unary", &.{.{
            .compressed = false,
            .bytes = "",
        }});
        request.metadata = .{ .items = &.{.{ .name = "content-type", .value = media }} };
        var response: grpc.server.Response = .empty();
        try app.handle(request, &response);
        try testing.expectEqual(grpc.status.Code.unimplemented, response.status.code);
        try testing.expectEqualStrings("unsupported codec", response.status.message);
        try testing.expectEqual(@as(usize, 0), response.messages.len);
        try testing.expectEqual(@as(usize, 0), response.details.len);
    }
}

test "an empty client stream returns request info without an error" {
    var arena: ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var app: App = .{};
    var response: grpc.server.Response = .empty();
    try app.handle(testRequest(arena.allocator(), "/test/ClientStream", &.{}), &response);
    try testing.expectEqual(grpc.status.Code.ok, response.status.code);
    try testing.expectEqual(@as(usize, 1), response.messages.len);
    var reader: Io.Reader = .fixed(response.messages[0]);
    const reply = try pb.decodeLeaky(messages.PayloadHolder, arena.allocator(), &reader, .{});
    try testing.expectEqual(@as(usize, 0), reply.payload.?.request_info.?.requests.len);
    try testing.expectEqual(@as(usize, 0), reply.payload.?.data.len);
    try testing.expectEqual(@as(usize, 0), response.details.len);
}

test "an empty bidi stream returns no messages or error details" {
    var arena: ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var app: App = .{};
    var response: grpc.server.Response = .empty();
    try app.handle(testRequest(arena.allocator(), "/test/BidiStream", &.{}), &response);
    try testing.expectEqual(grpc.status.Code.ok, response.status.code);
    try testing.expectEqual(@as(usize, 0), response.messages.len);
    try testing.expectEqual(@as(usize, 0), response.details.len);
}

test "request data is not an implicit unary response definition" {
    var arena: ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    const Case = struct { path: []const u8, body: []const u8 };
    const cases = [_]Case{
        .{
            .path = "/test/Unary",
            .body = try encodeTest(messages.UnaryRequest, allocator, .{ .request_data = "input" }),
        },
        .{
            .path = "/test/ClientStream",
            .body = try encodeTest(messages.ClientStreamRequest, allocator, .{
                .request_data = "input",
            }),
        },
    };
    for (cases) |case| {
        var app: App = .{};
        var response: grpc.server.Response = .empty();
        try app.handle(testRequest(allocator, case.path, &.{.{
            .compressed = false,
            .bytes = case.body,
        }}), &response);
        try testing.expectEqual(grpc.status.Code.ok, response.status.code);
        try testing.expectEqual(@as(usize, 1), response.messages.len);
        var reader: Io.Reader = .fixed(response.messages[0]);
        const reply = try pb.decodeLeaky(messages.PayloadHolder, allocator, &reader, .{});
        try testing.expectEqual(@as(usize, 0), reply.payload.?.data.len);
        try testing.expectEqual(@as(usize, 1), reply.payload.?.request_info.?.requests.len);
    }
}

test "timeout echo and enforcement accept the same timeout grammar" {
    const Case = struct { raw: []const u8, ms: ?i64 };
    const cases = [_]Case{
        .{ .raw = "200m", .ms = 200 },
        .{ .raw = "1S", .ms = 1000 },
        .{ .raw = "1M", .ms = 60_000 },
        .{ .raw = "1H", .ms = 3_600_000 },
        .{ .raw = "500000u", .ms = 500 },
        .{ .raw = "1n", .ms = 0 },
        .{ .raw = "+1S", .ms = null },
        .{ .raw = "-1S", .ms = null },
        .{ .raw = "123456789m", .ms = null },
    };
    for (cases) |case| {
        var request = testRequest(testing.allocator, "/test/Unary", &.{});
        request.metadata = .{ .items = &.{.{ .name = "grpc-timeout", .value = case.raw }} };
        try testing.expectEqual(case.ms, App.timeoutOf(request));
    }
}

test "definition details precede request info only before response messages" {
    var arena: ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    const given: messages.Any = .{ .type_url = "type.example/detail", .value = "given" };
    const failure: messages.Error = .{ .code = 10, .message = "planned", .details = &.{given} };
    const unary: messages.UnaryResponseDefinition = .{ .err = failure };
    const stream: messages.StreamResponseDefinition = .{ .err = failure };
    const stream_data: messages.StreamResponseDefinition = .{
        .err = failure,
        .response_data = &.{"one"},
    };
    const Case = struct { path: []const u8, body: []const u8, responses: u32, details: u32 };
    const cases = [_]Case{
        .{
            .path = "/test/Unary",
            .body = try encodeTest(messages.UnaryRequest, allocator, .{
                .response_definition = unary,
            }),
            .responses = 0,
            .details = 2,
        },
        .{
            .path = "/test/ClientStream",
            .body = try encodeTest(messages.ClientStreamRequest, allocator, .{
                .response_definition = unary,
            }),
            .responses = 0,
            .details = 2,
        },
        .{
            .path = "/test/ServerStream",
            .body = try encodeTest(messages.ServerStreamRequest, allocator, .{
                .response_definition = stream,
            }),
            .responses = 0,
            .details = 2,
        },
        .{
            .path = "/test/ServerStream",
            .body = try encodeTest(messages.ServerStreamRequest, allocator, .{
                .response_definition = stream_data,
            }),
            .responses = 1,
            .details = 1,
        },
        .{
            .path = "/test/BidiStream",
            .body = try encodeTest(messages.BidiStreamRequest, allocator, .{
                .response_definition = stream,
            }),
            .responses = 0,
            .details = 2,
        },
        .{
            .path = "/test/BidiStream",
            .body = try encodeTest(messages.BidiStreamRequest, allocator, .{
                .response_definition = stream_data,
            }),
            .responses = 1,
            .details = 1,
        },
    };
    for (cases) |case| {
        var app: App = .{};
        var response: grpc.server.Response = .empty();
        try app.handle(testRequest(allocator, case.path, &.{.{
            .compressed = false,
            .bytes = case.body,
        }}), &response);
        try testing.expectEqual(grpc.status.Code.aborted, response.status.code);
        try testing.expectEqual(case.responses, response.messages.len);
        var reader: Io.Reader = .fixed(response.details);
        const result = try pb.decodeLeaky(messages.RpcStatus, allocator, &reader, .{});
        try testing.expectEqual(case.details, result.details.len);
        try testing.expectEqualStrings(given.type_url, result.details[0].type_url);
        try testing.expectEqualStrings(given.value, result.details[0].value);
        if (case.details == 2) {
            try testing.expectEqualStrings(
                "type.googleapis.com/connectrpc.conformance.v1.ConformancePayload.RequestInfo",
                result.details[1].type_url,
            );
        }
    }
}

test "full-duplex supplied details follow the actual response phase" {
    const given: messages.Any = .{ .type_url = "type.example/detail", .value = "given" };
    for ([_]struct { sent: u32, detail_count: usize }{
        .{ .sent = 0, .detail_count = 2 },
        .{ .sent = 1, .detail_count = 1 },
    }) |case| {
        var arena: ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var output: TestOutput = .{ .body = .init(arena.allocator()) };
        var exchange = output.exchange(arena.allocator());
        exchange.request.head.path = "/test/BidiStream";
        var stream: grpc.server.Stream = try .init(testing.io, &exchange);
        var state: StreamingApp.State = .{
            .definition = .{ .err = .{
                .code = 10,
                .message = "planned",
                .details = &.{given},
            } },
            .full_duplex = true,
            .sent_count = case.sent,
        };

        try state.finishFull(&stream);
        try testing.expectEqual(grpc.status.Code.aborted, state.response.status.code);
        try testing.expectEqual(@as(usize, 0), state.response.messages.len);
        var reader: Io.Reader = .fixed(state.response.details);
        const result = try pb.decodeLeaky(
            messages.RpcStatus,
            arena.allocator(),
            &reader,
            .{},
        );
        try testing.expectEqual(case.detail_count, result.details.len);
        try testing.expectEqualStrings(given.type_url, result.details[0].type_url);
        try testing.expectEqualStrings(given.value, result.details[0].value);
        if (case.detail_count == 2) {
            try testing.expectEqualStrings(
                "type.googleapis.com/connectrpc.conformance.v1.ConformancePayload.RequestInfo",
                result.details[1].type_url,
            );
        }
    }
}

/// Scheduling and upload state for each independent call.
const StreamingApp = struct {
    app: App,

    fn handle(self: *StreamingApp, stream: *grpc.server.Stream) !void {
        stream.message_limit = if (self.app.limit == 0)
            std.math.maxInt(u32)
        else
            @intCast(@min(self.app.limit, std.math.maxInt(u32)));
        const state: *State = if (stream.context) |saved|
            @ptrCast(@alignCast(saved))
        else blk: {
            const state = try stream.exchange.arena.create(State);
            state.* = .{};
            stream.context = state;
            stream.send_limit = std.math.maxInt(u32);
            if (!App.accept(state.request(stream), &state.response)) {
                state.input_complete = true;
                state.final_ready = true;
            }
            break :blk state;
        };
        return state.advance(&self.app, stream);
    }

    const State = struct {
        received: std.ArrayList(grpc.server.Message) = .empty,
        since_response: std.ArrayList(messages.Any) = .empty,
        response: grpc.server.Response = .empty(),
        definition: messages.StreamResponseDefinition = .{},
        first: bool = true,
        full_duplex: bool = false,
        input_complete: bool = false,
        final_ready: bool = false,
        delay_ms: u32 = 0,
        sent_count: u32 = 0,
        queued: []const []const u8 = &.{},
        queue_index: u32 = 0,
        wake: time.OptionalTimestamp = .none,

        fn request(self: *const State, stream: *grpc.server.Stream) grpc.server.Request {
            return .{
                .path = stream.exchange.request.head.path orelse "",
                .messages = self.received.items,
                .metadata = stream.exchange.request.head.headers,
                .deadline = .none,
                .arena = stream.exchange.arena,
            };
        }

        fn advance(self: *State, app: *App, stream: *grpc.server.Stream) !void {
            while (true) {
                if (try stream.expired()) {
                    self.response.status = .{
                        .code = .deadline_exceeded,
                        .message = "deadline exceeded",
                    };
                    self.response.details = &.{};
                    return self.finish(stream);
                }
                if (!try self.flush(stream)) return;
                if (self.input_complete) {
                    if (self.full_duplex) {
                        if (self.sent_count < self.definition.response_data.len) {
                            try self.queueFull(stream, false);
                            continue;
                        }
                        try self.finishFull(stream);
                    } else if (!self.final_ready) {
                        try app.handle(self.request(stream), &self.response);
                        self.queued = self.response.messages;
                        self.final_ready = true;
                        if (self.queued.len != 0) continue;
                    }
                    return self.finish(stream);
                }
                const found = stream.next() catch |err| switch (err) {
                    error.Pending => return stream.park(.none),
                    else => return err,
                };
                if (found) |one| {
                    try self.receive(app, stream, one);
                } else self.input_complete = true;
            }
        }

        fn receive(
            self: *State,
            app: *App,
            stream: *grpc.server.Stream,
            one: grpc.message.Message,
        ) !void {
            const arena = stream.exchange.arena;
            const raw: grpc.server.Message = .{
                .compressed = false,
                .bytes = try arena.dupe(u8, one.bytes),
            };
            var check = self.request(stream);
            check.messages = &.{raw};
            if (try app.overLimit(check, &self.response)) {
                self.input_complete = true;
                self.final_ready = true;
                self.full_duplex = false;
                return;
            }
            try self.received.append(arena, raw);
            if (self.first) {
                try self.firstMessage(stream, raw.bytes);
                self.first = false;
            }
            if (!self.full_duplex) return;
            try self.since_response.append(arena, .{
                .type_url = "type.googleapis.com/connectrpc.conformance.v1.BidiStreamRequest",
                .value = raw.bytes,
            });
            if (self.sent_count >= self.definition.response_data.len) {
                self.input_complete = true;
                return;
            }
            try self.queueFull(stream, true);
        }

        fn firstMessage(self: *State, stream: *grpc.server.Stream, plain: []const u8) !void {
            const request_value = self.request(stream);
            const arena = request_value.arena;
            const path = request_value.path;
            var reader: Io.Reader = .fixed(plain);
            if (mem.endsWith(u8, path, "/Unary") or
                mem.endsWith(u8, path, "/IdempotentUnary"))
            {
                const decoded = try pb.decodeLeaky(messages.UnaryRequest, arena, &reader, .{});
                self.delay_ms = if (decoded.response_definition) |d| d.response_delay_ms else 0;
            } else if (mem.endsWith(u8, path, "/ClientStream")) {
                const decoded = try pb.decodeLeaky(
                    messages.ClientStreamRequest,
                    arena,
                    &reader,
                    .{},
                );
                self.delay_ms = if (decoded.response_definition) |d| d.response_delay_ms else 0;
            } else if (mem.endsWith(u8, path, "/ServerStream")) {
                const decoded = try pb.decodeLeaky(
                    messages.ServerStreamRequest,
                    arena,
                    &reader,
                    .{},
                );
                self.delay_ms = if (decoded.response_definition) |d| d.response_delay_ms else 0;
            } else if (mem.endsWith(u8, path, "/BidiStream")) {
                const decoded = try pb.decodeLeaky(messages.BidiStreamRequest, arena, &reader, .{});
                self.definition = decoded.response_definition orelse .{};
                self.full_duplex = decoded.full_duplex;
                self.delay_ms = self.definition.response_delay_ms;
                if (self.full_duplex) {
                    self.response.headers = try App.convert(
                        arena,
                        self.definition.response_headers,
                    );
                    self.response.metadata = try App.convert(
                        arena,
                        self.definition.response_trailers,
                    );
                }
            }
        }

        fn queueFull(self: *State, stream: *grpc.server.Stream, from_request: bool) !void {
            const request_value = self.request(stream);
            const first = self.sent_count == 0;
            const info: ?messages.ConformancePayload.RequestInfo = if (first or from_request) .{
                .request_headers = if (first)
                    try App.headersOf(request_value.arena, request_value.metadata)
                else
                    &.{},
                .timeout_ms = if (first) App.timeoutOf(request_value) else null,
                .requests = self.since_response.items,
            } else null;
            var encoded: Io.Writer.Allocating = .init(request_value.arena);
            try pb.encode(messages.UnaryResponse, .{ .payload = .{
                .data = self.definition.response_data[self.sent_count],
                .request_info = info,
            } }, .{}, &encoded.writer);
            const output = try request_value.arena.alloc([]const u8, 1);
            output[0] = encoded.written();
            self.queued = output;
            self.since_response.clearRetainingCapacity();
        }

        /// The stream retains an unsent message across both a delayed response
        /// and zero credit.
        fn flush(self: *State, stream: *grpc.server.Stream) !bool {
            if (self.queued.len != 0 and !stream.exchange.response_started) {
                try stream.begin(self.response.headers);
            }
            while (self.queue_index < self.queued.len) {
                if (stream.unsent() == 0) {
                    if (self.wake.get() == null) {
                        self.wake = try .init(try (try stream.now()).add(
                            try time.Duration.fromMilliseconds(self.delay_ms),
                        ));
                    }
                    if ((try stream.now()).compare(self.wake.get().?) == .lt) {
                        try stream.park(self.wake);
                        return false;
                    }
                    try stream.send(self.queued[self.queue_index], false);
                }
                stream.flush() catch |err| switch (err) {
                    error.Pending => {
                        try stream.park(.none);
                        return false;
                    },
                    else => return err,
                };
                self.queue_index += 1;
                self.sent_count += 1;
                self.wake = .none;
            }
            self.queued = &.{};
            self.queue_index = 0;
            return true;
        }

        fn finishFull(self: *State, stream: *grpc.server.Stream) !void {
            if (self.definition.err) |failure| {
                // The payload already carried RequestInfo after the first send.
                try App.failWith(
                    "BidiStreamRequest",
                    stream.exchange.arena,
                    self.request(stream),
                    &self.response,
                    @fromBackingInt(@intCast(@as(u8, @intCast(failure.code)))),
                    failure.message orelse "",
                    failure.details,
                    if (self.sent_count == 0) .before_response else .after_response,
                );
            }
        }

        fn finish(self: *State, stream: *grpc.server.Stream) !void {
            if (!stream.exchange.response_started) try stream.begin(self.response.headers);
            try stream.finish(self.response.status, self.response.metadata, self.response.details);
        }
    };
};

const TestOutput = struct {
    const Sink = @FieldType(http.h2.engine.Exchange, "sink");

    body: Io.Writer.Allocating,
    credit: u32 = std.math.maxInt(u32),
    heads: u32 = 0,
    trailers: []const http.Header = &.{},
    block_end: bool = false,
    block_begin: bool = false,
    resets: u32 = 0,

    fn exchange(self: *TestOutput, arena: Allocator) http.h2.engine.Exchange {
        return .{
            .id = 0,
            .stream_id = 1,
            .request = .{
                .head = .{
                    .method = .POST,
                    .scheme = "http",
                    .authority = "localhost",
                    .path = "/test/ServerStream",
                    .protocol = null,
                    .headers = .{ .items = &.{} },
                },
                .body = &.{},
                .trailers = .{ .items = &.{} },
            },
            .arena = arena,
            .request_body = null,
            .reset_code = null,
            .response_started = false,
            .sink = .{ .ptr = self, .vtable = &.{
                .buffered = buffered,
                .begin = begin,
                .write = write,
                .end = end,
                .reset = reset,
            } },
            .parked = false,
            .context = null,
            .wake = .progress,
            .deadline = .none,
        };
    }

    fn buffered(
        _: *anyopaque,
        _: http.h2.engine.ResponseOptions,
        _: []const u8,
    ) Sink.SinkError!void {
        unreachable;
    }

    fn begin(ptr: *anyopaque, _: http.h2.engine.ResponseOptions) Sink.SinkError!void {
        const self: *TestOutput = @ptrCast(@alignCast(ptr));
        if (self.block_begin) return error.WouldBlock;
        self.heads += 1;
    }

    fn write(ptr: *anyopaque, bytes: []const u8) Sink.SinkError!usize {
        const self: *TestOutput = @ptrCast(@alignCast(ptr));
        const count = @min(self.credit, bytes.len);
        self.body.writer.writeAll(bytes[0..count]) catch return error.OutOfMemory;
        self.credit -= @intCast(count);
        return count;
    }

    fn end(ptr: *anyopaque, trailers: []const http.Header) Sink.SinkError!void {
        const self: *TestOutput = @ptrCast(@alignCast(ptr));
        if (self.block_end) return error.WouldBlock;
        self.trailers = trailers;
    }

    fn reset(ptr: *anyopaque, code: http.h2.frame.ErrorCode) Sink.SinkError!void {
        const self: *TestOutput = @ptrCast(@alignCast(ptr));
        assert(code == .cancel);
        self.resets += 1;
    }
};

fn alreadyExpired(stream: *grpc.server.Stream) !time.OptionalTimestamp {
    const now = try stream.now();
    const past = now.toStd().subDuration(.fromNanoseconds(1));
    return .init(try .fromStd(past));
}

test "a later deadline preserves sent messages and a blocked write retains its tail" {
    var arena: ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var output: TestOutput = .{ .body = .init(arena.allocator()), .credit = 2 };
    var exchange = output.exchange(arena.allocator());
    var stream: grpc.server.Stream = try .init(testing.io, &exchange);
    var app: App = .{};
    var state: StreamingApp.State = .{
        .input_complete = true,
        .final_ready = true,
        .queued = &.{ "one", "two" },
        .delay_ms = 60_000,
        .wake = try alreadyExpired(&stream),
    };

    try state.advance(&app, &stream);
    try testing.expect(exchange.parked);
    try testing.expectEqual(@as(usize, 2), output.body.written().len);
    try testing.expectEqual(@as(usize, 6), stream.unsent());
    try testing.expectEqual(@as(u32, 0), state.sent_count);

    output.credit = 1024;
    exchange.parked = false;
    try state.advance(&app, &stream);
    try testing.expect(exchange.parked);
    try testing.expectEqual(@as(u32, 1), state.sent_count);
    var expected_buffer: [16]u8 = undefined;
    const expected = try grpc.message.write(&expected_buffer, "one", false);
    try testing.expectEqualSlices(u8, expected, output.body.written());

    // The next message is still delayed. Expiry sends status 4 after the
    // complete first message, without a second head or a second message.
    stream.deadline = try alreadyExpired(&stream);
    try state.advance(&app, &stream);
    try testing.expect(stream.finished);
    try testing.expectEqual(@as(u32, 1), output.heads);
    try testing.expectEqualSlices(u8, expected, output.body.written());
    const trailers: http.Headers = .{ .items = output.trailers };
    try testing.expectEqualStrings("4", trailers.get("grpc-status").?);
    try testing.expect(trailers.get("grpc-status-details-bin") == null);
    try testing.expect(exchange.deadline.get() == null);
}

test "a blocked deadline trailer waits for credit without another expired timer" {
    var arena: ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var output: TestOutput = .{ .body = .init(arena.allocator()), .block_end = true };
    var exchange = output.exchange(arena.allocator());
    exchange.request.head.headers = .{ .items = &.{.{ .name = "grpc-timeout", .value = "0n" }} };
    var stream: grpc.server.Stream = try .init(testing.io, &exchange);
    var app: App = .{};
    var state: StreamingApp.State = .{};
    try testing.expect(stream.deadline.get() != null);
    try testing.expectError(error.WouldBlock, state.advance(&app, &stream));
    try stream.park(.none);
    try testing.expect(exchange.parked);
    try testing.expect(exchange.deadline.get() == null);
    try testing.expect(!stream.finished);
    try testing.expectEqual(@as(usize, 0), output.body.written().len);

    output.block_end = false;
    try state.advance(&app, &stream);
    try testing.expect(stream.finished);
    try testing.expectEqual(@as(u32, 1), output.heads);
    const trailers: http.Headers = .{ .items = output.trailers };
    try testing.expectEqualStrings("4", trailers.get("grpc-status").?);
    try testing.expect(trailers.get("grpc-status-details-bin") == null);
}

test "configured unlimited and large limits replace the stream default before its first read" {
    const Source = struct {
        const Self = @This();
        sent: bool = false,

        fn next(ptr: *anyopaque) http.stream.ReadError!http.stream.ReadResult {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (self.sent) return error.Pending;
            self.sent = true;
            // An envelope for 4 MiB + 1, without the body allocation.
            return .{ .data = "\x00\x00\x40\x00\x01" };
        }

        fn close(_: *anyopaque) void {}
    };
    for ([_]usize{ 0, 4 * 1024 * 1024 + 1, 64 }) |limit| {
        var arena: ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var output: TestOutput = .{ .body = .init(arena.allocator()) };
        var exchange = output.exchange(arena.allocator());
        exchange.request.head.headers = .{ .items = &.{
            .{ .name = "content-type", .value = "application/grpc" },
            .{ .name = "grpc-timeout", .value = "60000m" },
        } };
        var source: Source = .{};
        exchange.request_body = .{ .ptr = &source, .vtable = &.{
            .next = Source.next,
            .close = Source.close,
        } };
        var stream: grpc.server.Stream = try .init(testing.io, &exchange);
        const deadline = stream.deadline;
        var app: StreamingApp = .{ .app = .{ .limit = limit } };
        if (limit == 64) {
            try testing.expectError(error.TooLarge, app.handle(&stream));
            continue;
        }
        try app.handle(&stream);
        try testing.expect(exchange.parked);
        try testing.expect(!stream.finished);
        try testing.expectEqual(@as(u32, 4 * 1024 * 1024 + 1), stream.header.?.length);
        try app.handle(&stream);
        try testing.expectEqual(deadline, stream.deadline);
        try testing.expectEqual(deadline, exchange.deadline);
    }
}

test "a blocked final response head cannot rearm an observed RPC deadline" {
    var arena: ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var output: TestOutput = .{ .body = .init(arena.allocator()), .block_begin = true };
    var exchange = output.exchange(arena.allocator());
    exchange.request.head.headers = .{ .items = &.{
        .{ .name = "content-type", .value = "application/grpc" },
        .{ .name = "grpc-timeout", .value = "0n" },
    } };
    var app: StreamingApp = .{ .app = .{} };
    var adapter: grpc.server.Adapter = .initStreaming(
        testing.io,
        grpc.server.StreamingHandler.init(&app, StreamingApp.handle),
    );
    const engine = adapter.engine();
    for (0..3) |_| {
        exchange.parked = false;
        try engine.vtable.handle(engine.ptr, &exchange);
        try testing.expect(exchange.parked);
        try testing.expect(exchange.deadline.get() == null);
        try testing.expect(!exchange.response_started);
        exchange.wake = .expired;
    }
    output.block_begin = false;
    try engine.vtable.handle(engine.ptr, &exchange);
    try testing.expectEqual(@as(u32, 1), output.heads);
    const trailers: http.Headers = .{ .items = output.trailers };
    try testing.expectEqualStrings("4", trailers.get("grpc-status").?);
}

test "expiry resets a partial frame but finishes cleanly before or after whole frames" {
    for ([_]u32{ 0, 2, 6, 8 }) |credit| {
        var arena: ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var output: TestOutput = .{ .body = .init(arena.allocator()), .credit = credit };
        var exchange = output.exchange(arena.allocator());
        var stream: grpc.server.Stream = try .init(testing.io, &exchange);
        var app: App = .{};
        var state: StreamingApp.State = .{
            .input_complete = true,
            .final_ready = true,
            .queued = &.{ "one", "two" },
        };
        try state.advance(&app, &stream);
        try testing.expect(exchange.parked);
        try testing.expectEqual(credit, output.body.written().len);
        stream.deadline = try alreadyExpired(&stream);
        try state.advance(&app, &stream);
        try testing.expect(stream.finished);
        try testing.expect(exchange.deadline.get() == null);
        if (credit == 2 or credit == 6) {
            try testing.expectEqual(@as(u32, 1), output.resets);
            try testing.expectEqual(@as(usize, 0), output.trailers.len);
        } else {
            try testing.expectEqual(@as(u32, 0), output.resets);
            const trailers: http.Headers = .{ .items = output.trailers };
            try testing.expectEqualStrings("4", trailers.get("grpc-status").?);
        }
    }
}
