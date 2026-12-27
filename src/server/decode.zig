//! Bounded plaintext storage for compressed request messages.

const std = @import("std");
const mem = std.mem;
const Allocator = mem.Allocator;
const testing = std.testing;

const compression = @import("../compression.zig");

const min_plaintext_bytes = 64 * 1024;

/// Decode one compressed message without reserving the whole limit up front.
/// The first buffer is eight times the compressed size, with a 64 KiB floor.
/// A full buffer doubles the next allocation, capped at `limit`. Successful
/// decode shrinks the allocation so the next arena allocation reuses the tail.
pub fn growing(
    arena: Allocator,
    codec: *const compression.Codec,
    bytes: []const u8,
    limit: u32,
) (compression.DecodeError || Allocator.Error)![]u8 {
    var len = @min(@as(usize, limit), @max(min_plaintext_bytes, bytes.len *| 8));
    while (true) {
        const plain = try arena.alloc(u8, len);
        const decoded = codec.decode(bytes, plain) catch |err| switch (err) {
            error.BufferTooSmall => {
                arena.free(plain);
                if (len >= limit) return error.BufferTooSmall;
                len = @min(limit, len *| 2);
                continue;
            },
            error.DecodeFailed => {
                arena.free(plain);
                return error.DecodeFailed;
            },
        };
        return arena.realloc(plain, decoded);
    }
}

var probe_decoded_len: usize = 0;
var probe_target_lens: [4]usize = undefined;
var probe_target_count: u32 = 0;

fn probeMaxEncodedLen(input_len: usize) usize {
    return input_len;
}

fn probeEncode(_: []const u8, _: []u8) compression.EncodeError!usize {
    unreachable;
}

fn probeDecode(_: []const u8, target: []u8) compression.DecodeError!usize {
    probe_target_lens[probe_target_count] = target.len;
    probe_target_count += 1;
    if (target.len < probe_decoded_len) return error.BufferTooSmall;
    @memset(target[0..probe_decoded_len], 'x');
    return probe_decoded_len;
}

const probe_codec: compression.Codec = .{
    .name = "probe",
    .maxEncodedLen = probeMaxEncodedLen,
    .encode = probeEncode,
    .decode = probeDecode,
};

test "compressed decode doubles to the limit and shrinks to the plaintext" {
    probe_decoded_len = 150_000;
    probe_target_count = 0;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    const plain = try growing(arena.allocator(), &probe_codec, "x", 200_000);
    try testing.expectEqual(@as(u32, 3), probe_target_count);
    try testing.expectEqualSlices(usize, &.{ 65_536, 131_072, 200_000 }, probe_target_lens[0..3]);
    try testing.expectEqual(@as(usize, 150_000), plain.len);

    const guard = try arena.allocator().alloc(u8, 1);
    try testing.expectEqual(@intFromPtr(plain.ptr) + plain.len, @intFromPtr(guard.ptr));
}

test "compressed decode starts at eight times a large compressed message" {
    probe_decoded_len = 70_000;
    probe_target_count = 0;
    const source: [10_000]u8 = @splat(0);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    const plain = try growing(arena.allocator(), &probe_codec, &source, 100_000);
    try testing.expectEqual(@as(u32, 1), probe_target_count);
    try testing.expectEqual(@as(usize, 80_000), probe_target_lens[0]);
    try testing.expectEqual(@as(usize, 70_000), plain.len);
}
