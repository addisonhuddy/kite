const std = @import("std");
const zstd = @import("zstd.zig");

pub const Error = error{
    UnsupportedCompression,
    InvalidCompression,
    InvalidSnappy,
    InvalidLz4,
    InvalidZstd,
    DecompressedTooLarge,
};

/// A malicious broker could send a tiny batch that expands hugely; cap the
/// decompressed size per batch to match the transport response frame limit.
pub const max_decompressed_len: usize = 128 << 20;

pub fn decompress(alloc: std.mem.Allocator, codec: u3, input: []const u8) ![]u8 {
    return decompressWithLimit(alloc, codec, input, max_decompressed_len);
}

fn decompressWithLimit(alloc: std.mem.Allocator, codec: u3, input: []const u8, limit: usize) ![]u8 {
    return switch (codec) {
        0 => alloc.dupe(u8, input),
        1 => streamFlate(alloc, input, limit),
        2 => streamSnappy(alloc, input, limit),
        3 => streamLz4(alloc, input, limit),
        4 => zstd.decompress(alloc, input, limit),
        else => error.UnsupportedCompression,
    };
}

/// Fail `append`/`appendSlice` calls that would grow `out` past `limit`.
fn reserve(out: *std.ArrayListUnmanaged(u8), extra: usize, limit: usize) Error!void {
    if (out.items.len +| extra > limit) return error.DecompressedTooLarge;
}

fn streamFlate(alloc: std.mem.Allocator, input: []const u8, limit: usize) ![]u8 {
    var reader: std.Io.Reader = .fixed(input);
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    var flate_buf: [std.compress.flate.max_window_len + 4096]u8 = undefined;
    var d = std.compress.flate.Decompress.init(&reader, .gzip, &flate_buf);
    // Pump in chunks so `out` can never grow past limit+1.
    while (true) {
        const chunk = d.reader.peekGreedy(1) catch |err| switch (err) {
            error.EndOfStream => break,
            else => return err,
        };
        const take_n = @min(chunk.len, limit +| 1 -| out.written().len);
        out.writer.writeAll(chunk[0..take_n]) catch return error.OutOfMemory;
        d.reader.toss(take_n);
        if (out.written().len > limit) return error.DecompressedTooLarge;
    }
    return out.toOwnedSlice();
}

fn readLe32(data: []const u8, pos: *usize) !u32 {
    if (data.len -| pos.* < 4) return error.InvalidCompression;
    const v = std.mem.readInt(u32, data[pos.*..][0..4], .little);
    pos.* += 4;
    return v;
}

fn readBe32(data: []const u8, pos: *usize) !u32 {
    if (data.len -| pos.* < 4) return error.InvalidCompression;
    const v = std.mem.readInt(u32, data[pos.*..][0..4], .big);
    pos.* += 4;
    return v;
}

fn readSnappyVarint(data: []const u8, pos: *usize) !usize {
    var value: usize = 0;
    var shift: u6 = 0;
    while (true) {
        if (pos.* >= data.len or shift >= @bitSizeOf(usize)) return error.InvalidSnappy;
        const b = data[pos.*];
        pos.* += 1;
        value |= @as(usize, b & 0x7f) << shift;
        if (b & 0x80 == 0) return value;
        shift += 7;
    }
}

fn decodeRawSnappy(alloc: std.mem.Allocator, input: []const u8, out: *std.ArrayListUnmanaged(u8), limit: usize) !void {
    var pos: usize = 0;
    const start = out.items.len;
    const expected = try readSnappyVarint(input, &pos);
    if (expected > limit) return error.DecompressedTooLarge;
    while (pos < input.len and out.items.len - start < expected) {
        const tag = input[pos];
        pos += 1;
        switch (tag & 3) {
            0 => {
                var len: usize = (tag >> 2) + 1;
                if (len >= 61) {
                    const nbytes = len - 60;
                    if (nbytes > 4 or input.len -| pos < nbytes) return error.InvalidSnappy;
                    len = 0;
                    for (0..nbytes) |j| len |= @as(usize, input[pos + j]) << @intCast(j * 8);
                    pos += nbytes;
                    len += 1;
                }
                if (input.len -| pos < len) return error.InvalidSnappy;
                try reserve(out, len, limit);
                try out.appendSlice(alloc, input[pos .. pos + len]);
                pos += len;
            },
            1 => {
                if (pos >= input.len) return error.InvalidSnappy;
                const len: usize = 4 + ((tag >> 2) & 7);
                const offset = (@as(usize, tag >> 5) << 8) | input[pos];
                pos += 1;
                try copyMatch(alloc, out, offset, len, start, limit);
            },
            2 => {
                if (input.len -| pos < 2) return error.InvalidSnappy;
                const len: usize = (tag >> 2) + 1;
                const offset = @as(usize, input[pos]) | (@as(usize, input[pos + 1]) << 8);
                pos += 2;
                try copyMatch(alloc, out, offset, len, start, limit);
            },
            3 => {
                if (input.len -| pos < 4) return error.InvalidSnappy;
                const len: usize = (tag >> 2) + 1;
                const offset = @as(usize, input[pos]) |
                    (@as(usize, input[pos + 1]) << 8) |
                    (@as(usize, input[pos + 2]) << 16) |
                    (@as(usize, input[pos + 3]) << 24);
                pos += 4;
                try copyMatch(alloc, out, offset, len, start, limit);
            },
            else => unreachable,
        }
    }
    if (out.items.len - start != expected) return error.InvalidSnappy;
}

fn copyMatch(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    offset: usize,
    len: usize,
    start: usize,
    limit: usize,
) !void {
    if (offset == 0 or offset > out.items.len - start) return error.InvalidSnappy;
    try reserve(out, len, limit);
    for (0..len) |_| try out.append(alloc, out.items[out.items.len - offset]);
}

fn streamSnappy(alloc: std.mem.Allocator, input: []const u8, limit: usize) ![]u8 {
    var out: std.ArrayListUnmanaged(u8) = .empty;
    errdefer out.deinit(alloc);
    const magic = "\x82SNAPPY\x00";
    if (!std.mem.startsWith(u8, input, magic)) {
        try decodeRawSnappy(alloc, input, &out, limit);
        return out.toOwnedSlice(alloc);
    }
    var pos = magic.len;
    if (input.len -| pos < 8) return error.InvalidSnappy;
    _ = try readBe32(input, &pos);
    _ = try readBe32(input, &pos);
    while (pos < input.len) {
        const block_len = try readBe32(input, &pos);
        if (input.len -| pos < block_len) return error.InvalidSnappy;
        try decodeRawSnappy(alloc, input[pos .. pos + block_len], &out, limit);
        pos += block_len;
    }
    return out.toOwnedSlice(alloc);
}

fn decodeRawLz4(alloc: std.mem.Allocator, input: []const u8, out: *std.ArrayListUnmanaged(u8), limit: usize) !void {
    var pos: usize = 0;
    while (pos < input.len) {
        const token = input[pos];
        pos += 1;
        var literal_len: usize = token >> 4;
        if (literal_len == 15) {
            while (true) {
                if (pos >= input.len) return error.InvalidLz4;
                const n = input[pos];
                pos += 1;
                literal_len += n;
                if (n != 255) break;
            }
        }
        if (input.len -| pos < literal_len) return error.InvalidLz4;
        try reserve(out, literal_len, limit);
        try out.appendSlice(alloc, input[pos .. pos + literal_len]);
        pos += literal_len;
        if (pos == input.len) break;
        if (input.len -| pos < 2) return error.InvalidLz4;
        const offset = std.mem.readInt(u16, input[pos..][0..2], .little);
        pos += 2;
        if (offset == 0 or offset > out.items.len) return error.InvalidLz4;
        var match_len: usize = (token & 15) + 4;
        if ((token & 15) == 15) {
            while (true) {
                if (pos >= input.len) return error.InvalidLz4;
                const n = input[pos];
                pos += 1;
                match_len += n;
                if (n != 255) break;
            }
        }
        try copyLz4Match(alloc, out, offset, match_len, limit);
    }
}

fn copyLz4Match(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    offset: usize,
    len: usize,
    limit: usize,
) !void {
    if (offset == 0 or offset > out.items.len) return error.InvalidLz4;
    try reserve(out, len, limit);
    for (0..len) |_| try out.append(alloc, out.items[out.items.len - offset]);
}

/// The HC byte of an LZ4 frame, over its descriptor (FLG up to HC).
pub fn lz4HeaderChecksum(descriptor: []const u8) u8 {
    return @truncate(std.hash.XxHash32.hash(0, descriptor) >> 8);
}

fn streamLz4(alloc: std.mem.Allocator, input: []const u8, limit: usize) ![]u8 {
    if (input.len < 7 or std.mem.readInt(u32, input[0..4], .little) != 0x184d2204)
        return error.InvalidLz4;
    const flg = input[4];
    if (flg >> 6 != 1) return error.InvalidLz4;
    var pos: usize = 6;
    if (flg & 8 != 0) {
        if (input.len -| pos < 8) return error.InvalidLz4;
        pos += 8;
    }
    if (flg & 1 != 0) {
        if (input.len -| pos < 4) return error.InvalidLz4;
        pos += 4;
    }
    if (pos >= input.len) return error.InvalidLz4;
    if (input[pos] != lz4HeaderChecksum(input[4..pos])) return error.InvalidLz4;
    pos += 1;

    var out: std.ArrayListUnmanaged(u8) = .empty;
    errdefer out.deinit(alloc);
    while (true) {
        const block_size = try readLe32(input, &pos);
        if (block_size == 0) break;
        const uncompressed = block_size & 0x80000000 != 0;
        const len = block_size & 0x7fffffff;
        if (input.len -| pos < len) return error.InvalidLz4;
        const block = input[pos .. pos + len];
        pos += len;
        // The block checksum covers the block as stored, before decoding.
        if (flg & 0x10 != 0 and try readLe32(input, &pos) != std.hash.XxHash32.hash(0, block))
            return error.InvalidLz4;
        if (uncompressed) {
            try reserve(&out, len, limit);
            try out.appendSlice(alloc, block);
        } else {
            try decodeRawLz4(alloc, block, &out, limit);
        }
    }
    if (flg & 4 != 0 and try readLe32(input, &pos) != std.hash.XxHash32.hash(0, out.items))
        return error.InvalidLz4;
    return out.toOwnedSlice(alloc);
}

test "decompresses gzip" {
    const compressed = [_]u8{
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03,
        0x4b, 0x4c, 0x4a, 0x4e, 0x44, 0x45, 0x00, 0x04, 0xc0, 0x26,
        0xdc, 0x12, 0x00, 0x00, 0x00,
    };
    const result = try decompress(std.testing.allocator, 1, &compressed);
    defer std.testing.allocator.free(result);
    try std.testing.expectEqualStrings("abcabcabcabcabcabc", result);
}

test "decompresses raw and xerial snappy" {
    const raw = [_]u8{ 18, 8, 'a', 'b', 'c', 0x1d, 3, 0x0e, 3, 0 };
    const result = try decompress(std.testing.allocator, 2, &raw);
    defer std.testing.allocator.free(result);
    try std.testing.expectEqualStrings("abcabcabcabcabcabc", result);

    var xerial: [20 + raw.len]u8 = undefined;
    @memcpy(xerial[0..8], "\x82SNAPPY\x00");
    std.mem.writeInt(u32, xerial[8..12], 1, .big);
    std.mem.writeInt(u32, xerial[12..16], 0, .big);
    std.mem.writeInt(u32, xerial[16..20], raw.len, .big);
    @memcpy(xerial[20 .. 20 + raw.len], &raw);
    const framed = try decompress(std.testing.allocator, 2, &xerial);
    defer std.testing.allocator.free(framed);
    try std.testing.expectEqualStrings("abcabcabcabcabcabc", framed);

    var multi: [16 + 2 * (4 + raw.len)]u8 = undefined;
    @memcpy(multi[0..8], "\x82SNAPPY\x00");
    std.mem.writeInt(u32, multi[8..12], 1, .big);
    std.mem.writeInt(u32, multi[12..16], 0, .big);
    std.mem.writeInt(u32, multi[16..20], raw.len, .big);
    @memcpy(multi[20 .. 20 + raw.len], &raw);
    const second_len = 20 + raw.len;
    std.mem.writeInt(u32, multi[second_len .. second_len + 4], raw.len, .big);
    @memcpy(multi[second_len + 4 .. second_len + 4 + raw.len], &raw);
    const multi_result = try decompress(std.testing.allocator, 2, &multi);
    defer std.testing.allocator.free(multi_result);
    try std.testing.expectEqualStrings(
        "abcabcabcabcabcabcabcabcabcabcabcabc",
        multi_result,
    );
}

test "decompresses snappy literals with extended lengths" {
    const a = std.testing.allocator;
    var payload: [300]u8 = undefined;
    for (&payload, 0..) |*b, i| b.* = @intCast('!' + i % 90);
    for ([_]usize{ 60, 61, 74, 256, 257, 300 }) |n| {
        var buf: [3 + 3 + payload.len]u8 = undefined;
        var w: usize = 0;
        var v = n;
        while (v >= 0x80) : (v >>= 7) {
            buf[w] = @intCast((v & 0x7f) | 0x80);
            w += 1;
        }
        buf[w] = @intCast(v);
        w += 1;
        const m = n - 1;
        if (m < 60) {
            buf[w] = @intCast(m << 2);
            w += 1;
        } else if (m < 256) {
            buf[w] = 60 << 2;
            buf[w + 1] = @intCast(m);
            w += 2;
        } else {
            buf[w] = 61 << 2;
            buf[w + 1] = @intCast(m & 0xff);
            buf[w + 2] = @intCast(m >> 8);
            w += 3;
        }
        @memcpy(buf[w .. w + n], payload[0..n]);
        w += n;
        const result = try decompress(a, 2, buf[0..w]);
        defer a.free(result);
        try std.testing.expectEqualSlices(u8, payload[0..n], result);
    }
}

test "decompresses lz4 frame" {
    const compressed = [_]u8{
        0x04, 0x22, 0x4d, 0x18, 0x60, 0x40, 0x82,
        0x06, 0x00, 0x00, 0x00, 0x3b, 'a',  'b',
        'c',  3,    0,    0x00, 0x00, 0x00, 0x00,
    };
    const result = try decompress(std.testing.allocator, 3, &compressed);
    defer std.testing.allocator.free(result);
    try std.testing.expectEqualStrings("abcabcabcabcabcabc", result);
}

test "decompression limit is enforced per codec" {
    const a = std.testing.allocator;
    // gzip: existing vector expands to 18 bytes; limit of 4 trips the cap.
    const gz = [_]u8{
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03,
        0x4b, 0x4c, 0x4a, 0x4e, 0x44, 0x45, 0x00, 0x04, 0xc0, 0x26,
        0xdc, 0x12, 0x00, 0x00, 0x00,
    };
    try std.testing.expectError(
        error.DecompressedTooLarge,
        decompressWithLimit(a, 1, &gz, 4),
    );
    // snappy: declared length above the limit fails before decoding.
    const snappy_hdr = [_]u8{5}; // varint: declared output length 5
    try std.testing.expectError(
        error.DecompressedTooLarge,
        decompressWithLimit(a, 2, &snappy_hdr, 4),
    );
    // snappy literal copy that would exceed the limit also fails.
    const raw = [_]u8{ 18, 8, 'a', 'b', 'c', 0x1d, 3, 0x0e, 3, 0 };
    try std.testing.expectError(
        error.DecompressedTooLarge,
        decompressWithLimit(a, 2, &raw, 4),
    );
    // lz4: same existing frame expands to 18 bytes.
    const lz4 = [_]u8{
        0x04, 0x22, 0x4d, 0x18, 0x60, 0x40, 0x82,
        0x06, 0x00, 0x00, 0x00, 0x3b, 'a',  'b',
        'c',  3,    0,    0x00, 0x00, 0x00, 0x00,
    };
    try std.testing.expectError(
        error.DecompressedTooLarge,
        decompressWithLimit(a, 3, &lz4, 4),
    );
    // and a large enough limit still succeeds.
    const ok = try decompressWithLimit(a, 3, &lz4, 64);
    defer a.free(ok);
    try std.testing.expectEqualStrings("abcabcabcabcabcabc", ok);
}

/// `abcabcabcabcabcabc` with header, block and content checksums.
const lz4_checksummed = [_]u8{
    0x04, 0x22, 0x4d, 0x18, 0x74, 0x40, 0xbd,
    0x0c, 0x00, 0x00, 0x00, 0x36, 'a',  'b',
    'c',  3,    0,    0x50, 'b',  'c',  'a',
    'b',  'c',  0xe0, 0x45, 0x2b, 0x14, 0x00,
    0x00, 0x00, 0x00, 0x9b, 0x7c, 0xfb, 0x30,
};

test "verifies lz4 header, block and content checksums" {
    const a = std.testing.allocator;
    const result = try decompress(a, 3, &lz4_checksummed);
    defer a.free(result);
    try std.testing.expectEqualStrings("abcabcabcabcabcabc", result);

    // The HC byte, a literal (caught by the block checksum), the block
    // checksum and the content checksum.
    for ([_]usize{ 6, 12, 23, 31 }) |at| {
        var bad = lz4_checksummed;
        bad[at] ^= 1;
        try std.testing.expectError(error.InvalidLz4, decompress(a, 3, &bad));
    }
    try std.testing.expectError(error.InvalidCompression, decompress(a, 3, lz4_checksummed[0 .. lz4_checksummed.len - 1]));
}

test "verifies the lz4 content checksum without block checksums" {
    const a = std.testing.allocator;
    var frame: [lz4_checksummed.len - 4]u8 = undefined;
    @memcpy(frame[0..23], lz4_checksummed[0..23]);
    @memcpy(frame[23..], lz4_checksummed[27..]);
    frame[4] = 0x64;
    frame[6] = lz4HeaderChecksum(frame[4..6]);
    const result = try decompress(a, 3, &frame);
    defer a.free(result);
    try std.testing.expectEqualStrings("abcabcabcabcabcabc", result);

    frame[12] ^= 1;
    try std.testing.expectError(error.InvalidLz4, decompress(a, 3, &frame));
}

/// `zstd -19 --check` output: Huffman literals in 4 streams and FSE tables.
const zstd_hex =
    "28b52ffd04687d0c00b693321a90a56903d8fe42e8f0b7f8db7fe56e5f12d9dddd3b05fd" ++
    "cb01153700270026003e220c04014339677c290cc7813006c7bca570200185488e82504e" ++
    "d90a42401c000ef925410e490152284791204639b7218c818328c7047572ae21ebaddea9" ++
    "79dbe15d74f7addd8a7597d16de8b73137f7756d78d46b883128ca49631d0ca565bcc472" ++
    "fdca6756de2a1b95e95ea635e5aa25672a9928c92691bc3ff2d3c84645364ae40c4edbf3" ++
    "4b2fcf87776757f433a6396bae9954cd9a665c3c73decc2f7392f9f0e65363c62d9b77a8" ++
    "01921194aca0506b38304c2033e60e30c41857378b31c5e96bf847299841579e50005f00" ++
    "51b2440849614c7bee0542871596a5322292168a61810813a327f5c08c01720a5210a531" ++
    "42b36e56435259cf1fccd0695686d234d7b7a9319f678950d949d65842247c2591391486" ++
    "cac6a02083bcfc2e389d228cef2ae317152c80d43c5500b18a4c10083c99d1a8a141746a" ++
    "80459d2d1ffbca83822a312e4dd242385ccb2cab8308089b914e84944accf959887319de" ++
    "c2a9e8947f1d5b054c8d08698c79e2e8";

fn zstdPlaintext(out: []u8) []const u8 {
    const words = [_][]const u8{ "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel", "india" };
    var w: std.Io.Writer = .fixed(out);
    for (0..60) |i| w.print("{d}: {s} {s} {d}\n", .{ i, words[i * 7 % 9], words[(i * 5 + i / 9) % 9], i * i % 101 }) catch unreachable;
    return w.buffered();
}

test "decompresses zstd from the reference compressor" {
    const a = std.testing.allocator;
    var frame_buf: [zstd_hex.len / 2]u8 = undefined;
    const frame = try std.fmt.hexToBytes(&frame_buf, zstd_hex);
    var plain_buf: [2048]u8 = undefined;
    const plain = zstdPlaintext(&plain_buf);
    const result = try decompress(a, 4, frame);
    defer a.free(result);
    try std.testing.expectEqualStrings(plain, result);

    try std.testing.expectError(error.DecompressedTooLarge, decompressWithLimit(a, 4, frame, plain.len - 1));
    // Bad content checksum, truncation and bad magic.
    var bad = frame_buf;
    bad[bad.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidZstd, decompress(a, 4, &bad));
    for (0..frame.len) |n|
        try std.testing.expectError(error.InvalidZstd, decompress(a, 4, frame[0..n]));
    bad = frame_buf;
    bad[0] ^= 1;
    try std.testing.expectError(error.InvalidZstd, decompress(a, 4, &bad));
}

test "decompresses concatenated, skippable, raw and rle zstd frames" {
    const a = std.testing.allocator;
    const input = [_]u8{
        0x50, 0x2a, 0x4d, 0x18, 2, 0, 0, 0, 'x', 'x', // skippable
        0x28, 0xb5, 0x2f, 0xfd, 0x20, 3, // single segment, 3 bytes
        0x19, 0,    0,    'a',  'b',  'c', // last raw block
        0x28, 0xb5, 0x2f, 0xfd, 0x20, 4,
        0x23, 0, 0, 'z', // last RLE block
    };
    const result = try decompress(a, 4, &input);
    defer a.free(result);
    try std.testing.expectEqualStrings("abczzzz", result);
}

test "zstd decoder scratch does not stay on the caller's allocator" {
    var counting = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    const a = counting.allocator();
    const input = [_]u8{ 0x28, 0xb5, 0x2f, 0xfd, 0x20, 3, 0x19, 0, 0, 'a', 'b', 'c' };
    const result = try decompress(a, 4, &input);
    defer a.free(result);
    try std.testing.expect(counting.allocated_bytes < 1024);
}

test "corrupted zstd never crashes the decoder" {
    const a = std.testing.allocator;
    var frame: [zstd_hex.len / 2]u8 = undefined;
    _ = try std.fmt.hexToBytes(&frame, zstd_hex);
    // Without the checksum flag, damage reaches the block decoder's checks.
    frame[4] &= ~@as(u8, 4);
    var prng = std.Random.DefaultPrng.init(1);
    const random = prng.random();
    for (0..4000) |_| {
        var bad = frame;
        for (0..random.intRangeAtMost(usize, 1, 4)) |_|
            bad[random.intRangeLessThan(usize, 5, bad.len)] ^= random.intRangeAtMost(u8, 1, 255);
        const result = decompressWithLimit(a, 4, bad[0 .. bad.len - 4], 1 << 20) catch continue;
        a.free(result);
    }
}
