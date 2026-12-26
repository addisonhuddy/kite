//! Compressors for produced record batches. They share one greedy LZ77 match
//! finder and favour small code over ratio, to stay within the binary limit.
const std = @import("std");
const decompress = @import("decompress.zig");
const zstd_format = @import("zstd.zig");
const zstd = std.compress.zstd;

/// The values are the codec ids of a record batch's attributes.
pub const Codec = enum(u3) { none, gzip, snappy, lz4, zstd };

const Out = std.ArrayList(u8);
const Allocator = std.mem.Allocator;

pub fn compress(alloc: Allocator, codec: Codec, input: []const u8) Allocator.Error![]u8 {
    var out: Out = .empty;
    errdefer out.deinit(alloc);
    switch (codec) {
        .none => try out.appendSlice(alloc, input),
        .gzip => try gzip(alloc, &out, input),
        .snappy => try snappy(alloc, &out, input),
        .lz4 => try lz4(alloc, &out, input),
        .zstd => try zstdFrame(alloc, &out, input),
    }
    return out.toOwnedSlice(alloc);
}

fn appendInt(alloc: Allocator, out: *Out, comptime T: type, v: T, endian: std.builtin.Endian) !void {
    var b: [@divExact(@bitSizeOf(T), 8)]u8 = undefined;
    std.mem.writeInt(T, &b, v, endian);
    try out.appendSlice(alloc, &b);
}

const Match = struct { literals: []const u8, offset: usize, len: usize };

const Matcher = struct {
    /// Within every format's window.
    const max_offset = 32 << 10;
    const hash_bits = 13;

    src: []const u8,
    pos: usize = 0,
    /// Start of the bytes not yet covered by a match.
    anchor: usize = 0,
    /// Position + 1 of the last occurrence of each hash; 0 is empty.
    table: [1 << hash_bits]u32 = @splat(0),

    /// Like LZ4 requires, no match starts within the last 12 bytes or covers
    /// the last 5.
    fn next(m: *Matcher) ?Match {
        while (m.pos + 12 <= m.src.len) : (m.pos += 1) {
            const at = m.pos;
            const word = std.mem.readInt(u32, m.src[at..][0..4], .little);
            const slot = &m.table[(word *% 2654435761) >> (32 - hash_bits)];
            const seen = slot.*;
            slot.* = @intCast(at + 1);
            if (seen == 0) continue;
            const from = seen - 1;
            if (at - from > max_offset or std.mem.readInt(u32, m.src[from..][0..4], .little) != word) continue;
            var len: usize = 4;
            while (at + len < m.src.len - 5 and m.src[from + len] == m.src[at + len]) len += 1;
            const found: Match = .{ .literals = m.src[m.anchor..at], .offset = at - from, .len = len };
            m.pos = at + len;
            m.anchor = m.pos;
            return found;
        }
        return null;
    }

    fn rest(m: *const Matcher) []const u8 {
        return m.src[m.anchor..];
    }
};

/// Bits are packed from the least significant end, as deflate and zstd do.
const BitWriter = struct {
    alloc: Allocator,
    out: *Out,
    acc: u64 = 0,
    count: u6 = 0,

    fn add(w: *BitWriter, value: u64, bits: u6) !void {
        w.acc |= (value & ((@as(u64, 1) << bits) - 1)) << w.count;
        w.count += bits;
        while (w.count >= 8) : (w.count -= 8) {
            try w.out.append(w.alloc, @truncate(w.acc));
            w.acc >>= 8;
        }
    }

    fn flush(w: *BitWriter) !void {
        if (w.count > 0) try w.out.append(w.alloc, @truncate(w.acc));
        w.acc = 0;
        w.count = 0;
    }
};

// --- gzip: one deflate block with the fixed Huffman codes ---

/// Huffman codes are stored most significant bit first.
fn huffCode(w: *BitWriter, code: u16, bits: u4) !void {
    try w.add(@bitReverse(code) >> @intCast(16 - @as(u5, bits)), bits);
}

fn fixedSymbol(w: *BitWriter, sym: u16) !void {
    if (sym < 144) return huffCode(w, 0x30 + sym, 8);
    if (sym < 256) return huffCode(w, 0x190 + sym - 144, 9);
    if (sym < 280) return huffCode(w, sym - 256, 7);
    return huffCode(w, 0xc0 + sym - 280, 8);
}

fn deflateMatch(w: *BitWriter, offset: usize, len: usize) !void {
    if (len == 258) {
        try fixedSymbol(w, 285);
    } else {
        const l: u16 = @intCast(len - 3);
        const extra: u4 = if (l < 8) 0 else std.math.log2_int(u16, l) - 2;
        try fixedSymbol(w, 257 + 4 * @as(u16, extra) + (l >> extra));
        try w.add(l, extra);
    }
    const d: u16 = @intCast(offset - 1);
    const extra: u4 = if (d < 4) 0 else std.math.log2_int(u16, d) - 1;
    try huffCode(w, 2 * @as(u16, extra) + (d >> extra), 5);
    try w.add(d, extra);
}

fn gzip(alloc: Allocator, out: *Out, input: []const u8) !void {
    try out.appendSlice(alloc, &.{ 0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff });
    const body_at = out.items.len;
    var w: BitWriter = .{ .alloc = alloc, .out = out };
    try w.add(0b011, 3); // final block, fixed codes
    var m: Matcher = .{ .src = input };
    while (m.next()) |match| {
        for (match.literals) |b| try fixedSymbol(&w, b);
        var left = match.len;
        while (left > 0) {
            // At most 258 per match, never leaving less than the minimum of 3.
            const n = if (left <= 258) left else @min(258, left - 3);
            try deflateMatch(&w, match.offset, n);
            left -= n;
        }
    }
    for (m.rest()) |b| try fixedSymbol(&w, b);
    try fixedSymbol(&w, 256);
    try w.flush();
    // The fixed codes can expand binary data by 1/8; store it instead.
    const max_stored = std.math.maxInt(u16);
    if (out.items.len - body_at > input.len + 5 * (input.len / max_stored + 1)) {
        out.shrinkRetainingCapacity(body_at);
        var at: usize = 0;
        while (at < input.len) {
            const chunk = input[at..@min(input.len, at + max_stored)];
            at += chunk.len;
            try out.append(alloc, @intFromBool(at == input.len));
            try appendInt(alloc, out, u16, @intCast(chunk.len), .little);
            try appendInt(alloc, out, u16, ~@as(u16, @intCast(chunk.len)), .little);
            try out.appendSlice(alloc, chunk);
        }
    }
    try appendInt(alloc, out, u32, std.hash.Crc32.hash(input), .little);
    try appendInt(alloc, out, u32, @truncate(input.len), .little);
}

// --- snappy: the xerial stream framing Kafka's Java client uses ---

fn snappyLiterals(alloc: Allocator, out: *Out, literals: []const u8) !void {
    if (literals.len == 0) return;
    const n = literals.len - 1;
    if (n < 60) {
        try out.append(alloc, @intCast(n << 2));
    } else {
        try out.append(alloc, 61 << 2);
        try appendInt(alloc, out, u16, @intCast(n), .little);
    }
    try out.appendSlice(alloc, literals);
}

fn snappy(alloc: Allocator, out: *Out, input: []const u8) !void {
    try out.appendSlice(alloc, "\x82SNAPPY\x00\x00\x00\x00\x01\x00\x00\x00\x01");
    var chunks = std.mem.window(u8, input, 32 << 10, 32 << 10);
    while (chunks.next()) |chunk| {
        if (chunk.len == 0) break;
        const size_at = out.items.len;
        try appendInt(alloc, out, u32, 0, .big);
        var n = chunk.len;
        while (n >= 0x80) : (n >>= 7) try out.append(alloc, @intCast((n & 0x7f) | 0x80));
        try out.append(alloc, @intCast(n));
        var m: Matcher = .{ .src = chunk };
        while (m.next()) |match| {
            try snappyLiterals(alloc, out, match.literals);
            var left = match.len;
            while (left > 0) {
                const len: usize = @min(left, 64);
                try out.append(alloc, @intCast(((len - 1) << 2) | 2));
                try appendInt(alloc, out, u16, @intCast(match.offset), .little);
                left -= len;
            }
        }
        try snappyLiterals(alloc, out, m.rest());
        std.mem.writeInt(u32, out.items[size_at..][0..4], @intCast(out.items.len - size_at - 4), .big);
    }
}

// --- lz4: a frame of independent 64 KiB blocks, without optional checksums ---

/// The part of a length that doesn't fit its 4-bit field in the token.
fn lz4Length(alloc: Allocator, out: *Out, n: usize) !void {
    if (n < 15) return;
    var left = n - 15;
    while (left >= 255) : (left -= 255) try out.append(alloc, 255);
    try out.append(alloc, @intCast(left));
}

fn lz4Sequence(alloc: Allocator, out: *Out, literals: []const u8, match: ?Match) !void {
    const ml = if (match) |found| found.len - 4 else 0;
    const literal_nibble: usize = @min(literals.len, 15);
    const match_nibble: usize = @min(ml, 15);
    try out.append(alloc, @intCast((literal_nibble << 4) | match_nibble));
    try lz4Length(alloc, out, literals.len);
    try out.appendSlice(alloc, literals);
    if (match) |found| {
        try appendInt(alloc, out, u16, @intCast(found.offset), .little);
        try lz4Length(alloc, out, ml);
    }
}

fn lz4(alloc: Allocator, out: *Out, input: []const u8) !void {
    const descriptor = [_]u8{ 0x60, 0x40 }; // version 1, independent blocks, 64 KiB
    try appendInt(alloc, out, u32, 0x184d2204, .little);
    try out.appendSlice(alloc, &descriptor);
    try out.append(alloc, decompress.lz4HeaderChecksum(&descriptor));
    var chunks = std.mem.window(u8, input, 64 << 10, 64 << 10);
    while (chunks.next()) |chunk| {
        if (chunk.len == 0) break;
        const size_at = out.items.len;
        try appendInt(alloc, out, u32, 0, .little);
        var m: Matcher = .{ .src = chunk };
        while (m.next()) |match| try lz4Sequence(alloc, out, match.literals, match);
        try lz4Sequence(alloc, out, m.rest(), null);
        var size: u32 = @intCast(out.items.len - size_at - 4);
        if (size >= chunk.len) {
            out.shrinkRetainingCapacity(size_at + 4);
            try out.appendSlice(alloc, chunk);
            size = @as(u32, @intCast(chunk.len)) | 0x80000000;
        }
        std.mem.writeInt(u32, out.items[size_at..][0..4], size, .little);
    }
    try appendInt(alloc, out, u32, 0, .little); // end mark
}

// --- zstd: raw literals and the predefined sequence tables ---

/// An FSE encoding table, the mirror of the decoder's.
const FseEncoder = struct {
    log: u4,
    states: [64]u16,
    delta_bits: [53]u32,
    delta_state: [53]i32,

    fn init(comptime probs: []const i16, comptime log: u4) FseEncoder {
        @setEvalBranchQuota(10_000);
        const size = 1 << log;
        var t: FseEncoder = .{ .log = log, .states = @splat(0), .delta_bits = @splat(0), .delta_state = @splat(0) };
        var symbols: [size]u8 = undefined;
        var cumul: [probs.len]u16 = undefined;
        var high: usize = size;
        var total: u16 = 0;
        for (probs, 0..) |p, s| {
            cumul[s] = total;
            if (p == -1) {
                high -= 1;
                symbols[high] = s;
                total += 1;
            } else total += p;
        }
        var at: usize = 0;
        for (probs, 0..) |p, s| {
            var i: i16 = 0;
            while (i < p) : (i += 1) {
                symbols[at] = s;
                at = (at + (size >> 1) + (size >> 3) + 3) % size;
                while (at >= high) at = (at + (size >> 1) + (size >> 3) + 3) % size;
            }
        }
        var before = cumul;
        for (symbols, 0..) |s, u| {
            t.states[before[s]] = size + u;
            before[s] += 1;
        }
        for (probs, 0..) |p, s| {
            const n: u32 = @abs(p);
            if (n == 0) continue;
            const bits: u32 = if (n == 1) log else log - std.math.log2_int(u32, n - 1);
            t.delta_bits[s] = (bits << 16) - (n << bits);
            t.delta_state[s] = @as(i32, cumul[s]) - @as(i32, n);
        }
        return t;
    }

    fn state(t: *const FseEncoder, value: u32, sym: u8) u32 {
        return t.states[@intCast(@as(i32, @intCast(value)) + t.delta_state[sym])];
    }

    /// The state that encodes the first symbol, which costs no bits.
    fn start(t: *const FseEncoder, sym: u8) u32 {
        const bits: u5 = @intCast((t.delta_bits[sym] + (1 << 15)) >> 16);
        return t.state(((@as(u32, bits) << 16) - t.delta_bits[sym]) >> bits, sym);
    }

    fn encode(t: *const FseEncoder, w: *BitWriter, current: *u32, sym: u8) !void {
        const bits: u5 = @intCast((current.* + t.delta_bits[sym]) >> 16);
        try w.add(current.*, bits);
        current.* = t.state(current.* >> bits, sym);
    }
};

const ll_encoder: FseEncoder = .init(&zstd.literals_length_default_distribution, zstd.default_accuracy_log.literal);
const of_encoder: FseEncoder = .init(&zstd.offset_codes_default_distribution, zstd.default_accuracy_log.offset);
const ml_encoder: FseEncoder = .init(&zstd.match_lengths_default_distribution, zstd.default_accuracy_log.match);

/// A literal or match length split into its code and extra bits.
const Length = struct {
    code: u8,
    extra: u32,
    bits: u5,

    fn of(table: anytype, value: usize) Length {
        var code: usize = table.len - 1;
        while (table[code][0] > value) code -= 1;
        return .{ .code = @intCast(code), .extra = @intCast(value - table[code][0]), .bits = table[code][1] };
    }
};

const Sequence = struct {
    ll: Length,
    ml: Length,
    /// Offset code, which is also its number of extra bits.
    of: u5,
    offset_value: u32,
};

/// Append the body of a compressed block holding `chunk`.
fn zstdBlock(alloc: Allocator, out: *Out, chunk: []const u8) !void {
    var literals: Out = .empty;
    defer literals.deinit(alloc);
    var sequences: std.ArrayList(Sequence) = .empty;
    defer sequences.deinit(alloc);
    var m: Matcher = .{ .src = chunk };
    while (m.next()) |match| {
        try literals.appendSlice(alloc, match.literals);
        // Values 1 to 3 mean "repeat an offset", which we never do.
        const value: u32 = @intCast(match.offset + 3);
        try sequences.append(alloc, .{
            .ll = .of(&zstd.literals_length_code_table, match.literals.len),
            .ml = .of(&zstd.match_length_code_table, match.len),
            .of = std.math.log2_int(u32, value),
            .offset_value = value,
        });
    }
    try literals.appendSlice(alloc, m.rest());

    // Raw literals section: a 3-byte header holding a 20-bit size.
    try appendInt(alloc, out, u24, @intCast((literals.items.len << 4) | 0b1100), .little);
    try out.appendSlice(alloc, literals.items);

    const count = sequences.items.len;
    if (count < 128) {
        try out.append(alloc, @intCast(count));
    } else if (count < 0x7f00) {
        try appendInt(alloc, out, u16, @intCast(count | 0x8000), .big);
    } else {
        try out.append(alloc, 255);
        try appendInt(alloc, out, u16, @intCast(count - 0x7f00), .little);
    }
    if (count == 0) return;
    try out.append(alloc, 0); // all three tables predefined

    // The stream is read backwards, so write the last sequence first.
    var w: BitWriter = .{ .alloc = alloc, .out = out };
    var i = count - 1;
    var s = sequences.items[i];
    var ll_state = ll_encoder.start(s.ll.code);
    var of_state = of_encoder.start(s.of);
    var ml_state = ml_encoder.start(s.ml.code);
    while (true) {
        try w.add(s.ll.extra, s.ll.bits);
        try w.add(s.ml.extra, s.ml.bits);
        try w.add(s.offset_value, s.of);
        if (i == 0) break;
        i -= 1;
        s = sequences.items[i];
        try of_encoder.encode(&w, &of_state, s.of);
        try ml_encoder.encode(&w, &ml_state, s.ml.code);
        try ll_encoder.encode(&w, &ll_state, s.ll.code);
    }
    try w.add(ml_state, ml_encoder.log);
    try w.add(of_state, of_encoder.log);
    try w.add(ll_state, ll_encoder.log);
    try w.add(1, 1);
    try w.flush();
}

fn zstdFrame(alloc: Allocator, out: *Out, input: []const u8) !void {
    try appendInt(alloc, out, u32, zstd_format.frame_magic, .little);
    try out.append(alloc, 0xa0); // single segment, 4-byte content size
    try appendInt(alloc, out, u32, @intCast(input.len), .little);
    var at: usize = 0;
    while (true) {
        const chunk = input[at..@min(input.len, at + (128 << 10))];
        at += chunk.len;
        const last: u24 = @intFromBool(at == input.len);
        const header_at = out.items.len;
        try appendInt(alloc, out, u24, 0, .little);
        try zstdBlock(alloc, out, chunk);
        var size = out.items.len - header_at - 3;
        var block_type: u24 = 2;
        if (size >= chunk.len) {
            out.shrinkRetainingCapacity(header_at + 3);
            try out.appendSlice(alloc, chunk);
            size = chunk.len;
            block_type = 0;
        }
        std.mem.writeInt(u24, out.items[header_at..][0..3], @intCast((size << 3) | (block_type << 1) | last), .little);
        if (last == 1) break;
    }
}

fn fill(out: []u8, pattern: []const u8) void {
    for (out, 0..) |*b, i| b.* = pattern[i % pattern.len];
}

fn expectRoundTrips(input: []const u8) !void {
    const a = std.testing.allocator;
    for (std.enums.values(Codec)) |codec| {
        const compressed = try compress(a, codec, input);
        defer a.free(compressed);
        const result = try decompress.decompress(a, @backingInt(codec), compressed);
        defer a.free(result);
        try std.testing.expectEqualSlices(u8, input, result);
    }
}

test "every codec round-trips" {
    const a = std.testing.allocator;
    try expectRoundTrips("");
    try expectRoundTrips("a");
    try expectRoundTrips("hello hello hello hello");

    // Past every block size, with runs, text and incompressible stretches.
    const data = try a.alloc(u8, 300_000);
    defer a.free(data);
    var prng = std.Random.DefaultPrng.init(218);
    const random = prng.random();
    random.bytes(data);
    try expectRoundTrips(data);
    @memset(data, 'a');
    try expectRoundTrips(data);
    for (data, 0..) |*b, i| b.* = "kafka record "[i % 13] +% @as(u8, @intCast(i / 4099));
    try expectRoundTrips(data);
    var at: usize = 0;
    while (at < data.len - 200) {
        const n = random.intRangeAtMost(usize, 1, 200);
        if (at > 0 and random.boolean()) {
            const offset = random.intRangeAtMost(usize, 1, @min(at, 40_000));
            for (at..at + n) |i| data[i] = data[i - offset];
        } else random.bytes(data[at..][0..n]);
        at += n;
    }
    for ([_]usize{ 12, 13, 65535, 65536, 65537, 131072, 131073, data.len }) |n|
        try expectRoundTrips(data[0..n]);
}

test "compressed output is smaller and incompressible input barely grows" {
    const a = std.testing.allocator;
    var text: [9000]u8 = undefined;
    fill(&text, "the quick brown fox jumps over the lazy dog. ");
    var noise: [100_000]u8 = undefined;
    var prng = std.Random.DefaultPrng.init(1);
    prng.random().bytes(&noise);
    for ([_]Codec{ .gzip, .snappy, .lz4, .zstd }) |codec| {
        const small = try compress(a, codec, &text);
        defer a.free(small);
        try std.testing.expect(small.len < text.len / 10);
        const same = try compress(a, codec, &noise);
        defer a.free(same);
        try std.testing.expect(same.len < noise.len + 64);
    }
}

test "zstd output is accepted by the standard library decoder" {
    const a = std.testing.allocator;
    var text: [3004]u8 = undefined;
    fill(&text, "offset=1 key=user value=login; ");
    const compressed = try compress(a, .zstd, &text);
    defer a.free(compressed);
    var reader: std.Io.Reader = .fixed(compressed);
    var out: std.Io.Writer.Allocating = .init(a);
    defer out.deinit();
    var d = zstd.Decompress.init(&reader, &.{}, .{});
    _ = try d.reader.streamRemaining(&out.writer);
    try std.testing.expectEqualStrings(&text, out.written());
}
