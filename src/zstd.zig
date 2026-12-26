//! A small Zstandard decoder (RFC 8878). std.compress.zstd.Decompress costs
//! ~50 KB of machine code, which the 1 MB binary limit has no room for.
//! The whole output stays in memory, so it serves as the match window.
const std = @import("std");
const zstd = std.compress.zstd;

pub const Error = error{ InvalidZstd, DecompressedTooLarge, OutOfMemory };

pub const frame_magic: u32 = 0xfd2fb528;
const max_block = 128 << 10;
const max_huff_bits = 11;

const Out = std.ArrayList(u8);

fn take(src: []const u8, pos: *usize, n: usize) Error![]const u8 {
    if (src.len - pos.* < n) return error.InvalidZstd;
    defer pos.* += n;
    return src[pos.*..][0..n];
}

fn takeInt(src: []const u8, pos: *usize, n: usize) Error!u64 {
    var v: u64 = 0;
    for (try take(src, pos, n), 0..) |b, i| v |= @as(u64, b) << @intCast(8 * i);
    return v;
}

/// The little-endian bits of `data` from bit `at`, zero-filled past the end.
fn bitsFrom(data: []const u8, at: usize) u64 {
    var word: [8]u8 = @splat(0);
    const byte = @min(at >> 3, data.len);
    const n = @min(8, data.len - byte);
    @memcpy(word[0..n], data[byte..][0..n]);
    return std.mem.readInt(u64, &word, .little) >> @intCast(at & 7);
}

/// FSE and Huffman bitstreams are read from their end back to their start.
const ReverseBits = struct {
    data: []const u8,
    /// Unread bits; negative once a read ran past the start.
    pos: isize,

    fn init(data: []const u8) Error!ReverseBits {
        if (data.len == 0 or data[data.len - 1] == 0) return error.InvalidZstd;
        const top: usize = std.math.log2_int(u8, data[data.len - 1]);
        return .{ .data = data, .pos = @intCast((data.len - 1) * 8 + top) };
    }

    /// The next `n` (at most 32) bits, zero-filled past the start.
    fn peek(b: *const ReverseBits, n: u6) u32 {
        const lo = b.pos - n;
        var v = bitsFrom(b.data, @intCast(@max(lo, 0)));
        if (lo < 0) v = if (lo > -64) v << @intCast(-lo) else 0;
        return @intCast(v & ((@as(u64, 1) << n) - 1));
    }

    fn read(b: *ReverseBits, n: u6) u32 {
        const v = b.peek(n);
        b.pos -= n;
        return v;
    }
};

const Cell = struct { base: u16, sym: u8, bits: u4 };

const Fse = struct {
    log: u4,
    cells: [512]Cell,

    fn build(t: *Fse, probs: []const i16, log: u4) void {
        const size = @as(usize, 1) << log;
        const mask = size - 1;
        var next: [256]u16 = undefined;
        var high = size;
        for (probs, 0..) |p, s| {
            if (p == -1) {
                high -= 1;
                t.cells[high].sym = @intCast(s);
                next[s] = 1;
            } else next[s] = @intCast(p);
        }
        const step = (size >> 1) + (size >> 3) + 3;
        var at: usize = 0;
        for (probs, 0..) |p, s| {
            var i: i16 = 0;
            while (i < p) : (i += 1) {
                t.cells[at].sym = @intCast(s);
                at = (at + step) & mask;
                while (at >= high) at = (at + step) & mask;
            }
        }
        for (t.cells[0..size]) |*c| {
            const x = next[c.sym];
            next[c.sym] += 1;
            c.bits = log - std.math.log2_int(u16, x);
            c.base = @intCast((@as(usize, x) << c.bits) - size);
        }
        t.log = log;
    }

    fn single(t: *Fse, sym: u8) void {
        t.log = 0;
        t.cells[0] = .{ .base = 0, .sym = sym, .bits = 0 };
    }

    /// Read a table description at the start of `src` and build the table.
    /// Returns the number of bytes it took.
    fn read(t: *Fse, src: []const u8, max_log: u4, max_sym: usize) Error!usize {
        const log = (bitsFrom(src, 0) & 15) + 5;
        if (log > max_log) return error.InvalidZstd;
        var probs: [64]i16 = undefined;
        var at: usize = 4;
        var n: usize = 0;
        var remaining = @as(i32, 1) << @intCast(log);
        while (remaining > 0 and n <= max_sym) {
            const max: u32 = @intCast(remaining + 1);
            var bits: u6 = std.math.log2_int(u32, max) + 1;
            var v: u32 = @intCast(bitsFrom(src, at) & ((@as(u64, 1) << bits) - 1));
            const low = (@as(u32, 1) << @intCast(bits - 1)) - 1;
            const threshold = (@as(u32, 1) << @intCast(bits)) - 1 - max;
            if ((v & low) < threshold) {
                bits -= 1;
                v &= low;
            } else if (v > low) v -= threshold;
            at += bits;
            const p = @as(i32, @intCast(v)) - 1;
            remaining -= @intCast(@abs(p));
            probs[n] = @intCast(p);
            n += 1;
            if (p != 0) continue;
            while (true) {
                const repeat: usize = @intCast(bitsFrom(src, at) & 3);
                at += 2;
                if (n + repeat > max_sym + 1) return error.InvalidZstd;
                @memset(probs[n..][0..repeat], 0);
                n += repeat;
                if (repeat != 3) break;
            }
        }
        const used = (at + 7) / 8;
        if (remaining != 0 or used > src.len) return error.InvalidZstd;
        t.build(probs[0..n], @intCast(log));
        return used;
    }
};

const HuffCell = struct { sym: u8, bits: u4 };

/// One of the three sequence code tables, kept for "repeat" mode.
const SeqTable = struct {
    fse: Fse,
    set: bool,

    fn load(
        t: *SeqTable,
        mode: u2,
        src: []const u8,
        pos: *usize,
        default: []const i16,
        default_log: u4,
        max_log: u4,
        max_sym: usize,
    ) Error!void {
        switch (mode) {
            0 => t.fse.build(default, default_log),
            1 => {
                const sym = (try take(src, pos, 1))[0];
                if (sym > max_sym) return error.InvalidZstd;
                t.fse.single(sym);
            },
            2 => pos.* += try t.fse.read(src[pos.*..], max_log, max_sym),
            3 => if (!t.set) return error.InvalidZstd,
        }
        t.set = true;
    }
};

const Decoder = struct {
    huff: [1 << max_huff_bits]HuffCell,
    /// Zero until a block defines a Huffman tree.
    huff_bits: u4,
    weights: Fse,
    ll: SeqTable,
    of: SeqTable,
    ml: SeqTable,
    rep: [3]usize,
    literals: [max_block]u8,

    fn readTree(d: *Decoder, src: []const u8, pos: *usize) Error!void {
        var weights: [256]u8 = undefined;
        var n: usize = 0;
        const head = (try take(src, pos, 1))[0];
        if (head >= 128) {
            n = head - 127;
            const packed_weights = try take(src, pos, (n + 1) / 2);
            for (weights[0..n], 0..) |*w, i| w.* = if (i & 1 == 0) packed_weights[i / 2] >> 4 else packed_weights[i / 2] & 15;
        } else {
            const body = try take(src, pos, head);
            const used = try d.weights.read(body, 6, max_huff_bits);
            var bits = try ReverseBits.init(body[used..]);
            var states = [2]u32{ bits.read(d.weights.log), bits.read(d.weights.log) };
            var i: u1 = 0;
            // Two interleaved states, until one of them runs out of bits.
            while (true) : (i ^= 1) {
                if (n >= 254) return error.InvalidZstd;
                const c = d.weights.cells[states[i]];
                weights[n] = c.sym;
                n += 1;
                states[i] = c.base + bits.read(c.bits);
                if (bits.pos < 0) break;
            }
            weights[n] = d.weights.cells[states[i ^ 1]].sym;
            n += 1;
        }
        var total: u32 = 0;
        for (weights[0..n]) |w| {
            if (w > max_huff_bits) return error.InvalidZstd;
            if (w != 0) total += @as(u32, 1) << @intCast(w - 1);
        }
        if (total == 0) return error.InvalidZstd;
        const max_bits = std.math.log2_int(u32, total) + 1;
        if (max_bits > max_huff_bits) return error.InvalidZstd;
        // The last weight is not stored: it completes the next power of two.
        const left = (@as(u32, 1) << max_bits) - total;
        if (!std.math.isPowerOfTwo(left)) return error.InvalidZstd;
        weights[n] = @as(u8, std.math.log2_int(u32, left)) + 1;
        n += 1;
        var at: usize = 0;
        for (1..@as(usize, max_bits) + 1) |w| {
            for (weights[0..n], 0..) |sw, sym| {
                if (sw != w) continue;
                const span = @as(usize, 1) << @intCast(w - 1);
                @memset(d.huff[at..][0..span], .{ .sym = @intCast(sym), .bits = @intCast(max_bits + 1 - w) });
                at += span;
            }
        }
        d.huff_bits = @intCast(max_bits);
    }

    fn huffStream(d: *const Decoder, src: []const u8, out: []u8) Error!void {
        var bits = try ReverseBits.init(src);
        for (out) |*b| {
            const c = d.huff[bits.peek(d.huff_bits)];
            b.* = c.sym;
            bits.pos -= c.bits;
        }
        if (bits.pos != 0) return error.InvalidZstd;
    }

    fn readLiterals(d: *Decoder, src: []const u8, pos: *usize) Error![]const u8 {
        if (pos.* >= src.len) return error.InvalidZstd;
        const kind = src[pos.*] & 3;
        const format = (src[pos.*] >> 2) & 3;
        if (kind < 2) { // raw or RLE
            const header: usize = switch (format) {
                0, 2 => 1,
                1 => 2,
                3 => 3,
                else => unreachable,
            };
            const size: usize = @intCast(try takeInt(src, pos, header) >> if (header == 1) 3 else 4);
            if (size > max_block) return error.InvalidZstd;
            if (kind == 0) return take(src, pos, size);
            @memset(d.literals[0..size], (try take(src, pos, 1))[0]);
            return d.literals[0..size];
        }
        const header: usize = @max(3, @as(usize, format) + 2);
        const width: u6 = @intCast(header * 4 - 2);
        const h = try takeInt(src, pos, header);
        const mask = (@as(u64, 1) << width) - 1;
        const size: usize = @intCast((h >> 4) & mask);
        if (size > max_block) return error.InvalidZstd;
        const body = try take(src, pos, @intCast((h >> (4 + width)) & mask));
        var at: usize = 0;
        if (kind == 2) try d.readTree(body, &at) else if (d.huff_bits == 0) return error.InvalidZstd;
        const out = d.literals[0..size];
        if (format == 0) {
            try d.huffStream(body[at..], out);
            return out;
        }
        var lens: [3]usize = undefined;
        for (&lens) |*len| len.* = @intCast(try takeInt(body, &at, 2));
        const quarter = (size + 3) / 4;
        if (3 * quarter > size) return error.InvalidZstd;
        for (lens, 0..) |len, i| try d.huffStream(try take(body, &at, len), out[i * quarter ..][0..quarter]);
        try d.huffStream(body[at..], out[3 * quarter ..]);
        return out;
    }

    fn block(d: *Decoder, alloc: std.mem.Allocator, src: []const u8, out: *Out, frame_start: usize, limit: usize) Error!void {
        var pos: usize = 0;
        const literals = try d.readLiterals(src, &pos);
        var lit: usize = 0;
        const block_start = out.items.len;
        const b0: usize = @intCast(try takeInt(src, &pos, 1));
        const count: usize = if (b0 < 128)
            b0
        else if (b0 < 255)
            ((b0 - 128) << 8) + @as(usize, @intCast(try takeInt(src, &pos, 1)))
        else
            0x7f00 + @as(usize, @intCast(try takeInt(src, &pos, 2)));
        if (count != 0) {
            const modes: u8 = (try take(src, &pos, 1))[0];
            if (modes & 3 != 0) return error.InvalidZstd;
            const log = zstd.default_accuracy_log;
            try d.ll.load(@intCast(modes >> 6), src, &pos, &zstd.literals_length_default_distribution, log.literal, 9, 35);
            try d.of.load(@intCast((modes >> 4) & 3), src, &pos, &zstd.offset_codes_default_distribution, log.offset, 8, 31);
            try d.ml.load(@intCast((modes >> 2) & 3), src, &pos, &zstd.match_lengths_default_distribution, log.match, 9, 52);
            var bits = try ReverseBits.init(src[pos..]);
            var ll_state = bits.read(d.ll.fse.log);
            var of_state = bits.read(d.of.fse.log);
            var ml_state = bits.read(d.ml.fse.log);
            for (0..count) |i| {
                const ll = d.ll.fse.cells[ll_state];
                const of = d.of.fse.cells[of_state];
                const ml = d.ml.fse.cells[ml_state];
                const offset_value = (@as(u64, 1) << @intCast(of.sym)) + bits.read(@intCast(of.sym));
                const ml_code = zstd.match_length_code_table[ml.sym];
                const match_len: usize = ml_code[0] + bits.read(ml_code[1]);
                const ll_code = zstd.literals_length_code_table[ll.sym];
                const lit_len: usize = ll_code[0] + bits.read(ll_code[1]);
                if (i + 1 < count) {
                    ll_state = ll.base + bits.read(ll.bits);
                    ml_state = ml.base + bits.read(ml.bits);
                    of_state = of.base + bits.read(of.bits);
                }
                if (bits.pos < 0) return error.InvalidZstd;

                var offset: usize = undefined;
                if (offset_value > 3) {
                    offset = @intCast(offset_value - 3);
                    d.rep[2] = d.rep[1];
                    d.rep[1] = d.rep[0];
                    d.rep[0] = offset;
                } else {
                    // A repeat offset; with no literals the choice shifts by one.
                    const which: usize = @intCast(offset_value - 1 + @intFromBool(lit_len == 0));
                    offset = if (which == 3) d.rep[0] -% 1 else d.rep[which];
                    if (which > 1) d.rep[2] = d.rep[1];
                    if (which > 0) {
                        d.rep[1] = d.rep[0];
                        d.rep[0] = offset;
                    }
                }

                if (literals.len - lit < lit_len) return error.InvalidZstd;
                try reserve(alloc, out, lit_len + match_len, block_start, limit);
                out.appendSliceAssumeCapacity(literals[lit..][0..lit_len]);
                lit += lit_len;
                if (offset == 0 or offset > out.items.len - frame_start) return error.InvalidZstd;
                for (0..match_len) |_| out.appendAssumeCapacity(out.items[out.items.len - offset]);
            }
            if (bits.pos != 0) return error.InvalidZstd;
        } else if (pos != src.len) return error.InvalidZstd;
        try reserve(alloc, out, literals.len - lit, block_start, limit);
        out.appendSliceAssumeCapacity(literals[lit..]);
    }

    fn frame(d: *Decoder, alloc: std.mem.Allocator, src: []const u8, pos: *usize, out: *Out, limit: usize) Error!void {
        const descriptor: u8 = (try take(src, pos, 1))[0];
        if (descriptor & 8 != 0) return error.InvalidZstd;
        const single_segment = descriptor & 0x20 != 0;
        if (!single_segment) _ = try take(src, pos, 1); // window size
        const dictionary_len = [_]usize{ 0, 1, 2, 4 };
        if (try takeInt(src, pos, dictionary_len[descriptor & 3]) != 0) return error.InvalidZstd;
        const size_len: usize = switch (descriptor >> 6) {
            0 => @intFromBool(single_segment),
            1 => 2,
            2 => 4,
            else => 8,
        };
        var content_size = try takeInt(src, pos, size_len);
        if (size_len == 2) content_size += 256;
        if (content_size > limit - out.items.len) return error.DecompressedTooLarge;

        d.huff_bits = 0;
        d.ll.set = false;
        d.of.set = false;
        d.ml.set = false;
        d.rep = .{ 1, 4, 8 };
        const start = out.items.len;
        while (true) {
            const header: usize = @intCast(try takeInt(src, pos, 3));
            const size = header >> 3;
            if (size > max_block) return error.InvalidZstd;
            switch ((header >> 1) & 3) {
                0 => {
                    const raw = try take(src, pos, size);
                    try reserve(alloc, out, size, out.items.len, limit);
                    out.appendSliceAssumeCapacity(raw);
                },
                1 => {
                    const byte = (try take(src, pos, 1))[0];
                    try reserve(alloc, out, size, out.items.len, limit);
                    out.appendNTimesAssumeCapacity(byte, size);
                },
                2 => try d.block(alloc, try take(src, pos, size), out, start, limit),
                else => return error.InvalidZstd,
            }
            if (header & 1 != 0) break;
        }
        const content = out.items[start..];
        if (size_len != 0 and content.len != content_size) return error.InvalidZstd;
        if (descriptor & 4 != 0) {
            const stored = try takeInt(src, pos, 4);
            if (stored != std.hash.XxHash64.hash(0, content) & 0xffffffff) return error.InvalidZstd;
        }
    }
};

/// Make room for `extra` bytes of a block that began at `block_start`.
fn reserve(alloc: std.mem.Allocator, out: *Out, extra: usize, block_start: usize, limit: usize) Error!void {
    if (out.items.len - block_start + extra > max_block) return error.InvalidZstd;
    if (out.items.len + extra > limit) return error.DecompressedTooLarge;
    try out.ensureUnusedCapacity(alloc, extra);
}

/// Decompress every frame in `input`, producing at most `limit` bytes.
pub fn decompress(alloc: std.mem.Allocator, input: []const u8, limit: usize) Error![]u8 {
    // Not from `alloc`: an arena would keep the scratch for every batch.
    const d = try std.heap.page_allocator.create(Decoder);
    defer std.heap.page_allocator.destroy(d);
    var out: Out = .empty;
    errdefer out.deinit(alloc);
    var pos: usize = 0;
    while (true) {
        const magic = try takeInt(input, &pos, 4);
        if (magic & 0xfffffff0 == 0x184d2a50) { // skippable frame
            _ = try take(input, &pos, @intCast(try takeInt(input, &pos, 4)));
        } else if (magic == frame_magic) {
            try d.frame(alloc, input, &pos, &out, limit);
        } else return error.InvalidZstd;
        if (pos == input.len) break;
    }
    return out.toOwnedSlice(alloc);
}
