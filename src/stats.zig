const std = @import("std");
const term = @import("term.zig");
pub fn fmtCount(value: u64, buf: []u8) []const u8 {
    if (value < 1000) return std.fmt.bufPrint(buf, "{d}", .{value}) catch buf[0..0];
    if (value < 1_000_000) return std.fmt.bufPrint(buf, "{d:.1}k", .{@as(f64, @floatFromInt(value)) / 1000.0}) catch buf[0..0];
    if (value < 1_000_000_000) return std.fmt.bufPrint(buf, "{d:.1}M", .{@as(f64, @floatFromInt(value)) / 1_000_000.0}) catch buf[0..0];
    return std.fmt.bufPrint(buf, "{d:.1}G", .{@as(f64, @floatFromInt(value)) / 1_000_000_000.0}) catch buf[0..0];
}

pub fn fmtBytes(value: u64, buf: []u8) []const u8 {
    if (value < 1024) return std.fmt.bufPrint(buf, "{d} B", .{value}) catch buf[0..0];
    if (value < 1024 * 1024) return std.fmt.bufPrint(buf, "{d:.1} KiB", .{@as(f64, @floatFromInt(value)) / 1024.0}) catch buf[0..0];
    if (value < 1024 * 1024 * 1024) return std.fmt.bufPrint(buf, "{d:.1} MiB", .{@as(f64, @floatFromInt(value)) / (1024.0 * 1024.0)}) catch buf[0..0];
    return std.fmt.bufPrint(buf, "{d:.1} GiB", .{@as(f64, @floatFromInt(value)) / (1024.0 * 1024.0 * 1024.0)}) catch buf[0..0];
}

pub const ConsumeLimits = struct {
    max_records: ?u64,
    idle_ms: ?u64,
    follow: bool,
    default_idle: bool,

    fn modeText(limits: ConsumeLimits, buf: []u8, verbose: bool) []const u8 {
        if (limits.idle_ms) |ms| {
            if (!verbose) return std.fmt.bufPrint(buf, "idle {d} ms", .{ms}) catch unreachable;
            return std.fmt.bufPrint(buf, "idle timeout: {d} ms{s}", .{
                ms, if (limits.default_idle) " (default for non-terminal stdout)" else "",
            }) catch unreachable;
        }
        if (limits.follow) return if (verbose) "--follow (no idle timeout)" else "--follow";
        if (limits.max_records != null) return "no idle timeout";
        return "Ctrl-C to stop";
    }

    pub fn writeVerbose(limits: ConsumeLimits, w: *std.Io.Writer) std.Io.Writer.Error!void {
        if (limits.max_records) |max| {
            try w.print("; stop after {d} record{s}", .{ max, if (max == 1) "" else "s" });
        }
        var mode_buf: [80]u8 = undefined;
        try w.print("; {s}", .{limits.modeText(&mode_buf, true)});
    }
};

/// Live progress on stderr plus a final summary. `live` turns on the
/// self-updating status line; `clear_before_output` additionally erases it
/// before each record is written so it never interleaves with data when
/// stdout is the same terminal.
pub const Stats = struct {
    io: std.Io,
    topic: []const u8,
    /// Short description of what is being waited for, e.g. "from latest".
    waiting_hint: []const u8 = "",
    consume_limits: ?ConsumeLimits = null,
    started: std.Io.Timestamp,
    last_render: std.Io.Timestamp,
    win_start: std.Io.Timestamp,
    win_records: u64 = 0,
    win_bytes: u64 = 0,
    records: u64 = 0,
    bytes: u64 = 0,
    offsets: std.ArrayListUnmanaged(PartOffset) = .empty,
    live: bool,
    /// Aligned end-of-run block instead of the one-line summary (TTY only).
    pretty: bool = false,
    clear_before_output: bool = false,
    shown: bool = false,
    last_rate: f64 = 0,
    last_byte_rate: f64 = 0,

    pub const PartOffset = struct { pidx: i32, offset: i64 };

    pub fn init(io: std.Io, topic: []const u8, live: bool) Stats {
        const now = std.Io.Timestamp.now(io, .awake);
        return .{ .io = io, .topic = topic, .started = now, .last_render = now, .win_start = now, .live = live };
    }

    pub fn deinit(s: *Stats) void {
        s.offsets.deinit(std.heap.page_allocator);
    }

    pub fn add(s: *Stats, n_records: u64, n_bytes: u64) void {
        s.records += n_records;
        s.bytes += n_bytes;
        s.win_records += n_records;
        s.win_bytes += n_bytes;
    }

    /// Record the highest offset seen for `pidx`.
    pub fn noteOffset(s: *Stats, pidx: i32, off: i64) void {
        var i: usize = 0;
        while (i < s.offsets.items.len and s.offsets.items[i].pidx < pidx) i += 1;
        if (i < s.offsets.items.len and s.offsets.items[i].pidx == pidx) {
            if (off > s.offsets.items[i].offset) s.offsets.items[i].offset = off;
            return;
        }
        s.offsets.insert(std.heap.page_allocator, i, .{ .pidx = pidx, .offset = off }) catch {};
    }

    pub fn elapsedSecs(s: *const Stats) f64 {
        const now = std.Io.Timestamp.now(s.io, .awake);
        return @as(f64, @floatFromInt(s.started.durationTo(now).toNanoseconds())) / 1_000_000_000.0;
    }

    fn rates(s: *Stats, now: std.Io.Timestamp) struct { records: f64, bytes: f64 } {
        const elapsed = s.win_start.durationTo(now).toNanoseconds();
        if (elapsed >= 1_000_000_000) {
            s.last_rate = @as(f64, @floatFromInt(s.win_records)) / (@as(f64, @floatFromInt(elapsed)) / 1_000_000_000.0);
            s.last_byte_rate = @as(f64, @floatFromInt(s.win_bytes)) / (@as(f64, @floatFromInt(elapsed)) / 1_000_000_000.0);
            s.win_records = 0;
            s.win_bytes = 0;
            s.win_start = now;
        } else if (elapsed >= 100_000_000) {
            s.last_rate = @as(f64, @floatFromInt(s.win_records)) / (@as(f64, @floatFromInt(elapsed)) / 1_000_000_000.0);
            s.last_byte_rate = @as(f64, @floatFromInt(s.win_bytes)) / (@as(f64, @floatFromInt(elapsed)) / 1_000_000_000.0);
        }
        return .{ .records = s.last_rate, .bytes = s.last_byte_rate };
    }

    /// Erase the live status line (no-op if none is showing) so the caller can
    /// print its own summary lines before `finish`.
    pub fn clearLine(s: *Stats) void {
        if (!s.shown) return;
        std.debug.print("\r\x1b[K", .{});
        s.shown = false;
    }

    /// Call before writing a record to stdout so the status line does not
    /// end up glued to the data on a shared terminal.
    pub fn beforeOutput(s: *Stats) void {
        if (s.live and s.clear_before_output) s.clearLine();
    }

    fn maxOffset(s: *const Stats) ?i64 {
        var best: ?i64 = null;
        for (s.offsets.items) |po| if (best == null or po.offset > best.?) {
            best = po.offset;
        };
        return best;
    }

    pub fn maybeRender(s: *Stats) void {
        s.render(false);
    }

    pub fn renderWaiting(s: *Stats, hint: []const u8) void {
        const changed = !std.mem.eql(u8, s.waiting_hint, hint);
        s.waiting_hint = hint;
        s.render(changed);
    }

    fn render(s: *Stats, force: bool) void {
        if (!s.live) return;
        const now = std.Io.Timestamp.now(s.io, .awake);
        if (!force and s.shown and s.last_render.durationTo(now).toNanoseconds() < 250_000_000) return;
        s.last_render = now;
        var line: [384]u8 = undefined;
        const cols = if (s.consume_limits != null) term.columns(.stderr()) else 0;
        const text = s.progressLine(&line, now, cols) catch return;
        std.debug.print("{s}", .{text});
        s.shown = true;
    }

    fn progressLine(s: *Stats, line: []u8, now: std.Io.Timestamp, cols: usize) error{NoSpaceLeft}![]const u8 {
        const rate = s.rates(now);
        var b1: [32]u8 = undefined;
        var b2: [32]u8 = undefined;
        var b3: [32]u8 = undefined;
        var offset_buf: [48]u8 = undefined;
        const count = fmtCount(s.records, &b1);
        const msg_rate = fmtCount(@intFromFloat(@max(0, rate.records)), &b2);
        const byte_rate = fmtBytes(@intFromFloat(@max(0, rate.bytes)), &b3);
        const elapsed = s.started.durationTo(now).toNanoseconds();
        const secs = @as(f64, @floatFromInt(elapsed)) / 1_000_000_000.0;
        const offset = if (s.maxOffset()) |off| std.fmt.bufPrint(&offset_buf, "  offset {d}", .{off}) catch "" else "";
        const c = term.color.enabled;
        const cyan = if (c) term.cyan else "";
        const bold = if (c) term.bold else "";
        const dim = if (c) term.dim else "";
        const reset = if (c) term.reset else "";
        if (s.consume_limits) |limits| {
            var activity_buf: [64]u8 = undefined;
            const activity = if (s.records == 0)
                if (limits.max_records) |max|
                    try std.fmt.bufPrint(&activity_buf, "waiting for {d} record{s}", .{ max, if (max == 1) "" else "s" })
                else
                    "waiting for records"
            else if (limits.max_records) |max|
                try std.fmt.bufPrint(&activity_buf, "{d} of {d} msgs", .{ s.records, max })
            else
                try std.fmt.bufPrint(&activity_buf, "{s} msgs", .{count});
            var mode_buf: [80]u8 = undefined;
            const mode = limits.modeText(&mode_buf, false);
            var detail_buf: [128]u8 = undefined;
            const details = if (s.records == 0)
                try std.fmt.bufPrint(&detail_buf, "{s}  {d:.1}s", .{ spinner(elapsed), secs })
            else
                try std.fmt.bufPrint(&detail_buf, "  {s} msg/s  {s}/s{s}  {d:.1}s", .{ msg_rate, byte_rate, offset, secs });
            const width = cols -| 1;
            var compact_buf: [41]u8 = undefined;
            const shown_activity = fit: {
                if (activity.len <= width) break :fit activity;
                if (limits.max_records) |max| {
                    const compact = try std.fmt.bufPrint(&compact_buf, "{d}/{d}", .{ s.records, max });
                    if (compact.len <= width) break :fit compact;
                }
                const fallback = if (s.records == 0) "waiting" else "reading";
                break :fit if (fallback.len <= width) fallback else "";
            };
            var space = width - shown_activity.len;
            const shown_mode = if (mode.len + 2 <= space) mode else "";
            if (shown_mode.len != 0) space -= shown_mode.len + 2;
            const shown_topic = s.topic[0..@min(s.topic.len, space -| 2)];
            if (shown_topic.len != 0) space -= shown_topic.len + 2;
            const hint = if (s.records == 0 and s.waiting_hint.len <= space) s.waiting_hint else "";
            space -= hint.len;
            return std.fmt.bufPrint(line, "\r\x1b[K{s}{s}{s}{s}{s}{s}{s}{s}{s}", .{
                cyan,                                      shown_topic, reset,                                 if (shown_topic.len != 0) "  " else "",
                shown_activity,                            hint,        if (shown_mode.len != 0) "  " else "", shown_mode,
                if (details.len <= space) details else "",
            });
        }
        if (s.records == 0) {
            return std.fmt.bufPrint(line, "\r\x1b[K{s}{s}{s}  {s}waiting for records{s}{s}{s}  {d:.1}s  {s}Ctrl-C to stop{s}", .{
                cyan, s.topic, reset, dim, s.waiting_hint, spinner(elapsed), reset, secs, dim, reset,
            });
        }
        return std.fmt.bufPrint(line, "\r\x1b[K{s}{s}{s}  {s}{s:>6}{s} msgs  {s}{s:>6}{s} msg/s  {s}{s:>10}{s}/s{s}  {d:.1}s", .{
            cyan, s.topic, reset, bold, count, reset, bold, msg_rate, reset, bold, byte_rate, reset, offset, secs,
        });
    }

    fn spinner(elapsed_ns: i128) []const u8 {
        const frames = [_][]const u8{ "   ", ".  ", ".. ", "..." };
        const idx: usize = @intCast(@divTrunc(elapsed_ns, 400_000_000) & 3);
        return frames[idx];
    }

    /// Erase the live line and print the final throughput summary:
    /// `<bytes> in <secs>s (<msg/s>, <bytes/s>), last offset(s) ...`.
    pub fn finish(s: *Stats) void {
        const now = std.Io.Timestamp.now(s.io, .awake);
        s.clearLine();
        const elapsed = s.started.durationTo(now).toNanoseconds();
        const secs = @as(f64, @floatFromInt(elapsed)) / 1_000_000_000.0;
        const rate = if (secs > 0) @as(f64, @floatFromInt(s.records)) / secs else 0;
        const byte_rate = if (secs > 0) @as(f64, @floatFromInt(s.bytes)) / secs else 0;
        var bytes_buf: [32]u8 = undefined;
        var rate_buf: [32]u8 = undefined;
        var brate_buf: [32]u8 = undefined;
        const total = fmtBytes(s.bytes, &bytes_buf);
        const msg_rate = fmtCount(@intFromFloat(@max(0, rate)), &rate_buf);
        const bytes_rate = fmtBytes(@intFromFloat(@max(0, byte_rate)), &brate_buf);
        var line: [1024]u8 = undefined;
        var out: std.Io.Writer = .fixed(&line);
        const bold = if (term.color.enabled) term.bold else "";
        const reset = if (term.color.enabled) term.reset else "";
        out.print("{s}{s}{s} in {d:.2}s ({s}{s}{s} msg/s, {s}{s}{s}/s)", .{
            bold, total, reset, secs, bold, msg_rate, reset, bold, bytes_rate, reset,
        }) catch return;
        s.writeOffsets(&out);
        out.writeByte('\n') catch return;
        std.debug.print("{s}", .{out.buffered()});
    }

    pub const Mark = enum { ok, empty, interrupted };

    fn styled(w: *std.Io.Writer, color: bool, code: []const u8, text: []const u8) void {
        if (color) w.writeAll(code) catch {};
        w.writeAll(text) catch {};
        if (color) w.writeAll(term.reset) catch {};
    }

    pub fn writeLabel(w: *std.Io.Writer, color: bool, name: []const u8) void {
        w.writeAll("  ") catch {};
        styled(w, color, term.dim, name);
        w.splatByteAll(' ', 10 - name.len) catch {};
    }

    /// Aligned end-of-run block for a terminal:
    /// `✓ N records <verb> <topic>  <detail>`, then data/rate/offsets rows
    /// whose values line up in a fixed 10-char label column.
    pub fn writeSummary(
        s: *Stats,
        w: *std.Io.Writer,
        verb: []const u8,
        detail: []const u8,
        reason: []const u8,
        mark: Mark,
        color: bool,
    ) void {
        const now = std.Io.Timestamp.now(s.io, .awake);
        const secs = @as(f64, @floatFromInt(s.started.durationTo(now).toNanoseconds())) / 1_000_000_000.0;
        const rate = if (secs > 0) @as(f64, @floatFromInt(s.records)) / secs else 0;
        const byte_rate = if (secs > 0) @as(f64, @floatFromInt(s.bytes)) / secs else 0;
        var bytes_buf: [32]u8 = undefined;
        var rate_buf: [32]u8 = undefined;
        var brate_buf: [32]u8 = undefined;
        var count_buf: [32]u8 = undefined;
        const total = fmtBytes(s.bytes, &bytes_buf);
        const msg_rate = fmtCount(@intFromFloat(@max(0, rate)), &rate_buf);
        const bytes_rate = fmtBytes(@intFromFloat(@max(0, byte_rate)), &brate_buf);
        const count = std.fmt.bufPrint(&count_buf, "{d}", .{s.records}) catch "?";

        switch (mark) {
            .ok => styled(w, color, term.green, "\u{2713}"),
            .empty => styled(w, color, term.dim, "\u{25cb}"),
            .interrupted => styled(w, color, term.yellow, "\u{25a0}"),
        }
        w.writeByte(' ') catch {};
        styled(w, color, term.bold, count);
        w.print(" record{s} {s} ", .{ if (s.records == 1) "" else "s", verb }) catch {};
        styled(w, color, term.cyan, s.topic);
        if (detail.len > 0) w.print("  {s}", .{detail}) catch {};
        if (reason.len > 0) {
            w.writeAll("  ") catch {};
            styled(w, color, term.dim, reason);
        }
        w.writeByte('\n') catch {};

        writeLabel(w, color, "data");
        w.print("{s} in {d:.2}s\n", .{ total, secs }) catch {};
        writeLabel(w, color, "rate");
        w.print("{s} msg/s  {s}/s\n", .{ msg_rate, bytes_rate }) catch {};
        if (s.offsets.items.len > 0) {
            writeLabel(w, color, "offsets");
            s.writeOffsetsPretty(w);
            w.writeByte('\n') catch {};
        }
    }

    /// `p0=1` / `p0=83  p1=83 ...` / `12 partitions, max 1234`.
    pub fn writeOffsetsPretty(s: *Stats, w: *std.Io.Writer) void {
        if (s.offsets.items.len == 1) {
            const po = s.offsets.items[0];
            w.print("p{d}={d}", .{ po.pidx, po.offset }) catch {};
        } else if (s.offsets.items.len <= 8) {
            for (s.offsets.items, 0..) |po, i| {
                w.print("{s}p{d}={d}", .{ if (i == 0) "" else "  ", po.pidx, po.offset }) catch {};
            }
        } else {
            w.print("{d} partitions, max {d}", .{ s.offsets.items.len, s.maxOffset().? }) catch {};
        }
    }

    fn writeOffsets(s: *Stats, w: *std.Io.Writer) void {
        if (s.offsets.items.len == 0) return;
        if (s.offsets.items.len == 1) {
            const po = s.offsets.items[0];
            w.print(", last offset {d} (partition {d})", .{ po.offset, po.pidx }) catch {};
            return;
        }
        if (s.offsets.items.len <= 8) {
            w.writeAll(", last offsets") catch {};
            for (s.offsets.items, 0..) |po, i| {
                w.print("{s} p{d}={d}", .{ if (i == 0) "" else ",", po.pidx, po.offset }) catch {};
            }
        } else {
            w.print(", {d} partitions, max offset {d}", .{ s.offsets.items.len, s.maxOffset().? }) catch {};
        }
    }
};

test "formats counts and bytes" {
    var count: [32]u8 = undefined;
    var bytes: [32]u8 = undefined;
    try std.testing.expectEqualStrings("1.2k", fmtCount(1234, &count));
    try std.testing.expectEqualStrings("1.5M", fmtCount(1_500_000, &count));
    try std.testing.expectEqualStrings("1.0 KiB", fmtBytes(1024, &bytes));
    try std.testing.expectEqualStrings("1.0 MiB", fmtBytes(1024 * 1024, &bytes));
}

test "consume progress shows record cap and exit condition" {
    var st = Stats.init(std.testing.io, "events", false);
    defer st.deinit();
    st.waiting_hint = " (new records only; use -B for history)";
    st.consume_limits = .{ .max_records = 1, .idle_ms = null, .follow = false, .default_idle = false };
    var buf: [384]u8 = undefined;
    var text = try st.progressLine(&buf, st.started, 100);
    try std.testing.expect(std.mem.indexOf(u8, text, "waiting for 1 record (new records only; use -B for history)  no idle timeout") != null);

    st.add(2, 10);
    st.consume_limits = .{ .max_records = 5, .idle_ms = 3000, .follow = false, .default_idle = false };
    text = try st.progressLine(&buf, st.started, 80);
    try std.testing.expect(std.mem.indexOf(u8, text, "2 of 5 msgs  idle 3000 ms") != null);

    st.consume_limits = .{ .max_records = null, .idle_ms = null, .follow = true, .default_idle = false };
    text = try st.progressLine(&buf, st.started, 80);
    try std.testing.expect(std.mem.indexOf(u8, text, "--follow") != null);
}

test "consume progress fits the terminal without wrapping" {
    var st = Stats.init(std.testing.io, "a-topic-name-that-would-normally-cause-the-consume-progress-line-to-wrap", false);
    defer st.deinit();
    st.consume_limits = .{ .max_records = null, .idle_ms = 5000, .follow = false, .default_idle = true };
    st.add(2, 10);
    var buf: [384]u8 = undefined;
    const text = try st.progressLine(&buf, st.started, 80);
    try std.testing.expect(text.len - "\r\x1b[K".len < 80);
    try std.testing.expect(std.mem.endsWith(u8, text, "2 msgs  idle 5000 ms"));

    const narrow = try st.progressLine(&buf, st.started, 8);
    try std.testing.expectEqualStrings("\r\x1b[K2 msgs", narrow);
}

test "consume progress never truncates a record count" {
    var st = Stats.init(std.testing.io, "events", false);
    defer st.deinit();
    st.consume_limits = .{ .max_records = 123456789, .idle_ms = null, .follow = false, .default_idle = false };
    var buf: [384]u8 = undefined;
    const waiting = try st.progressLine(&buf, st.started, 18);
    try std.testing.expect(std.mem.endsWith(u8, waiting, "0/123456789"));
    try std.testing.expectEqualStrings("\r\x1b[Kwaiting", try st.progressLine(&buf, st.started, 9));

    st.add(12, 48);
    const reading = try st.progressLine(&buf, st.started, 18);
    try std.testing.expect(std.mem.endsWith(u8, reading, "12/123456789"));
    try std.testing.expectEqualStrings("\r\x1b[Kreading", try st.progressLine(&buf, st.started, 9));
}

test "verbose consume limits show the cap and effective idle timeout" {
    const cases: []const struct { limits: ConsumeLimits, expected: []const u8 } = &.{
        .{
            .limits = .{ .max_records = 1, .idle_ms = null, .follow = false, .default_idle = false },
            .expected = "; stop after 1 record; no idle timeout",
        },
        .{
            .limits = .{ .max_records = 5, .idle_ms = 3000, .follow = false, .default_idle = false },
            .expected = "; stop after 5 records; idle timeout: 3000 ms",
        },
        .{
            .limits = .{ .max_records = null, .idle_ms = 5000, .follow = false, .default_idle = true },
            .expected = "; idle timeout: 5000 ms (default for non-terminal stdout)",
        },
        .{
            .limits = .{ .max_records = 5, .idle_ms = null, .follow = true, .default_idle = false },
            .expected = "; stop after 5 records; --follow (no idle timeout)",
        },
    };
    var buf: [128]u8 = undefined;
    for (cases) |case| {
        var w: std.Io.Writer = .fixed(&buf);
        try case.limits.writeVerbose(&w);
        try std.testing.expectEqualStrings(case.expected, w.buffered());
    }
}

test "tracks last offset per partition" {
    var st = Stats.init(std.testing.io, "t", false);
    defer st.deinit();
    st.noteOffset(1, 5);
    st.noteOffset(0, 9);
    st.noteOffset(1, 3);
    st.noteOffset(1, 7);
    try std.testing.expectEqual(@as(usize, 2), st.offsets.items.len);
    try std.testing.expectEqual(@as(?i64, 9), st.maxOffset());
    var buf: [128]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    st.writeOffsets(&w);
    try std.testing.expectEqualStrings(", last offsets p0=9, p1=7", w.buffered());
}

test "pretty offsets formatting" {
    var st = Stats.init(std.testing.io, "t", false);
    defer st.deinit();
    var buf: [256]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);

    st.noteOffset(0, 1);
    st.writeOffsetsPretty(&w);
    try std.testing.expectEqualStrings("p0=1", w.buffered());

    st.noteOffset(1, 83);
    w = .fixed(&buf);
    st.writeOffsetsPretty(&w);
    try std.testing.expectEqualStrings("p0=1  p1=83", w.buffered());

    var big = Stats.init(std.testing.io, "t", false);
    defer big.deinit();
    for (0..9) |i| big.noteOffset(@intCast(i), @intCast(1000 + i));
    w = .fixed(&buf);
    big.writeOffsetsPretty(&w);
    try std.testing.expectEqualStrings("9 partitions, max 1008", w.buffered());
}

test "pretty summary block without color" {
    var st = Stats.init(std.testing.io, "events", false);
    defer st.deinit();
    st.add(500, 9450);
    st.noteOffset(0, 83);
    st.noteOffset(1, 83);
    var buf: [1024]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    st.writeSummary(&w, "produced to", "2 of 2 partitions", "", .ok, false);
    const out = w.buffered();
    try std.testing.expect(std.mem.startsWith(u8, out, "\u{2713} 500 records produced to events  2 of 2 partitions\n"));
    try std.testing.expect(std.mem.indexOf(u8, out, "\n  data      ") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "\n  rate      ") != null);
    try std.testing.expect(std.mem.endsWith(u8, out, "  offsets   p0=83  p1=83\n"));
    try std.testing.expect(std.mem.indexOfScalar(u8, out, 0x1b) == null);
}
