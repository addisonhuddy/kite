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

const RateHistory = struct {
    const capacity = 8;
    const blocks = [_][]const u8{ "▁", "▂", "▃", "▄", "▅", "▆", "▇", "█" };

    samples: [capacity]f64 = undefined,
    next: usize = 0,
    len: usize = 0,

    fn add(h: *RateHistory, rate: f64) void {
        h.samples[h.next] = rate;
        h.next = (h.next + 1) % capacity;
        h.len = @min(h.len + 1, capacity);
    }

    fn text(h: RateHistory, buf: *[capacity * 3]u8) Decoration {
        const start = (h.next + capacity - h.len) % capacity;
        var peak: f64 = 0;
        for (0..h.len) |i| peak = @max(peak, h.samples[(start + i) % capacity]);
        for (0..h.len) |i| {
            const rate = h.samples[(start + i) % capacity];
            const level: usize = if (peak == 0) 0 else @intFromFloat(rate / peak * 7);
            @memcpy(buf[i * 3 ..][0..3], blocks[level]);
        }
        return .{ .text = buf[0 .. h.len * 3], .cells = h.len };
    }
};

const Decoration = struct {
    text: []const u8 = "",
    cells: usize = 0,

    fn take(d: Decoration, space: *usize) []const u8 {
        if (d.cells == 0 or d.cells + 2 > space.*) return "";
        space.* -= d.cells + 2;
        return d.text;
    }
};

const progress_blocks = 6;
const inline_clear = "\r\x1b[K";
const sticky_setup = "\r\n\x1b[A\x1b7\x1b[1;{d}r\x1b8";
const sticky_draw = "\x1b7\x1b[{d};1H\x1b[2K{s}\x1b8";
const sticky_clear = "\x1b7\x1b[r\x1b[{d};1H\x1b[2K\x1b8";

pub const StickySignals = struct {
    resized: std.atomic.Value(bool) = .init(false),
    suspended: std.atomic.Value(bool) = .init(false),
    active: std.atomic.Value(bool) = .init(false),
};

fn writeProgress(w: *std.Io.Writer, records: u64, max: u64, rate: f64) std.Io.Writer.Error!void {
    const percent: u64 = if (records >= max) 100 else @intCast(@as(u128, records) * 100 / max);
    const filled = percent * progress_blocks / 100;
    for (0..progress_blocks) |i| try w.writeAll(if (i < filled) "█" else "░");
    try w.print(" {d}%", .{percent});
    if (rate <= 0 or records >= max) return;
    const remaining: f64 = @floatFromInt(max - records);
    const seconds: u64 = @intFromFloat(@min(@ceil(remaining / rate), 0x1.fffffffffffffp63));
    if (seconds < 60)
        try w.print(" ETA {d}s", .{seconds})
    else
        try w.print(" ETA {d}m{d:0>2}s", .{ seconds / 60, seconds % 60 });
}

/// Live progress on stderr plus a final summary. `live` turns on the
/// self-updating status line. On a shared terminal it is either pinned below
/// the scroll region or erased before writing each record.
pub const Stats = struct {
    io: std.Io,
    topic: []const u8,
    waiting: Waiting = .unspecified,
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
    paused: bool = false,
    heatstrip: bool = false,
    live_heatstrip: bool = false,
    mode: Mode = .produce,
    rebalance_state: RebalanceState = .none,
    partitions: std.ArrayList(PartitionStat) = .empty,
    panel_lines: usize = 0,
    /// Aligned end-of-run block instead of the one-line summary (TTY only).
    pretty: bool = false,
    clear_before_output: bool = false,
    sticky_signals: ?*StickySignals = null,
    sticky_rows: ?u16 = null,
    shown: bool = false,
    live_invalidated: std.atomic.Value(bool) = .init(false),
    last_rate: f64 = 0,
    last_byte_rate: f64 = 0,
    history: RateHistory = .{},

    pub const PartOffset = struct { pidx: i32, offset: i64 };
    pub const Mode = enum { produce, consume };
    pub const RebalanceState = enum { none, awaiting, rebalancing, stable, revoking };

    const PartitionStat = struct {
        pidx: i32,
        records: u64 = 0,
        win_records: u64 = 0,
        last_rate: f64 = 0,
        lag: ?i64 = null,
        assigned: bool = true,
        stalled_windows: u8 = 0,
    };

    pub const Waiting = enum {
        unspecified,
        latest,
        earliest,
        offset,
        group_assignment,
        group_unstable,
        group_resolving,
        group_reset,
        group_mixed_earliest,
        group_mixed_latest,
        group_saved,
        group_fresh_earliest,
        group_fresh_latest,
        group_empty,

        const Hint = struct { full: []const u8, compact: []const u8 = "" };

        fn hint(waiting: Waiting, limited: bool) Hint {
            return switch (waiting) {
                .unspecified => .{ .full = "" },
                .latest => .{ .full = if (limited) "  -o start" else "" },
                .earliest => .{ .full = " from beginning" },
                .offset => .{ .full = " from offset" },
                .group_assignment => .{ .full = " (awaiting a group assignment)", .compact = " (awaiting assignment)" },
                .group_unstable => .{ .full = " (some group offsets are unstable)", .compact = " (unstable offsets)" },
                .group_resolving => .{ .full = " (resolving group offsets)", .compact = " (resolving offsets)" },
                .group_reset => .{ .full = " (out-of-range saved offsets were reset)", .compact = " (offsets reset)" },
                .group_mixed_earliest => .{ .full = " (saved offsets and the beginning of uncommitted partitions)", .compact = " (saved + beginning)" },
                .group_mixed_latest => .{ .full = " (saved offsets and the end of uncommitted partitions)", .compact = " (saved + end)" },
                .group_saved => .{ .full = " (resumed at saved group offsets)", .compact = " (saved offsets)" },
                .group_fresh_earliest => .{ .full = " from the beginning (no saved group offsets)", .compact = " (fresh: beginning)" },
                .group_fresh_latest => .{ .full = " from the end (no saved group offsets)", .compact = " (fresh: latest)" },
                .group_empty => .{ .full = " (no partitions assigned)", .compact = " (no partitions)" },
            };
        }
    };

    pub fn init(io: std.Io, topic: []const u8, live: bool) Stats {
        const now = std.Io.Timestamp.now(io, .awake);
        return .{ .io = io, .topic = topic, .started = now, .last_render = now, .win_start = now, .live = live };
    }

    pub fn deinit(s: *Stats) void {
        s.clearLine();
        s.offsets.deinit(std.heap.page_allocator);
        s.partitions.deinit(std.heap.page_allocator);
    }

    pub fn add(s: *Stats, n_records: u64, n_bytes: u64) void {
        s.records += n_records;
        s.bytes += n_bytes;
        s.win_records += n_records;
        s.win_bytes += n_bytes;
    }

    pub fn hasHeatstrip(s: *const Stats) bool {
        return s.live and s.heatstrip;
    }

    pub fn tracksHeatstrip(s: *const Stats) bool {
        return s.live and (s.heatstrip or s.live_heatstrip);
    }

    pub fn toggleHeatstrip(s: *Stats) void {
        if (!s.live) return;
        s.clearLine();
        s.heatstrip = !s.heatstrip;
        std.debug.print("kite: heatstrip {s}\n", .{if (s.heatstrip) "on" else "off"});
        s.render(true);
    }

    pub fn initPartitions(s: *Stats, count: usize) void {
        if (!s.hasHeatstrip()) return;
        s.partitions.ensureTotalCapacity(std.heap.page_allocator, count) catch return;
        s.partitions.clearRetainingCapacity();
        for (0..count) |pidx| s.partitions.appendAssumeCapacity(.{ .pidx = @intCast(pidx) });
    }

    fn partition(s: *Stats, pidx: i32) ?*PartitionStat {
        if (!s.tracksHeatstrip()) return null;
        const i = std.sort.lowerBound(PartitionStat, s.partitions.items, pidx, struct {
            fn compare(idx: i32, part: PartitionStat) std.math.Order {
                return std.math.order(idx, part.pidx);
            }
        }.compare);
        if (i >= s.partitions.items.len or s.partitions.items[i].pidx != pidx) {
            s.partitions.insert(std.heap.page_allocator, i, .{ .pidx = pidx }) catch return null;
        }
        return &s.partitions.items[i];
    }

    pub fn addPartition(s: *Stats, pidx: i32, n_records: u64, n_bytes: u64) void {
        s.add(n_records, n_bytes);
        if (s.partition(pidx)) |p| {
            p.records += n_records;
            p.win_records += n_records;
            if (n_records > 0) p.stalled_windows = 0;
        }
    }

    pub fn notePartitionLag(s: *Stats, pidx: i32, lag: ?i64) void {
        if (s.partition(pidx)) |p| {
            p.lag = lag;
            if ((lag orelse 0) <= 0) p.stalled_windows = 0;
        }
    }

    pub fn setRebalanceState(s: *Stats, state: RebalanceState) void {
        if (!s.tracksHeatstrip() or s.rebalance_state == state) return;
        s.rebalance_state = state;
        if (s.hasHeatstrip()) s.render(true);
    }

    pub fn setAssignedPartitions(s: *Stats, pidxs: []const i32) void {
        if (!s.tracksHeatstrip()) return;
        for (s.partitions.items) |*p| p.assigned = false;
        for (pidxs) |pidx| {
            if (s.partition(pidx)) |p| p.assigned = true;
        }
        var keep: usize = 0;
        for (s.partitions.items) |p| {
            if (!p.assigned) continue;
            s.partitions.items[keep] = p;
            keep += 1;
        }
        s.partitions.shrinkRetainingCapacity(keep);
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
        const sample_spark = !s.heatstrip and s.consume_limits != null;
        const tick: i128 = if (sample_spark) 250_000_000 else 1_000_000_000;
        if (elapsed >= 100_000_000) {
            const seconds = @as(f64, @floatFromInt(elapsed)) / 1_000_000_000.0;
            s.last_rate = @as(f64, @floatFromInt(s.win_records)) / seconds;
            s.last_byte_rate = @as(f64, @floatFromInt(s.win_bytes)) / seconds;
            const full = elapsed >= tick;
            for (s.partitions.items) |*p| {
                p.last_rate = @as(f64, @floatFromInt(p.win_records)) / seconds;
                if (full) {
                    if (p.win_records == 0 and (p.lag orelse 0) > 0) p.stalled_windows +|= 1;
                    p.win_records = 0;
                }
            }
            if (full) {
                if (sample_spark and s.records != 0) s.history.add(s.last_rate);
                s.win_records = 0;
                s.win_bytes = 0;
                s.win_start = now;
            }
        }
        return .{ .records = s.last_rate, .bytes = s.last_byte_rate };
    }

    /// Erase the live status line (no-op if none is showing) so the caller can
    /// print its own summary lines before `finish`.
    pub fn clearLine(s: *Stats) void {
        if (!s.shown and s.sticky_rows == null) return;
        const mask = s.blockSuspend();
        defer restoreSignals(mask);
        s.discardSuspended();
        var buf: [64]u8 = undefined;
        const stderr = std.debug.lockStderr(&buf);
        defer std.debug.unlockStderr();
        s.clearLineAt(&stderr.file_writer.interface, null);
        if (s.sticky_signals) |signals| signals.active.store(false, .monotonic);
    }

    fn blockSuspend(s: *const Stats) ?std.posix.sigset_t {
        if (s.sticky_signals == null) return null;
        // A suspend must not interrupt a partially written cursor or margin change.
        var set = std.posix.sigemptyset();
        std.posix.sigaddset(&set, .TSTP);
        var old: std.posix.sigset_t = undefined;
        std.posix.sigprocmask(std.posix.SIG.BLOCK, &set, &old);
        return old;
    }

    fn restoreSignals(mask: ?std.posix.sigset_t) void {
        if (mask) |*old| std.posix.sigprocmask(std.posix.SIG.SETMASK, old, null);
    }

    fn discardSuspended(s: *Stats) void {
        const signals = s.sticky_signals orelse return;
        if (!signals.suspended.swap(false, .monotonic)) return;
        s.sticky_rows = null;
        s.shown = false;
    }

    fn clearLineAt(s: *Stats, w: *std.Io.Writer, new_rows: ?u16) void {
        if (s.sticky_rows) |rows| {
            if (new_rows == null or rows <= new_rows.?)
                w.print(sticky_clear, .{rows}) catch {}
            else
                w.writeAll("\x1b7\x1b[r\x1b8") catch {};
            s.sticky_rows = null;
        } else {
            s.eraseLive(w) catch {};
        }
        s.shown = false;
    }

    pub fn invalidateLive(s: *Stats) void {
        s.live_invalidated.store(true, .release);
    }

    fn forgetInvalidatedPanel(s: *Stats) void {
        // After suspension the shell owns the cursor; don't erase relative to it.
        if (s.live_invalidated.swap(false, .acq_rel)) {
            s.panel_lines = 0;
            s.shown = false;
        }
    }

    fn eraseLive(s: *Stats, w: *std.Io.Writer) std.Io.Writer.Error!void {
        s.forgetInvalidatedPanel();
        if (!s.shown) return;
        if (s.panel_lines == 0) {
            try w.writeAll(inline_clear);
        } else {
            try w.print("\r\x1b[{d}A", .{s.panel_lines});
            for (1..s.panel_lines) |_| try w.writeAll("\x1b[2K\x1b[1B");
            try w.writeAll("\x1b[2K");
            if (s.panel_lines > 1) try w.print("\x1b[{d}A", .{s.panel_lines - 1});
        }
        s.panel_lines = 0;
        s.shown = false;
    }

    /// Call before writing a record to stdout so the status line does not
    /// end up glued to the data on a shared terminal.
    pub fn beforeOutput(s: *Stats) void {
        if (s.live and s.clear_before_output and s.sticky_rows == null) s.clearLine();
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

    pub fn renderWaiting(s: *Stats, waiting: Waiting) void {
        const changed = s.waiting != waiting;
        s.waiting = waiting;
        s.render(changed);
    }

    fn render(s: *Stats, force: bool) void {
        if (!s.live) return;
        const mask = s.blockSuspend();
        defer restoreSignals(mask);
        s.discardSuspended();
        s.forgetInvalidatedPanel();
        if (s.sticky_signals != null and !term.isForeground(std.posix.STDERR_FILENO)) return;
        const resized = if (s.sticky_signals) |signals| signals.resized.swap(false, .monotonic) else false;
        const now = std.Io.Timestamp.now(s.io, .awake);
        if (!force and !resized and (s.shown or (s.heatstrip and s.last_render.nanoseconds != s.started.nanoseconds)) and
            s.last_render.durationTo(now).toNanoseconds() < 250_000_000) return;
        s.last_render = now;
        if (s.heatstrip) {
            const cols, const rows = term.dimensions(.stderr());
            s.renderHeatstrip(now, cols, rows);
            return;
        }
        const size = term.winsize(.stderr()) orelse term.WinSize{ .cols = 0, .rows = 0 };
        const rows: ?u16 = if (s.sticky_signals != null and size.rows >= 4 and size.cols > 0) size.rows else null;
        var line: [384]u8 = undefined;
        const text = s.progressLine(&line, now, if (size.cols == 0) 80 else size.cols) catch return;
        var buf: [512]u8 = undefined;
        const stderr = std.debug.lockStderr(&buf);
        defer std.debug.unlockStderr();
        s.drawLive(&stderr.file_writer.interface, rows, size.rows, text) catch {};
        if (s.sticky_signals) |signals| signals.active.store(s.sticky_rows != null, .monotonic);
    }

    fn drawLive(s: *Stats, w: *std.Io.Writer, rows: ?u16, terminal_rows: u16, text: []const u8) std.Io.Writer.Error!void {
        if (s.sticky_rows != rows) {
            s.clearLineAt(w, if (terminal_rows == 0) null else terminal_rows);
            if (rows) |n| {
                // Make room first, so the saved cursor is inside the new margins.
                s.sticky_rows = n;
                try w.print(sticky_setup, .{n - 1});
            }
        }
        s.shown = true;
        if (rows) |n|
            try w.print(sticky_draw, .{ n, text[inline_clear.len..] })
        else
            try w.writeAll(text);
    }

    fn renderHeatstrip(s: *Stats, now: std.Io.Timestamp, cols: usize, rows: usize) void {
        var buf: [2048]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        s.eraseLive(&w) catch unreachable;
        s.panel_lines = s.writeHeatstrip(&w, now, cols, rows, term.color.enabled) catch unreachable;
        std.debug.print("{s}", .{w.buffered()});
        s.shown = s.panel_lines != 0;
    }

    fn writeHeatstrip(s: *Stats, w: *std.Io.Writer, now: std.Io.Timestamp, cols: usize, rows: usize, color: bool) !usize {
        const width = @min(cols -| 1, 79);
        const height = @min(rows -| 1, 10);
        if (width == 0 or height == 0) return 0;
        const rate = s.rates(now);
        var b1: [32]u8 = undefined;
        var b2: [32]u8 = undefined;
        var b3: [32]u8 = undefined;
        const count = fmtCount(s.records, &b1);
        const msg_rate = heatRate(rate.records, &b2);
        const byte_rate = fmtBytes(@intFromFloat(rate.bytes), &b3);
        const secs = @as(f64, @floatFromInt(s.started.durationTo(now).toNanoseconds())) / 1_000_000_000.0;
        var buf: [128]u8 = undefined;
        const badge = switch (s.rebalance_state) {
            .none => "",
            inline else => |state| "[" ++ @tagName(state) ++ "] ",
        };
        const header = try std.fmt.bufPrint(&buf, "{s}{s}{s} msgs  {s} msg/s  {s}/s  {d:.1}s", .{ if (s.paused) "[paused] " else "", badge, count, msg_rate, byte_rate, secs });
        const name, const ellipsis = fitTopic(s.topic, width -| (header.len + 2));
        if (name.len > 0) try w.print("{s}{s}  ", .{ name, ellipsis });
        try w.print("{s}\r\n", .{header[0..@min(width, header.len)]});

        const total = s.partitions.items.len;
        const shown_count = @min(total, height -| (if (total < height) @as(usize, 1) else 2));
        var peak: f64 = 0;
        for (s.partitions.items) |p| peak = @max(peak, p.last_rate);
        for (s.partitions.items[0..shown_count]) |p| try s.writePartition(w, p, width, peak, color);
        if (shown_count == total or height == 1) return 1 + shown_count;
        const more = try std.fmt.bufPrint(&buf, "+{d} more", .{total - shown_count});
        try w.print("{s}\r\n", .{more[0..@min(width, more.len)]});
        return 2 + shown_count;
    }

    fn heatRate(rate: f64, buf: []u8) []const u8 {
        if (rate > 0 and rate < 1) return "<1";
        return fmtCount(@intFromFloat(rate), buf);
    }

    fn writePartition(s: *const Stats, w: *std.Io.Writer, p: PartitionStat, width: usize, peak: f64, color: bool) !void {
        var label_buf: [16]u8 = undefined;
        const label = try std.fmt.bufPrint(&label_buf, "p{d}", .{p.pidx});
        var detail_buf: [64]u8 = undefined;
        const total: f64 = @floatFromInt(s.records);
        const share = if (total == 0) 0 else @as(f64, @floatFromInt(p.records)) / total;
        const hot = s.mode == .produce and s.partitions.items.len > 1 and s.records >= 10 and
            share * @as(f64, @floatFromInt(s.partitions.items.len)) >= 2;
        const stalled = s.mode == .consume and p.stalled_windows > 0;
        var lag_buf: [32]u8 = undefined;
        const detail = switch (s.mode) {
            .produce => try std.fmt.bufPrint(&detail_buf, "{d:.1}%{s}", .{ share * 100, if (hot) " HOT" else "" }),
            .consume => try std.fmt.bufPrint(&detail_buf, "lag {s}{s}", .{
                if (p.lag) |lag| fmtCount(@intCast(lag), &lag_buf) else "-", if (stalled) " STALLED" else "",
            }),
        };
        var rate_buf: [32]u8 = undefined;
        var tail_buf: [112]u8 = undefined;
        const tail = try std.fmt.bufPrint(&tail_buf, "{s} msg/s  {s}", .{ heatRate(p.last_rate, &rate_buf), detail });
        const ratio = if (peak == 0) 0 else p.last_rate / peak;
        const bar_width = @min(16, width -| (label.len + tail.len + 3));
        const filled: usize = @intFromFloat(@ceil(ratio * @as(f64, @floatFromInt(bar_width))));
        const heat = if (hot or stalled) term.red else if (ratio >= 0.75) term.yellow else term.cyan;
        try w.writeAll(label[0..@min(width, label.len)]);
        if (bar_width > 0) {
            try w.writeAll("  ");
            if (color) try w.writeAll(heat);
            for (0..filled) |_| try w.writeAll("█");
            if (color) try w.writeAll(term.reset);
            for (filled..bar_width) |_| try w.writeAll(" ");
        }
        const room = width -| (label.len + if (bar_width > 0) bar_width + 2 else 0);
        if (room > 1) try w.print(" {s}", .{tail[0..@min(tail.len, room - 1)]});
        try w.writeAll("\r\n");
    }

    fn progressLine(s: *Stats, line: []u8, now: std.Io.Timestamp, cols: usize) error{NoSpaceLeft}![]const u8 {
        if (s.paused) return "\r\x1b[Kpaused (p to resume)";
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
        var spark_buf: [RateHistory.capacity * 3]u8 = undefined;
        const spark = s.history.text(&spark_buf);
        if (s.consume_limits) |limits| {
            if (limits.max_records != null or limits.idle_ms != null or limits.follow) {
                return s.limitedProgressLine(line, cols, c, limits, count, msg_rate, byte_rate, offset, elapsed, secs, spark, rate.records);
            }
        }
        if (s.records == 0) return waitingLine(line, cols, c, s.topic, s.waiting, elapsed, secs);
        const text = try throughputLine(line, cols, c, s.topic, count, msg_rate, byte_rate, offset, secs);
        if (spark.cells == 0 or std.mem.indexOf(u8, text, " msg/s") == null) return text;
        const visible = if (c) text.len -
            std.mem.count(u8, text, term.cyan) * term.cyan.len -
            std.mem.count(u8, text, term.bold) * term.bold.len -
            std.mem.count(u8, text, term.reset) * term.reset.len else text.len;
        if (visible - inline_clear.len + 2 + spark.cells >= cols or
            text.len + 2 + spark.text.len > line.len) return text;
        const suffix = try std.fmt.bufPrint(line[text.len..], "  {s}", .{spark.text});
        return line[0 .. text.len + suffix.len];
    }

    fn limitedProgressLine(s: *const Stats, line: []u8, cols: usize, color: bool, limits: ConsumeLimits, count: []const u8, msg_rate: []const u8, byte_rate: []const u8, offset: []const u8, elapsed: i128, secs: f64, spark: Decoration, rate: f64) error{NoSpaceLeft}![]const u8 {
        const clear = inline_clear;
        const cyan = if (color) term.cyan else "";
        const reset = if (color) term.reset else "";
        const control_bytes = clear.len + cyan.len + reset.len;
        const width = liveStatusBudget(cols, line.len, control_bytes);
        var progress_buf: [64]u8 = undefined;
        var progress_writer: std.Io.Writer = .fixed(&progress_buf);
        const progress: Decoration = if (limits.max_records) |max| blk: {
            writeProgress(&progress_writer, s.records, max, rate) catch return error.NoSpaceLeft;
            const text = progress_writer.buffered();
            break :blk .{ .text = text, .cells = text.len - 2 * progress_blocks };
        } else .{};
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
        var mode_buf: [80]u8 = undefined;
        const mode = limits.modeText(&mode_buf, false);
        var shown_mode = if (mode.len + 2 <= space) mode else "";
        if (shown_mode.len != 0) space -= shown_mode.len + 2;
        const hint = s.waiting.hint(true);
        const shown_hint = if (s.records != 0) "" else if (hint.full.len <= space) hint.full else if (hint.compact.len <= space) hint.compact else "";
        space -= shown_hint.len;
        var rate_buf: [96]u8 = undefined;
        const rate_text = if (s.records != 0)
            try std.fmt.bufPrint(&rate_buf, "  {s} msg/s  {s}/s", .{ msg_rate, byte_rate })
        else
            "";
        var time_buf: [48]u8 = undefined;
        const time = try std.fmt.bufPrint(&time_buf, "  {d:.1}s", .{secs});
        const show_rates = s.records != 0 and rate_text.len + time.len <= space;
        if (show_rates) space -= rate_text.len + time.len;
        const decoration_bytes = progress.text.len - progress.cells + spark.text.len - spark.cells;
        const plain_width = @min(cols -| 1, line.len -| (control_bytes + decoration_bytes));
        var decoration_space = plain_width -| (width - space);
        if (show_rates and progress.cells > 0 and spark.cells > 0 and shown_mode.len > 0) {
            const both = progress.cells + spark.cells + 4;
            const mode_cells = shown_mode.len + 2;
            if (both > decoration_space and both <= decoration_space + mode_cells) {
                shown_mode = "";
                decoration_space += mode_cells;
                space += mode_cells;
            }
        }
        const shown_progress = progress.take(&decoration_space);
        const shown_spark = if (show_rates) spark.take(&decoration_space) else "";
        space = @min(space, decoration_space);
        const topic, const ellipsis = fitTopic(s.topic, space -| 2);
        const topic_sep = if (topic.len != 0) "  " else "";
        space -= topic.len + ellipsis.len + topic_sep.len;
        const frame = spinner(elapsed);
        const show_wait_time = s.records == 0 and time.len <= space;
        const extra = if (show_rates and offset.len <= space)
            offset
        else if (show_wait_time and frame.len + time.len <= space)
            frame
        else
            "";
        return std.fmt.bufPrint(line, "{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}", .{
            clear,          cyan,                                  topic,       ellipsis,                          reset, topic_sep,                                      shown_activity,
            shown_hint,     if (shown_mode.len > 0) "  " else "",  shown_mode,  if (show_rates) rate_text else "", extra, if (show_rates or show_wait_time) time else "", if (shown_progress.len > 0) "  " else "",
            shown_progress, if (shown_spark.len > 0) "  " else "", shown_spark,
        });
    }

    fn liveStatusBudget(columns: usize, buffer_size: usize, control_bytes: usize) usize {
        // A terminal can reflow the old row into scrollback before we see
        // the resize. Keep it short enough to survive a shrink to 60 columns.
        return @min(columns -| 1, 59, buffer_size -| control_bytes);
    }

    fn fitTopic(topic: []const u8, limit: usize) struct { []const u8, []const u8 } {
        const ellipsis = if (topic.len > limit and limit >= 4) "..." else "";
        return .{ topic[0..@min(topic.len, limit - ellipsis.len)], ellipsis };
    }

    fn waitingLine(buf: []u8, columns: usize, color: bool, topic: []const u8, waiting: Waiting, elapsed: i128, secs: f64) ![]const u8 {
        const clear = inline_clear;
        const cyan = if (color) term.cyan else "";
        const dim = if (color) term.dim else "";
        const reset = if (color) term.reset else "";
        const limit = liveStatusBudget(columns, buf.len, clear.len + cyan.len + 2 * dim.len + 3 * reset.len);
        const label = "waiting for records";
        const hint = waiting.hint(false);
        const short_label = if (waiting == .latest) "waiting for new records" else label;
        const Variant = struct {
            label: []const u8,
            detail: []const u8 = "",
            frame: []const u8 = "",
            tail: []const u8 = "",
            enabled: bool = true,
        };
        const controls = if (waiting == .latest) "  -o start  Ctrl-C" else "  Ctrl-C";
        const variants = [_]Variant{
            .{ .label = short_label, .detail = hint.full, .frame = spinner(elapsed), .tail = controls },
            .{ .label = short_label, .detail = hint.full, .tail = controls },
            .{ .label = short_label, .detail = hint.compact, .tail = controls, .enabled = hint.compact.len != 0 },
            .{ .label = short_label, .detail = hint.compact, .enabled = hint.compact.len != 0 },
            .{ .label = short_label, .tail = "  Ctrl-C" },
            .{ .label = short_label },
        };
        var time_buf: [48]u8 = undefined;
        const time = try std.fmt.bufPrint(&time_buf, "  {d:.1}s", .{secs});
        for (variants, 0..) |variant, i| {
            if (!variant.enabled) continue;
            const body_len = variant.label.len + variant.detail.len + variant.frame.len + time.len + variant.tail.len;
            const topic_limit = limit -| (body_len + 2);
            if (i != variants.len - 1 and topic.len > topic_limit) continue;
            if (body_len > limit) break;
            const name, const ellipsis = fitTopic(topic, topic_limit);
            return std.fmt.bufPrint(buf, "{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}{s}", .{
                clear, cyan,          name,           ellipsis,      reset, if (name.len > 0) "  " else "",
                dim,   variant.label, variant.detail, variant.frame, reset, time,
                dim,   variant.tail,  reset,
            });
        }
        return std.fmt.bufPrint(buf, "{s}{s}", .{ clear, label[0..@min(label.len, limit)] });
    }

    fn throughputLine(buf: []u8, columns: usize, color: bool, topic: []const u8, count: []const u8, msg_rate: []const u8, byte_rate: []const u8, offset: []const u8, secs: f64) ![]const u8 {
        const clear = inline_clear;
        const cyan = if (color) term.cyan else "";
        const bold = if (color) term.bold else "";
        const reset = if (color) term.reset else "";
        var time_buf: [48]u8 = undefined;
        const time = try std.fmt.bufPrint(&time_buf, "  {d:.1}s", .{secs});
        const limit = liveStatusBudget(columns, buf.len, clear.len + cyan.len + 3 * bold.len + 4 * reset.len);
        const rates_len = "  ".len + @max(6, count.len) + " msgs  ".len +
            @max(6, msg_rate.len) + " msg/s  ".len + @max(10, byte_rate.len) + "/s".len + time.len;
        if (topic.len + rates_len <= limit) {
            const detail = if (topic.len + rates_len + offset.len <= limit) offset else "";
            return std.fmt.bufPrint(buf, "{s}{s}{s}{s}  {s}{s:>6}{s} msgs  {s}{s:>6}{s} msg/s  {s}{s:>10}{s}/s{s}{s}", .{
                clear, cyan, topic, reset, bold, count, reset, bold, msg_rate, reset, bold, byte_rate, reset, detail, time,
            });
        }
        const compact_len = count.len + " msgs  ".len +
            msg_rate.len + " msg/s  ".len + byte_rate.len + "/s".len + time.len;
        if (compact_len <= limit) {
            const name, const ellipsis = fitTopic(topic, limit -| (compact_len + 2));
            const sep = if (name.len > 0) "  " else "";
            const detail = if (name.len + ellipsis.len + sep.len + compact_len + offset.len <= limit) offset else "";
            return std.fmt.bufPrint(buf, "{s}{s}{s}{s}{s}{s}{s}{s}{s} msgs  {s}{s}{s} msg/s  {s}{s}{s}/s{s}{s}", .{
                clear, cyan, name, ellipsis, reset, sep, bold, count, reset, bold, msg_rate, reset, bold, byte_rate, reset, detail, time,
            });
        }
        const total_len = count.len + " msgs".len;
        const name = topic[0..@min(topic.len, limit -| (total_len + 2))];
        if (total_len <= limit) return std.fmt.bufPrint(buf, "{s}{s}{s}{s}{s}{s} msgs", .{
            clear, cyan, name, reset, if (name.len > 0) "  " else "", count,
        });
        return std.fmt.bufPrint(buf, "{s}{s}", .{ clear, count[0..@min(count.len, limit)] });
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

test "produce heatstrip includes cold partitions and flags skew" {
    var s = Stats.init(std.testing.io, "events", true);
    defer s.deinit();
    s.heatstrip = true;
    s.initPartitions(3);
    s.addPartition(1, 10, 80);
    var buf: [1024]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    const now = s.started.addDuration(.fromMilliseconds(1000));
    try std.testing.expectEqual(4, try s.writeHeatstrip(&w, now, 80, 24, false));
    try std.testing.expect(std.mem.startsWith(u8, w.buffered(), "events  10 msgs  10 msg/s  80 B/s  1.0s\r\np0 "));
    try std.testing.expect(std.mem.indexOf(u8, w.buffered(), "p1  █") != null);
    try std.testing.expect(std.mem.indexOf(u8, w.buffered(), "100.0% HOT\r\np2 ") != null);
    try std.testing.expect(std.mem.endsWith(u8, w.buffered(), "0 msg/s  0.0%\r\n"));
}

test "consume heatstrip reports lag, stalls, and group state" {
    var s = Stats.init(std.testing.io, "events", true);
    defer s.deinit();
    s.heatstrip = true;
    s.mode = .consume;
    s.rebalance_state = .awaiting;
    var buf: [1024]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try std.testing.expectEqual(1, try s.writeHeatstrip(&w, s.started, 80, 24, false));
    try std.testing.expect(std.mem.indexOf(u8, w.buffered(), "[awaiting] 0 msgs") != null);

    s.setAssignedPartitions(&.{ 5, 2, 1 });
    s.notePartitionLag(2, 1000);
    s.notePartitionLag(5, 0);
    s.addPartition(5, 4, 32);
    s.rebalance_state = .stable;
    w.end = 0;
    const now = s.started.addDuration(.fromMilliseconds(1000));
    try std.testing.expectEqual(4, try s.writeHeatstrip(&w, now, 80, 24, false));
    try std.testing.expect(std.mem.indexOf(u8, w.buffered(), "[stable]") != null);
    try std.testing.expect(std.mem.indexOf(u8, w.buffered(), "lag -\r\np2 ") != null);
    try std.testing.expect(std.mem.indexOf(u8, w.buffered(), "lag 1.0k STALLED\r\np5 ") != null);
    try std.testing.expect(std.mem.endsWith(u8, w.buffered(), "4 msg/s  lag 0\r\n"));

    s.setAssignedPartitions(&.{2});
    s.addPartition(2, 1, 8);
    w.end = 0;
    try std.testing.expectEqual(2, try s.writeHeatstrip(&w, now.addDuration(.fromMilliseconds(1000)), 80, 24, false));
    try std.testing.expect(std.mem.indexOf(u8, w.buffered(), "STALLED") == null);
}

test "heatstrip respects terminal dimensions with color and Unicode bars" {
    var s = Stats.init(std.testing.io, "a-very-long-topic-name-that-must-be-clipped", true);
    defer s.deinit();
    s.heatstrip = true;
    s.initPartitions(32);
    s.addPartition(0, 20, 80);
    var buf: [1024]u8 = undefined;
    const now = s.started.addDuration(.fromMilliseconds(500));
    for ([_]usize{ 1, 2, 18, 40, 60, 120 }) |cols| {
        var w: std.Io.Writer = .fixed(&buf);
        try std.testing.expectEqual(if (cols == 1) @as(usize, 0) else 4, try s.writeHeatstrip(&w, now, cols, 5, true));
        if (cols >= 40) {
            try std.testing.expect(std.mem.endsWith(u8, w.buffered(), "+30 more\r\n"));
            try std.testing.expect(std.mem.indexOf(u8, w.buffered(), term.red ++ "█") != null);
        }
        var lines = std.mem.splitSequence(u8, w.buffered(), "\r\n");
        while (lines.next()) |line| {
            var remaining = line;
            var width: usize = 0;
            while (std.mem.indexOfScalar(u8, remaining, 0x1b)) |start| {
                width += try std.unicode.utf8CountCodepoints(remaining[0..start]);
                const end = std.mem.indexOfScalarPos(u8, remaining, start, 'm').?;
                remaining = remaining[end + 1 ..];
            }
            width += try std.unicode.utf8CountCodepoints(remaining);
            try std.testing.expect(width < cols);
        }
    }
}

test "clearLine erases all heatstrip rows and resets the cursor to the first" {
    var s = Stats.init(std.testing.io, "events", true);
    var buf: [128]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    s.shown = true;
    s.panel_lines = 3;
    try s.eraseLive(&w);
    try std.testing.expectEqualStrings("\r\x1b[3A\x1b[2K\x1b[1B\x1b[2K\x1b[1B\x1b[2K\x1b[2A", w.buffered());
    try std.testing.expectEqual(0, s.panel_lines);
    try std.testing.expect(!s.shown);
    w.end = 0;
    try s.eraseLive(&w);
    try std.testing.expectEqualStrings("", w.buffered());
    s.shown = true;
    s.panel_lines = 1;
    try s.eraseLive(&w);
    try std.testing.expectEqualStrings("\r\x1b[1A\x1b[2K", w.buffered());
}

test "formats counts and bytes" {
    var count: [32]u8 = undefined;
    var bytes: [32]u8 = undefined;
    try std.testing.expectEqualStrings("1.2k", fmtCount(1234, &count));
    try std.testing.expectEqualStrings("1.5M", fmtCount(1_500_000, &count));
    try std.testing.expectEqualStrings("1.0 KiB", fmtBytes(1024, &bytes));
    try std.testing.expectEqualStrings("1.0 MiB", fmtBytes(1024 * 1024, &bytes));
}

test "waiting status fits terminal widths without counting color escapes" {
    var buf: [256]u8 = undefined;
    const widths = [_]usize{ 60, 80, 120 };
    for (widths) |width| {
        const expected = "orders  waiting for new records...  6.0s  -o start  Ctrl-C";
        const plain = try Stats.waitingLine(&buf, width, false, "orders", .latest, 6_000_000_000, 6.0);
        try std.testing.expectEqualStrings("\r\x1b[K", plain[0..4]);
        try std.testing.expectEqualStrings(expected, plain[4..]);
        try std.testing.expect(plain.len - 4 < width);
        const colored = try Stats.waitingLine(&buf, width, true, "orders", .latest, 6_000_000_000, 6.0);
        var visible: [120]u8 = undefined;
        var out: std.Io.Writer = .fixed(&visible);
        var remaining = colored[4..];
        while (std.mem.indexOfScalar(u8, remaining, 0x1b)) |start| {
            try out.writeAll(remaining[0..start]);
            const end = std.mem.indexOfScalarPos(u8, remaining, start, 'm').?;
            remaining = remaining[end + 1 ..];
        }
        try out.writeAll(remaining);
        try std.testing.expectEqualStrings(expected, out.buffered());
    }
}

test "waiting status drops optional hints before truncating the topic" {
    var buf: [256]u8 = undefined;
    const wide_topic: [249]u8 = @splat('a');
    const full = try Stats.waitingLine(&buf, 120, true, "orders", .offset, 6_000_000_000, 6.0);
    try std.testing.expect(std.mem.indexOf(u8, full, "from offset") != null);
    const topic = "stream-with-a-long-name";
    const plain = try Stats.waitingLine(&buf, 55, false, topic, .latest, 6_000_000_000, 6.0);
    try std.testing.expectEqualStrings("\r\x1b[K" ++ topic ++ "  waiting for new records  6.0s", plain);
    const long = try Stats.waitingLine(&buf, 60, false, &wide_topic, .latest, 6_000_000_000, 6.0);
    try std.testing.expectEqualStrings("\r\x1b[K" ++ @as([25]u8, @splat('a')) ++ "...  waiting for new records  6.0s", long);
    const tiny = try Stats.waitingLine(&buf, 8, false, topic, .earliest, 0, 0);
    try std.testing.expectEqualStrings("\r\x1b[Kwaiting", tiny);
}

test "group waiting status uses compact hints at 80 columns" {
    var st = Stats.init(std.testing.io, "orders", false);
    defer st.deinit();
    var buf: [384]u8 = undefined;
    const group_states: []const struct { waiting: Stats.Waiting, short: []const u8 } = &.{
        .{ .waiting = .group_saved, .short = " (saved offsets)" },
        .{ .waiting = .group_reset, .short = " (offsets reset)" },
        .{ .waiting = .group_mixed_latest, .short = " (saved + end)" },
    };
    for (group_states) |case| {
        st.waiting = case.waiting;
        st.consume_limits = .{ .max_records = null, .idle_ms = 250, .follow = false, .default_idle = false };
        const bounded = try st.progressLine(&buf, st.started, 80);
        try std.testing.expect(std.mem.indexOf(u8, bounded, case.short) != null);
        try std.testing.expect(std.mem.indexOf(u8, bounded, "  idle 250 ms") != null);
        try std.testing.expect(bounded.len - "\r\x1b[K".len < 60);

        st.consume_limits = null;
        const unbounded = try st.progressLine(&buf, st.started, 80);
        try std.testing.expect(std.mem.indexOf(u8, unbounded, case.short) != null);
        try std.testing.expect(unbounded.len - "\r\x1b[K".len < 60);
    }
}

test "throughput status still fits when a record arrives on a narrow terminal" {
    var buf: [256]u8 = undefined;
    const narrow = try Stats.throughputLine(&buf, 60, false, "orders", "1", "1", "23 B", "  offset 0", 12.7);
    try std.testing.expectEqualStrings("\r\x1b[Korders       1 msgs       1 msg/s        23 B/s  12.7s", narrow);
    try std.testing.expect(narrow.len - 4 < 60);
}

test "throughput after the first record fits before and after shrinking from 120 to 60 columns" {
    var before_buf: [256]u8 = undefined;
    var after_buf: [256]u8 = undefined;
    const before = try Stats.throughputLine(&before_buf, 120, false, "orders", "1", "1", "23 B", "  offset 0", 12.7);
    const after = try Stats.throughputLine(&after_buf, 60, false, "orders", "1", "0", "13 B", "  offset 0", 13.2);
    try std.testing.expectEqualStrings("\r\x1b[Korders       1 msgs       1 msg/s        23 B/s  12.7s", before);
    try std.testing.expectEqualStrings("\r\x1b[Korders       1 msgs       0 msg/s        13 B/s  13.2s", after);
    try std.testing.expect(before.len - "\r\x1b[K".len < 60);
    try std.testing.expect(after.len - "\r\x1b[K".len < 60);
}

test "throughput drops padding before rates and elapsed time" {
    var buf: [256]u8 = undefined;
    const compact = try Stats.throughputLine(&buf, 120, false, "project-production-events", "1", "1", "23 B", "  offset 0", 12.7);
    try std.testing.expectEqualStrings("\r\x1b[Kproject-production-events  1 msgs  1 msg/s  23 B/s  12.7s", compact);
    try std.testing.expect(compact.len - "\r\x1b[K".len < 60);
}

test "throughput ellipsizes a long topic before dropping rates and elapsed time" {
    var buf: [256]u8 = undefined;
    const compact = try Stats.throughputLine(&buf, 120, false, "project-production-orders-fulfillment-events", "1", "1", "23 B", "  offset 0", 12.7);
    try std.testing.expectEqualStrings("\r\x1b[Kproject-production-order...  1 msgs  1 msg/s  23 B/s  12.7s", compact);
    try std.testing.expect(compact.len - "\r\x1b[K".len < 60);
}

test "consume progress shows record cap and exit condition" {
    var st = Stats.init(std.testing.io, "events", false);
    defer st.deinit();
    st.waiting = .latest;
    st.consume_limits = .{ .max_records = 1, .idle_ms = null, .follow = false, .default_idle = false };
    var buf: [384]u8 = undefined;
    var text = try st.progressLine(&buf, st.started, 100);
    try std.testing.expect(std.mem.indexOf(u8, text, "waiting for 1 record  -o start  no idle timeout") != null);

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
    try std.testing.expect(std.mem.indexOf(u8, text, "2 msgs  idle 5000 ms") != null);
    try std.testing.expect(text.len - "\r\x1b[K".len < 60);
    try std.testing.expect(std.mem.indexOf(u8, text, "...  2 msgs  idle 5000 ms  0 msg/s  0 B/s  0.0s") != null);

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

test "throughput sparkline scales history and evicts its oldest sample" {
    var history: RateHistory = .{};
    var buf: [RateHistory.capacity * 3]u8 = undefined;
    try std.testing.expectEqualStrings("", history.text(&buf).text);
    history.add(0);
    history.add(0);
    try std.testing.expectEqualStrings("▁▁", history.text(&buf).text);
    history = .{};
    history.add(10);
    history.add(10);
    try std.testing.expectEqualStrings("██", history.text(&buf).text);
    history = .{};
    for (0..RateHistory.capacity) |n| history.add(@floatFromInt(n));
    const ramp = history.text(&buf);
    try std.testing.expectEqualStrings("▁▂▃▄▅▆▇█", ramp.text);
    try std.testing.expectEqual(RateHistory.capacity, ramp.cells);
    history.add(70);
    try std.testing.expectEqualStrings("▁▁▁▁▁▁▁█", history.text(&buf).text);
    for (0..RateHistory.capacity) |_| history.add(7);
    try std.testing.expectEqualStrings("████████", history.text(&buf).text);
}

test "bounded progress formats the bar and ETA only when remaining time is known" {
    var buf: [64]u8 = undefined;
    const cases = [_]struct { records: u64, max: u64, rate: f64, expected: []const u8 }{
        .{ .records = 0, .max = 100, .rate = 0, .expected = "░░░░░░ 0%" },
        .{ .records = 42, .max = 100, .rate = 5, .expected = "██░░░░ 42% ETA 12s" },
        .{ .records = 35, .max = 100, .rate = 1, .expected = "██░░░░ 35% ETA 1m05s" },
        .{ .records = 1, .max = 1, .rate = 5, .expected = "██████ 100%" },
        .{ .records = 0, .max = 0, .rate = 0, .expected = "██████ 100%" },
        .{ .records = 1, .max = 2, .rate = 0, .expected = "███░░░ 50%" },
    };
    for (cases) |case| {
        var w: std.Io.Writer = .fixed(&buf);
        try writeProgress(&w, case.records, case.max, case.rate);
        try std.testing.expectEqualStrings(case.expected, w.buffered());
    }
    var short: std.Io.Writer = .fixed(buf[0..2]);
    try std.testing.expectError(error.WriteFailed, writeProgress(&short, 1, 2, 0));
}

test "consume live status fits both decorations at 80 columns and drops them when narrow" {
    var st = Stats.init(std.testing.io, "orders", false);
    defer st.deinit();
    st.consume_limits = .{ .max_records = 100, .idle_ms = null, .follow = false, .default_idle = false };
    var buf: [384]u8 = undefined;
    st.add(1, 4);
    const first_tick = st.started.addDuration(.fromMilliseconds(250));
    const first = try st.progressLine(&buf, first_tick, 80);
    try std.testing.expect(std.mem.endsWith(u8, first, "░░░░░░ 1% ETA 25s  █"));
    const idle_tick = first_tick.addDuration(.fromMilliseconds(250));
    const idle = try st.progressLine(&buf, idle_tick, 80);
    try std.testing.expect(std.mem.endsWith(u8, idle, "░░░░░░ 1%  █▁"));
    const narrow = try st.progressLine(&buf, idle_tick, 14);
    try std.testing.expectEqualStrings("\r\x1b[K1 of 100 msgs", narrow);

    st.consume_limits.?.max_records = null;
    const unbounded = try st.progressLine(&buf, idle_tick, 80);
    try std.testing.expect(std.mem.indexOf(u8, unbounded, "msg/s") != null);
    try std.testing.expect(std.mem.endsWith(u8, unbounded, "  █▁"));
    try std.testing.expect(std.mem.indexOfScalar(u8, unbounded, '%') == null);
}

test "sticky status reserves and clears the bottom row without moving the output cursor" {
    var st = Stats.init(std.testing.io, "orders", true);
    defer st.deinit();
    st.clear_before_output = true;
    var buf: [128]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try st.drawLive(&w, 24, 24, "\r\x1b[Kstatus");
    try std.testing.expectEqualStrings("\r\n\x1b[A\x1b7\x1b[1;23r\x1b8\x1b7\x1b[24;1H\x1b[2Kstatus\x1b8", w.buffered());
    st.beforeOutput();
    try std.testing.expect(st.shown);

    w = .fixed(&buf);
    try st.drawLive(&w, 24, 24, "\r\x1b[Kupdated");
    try std.testing.expectEqualStrings("\x1b7\x1b[24;1H\x1b[2Kupdated\x1b8", w.buffered());
    w = .fixed(&buf);
    try st.drawLive(&w, 30, 30, "\r\x1b[Kresized");
    try std.testing.expectEqualStrings("\x1b7\x1b[r\x1b[24;1H\x1b[2K\x1b8\r\n\x1b[A\x1b7\x1b[1;29r\x1b8\x1b7\x1b[30;1H\x1b[2Kresized\x1b8", w.buffered());

    w = .fixed(&buf);
    st.clearLineAt(&w, null);
    st.clearLineAt(&w, null);
    try std.testing.expectEqualStrings("\x1b7\x1b[r\x1b[30;1H\x1b[2K\x1b8", w.buffered());
    try std.testing.expectEqual(@as(?u16, null), st.sticky_rows);
    try std.testing.expect(!st.shown);
}

test "sticky status falls back to the inline status in a short terminal" {
    var st = Stats.init(std.testing.io, "orders", true);
    defer st.deinit();
    var buf: [64]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try st.drawLive(&w, 4, 4, "\r\x1b[Kstatus");

    w = .fixed(&buf);
    try st.drawLive(&w, null, 3, "\r\x1b[Kshort");
    try std.testing.expectEqualStrings("\x1b7\x1b[r\x1b8\r\x1b[Kshort", w.buffered());
    try std.testing.expectEqual(@as(?u16, null), st.sticky_rows);
    st.clearLineAt(&w, null);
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
