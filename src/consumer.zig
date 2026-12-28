const std = @import("std");
const client = @import("client.zig");
const config = @import("config.zig");
const protocol = @import("protocol.zig");
const stats = @import("stats.zig");
const term = @import("term.zig");
const transport = @import("transport.zig");
const json = @import("json.zig");
const format_mod = @import("format.zig");
const Regex = @import("topic_regex.zig").Regex;

const Encoder = protocol.Encoder;
const Decoder = protocol.Decoder;
const round_arena_retain_limit: usize = 16 << 20;
const default_follow_metadata_ms = 30_000;
const preferred_replica_cooldown_ms = 30_000;
const preferred_replica_ttl_ms = 300_000;

pub const GroupProtocol = config.GroupProtocol;

pub const Options = struct {
    pub const Start = enum { earliest, latest, offset, relative, time };
    topic: []const u8 = "",
    topics: []const []const u8 = &.{},
    topic_regex: ?[]const u8 = null,
    group: ?[]const u8 = null,
    group_protocol: GroupProtocol = .consumer,
    group_instance_id: ?[]const u8 = null,
    isolation: protocol.Isolation = .read_committed,
    follow: bool = false,
    fetch_wait_ms: ?u64 = null,
    fetch_idle_deadline: ?std.Io.Timestamp = null,
    fetch_topic_id: ?[16]u8 = null,
    start: Start = .latest,
    offset: i64 = 0,
    partition: ?i32 = null,
    max_records: ?u64 = null,
    idle_ms: ?u64 = null,
    /// Record output shape; `auto` sniffs keys/headers like the producer.
    format: format_mod.Format = .auto,
    controls: ?*LiveControls = null,
    stats: ?*stats.Stats = null,
    diagnostics: ?*Diagnostics = null,
    /// Set asynchronously (e.g. by a SIGINT handler) to stop after the
    /// current fetch round.
    stop: ?*const std.atomic.Value(bool) = null,
    /// Polled between fetch rounds so a closed downstream pipe stops the
    /// consumer even when no new records arrive to trigger a write error.
    sink_closed: ?*const fn () bool = null,
    /// Colorize record output (keys, headers, JSON syntax) for a terminal.
    color: bool = false,
};

pub const LiveControls = struct {
    input: *term.LiveInput,
    format: format_mod.Format,
    stdout_tty: bool,
    paused: bool = false,

    fn poll(controls: *LiveControls, display: ?*stats.Stats) bool {
        var buf: [32]u8 = undefined;
        for (controls.input.read(&buf)) |key| {
            switch (key) {
                'h' => if (display) |s| s.toggleHeatstrip(),
                'f' => if (controls.stdout_tty) {
                    controls.format = switch (controls.format) {
                        .value => .tsv,
                        .tsv => .json,
                        .json, .auto, .csv => .value,
                    };
                    if (display) |s| s.clearLine();
                    std.debug.print("kite: format {s}\n", .{@tagName(controls.format)});
                },
                'p' => {
                    controls.paused = !controls.paused;
                    if (display) |s| {
                        s.paused = controls.paused;
                        s.clearLine();
                    }
                    std.debug.print("kite: {s}\n", .{if (controls.paused) "paused" else "resumed"});
                },
                else => {},
            }
        }
        return controls.paused;
    }
};

pub const Diagnostics = struct {
    assignment_seen: bool = false,
    saved: bool = false,
    saved_offsets_reset: bool = false,
    fresh: bool = false,
    pending: bool = false,
    unstable_commit: bool = false,
    hidden_records: bool = false,

    fn summarize(assignment_seen: bool, cursors: []const Cursor) Diagnostics {
        var result: Diagnostics = .{ .assignment_seen = assignment_seen };
        for (cursors) |cursor| {
            if (cursor.awaiting_position) {
                result.pending = true;
            } else {
                switch (cursor.position_source) {
                    .saved => result.saved = true,
                    .saved_reset => result.saved_offsets_reset = true,
                    .fresh => result.fresh = true,
                }
            }
            result.unstable_commit = result.unstable_commit or cursor.unstable_commit;
            result.hidden_records = result.hidden_records or cursor.hidden_records;
        }
        return result;
    }

    fn waitingHint(d: Diagnostics, start: Options.Start) stats.Stats.Waiting {
        if (!d.assignment_seen) return .group_assignment;
        if (d.pending) return if (d.unstable_commit) .group_unstable else .group_resolving;
        if (d.saved_offsets_reset) return .group_reset;
        if (d.saved and d.fresh) return if (start == .earliest) .group_mixed_earliest else .group_mixed_latest;
        if (d.saved) return .group_saved;
        if (d.fresh) return if (start == .earliest) .group_fresh_earliest else .group_fresh_latest;
        return .group_empty;
    }
};

pub const Error = error{
    PartitionNotFound,
    FetchFailed,
    /// `--offset` outside the partition's [earliest, latest] range; detail in
    /// `Client.errDetail()`.
    OffsetOutOfRange,
};

pub const Cursor = struct {
    topic: []const u8 = "",
    topic_id: [16]u8 = @splat(0),
    pidx: i32,
    leader: i32,
    preferred_read_replica: i32 = -1,
    preferred_read_replica_expires: ?std.Io.Timestamp = null,
    preferred_replica_cooldown_until: ?std.Io.Timestamp = null,
    offset: i64,
    emitted: i64 = -1,
    committed: i64 = -1,
    leader_epoch: i32 = -1,
    position_epoch: i32 = -1,
    emitted_epoch: i32 = -1,
    validate_position: bool = false,
    leader_stale: bool = false,
    topic_id_stale: bool = false,
    awaiting_position: bool = false,
    offsets_fetched: bool = false,
    position_attempted: bool = false,
    position_source: enum { fresh, saved, saved_reset } = .fresh,
    unstable_commit: bool = false,
    hidden_records: bool = false,
    initial_fetch_pending: bool = false,
    discovery_fetch_pending: bool = false,
    empty_fetch_only: bool = false,
    fetch_recovery_deadline: ?std.Io.Timestamp = null,
    fetch_round: usize = 0,

    fn fetchNode(cursor: Cursor, c: *const client.Client, now: std.Io.Timestamp) i32 {
        const expires = cursor.preferred_read_replica_expires orelse return cursor.leader;
        if (now.nanoseconds >= expires.nanoseconds or cursor.inReplicaCooldown(now)) return cursor.leader;
        const replica = cursor.preferred_read_replica;
        return if (replica >= 0 and c.brokers.contains(replica)) replica else cursor.leader;
    }

    fn inReplicaCooldown(cursor: Cursor, now: std.Io.Timestamp) bool {
        const until = cursor.preferred_replica_cooldown_until orelse return false;
        return now.nanoseconds < until.nanoseconds;
    }

    fn clearPreferredReplica(cursor: *Cursor) void {
        cursor.preferred_read_replica = -1;
        cursor.preferred_read_replica_expires = null;
    }

    fn failPreferredReplica(cursor: *Cursor, node: i32, c: *const client.Client) bool {
        if (cursor.preferred_read_replica < 0 or cursor.preferred_read_replica != node) return false;
        cursor.clearPreferredReplica();
        if (cursor.leader == node) return false;
        cursor.preferred_replica_cooldown_until = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(preferred_replica_cooldown_ms));
        return true;
    }

    fn updateLeader(cursor: *Cursor, c: *client.Client) void {
        const part = c.partitionInfo(cursor.pidx) orelse {
            cursor.leader = -1;
            cursor.clearPreferredReplica();
            return;
        };
        if (cursor.leader != part.leader or cursor.leader_epoch != part.epoch) {
            cursor.validate_position = cursor.position_epoch >= 0;
            cursor.clearPreferredReplica();
        }
        if (!c.brokers.contains(cursor.preferred_read_replica)) cursor.clearPreferredReplica();
        cursor.leader = part.leader;
        cursor.leader_epoch = part.epoch;
    }

    fn fetchSucceeded(cursor: *Cursor) void {
        cursor.fetch_recovery_deadline = null;
    }

    fn offsetResetStart(cursor: *const Cursor, start: Options.Start) ?Options.Start {
        if (cursor.discovery_fetch_pending) return .earliest;
        return switch (start) {
            .offset => null,
            .relative, .time => .earliest,
            .earliest, .latest => start,
        };
    }
};

const ListPart = struct {
    pidx: i32,
    cursor: *Cursor,
};

test "group guidance uses current assignment and original offset sources" {
    var cursors = [_]Cursor{
        .{ .pidx = 0, .leader = 1, .offset = 7, .position_source = .saved },
        .{ .pidx = 1, .leader = 1, .offset = 3, .committed = 3 },
        .{ .pidx = 2, .leader = 1, .offset = -1, .awaiting_position = true, .unstable_commit = true },
    };
    const summarize = Diagnostics.summarize;
    const expect = std.testing.expectEqual;
    try expect(.group_assignment, summarize(false, &.{}).waitingHint(.earliest));
    try expect(.group_empty, summarize(true, &.{}).waitingHint(.earliest));
    try expect(.group_saved, summarize(true, cursors[0..1]).waitingHint(.earliest));
    try expect(.group_fresh_earliest, summarize(true, cursors[1..2]).waitingHint(.earliest));
    try expect(.group_mixed_latest, summarize(true, cursors[0..2]).waitingHint(.latest));
    try expect(.group_unstable, summarize(true, &cursors).waitingHint(.latest));
    cursors[2].unstable_commit = false;
    try expect(.group_resolving, summarize(true, &cursors).waitingHint(.latest));
}

const FetchPart = struct {
    pidx: i32,
    cursor: *Cursor,
};

// Metadata, backoff and the zero-wait retry share one grace period. Anchor
// it to the last record so another failed request cannot restart the clock.
fn idleRecoveryDeadline(last_record: std.Io.Timestamp, idle: u64) std.Io.Timestamp {
    const deadline = last_record.addDuration(.fromMilliseconds(@intCast(idle)));
    return deadline.addDuration(.fromMilliseconds(@intCast(@min(idle, 1000))));
}

pub fn run(c: *client.Client, opts: Options, out: *std.Io.Writer) !u64 {
    if (opts.group != null) return runGroup(c, opts, out);
    const discover = opts.follow and opts.partition == null;
    const metadata_ms = if (opts.follow) followMetadataInterval(c.env) else 0;
    const original_id = c.topic_id;
    var cursors: std.ArrayList(Cursor) = .empty;
    defer cursors.deinit(c.alloc);
    defer if (opts.diagnostics) |d| {
        d.* = Diagnostics.summarize(false, cursors.items);
    };
    for (c.partitions.items) |p| {
        if (opts.partition) |wanted| if (wanted != p.index) continue;
        try cursors.append(c.alloc, .{
            .pidx = p.index,
            .leader = p.leader,
            .leader_epoch = p.epoch,
            .offset = if (opts.start == .offset) opts.offset else -1,
        });
        if (opts.stats) |s| s.notePartitionLag(p.index, null);
    }
    if (cursors.items.len == 0) return error.PartitionNotFound;

    var round_arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer round_arena.deinit();
    var round_alloc = round_arena.allocator();

    if (opts.start != .offset) {
        try resolveStart(c, &round_arena, cursors.items, opts);
        if (discover and c.partitions.items.len > cursors.items.len)
            try reconcileFollowCursors(c.alloc, round_alloc, &cursors, c.partitions.items);
    }

    var scratch: std.Io.Writer.Allocating = .init(c.alloc);
    defer scratch.deinit();
    var sessions: FetchSessions = .{};
    defer sessions.deinit(c.alloc);

    var count: u64 = 0;
    var last_record = std.Io.Timestamp.now(c.io, .awake);
    var last_metadata_refresh = last_record;
    var retry: client.Retry = .{};
    var fetch_round: usize = 0;
    fetch_loop: while (true) {
        if (opts.stop) |flag| if (flag.load(.acquire)) break;
        try c.checkCommandDeadline();
        if (opts.max_records) |max| if (count >= max) break;
        if (opts.sink_closed) |closed| if (closed()) return error.WriteFailed;
        if (opts.controls) |controls| if (controls.poll(opts.stats)) {
            last_record = .now(c.io, .awake);
            if (opts.stats) |s| s.maybeRender();
            c.sleep(50);
            continue;
        };
        if (opts.idle_ms) |idle| {
            if (retry.started == null and last_record.durationTo(.now(c.io, .awake)).toMilliseconds() >= idle) break;
        }

        _ = round_arena.reset(.{ .retain_with_limit = round_arena_retain_limit });
        round_alloc = round_arena.allocator();
        if (opts.follow and last_metadata_refresh.durationTo(.now(c.io, .awake)).toMilliseconds() >= metadata_ms) {
            if (discover) {
                try refreshFollowMetadata(c, round_alloc, opts.topic, &cursors);
            } else {
                refreshLeaders(c, opts.topic, cursors.items);
            }
            last_metadata_refresh = .now(c.io, .awake);
        }
        if (opts.follow and !std.mem.eql(u8, &original_id, &c.topic_id)) {
            c.setErr("topic '{s}' was recreated, restart with -o start to read the new topic from the beginning", .{opts.topic});
            return error.FetchFailed;
        }
        var progress = false;
        var failed_leader: ?i32 = null;
        var idle_reached = false;
        const routing_time = std.Io.Timestamp.now(c.io, .awake);
        var remaining_brokers: std.AutoHashMapUnmanaged(i32, void) = .empty;
        for (cursors.items) |cursor| try remaining_brokers.put(round_alloc, cursor.fetchNode(c, routing_time), {});
        broker_loop: for (cursors.items) |*cursor| {
            const node = cursor.fetchNode(c, routing_time);
            if (!remaining_brokers.remove(node)) continue;

            var parts: std.ArrayListUnmanaged(FetchPart) = .empty;
            for (cursors.items) |*candidate|
                if (candidate.fetchNode(c, routing_time) == node)
                    try parts.append(round_alloc, .{ .pidx = candidate.pidx, .cursor = candidate });
            if (parts.items.len > 1) std.mem.rotate(FetchPart, parts.items, fetch_round % parts.items.len);

            var fetch_opts = opts;
            if (opts.follow and !std.mem.allEqual(u8, &original_id, 0))
                fetch_opts.fetch_topic_id = original_id;
            if (opts.idle_ms) |idle| {
                // Give refreshed leaders a chance to deliver already queued
                // records even when the previous round used up the deadline.
                if (retry.started != null) {
                    fetch_opts.fetch_wait_ms = 0;
                    fetch_opts.fetch_idle_deadline = idleRecoveryDeadline(last_record, idle);
                } else {
                    fetch_opts.fetch_idle_deadline = last_record.addDuration(.fromMilliseconds(@intCast(idle)));
                    // Check all leaders for queued records before long-polling.
                    if (remaining_brokers.count() != 0) fetch_opts.fetch_wait_ms = 0;
                }
            }
            var leader_progress = false;
            fetchLeaderLegacy(c, &sessions, round_alloc, fetch_opts, node, parts.items, out, &scratch, &count, &leader_progress) catch |err| switch (err) {
                error.FetchIdleExpired, error.FetchTimedOut => {
                    // A silent broker may have lost leadership during the
                    // request. Check the new route once without long-polling.
                    if (err == error.FetchTimedOut and failed_leader == null and retry.started == null) {
                        const saved_deadline = c.group_deadline;
                        defer c.group_deadline = saved_deadline;
                        c.group_deadline = idleRecoveryDeadline(last_record, opts.idle_ms.?);
                        refreshLeaders(c, opts.topic, cursors.items);
                        for (parts.items) |part| {
                            const route = part.cursor.fetchNode(c, .now(c.io, .awake));
                            if (route >= 0 and route != node) {
                                try out.flush();
                                retry.started = .now(c.io, .awake);
                                continue :fetch_loop;
                            }
                        }
                    }
                    idle_reached = true;
                    break :broker_loop;
                },
                error.RetryFetch => {
                    failed_leader = node;
                },
                else => {
                    if (err != error.WriteFailed) out.flush() catch {};
                    return err;
                },
            };
            if (leader_progress) {
                progress = true;
                last_record = .now(c.io, .awake);
            }
            if (opts.max_records) |max| if (count >= max) break;
            if (remaining_brokers.count() != 0) {
                if (opts.controls) |controls| if (controls.poll(opts.stats)) break :broker_loop;
            }
        }
        fetch_round +%= 1;
        remaining_brokers.deinit(round_alloc);
        try out.flush();
        if (opts.stats) |s| s.maybeRender();
        if (idle_reached and !progress and failed_leader == null) break;
        if (opts.max_records) |max| if (count >= max) break;
        if (failed_leader) |node| {
            const saved_deadline = c.group_deadline;
            defer c.group_deadline = saved_deadline;
            if (opts.idle_ms) |idle| {
                const deadline = idleRecoveryDeadline(last_record, idle);
                const started = retry.started orelse std.Io.Timestamp.now(c.io, .awake);
                if (started.durationTo(deadline).toMilliseconds() < 30000) c.group_deadline = deadline;
            }
            if (opts.idle_ms != null and retry.started == null) {
                // With short idle windows the initial backoff alone can use
                // the entire recovery allowance.
                retry.started = .now(c.io, .awake);
            } else if (!retry.pause(c)) {
                if (c.commandDeadlineExpired()) return error.CommandDeadlineExceeded;
                if (c.group_deadline != null) break;
                c.setErr("fetch to broker {d}: recovery timed out after 30s", .{node});
                return error.FetchFailed;
            }
            if (discover) {
                try refreshFollowMetadata(c, round_alloc, opts.topic, &cursors);
                last_metadata_refresh = .now(c.io, .awake);
            } else {
                refreshLeaders(c, opts.topic, cursors.items);
            }
        } else {
            retry = .{};
        }
    }
    sessions.close(c, opts);
    return count;
}

fn followMetadataInterval(env: *const std.process.Environ.Map) i64 {
    const raw = env.get("KITE_FOLLOW_METADATA_MS") orelse return default_follow_metadata_ms;
    const ms = std.fmt.parseInt(i64, raw, 10) catch return default_follow_metadata_ms;
    return if (ms > 0) ms else default_follow_metadata_ms;
}

fn refreshFollowMetadata(c: *client.Client, scratch: std.mem.Allocator, topic: []const u8, cursors: *std.ArrayList(Cursor)) !void {
    c.refreshMetadata(topic) catch return;
    try reconcileFollowCursors(c.alloc, scratch, cursors, c.partitions.items);
    for (cursors.items) |*cursor| cursor.updateLeader(c);
}

fn reconcileFollowCursors(
    alloc: std.mem.Allocator,
    scratch: std.mem.Allocator,
    cursors: *std.ArrayList(Cursor),
    partitions: []const client.Partition,
) !void {
    var indices: std.AutoHashMapUnmanaged(i32, usize) = .empty;
    defer indices.deinit(scratch);
    for (cursors.items, 0..) |*cursor, i| {
        try indices.put(scratch, cursor.pidx, i);
        cursor.leader = -1;
    }
    for (partitions) |p| {
        const entry = try indices.getOrPut(scratch, p.index);
        if (!entry.found_existing) {
            entry.value_ptr.* = cursors.items.len;
            try cursors.append(alloc, .{
                .pidx = p.index,
                .leader = p.leader,
                .offset = 0,
                .discovery_fetch_pending = true,
            });
        } else {
            cursors.items[entry.value_ptr.*].leader = p.leader;
        }
    }
}

test "follow metadata adds new partitions at zero and preserves current offsets" {
    const alloc = std.testing.allocator;
    var cursors: std.ArrayList(Cursor) = .empty;
    defer cursors.deinit(alloc);
    try cursors.append(alloc, .{ .pidx = 0, .leader = 1, .offset = 42 });
    const expanded: []const client.Partition = &.{
        .{ .index = 2, .leader = 3 },
        .{ .index = 0, .leader = 2 },
        .{ .index = 1, .leader = 1 },
    };

    try reconcileFollowCursors(alloc, alloc, &cursors, expanded);
    try std.testing.expectEqualSlices(Cursor, &.{
        .{ .pidx = 0, .leader = 2, .offset = 42 },
        .{ .pidx = 2, .leader = 3, .offset = 0, .discovery_fetch_pending = true },
        .{ .pidx = 1, .leader = 1, .offset = 0, .discovery_fetch_pending = true },
    }, cursors.items);

    cursors.items[1].offset = 5;
    cursors.items[1].discovery_fetch_pending = false;
    try reconcileFollowCursors(alloc, alloc, &cursors, expanded[0..2]);
    try std.testing.expectEqualSlices(Cursor, &.{
        .{ .pidx = 0, .leader = 2, .offset = 42 },
        .{ .pidx = 2, .leader = 3, .offset = 5 },
        .{ .pidx = 1, .leader = -1, .offset = 0, .discovery_fetch_pending = true },
    }, cursors.items);
}

test "retention before the first discovered fetch resets to earliest regardless of start" {
    var cursor: Cursor = .{ .pidx = 1, .leader = 1, .offset = 0, .discovery_fetch_pending = true };
    for ([_]Options.Start{ .earliest, .latest, .offset }) |start|
        try std.testing.expectEqual(@as(?Options.Start, .earliest), cursor.offsetResetStart(start));

    cursor.discovery_fetch_pending = false;
    try std.testing.expectEqual(@as(?Options.Start, .latest), cursor.offsetResetStart(.latest));
    try std.testing.expectEqual(@as(?Options.Start, null), cursor.offsetResetStart(.offset));
}

const group_rebalance_timeout_ms = 30000;
const group_session_assumed_ms = 45000;
const classic_heartbeat_interval_ms = 3000;
const group_rpc_min_timeout_ms = 1000;
const heartbeat_min_timeout_ms = 50;
const heartbeat_slack_ms = 100;

fn heartbeatSlack(interval: u64) u64 {
    return @min(heartbeat_slack_ms, interval / 4);
}

fn heartbeatBaseTimeoutMs(interval: u64) u64 {
    if (interval >= group_rpc_min_timeout_ms) return interval -| heartbeatSlack(interval);
    return @max(heartbeat_min_timeout_ms, interval * 2);
}

fn heartbeatTimeoutMs(interval: u64, timeouts: u8) u64 {
    const base = heartbeatBaseTimeoutMs(interval);
    const shift: u6 = @intCast(@min(timeouts, 10));
    return @min(group_session_assumed_ms / 2, base << shift);
}

const GroupSession = struct {
    c: *client.Client,
    opts: Options,
    member: [32]u8,
    classic: bool = false,
    classic_joining: bool = false,
    classic_member: ?[]const u8 = null,
    classic_topics: []const client.Client.TopicInfo = &.{},
    classic_subscription_marker: bool = false,
    regex: ?Regex = null,
    last_regex_refresh: std.Io.Timestamp = .zero,
    topic_names: std.AutoHashMapUnmanaged([16]u8, []const u8) = .empty,
    epoch: i32 = 0,
    interval: u64 = 5000,
    revoke_commit_timeout_ms: u64 = group_rebalance_timeout_ms,
    owned: std.ArrayList(Cursor) = .empty,
    fetch_sessions: FetchSessions = .{},
    startup_deadline: ?std.Io.Timestamp = null,
    startup_paused_at: ?std.Io.Timestamp = null,
    assignment_seen: bool = false,
    positions_pending_initial: bool = false,
    position_index: usize = 0,
    position_fetch_due: bool = false,
    joined_once: bool = false,
    heartbeat_due: bool = true,
    hook_paused: bool = false,
    hook_timeouts: u32 = 0,
    hb_timeouts: u8 = 0,
    in_flight_hb: ?client.Client.InFlightHeartbeat = null,
    pending_beat: ?PendingHeartbeat = null,
    pending_error: ?anyerror = null,
    last_heartbeat: std.Io.Timestamp,
    last_record: std.Io.Timestamp,
    last_commit: ?std.Io.Timestamp = null,
    stale_retries: u8 = 0,
    attempt_started: std.Io.Timestamp = .zero,
    recovery_deadline: ?std.Io.Timestamp = null,
    commit_recovery_deadline: ?std.Io.Timestamp = null,
    last_recovery_warning: ?std.Io.Timestamp = null,
    uncommitted_loss: ?anyerror = null,
    lost_commits: std.ArrayList(LostCommit) = .empty,
    lost_commits_overflow: bool = false,

    const LostCommit = struct {
        topic_id: [16]u8 = @splat(0),
        pidx: i32,
        offset: i64,
    };

    fn render(s: *const GroupSession) void {
        const display = s.opts.stats orelse return;
        if (!display.live) return;
        if (display.records == 0) {
            const hint = Diagnostics.summarize(s.assignment_seen, s.owned.items).waitingHint(s.opts.start);
            display.renderWaiting(hint);
        } else {
            display.maybeRender();
        }
    }

    fn beginAttempt(s: *GroupSession) void {
        s.attempt_started = std.Io.Timestamp.now(s.c.io, .awake);
        const timeout = @max(group_rpc_min_timeout_ms, s.interval -| heartbeatSlack(s.interval));
        s.c.group_deadline = s.attempt_started.addDuration(.fromMilliseconds(@intCast(timeout)));
    }

    fn beginHeartbeatAttempt(s: *GroupSession) void {
        s.attempt_started = std.Io.Timestamp.now(s.c.io, .awake);
        const timeout = if (s.epoch == 0)
            @max(group_rpc_min_timeout_ms, heartbeatTimeoutMs(s.interval, s.hb_timeouts))
        else
            heartbeatTimeoutMs(s.interval, s.hb_timeouts);
        s.c.group_deadline = s.attempt_started.addDuration(.fromMilliseconds(@intCast(timeout)));
        if (s.startup_paused_at == null) if (s.startup_deadline) |deadline| s.capDeadline(deadline);
    }

    fn beginRound(s: *GroupSession) void {
        s.beginAttempt();
        if (s.startup_paused_at == null) {
            if (!s.opts.follow) if (s.recoveryDeadline()) |deadline| s.capDeadline(deadline);
            if (s.startup_deadline) |deadline| s.capDeadline(deadline);
        }
    }

    fn capDeadline(s: *GroupSession, deadline: std.Io.Timestamp) void {
        if (deadline.nanoseconds < s.c.group_deadline.?.nanoseconds) s.c.group_deadline = deadline;
    }

    fn startRecovery(s: *GroupSession) void {
        if (s.recovery_deadline == null) s.recovery_deadline = s.last_heartbeat.addDuration(.fromMilliseconds(@intCast(group_session_assumed_ms -| s.interval)));
    }

    fn startFetchRecovery(s: *GroupSession, cursor: *Cursor) void {
        if (cursor.fetch_recovery_deadline == null) cursor.fetch_recovery_deadline = s.attempt_started.addDuration(.fromMilliseconds(group_session_assumed_ms));
    }

    fn applyFetchOutcomes(s: *GroupSession, parts: []const FetchPart, outcomes: []const FetchOutcome) bool {
        var failed = false;
        for (parts, outcomes) |part, outcome| {
            switch (outcome) {
                .retry, .unknown_topic_id => {
                    part.cursor.leader_stale = true;
                    s.startFetchRecovery(part.cursor);
                    failed = true;
                },
                .success, .unchanged, .offset_reset => {
                    if (outcome == .success) part.cursor.initial_fetch_pending = false;
                    part.cursor.fetchSucceeded();
                },
                .throttled => {},
            }
        }
        return failed;
    }

    fn recoveryDeadline(s: *GroupSession) ?std.Io.Timestamp {
        var deadline = s.commit_recovery_deadline;
        if (s.recovery_deadline) |next| if (deadline == null or next.nanoseconds < deadline.?.nanoseconds) {
            deadline = next;
        };
        for (s.owned.items) |cursor| if (cursor.fetch_recovery_deadline) |next| {
            if (deadline == null or next.nanoseconds < deadline.?.nanoseconds) deadline = next;
        };
        return deadline;
    }

    fn heartbeatSucceeded(s: *GroupSession) void {
        s.recovery_deadline = null;
        if (s.opts.stats) |display| {
            if (s.assignment_seen and !s.heartbeat_due) display.setRebalanceState(.stable);
        }
    }

    fn idleDeadline(s: *GroupSession) ?std.Io.Timestamp {
        const idle = s.opts.idle_ms orelse return null;
        if (s.startup_deadline != null) return null;
        return s.last_record.addDuration(.fromNanoseconds(@as(i96, idle) * std.time.ns_per_ms));
    }

    fn idleExpired(s: *GroupSession, now: std.Io.Timestamp) bool {
        const deadline = s.idleDeadline() orelse return false;
        return now.nanoseconds >= deadline.nanoseconds;
    }

    fn extendStartup(s: *GroupSession, elapsed: std.Io.Duration) void {
        const deadline = s.startup_deadline orelse return;
        s.startup_deadline = deadline.addDuration(elapsed);
        if (s.recovery_deadline) |d| s.recovery_deadline = d.addDuration(elapsed);
        if (s.commit_recovery_deadline) |d| s.commit_recovery_deadline = d.addDuration(elapsed);
        for (s.owned.items) |*cursor| {
            if (cursor.fetch_recovery_deadline) |d| cursor.fetch_recovery_deadline = d.addDuration(elapsed);
        }
    }

    fn startupOutputStarted(s: *GroupSession) ?std.Io.Timestamp {
        return if (s.startup_deadline != null) .now(s.c.io, .awake) else null;
    }

    fn accountStartupPause(s: *GroupSession, now: std.Io.Timestamp, paused: bool) void {
        if (s.startup_paused_at) |at| s.extendStartup(at.durationTo(now));
        s.startup_paused_at = if (paused and s.startup_deadline != null) now else null;
    }

    fn startupOutputFinished(s: *GroupSession, started: ?std.Io.Timestamp) void {
        if (started) |at| s.extendStartup(at.durationTo(.now(s.c.io, .awake)));
    }

    fn flushOutput(s: *GroupSession, out: *std.Io.Writer) !void {
        const started = s.startupOutputStarted();
        defer s.startupOutputFinished(started);
        try out.flush();
    }

    fn finishStartupIfReady(s: *GroupSession, now: std.Io.Timestamp) !void {
        const deadline = s.startup_deadline orelse return;
        const ready = s.assignment_seen and for (s.owned.items) |cursor| {
            if (cursor.initial_fetch_pending or cursor.awaiting_position) break false;
        } else true;
        if (ready) {
            s.startup_deadline = null;
            s.startup_paused_at = null;
            s.last_record = now;
            return;
        }
        if ((s.startup_paused_at orelse now).nanoseconds >= deadline.nanoseconds) {
            s.c.setErr("consumer group: startup timed out waiting for assignment, positions, or first Fetch", .{});
            return error.GroupStartupTimeout;
        }
    }

    fn hasReadyPartition(s: *GroupSession) bool {
        for (s.owned.items) |cursor| if (s.fetchReady(cursor) and !cursor.leader_stale) return true;
        return false;
    }

    fn nextGroupFetch(s: *GroupSession, round: *usize) ?usize {
        const cursors = s.owned.items;
        for (0..2) |_| {
            for (0..cursors.len) |offset| {
                const i = (round.* +% offset) % cursors.len;
                if (cursors[i].fetch_round == round.* or !s.fetchReady(cursors[i])) continue;
                cursors[i].fetch_round = round.*;
                return i;
            }
            round.* += 1;
        }
        return null;
    }

    fn groupFetchParts(s: *GroupSession, alloc: std.mem.Allocator, selected: usize, round: usize) ![]FetchPart {
        return s.groupFetchPartsAt(alloc, selected, round, .now(s.c.io, .awake));
    }

    fn groupFetchPartsAt(s: *GroupSession, alloc: std.mem.Allocator, selected: usize, round: usize, now: std.Io.Timestamp) ![]FetchPart {
        const cursors = s.owned.items;
        const first = cursors[selected];
        const target = s.fetchTarget(first, now);
        var parts: std.ArrayList(FetchPart) = .empty;
        for (0..cursors.len) |offset| {
            const i = (selected + offset) % cursors.len;
            const cursor = &cursors[i];
            if (i != selected and cursor.fetch_round == round) continue;
            if (cursor.leader_stale or !s.fetchReady(cursor.*) or !sameTopic(cursor.*, first) or
                s.fetchTarget(cursor.*, now).node != target.node) continue;
            try parts.append(alloc, .{ .pidx = cursor.pidx, .cursor = cursor });
            cursor.fetch_round = round;
        }
        return parts.items;
    }

    fn fetchReady(s: *GroupSession, cursor: Cursor) bool {
        return !cursor.awaiting_position and (!s.positions_pending_initial or !cursor.initial_fetch_pending);
    }

    fn fetchTarget(s: *const GroupSession, cursor: Cursor, now: std.Io.Timestamp) FetchTarget {
        if (s.startup_deadline != null) return .{ .node = cursor.leader, .rack_aware = false };
        return .{ .node = cursor.fetchNode(s.c, now) };
    }

    fn checkRecovery(s: *GroupSession) !void {
        const deadline = s.recoveryDeadline() orelse return;
        const now = std.Io.Timestamp.now(s.c.io, .awake);
        if (s.opts.follow) {
            if (s.last_recovery_warning == null or s.last_recovery_warning.?.durationTo(now).toMilliseconds() >= 15000) {
                std.debug.print("kite: warning: consumer group recovery ongoing; retrying (records may replay after rejoining)\n", .{});
                s.last_recovery_warning = now;
            }
            return;
        }
        if ((s.startup_paused_at orelse now).nanoseconds >= deadline.nanoseconds) return s.recoveryFailed();
    }

    fn recoveryFailed(s: *GroupSession) error{FetchFailed} {
        s.c.setErr("consumer group: recovery timed out", .{});
        return error.FetchFailed;
    }

    fn recoverEpoch(s: *GroupSession, err: anyerror) bool {
        const failure = switch (err) {
            error.MetadataFailed, error.MetadataUnavailable => error.GroupDeadlineExceeded,
            else => err,
        };
        switch (failure) {
            error.RebalanceInProgress, error.IllegalGeneration => {
                if (!s.classic) return false;
                s.classic_joining = true;
                s.heartbeat_due = true;
                s.startRecovery();
            },
            error.FencedMemberEpoch, error.UnknownMemberId => {
                if (s.classic) {
                    if (s.classic_member) |id| s.c.alloc.free(id);
                    s.classic_member = null;
                }
                s.recordUncommittedLoss(failure);
                s.rejoin();
            },
            error.GroupDeadlineExceeded => {
                s.heartbeat_due = true;
            },
            error.StaleMemberEpoch => {
                if (s.stale_retries != 0) return false;
                s.stale_retries += 1;
                s.heartbeat_due = true;
            },
            else => return false,
        }
        return true;
    }

    fn abortInFlightHeartbeat(s: *GroupSession) void {
        if (s.in_flight_hb) |*hb| {
            s.c.abortInFlightHeartbeat(hb);
            s.in_flight_hb = null;
        }
    }

    fn hasPendingCommits(s: *const GroupSession) bool {
        for (s.owned.items) |cursor| if (pendingCommit(cursor) != null) return true;
        return false;
    }

    fn recordUncommittedLoss(s: *GroupSession, err: anyerror) void {
        var recorded = false;
        for (s.owned.items) |cursor| {
            if (cursor.empty_fetch_only) continue;
            const offset = pendingCommit(cursor) orelse continue;
            recorded = true;
            var found = false;
            for (s.lost_commits.items) |*item| if (item.pidx == cursor.pidx and std.mem.eql(u8, &item.topic_id, &cursor.topic_id)) {
                if (offset > item.offset) item.offset = offset;
                found = true;
                break;
            };
            if (!found) {
                s.lost_commits.append(s.c.alloc, .{ .topic_id = cursor.topic_id, .pidx = cursor.pidx, .offset = offset }) catch {
                    s.lost_commits_overflow = true;
                };
            }
        }
        if (recorded and s.uncommitted_loss == null) s.uncommitted_loss = err;
    }

    fn recordRevokedUncommittedLoss(s: *GroupSession, assigned: []const Cursor, err: anyerror) void {
        var recorded = false;
        for (s.owned.items) |cursor| {
            if (cursor.empty_fetch_only) continue;
            const offset = pendingCommit(cursor) orelse continue;
            var retained = false;
            for (assigned) |part| if (samePartition(part, cursor)) {
                retained = true;
                break;
            };
            if (retained) continue;
            recorded = true;
            var found = false;
            for (s.lost_commits.items) |*item| if (item.pidx == cursor.pidx and std.mem.eql(u8, &item.topic_id, &cursor.topic_id)) {
                if (offset > item.offset) item.offset = offset;
                found = true;
                break;
            };
            if (!found) {
                s.lost_commits.append(s.c.alloc, .{ .topic_id = cursor.topic_id, .pidx = cursor.pidx, .offset = offset }) catch {
                    s.lost_commits_overflow = true;
                };
            }
        }
        if (recorded and s.uncommitted_loss == null) s.uncommitted_loss = err;
    }

    fn clearCaughtUpLoss(s: *GroupSession, pidx: i32, committed: i64, topic_id: [16]u8) void {
        if (s.uncommitted_loss == null or committed < 0) return;
        var i: usize = 0;
        while (i < s.lost_commits.items.len) {
            const item = s.lost_commits.items[i];
            if (item.pidx == pidx and committed >= item.offset and std.mem.eql(u8, &item.topic_id, &topic_id)) {
                _ = s.lost_commits.swapRemove(i);
            } else {
                i += 1;
            }
        }
        if (s.lost_commits.items.len == 0 and !s.lost_commits_overflow) {
            s.uncommitted_loss = null;
        }
    }

    fn rejoin(s: *GroupSession) void {
        s.recordUncommittedLoss(error.FencedMemberEpoch);
        s.abortInFlightHeartbeat();
        if (s.recovery_deadline == null) s.recovery_deadline = std.Io.Timestamp.now(s.c.io, .awake).addDuration(.fromMilliseconds(group_session_assumed_ms));
        s.owned.clearRetainingCapacity();
        s.commit_recovery_deadline = null;
        s.epoch = 0;
        s.classic_joining = s.classic;
        s.heartbeat_due = true;
        s.assignment_seen = false;
        s.positions_pending_initial = false;
        s.position_index = 0;
        s.position_fetch_due = false;
        s.stale_retries = 0;
        if (s.opts.stats) |display| {
            display.setAssignedPartitions(&.{});
            display.setRebalanceState(.awaiting);
        }
        s.c.vlog("group '{s}': fenced; rejoining", .{s.opts.group.?});
    }

    fn commit(s: *GroupSession, alloc: std.mem.Allocator, force: bool) !void {
        if (!s.hasPendingCommits()) {
            s.commit_recovery_deadline = null;
            return;
        }
        const now = std.Io.Timestamp.now(s.c.io, .awake);
        if (!force) if (s.last_commit) |last| {
            if (last.durationTo(now).toMilliseconds() < s.c.cfg.auto_commit_interval_ms) return;
        };
        const metadata = if (s.classic and s.classic_joining) try s.c.listTopics() else null;
        defer if (metadata) |topics| freeTopicInfo(s.c, topics);
        if (metadata) |topics| s.discardStaleClassicOffsets(topics);
        var by_topic: std.StringArrayHashMapUnmanaged(std.ArrayList(protocol.CommitPartition)) = .empty;
        defer {
            for (by_topic.values()) |*parts| parts.deinit(alloc);
            by_topic.deinit(alloc);
        }
        var count: usize = 0;
        var withheld = false;
        for (s.owned.items) |cursor| {
            if (pendingCommit(cursor)) |offset| {
                if (cursor.topic_id_stale) {
                    withheld = withheld or force;
                    continue;
                }
                const name = s.cursorTopic(cursor);
                if (metadata) |topics| if (classicTopicInfo(topics, name) == null) {
                    withheld = true;
                    continue;
                };
                const entry = try by_topic.getOrPut(alloc, name);
                if (!entry.found_existing) entry.value_ptr.* = .empty;
                try entry.value_ptr.append(alloc, .{ .partition = cursor.pidx, .offset = offset, .leader_epoch = cursor.emitted_epoch });
                count += 1;
            }
        }
        if (count == 0) {
            s.commit_recovery_deadline = null;
            if (withheld) return error.MetadataUnavailable;
            return;
        }
        const topics = try alloc.alloc(protocol.CommitTopic, by_topic.count());
        defer alloc.free(topics);
        for (topics, by_topic.keys(), by_topic.values()) |*topic, name, parts| topic.* = .{ .name = name, .partitions = parts.items };
        s.c.commitGroupOffsets(alloc, .{
            .group = s.opts.group.?,
            .member_id = if (s.classic) s.classic_member orelse "" else &s.member,
            .member_epoch = s.epoch,
            .group_instance_id = s.opts.group_instance_id,
            .topics = topics,
        }) catch |err| {
            if (s.commit_recovery_deadline == null) s.commit_recovery_deadline = s.attempt_started.addDuration(.fromMilliseconds(group_session_assumed_ms));
            return err;
        };
        s.commit_recovery_deadline = null;
        s.last_commit = std.Io.Timestamp.now(s.c.io, .awake);
        for (s.owned.items) |*cursor| if (pendingCommit(cursor.*)) |offset| {
            if (cursor.topic_id_stale or !by_topic.contains(s.cursorTopic(cursor.*))) continue;
            cursor.committed = offset;
            cursor.empty_fetch_only = false;
            s.clearCaughtUpLoss(cursor.pidx, offset, cursor.topic_id);
        };
        s.c.vlog("committed {d} offsets for group {s}", .{ count, s.opts.group.? });
        if (withheld) return error.MetadataUnavailable;
    }

    fn deinitPending(s: *GroupSession) void {
        s.abortInFlightHeartbeat();
        if (s.pending_beat) |pb| {
            for (pb.assignment) |t| s.c.alloc.free(t.partitions);
            s.c.alloc.free(pb.assignment);
            s.pending_beat = null;
        }
        s.pending_error = null;
    }

    fn waitHook(s: *GroupSession) transport.WaitHook {
        return .{
            .ctx = s,
            .io = s.c.io,
            .next_due = nextHeartbeatDue,
            .tick = heartbeatTick,
            .watch_fd = watchHeartbeatFd,
        };
    }

    fn watchHeartbeatFd(ctx: *anyopaque) ?std.posix.socket_t {
        const s: *GroupSession = @ptrCast(@alignCast(ctx));
        if (s.epoch <= 0 or s.hook_paused or s.pending_beat != null or s.pending_error != null) return null;
        if (s.in_flight_hb) |*hb| return s.c.inFlightHeartbeatFd(hb);
        return null;
    }

    fn nextHeartbeatDue(ctx: *anyopaque) ?std.Io.Timestamp {
        const s: *GroupSession = @ptrCast(@alignCast(ctx));
        if (s.epoch <= 0 or s.hook_paused or s.pending_beat != null or s.pending_error != null) return null;
        if (s.in_flight_hb) |*hb| {
            if (s.c.inFlightHeartbeatHasBuffered(hb)) return .zero;
            return hb.deadline;
        }
        if (s.heartbeat_due) return .zero;
        return s.last_heartbeat.addDuration(.fromMilliseconds(@intCast(s.interval)));
    }

    fn assignmentUnchanged(s: *const GroupSession, assignment: ?[]const protocol.TopicAssignment) bool {
        const list = assignment orelse return true;
        if (!s.assignment_seen) return false;
        var count: usize = 0;
        for (list) |t| {
            count += t.partitions.len;
            for (t.partitions) |p| {
                if (findCursor(s.owned.items, .{ .topic_id = t.topic_id, .pidx = p, .leader = -1, .offset = -1 }) == null) return false;
            }
        }
        return count == s.owned.items.len;
    }

    fn cursorTopic(s: *const GroupSession, cursor: Cursor) []const u8 {
        return if (cursor.topic.len != 0) cursor.topic else s.opts.topic;
    }

    fn subscriptions(s: *const GroupSession) ?[]const []const u8 {
        if (s.opts.topic_regex != null) return null;
        if (s.opts.topics.len != 0) return s.opts.topics;
        if (s.opts.topic.len == 0) return &.{};
        return (&s.opts.topic)[0..1];
    }

    fn heartbeatPayload(s: *const GroupSession, alloc: std.mem.Allocator, full: bool) !protocol.Heartbeat {
        var by_id: std.AutoArrayHashMapUnmanaged([16]u8, std.ArrayList(i32)) = .empty;
        for (s.owned.items) |cursor| {
            const entry = try by_id.getOrPut(alloc, cursor.topic_id);
            if (!entry.found_existing) entry.value_ptr.* = .empty;
            try entry.value_ptr.append(alloc, cursor.pidx);
        }
        const owned = try alloc.alloc(protocol.TopicAssignment, by_id.count());
        for (owned, by_id.keys(), by_id.values()) |*item, id, parts| item.* = .{ .topic_id = id, .partitions = parts.items };
        return .{
            .group = s.opts.group.?,
            .member_id = &s.member,
            .member_epoch = s.epoch,
            .instance_id = s.opts.group_instance_id,
            .rebalance_timeout_ms = if (full) group_rebalance_timeout_ms else -1,
            .topics = if (full) s.subscriptions() else null,
            .subscribed_topic_regex = if (full) s.opts.topic_regex else null,
            .assignment = if (full) owned else null,
            .retry_fields = .{
                .rebalance_timeout_ms = group_rebalance_timeout_ms,
                .topics = s.subscriptions(),
                .subscribed_topic_regex = s.opts.topic_regex,
                .assignment = owned,
            },
        };
    }

    fn fallbackToClassic(s: *GroupSession) void {
        s.classic = true;
        s.interval = classic_heartbeat_interval_ms;
        s.c.vlog("ConsumerGroupHeartbeat unavailable; using classic consumer groups", .{});
    }

    fn classicTopics(s: *GroupSession, alloc: std.mem.Allocator, cluster: []const client.Client.TopicInfo) ![]const []const u8 {
        if (s.subscriptions()) |topics| return topics;
        if (s.regex == null) {
            s.regex = Regex.compile(s.c.alloc, s.opts.topic_regex.?) catch |err| {
                if (err == error.InvalidRegex) s.c.setErr("invalid classic topic regex '{s}'", .{s.opts.topic_regex.?});
                return err;
            };
        }
        var matched: std.ArrayList([]const u8) = .empty;
        for (cluster) |topic| {
            if (!topic.internal and try s.regex.?.matches(alloc, topic.name)) try matched.append(alloc, topic.name);
        }
        return matched.items;
    }

    fn classicIdentity(s: *const GroupSession, generation: i32) protocol.ClassicHeartbeat {
        return .{
            .group = s.opts.group.?,
            .generation = generation,
            .member_id = s.classic_member orelse "",
            .group_instance_id = s.opts.group_instance_id,
        };
    }

    fn subscribesTo(names: []const []const u8, name: []const u8) bool {
        for (names) |subscribed| {
            if (std.mem.eql(u8, subscribed, name)) return true;
        }
        return false;
    }

    fn classicTopicInfo(metadata: []const client.Client.TopicInfo, name: []const u8) ?client.Client.TopicInfo {
        for (metadata) |topic| {
            if (std.mem.eql(u8, topic.name, name)) return topic;
        }
        return null;
    }

    fn classicTopicsChanged(previous: []const client.Client.TopicInfo, names: []const []const u8, metadata: []const client.Client.TopicInfo) bool {
        if (previous.len != names.len) return true;
        for (previous) |old| {
            if (!subscribesTo(names, old.name)) return true;
            const current = classicTopicInfo(metadata, old.name) orelse {
                if (old.partitions != 0) return true;
                continue;
            };
            if (old.partitions != current.partitions or !std.mem.eql(u8, &old.id, &current.id)) return true;
        }
        return false;
    }

    fn discardStaleClassicOffsets(s: *GroupSession, metadata: []const client.Client.TopicInfo) void {
        for (s.owned.items) |*cursor| {
            const current = classicTopicInfo(metadata, s.cursorTopic(cursor.*)) orelse continue;
            if (std.mem.eql(u8, &current.id, &cursor.topic_id)) continue;
            cursor.emitted = -1;
            s.clearCaughtUpLoss(cursor.pidx, std.math.maxInt(i64), cursor.topic_id);
        }
    }

    fn classicBeat(s: *GroupSession, alloc: std.mem.Allocator) !void {
        const sent = std.Io.Timestamp.now(s.c.io, .awake);
        s.c.group_deadline = sent.addDuration(.fromMilliseconds(classic_heartbeat_interval_ms));
        if (s.startup_paused_at == null) if (s.startup_deadline) |deadline| s.capDeadline(deadline);
        try s.c.classicHeartbeat(alloc, s.classicIdentity(s.epoch));
        s.last_heartbeat = sent;
        s.heartbeat_due = false;
        s.heartbeatSucceeded();
    }

    fn rememberTopic(s: *GroupSession, id: [16]u8, name: []const u8) ![]const u8 {
        if (s.topic_names.get(id)) |cached| return cached;
        const stable = try s.c.alloc.dupe(u8, name);
        errdefer s.c.alloc.free(stable);
        try s.topic_names.put(s.c.alloc, id, stable);
        return stable;
    }

    fn classicJoin(s: *GroupSession, arena: *std.heap.ArenaAllocator) !void {
        const alloc = arena.allocator();
        s.classic_joining = true;
        s.abortInFlightHeartbeat();
        const saved_hook = s.c.wait_hook;
        s.c.wait_hook = null;
        defer s.c.wait_hook = saved_hook;
        if (s.epoch > 0 and s.hasPendingCommits()) {
            s.beginRound();
            s.commit(alloc, true) catch |err| {
                if (err == error.FencedInstanceId or err == error.OutOfMemory) return err;
                s.c.vlog("group '{s}': classic pre-join commit failed ({s}); progress may replay", .{ s.opts.group.?, @errorName(err) });
            };
        }
        s.attempt_started = std.Io.Timestamp.now(s.c.io, .awake);
        s.c.group_deadline = s.attempt_started.addDuration(.fromMilliseconds(group_rebalance_timeout_ms + group_rpc_min_timeout_ms));
        if (s.startup_paused_at == null) if (s.startup_deadline) |deadline| s.capDeadline(deadline);
        var metadata: ?[]client.Client.TopicInfo = null;
        defer if (metadata) |topics| freeTopicInfo(s.c, topics);
        if (s.opts.topic_regex != null) metadata = try s.c.listTopics();
        const names = try s.classicTopics(alloc, metadata orelse &.{});
        var e = Encoder.init(alloc);
        defer e.deinit();
        try protocol.consumerSubscription(&e, names, s.classic_subscription_marker);
        const joined = try s.c.joinGroup(alloc, .{
            .group = s.opts.group.?,
            .member_id = s.classic_member orelse "",
            .group_instance_id = s.opts.group_instance_id,
            .session_timeout_ms = group_session_assumed_ms,
            .rebalance_timeout_ms = group_rebalance_timeout_ms,
            .subscription = e.written(),
        });
        const member_id = try s.c.alloc.dupe(u8, joined.member_id);
        if (s.classic_member) |old| s.c.alloc.free(old);
        s.classic_member = member_id;
        var assignments: []const protocol.SyncAssignment = &.{};
        if (std.mem.eql(u8, joined.leader, joined.member_id) and !joined.skip_assignment) {
            if (metadata == null) metadata = try s.c.listTopics();
            const members = try alloc.alloc(protocol.RangeMember, joined.members.len);
            var all_names: std.StringHashMapUnmanaged(void) = .empty;
            for (joined.members, members) |m, *member| {
                var decoder = Decoder.init(m.subscription);
                const topics = try protocol.readConsumerSubscription(&decoder, alloc);
                for (topics) |name| try all_names.put(alloc, name, {});
                member.* = .{ .member_id = m.member_id, .instance_id = m.instance_id, .topics = topics };
            }
            var topics: std.ArrayList(protocol.GroupTopic) = .empty;
            for (metadata.?) |topic| {
                if (!all_names.contains(topic.name)) continue;
                const partitions = try alloc.alloc(i32, topic.partitions);
                for (partitions, 0..) |*p, i| p.* = @intCast(i);
                try topics.append(alloc, .{ .name = topic.name, .partitions = partitions });
            }
            assignments = try protocol.rangeAssignment(alloc, members, topics.items);
        }
        s.c.group_deadline = std.Io.Timestamp.now(s.c.io, .awake).addDuration(.fromMilliseconds(group_rebalance_timeout_ms + group_rpc_min_timeout_ms));
        if (s.startup_paused_at == null) if (s.startup_deadline) |deadline| s.capDeadline(deadline);
        const payload = try s.c.syncGroup(alloc, .{ .member = s.classicIdentity(joined.generation), .assignments = assignments });
        var decoder = Decoder.init(payload);
        const assigned = if (payload.len == 0) &.{} else try protocol.readConsumerAssignment(&decoder, alloc);
        if (assigned.len != 0 and metadata == null) metadata = try s.c.listTopics();
        var topic_assignment: std.ArrayList(protocol.TopicAssignment) = .empty;
        for (assigned) |topic| {
            if (!subscribesTo(names, topic.name)) {
                if (!s.joined_once and s.opts.group_instance_id != null and !s.classic_subscription_marker) {
                    s.classic_subscription_marker = true;
                    s.epoch = joined.generation;
                    s.last_heartbeat = .now(s.c.io, .awake);
                    return error.RebalanceInProgress;
                }
                continue;
            }
            const info = classicTopicInfo(metadata.?, topic.name) orelse continue;
            if (info.partitions == 0) continue;
            const id = info.id;
            _ = try s.rememberTopic(id, topic.name);
            try topic_assignment.append(alloc, .{ .topic_id = id, .partitions = topic.partitions });
        }
        if (metadata == null) metadata = try s.c.listTopics();
        {
            const current = try s.c.alloc.alloc(client.Client.TopicInfo, names.len);
            var copied: usize = 0;
            errdefer {
                for (current[0..copied]) |topic| s.c.alloc.free(topic.name);
                s.c.alloc.free(current);
            }
            for (names, current) |name, *topic| {
                topic.* = classicTopicInfo(metadata.?, name) orelse .{ .name = name, .partitions = 0, .replication_factor = 0, .internal = false };
                topic.name = try s.c.alloc.dupe(u8, name);
                copied += 1;
            }
            s.freeClassicTopics();
            s.classic_topics = current;
        }
        s.epoch = joined.generation;
        s.classic_joining = true;
        s.joined_once = true;
        s.last_heartbeat = .now(s.c.io, .awake);
        s.last_regex_refresh = s.last_heartbeat;
        s.beginRound();
        try s.initializeAssignment(arena, topic_assignment.items);
        s.classic_joining = false;
        s.heartbeat_due = false;
        s.c.vlog("joined classic group '{s}', member {s}, generation {d}", .{ s.opts.group.?, member_id, s.epoch });
        s.heartbeatSucceeded();
    }

    fn freeClassicTopics(s: *GroupSession) void {
        for (s.classic_topics) |topic| s.c.alloc.free(topic.name);
        s.c.alloc.free(s.classic_topics);
        s.classic_topics = &.{};
    }

    fn refreshClassicSubscriptions(s: *GroupSession, alloc: std.mem.Allocator) !void {
        if (!s.classic or s.classic_joining) return;
        const now = std.Io.Timestamp.now(s.c.io, .awake);
        if (s.last_regex_refresh.durationTo(now).toMilliseconds() < default_follow_metadata_ms) return;
        s.last_regex_refresh = now;
        const metadata = try s.c.listTopics();
        defer freeTopicInfo(s.c, metadata);
        const names = try s.classicTopics(alloc, metadata);
        if (!classicTopicsChanged(s.classic_topics, names, metadata)) return;
        s.classic_subscription_marker = !s.classic_subscription_marker;
        s.classic_joining = true;
        s.heartbeat_due = true;
    }

    fn startInFlightHeartbeat(s: *GroupSession, arena: *std.heap.ArenaAllocator, full: bool, in_hook: bool) bool {
        _ = arena.reset(.retain_capacity);
        const alloc = arena.allocator();
        const request = s.heartbeatPayload(alloc, full) catch |err| {
            s.pending_error = err;
            s.hook_paused = true;
            return true;
        };
        const sent = std.Io.Timestamp.now(s.c.io, .awake);
        s.attempt_started = sent;
        var deadline = sent.addDuration(.fromMilliseconds(@intCast(heartbeatTimeoutMs(s.interval, s.hb_timeouts))));
        if (s.startup_paused_at == null) if (s.startup_deadline) |startup| {
            if (startup.nanoseconds < deadline.nanoseconds) deadline = startup;
        };
        const inflight = s.c.startHeartbeat(alloc, request, sent, deadline) catch |err| {
            if (err == error.GroupDeadlineExceeded or err == error.IoFailed or err == error.IoTimedOut or err == error.MetadataFailed or err == error.MetadataUnavailable or err == error.CoordinatorNotAvailable or err == error.AllBootstrapFailed) {
                s.startRecovery();
                s.heartbeat_due = true;
                s.hook_timeouts +|= 1;
                if (in_hook) s.hook_paused = true;
                return false;
            }
            s.pending_error = err;
            s.hook_paused = true;
            return true;
        };
        s.in_flight_hb = inflight;
        if (s.c.inFlightHeartbeatHasBuffered(&s.in_flight_hb.?)) {
            return s.stepHeartbeat(in_hook);
        }
        return false;
    }

    fn stepHeartbeat(s: *GroupSession, in_hook: bool) bool {
        if (s.epoch <= 0) return false;
        if (s.pending_beat != null or s.pending_error != null) return true;
        const prev_hook = s.c.wait_hook;
        const prev_deadline = s.c.group_deadline;
        const prev_attempt = s.attempt_started;
        s.c.wait_hook = null;
        defer {
            s.c.wait_hook = prev_hook;
            s.c.group_deadline = prev_deadline;
            s.attempt_started = prev_attempt;
        }
        var arena = std.heap.ArenaAllocator.init(s.c.alloc);
        defer arena.deinit();

        if (s.classic) {
            if (s.classic_joining) return false;
            const elapsed = s.last_heartbeat.durationTo(.now(s.c.io, .awake)).toMilliseconds();
            if (!s.heartbeat_due and elapsed < s.interval) return false;
            s.classicBeat(arena.allocator()) catch |err| {
                s.pending_error = err;
                s.hook_paused = true;
                return true;
            };
            return false;
        }

        if (s.in_flight_hb) |*hb| {
            const res = s.c.pollHeartbeat(arena.allocator(), hb);
            if (res) |maybe_hb| {
                const reply = maybe_hb orelse return false;
                const sent = hb.sent;
                s.in_flight_hb = null;
                if (client.Client.isCoordinatorError(reply.code)) {
                    s.startRecovery();
                    s.heartbeat_due = true;
                    s.hook_timeouts +|= 1;
                    if (in_hook and s.hook_timeouts > 1) s.hook_paused = true;
                    return false;
                }
                const rtt_ms: u64 = @intCast(@max(0, sent.durationTo(std.Io.Timestamp.now(s.c.io, .awake)).toMilliseconds()));
                if (rtt_ms <= heartbeatBaseTimeoutMs(s.interval)) {
                    s.hb_timeouts = 0;
                }
                s.hook_timeouts = 0;
                if (reply.code == .none and s.assignmentUnchanged(reply.assignment)) {
                    s.epoch = reply.member_epoch;
                    s.interval = @intCast(@max(1, reply.heartbeat_interval_ms));
                    s.last_heartbeat = sent;
                    s.heartbeat_due = false;
                    s.heartbeatSucceeded();
                    return false;
                }
                const cloned = cloneAssignment(s.c.alloc, reply.assignment) catch |err| {
                    s.pending_error = err;
                    s.hook_paused = true;
                    return true;
                };
                if (s.pending_beat) |pb| {
                    for (pb.assignment) |t| s.c.alloc.free(t.partitions);
                    s.c.alloc.free(pb.assignment);
                }
                s.pending_beat = .{
                    .sent = sent,
                    .code = reply.code,
                    .member_epoch = reply.member_epoch,
                    .heartbeat_interval_ms = reply.heartbeat_interval_ms,
                    .has_assignment = reply.assignment != null,
                    .assignment = cloned,
                };
                s.hook_paused = true;
                return true;
            } else |err| {
                s.in_flight_hb = null;
                if (err == error.GroupDeadlineExceeded or err == error.IoFailed or err == error.IoTimedOut) {
                    if (err == error.GroupDeadlineExceeded) s.hb_timeouts +|= 1;
                    s.hook_timeouts +|= 1;
                    s.startRecovery();
                    s.heartbeat_due = true;
                    if (s.hook_timeouts == 1) {
                        return s.startInFlightHeartbeat(&arena, true, in_hook);
                    }
                    if (in_hook) s.hook_paused = true;
                    return false;
                }
                s.pending_error = err;
                s.hook_paused = true;
                return true;
            }
        }

        const now = std.Io.Timestamp.now(s.c.io, .awake);
        const elapsed = s.last_heartbeat.durationTo(now).toMilliseconds();
        if (!s.heartbeat_due and elapsed < s.interval) return false;
        const full = s.heartbeat_due or s.hook_timeouts > 0 or s.hb_timeouts > 0;
        return s.startInFlightHeartbeat(&arena, full, in_hook);
    }

    fn heartbeatTick(ctx: *anyopaque) bool {
        const s: *GroupSession = @ptrCast(@alignCast(ctx));
        return s.stepHeartbeat(true);
    }

    fn drainPending(s: *GroupSession, arena: *std.heap.ArenaAllocator) !void {
        while (true) {
            if (s.pending_error) |err| {
                s.pending_error = null;
                s.hook_paused = false;
                return err;
            }
            if (s.pending_beat) |pb| {
                s.pending_beat = null;
                defer {
                    for (pb.assignment) |t| s.c.alloc.free(t.partitions);
                    s.c.alloc.free(pb.assignment);
                }
                s.hook_paused = false;
                s.attempt_started = pb.sent;
                s.applyHeartbeat(arena, .{
                    .code = pb.code,
                    .message = null,
                    .member_id = &s.member,
                    .member_epoch = pb.member_epoch,
                    .heartbeat_interval_ms = pb.heartbeat_interval_ms,
                    .assignment = if (pb.has_assignment) pb.assignment else null,
                }) catch |err| {
                    if (err == error.WaitHookAborted) continue;
                    return err;
                };
                continue;
            }
            s.hook_paused = false;
            return;
        }
    }

    fn beat(s: *GroupSession, arena: *std.heap.ArenaAllocator) !void {
        if (s.classic) return s.classicJoin(arena);
        if (!s.joined_once and !s.c.checkVersion(protocol.api_key.consumer_group_heartbeat, protocol.version.consumer_group_heartbeat)) {
            s.fallbackToClassic();
            return s.classicJoin(arena);
        }
        s.abortInFlightHeartbeat();
        s.beginHeartbeatAttempt();
        const alloc = arena.allocator();
        const joining = s.epoch == 0;
        const full = joining or s.heartbeat_due;
        const result = try s.c.heartbeat(alloc, try s.heartbeatPayload(alloc, full));
        if (!s.joined_once and classicFallbackCode(result.code)) {
            s.fallbackToClassic();
            return s.classicJoin(arena);
        }
        try s.applyHeartbeat(arena, result);
    }

    fn applyHeartbeat(s: *GroupSession, arena: *std.heap.ArenaAllocator, result: protocol.HeartbeatResult) !void {
        const joining = s.epoch == 0;
        if (result.code == .fenced_member_epoch or result.code == .unknown_member_id) {
            s.recordUncommittedLoss(if (result.code == .unknown_member_id) error.UnknownMemberId else error.FencedMemberEpoch);
            s.rejoin();
            return;
        }
        try s.c.groupResult(result.code);
        s.joined_once = true;
        s.epoch = result.member_epoch;
        s.interval = @intCast(@max(1, result.heartbeat_interval_ms));
        s.last_heartbeat = if (s.attempt_started.nanoseconds > 0) s.attempt_started else std.Io.Timestamp.now(s.c.io, .awake);
        s.heartbeat_due = false;
        s.beginRound();
        if (joining) s.c.vlog("joined group '{s}', member {s}, epoch {d}", .{ s.opts.group.?, s.member, s.epoch });
        if (result.assignment) |assignment| try s.initializeAssignment(arena, assignment);
        s.heartbeatSucceeded();
    }

    fn initializeAssignment(s: *GroupSession, arena: *std.heap.ArenaAllocator, assignment: []const protocol.TopicAssignment) !void {
        _ = try s.c.groupRemainingMs();
        if (s.assignmentUnchanged(assignment)) return s.finishStartupIfReady(.now(s.c.io, .awake));
        const alloc = arena.allocator();
        var metadata: ?[]client.Client.TopicInfo = null;
        defer if (metadata) |topics| freeTopicInfo(s.c, topics);
        var next: std.ArrayList(Cursor) = .empty;
        defer next.deinit(s.c.alloc);
        var replaced: std.AutoHashMapUnmanaged([16]u8, void) = .empty;
        for (assignment) |t| {
            if (t.partitions.len == 0) continue;
            const name = s.topic_names.get(t.topic_id) orelse blk: {
                if (s.opts.topic.len != 0 and s.opts.topics.len <= 1 and s.opts.topic_regex == null) {
                    if (!std.mem.eql(u8, &t.topic_id, &s.c.topic_id)) try s.c.refreshMetadata(s.opts.topic);
                    if (!std.mem.eql(u8, &t.topic_id, &s.c.topic_id)) return error.UnknownTopicAssignment;
                    break :blk s.opts.topic;
                }
                if (metadata == null) metadata = try s.c.listTopics();
                for (metadata.?) |topic| {
                    if (std.mem.eql(u8, &t.topic_id, &topic.id)) break :blk try s.rememberTopic(t.topic_id, topic.name);
                }
                return error.UnknownTopicAssignment;
            };
            for (s.owned.items) |old| {
                if (std.mem.eql(u8, s.cursorTopic(old), name) and !std.mem.eql(u8, &old.topic_id, &t.topic_id)) {
                    try replaced.put(alloc, old.topic_id, {});
                }
            }
            var have_metadata = std.mem.eql(u8, &t.topic_id, &s.c.topic_id);
            for (t.partitions) |p| {
                const key: Cursor = .{ .topic = name, .topic_id = t.topic_id, .pidx = p, .leader = -1, .offset = -1 };
                if (findCursor(s.owned.items, key)) |retained| {
                    try next.append(s.c.alloc, retained);
                    continue;
                }
                if (!have_metadata) {
                    try s.c.refreshMetadata(name);
                    if (!std.mem.eql(u8, &t.topic_id, &s.c.topic_id)) return error.UnknownTopicAssignment;
                    have_metadata = true;
                }
                try next.append(s.c.alloc, key);
                const cursor = &next.items[next.items.len - 1];
                cursor.awaiting_position = true;
                cursor.initial_fetch_pending = true;
                cursor.fetch_recovery_deadline = s.attempt_started.addDuration(.fromMilliseconds(group_session_assumed_ms));
                cursor.updateLeader(s.c);
            }
        }
        if (s.opts.stats) |display| if (display.tracksHeatstrip()) {
            const revoking = for (s.owned.items) |cursor| {
                if (findCursor(next.items, cursor) == null) break true;
            } else false;
            display.setRebalanceState(if (revoking) .revoking else .rebalancing);
        };
        if (replaced.count() != 0) {
            var ids = replaced.keyIterator();
            while (ids.next()) |id| s.discardTopicProgress(id.*);
            s.c.vlog("group '{s}': topic recreated; resetting cursors", .{s.opts.group.?});
        }
        if (s.classic) {
            s.recordRevokedUncommittedLoss(next.items, error.RebalanceInProgress);
        } else {
            s.commitBeforeRevoke(alloc) catch |err| {
                if (err == error.FencedInstanceId) return err;
                s.recordRevokedUncommittedLoss(next.items, err);
                s.c.vlog("group '{s}': revoke commit failed ({s}); progress may replay", .{ s.opts.group.?, @errorName(err) });
            };
        }
        for (next.items) |*cursor| {
            if (findCursor(s.owned.items, cursor.*)) |owned| cursor.* = owned;
        }
        std.mem.swap(std.ArrayList(Cursor), &s.owned, &next);
        s.assignment_seen = true;
        try s.finishStartupIfReady(.now(s.c.io, .awake));
        if (s.opts.stats) |display| {
            const assigned = try alloc.alloc(i32, s.owned.items.len);
            for (s.owned.items, assigned) |cursor, *p| p.* = cursor.pidx;
            if (replaced.count() != 0) display.setAssignedPartitions(&.{});
            display.setAssignedPartitions(assigned);
            display.setRebalanceState(.rebalancing);
        }
        s.positions_pending_initial = false;
        for (s.owned.items) |cursor| if (cursor.awaiting_position and !cursor.offsets_fetched) {
            s.positions_pending_initial = true;
            break;
        };
        if (!s.hasPendingCommits()) s.commit_recovery_deadline = null;
        s.abortInFlightHeartbeat();
        s.heartbeat_due = !s.classic;
        s.c.vlog("group '{s}': assignment {d} partition(s), epoch {d}", .{ s.opts.group.?, s.owned.items.len, s.epoch });
        s.resolvePositions(arena) catch |err| if (!positionRetry(err)) return err;
    }

    fn commitBeforeRevoke(s: *GroupSession, alloc: std.mem.Allocator) !void {
        const saved_deadline = s.c.group_deadline;
        defer s.c.group_deadline = saved_deadline;
        // Match Apache Kafka's ConsumerMembershipManager/CommitRequestManager:
        // bound pre-revocation commit retries by the rebalance timeout
        // (max.poll.interval.ms in Java, group_rebalance_timeout_ms in Kite)
        // rather than a single heartbeat-sized RPC deadline.
        s.c.group_deadline = std.Io.Timestamp.now(s.c.io, .awake).addDuration(.fromMilliseconds(@intCast(s.revoke_commit_timeout_ms)));
        if (s.startup_paused_at == null) if (s.startup_deadline) |deadline| s.capDeadline(deadline);
        var retry: client.Retry = .{};
        while (true) {
            s.commit(alloc, true) catch |err| {
                if (err == error.StaleMemberEpoch) {
                    if (try retry.pauseOrAbort(s.c)) continue;
                }
                return err;
            };
            return;
        }
    }

    fn finishExit(s: *GroupSession, arena: *std.heap.ArenaAllocator) !void {
        s.abortInFlightHeartbeat();
        const had_pending = s.hasPendingCommits();
        var drain_err: ?anyerror = null;
        s.drainPending(arena) catch |err| {
            drain_err = err;
        };
        if (had_pending) {
            if (drain_err) |err| return s.finalCommitFailed(err);
        }
        s.beginAttempt();
        s.commit(arena.allocator(), true) catch |err| {
            if (err != error.StaleMemberEpoch) return s.finalCommitFailed(err);
            s.heartbeat_due = true;
            s.beat(arena) catch |beat_err| return s.finalCommitFailed(beat_err);
            if (s.epoch <= 0) return s.finalCommitFailed(s.uncommitted_loss orelse error.FencedMemberEpoch);
            s.commit(arena.allocator(), true) catch |commit_err| return s.finalCommitFailed(commit_err);
        };
        if (s.uncommitted_loss) |err| return s.finalCommitFailed(err);
    }

    fn resolvePositions(s: *GroupSession, arena: *std.heap.ArenaAllocator) !void {
        var added: std.StringArrayHashMapUnmanaged(std.ArrayList(i32)) = .empty;
        const alloc = arena.allocator();
        var pending = false;
        for (s.owned.items) |cursor| if (cursor.awaiting_position) {
            pending = true;
            if (!cursor.offsets_fetched) {
                const entry = try added.getOrPut(alloc, s.cursorTopic(cursor));
                if (!entry.found_existing) entry.value_ptr.* = .empty;
                try entry.value_ptr.append(alloc, cursor.pidx);
            }
        };
        if (!pending) return;
        _ = try s.c.groupRemainingMs();
        defer {
            s.position_fetch_due = true;
            s.positions_pending_initial = false;
            for (s.owned.items) |*cursor| {
                if (!cursor.awaiting_position) continue;
                if (cursor.offsets_fetched and cursor.offset >= 0) {
                    cursor.awaiting_position = false;
                    cursor.fetch_recovery_deadline = null;
                } else if (!cursor.position_attempted) s.positions_pending_initial = true;
            }
        }
        if (added.count() > 0) {
            for (s.owned.items) |*cursor| if (cursor.awaiting_position and !cursor.offsets_fetched) {
                cursor.position_attempted = true;
            };
            const topics = try alloc.alloc(protocol.GroupTopic, added.count());
            for (topics, added.keys(), added.values()) |*item, name, parts| item.* = .{ .name = name, .partitions = parts.items };
            const fetched = try s.c.fetchGroupOffsets(alloc, .{
                .group = s.opts.group.?,
                .member_id = if (s.classic) null else &s.member,
                .member_epoch = if (s.classic) -1 else s.epoch,
                .topics = topics,
                // A pending transactional commit can change where we resume, regardless of record isolation.
                .require_stable = true,
            });
            for (s.owned.items) |*cursor| {
                if (!cursor.awaiting_position or cursor.offsets_fetched) continue;
                for (fetched.offsets) |offset| if (offset.partition == cursor.pidx and std.mem.eql(u8, offset.topic, s.cursorTopic(cursor.*))) {
                    if (offset.code == .unstable_offset_commit) {
                        cursor.unstable_commit = true;
                        if (s.positions_pending_initial) s.c.vlog("group '{s}': waiting for stable offsets on partition {d}", .{ s.opts.group.?, cursor.pidx });
                        break;
                    }
                    cursor.unstable_commit = false;
                    cursor.position_source = if (offset.offset >= 0) .saved else .fresh;
                    cursor.offset = offset.offset;
                    cursor.committed = offset.offset;
                    s.clearCaughtUpLoss(cursor.pidx, offset.offset, cursor.topic_id);
                    cursor.position_epoch = if (offset.offset >= 0) offset.leader_epoch else -1;
                    cursor.validate_position = cursor.position_epoch >= 0;
                    cursor.offsets_fetched = true;
                    cursor.position_attempted = false;
                };
            }
        }
        const selected = for (0..s.owned.items.len) |i| {
            const idx = (s.position_index +% i) % s.owned.items.len;
            const cursor = &s.owned.items[idx];
            if (!cursor.awaiting_position or !cursor.offsets_fetched or cursor.offset >= 0) continue;
            s.position_index = idx + 1;
            break cursor;
        } else return;
        const topic = s.cursorTopic(selected.*);
        const id = selected.topic_id;
        if (selected.leader < 0 or selected.leader_stale) {
            if (try s.refreshTopicLeaders(topic, id)) return error.RetryFetch;
            if (selected.leader < 0) return error.RetryFetch;
        }
        const leader = selected.leader;
        var parts: std.ArrayList(ListPart) = .empty;
        for (s.owned.items) |*cursor| if (cursor.awaiting_position and cursor.offsets_fetched and cursor.offset < 0 and cursor.leader == leader and sameTopic(cursor.*, selected.*)) {
            cursor.position_attempted = true;
            try parts.append(alloc, .{ .pidx = cursor.pidx, .cursor = cursor });
        };
        listOffsetsLeader(s.c, alloc, topic, parts.items, s.opts.start, s.opts.isolation) catch |err| {
            for (parts.items) |part| if (part.cursor.offset < 0) {
                part.cursor.leader_stale = true;
            };
            return err;
        };
    }

    fn refreshOwnedTopicLeaders(s: *GroupSession, id: [16]u8, round: usize) !bool {
        for (s.owned.items) |cursor| {
            if (!std.mem.eql(u8, &cursor.topic_id, &id)) continue;
            return s.refreshTopicLeaders(s.cursorTopic(cursor), id) catch |err| {
                for (s.owned.items) |*part| {
                    if (std.mem.eql(u8, &part.topic_id, &id)) part.fetch_round = round;
                }
                return err;
            };
        }
        return false;
    }

    fn refreshTopicLeaders(s: *GroupSession, topic: []const u8, id: [16]u8) !bool {
        s.c.refreshMetadata(topic) catch |err| {
            if (err != error.TopicNotFound) return err;
            if (!s.classic or s.opts.topic_regex == null) return error.MetadataUnavailable;
            s.forgetRecreatedTopic(id);
            return true;
        };
        if (!std.mem.eql(u8, &id, &s.c.topic_id)) {
            s.forgetRecreatedTopic(id);
            return true;
        }
        for (s.owned.items) |*cursor| {
            if (!std.mem.eql(u8, &cursor.topic_id, &id) or !std.mem.eql(u8, s.cursorTopic(cursor.*), topic)) continue;
            cursor.updateLeader(s.c);
            cursor.leader_stale = false;
            cursor.topic_id_stale = false;
        }
        return false;
    }

    fn forgetRecreatedTopic(s: *GroupSession, id: [16]u8) void {
        s.discardTopicProgress(id);
        s.assignment_seen = false;
        s.heartbeat_due = true;
        if (s.classic) s.classic_joining = true;
    }

    fn discardTopicProgress(s: *GroupSession, id: [16]u8) void {
        s.fetch_sessions.resetTopic(s.c.alloc, id);
        var i = s.owned.items.len;
        while (i > 0) {
            i -= 1;
            if (std.mem.eql(u8, &s.owned.items[i].topic_id, &id)) _ = s.owned.orderedRemove(i);
        }
        i = s.lost_commits.items.len;
        while (i > 0) {
            i -= 1;
            if (std.mem.eql(u8, &s.lost_commits.items[i].topic_id, &id)) _ = s.lost_commits.swapRemove(i);
        }
        if (s.lost_commits.items.len == 0 and !s.lost_commits_overflow) s.uncommitted_loss = null;
    }

    fn positionRetry(err: anyerror) bool {
        return err == error.RetryFetch or err == error.GroupDeadlineExceeded or err == error.MetadataFailed or err == error.MetadataUnavailable;
    }

    fn leave(s: *GroupSession, idle_stopped: bool) void {
        s.abortInFlightHeartbeat();
        if (s.epoch <= 0) return;
        if (s.classic and s.opts.group_instance_id != null) return;
        const saved_err = s.c.err_ctx;
        defer s.c.err_ctx = saved_err;
        if (idle_stopped) {
            s.beginAttempt();
            s.capDeadline(s.attempt_started.addDuration(.fromMilliseconds(group_rpc_min_timeout_ms)));
        } else if (s.recoveryDeadline() != null) {
            s.beginRound();
            if (s.c.groupRemainingMs()) |_| {} else |_| return;
        } else s.beginAttempt();
        var arena = std.heap.ArenaAllocator.init(s.c.alloc);
        defer arena.deinit();
        if (s.classic) {
            const id = s.classic_member orelse return;
            s.c.leaveGroup(arena.allocator(), .{ .group = s.opts.group.?, .member_id = id }) catch {};
        } else {
            _ = s.c.heartbeat(arena.allocator(), s.leaveHeartbeat()) catch {};
        }
    }

    fn leaveHeartbeat(s: *const GroupSession) protocol.Heartbeat {
        return .{
            .group = s.opts.group.?,
            .member_id = &s.member,
            .instance_id = s.opts.group_instance_id,
            .member_epoch = if (s.opts.group_instance_id != null) -2 else -1,
        };
    }

    fn finalCommitFailed(s: *GroupSession, err: anyerror) error{FinalCommitFailed} {
        s.c.setErr("{s}; next run may replay records", .{@errorName(err)});
        std.debug.print("kite: warning: final commit failed; next run may replay records\n", .{});
        return error.FinalCommitFailed;
    }
};

test "classic cached assignments must belong to the current subscription" {
    const names = &.{ "current", "other" };
    try std.testing.expect(GroupSession.subscribesTo(names, "current"));
    try std.testing.expect(!GroupSession.subscribesTo(names, "previous"));
    try std.testing.expect(!GroupSession.subscribesTo(&.{}, "previous"));
}

test "classic subscriptions detect growth and deletion regardless of metadata order" {
    const initial: [2]client.Client.TopicInfo = .{
        .{ .name = "a", .partitions = 1, .replication_factor = 1, .internal = false },
        .{ .name = "b", .partitions = 1, .replication_factor = 1, .internal = false },
    };
    var metadata = [2]client.Client.TopicInfo{ initial[1], initial[0] };
    try std.testing.expect(!GroupSession.classicTopicsChanged(&initial, &.{ "b", "a" }, &metadata));
    metadata[0].partitions += 1;
    try std.testing.expect(GroupSession.classicTopicsChanged(&initial, &.{ "a", "b" }, &metadata));
    try std.testing.expect(GroupSession.classicTopicsChanged(&initial, &.{ "a", "b" }, metadata[1..]));
    try std.testing.expect(GroupSession.classicTopicsChanged(&initial, &.{"a"}, metadata[1..]));
    try std.testing.expect(!GroupSession.classicTopicsChanged(&.{}, &.{}, &metadata));
}

test "classic pre-join commits discard offsets only for confirmed replacements" {
    var cursors = [_]Cursor{
        .{ .topic = "unchanged", .topic_id = @splat(1), .pidx = 0, .leader = 1, .offset = 8, .emitted = 8 },
        .{ .topic = "replaced", .topic_id = @splat(2), .pidx = 0, .leader = 1, .offset = 8, .emitted = 8 },
        .{ .topic = "missing", .topic_id = @splat(3), .pidx = 0, .leader = 1, .offset = 8, .emitted = 8 },
    };
    var session: GroupSession = .{
        .c = undefined,
        .opts = .{ .topic = "unchanged" },
        .member = @splat('m'),
        .last_heartbeat = .zero,
        .last_record = .zero,
        .owned = std.ArrayList(Cursor).fromOwnedSlice(&cursors),
    };
    session.discardStaleClassicOffsets(&.{
        .{ .name = "unchanged", .id = @splat(1), .partitions = 2, .replication_factor = 1, .internal = false },
        .{ .name = "replaced", .id = @splat(4), .partitions = 1, .replication_factor = 1, .internal = false },
    });
    try std.testing.expectEqual(@as(?i64, 8), pendingCommit(cursors[0]));
    try std.testing.expectEqual(@as(?i64, null), pendingCommit(cursors[1]));
    try std.testing.expectEqual(@as(?i64, 8), pendingCommit(cursors[2]));
    session.discardStaleClassicOffsets(&.{});
    try std.testing.expect(session.hasPendingCommits());
}

fn pendingCommit(cursor: Cursor) ?i64 {
    // A failed or partial epoch lookup can leave several positions unchecked,
    // including when a revoke or final commit runs during recovery.
    if (cursor.validate_position) return null;
    return if (cursor.emitted >= 0 and cursor.emitted != cursor.committed) cursor.emitted else null;
}

fn classicFallbackCode(code: protocol.ErrorCode) bool {
    return switch (code) {
        .unsupported_version, .invalid_request, .inconsistent_group_protocol => true,
        else => false,
    };
}

fn sameTopic(a: Cursor, b: Cursor) bool {
    return std.mem.eql(u8, &a.topic_id, &b.topic_id);
}

fn samePartition(a: Cursor, b: Cursor) bool {
    return a.pidx == b.pidx and sameTopic(a, b);
}

fn findCursor(cursors: []const Cursor, key: Cursor) ?Cursor {
    for (cursors) |cursor| if (samePartition(cursor, key)) return cursor;
    return null;
}

fn freeTopicInfo(c: *client.Client, topics: []client.Client.TopicInfo) void {
    for (topics) |topic| c.alloc.free(topic.name);
    c.alloc.free(topics);
}

fn assignmentChanged(owned: []const Cursor, assigned: []const i32) bool {
    if (owned.len != assigned.len) return true;
    for (owned) |cursor| {
        var found = false;
        for (assigned) |p| if (p == cursor.pidx) {
            found = true;
        };
        if (!found) return true;
    }
    return false;
}

test "group heartbeat acknowledges equal partition indices under distinct topic IDs" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var session: GroupSession = .{
        .c = undefined,
        .opts = .{ .topic = "a", .topics = &.{ "a", "b" }, .group = "g", .group_instance_id = "worker" },
        .member = @splat('m'),
        .last_heartbeat = .zero,
        .last_record = .zero,
        .assignment_seen = true,
    };
    const a: [16]u8 = @splat(1);
    const b: [16]u8 = @splat(2);
    try session.owned.appendSlice(arena.allocator(), &.{
        .{ .topic = "a", .topic_id = a, .pidx = 0, .leader = 1, .offset = 20 },
        .{ .topic = "b", .topic_id = b, .pidx = 0, .leader = 1, .offset = 10 },
    });
    const retry = (try session.heartbeatPayload(arena.allocator(), false)).forRetry();
    try std.testing.expectEqualStrings("worker", retry.instance_id.?);
    try std.testing.expectEqualStrings("b", retry.topics.?[1]);
    try std.testing.expectEqual(@as(usize, 2), retry.assignment.?.len);
    try std.testing.expect(session.assignmentUnchanged(&.{
        .{ .topic_id = b, .partitions = &.{0} },
        .{ .topic_id = a, .partitions = &.{0} },
    }));
    try std.testing.expect(!session.assignmentUnchanged(&.{.{ .topic_id = a, .partitions = &.{0} }}));
    try std.testing.expectEqual(@as(i32, -2), session.leaveHeartbeat().member_epoch);
    session.opts.group_instance_id = null;
    try std.testing.expectEqual(@as(i32, -1), session.leaveHeartbeat().member_epoch);
    session.opts.topic_regex = "a|b";
    const regex = try session.heartbeatPayload(arena.allocator(), true);
    try std.testing.expectEqualStrings("a|b", regex.subscribed_topic_regex.?);
    try std.testing.expect(regex.topics == null);
    try std.testing.expect(classicFallbackCode(.unsupported_version));
    try std.testing.expect(classicFallbackCode(.invalid_request));
    try std.testing.expect(!classicFallbackCode(.fenced_instance_id));
}

test "group assignment changes and commit watermarks" {
    const owned = [_]Cursor{
        .{ .pidx = 0, .leader = 1, .offset = 4, .emitted = 4, .committed = 4 },
        .{ .pidx = 2, .leader = 1, .offset = 9, .emitted = 8, .committed = 5 },
    };
    try std.testing.expect(!assignmentChanged(&owned, &.{ 2, 0 }));
    try std.testing.expect(assignmentChanged(&owned, &.{ 0, 1 }));
    try std.testing.expect(assignmentChanged(&owned, &.{0}));
    try std.testing.expect(assignmentChanged(&owned, &.{}));
    try std.testing.expect(!assignmentChanged(&.{}, &.{}));
    try std.testing.expect(pendingCommit(owned[0]) == null);
    try std.testing.expectEqual(@as(?i64, 8), pendingCommit(owned[1]));
    var unchecked = owned[1];
    unchecked.validate_position = true;
    try std.testing.expect(pendingCommit(unchecked) == null);
    try std.testing.expect(pendingCommit(.{ .pidx = 0, .leader = 1, .offset = 100 }) == null);
}

test "fenced group discards cursors without committing" {
    var c: client.Client = undefined;
    const cfg = @import("config.zig").Config{ .bootstrap_servers = &.{} };
    c.cfg = &cfg;
    c.io = std.testing.io;
    c.alloc = std.testing.allocator;
    const now = std.Io.Timestamp.now(c.io, .awake);
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t", .group = "g" }, .member = @splat('m'), .last_heartbeat = now, .last_record = now };
    defer session.owned.deinit(std.testing.allocator);
    defer session.lost_commits.deinit(std.testing.allocator);
    try session.owned.append(std.testing.allocator, .{ .pidx = 0, .leader = 1, .offset = 3, .emitted = 3 });
    session.epoch = 5;
    session.assignment_seen = true;
    session.heartbeat_due = false;
    session.commit_recovery_deadline = .zero;
    session.rejoin();
    try std.testing.expect(session.commit_recovery_deadline == null);
    try std.testing.expect(session.recovery_deadline != null);
    try std.testing.expectEqual(@as(usize, 0), session.owned.items.len);
    try std.testing.expectEqual(@as(i32, 0), session.epoch);
    try std.testing.expect(session.heartbeat_due);
    try std.testing.expect(!session.assignment_seen);
}

test "stale epochs request one heartbeat and retry" {
    var session: GroupSession = undefined;
    session.stale_retries = 0;
    session.heartbeat_due = false;
    try std.testing.expect(session.recoverEpoch(error.StaleMemberEpoch));
    try std.testing.expect(session.heartbeat_due);
    try std.testing.expect(!session.recoverEpoch(error.StaleMemberEpoch));
    try std.testing.expect(!session.recoverEpoch(error.GroupFailed));
}

test "fences after long stalls start a current bounded rejoin budget" {
    var c: client.Client = undefined;
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    c.cfg = &cfg;
    c.io = std.testing.io;
    const now = std.Io.Timestamp.now(c.io, .awake);
    const old = now.addDuration(.fromMilliseconds(-2 * group_session_assumed_ms));
    for ([_]anyerror{ error.FencedMemberEpoch, error.UnknownMemberId }) |err| {
        var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t", .group = "g" }, .member = @splat('m'), .epoch = 3, .last_heartbeat = old, .last_record = old, .assignment_seen = true };
        try std.testing.expect(session.recoverEpoch(err));
        try session.checkRecovery();
        const deadline = session.recovery_deadline.?;
        try std.testing.expect(deadline.nanoseconds >= now.addDuration(.fromMilliseconds(group_session_assumed_ms)).nanoseconds);
        try std.testing.expectEqual(@as(i32, 0), session.epoch);
        try std.testing.expect(session.heartbeat_due);
        try std.testing.expect(!session.assignment_seen);
        session.rejoin();
        try std.testing.expectEqual(deadline, session.recovery_deadline.?);
        session.recovery_deadline = .zero;
        session.rejoin();
        try std.testing.expectError(error.FetchFailed, session.checkRecovery());
    }
}

test "commit floor skips network requests until due" {
    var c: client.Client = undefined;
    c.io = std.testing.io;
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    c.cfg = &cfg;
    var session: GroupSession = undefined;
    session.c = &c;
    session.last_commit = std.Io.Timestamp.now(c.io, .awake);
    session.owned = .empty;
    defer session.owned.deinit(std.testing.allocator);
    try session.owned.append(std.testing.allocator, .{ .pidx = 0, .leader = 1, .offset = 2, .emitted = 2, .committed = 1 });
    try session.commit(std.testing.allocator, false);
}

test "no pending offsets clear commit recovery even within the commit floor" {
    var c: client.Client = undefined;
    c.io = std.testing.io;
    const now = std.Io.Timestamp.now(c.io, .awake);
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t" }, .member = @splat('m'), .last_heartbeat = now, .last_record = now, .last_commit = now, .commit_recovery_deadline = .zero };
    try session.commit(std.testing.allocator, false);
    try std.testing.expect(session.commit_recovery_deadline == null);
    try session.owned.append(std.testing.allocator, .{ .pidx = 0, .leader = 1, .offset = 2, .emitted = 2, .committed = 2 });
    defer session.owned.deinit(std.testing.allocator);
    session.commit_recovery_deadline = .zero;
    try session.commit(std.testing.allocator, true);
    try std.testing.expect(session.commit_recovery_deadline == null);
}

test "recovery deadlines retain the member epoch and flushed progress" {
    var c: client.Client = undefined;
    c.io = std.testing.io;
    const now = std.Io.Timestamp.now(c.io, .awake);
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t" }, .member = @splat('m'), .epoch = 3, .last_heartbeat = now, .last_record = now, .heartbeat_due = false };
    defer session.owned.deinit(std.testing.allocator);
    try session.owned.append(std.testing.allocator, .{ .pidx = 0, .leader = 1, .offset = 4, .emitted = 4, .committed = 2 });
    session.beginAttempt();
    try std.testing.expect(try c.groupRemainingMs() > session.interval - 1000);
    try std.testing.expect(try c.groupRemainingMs() <= session.interval);
    try std.testing.expect(session.recoverEpoch(error.GroupDeadlineExceeded));
    try std.testing.expect(session.heartbeat_due);
    try std.testing.expectEqual(@as(i32, 3), session.epoch);
    try std.testing.expectEqual(@as(usize, 1), session.owned.items.len);
    try std.testing.expectEqual(@as(?i64, 4), pendingCommit(session.owned.items[0]));
}

test "persistent group fetch recovery survives successful heartbeats and honors idle" {
    var c: client.Client = undefined;
    c.io = std.testing.io;
    const now = std.Io.Timestamp.now(c.io, .awake);
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t" }, .member = @splat('m'), .last_heartbeat = now, .last_record = now, .assignment_seen = true };
    try session.owned.append(std.testing.allocator, .{ .pidx = 0, .leader = 1, .offset = 0 });
    defer session.owned.deinit(std.testing.allocator);
    session.beginRound();
    session.startFetchRecovery(&session.owned.items[0]);
    const deadline = session.owned.items[0].fetch_recovery_deadline.?;
    try std.testing.expectEqual(session.attempt_started.addDuration(.fromMilliseconds(group_session_assumed_ms)), deadline);
    for (0..3) |_| {
        session.last_heartbeat = std.Io.Timestamp.now(c.io, .awake);
        session.heartbeatSucceeded();
        session.beginRound();
        session.startFetchRecovery(&session.owned.items[0]);
        try std.testing.expectEqual(deadline, session.owned.items[0].fetch_recovery_deadline.?);
        try std.testing.expect(c.group_deadline.?.nanoseconds <= deadline.nanoseconds);
        try std.testing.expect(try c.groupRemainingMs() <= session.interval);
        try session.checkRecovery();
    }
    session.owned.items[0].fetch_recovery_deadline = now.addDuration(.fromMilliseconds(-1));
    session.beginRound();
    try std.testing.expectError(error.FetchFailed, session.checkRecovery());
    try std.testing.expectEqualStrings("consumer group: recovery timed out", c.errDetail());
    session.epoch = 3;
    session.leave(false);
    try std.testing.expectError(error.GroupDeadlineExceeded, c.groupRemainingMs());

    session.owned.items[0].fetch_recovery_deadline = null;
    session.opts.idle_ms = 100;
    session.last_record = now.addDuration(.fromMilliseconds(-200));
    session.beginRound();
    try std.testing.expect(try c.groupRemainingMs() > 0);
    session.startFetchRecovery(&session.owned.items[0]);
    try session.checkRecovery();
    try std.testing.expect(session.idleExpired(now));

    session.assignment_seen = false;
    session.beginRound();
    try session.checkRecovery();
    try std.testing.expect(try c.groupRemainingMs() > session.interval - 1000);
    session.owned.items[0].fetch_recovery_deadline = null;
    try std.testing.expect(session.recoveryDeadline() == null);
    try session.checkRecovery();
}

test "a successful empty assignment clears recovery from an earlier fetch failure" {
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = client.Client.init(alloc, std.testing.io, &env, &cfg);
    defer c.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const now = std.Io.Timestamp.now(c.io, .awake);
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t", .group = "g" }, .member = @splat('m'), .last_heartbeat = now, .last_record = now, .assignment_seen = true };
    try session.owned.append(std.testing.allocator, .{ .pidx = 0, .leader = 1, .offset = 0 });
    defer session.owned.deinit(std.testing.allocator);
    session.beginRound();
    session.startFetchRecovery(&session.owned.items[0]);
    session.startRecovery();
    try std.testing.expect(session.recovery_deadline != null);
    try std.testing.expect(session.owned.items[0].fetch_recovery_deadline != null);
    var result: protocol.HeartbeatResult = .{ .code = .none, .message = null, .member_id = "m", .member_epoch = 1, .heartbeat_interval_ms = 5000, .assignment = &.{} };
    try session.applyHeartbeat(&arena, result);
    try std.testing.expect(session.recoveryDeadline() == null);

    const expired = now.addDuration(.fromMilliseconds(-group_session_assumed_ms));
    session.last_record = expired;
    session.recovery_deadline = expired;
    result.assignment = null;
    try session.applyHeartbeat(&arena, result);
    session.beginRound();
    try session.checkRecovery();
    try std.testing.expect(try c.groupRemainingMs() > session.interval - 1000);
    try std.testing.expectEqual(@as(usize, 0), session.owned.items.len);

    session.opts.idle_ms = 100;
    session.last_record = now;
    try std.testing.expect(!session.idleExpired(now.addDuration(.fromMilliseconds(99))));
    try std.testing.expect(session.idleExpired(now.addDuration(.fromMilliseconds(100))));
}

test "partition outage recovery survives unrelated fetches and drops on revocation" {
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = client.Client.init(alloc, std.testing.io, &env, &cfg);
    defer c.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const now = std.Io.Timestamp.now(c.io, .awake);
    const expired = now.addDuration(.fromMilliseconds(-1));
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t", .group = "g" }, .member = @splat('m'), .last_heartbeat = now, .last_record = now, .assignment_seen = true };
    defer session.owned.deinit(alloc);
    try session.owned.append(alloc, .{ .pidx = 0, .leader = 1, .offset = 0, .fetch_recovery_deadline = expired });
    try session.owned.append(alloc, .{ .pidx = 1, .leader = 2, .offset = 0 });
    for (0..3) |_| {
        session.beginAttempt();
        session.startFetchRecovery(&session.owned.items[0]);
        session.owned.items[1].fetchSucceeded();
        session.heartbeatSucceeded();
        try std.testing.expectEqual(expired, session.recoveryDeadline().?);
        try std.testing.expectError(error.FetchFailed, session.checkRecovery());
    }
    session.opts.follow = true;
    try session.checkRecovery();
    try std.testing.expect(session.last_recovery_warning != null);
    session.recovery_deadline = expired;
    session.commit_recovery_deadline = expired;
    session.owned.items[0].fetchSucceeded();
    try std.testing.expectEqual(expired, session.recovery_deadline.?);
    try std.testing.expectEqual(expired, session.commit_recovery_deadline.?);
    session.recovery_deadline = null;
    session.commit_recovery_deadline = null;
    try std.testing.expect(session.recoveryDeadline() == null);
    session.owned.items[0].fetch_recovery_deadline = expired;
    session.beginAttempt();
    const assigned = [_]protocol.TopicAssignment{.{ .topic_id = c.topic_id, .partitions = &.{1} }};
    try session.initializeAssignment(&arena, &assigned);
    try std.testing.expect(session.recoveryDeadline() == null);
    try std.testing.expectEqual(@as(usize, 1), session.owned.items.len);
    try std.testing.expectEqual(@as(i32, 1), session.owned.items[0].pidx);
}

test "assignment initialization timeouts preserve the existing recovery budget" {
    var c: client.Client = undefined;
    c.io = std.testing.io;
    const now = std.Io.Timestamp.now(c.io, .awake);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t", .group = "g" }, .member = @splat('m'), .epoch = 3, .last_heartbeat = now, .last_record = now, .assignment_seen = true };
    const deadline = now.addDuration(.fromMilliseconds(-1));
    session.recovery_deadline = deadline;
    var assignment = [_]protocol.TopicAssignment{.{ .topic_id = @splat(0), .partitions = &.{0} }};
    const result: protocol.HeartbeatResult = .{ .code = .none, .message = null, .member_id = "m", .member_epoch = 4, .heartbeat_interval_ms = 5000, .assignment = &assignment };
    for (0..3) |_| {
        session.beginRound();
        try std.testing.expectError(error.GroupDeadlineExceeded, session.applyHeartbeat(&arena, result));
        try std.testing.expect(session.recoverEpoch(error.GroupDeadlineExceeded));
        try std.testing.expectEqual(deadline, session.recovery_deadline.?);
        try std.testing.expectEqual(@as(usize, 0), session.owned.items.len);
        try std.testing.expect(session.heartbeat_due);
        try std.testing.expectEqual(@as(i32, 4), session.epoch);
        try std.testing.expectError(error.FetchFailed, session.checkRecovery());
    }
}

test "unfinished assignments yield to heartbeats without losing resolved offsets" {
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = client.Client.init(alloc, std.testing.io, &env, &cfg);
    defer c.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const now = std.Io.Timestamp.now(c.io, .awake);
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t", .group = "g" }, .member = @splat('m'), .epoch = 2, .last_heartbeat = now, .last_record = now };
    defer session.owned.deinit(alloc);
    try session.owned.append(alloc, .{ .pidx = 0, .leader = 1, .offset = 12 });
    try session.owned.append(alloc, .{ .pidx = 1, .leader = 1, .offset = -1, .awaiting_position = true, .offsets_fetched = true, .fetch_recovery_deadline = now.addDuration(.fromMilliseconds(group_session_assumed_ms)) });
    try session.owned.append(alloc, .{ .pidx = 2, .leader = 1, .offset = 0 });
    var assignment = [_]protocol.TopicAssignment{.{ .topic_id = c.topic_id, .partitions = &.{ 0, 1 } }};
    var result: protocol.HeartbeatResult = .{ .code = .none, .message = null, .member_id = "m", .member_epoch = 2, .heartbeat_interval_ms = 1000, .assignment = &assignment };
    try session.applyHeartbeat(&arena, result);
    try std.testing.expectEqual(@as(usize, 2), session.owned.items.len);
    try std.testing.expectEqual(@as(i32, 1), session.owned.items[1].pidx);
    try std.testing.expect(session.owned.items[1].awaiting_position);
    const deadline = session.owned.items[1].fetch_recovery_deadline.?;
    session.owned.items[1].offsets_fetched = true;
    session.owned.items[1].leader = 1;
    c.group_deadline = .zero;
    try std.testing.expectError(error.GroupDeadlineExceeded, session.resolvePositions(&arena));
    try std.testing.expectEqual(@as(i64, 12), session.owned.items[0].offset);
    try std.testing.expectEqual(@as(i64, -1), session.owned.items[1].offset);
    result.assignment = null;
    try session.applyHeartbeat(&arena, result);
    try std.testing.expectEqual(deadline, session.owned.items[1].fetch_recovery_deadline.?);
    session.owned.items[1].offset = 20;
    session.beginAttempt();
    try session.resolvePositions(&arena);
    try std.testing.expect(!session.owned.items[1].awaiting_position);
    try std.testing.expect(session.recoveryDeadline() == null);
    try std.testing.expectEqual(@as(i64, 12), session.owned.items[0].offset);
    try std.testing.expectEqual(@as(i64, 20), session.owned.items[1].offset);
    session.last_heartbeat = now.addDuration(.fromMilliseconds(-750));
    session.beginRound();
    try std.testing.expect(try c.groupRemainingMs() >= group_rpc_min_timeout_ms - 100);
}

test "follow ignores expired recovery budgets without renewing them" {
    var c: client.Client = undefined;
    c.io = std.testing.io;
    const now = std.Io.Timestamp.now(c.io, .awake);
    const expired = now.addDuration(.fromMilliseconds(-1));
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t", .follow = true }, .member = @splat('m'), .epoch = 3, .last_heartbeat = now, .last_record = now, .recovery_deadline = expired };
    session.beginRound();
    try std.testing.expect(try c.groupRemainingMs() > 0);
    try session.checkRecovery();
    const warned = session.last_recovery_warning.?;
    session.startRecovery();
    try session.checkRecovery();
    try std.testing.expectEqual(warned, session.last_recovery_warning.?);
    try std.testing.expectEqual(expired, session.recovery_deadline.?);
    session.opts.follow = false;
    try std.testing.expectError(error.FetchFailed, session.checkRecovery());
    session.heartbeatSucceeded();
    try session.checkRecovery();
}

test "group idle starts after successful first fetches and ignores later recovery" {
    var c: client.Client = undefined;
    c.io = std.testing.io;
    const now = std.Io.Timestamp.now(c.io, .awake);
    const startup_deadline = now.addDuration(.fromMilliseconds(1000));
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t", .idle_ms = 1 }, .member = @splat('m'), .last_heartbeat = now, .last_record = .zero, .startup_deadline = startup_deadline };
    try session.finishStartupIfReady(now);
    try std.testing.expect(session.idleDeadline() == null);
    session.assignment_seen = true;
    try session.owned.append(std.testing.allocator, .{ .pidx = 0, .leader = 1, .offset = -1, .awaiting_position = true, .initial_fetch_pending = true });
    defer session.owned.deinit(std.testing.allocator);
    try session.finishStartupIfReady(now);
    try std.testing.expect(session.idleDeadline() == null);
    session.owned.items[0].awaiting_position = false;
    session.owned.items[0].offset = 0;
    session.beginRound();
    try std.testing.expectEqual(startup_deadline, c.group_deadline.?);
    const parts = [_]FetchPart{.{ .pidx = 0, .cursor = &session.owned.items[0] }};
    try std.testing.expect(session.applyFetchOutcomes(&parts, &.{.retry}));
    try std.testing.expect(session.owned.items[0].fetch_recovery_deadline != null);
    try session.finishStartupIfReady(now);
    try std.testing.expect(session.idleDeadline() == null);
    try std.testing.expectError(error.GroupStartupTimeout, session.finishStartupIfReady(startup_deadline));
    try std.testing.expect(!session.applyFetchOutcomes(&parts, &.{.offset_reset}));
    try session.finishStartupIfReady(now);
    try std.testing.expect(session.idleDeadline() == null);
    try std.testing.expect(!session.applyFetchOutcomes(&parts, &.{.success}));
    try session.finishStartupIfReady(now);
    try std.testing.expectEqual(now.addDuration(.fromMilliseconds(1)), session.idleDeadline().?);
    try std.testing.expect(!session.idleExpired(now));
    session.position_fetch_due = true;
    try std.testing.expect(session.idleExpired(now.addDuration(.fromMilliseconds(1))));
    session.beginRound();
    try std.testing.expect(try c.groupRemainingMs() > 1000);
}

test "group Fetch visits each topic and leader batch before polling it again" {
    var c: client.Client = undefined;
    c.io = std.testing.io;
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "a", .idle_ms = 1 }, .member = @splat('m'), .last_heartbeat = .zero, .last_record = .zero };
    var round: usize = 1;
    try std.testing.expectEqual(null, session.nextGroupFetch(&round));

    var cursors = [_]Cursor{
        .{ .topic_id = @splat(1), .pidx = 0, .leader = 1, .offset = 0 },
        .{ .topic_id = @splat(1), .pidx = 1, .leader = 1, .offset = 0 },
        .{ .topic_id = @splat(2), .pidx = 0, .leader = 1, .offset = 0, .initial_fetch_pending = true },
        .{ .topic_id = @splat(1), .pidx = 2, .leader = 2, .offset = 0 },
        .{ .topic_id = @splat(1), .pidx = 3, .leader = 1, .offset = -1, .awaiting_position = true },
    };
    session.owned.items = &cursors;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    round = 5;
    const first = session.nextGroupFetch(&round).?;
    try std.testing.expectEqual(0, first);
    try std.testing.expectError(error.OutOfMemory, session.groupFetchParts(std.testing.failing_allocator, first, round));
    const batch = try session.groupFetchParts(arena.allocator(), first, round);
    try std.testing.expectEqual(2, batch.len);
    try std.testing.expectEqual(&cursors[1], batch[1].cursor);
    const second = session.nextGroupFetch(&round).?;
    try std.testing.expectEqual(2, second);
    try std.testing.expectEqual(1, (try session.groupFetchParts(arena.allocator(), second, round)).len);
    const third = session.nextGroupFetch(&round).?;
    try std.testing.expectEqual(3, third);
    try std.testing.expectEqual(1, (try session.groupFetchParts(arena.allocator(), third, round)).len);
    try std.testing.expectEqual(5, round);
    try std.testing.expectEqual(1, session.nextGroupFetch(&round).?);
    try std.testing.expectEqual(6, round);
}

test "group fetch recovery skips revoked topics and yields failed refreshes to healthy topics" {
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = client.Client.init(alloc, std.testing.io, &env, &cfg);
    defer c.deinit();
    const stale_id: [16]u8 = @splat(1);
    var cursors = [_]Cursor{
        .{ .topic = "missing", .topic_id = stale_id, .pidx = 0, .leader = 1, .offset = 4, .emitted = 4, .leader_stale = true, .topic_id_stale = true },
        .{ .topic = "missing", .topic_id = stale_id, .pidx = 1, .leader = 1, .offset = 0, .leader_stale = true },
        .{ .topic = "healthy", .topic_id = @splat(2), .pidx = 0, .leader = 1, .offset = 0 },
    };
    var group: GroupSession = .{
        .c = &c,
        .opts = .{ .topic = "missing", .group = "g" },
        .member = @splat('m'),
        .last_heartbeat = .zero,
        .last_record = .zero,
        .owned = .fromOwnedSlice(&cursors),
    };
    var round: usize = 3;
    try std.testing.expectError(error.MetadataFailed, group.refreshOwnedTopicLeaders(stale_id, round));
    try std.testing.expectEqual(@as(?usize, 2), group.nextGroupFetch(&round));
    try std.testing.expectEqual(@as(usize, 3), round);
    try group.commit(alloc, false);
    try std.testing.expectEqual(@as(?i64, 4), pendingCommit(cursors[0]));
    try std.testing.expectError(error.MetadataUnavailable, group.commit(alloc, true));
    group.owned.items = cursors[2..];
    try std.testing.expect(!try group.refreshOwnedTopicLeaders(stale_id, round));
}

test "group startup budget excludes paused time but still expires after resuming" {
    var c: client.Client = undefined;
    const paused_at = std.Io.Timestamp.fromNanoseconds(std.time.ns_per_s);
    const deadline = paused_at.addDuration(.fromMilliseconds(500));
    const resumed_at = paused_at.addDuration(.fromMilliseconds(46000));
    var session: GroupSession = .{
        .c = &c,
        .opts = .{ .topic = "t", .idle_ms = 10 },
        .member = @splat('m'),
        .last_heartbeat = paused_at,
        .last_record = .zero,
        .startup_deadline = deadline,
        .recovery_deadline = deadline,
    };
    session.accountStartupPause(paused_at, true);
    try session.finishStartupIfReady(resumed_at);
    session.accountStartupPause(resumed_at, false);
    const shifted_deadline = resumed_at.addDuration(.fromMilliseconds(500));
    try std.testing.expectEqual(shifted_deadline, session.startup_deadline.?);
    try std.testing.expectEqual(shifted_deadline, session.recoveryDeadline().?);
    try session.finishStartupIfReady(resumed_at);
    try std.testing.expectError(error.GroupStartupTimeout, session.finishStartupIfReady(shifted_deadline));
}

test "completed group startup starts idle even after the startup deadline" {
    var c: client.Client = undefined;
    const deadline = std.Io.Timestamp.fromNanoseconds(std.time.ns_per_s);
    const now = deadline.addDuration(.fromMilliseconds(1));
    var session: GroupSession = .{
        .c = &c,
        .opts = .{ .topic = "t", .idle_ms = 10 },
        .member = @splat('m'),
        .last_heartbeat = deadline,
        .last_record = .zero,
        .startup_deadline = deadline,
        .assignment_seen = true,
    };
    defer session.owned.deinit(std.testing.allocator);
    try session.owned.append(std.testing.allocator, .{ .pidx = 0, .leader = 1, .offset = 1, .initial_fetch_pending = false });

    try session.finishStartupIfReady(now);
    try std.testing.expect(session.startup_deadline == null);
    try std.testing.expectEqual(now.addDuration(.fromMilliseconds(10)), session.idleDeadline().?);
}

test "failed final commits preserve pending progress and report replay" {
    var c: client.Client = undefined;
    var session: GroupSession = undefined;
    session.c = &c;
    session.epoch = 3;
    session.owned = .empty;
    defer session.owned.deinit(std.testing.allocator);
    try session.owned.append(std.testing.allocator, .{ .pidx = 0, .leader = 1, .offset = 4, .emitted = 4, .committed = 2 });
    for ([_]anyerror{ error.FencedMemberEpoch, error.UnknownMemberId, error.GroupDeadlineExceeded }) |err| {
        try std.testing.expectEqual(error.FinalCommitFailed, session.finalCommitFailed(err));
        try std.testing.expectEqual(@as(i32, 3), session.epoch);
        try std.testing.expectEqual(@as(?i64, 4), pendingCommit(session.owned.items[0]));
        try std.testing.expect(std.mem.indexOf(u8, c.errDetail(), @errorName(err)) != null);
        try std.testing.expect(std.mem.indexOf(u8, c.errDetail(), "next run may replay records") != null);
    }
}

test "short heartbeat intervals separate liveness and data budgets and schedule from send time" {
    try std.testing.expectEqual(@as(u64, 100), heartbeatSlack(5000));
    try std.testing.expectEqual(@as(u64, 100), heartbeatSlack(400));
    try std.testing.expectEqual(@as(u64, 25), heartbeatSlack(100));
    try std.testing.expectEqual(@as(u64, 12), heartbeatSlack(50));
    try std.testing.expectEqual(@as(u64, 0), heartbeatSlack(2));
    try std.testing.expectEqual(@as(u64, 0), heartbeatSlack(1));

    try std.testing.expectEqual(@as(u64, 4900), heartbeatTimeoutMs(5000, 0));
    try std.testing.expectEqual(@as(u64, 900), heartbeatTimeoutMs(1000, 0));
    try std.testing.expectEqual(@as(u64, 200), heartbeatTimeoutMs(100, 0));
    try std.testing.expectEqual(@as(u64, 400), heartbeatTimeoutMs(100, 1));
    try std.testing.expectEqual(@as(u64, 800), heartbeatTimeoutMs(100, 2));
    try std.testing.expectEqual(@as(u64, 50), heartbeatTimeoutMs(2, 0));
    try std.testing.expectEqual(@as(u64, 50), heartbeatTimeoutMs(1, 0));

    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = client.Client.init(alloc, std.testing.io, &env, &cfg);
    defer c.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const now = std.Io.Timestamp.now(c.io, .awake);

    for ([_]u64{ 1000, 999, 100, 2, 1 }) |interval| {
        var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t", .group = "g" }, .member = @splat('m'), .epoch = 1, .interval = interval, .last_heartbeat = now.addDuration(.fromMilliseconds(-750)), .last_record = now };
        session.beginRound();
        try std.testing.expect(try c.groupRemainingMs() >= group_rpc_min_timeout_ms - 100);
        session.beginHeartbeatAttempt();
        try std.testing.expect(try c.groupRemainingMs() <= heartbeatTimeoutMs(interval, 0));
    }

    const sent = now.addDuration(.fromMilliseconds(-60));
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t", .group = "g" }, .member = @splat('m'), .epoch = 1, .interval = 100, .last_heartbeat = sent, .last_record = now, .attempt_started = sent };
    const result: protocol.HeartbeatResult = .{ .code = .none, .message = null, .member_id = "m", .member_epoch = 1, .heartbeat_interval_ms = 100, .assignment = null };
    try session.applyHeartbeat(&arena, result);
    try std.testing.expectEqual(sent, session.last_heartbeat);
}

const PendingHeartbeat = struct {
    sent: std.Io.Timestamp,
    code: protocol.ErrorCode,
    member_epoch: i32,
    heartbeat_interval_ms: i32,
    has_assignment: bool,
    assignment: []protocol.TopicAssignment,
};

fn cloneAssignment(alloc: std.mem.Allocator, assignment: ?[]const protocol.TopicAssignment) ![]protocol.TopicAssignment {
    const src = assignment orelse return &.{};
    const out = try alloc.alloc(protocol.TopicAssignment, src.len);
    var built: usize = 0;
    errdefer {
        for (out[0..built]) |t| alloc.free(t.partitions);
        alloc.free(out);
    }
    for (src, out) |t, *dst| {
        dst.* = .{ .topic_id = t.topic_id, .partitions = try alloc.dupe(i32, t.partitions) };
        built += 1;
    }
    return out;
}

fn runGroup(c: *client.Client, opts: Options, out: *std.Io.Writer) !u64 {
    defer c.group_deadline = null;
    var random: [16]u8 = undefined;
    c.io.randomSecure(&random) catch c.io.random(&random);
    const now = std.Io.Timestamp.now(c.io, .awake);
    const classic = opts.group_protocol == .classic;
    var session: GroupSession = .{
        .c = c,
        .opts = opts,
        .member = std.fmt.bytesToHex(random, .lower),
        .classic = classic,
        .interval = if (classic) classic_heartbeat_interval_ms else 5000,
        .last_heartbeat = now,
        .last_record = now,
        .startup_deadline = if (opts.idle_ms != null) now.addDuration(.fromMilliseconds(group_session_assumed_ms)) else null,
    };
    defer {
        if (session.classic_member) |id| c.alloc.free(id);
        if (session.regex) |*regex| regex.deinit(c.alloc);
        session.freeClassicTopics();
        var names = session.topic_names.valueIterator();
        while (names.next()) |name| c.alloc.free(name.*);
        session.topic_names.deinit(c.alloc);
    }
    var idle_stopped = false;
    defer session.owned.deinit(c.alloc);
    defer session.fetch_sessions.deinit(c.alloc);
    defer session.lost_commits.deinit(c.alloc);
    defer if (opts.diagnostics) |d| {
        d.* = Diagnostics.summarize(session.assignment_seen, session.owned.items);
    };
    defer session.deinitPending();
    defer session.leave(idle_stopped);
    c.wait_hook = session.waitHook();
    defer c.wait_hook = null;
    var arena = std.heap.ArenaAllocator.init(c.alloc);
    defer arena.deinit();
    var scratch: std.Io.Writer.Allocating = .init(c.alloc);
    defer scratch.deinit();
    var count: u64 = 0;
    var fetch_round: usize = 1;
    var retry: client.Retry = .{};
    var commit_retry: client.Retry = .{};
    var beat_timeouts: u32 = 0;
    var exit_error: ?anyerror = null;
    var stale_topic: ?[16]u8 = null;
    while (true) {
        if (session.startup_paused_at != null) session.accountStartupPause(.now(c.io, .awake), true);
        _ = arena.reset(.{ .retain_with_limit = round_arena_retain_limit });
        session.drainPending(&arena) catch |err| {
            if (!session.recoverEpoch(err)) {
                exit_error = err;
                break;
            }
            session.startRecovery();
        };
        if (opts.stop) |flag| if (flag.load(.acquire)) break;
        if (opts.max_records) |max| if (count >= max) break;
        if (opts.sink_closed) |closed| if (closed()) return error.WriteFailed;
        const paused = if (opts.controls) |controls| controls.poll(opts.stats) else false;
        const loop_now = std.Io.Timestamp.now(c.io, .awake);
        session.accountStartupPause(loop_now, paused);
        session.finishStartupIfReady(loop_now) catch |err| {
            exit_error = err;
            break;
        };
        if (paused) session.last_record = loop_now;
        if (session.idleExpired(loop_now)) {
            idle_stopped = true;
            break;
        }
        session.checkRecovery() catch {
            exit_error = error.GroupRecoveryExpired;
            break;
        };
        session.beginRound();
        const elapsed = session.last_heartbeat.durationTo(std.Io.Timestamp.now(c.io, .awake)).toMilliseconds();
        if (session.epoch == 0 or session.classic_joining) {
            if (opts.stop) |flag| if (flag.load(.acquire)) break;
            session.beat(&arena) catch |err| {
                if (err == error.WaitHookAborted) continue;
                if (!session.recoverEpoch(err)) {
                    exit_error = err;
                    break;
                }
                session.startRecovery();
                beat_timeouts +|= 1;
                if (beat_timeouts > 1) {
                    session.beginRound();
                    _ = retry.pause(c);
                }
            };
            if (!session.heartbeat_due and session.epoch > 0) beat_timeouts = 0;
            if (session.heartbeat_due or session.epoch == 0 or session.classic_joining) continue;
        } else if (session.in_flight_hb != null or session.heartbeat_due or elapsed >= session.interval) {
            if (session.stepHeartbeat(false)) continue;
            if (session.in_flight_hb == null and session.heartbeat_due) {
                beat_timeouts +|= 1;
                if (beat_timeouts > 1) {
                    session.beginRound();
                    _ = retry.pause(c);
                }
            } else if (session.in_flight_hb == null and !session.heartbeat_due) {
                beat_timeouts = 0;
            }
        }
        session.refreshClassicSubscriptions(arena.allocator()) catch |err| {
            if (err == error.WaitHookAborted) continue;
            if (!session.recoverEpoch(err)) {
                exit_error = err;
                break;
            }
        };
        if (session.classic_joining) continue;
        if (session.idleExpired(std.Io.Timestamp.now(c.io, .awake))) {
            idle_stopped = true;
            break;
        }
        if (stale_topic) |stale| {
            stale_topic = null;
            session.beginRound();
            const replaced = session.refreshOwnedTopicLeaders(stale, fetch_round) catch |err| recover: {
                if (err == error.WaitHookAborted) continue;
                if (!session.recoverEpoch(err)) {
                    exit_error = err;
                    break;
                }
                break :recover false;
            };
            if (replaced or session.epoch == 0 or session.classic_joining) continue;
        }
        if (opts.follow and session.commit_recovery_deadline != null) {
            session.commit(arena.allocator(), true) catch |err| {
                if (err == error.WaitHookAborted) continue;
                if (!session.recoverEpoch(err)) {
                    exit_error = err;
                    break;
                }
                _ = commit_retry.pause(c);
                continue;
            };
            commit_retry = .{};
            session.stale_retries = 0;
            continue;
        }
        if (paused) {
            session.beginRound();
            session.commit(arena.allocator(), false) catch |err| {
                if (err == error.WaitHookAborted) continue;
                if (!session.recoverEpoch(err)) {
                    exit_error = err;
                    break;
                }
                if (opts.follow) _ = commit_retry.pause(c);
                continue;
            };
            session.stale_retries = 0;
            session.render();
            c.sleep(50);
            continue;
        }
        if (session.owned.items.len == 0) {
            session.render();
            c.sleep(@min(50, @max(1, session.interval / 4)));
            continue;
        }
        if (!session.position_fetch_due or !session.hasReadyPartition()) {
            session.beginRound();
            session.resolvePositions(&arena) catch |err| {
                if (err == error.WaitHookAborted) continue;
                if (!GroupSession.positionRetry(err)) {
                    if (!session.recoverEpoch(err)) {
                        exit_error = err;
                        break;
                    }
                    continue;
                }
            };
        }
        session.beginRound();
        const selected = session.nextGroupFetch(&fetch_round) orelse {
            session.render();
            if (!session.positions_pending_initial) _ = retry.pause(c);
            continue;
        };
        const topic = session.cursorTopic(session.owned.items[selected]);
        const topic_id = session.owned.items[selected].topic_id;
        if (session.owned.items[selected].leader_stale) {
            if (session.refreshOwnedTopicLeaders(topic_id, fetch_round) catch |err| {
                if (err == error.WaitHookAborted) continue;
                if (!session.recoverEpoch(err)) {
                    exit_error = err;
                    break;
                }
                if (!session.hasReadyPartition()) _ = retry.pause(c);
                continue;
            }) continue;
        }
        var fetch_opts = opts;
        fetch_opts.topic = topic;
        if (!std.mem.allEqual(u8, &topic_id, 0)) fetch_opts.fetch_topic_id = topic_id;
        const remaining = c.groupRemainingMs() catch {
            session.heartbeat_due = true;
            continue;
        };
        if (remaining <= 1) {
            c.sleep(remaining);
            continue;
        }
        fetch_opts.fetch_wait_ms = @min(c.cfg.fetch_max_wait_ms, @min(@max(50, session.interval), remaining - @min(1000, remaining / 2)));
        if (session.idleExpired(.now(c.io, .awake))) {
            idle_stopped = true;
            break;
        }
        fetch_opts.fetch_idle_deadline = session.idleDeadline();
        const routing_time = std.Io.Timestamp.now(c.io, .awake);
        const target = session.fetchTarget(session.owned.items[selected], routing_time);
        const parts = try session.groupFetchPartsAt(arena.allocator(), selected, fetch_round, routing_time);
        var progress = false;
        const outcomes = fetchBroker(c, &session.fetch_sessions, arena.allocator(), fetch_opts, target, parts, out, &scratch, &count, &progress, &session) catch |err| {
            if (err == error.FetchIdleExpired) {
                idle_stopped = true;
                break;
            }
            if (err == error.WaitHookAborted) {
                try session.flushOutput(out);
                if (opts.sink_closed) |closed| if (closed()) return error.WriteFailed;
                continue;
            }
            exit_error = err;
            break;
        };
        const failed = session.applyFetchOutcomes(parts, outcomes);
        session.position_fetch_due = false;
        try session.flushOutput(out);
        if (opts.sink_closed) |closed| if (closed()) return error.WriteFailed;
        const fetched_at = std.Io.Timestamp.now(c.io, .awake);
        if (progress) session.last_record = fetched_at;
        if (std.mem.indexOfScalar(FetchOutcome, outcomes, .unknown_topic_id) != null) {
            for (session.owned.items) |*cursor| {
                if (!std.mem.eql(u8, &cursor.topic_id, &topic_id)) continue;
                cursor.topic_id_stale = true;
                cursor.leader_stale = true;
            }
            stale_topic = topic_id;
            continue;
        }
        session.finishStartupIfReady(fetched_at) catch |err| {
            exit_error = err;
            break;
        };
        if (session.in_flight_hb != null and session.stepHeartbeat(false)) continue;
        session.beginRound();
        session.commit(arena.allocator(), false) catch |err| {
            if (err == error.WaitHookAborted) continue;
            if (!session.recoverEpoch(err)) {
                exit_error = err;
                break;
            }
            if (opts.follow) _ = commit_retry.pause(c);
            continue;
        };
        session.stale_retries = 0;
        session.render();
        if (failed) {
            if (!retry.pause(c)) {
                session.heartbeat_due = true;
                continue;
            }
        } else retry = .{};
    }
    c.wait_hook = null;
    try out.flush();
    if (opts.sink_closed) |closed| if (closed()) return error.WriteFailed;
    session.startup_deadline = null;
    if (exit_error) |err| {
        if (err == error.FencedInstanceId) return err;
        if (!session.joined_once and err != error.GroupRecoveryExpired) return err;
    }
    try session.finishExit(&arena);
    if (!opts.follow and !session.joined_once and (exit_error orelse error.GroupRecoveryExpired) == error.GroupRecoveryExpired) {
        c.setErr("consumer group: recovery ended before joining group '{s}'", .{opts.group.?});
        return error.GroupJoinFailed;
    }
    if (exit_error) |err| {
        if (err == error.GroupRecoveryExpired) {
            std.debug.print("kite: warning: consumer group recovery expired; next run may replay records\n", .{});
            c.setErr("consumer group: recovery expired; next run may replay records", .{});
        }
        return err;
    }
    session.fetch_sessions.close(c, opts);
    return count;
}

fn refreshLeaders(c: *client.Client, topic: []const u8, cursors: []Cursor) void {
    c.refreshMetadata(topic) catch return;
    for (cursors) |*cursor| cursor.updateLeader(c);
}

pub fn listOffsets(
    c: *client.Client,
    arena: *std.heap.ArenaAllocator,
    topic: []const u8,
    cursors: []Cursor,
    start: Options.Start,
    isolation: protocol.Isolation,
) !void {
    try listOffsetsAt(c, arena, topic, cursors, listOffsetTimestamp(start), isolation);
}

fn listOffsetTimestamp(start: Options.Start) i64 {
    return switch (start) {
        .earliest => -2,
        .latest => -1,
        else => unreachable,
    };
}

fn resolveStart(c: *client.Client, arena: *std.heap.ArenaAllocator, cursors: []Cursor, opts: Options) !void {
    switch (opts.start) {
        .offset => unreachable,
        .earliest, .latest => try listOffsets(c, arena, opts.topic, cursors, opts.start, opts.isolation),
        .relative => {
            try listOffsets(c, arena, opts.topic, cursors, .latest, opts.isolation);
            const starts = try std.heap.page_allocator.dupe(Cursor, cursors);
            defer std.heap.page_allocator.free(starts);
            for (starts) |*cursor| cursor.offset = -1;
            try listOffsets(c, arena, opts.topic, starts, .earliest, opts.isolation);
            for (cursors, starts) |*cursor, start| {
                cursor.offset = @max(start.offset, cursor.offset + opts.offset);
                cursor.updateLeader(c);
            }
        },
        .time => {
            const cutoff = @max(0, std.Io.Timestamp.now(c.io, .real).toMilliseconds() -| opts.offset);
            try listOffsets(c, arena, opts.topic, cursors, .latest, opts.isolation);
            const matches = try std.heap.page_allocator.dupe(Cursor, cursors);
            defer std.heap.page_allocator.free(matches);
            for (matches) |*cursor| cursor.offset = -1;
            try listOffsetsAt(c, arena, opts.topic, matches, cutoff, opts.isolation);
            for (cursors, matches) |*cursor, match| {
                const end = cursor.offset;
                cursor.* = match;
                if (match.offset == no_timestamp_offset) cursor.offset = end;
            }
        },
    }
}

const no_timestamp_offset = -3;

fn listOffsetsAt(
    c: *client.Client,
    arena: *std.heap.ArenaAllocator,
    topic: []const u8,
    cursors: []Cursor,
    timestamp: i64,
    isolation: protocol.Isolation,
) !void {
    var retry: client.Retry = .{};
    while (true) {
        listOffsetsOnce(c, arena.allocator(), topic, cursors, timestamp, isolation) catch |err| {
            if (err != error.RetryFetch) return err;
            if (!retry.pause(c)) {
                _ = try c.groupRemainingMs();
                c.setErr("list offsets: recovery timed out after 30s", .{});
                return error.FetchFailed;
            }
            refreshLeaders(c, topic, cursors);
            _ = arena.reset(.retain_capacity);
            continue;
        };
        return;
    }
}

fn listOffsetsOnce(
    c: *client.Client,
    alloc: std.mem.Allocator,
    topic: []const u8,
    cursors: []Cursor,
    timestamp: i64,
    isolation: protocol.Isolation,
) !void {
    var leaders: std.AutoHashMapUnmanaged(i32, void) = .empty;
    for (cursors) |cursor| {
        if (cursor.offset == -1) try leaders.put(alloc, cursor.leader, {});
    }
    defer leaders.deinit(alloc);

    var needs_retry = false;
    var it = leaders.keyIterator();
    while (it.next()) |leader_ptr| {
        const leader = leader_ptr.*;
        var parts: std.ArrayListUnmanaged(ListPart) = .empty;
        for (cursors) |*cursor| if (cursor.offset == -1 and cursor.leader == leader)
            try parts.append(alloc, .{ .pidx = cursor.pidx, .cursor = cursor });
        listOffsetsLeaderAt(c, alloc, topic, parts.items, timestamp, isolation) catch |err| {
            if (err == error.RetryFetch) {
                c.dropNode(leader);
                needs_retry = true;
            } else return err;
        };
    }
    if (needs_retry) return error.RetryFetch;
}

fn listOffsetsLeader(
    c: *client.Client,
    alloc: std.mem.Allocator,
    topic: []const u8,
    parts: []const ListPart,
    start: Options.Start,
    isolation: protocol.Isolation,
) !void {
    try listOffsetsLeaderAt(c, alloc, topic, parts, listOffsetTimestamp(start), isolation);
}

fn listOffsetsLeaderAt(
    c: *client.Client,
    alloc: std.mem.Allocator,
    topic: []const u8,
    parts: []const ListPart,
    timestamp: i64,
    isolation: protocol.Isolation,
) !void {
    const Ctx = struct {
        topic: []const u8,
        parts: []const ListPart,
        timestamp: i64,
        isolation: protocol.Isolation,
    };
    const body = struct {
        fn f(e: *Encoder, ctx: Ctx) protocol.ProtoError!void {
            try e.i32v(-1);
            try e.i8v(@backingInt(ctx.isolation));
            try e.compactArrayLen(1);
            try e.compactString(ctx.topic);
            try e.compactArrayLen(ctx.parts.len);
            for (ctx.parts) |part| {
                try e.i32v(part.pidx);
                try e.i32v(-1);
                try e.i64v(ctx.timestamp);
                try e.tagBuffer();
            }
            try e.tagBuffer();
            try e.tagBuffer();
        }
    }.f;
    const leader = parts[0].cursor.leader;
    const key = client.Client.connKey(leader, 0);
    const conn = c.connFor(leader, key) catch |err| {
        if (err == error.OutOfMemory or err == error.CommandDeadlineExceeded) return err;
        return error.RetryFetch;
    };
    if (!conn.list_offsets_supported) {
        c.setErr("broker lacks ListOffsets v{d} (api_key {d})", .{ protocol.version.list_offsets, protocol.api_key.list_offsets });
        return error.FetchFailed;
    }
    const resp = c.sendRequestAlloc(alloc, conn, protocol.api_key.list_offsets, protocol.version.list_offsets, Ctx{
        .topic = topic,
        .parts = parts,
        .timestamp = timestamp,
        .isolation = isolation,
    }, body) catch |err| {
        c.dropConn(key);
        if (err == error.WaitHookAborted or err == error.OutOfMemory or err == error.CommandDeadlineExceeded) return err;
        return error.RetryFetch;
    };
    var d = Decoder.init(resp.body);
    _ = try d.i32v();
    const topics = try d.compactArrayLen();
    var resolved: usize = 0;
    var ti: i64 = 0;
    while (ti < topics) : (ti += 1) {
        _ = try d.compactString();
        const nparts = try d.compactArrayLen();
        var pi: i64 = 0;
        while (pi < nparts) : (pi += 1) {
            const pidx = try d.i32v();
            const code: protocol.ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
            _ = try d.i64v();
            const offset = try d.i64v();
            const leader_epoch = try d.i32v();
            try d.tagBuffer();
            if (code != .none) {
                if (code.retriable()) continue;
                c.setErr("list offsets partition {d}: {s}", .{ pidx, code.name() });
                return error.FetchFailed;
            }
            for (parts) |part| {
                if (part.pidx == pidx and (offset >= 0 or (timestamp >= 0 and offset == -1))) {
                    part.cursor.offset = if (offset < 0) no_timestamp_offset else offset;
                    part.cursor.position_epoch = leader_epoch;
                    part.cursor.validate_position = false;
                    resolved += 1;
                    break;
                }
            }
        }
        try d.tagBuffer();
    }
    try d.tagBuffer();
    if (resolved != parts.len) return error.RetryFetch;
}

const FetchOutcome = enum { success, unchanged, retry, unknown_topic_id, throttled, offset_reset };

test "read-committed fetch with records and no last stable offset fails closed" {
    const alloc = std.testing.allocator;
    var c: client.Client = undefined;
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    c.cfg = &cfg;
    var cursor: Cursor = .{ .pidx = 0, .leader = 1, .offset = 0 };
    const parts = [_]FetchPart{.{ .pidx = 0, .cursor = &cursor }};
    var batches = Encoder.init(alloc);
    defer batches.deinit();
    try protocol.encodeRecordBatch(&batches, &.{.{ .value = "record" }}, 0, -1, -1, -1, false, .none);
    var e = Encoder.init(alloc);
    defer e.deinit();
    try e.i32v(0);
    try e.i16v(0);
    try e.i32v(0);
    try e.compactArrayLen(1);
    try e.compactString("t");
    try e.compactArrayLen(1);
    try e.i32v(0);
    try e.i16v(0);
    try e.i64v(4);
    try e.i64v(-1);
    try e.i64v(0);
    try e.compactArrayLen(0);
    try e.i32v(-1);
    try e.compactBytes(batches.written());
    try e.tagBuffer();
    try e.tagBuffer();
    try e.tagBuffer();
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    var scratch: std.Io.Writer.Allocating = .init(alloc);
    defer scratch.deinit();
    var count: u64 = 0;
    var progress = false;
    var outcomes = [_]FetchOutcome{.retry};
    var display = stats.Stats.init(std.testing.io, "t", true);
    defer display.deinit();
    display.heatstrip = true;
    display.mode = .consume;
    var opts: Options = .{ .topic = "t", .group = "g", .stats = &display };
    try std.testing.expectError(error.FetchFailed, decodeFetch(&c, alloc, opts, &parts, e.written(), &outcomes, &out.writer, &scratch, &count, &progress, null));
    try std.testing.expectEqualStrings("fetch partition 0: read-committed response with records has invalid last stable offset -1", c.errDetail());
    try std.testing.expectEqualStrings("", out.written());
    try std.testing.expectEqual(@as(i64, 0), cursor.offset);
    try std.testing.expectEqual(@as(?i64, null), pendingCommit(cursor));
    try std.testing.expectEqual(0, display.partitions.items.len);

    opts.isolation = .read_uncommitted;
    _ = try decodeFetch(&c, alloc, opts, &parts, e.written(), &outcomes, &out.writer, &scratch, &count, &progress, null);
    try std.testing.expectEqualStrings("record\n", out.written());
    try std.testing.expectEqual(@as(?i64, 1), pendingCommit(cursor));
    try std.testing.expectEqual(1, display.partitions.items[0].records);
    try std.testing.expectEqual(@as(?i64, 3), display.partitions.items[0].lag);
}

test "mixed fetch replies update only each partition's recovery" {
    const alloc = std.testing.allocator;
    var c: client.Client = undefined;
    c.io = std.testing.io;
    c.wait_hook = null;
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    c.cfg = &cfg;
    const now = std.Io.Timestamp.now(c.io, .awake);
    const expired = now.addDuration(.fromMilliseconds(-1));
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t", .group = "g" }, .member = @splat('m'), .last_heartbeat = now, .last_record = now, .attempt_started = now, .recovery_deadline = expired, .commit_recovery_deadline = expired };
    defer session.owned.deinit(alloc);
    for (0..3) |i| try session.owned.append(alloc, .{ .pidx = @intCast(i), .leader = 1, .offset = 0 });
    const parts = [_]FetchPart{
        .{ .pidx = 0, .cursor = &session.owned.items[0] },
        .{ .pidx = 1, .cursor = &session.owned.items[1] },
    };
    var e = Encoder.init(alloc);
    defer e.deinit();
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    var scratch: std.Io.Writer.Allocating = .init(alloc);
    defer scratch.deinit();
    var count: u64 = 0;
    var progress = false;
    for ([_][2]i16{ .{ 6, 0 }, .{ 0, 6 }, .{ 0, 0 }, .{ 6, 6 } }) |codes| {
        var display = stats.Stats.init(c.io, "t", true);
        defer display.deinit();
        display.heatstrip = true;
        display.mode = .consume;
        display.setAssignedPartitions(&.{ 0, 1, 2 });
        var opts = session.opts;
        opts.stats = &display;
        e.reset();
        try e.i32v(0);
        try e.i16v(0);
        try e.i32v(0);
        try e.compactArrayLen(1);
        try e.compactString("t");
        try e.compactArrayLen(2);
        for (codes, 0..) |code, i| {
            try e.i32v(@intCast(i));
            try e.i16v(code);
            try e.i64v(8);
            try e.i64v(4);
            try e.i64v(-1);
            try e.compactArrayLen(0);
            try e.i32v(-1);
            try e.compactBytes(null);
            try e.tagBuffer();
        }
        try e.tagBuffer();
        try e.tagBuffer();
        var outcomes = [_]FetchOutcome{ .retry, .retry };
        _ = try decodeFetch(&c, alloc, opts, &parts, e.written(), &outcomes, &out.writer, &scratch, &count, &progress, null);
        session.owned.items[0].fetch_recovery_deadline = expired;
        session.owned.items[1].fetch_recovery_deadline = null;
        session.owned.items[2].fetch_recovery_deadline = expired;
        try std.testing.expectEqual(codes[0] != 0 or codes[1] != 0, session.applyFetchOutcomes(&parts, &outcomes));
        for (codes, outcomes, 0..) |code, outcome, i| {
            try std.testing.expectEqual(if (code == 0) FetchOutcome.success else FetchOutcome.retry, outcome);
            try std.testing.expectEqual(if (code == 0) @as(?i64, 8) else null, display.partitions.items[i].lag);
            const deadline = session.owned.items[i].fetch_recovery_deadline;
            if (code == 0) try std.testing.expect(deadline == null) else try std.testing.expectEqual(if (i == 0) expired else now.addDuration(.fromMilliseconds(group_session_assumed_ms)), deadline.?);
        }
        try std.testing.expectEqual(expired, session.owned.items[2].fetch_recovery_deadline.?);
        try std.testing.expectEqual(expired, session.recovery_deadline.?);
        try std.testing.expectEqual(expired, session.commit_recovery_deadline.?);
    }
    var outcomes = [_]FetchOutcome{ .retry, .retry };
    _ = try decodeFetch(&c, alloc, session.opts, &parts, &@as([12]u8, @splat(0)), &outcomes, &out.writer, &scratch, &count, &progress, null);
    try std.testing.expectEqualSlices(FetchOutcome, &.{ .retry, .retry }, &outcomes);
    try std.testing.expectError(error.Truncated, decodeFetch(&c, alloc, session.opts, &parts, &.{}, &outcomes, &out.writer, &scratch, &count, &progress, null));
    try std.testing.expectEqual(@as(u64, 0), count);
    try std.testing.expect(!progress);
}

test "throttled empty fetches retain outage state and yield at the heartbeat deadline" {
    const alloc = std.testing.allocator;
    var c: client.Client = undefined;
    c.io = std.testing.io;
    c.wait_hook = null;
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    c.cfg = &cfg;
    const now = std.Io.Timestamp.now(c.io, .awake);
    const expired = now.addDuration(.fromMilliseconds(-1));
    var session: GroupSession = .{ .c = &c, .opts = .{ .topic = "t", .group = "g" }, .member = @splat('m'), .last_heartbeat = now, .last_record = now, .recovery_deadline = expired, .commit_recovery_deadline = expired };
    defer session.owned.deinit(alloc);
    try session.owned.append(alloc, .{ .pidx = 0, .leader = 1, .offset = 0, .fetch_recovery_deadline = expired });
    const parts = [_]FetchPart{.{ .pidx = 0, .cursor = &session.owned.items[0] }};
    var e = Encoder.init(alloc);
    defer e.deinit();
    try e.i32v(1000);
    try e.i16v(0);
    try e.i32v(0);
    try e.compactArrayLen(0);
    try e.tagBuffer();
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    var scratch: std.Io.Writer.Allocating = .init(alloc);
    defer scratch.deinit();
    var count: u64 = 0;
    var progress = false;
    var outcomes = [_]FetchOutcome{.retry};
    c.group_deadline = now.addDuration(.fromMilliseconds(10));
    _ = try decodeFetch(&c, alloc, session.opts, &parts, e.written(), &outcomes, &out.writer, &scratch, &count, &progress, null);
    try std.testing.expect(now.durationTo(std.Io.Timestamp.now(c.io, .awake)).toMilliseconds() < 500);
    try std.testing.expectEqual(FetchOutcome.throttled, outcomes[0]);
    try std.testing.expect(!session.applyFetchOutcomes(&parts, &outcomes));
    try std.testing.expectEqual(expired, session.owned.items[0].fetch_recovery_deadline.?);
    try std.testing.expectEqual(expired, session.recovery_deadline.?);
    try std.testing.expectEqual(expired, session.commit_recovery_deadline.?);
    try std.testing.expect(!session.owned.items[0].leader_stale);
    session.opts.group = null;
    e.written()[2] = 0;
    e.written()[3] = 5;
    const before = std.Io.Timestamp.now(c.io, .awake);
    _ = try decodeFetch(&c, alloc, session.opts, &parts, e.written(), &outcomes, &out.writer, &scratch, &count, &progress, null);
    try std.testing.expect(before.durationTo(std.Io.Timestamp.now(c.io, .awake)).toMilliseconds() >= 5);
    try std.testing.expectEqual(FetchOutcome.throttled, outcomes[0]);
}

fn fetchLeaderLegacy(
    c: *client.Client,
    sessions: *FetchSessions,
    alloc: std.mem.Allocator,
    opts: Options,
    node: i32,
    parts: []const FetchPart,
    out: *std.Io.Writer,
    scratch: *std.Io.Writer.Allocating,
    count: *u64,
    progress: *bool,
) !void {
    const outcomes = try fetchBroker(c, sessions, alloc, opts, .{ .node = node }, parts, out, scratch, count, progress, null);
    for (outcomes) |outcome| if (outcome == .retry or outcome == .unknown_topic_id) return error.RetryFetch;
}

const FetchRequestCtx = struct {
    topic: []const u8,
    topic_id: ?[16]u8 = null,
    parts: []const FetchPart = &.{},
    forgotten: []const i32 = &.{},
    session_id: i32 = 0,
    session_epoch: i32 = 0,
    rack_id: []const u8 = "",
    max_wait_ms: u64,
    max_bytes: usize,
    partition_max_bytes: usize,
    isolation: protocol.Isolation,
    fetch_idle_deadline: ?std.Io.Timestamp = null,
};

fn encodeFetchBody(e: *Encoder, ctx: FetchRequestCtx) protocol.ProtoError!void {
    const max_bytes: i32 = @intCast(@min(ctx.max_bytes, std.math.maxInt(i32)));
    const partition_max_bytes: i32 = @intCast(@min(ctx.partition_max_bytes, std.math.maxInt(i32)));
    try e.i32v(-1);
    try e.i32v(@intCast(ctx.max_wait_ms));
    try e.i32v(1);
    try e.i32v(max_bytes);
    try e.i8v(@backingInt(ctx.isolation));
    try e.i32v(ctx.session_id);
    try e.i32v(ctx.session_epoch);
    try e.compactArrayLen(@intFromBool(ctx.parts.len != 0));
    if (ctx.parts.len != 0) {
        if (ctx.topic_id) |id| try e.raw(&id) else try e.compactString(ctx.topic);
        try e.compactArrayLen(ctx.parts.len);
        for (ctx.parts) |part| {
            try e.i32v(part.pidx);
            try e.i32v(part.cursor.leader_epoch);
            try e.i64v(part.cursor.offset);
            try e.i32v(part.cursor.position_epoch);
            try e.i64v(-1);
            try e.i32v(partition_max_bytes);
            try e.tagBuffer();
        }
        try e.tagBuffer();
    }
    try e.compactArrayLen(@intFromBool(ctx.forgotten.len != 0));
    if (ctx.forgotten.len != 0) {
        if (ctx.topic_id) |id| try e.raw(&id) else try e.compactString(ctx.topic);
        try e.compactArrayLen(ctx.forgotten.len);
        for (ctx.forgotten) |pidx| try e.i32v(pidx);
        try e.tagBuffer();
    }
    try e.compactString(ctx.rack_id);
    try e.tagBuffer();
}

const FetchSession = struct {
    const Partition = struct {
        offset: i64,
        leader_epoch: i32,
        position_epoch: i32 = -1,
        max_bytes: usize,
    };

    id: i32 = 0,
    next_epoch: i32 = 0,
    metadata_topic_id: [16]u8 = @splat(0),
    wire_topic_id: ?[16]u8 = null,
    sent: std.AutoHashMapUnmanaged(i32, Partition) = .empty,

    fn reset(session: *FetchSession) void {
        session.id = 0;
        session.next_epoch = 0;
        session.sent.clearRetainingCapacity();
    }

    fn accept(session: *FetchSession, id: i32) void {
        if (id == 0) return session.reset();
        session.id = id;
        session.next_epoch = if (session.next_epoch == std.math.maxInt(i32)) 1 else session.next_epoch + 1;
    }

    fn prepare(session: *FetchSession, alloc: std.mem.Allocator, scratch: std.mem.Allocator, topic_id: [16]u8, request: FetchRequestCtx) !FetchRequestCtx {
        if (!std.mem.eql(u8, &session.metadata_topic_id, &topic_id) or !std.meta.eql(session.wire_topic_id, request.topic_id)) session.reset();
        session.metadata_topic_id = topic_id;
        session.wire_topic_id = request.topic_id;

        var result = request;
        result.session_id = session.id;
        result.session_epoch = session.next_epoch;
        var next: std.AutoHashMapUnmanaged(i32, Partition) = .empty;
        defer next.deinit(scratch);
        try next.ensureTotalCapacity(scratch, @intCast(request.parts.len));
        var changed: std.ArrayList(FetchPart) = .empty;
        for (request.parts) |part| {
            const state: Partition = .{
                .offset = part.cursor.offset,
                .leader_epoch = part.cursor.leader_epoch,
                .position_epoch = part.cursor.position_epoch,
                .max_bytes = request.partition_max_bytes,
            };
            next.putAssumeCapacity(part.pidx, state);
            if (session.id != 0) {
                const previous = session.sent.get(part.pidx);
                if (previous == null or !std.meta.eql(previous.?, state)) try changed.append(scratch, part);
            }
        }
        if (session.id != 0) {
            var forgotten: std.ArrayList(i32) = .empty;
            var keys = session.sent.keyIterator();
            while (keys.next()) |pidx| {
                if (!next.contains(pidx.*)) try forgotten.append(scratch, pidx.*);
            }
            result.parts = changed.items;
            result.forgotten = forgotten.items;
        }
        try session.sent.ensureTotalCapacity(alloc, next.count());
        session.sent.clearRetainingCapacity();
        var entries = next.iterator();
        while (entries.next()) |entry| session.sent.putAssumeCapacity(entry.key_ptr.*, entry.value_ptr.*);
        return result;
    }

    fn closeRequest(session: *const FetchSession, topic: []const u8, isolation: protocol.Isolation, rack: []const u8) FetchRequestCtx {
        return .{
            .topic = topic,
            .topic_id = session.wire_topic_id,
            .session_id = session.id,
            .session_epoch = -1,
            .max_wait_ms = 0,
            .max_bytes = 1,
            .partition_max_bytes = 1,
            .isolation = isolation,
            .rack_id = rack,
        };
    }
};

const FetchSessions = struct {
    const Key = struct {
        node: i32,
        topic_id: [16]u8,
    };

    brokers: std.AutoHashMapUnmanaged(Key, FetchSession) = .empty,

    fn deinit(sessions: *FetchSessions, alloc: std.mem.Allocator) void {
        var values = sessions.brokers.valueIterator();
        while (values.next()) |session| session.sent.deinit(alloc);
        sessions.brokers.deinit(alloc);
    }

    fn get(sessions: *FetchSessions, alloc: std.mem.Allocator, node: i32, topic_id: [16]u8) !*FetchSession {
        const entry = try sessions.brokers.getOrPut(alloc, .{ .node = node, .topic_id = topic_id });
        if (!entry.found_existing) entry.value_ptr.* = .{};
        return entry.value_ptr;
    }

    fn resetTopic(sessions: *FetchSessions, alloc: std.mem.Allocator, id: [16]u8) void {
        var entries = sessions.brokers.iterator();
        while (entries.next()) |entry| {
            if (!std.mem.eql(u8, &entry.key_ptr.topic_id, &id)) continue;
            entry.value_ptr.sent.deinit(alloc);
            sessions.brokers.removeByPtr(entry.key_ptr);
        }
    }

    fn resetBroker(sessions: *FetchSessions, node: i32) void {
        var entries = sessions.brokers.iterator();
        while (entries.next()) |entry| {
            if (entry.key_ptr.node == node) entry.value_ptr.reset();
        }
    }

    fn close(sessions: *FetchSessions, c: *client.Client, opts: Options) void {
        const saved_err = c.err_ctx;
        const saved_deadline = c.group_deadline;
        defer {
            c.err_ctx = saved_err;
            c.group_deadline = saved_deadline;
        }
        c.group_deadline = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(1000));
        var entries = sessions.brokers.iterator();
        while (entries.next()) |entry| {
            const session = entry.value_ptr;
            if (session.id == 0) continue;
            const key = client.Client.connKey(entry.key_ptr.node, 0);
            const conn = c.conns.get(key) orelse continue;
            if (conn.closed) continue;
            const request = session.closeRequest(opts.topic, opts.isolation, c.cfg.client_rack);
            const version: i16 = if (request.topic_id != null) 13 else protocol.version.fetch;
            const reply = c.sendRequestAlloc(c.alloc, conn, protocol.api_key.fetch, version, request, encodeFetchBody) catch {
                c.dropConn(key);
                continue;
            };
            c.alloc.free(reply.frame);
        }
    }
};

test "broker fetch sessions isolate identical partitions on different topics" {
    const alloc = std.testing.allocator;
    var sessions: FetchSessions = .{};
    defer sessions.deinit(alloc);
    const a: [16]u8 = @splat(1);
    const b: [16]u8 = @splat(2);
    (try sessions.get(alloc, 1, a)).accept(11);
    (try sessions.get(alloc, 1, b)).accept(22);
    (try sessions.get(alloc, 2, b)).accept(33);
    try std.testing.expectEqual(11, (try sessions.get(alloc, 1, a)).id);
    try std.testing.expectEqual(22, (try sessions.get(alloc, 1, b)).id);
    const state: FetchSession.Partition = .{ .offset = 0, .leader_epoch = 0, .max_bytes = 4096 };
    try (try sessions.get(alloc, 1, a)).sent.put(alloc, 0, state);
    try (try sessions.get(alloc, 2, a)).sent.put(alloc, 0, state);
    sessions.resetTopic(alloc, @splat(3));
    try std.testing.expectEqual(4, sessions.brokers.count());
    sessions.resetTopic(alloc, a);
    try std.testing.expectEqual(2, sessions.brokers.count());
    try std.testing.expect(!sessions.brokers.contains(.{ .node = 1, .topic_id = a }));
    try std.testing.expect(!sessions.brokers.contains(.{ .node = 2, .topic_id = a }));
    try std.testing.expectEqual(0, (try sessions.get(alloc, 1, a)).id);
    try std.testing.expectEqual(0, (try sessions.get(alloc, 1, @splat(3))).id);
    try std.testing.expectEqual(22, (try sessions.get(alloc, 1, b)).id);
    sessions.resetBroker(1);
    try std.testing.expectEqual(0, (try sessions.get(alloc, 1, b)).id);
    try std.testing.expectEqual(33, (try sessions.get(alloc, 2, b)).id);
}

const EpochRequest = struct {
    topic: []const u8,
    parts: []const FetchPart,
};

fn encodeEpochRequest(e: *Encoder, req: EpochRequest) protocol.ProtoError!void {
    try e.i32v(-1); // ordinary consumer
    try e.compactArrayLen(1);
    try e.compactString(req.topic);
    try e.compactArrayLen(req.parts.len);
    for (req.parts) |part| {
        try e.i32v(part.pidx);
        try e.i32v(part.cursor.leader_epoch);
        try e.i32v(part.cursor.position_epoch);
        try e.tagBuffer();
    }
    try e.tagBuffer();
    try e.tagBuffer();
}

// KIP-320: the leader's log for the consumer's epoch ends at `end`, short of
// its position. A negative `epoch` or `end` means the leader cannot tell where.
// Returns false if the reset has to be tried again.
fn handleTruncation(c: *client.Client, alloc: std.mem.Allocator, opts: Options, part: FetchPart, epoch: i32, end: i64) !bool {
    const cursor = part.cursor;
    const start = cursor.offsetResetStart(opts.start) orelse {
        c.setErr("partition {d}: log truncation detected at offset {d} from leader epoch {d}, broker returned epoch {d} ending at {d}", .{ part.pidx, cursor.offset, cursor.position_epoch, epoch, end });
        return error.FetchFailed;
    };
    if (epoch < 0 or end < 0) {
        resetOffset(c, alloc, opts, cursor, start) catch |err| {
            if (err != error.RetryFetch) return err;
            return false;
        };
        c.vlog("partition {d}: log truncation detected; reset to {d}", .{ part.pidx, cursor.offset });
    } else {
        c.vlog("partition {d}: log truncation detected at offset {d}; resuming at {d}", .{ part.pidx, cursor.offset, end });
        cursor.offset = end;
        cursor.position_epoch = epoch;
        cursor.validate_position = false;
        if (cursor.position_source == .saved) cursor.position_source = .saved_reset;
        cursor.hidden_records = false;
    }
    // Never commit progress from the truncated part of the log.
    cursor.emitted = -1;
    return true;
}

fn validateEpochs(c: *client.Client, alloc: std.mem.Allocator, opts: Options, req: EpochRequest, body: []const u8) !void {
    var d = Decoder.init(body);
    _ = try d.i32v(); // throttle_time_ms
    if (try d.compactArrayLen() != 1) return error.MalformedResponse;
    if (!std.mem.eql(u8, try d.compactString() orelse return error.MalformedResponse, req.topic))
        return error.MalformedResponse;
    if (try d.compactArrayLen() != req.parts.len) return error.MalformedResponse;
    for (req.parts) |_| {
        const code: protocol.ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
        const pidx = try d.i32v();
        const epoch = try d.i32v();
        const end = try d.i64v();
        try d.tagBuffer();
        const part = for (req.parts) |part| {
            if (part.pidx == pidx) break part;
        } else return error.MalformedResponse;
        const cursor = part.cursor;
        if (code.retriable()) continue;
        if (code != .none) {
            c.setErr("OffsetForLeaderEpoch partition {d}: {s}", .{ pidx, code.name() });
            return error.FetchFailed;
        }
        if (epoch < 0 or end < cursor.offset) {
            _ = try handleTruncation(c, alloc, opts, part, epoch, end);
        } else cursor.validate_position = false;
    }
    try d.tagBuffer();
    try d.tagBuffer();
}

fn validateFetchPositions(c: *client.Client, sessions: *FetchSessions, alloc: std.mem.Allocator, opts: Options, parts: []const FetchPart) ![]const FetchPart {
    var pending: std.AutoArrayHashMapUnmanaged(i32, std.ArrayList(FetchPart)) = .empty;
    var ready: std.ArrayList(FetchPart) = .empty;
    for (parts) |part| {
        if (!part.cursor.validate_position) continue;
        const entry = try pending.getOrPut(alloc, part.cursor.leader);
        if (!entry.found_existing) entry.value_ptr.* = .empty;
        try entry.value_ptr.append(alloc, part);
    }
    if (pending.count() == 0) return parts;
    for (pending.keys(), pending.values()) |leader, *list| {
        const key = client.Client.connKey(leader, 0);
        if (c.conns.get(key) == null or c.conns.get(key).?.closed) {
            sessions.resetBroker(leader);
        }
        const conn = c.connFor(leader, key) catch |err| {
            if (err == error.WaitHookAborted or err == error.OutOfMemory) return err;
            continue;
        };
        if (!conn.epoch_lookup) {
            list.clearRetainingCapacity();
            continue;
        }
        const req = EpochRequest{ .topic = opts.topic, .parts = list.items };
        const reply = c.sendRequestAlloc(alloc, conn, protocol.api_key.offset_for_leader_epoch, protocol.version.offset_for_leader_epoch, req, encodeEpochRequest) catch |err| {
            c.dropConn(key);
            sessions.resetBroker(leader);
            if (err == error.WaitHookAborted or err == error.OutOfMemory) return err;
            continue;
        };
        try validateEpochs(c, alloc, opts, req, reply.body);
        if (!c.conns.contains(key)) sessions.resetBroker(leader);
    }
    for (parts) |part| {
        if (part.cursor.validate_position and pending.get(part.cursor.leader).?.items.len != 0) continue;
        try ready.append(alloc, part);
    }
    return ready.items;
}

const FetchTarget = struct {
    node: i32,
    rack_aware: bool = true,

    fn rackId(target: FetchTarget, rack: []const u8, parts: []const FetchPart, now: std.Io.Timestamp) []const u8 {
        if (!target.rack_aware) return "";
        for (parts) |part| {
            if (part.cursor.leader == target.node and part.cursor.inReplicaCooldown(now)) return "";
        }
        return rack;
    }
};

fn fetchBroker(
    c: *client.Client,
    sessions: *FetchSessions,
    alloc: std.mem.Allocator,
    opts: Options,
    target: FetchTarget,
    parts: []const FetchPart,
    out: *std.Io.Writer,
    scratch: *std.Io.Writer.Allocating,
    count: *u64,
    progress: *bool,
    session: ?*GroupSession,
) ![]const FetchOutcome {
    const outcomes = try alloc.alloc(FetchOutcome, parts.len);
    if (parts.len == 0) return outcomes;
    @memset(outcomes, .retry);
    const node = target.node;
    const saved_deadline = c.group_deadline;
    const standalone_idle = if (opts.group == null) opts.fetch_idle_deadline else null;
    if (standalone_idle) |deadline| {
        if (saved_deadline == null or deadline.nanoseconds < saved_deadline.?.nanoseconds) c.group_deadline = deadline;
    }
    defer c.group_deadline = saved_deadline;
    if (standalone_idle != null) {
        _ = c.groupRemainingMs() catch return error.FetchIdleExpired;
    }
    const ready = if (opts.group != null) try validateFetchPositions(c, sessions, alloc, opts, parts) else parts;
    if (ready.len == 0) return outcomes;
    const key = client.Client.connKey(node, 0);
    if (c.conns.get(key) == null or c.conns.get(key).?.closed) sessions.resetBroker(node);
    const conn = c.connFor(node, key) catch |err| {
        sessions.resetBroker(node);
        for (parts) |part| _ = part.cursor.failPreferredReplica(node, c);
        c.dropNode(node);
        if (err == error.CommandDeadlineExceeded or err == error.WaitHookAborted or err == error.OutOfMemory) return err;
        if (standalone_idle != null) {
            _ = c.groupRemainingMs() catch return error.FetchTimedOut;
        }
        return outcomes;
    };
    const id = opts.fetch_topic_id orelse if (session == null) c.topic_id else parts[0].cursor.topic_id;
    const broker_session = try sessions.get(c.alloc, node, id);
    var wait_ms = opts.fetch_wait_ms orelse c.cfg.fetch_max_wait_ms;
    if (standalone_idle != null) {
        const remaining = c.groupRemainingMs() catch return error.FetchIdleExpired;
        wait_ms = @min(wait_ms, remaining / 2);
    }
    if (try c.commandRemainingMs()) |cmd_rem| {
        wait_ms = @min(wait_ms, cmd_rem);
    }
    var decode_opts = opts;
    if (!conn.fetch_by_id) {
        decode_opts.fetch_topic_id = null;
    } else if (opts.group != null and !std.mem.allEqual(u8, &id, 0)) {
        decode_opts.fetch_topic_id = id;
    }
    const version: i16 = if (decode_opts.fetch_topic_id != null) 13 else protocol.version.fetch;
    if (session != null and session.?.startup_deadline != null) for (ready) |part| {
        if (part.cursor.initial_fetch_pending and broker_session.sent.contains(part.pidx)) {
            broker_session.reset();
            break;
        }
    };
    const request = try broker_session.prepare(c.alloc, alloc, id, .{
        .topic = opts.topic,
        .topic_id = decode_opts.fetch_topic_id,
        .parts = ready,
        .max_wait_ms = wait_ms,
        .max_bytes = c.cfg.fetch_max_bytes,
        .partition_max_bytes = c.cfg.max_partition_fetch_bytes,
        .isolation = opts.isolation,
        .rack_id = target.rackId(c.cfg.client_rack, ready, .now(c.io, .awake)),
        .fetch_idle_deadline = if (opts.group != null) opts.fetch_idle_deadline else null,
    });
    const resp = c.sendRequestAlloc(alloc, conn, protocol.api_key.fetch, version, request, encodeFetchBody) catch |err| {
        sessions.resetBroker(node);
        if (err == error.CommandDeadlineExceeded or err == error.WaitHookAborted or err == error.FetchIdleExpired) {
            c.dropConn(key);
            return err;
        }
        for (parts) |part| _ = part.cursor.failPreferredReplica(node, c);
        c.dropNode(node);
        if (standalone_idle != null) {
            if (err == error.GroupDeadlineExceeded) return error.FetchIdleExpired;
            _ = c.groupRemainingMs() catch return error.FetchTimedOut;
        }
        switch (err) {
            error.ResponseTooLarge => {
                c.setErr("fetch from broker {d}: response exceeds {d} byte frame limit", .{ node, transport.max_response_len });
                return error.FetchFailed;
            },
            error.OutOfMemory => {
                c.setErr("fetch from broker {d}: out of memory", .{node});
                return error.OutOfMemory;
            },
            else => return outcomes,
        }
    };

    return decodeFetch(c, alloc, decode_opts, parts, resp.body, outcomes, out, scratch, count, progress, .{ .session = broker_session, .node = node, .group = session }) catch |err| {
        if (err != error.FetchIdleExpired) broker_session.reset();
        return err;
    };
}

test "fetch diverging_epoch truncates under a reset policy and fails without one" {
    const alloc = std.testing.allocator;
    var c: client.Client = undefined;
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    c.cfg = &cfg;

    var e = Encoder.init(alloc);
    defer e.deinit();
    try e.i32v(0);
    try e.i16v(0);
    try e.i32v(0);
    try e.compactArrayLen(1);
    try e.compactString("t");
    try e.compactArrayLen(1);
    try e.i32v(0);
    try e.i16v(0);
    try e.i64v(5);
    try e.i64v(5);
    try e.i64v(0);
    try e.compactArrayLen(0);
    try e.i32v(-1);
    try e.compactBytes(null);
    // CurrentLeader (tag 1) precedes DivergingEpoch to cover field skipping.
    try e.uvarint(2);
    try e.uvarint(1);
    try e.uvarint(9);
    try e.i32v(1);
    try e.i32v(2);
    try e.tagBuffer();
    try e.uvarint(0);
    try e.uvarint(13);
    try e.i32v(2);
    try e.i64v(1);
    try e.tagBuffer();
    try e.tagBuffer();
    try e.tagBuffer();

    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    var scratch: std.Io.Writer.Allocating = .init(alloc);
    defer scratch.deinit();
    var count: u64 = 0;
    var progress = false;
    for ([_]Options.Start{ .earliest, .latest, .offset }) |start| {
        var cursor: Cursor = .{ .pidx = 0, .leader = 1, .offset = 3, .emitted = 3, .committed = 2 };
        const parts = [_]FetchPart{.{ .pidx = 0, .cursor = &cursor }};
        var outcomes = [_]FetchOutcome{.retry};
        const result = decodeFetch(&c, alloc, .{ .topic = "t", .start = start }, &parts, e.written(), &outcomes, &out.writer, &scratch, &count, &progress, null);
        if (start == .offset) {
            try std.testing.expectError(error.FetchFailed, result);
            try std.testing.expectEqual(@as(i64, 3), cursor.offset);
            continue;
        }
        _ = try result;
        try std.testing.expectEqual(FetchOutcome.offset_reset, outcomes[0]);
        try std.testing.expectEqual(@as(i64, 1), cursor.offset);
        try std.testing.expectEqual(@as(i32, 2), cursor.position_epoch);
        try std.testing.expectEqual(@as(?i64, null), pendingCommit(cursor));
    }

    // An older epoch ending past the position is not truncation.
    var cursor: Cursor = .{ .pidx = 0, .leader = 1, .offset = 1, .position_epoch = 5 };
    const parts = [_]FetchPart{.{ .pidx = 0, .cursor = &cursor }};
    var outcomes = [_]FetchOutcome{.retry};
    _ = try decodeFetch(&c, alloc, .{ .topic = "t", .start = .offset }, &parts, e.written(), &outcomes, &out.writer, &scratch, &count, &progress, null);
    try std.testing.expectEqual(FetchOutcome.offset_reset, outcomes[0]);
    try std.testing.expectEqual(@as(i64, 1), cursor.offset);
    try std.testing.expectEqual(@as(i32, 2), cursor.position_epoch);
}

test "epoch validation truncates or resets the position and fetches in the same round" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const MockBroker = struct {
        fn readRequest(r: *std.Io.Reader, api: i16) !i32 {
            const len = try r.takeInt(u32, .big);
            try std.testing.expectEqual(api, try r.takeInt(i16, .big));
            _ = try r.takeInt(i16, .big);
            const corr = try r.takeInt(i32, .big);
            try r.discardAll(len - 8);
            return corr;
        }

        fn reply(w: *std.Io.Writer, e: *Encoder) !void {
            try w.writeInt(u32, @intCast(e.written().len), .big);
            try w.writeAll(e.written());
            try w.flush();
            e.reset();
        }

        fn begin(e: *Encoder, corr: i32) !void {
            try e.i32v(corr);
            try e.tagBuffer();
            try e.i32v(0);
        }

        fn serve(peer: *std.Io.net.Stream, epoch: i32, end: i64) !void {
            var rbuf: [256]u8 = undefined;
            var wbuf: [256]u8 = undefined;
            var r = peer.reader(io, &rbuf);
            var w = peer.writer(io, &wbuf);
            var e = Encoder.init(alloc);
            defer e.deinit();

            try begin(&e, try readRequest(&r.interface, protocol.api_key.offset_for_leader_epoch));
            try e.compactArrayLen(1);
            try e.compactString("t");
            try e.compactArrayLen(1);
            try e.i16v(0);
            try e.i32v(0);
            try e.i32v(epoch);
            try e.i64v(end);
            try e.tagBuffer();
            try e.tagBuffer();
            try e.tagBuffer();
            try reply(&w.interface, &e);

            if (end < 0) {
                try begin(&e, try readRequest(&r.interface, protocol.api_key.list_offsets));
                try e.compactArrayLen(1);
                try e.compactString("t");
                try e.compactArrayLen(1);
                try e.i32v(0);
                try e.i16v(0);
                try e.i64v(-1);
                try e.i64v(0);
                try e.i32v(4);
                try e.tagBuffer();
                try e.tagBuffer();
                try e.tagBuffer();
                try reply(&w.interface, &e);
            }

            try begin(&e, try readRequest(&r.interface, protocol.api_key.fetch));
            try e.i16v(0);
            try e.i32v(0);
            try e.compactArrayLen(1);
            try e.compactString("t");
            try e.compactArrayLen(1);
            try e.i32v(0);
            try e.i16v(0);
            try e.i64v(5);
            try e.i64v(5);
            try e.i64v(0);
            try e.compactArrayLen(0);
            try e.i32v(-1);
            try e.compactBytes(null);
            try e.tagBuffer();
            try e.tagBuffer();
            try e.tagBuffer();
            try reply(&w.interface, &e);
        }
    };

    const Case = struct { epoch: i32, end: i64, offset: i64, position_epoch: i32 };
    for ([_]Case{
        .{ .epoch = 0, .end = 1, .offset = 1, .position_epoch = 0 },
        .{ .epoch = -1, .end = -1, .offset = 0, .position_epoch = 4 },
        .{ .epoch = 0, .end = 5, .offset = 3, .position_epoch = 0 },
    }) |case| {
        var env: std.process.Environ.Map = .init(alloc);
        defer env.deinit();
        const cfg: config.Config = .{ .bootstrap_servers = &.{} };
        var c = client.Client.init(alloc, io, &env, &cfg);
        defer c.deinit();
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
        var server = try addr.listen(io, .{});
        defer server.deinit(io);
        try c.conns.ensureUnusedCapacity(alloc, 1);
        const conn = try transport.connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), null, null);
        conn.list_offsets_supported = true;
        conn.epoch_lookup = true;
        c.conns.putAssumeCapacity(client.Client.connKey(1, 0), conn);
        var peer = try server.accept(io);
        defer peer.close(io);
        var job = try io.concurrent(MockBroker.serve, .{ &peer, case.epoch, case.end });
        defer job.cancel(io) catch {};

        var cursor: Cursor = .{ .pidx = 0, .leader = 1, .offset = 3, .committed = 3, .leader_epoch = 1, .position_epoch = 0, .validate_position = true, .position_source = .saved };
        const parts = [_]FetchPart{.{ .pidx = 0, .cursor = &cursor }};
        var out: std.Io.Writer.Allocating = .init(alloc);
        defer out.deinit();
        var scratch: std.Io.Writer.Allocating = .init(alloc);
        defer scratch.deinit();
        var count: u64 = 0;
        var progress = false;
        var sessions: FetchSessions = .{};
        defer sessions.deinit(alloc);
        const outcomes = try fetchBroker(&c, &sessions, arena.allocator(), .{ .topic = "t", .group = "g", .start = .earliest }, .{ .node = 1 }, &parts, &out.writer, &scratch, &count, &progress, null);
        try job.await(io);
        try std.testing.expectEqual(FetchOutcome.success, outcomes[0]);
        try std.testing.expect(!cursor.validate_position);
        try std.testing.expectEqual(case.offset, cursor.offset);
        try std.testing.expectEqual(case.position_epoch, cursor.position_epoch);
        // A rewound position replaces the stale committed one.
        try std.testing.expectEqual(if (case.offset == 3) @as(?i64, null) else case.offset, if (cursor.emitted == cursor.committed) null else cursor.emitted);
    }
}

test "fetch request sends fetch.max.bytes and max.partition.fetch.bytes separately" {
    const alloc = std.testing.allocator;
    var cursors = [_]Cursor{
        .{ .pidx = 0, .leader = 1, .offset = 10 },
        .{ .pidx = 1, .leader = 1, .offset = 20 },
    };
    const parts = [_]FetchPart{
        .{ .pidx = 0, .cursor = &cursors[0] },
        .{ .pidx = 1, .cursor = &cursors[1] },
    };
    for ([_]usize{ 8 << 20, 24 << 20 }) |budget| {
        var e = Encoder.init(alloc);
        defer e.deinit();
        try encodeFetchBody(&e, .{
            .topic = "big",
            .parts = &parts,
            .max_wait_ms = 500,
            .max_bytes = budget,
            .partition_max_bytes = 1 << 20,
            .isolation = .read_committed,
        });
        var d = Decoder.init(e.written());
        try std.testing.expectEqual(@as(i32, -1), try d.i32v());
        try std.testing.expectEqual(@as(i32, 500), try d.i32v());
        try std.testing.expectEqual(@as(i32, 1), try d.i32v());
        try std.testing.expectEqual(@as(i32, @intCast(budget)), try d.i32v());
        _ = try d.i8v();
        _ = try d.i32v();
        _ = try d.i32v();
        try std.testing.expectEqual(@as(i64, 1), try d.compactArrayLen());
        try std.testing.expectEqualStrings("big", (try d.compactString()).?);
        try std.testing.expectEqual(@as(i64, 2), try d.compactArrayLen());
        for (cursors) |cursor| {
            try std.testing.expectEqual(cursor.pidx, try d.i32v());
            _ = try d.i32v();
            try std.testing.expectEqual(cursor.offset, try d.i64v());
            _ = try d.i32v();
            _ = try d.i64v();
            try std.testing.expectEqual(@as(i32, 1 << 20), try d.i32v());
            try d.tagBuffer();
        }
    }
}

test "fetch request sends the position epoch as last_fetched_epoch" {
    const alloc = std.testing.allocator;
    var cursors = [_]Cursor{
        .{ .pidx = 0, .leader = 1, .offset = 10, .leader_epoch = 7, .position_epoch = 3 },
        .{ .pidx = 1, .leader = 1, .offset = 20, .leader_epoch = 7 },
    };
    const parts = [_]FetchPart{
        .{ .pidx = 0, .cursor = &cursors[0] },
        .{ .pidx = 1, .cursor = &cursors[1] },
    };
    var e = Encoder.init(alloc);
    defer e.deinit();
    try encodeFetchBody(&e, .{ .topic = "t", .parts = &parts, .max_wait_ms = 0, .max_bytes = 1, .partition_max_bytes = 1, .isolation = .read_uncommitted });
    var d = Decoder.init(e.written());
    try d.skip(4 * 4 + 1 + 4 * 2);
    _ = try d.compactArrayLen();
    _ = try d.compactString();
    _ = try d.compactArrayLen();
    for ([_]i32{ 3, -1 }) |last_fetched_epoch| {
        try d.skip(4 + 4 + 8);
        try std.testing.expectEqual(last_fetched_epoch, try d.i32v());
        try d.skip(8 + 4);
        try d.tagBuffer();
    }
}

const DivergingEpoch = struct { epoch: i32, end_offset: i64 };

// Fetch partition tagged field 0; absent or negative means no divergence.
fn divergingEpoch(d: *Decoder) !?DivergingEpoch {
    var result: ?DivergingEpoch = null;
    var fields = try d.uvarint();
    while (fields > 0) : (fields -= 1) {
        const tag = try d.uvarint();
        const size = std.math.cast(usize, try d.uvarint()) orelse return error.Truncated;
        const start = d.pos;
        try d.skip(size);
        if (tag != 0) continue;
        var field = Decoder.init(d.data[start..d.pos]);
        const point: DivergingEpoch = .{ .epoch = try field.i32v(), .end_offset = try field.i64v() };
        if (point.epoch >= 0 and point.end_offset >= 0) result = point;
    }
    return result;
}

test "incremental fetch tracks changes, forgotten partitions, broker errors and close" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var session: FetchSession = .{};
    defer session.sent.deinit(alloc);
    const id: [16]u8 = @splat(3);
    var cursors = [_]Cursor{
        .{ .pidx = 1, .leader = 1, .leader_epoch = 2, .offset = 7 },
        .{ .pidx = 2, .leader = 1, .leader_epoch = 2, .offset = 8 },
    };
    const parts = [_]FetchPart{ .{ .pidx = 1, .cursor = &cursors[0] }, .{ .pidx = 2, .cursor = &cursors[1] } };
    var request: FetchRequestCtx = .{
        .topic = "t",
        .topic_id = id,
        .parts = &parts,
        .max_wait_ms = 500,
        .max_bytes = 4096,
        .partition_max_bytes = 4096,
        .isolation = .read_committed,
        .rack_id = "west-1",
    };
    var c: client.Client = undefined;
    const opts: Options = .{ .topic = "t", .group = "g", .fetch_topic_id = id };
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    var scratch: std.Io.Writer.Allocating = .init(alloc);
    defer scratch.deinit();
    var count: u64 = 0;
    var progress = false;
    var outcomes = [_]FetchOutcome{ .retry, .retry };
    var e = Encoder.init(alloc);
    defer e.deinit();
    const reply: FetchReply = .{ .session = &session, .node = 1 };

    const initial = try session.prepare(alloc, arena.allocator(), id, request);
    try std.testing.expectEqual(@as(i32, 0), initial.session_id);
    try std.testing.expectEqual(@as(i32, 0), initial.session_epoch);
    try std.testing.expectEqual(@as(usize, 2), initial.parts.len);
    try e.i32v(0);
    try e.i16v(0);
    try e.i32v(42);
    try e.compactArrayLen(0);
    try e.tagBuffer();
    _ = try decodeFetch(&c, alloc, opts, &parts, e.written(), &outcomes, &out.writer, &scratch, &count, &progress, reply);
    const unchanged = try session.prepare(alloc, arena.allocator(), id, request);
    try std.testing.expectEqual(@as(i32, 42), unchanged.session_id);
    try std.testing.expectEqual(@as(i32, 1), unchanged.session_epoch);
    try std.testing.expectEqual(@as(usize, 0), unchanged.parts.len);
    try std.testing.expectEqual(@as(usize, 0), unchanged.forgotten.len);
    _ = try decodeFetch(&c, alloc, opts, &parts, e.written(), &outcomes, &out.writer, &scratch, &count, &progress, reply);
    try std.testing.expectEqualSlices(FetchOutcome, &.{ .unchanged, .unchanged }, &outcomes);

    cursors[0].position_epoch = 3;
    const epoch_delta = try session.prepare(alloc, arena.allocator(), id, request);
    try std.testing.expectEqual(@as(usize, 1), epoch_delta.parts.len);
    try std.testing.expectEqual(parts[0].pidx, epoch_delta.parts[0].pidx);

    cursors[0].offset += 1;
    request.parts = parts[0..1];
    const delta = try session.prepare(alloc, arena.allocator(), id, request);
    try std.testing.expectEqual(@as(i32, 2), delta.session_epoch);
    e.reset();
    try encodeFetchBody(&e, delta);
    var d = Decoder.init(e.written());
    try d.skip(17);
    try std.testing.expectEqual(@as(i32, 42), try d.i32v());
    try std.testing.expectEqual(@as(i32, 2), try d.i32v());
    try std.testing.expectEqual(@as(i64, 1), try d.compactArrayLen());
    try std.testing.expectEqualSlices(u8, &id, d.data[d.pos..][0..16]);
    try d.skip(16);
    try std.testing.expectEqual(@as(i64, 1), try d.compactArrayLen());
    try std.testing.expectEqual(@as(i32, 1), try d.i32v());
    try std.testing.expectEqual(@as(i32, 2), try d.i32v());
    try std.testing.expectEqual(@as(i64, 8), try d.i64v());
    try std.testing.expectEqual(@as(i32, 3), try d.i32v());
    try d.skip(12);
    try d.tagBuffer();
    try d.tagBuffer();
    try std.testing.expectEqual(@as(i64, 1), try d.compactArrayLen());
    try std.testing.expectEqualSlices(u8, &id, d.data[d.pos..][0..16]);
    try d.skip(16);
    try std.testing.expectEqual(@as(i64, 1), try d.compactArrayLen());
    try std.testing.expectEqual(@as(i32, 2), try d.i32v());
    try d.tagBuffer();
    try std.testing.expectEqualStrings("west-1", (try d.compactString()).?);
    try d.tagBuffer();
    try std.testing.expectEqual(e.written().len, d.pos);

    e.reset();
    try encodeFetchBody(&e, session.closeRequest("t", .read_committed, ""));
    d = Decoder.init(e.written());
    try d.skip(17);
    try std.testing.expectEqual(@as(i32, 42), try d.i32v());
    try std.testing.expectEqual(@as(i32, -1), try d.i32v());
    try std.testing.expectEqual(@as(i64, 0), try d.compactArrayLen());
    try std.testing.expectEqual(@as(i64, 0), try d.compactArrayLen());

    for ([_]protocol.ErrorCode{ .fetch_session_id_not_found, .invalid_fetch_session_epoch, .unknown_topic_id }) |code| {
        session.accept(42);
        e.reset();
        try e.i32v(0);
        try e.i16v(@intCast(@backingInt(code)));
        try e.i32v(0);
        @memset(&outcomes, .retry);
        _ = try decodeFetch(&c, alloc, opts, &parts, e.written(), &outcomes, &out.writer, &scratch, &count, &progress, reply);
        if (code == .unknown_topic_id) try std.testing.expectEqualSlices(FetchOutcome, &.{ .unknown_topic_id, .unknown_topic_id }, &outcomes);
        const fresh = try session.prepare(alloc, arena.allocator(), id, request);
        try std.testing.expectEqual(@as(i32, 0), fresh.session_id);
        try std.testing.expectEqual(@as(i32, 0), fresh.session_epoch);
        try std.testing.expectEqual(@as(usize, 1), fresh.parts.len);
    }
    session.next_epoch = std.math.maxInt(i32);
    session.accept(42);
    try std.testing.expectEqual(@as(i32, 1), session.next_epoch);
    const recreated = try session.prepare(alloc, arena.allocator(), @splat(4), request);
    try std.testing.expectEqual(@as(i32, 0), recreated.session_epoch);
    try std.testing.expectEqual(@as(usize, 1), recreated.parts.len);
    session.accept(42);
    session.accept(0);
    try std.testing.expectEqual(@as(i32, 0), session.id);
    try std.testing.expectEqual(@as(i32, 0), session.next_epoch);
}

test "fetch response routes to the preferred replica and falls back without resetting its offset" {
    const alloc = std.testing.allocator;
    const cfg: config.Config = .{ .bootstrap_servers = &.{}, .client_rack = "west-1" };
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    var c = client.Client.init(alloc, std.testing.io, &env, &cfg);
    defer c.deinit();
    var cursor: Cursor = .{ .pidx = 0, .leader = 1, .offset = 10 };
    const parts = [_]FetchPart{.{ .pidx = 0, .cursor = &cursor }};
    const opts: Options = .{ .topic = "t", .start = .offset };
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    var scratch: std.Io.Writer.Allocating = .init(alloc);
    defer scratch.deinit();
    var count: u64 = 0;
    var progress = false;
    var outcomes = [_]FetchOutcome{.retry};
    var session: FetchSession = .{};
    var e = Encoder.init(alloc);
    defer e.deinit();
    var expires: std.Io.Timestamp = undefined;
    for ([_]protocol.ErrorCode{ .none, .none, .offset_out_of_range, .not_leader_or_follower, .unknown_leader_epoch, .fenced_leader_epoch }, 0..) |code, step| {
        e.reset();
        try e.i32v(0);
        try e.i16v(0);
        try e.i32v(0);
        try e.compactArrayLen(1);
        try e.compactString("t");
        try e.compactArrayLen(1);
        try e.i32v(0);
        try e.i16v(@intCast(@backingInt(code)));
        try e.i64v(12);
        try e.i64v(12);
        try e.i64v(0);
        try e.compactArrayLen(0);
        try e.i32v(if (step == 0) 2 else -1);
        try e.compactBytes(null);
        try e.tagBuffer();
        try e.tagBuffer();
        try e.tagBuffer();
        if (code != .none) cursor.preferred_read_replica = 2;
        const node: i32 = if (step == 0) 1 else 2;
        const before = std.Io.Timestamp.now(c.io, .awake);
        _ = try decodeFetch(&c, alloc, opts, &parts, e.written(), &outcomes, &out.writer, &scratch, &count, &progress, .{ .session = &session, .node = node });
        if (step == 0) {
            try std.testing.expectEqual(@as(i32, 2), cursor.preferred_read_replica);
            expires = cursor.preferred_read_replica_expires.?;
            const minimum_expiry = before.addDuration(.fromMilliseconds(preferred_replica_ttl_ms));
            try std.testing.expect(expires.nanoseconds >= minimum_expiry.nanoseconds);
            try std.testing.expectEqual(@as(i32, 1), cursor.fetchNode(&c, before));
            try c.brokers.put(alloc, 2, .{ .host = try alloc.dupe(u8, "follower"), .port = 9092 });
            try std.testing.expectEqual(@as(i32, 2), cursor.fetchNode(&c, before));
        } else if (code == .none) {
            try std.testing.expectEqual(expires, cursor.preferred_read_replica_expires.?);
            try std.testing.expectEqual(@as(i32, 2), cursor.fetchNode(&c, expires.addDuration(.fromMilliseconds(-1))));
            try std.testing.expectEqual(@as(i32, 1), cursor.fetchNode(&c, expires));
        } else {
            try std.testing.expectEqual(FetchOutcome.retry, outcomes[0]);
            try std.testing.expectEqual(@as(i32, -1), cursor.preferred_read_replica);
            try std.testing.expectEqual(@as(i32, 1), cursor.fetchNode(&c, before));
            try std.testing.expectEqual(@as(i64, 10), cursor.offset);
            try std.testing.expect(cursor.inReplicaCooldown(before));
            const leader: FetchTarget = .{ .node = 1 };
            try std.testing.expectEqualStrings("", leader.rackId(cfg.client_rack, &parts, before));
            try std.testing.expectEqualStrings(cfg.client_rack, leader.rackId(cfg.client_rack, &parts, cursor.preferred_replica_cooldown_until.?));
        }
    }
}

test "a failed preferred-replica connection disables rack redirects for the leader batch" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const cfg: config.Config = .{ .bootstrap_servers = &.{}, .client_rack = "west-1" };
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    var c = client.Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var sessions: FetchSessions = .{};
    defer sessions.deinit(alloc);
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    var scratch: std.Io.Writer.Allocating = .init(alloc);
    defer scratch.deinit();

    const now = std.Io.Timestamp.now(io, .awake);
    var healthy: Cursor = .{ .pidx = 0, .leader = 1, .offset = 10 };
    var failed: Cursor = .{
        .pidx = 1,
        .leader = 1,
        .offset = 11,
        .preferred_read_replica = 2,
        .preferred_read_replica_expires = now.addDuration(.fromMilliseconds(preferred_replica_ttl_ms)),
    };
    const parts = [_]FetchPart{ .{ .pidx = 0, .cursor = &healthy }, .{ .pidx = 1, .cursor = &failed } };
    var count: u64 = 0;
    var progress = false;
    const outcomes = try fetchBroker(&c, &sessions, arena.allocator(), .{ .topic = "t" }, .{ .node = 2 }, parts[1..], &out.writer, &scratch, &count, &progress, null);
    try std.testing.expectEqualSlices(FetchOutcome, &.{.retry}, outcomes);
    try std.testing.expectEqual(@as(i32, 1), failed.fetchNode(&c, now));
    try std.testing.expectEqual(@as(i32, -1), failed.preferred_read_replica);
    const leader: FetchTarget = .{ .node = 1 };
    try std.testing.expectEqualStrings("", leader.rackId(cfg.client_rack, &parts, now));
    try std.testing.expectEqualStrings("west-1", leader.rackId(cfg.client_rack, &parts, failed.preferred_replica_cooldown_until.?));
}

test "group fetch negotiates topic-ID encoding and retries UNKNOWN_TOPIC_ID" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const id: [16]u8 = @splat(4);
    const broker = 1;
    const Mock = struct {
        fn serve(peer: *std.Io.net.Stream) !void {
            var rbuf: [256]u8 = undefined;
            var wbuf: [256]u8 = undefined;
            var r = peer.reader(io, &rbuf);
            var w = peer.writer(io, &wbuf);
            var e = Encoder.init(alloc);
            defer e.deinit();
            const len = try r.interface.takeInt(u32, .big);
            var frame: [256]u8 = undefined;
            try r.interface.readSliceAll(frame[0..len]);
            var d = Decoder.init(frame[0..len]);
            try std.testing.expectEqual(protocol.api_key.fetch, try d.i16v());
            try std.testing.expectEqual(@as(i16, 13), try d.i16v());
            const correlation_id = try d.i32v();
            const client_len = try d.i16v();
            try d.skip(@intCast(client_len));
            try d.tagBuffer();
            try d.skip(17);
            try std.testing.expectEqual(@as(i32, 0), try d.i32v());
            try std.testing.expectEqual(@as(i32, 0), try d.i32v());
            try std.testing.expectEqual(@as(i64, 1), try d.compactArrayLen());
            try std.testing.expectEqualSlices(u8, &id, d.data[d.pos..][0..16]);
            try d.skip(16);
            try std.testing.expectEqual(@as(i64, 1), try d.compactArrayLen());
            try d.skip(32);
            try d.tagBuffer();
            try d.tagBuffer();
            try std.testing.expectEqual(@as(i64, 0), try d.compactArrayLen());
            try std.testing.expectEqualStrings("west-1", (try d.compactString()).?);

            try e.i32v(correlation_id);
            try e.tagBuffer();
            try e.i32v(0);
            try e.i16v(@backingInt(protocol.ErrorCode.unknown_topic_id));
            try e.i32v(0);
            try e.compactArrayLen(0);
            try e.tagBuffer();
            try w.interface.writeInt(u32, @intCast(e.written().len), .big);
            try w.interface.writeAll(e.written());
            try w.interface.flush();
        }
    };
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{}, .client_rack = "west-1" };
    var c = client.Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    c.topic_id = id;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const host = "127.0.0.1";
    const addr = try std.Io.net.IpAddress.parseIp4(host, 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    try c.conns.ensureUnusedCapacity(alloc, 1);
    const conn = try transport.connect(io, alloc, &env, host, server.socket.address.getPort(), null, null);
    conn.fetch_by_id = true;
    c.conns.putAssumeCapacity(client.Client.connKey(broker, 0), conn);
    var peer = try server.accept(io);
    defer peer.close(io);
    var job = try io.concurrent(Mock.serve, .{&peer});
    defer job.cancel(io) catch {};

    const opts: Options = .{ .topic = "t", .group = "g" };
    const now = std.Io.Timestamp.now(io, .awake);
    var group: GroupSession = .{ .c = &c, .opts = opts, .member = @splat('m'), .last_heartbeat = now, .last_record = now };
    defer group.fetch_sessions.deinit(alloc);
    var cursor: Cursor = .{ .pidx = 0, .leader = broker, .offset = 7 };
    const parts = [_]FetchPart{.{ .pidx = 0, .cursor = &cursor }};
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    var scratch: std.Io.Writer.Allocating = .init(alloc);
    defer scratch.deinit();
    var count: u64 = 0;
    var progress = false;
    const outcomes = try fetchBroker(&c, &group.fetch_sessions, arena.allocator(), opts, .{ .node = broker }, &parts, &out.writer, &scratch, &count, &progress, null);
    try job.await(io);
    try std.testing.expectEqualSlices(FetchOutcome, &.{.unknown_topic_id}, outcomes);
    try std.testing.expect(group.applyFetchOutcomes(&parts, outcomes));
    try std.testing.expect(cursor.leader_stale);
    try std.testing.expectEqual(@as(i64, 7), cursor.offset);
}

test "group idle startup fetches queued records from the leader without a rack" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Mock = struct {
        fn serve(peer: *std.Io.net.Stream) !void {
            var rbuf: [256]u8 = undefined;
            var wbuf: [256]u8 = undefined;
            var r = peer.reader(io, &rbuf);
            var w = peer.writer(io, &wbuf);
            const len = try r.interface.takeInt(u32, .big);
            var frame: [256]u8 = undefined;
            try r.interface.readSliceAll(frame[0..len]);
            var d = Decoder.init(frame[0..len]);
            try std.testing.expectEqual(protocol.api_key.fetch, try d.i16v());
            try std.testing.expectEqual(protocol.version.fetch, try d.i16v());
            const correlation_id = try d.i32v();
            try d.skip(@intCast(try d.i16v()));
            try d.tagBuffer();
            _ = try d.i32v(); // replica_id
            try std.testing.expectEqual(@as(i32, 0), try d.i32v()); // max_wait_ms
            try d.skip(17);
            try std.testing.expectEqual(@as(i64, 1), try d.compactArrayLen());
            try std.testing.expectEqualStrings("t", (try d.compactString()).?);
            try std.testing.expectEqual(@as(i64, 1), try d.compactArrayLen());
            try d.skip(32);
            try d.tagBuffer();
            try d.tagBuffer();
            try std.testing.expectEqual(@as(i64, 0), try d.compactArrayLen());
            try std.testing.expectEqualStrings("", (try d.compactString()).?);

            var batch = Encoder.init(alloc);
            defer batch.deinit();
            try protocol.encodeRecordBatch(&batch, &.{.{ .value = "queued" }}, 0, -1, -1, -1, false, .none);
            var e = Encoder.init(alloc);
            defer e.deinit();
            try e.i32v(correlation_id);
            try e.tagBuffer();
            try e.i32v(0);
            try e.i16v(0);
            try e.i32v(0);
            try e.compactArrayLen(1);
            try e.compactString("t");
            try e.compactArrayLen(1);
            try e.i32v(0);
            try e.i16v(0);
            try e.i64v(1);
            try e.i64v(1);
            try e.i64v(0);
            try e.compactArrayLen(0);
            try e.i32v(-1);
            try e.compactBytes(batch.written());
            try e.tagBuffer();
            try e.tagBuffer();
            try e.tagBuffer();
            try w.interface.writeInt(u32, @intCast(e.written().len), .big);
            try w.interface.writeAll(e.written());
            try w.interface.flush();
        }
    };
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{}, .client_rack = "west-1" };
    var c = client.Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const host = "127.0.0.1";
    const addr = try std.Io.net.IpAddress.parseIp4(host, 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    try c.conns.ensureUnusedCapacity(alloc, 1);
    const port = server.socket.address.getPort();
    const conn = try transport.connect(io, alloc, &env, host, port, null, null);
    c.conns.putAssumeCapacity(client.Client.connKey(1, 0), conn);
    try c.brokers.put(alloc, 2, .{ .host = try alloc.dupe(u8, host), .port = 1 });
    var peer = try server.accept(io);
    defer peer.close(io);
    var job = try io.concurrent(Mock.serve, .{&peer});
    defer job.cancel(io) catch {};

    const now = std.Io.Timestamp.now(io, .awake);
    var group: GroupSession = .{
        .c = &c,
        .opts = .{ .topic = "t", .group = "g", .format = .value },
        .member = @splat('m'),
        .last_heartbeat = now,
        .last_record = now,
        .assignment_seen = true,
        .startup_deadline = now.addDuration(.fromMilliseconds(group_session_assumed_ms)),
    };
    defer group.fetch_sessions.deinit(alloc);
    defer group.owned.deinit(alloc);
    try group.owned.append(alloc, .{
        .pidx = 0,
        .leader = 1,
        .offset = 0,
        .initial_fetch_pending = true,
        .preferred_read_replica = 2,
        .preferred_read_replica_expires = now.addDuration(.fromMilliseconds(preferred_replica_ttl_ms)),
    });
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    var scratch: std.Io.Writer.Allocating = .init(alloc);
    defer scratch.deinit();
    var count: u64 = 0;
    const cursor = &group.owned.items[0];
    const parts = [_]FetchPart{.{ .pidx = 0, .cursor = cursor }};
    var opts = group.opts;
    opts.fetch_wait_ms = 0;
    const target = group.fetchTarget(cursor.*, now);
    var progress = false;
    const outcomes = try fetchBroker(&c, &group.fetch_sessions, arena.allocator(), opts, target, &parts, &out.writer, &scratch, &count, &progress, &group);
    try std.testing.expect(!group.applyFetchOutcomes(&parts, outcomes));
    try group.finishStartupIfReady(now);
    try std.testing.expect(group.startup_deadline == null);
    try std.testing.expectEqual(@as(i32, 2), group.fetchTarget(cursor.*, now).node);
    try std.testing.expectEqual(@as(u64, 1), count);
    try job.await(io);
    try std.testing.expectEqualStrings("queued\n", out.written());
}

const FetchReply = struct { session: *FetchSession, node: i32, group: ?*GroupSession = null };

fn fetchReplicaError(code: protocol.ErrorCode) bool {
    return switch (code) {
        .not_leader_or_follower, .fenced_leader_epoch, .unknown_leader_epoch, .offset_out_of_range, .network_exception => true,
        else => false,
    };
}

fn decodeFetch(
    c: *client.Client,
    alloc: std.mem.Allocator,
    opts: Options,
    parts: []const FetchPart,
    response: []const u8,
    outcomes: []FetchOutcome,
    out: *std.Io.Writer,
    scratch: *std.Io.Writer.Allocating,
    count: *u64,
    progress: *bool,
    reply: ?FetchReply,
) ![]const FetchOutcome {
    const node = if (reply) |r| r.node else parts[0].cursor.leader;
    const session = if (reply) |r| r.group else null;
    var d = Decoder.init(response);
    const throttle_ms: u64 = @intCast(@max(0, try d.i32v()));
    const top_code: protocol.ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
    const response_session_id = try d.i32v();
    const idle_expired = if (opts.fetch_idle_deadline) |deadline| std.Io.Timestamp.now(c.io, .awake).nanoseconds >= deadline.nanoseconds else false;
    if (top_code != .none) {
        if (reply) |r| r.session.reset();
        if (idle_expired) return error.FetchIdleExpired;
        if (fetchReplicaError(top_code)) for (parts) |part| {
            _ = part.cursor.failPreferredReplica(node, c);
        };
        if (top_code == .fetch_session_id_not_found or top_code == .invalid_fetch_session_epoch) return outcomes;
        if (top_code == .unknown_topic_id and opts.fetch_topic_id != null) {
            @memset(outcomes, .unknown_topic_id);
            return outcomes;
        }
        if (top_code.retriable()) {
            c.dropNode(node);
            return outcomes;
        }
        c.setErr("fetch from broker {d}: {s}", .{ node, top_code.name() });
        return error.FetchFailed;
    }
    if (reply) |r| {
        // A successful incremental reply need not repeat unchanged partitions.
        if (r.session.next_epoch > 0) for (parts, outcomes) |part, *outcome| {
            if (r.session.sent.contains(part.pidx)) outcome.* = .unchanged;
        };
        r.session.accept(response_session_id);
    }
    if (idle_expired) return error.FetchIdleExpired;
    const topics = try d.compactArrayLen();
    var has_records = false;
    var has_partition_error = false;
    var ti: i64 = 0;
    while (ti < topics) : (ti += 1) {
        if (opts.fetch_topic_id) |expected| {
            try d.skip(16);
            if (!std.mem.eql(u8, &expected, response[d.pos - 16 .. d.pos])) return error.MalformedResponse;
        } else _ = try d.compactString();
        const nparts = try d.compactArrayLen();
        var pi: i64 = 0;
        while (pi < nparts) : (pi += 1) {
            const pidx = try d.i32v();
            const code: protocol.ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
            const high_watermark = try d.i64v();
            const last_stable_offset = try d.i64v();
            const end_offset = if (opts.isolation == .read_committed) last_stable_offset else high_watermark;
            _ = try d.i64v();
            const aborted_count: usize = @intCast(@max(0, try d.compactArrayLen()));
            if (aborted_count > (d.data.len - d.pos) / 17) return error.Truncated;
            const aborted: []protocol.AbortedTransaction = if (opts.isolation == .read_committed and aborted_count > 0)
                try alloc.alloc(protocol.AbortedTransaction, aborted_count)
            else
                &.{};
            defer if (aborted.len > 0) alloc.free(aborted);
            for (0..aborted_count) |i| {
                const producer_id = try d.i64v();
                const first_offset = try d.i64v();
                try d.tagBuffer();
                if (i < aborted.len) aborted[i] = .{ .producer_id = producer_id, .first_offset = first_offset };
            }
            const preferred_read_replica = try d.i32v();
            const records = try d.compactBytes();
            const diverging = try divergingEpoch(&d);
            const partition_has_records = if (records) |blob| blob.len > 0 else false;
            has_records = has_records or partition_has_records;
            has_partition_error = has_partition_error or code != .none;
            const part_idx = for (parts, 0..) |part, idx| {
                if (part.pidx == pidx) break idx;
            } else continue;
            const part = parts[part_idx];
            if (code != .none) outcomes[part_idx] = .retry;
            if (fetchReplicaError(code) and part.cursor.failPreferredReplica(node, c) and code == .offset_out_of_range) {
                // A follower can lag the fetch position. Only the leader can reset it.
                if (opts.stats) |s| s.notePartitionLag(pidx, null);
                continue;
            }
            if (code == .offset_out_of_range) {
                if (opts.stats) |s| s.notePartitionLag(pidx, null);
                const start = part.cursor.offsetResetStart(opts.start) orelse {
                    try reportOffsetRange(c, alloc, opts, part.cursor);
                    return error.OffsetOutOfRange;
                };
                resetOffset(c, alloc, opts, part.cursor, start) catch |err| {
                    if (err != error.RetryFetch) return err;
                    continue;
                };
                c.vlog("partition {d}: offset out of range; reset to {d}", .{ pidx, part.cursor.offset });
                outcomes[part_idx] = .offset_reset;
                continue;
            }
            if (code != .none) {
                if (opts.fetch_topic_id != null and code == .unknown_topic_id) {
                    outcomes[part_idx] = .unknown_topic_id;
                    continue;
                }
                if (code.retriable()) {
                    continue;
                }
                c.setErr("fetch partition {d}: {s}", .{ pidx, code.name() });
                return error.FetchFailed;
            }
            if (diverging) |point| {
                outcomes[part_idx] = .retry;
                if (node != part.cursor.leader) {
                    _ = part.cursor.failPreferredReplica(node, c);
                    continue;
                }
                if (point.end_offset >= part.cursor.offset) {
                    // The leader lacks the fetched epoch but not the position; ask with one it has.
                    part.cursor.position_epoch = point.epoch;
                    outcomes[part_idx] = .offset_reset;
                } else if (try handleTruncation(c, alloc, opts, part, point.epoch, point.end_offset)) {
                    outcomes[part_idx] = .offset_reset;
                }
                continue;
            }
            if (preferred_read_replica >= 0) {
                part.cursor.preferred_read_replica = preferred_read_replica;
                part.cursor.preferred_read_replica_expires = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(preferred_replica_ttl_ms));
            }
            if (opts.isolation == .read_committed and last_stable_offset < 0 and partition_has_records) {
                c.setErr("fetch partition {d}: read-committed response with records has invalid last stable offset {d}", .{ pidx, last_stable_offset });
                return error.FetchFailed;
            }
            part.cursor.hidden_records = opts.isolation == .read_committed and last_stable_offset >= 0 and
                @max(last_stable_offset, part.cursor.offset) < high_watermark;
            var range = Range{};
            var next_from_batches: ?i64 = null;
            var limited = false;
            var batch_epoch: i32 = -1;
            const previous_offset = part.cursor.offset;
            if (records) |blob| {
                const started = if (session) |s| s.startupOutputStarted() else null;
                defer if (session) |s| s.startupOutputFinished(started);
                var ctx = RecordSink{
                    .out = out,
                    .count = count,
                    .max = opts.max_records,
                    .min_offset = part.cursor.offset,
                    .range = &range,
                    .stats = opts.stats,
                    .format = if (opts.controls) |controls| controls.format else opts.format,
                    .topic = opts.topic,
                    .pidx = pidx,
                    .color = opts.color,
                    .scratch = scratch,
                };
                next_from_batches = protocol.decodeBatches(alloc, blob, .{
                    .end_offset = end_offset,
                    .aborted = aborted,
                    .batch_epoch = &batch_epoch,
                }, &ctx, onRecord) catch |err| switch (err) {
                    error.RecordLimit => null,
                    error.WriteFailed => return error.WriteFailed,
                    else => {
                        c.setErr("decode fetch partition {d}: {s}", .{ pidx, @errorName(err) });
                        return error.FetchFailed;
                    },
                };
                limited = ctx.limited;
            }
            if (range.last) |last| {
                if (part.cursor.offset <= last + 1) part.cursor.offset = last + 1;
            }
            if (next_from_batches) |next| {
                if (opts.group == null or !limited) {
                    if (part.cursor.offset < next) part.cursor.offset = next;
                }
            }
            if (part.cursor.offset > previous_offset) part.cursor.position_epoch = batch_epoch;
            if (opts.stats) |s| s.notePartitionLag(pidx, if (high_watermark >= 0 and part.cursor.offset >= 0)
                @max(0, high_watermark - part.cursor.offset)
            else
                null);
            if (opts.group != null) {
                // A successful Fetch also completes the offset-only fallback
                // for brokers without OffsetForLeaderEpoch support.
                part.cursor.validate_position = false;
                const had_dirty_records = pendingCommit(part.cursor.*) != null and !part.cursor.empty_fetch_only;
                part.cursor.emitted = part.cursor.offset;
                part.cursor.emitted_epoch = part.cursor.position_epoch;
                part.cursor.empty_fetch_only = !had_dirty_records and range.first == null and !limited;
            }
            part.cursor.discovery_fetch_pending = false;
            outcomes[part_idx] = .success;
            if (limited) {
                progress.* = true;
                // No more requests or decoding after the last requested record.
                for (outcomes) |*outcome| {
                    if (outcome.* == .retry) outcome.* = .throttled;
                }
                return outcomes;
            }
            const boundary = if (opts.isolation == .read_committed) "last stable offset" else "high watermark";
            if (range.first != null) {
                progress.* = true;
                c.vlog("fetch partition {d}: offsets {d}..{d}, {s} {d}, records bytes {d}", .{
                    pidx, range.first.?, range.last.?, boundary, end_offset, if (records) |blob| blob.len else 0,
                });
            } else {
                c.vlog("fetch partition {d}: offsets empty..empty, {s} {d}, records bytes {d}", .{
                    pidx, boundary, end_offset, if (records) |blob| blob.len else 0,
                });
            }
        }
        try d.tagBuffer();
    }
    try d.tagBuffer();
    if (throttle_ms > 0) {
        if (!has_records and !has_partition_error) {
            for (parts, outcomes) |part, *outcome| {
                if (opts.group != null and part.cursor.initial_fetch_pending and outcome.* == .success) continue;
                outcome.* = .throttled;
            }
        }
        var delay = if (opts.group != null) @min(throttle_ms, c.groupRemainingMs() catch 0) else throttle_ms;
        if (!progress.*) if (opts.fetch_idle_deadline) |deadline| {
            const remaining = std.Io.Timestamp.now(c.io, .awake).durationTo(deadline).toMilliseconds();
            delay = @min(delay, @as(u64, @intCast(@max(0, remaining))));
        };
        c.sleep(delay);
        if (opts.group == null) if (opts.fetch_idle_deadline) |deadline| {
            if (std.Io.Timestamp.now(c.io, .awake).nanoseconds >= deadline.nanoseconds) return error.FetchIdleExpired;
        };
    }
    return outcomes;
}

const Range = struct {
    first: ?i64 = null,
    last: ?i64 = null,
};

const RecordSink = struct {
    limited: bool = false,
    out: *std.Io.Writer,
    count: *u64,
    max: ?u64,
    min_offset: i64,
    range: *Range,
    stats: ?*stats.Stats,
    format: format_mod.Format,
    topic: []const u8,
    pidx: i32,
    color: bool = false,
    scratch: ?*std.Io.Writer.Allocating = null,
};

fn writeJsonRecord(w: *std.Io.Writer, topic: []const u8, pidx: i32, offset: i64, ts: i64, rec: protocol.Record) !void {
    try w.writeAll("{\"topic\":");
    try json.writeString(w, topic);
    try w.print(",\"partition\":{d},\"offset\":{d},\"timestamp\":{d},", .{ pidx, offset, ts });
    if (rec.key) |key| {
        try writeJsonBytesField(w, "key", "key_b64", key);
    } else {
        try w.writeAll("\"key\":null");
    }
    try w.writeAll(",\"headers\":[");
    for (rec.headers, 0..) |header, i| {
        if (i > 0) try w.writeByte(',');
        try w.writeByte('{');
        try writeJsonBytesField(w, "key", "key_b64", header.key);
        if (header.value) |value| {
            try w.writeByte(',');
            try writeJsonBytesField(w, "value", "value_b64", value);
        } else {
            try w.writeAll(",\"value\":null");
        }
        try w.writeByte('}');
    }
    try w.writeAll("],");
    if (rec.value) |value| {
        try writeJsonBytesField(w, "value", "value_b64", value);
    } else {
        try w.writeAll("\"value\":null");
    }
    try w.writeByte('}');
}

fn writeJsonBytesField(w: *std.Io.Writer, plain_name: []const u8, b64_name: []const u8, bytes: []const u8) !void {
    if (std.unicode.utf8ValidateSlice(bytes)) {
        try json.writeString(w, plain_name);
        try w.writeAll(":");
        try json.writeString(w, bytes);
    } else {
        try w.writeByte('"');
        try w.writeAll(b64_name);
        try w.writeAll("\":");
        try json.writeBase64String(w, bytes);
    }
}

/// key<TAB>[h: v<TAB>]*value — the shape `auto` and `tsv` share.
/// With `color` the key is cyan and each `name: value` header dim; the
/// TABs and the value stay plain.
fn writeTsvRecord(w: *std.Io.Writer, rec: protocol.Record, color: bool) !void {
    if (rec.key) |key| {
        if (color) try w.writeAll(term.cyan);
        try w.writeAll(key);
        if (color) try w.writeAll(term.reset);
    }
    try w.writeByte('\t');
    for (rec.headers) |header| {
        if (color) try w.writeAll(term.dim);
        try w.writeAll(header.key);
        try w.writeAll(": ");
        if (header.value) |value| try w.writeAll(value);
        if (color) try w.writeAll(term.reset);
        try w.writeByte('\t');
    }
    try w.writeAll(rec.value orelse "");
}

fn writeJsonRecordColored(
    w: *std.Io.Writer,
    scratch: *std.Io.Writer.Allocating,
    topic: []const u8,
    pidx: i32,
    offset: i64,
    ts: i64,
    rec: protocol.Record,
) !void {
    scratch.clearRetainingCapacity();
    try writeJsonRecord(&scratch.writer, topic, pidx, offset, ts, rec);
    try term.writeJsonColored(w, scratch.written());
}

fn onRecord(ctx: *RecordSink, offset: i64, timestamp_ms: i64, rec: protocol.Record) !void {
    if (offset < ctx.min_offset) return;
    if (ctx.stats) |s| s.beforeOutput();
    const value = rec.value orelse "";
    switch (ctx.format) {
        .json => if (ctx.color)
            try writeJsonRecordColored(ctx.out, ctx.scratch.?, ctx.topic, ctx.pidx, offset, timestamp_ms, rec)
        else
            try writeJsonRecord(ctx.out, ctx.topic, ctx.pidx, offset, timestamp_ms, rec),
        .value => try ctx.out.writeAll(value),
        .tsv => try writeTsvRecord(ctx.out, rec, ctx.color),
        .auto, .csv => if (rec.key == null and rec.headers.len == 0)
            try ctx.out.writeAll(value)
        else
            try writeTsvRecord(ctx.out, rec, ctx.color),
    }
    try ctx.out.writeByte('\n');
    ctx.count.* += 1;
    if (ctx.stats) |s| {
        s.addPartition(ctx.pidx, 1, value.len + if (rec.key) |key| key.len else 0);
        s.noteOffset(ctx.pidx, offset);
    }
    ctx.range.first = ctx.range.first orelse offset;
    ctx.range.last = offset;
    if (ctx.max) |max| if (ctx.count.* >= max) {
        ctx.limited = true;
        return error.RecordLimit;
    };
}

fn resetOffset(c: *client.Client, alloc: std.mem.Allocator, opts: Options, cursor: *Cursor, start: Options.Start) !void {
    const part = [_]ListPart{.{ .pidx = cursor.pidx, .cursor = cursor }};
    try listOffsetsLeader(c, alloc, opts.topic, &part, start, opts.isolation);
    if (cursor.position_source == .saved) cursor.position_source = .saved_reset;
    cursor.hidden_records = false;
}

test "offset reset evicts the ListOffsets socket after timeout or EOF and reconnects" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const host = "127.0.0.1";
    const broker = 1;
    const key = client.Client.connKey(broker, 0);
    const opts: Options = .{ .topic = "t", .start = .earliest };
    const reset_offset = 7;
    const MockBroker = struct {
        fn readRequest(r: *std.Io.Reader, api: i16, version: i16) !i32 {
            const len = try r.takeInt(u32, .big);
            try std.testing.expect(len >= 8);
            try std.testing.expectEqual(api, try r.takeInt(i16, .big));
            try std.testing.expectEqual(version, try r.takeInt(i16, .big));
            const corr = try r.takeInt(i32, .big);
            try r.discardAll(len - 8);
            return corr;
        }

        fn writeResponse(w: *std.Io.Writer, e: *Encoder) !void {
            try w.writeInt(u32, @intCast(e.written().len), .big);
            try w.writeAll(e.written());
            try w.flush();
        }

        fn serveRetry(server: *std.Io.net.Server) !void {
            const peer = try server.accept(io);
            defer peer.close(io);
            var rbuf: [128]u8 = undefined;
            var wbuf: [128]u8 = undefined;
            var r = peer.reader(io, &rbuf);
            var w = peer.writer(io, &wbuf);
            var e = Encoder.init(alloc);
            defer e.deinit();

            try e.i32v(try readRequest(&r.interface, protocol.api_key.api_versions, protocol.version.api_versions));
            try e.i16v(0);
            try e.compactArrayLen(4);
            for ([_][2]i16{
                .{ protocol.api_key.produce, protocol.version.produce },
                .{ protocol.api_key.metadata, protocol.version.metadata },
                .{ protocol.api_key.fetch, protocol.version.fetch },
                .{ protocol.api_key.list_offsets, protocol.version.list_offsets },
            }) |api| {
                try e.i16v(api[0]);
                try e.i16v(api[1]);
                try e.i16v(api[1]);
                try e.tagBuffer();
            }
            try e.i32v(0);
            try e.tagBuffer();
            try writeResponse(&w.interface, &e);

            e.reset();
            try e.i32v(try readRequest(&r.interface, protocol.api_key.list_offsets, protocol.version.list_offsets));
            try e.tagBuffer();
            try e.i32v(0);
            try e.compactArrayLen(1);
            try e.compactString(opts.topic);
            try e.compactArrayLen(1);
            try e.i32v(0);
            try e.i16v(0);
            try e.i64v(0);
            try e.i64v(reset_offset);
            try e.i32v(0);
            try e.tagBuffer();
            try e.tagBuffer();
            try e.tagBuffer();
            try writeResponse(&w.interface, &e);
        }
    };

    for ([_]enum { timeout, eof }{ .timeout, .eof }) |fault| {
        var env: std.process.Environ.Map = .init(alloc);
        defer env.deinit();
        const cfg: config.Config = .{ .bootstrap_servers = &.{} };
        var c = client.Client.init(alloc, io, &env, &cfg);
        defer c.deinit();
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const addr = try std.Io.net.IpAddress.parseIp4(host, 0);
        var server = try addr.listen(io, .{});
        defer server.deinit(io);
        const port = server.socket.address.getPort();
        try c.brokers.ensureUnusedCapacity(alloc, 1);
        c.brokers.putAssumeCapacity(broker, .{ .host = try alloc.dupe(u8, host), .port = port });
        try c.conns.ensureUnusedCapacity(alloc, 1);
        const conn = try transport.connect(io, alloc, &env, host, port, null, null);
        conn.list_offsets_supported = true;
        c.conns.putAssumeCapacity(key, conn);
        const peer = try server.accept(io);
        defer peer.close(io);
        switch (fault) {
            .timeout => conn.setReadDeadline(std.Io.Timestamp.now(io, .awake).addDuration(.fromMilliseconds(20))),
            .eof => try peer.shutdown(io, .send),
        }

        var cursor: Cursor = .{ .pidx = 0, .leader = broker, .offset = 0 };
        try std.testing.expectError(error.RetryFetch, resetOffset(&c, arena.allocator(), opts, &cursor, opts.start));
        try std.testing.expect(!c.conns.contains(key));
        try std.testing.expectEqual(@as(i64, 0), cursor.offset);

        var retry = try io.concurrent(MockBroker.serveRetry, .{&server});
        defer retry.cancel(io) catch {};
        try resetOffset(&c, arena.allocator(), opts, &cursor, opts.start);
        try retry.await(io);
        try std.testing.expectEqual(@as(i64, reset_offset), cursor.offset);
        try std.testing.expectEqual(@as(i32, 0), cursor.position_epoch);
    }
}

test "timestamp misses fall back to end before a concurrent append" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const host = "127.0.0.1";
    const broker = 1;
    const FakeBroker = struct {
        fn serve(peer: *std.Io.net.Stream) !void {
            var rbuf: [256]u8 = undefined;
            var wbuf: [256]u8 = undefined;
            var r = peer.reader(io, &rbuf);
            var w = peer.writer(io, &wbuf);
            var e = Encoder.init(alloc);
            defer e.deinit();
            for (0..2) |request| {
                var buf: [128]u8 = undefined;
                const len = try r.interface.takeInt(u32, .big);
                const body = try r.interface.readSliceShort(buf[0..len]);
                try std.testing.expectEqual(len, body);
                try std.testing.expectEqual(protocol.api_key.list_offsets, std.mem.readInt(i16, buf[0..2], .big));
                const ts = std.mem.readInt(i64, buf[len - 11 ..][0..8], .big);
                // The log end grows from 7 to 8 between requests, while
                // neither lookup has a record matching the timestamp.
                const offset: i64 = if (ts == -1) 7 + @as(i64, @intCast(request)) else -1;
                e.reset();
                try e.i32v(std.mem.readInt(i32, buf[4..8], .big));
                try e.tagBuffer();
                try e.i32v(0);
                try e.compactArrayLen(1);
                try e.compactString("t");
                try e.compactArrayLen(1);
                try e.i32v(0);
                try e.i16v(0);
                try e.i64v(-1);
                try e.i64v(offset);
                try e.i32v(0);
                try e.tagBuffer();
                try e.tagBuffer();
                try e.tagBuffer();
                try w.interface.writeInt(u32, @intCast(e.written().len), .big);
                try w.interface.writeAll(e.written());
                try w.interface.flush();
            }
        }
    };
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = client.Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const addr = try std.Io.net.IpAddress.parseIp4(host, 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    const port = server.socket.address.getPort();
    try c.conns.ensureUnusedCapacity(alloc, 1);
    const conn = try transport.connect(io, alloc, &env, host, port, null, null);
    conn.list_offsets_supported = true;
    c.conns.putAssumeCapacity(client.Client.connKey(broker, 0), conn);
    var peer = try server.accept(io);
    defer peer.close(io);
    var job = try io.concurrent(FakeBroker.serve, .{&peer});
    defer job.cancel(io) catch {};
    var cursors = [_]Cursor{.{ .pidx = 0, .leader = broker, .offset = -1 }};
    try resolveStart(&c, &arena, &cursors, .{ .topic = "t", .start = .time });
    try job.await(io);
    try std.testing.expectEqual(@as(i64, 7), cursors[0].offset);
}

fn reportOffsetRange(c: *client.Client, alloc: std.mem.Allocator, opts: Options, cursor: *Cursor) !void {
    const requested = cursor.offset;
    var probe = cursor.*;
    const part = [_]ListPart{.{ .pidx = probe.pidx, .cursor = &probe }};
    listOffsetsLeader(c, alloc, opts.topic, &part, .earliest, opts.isolation) catch {
        c.setErr("offset {d} is out of range for partition {d}", .{ requested, cursor.pidx });
        return;
    };
    const log_start = probe.offset;
    listOffsetsLeader(c, alloc, opts.topic, &part, .latest, .read_uncommitted) catch {
        c.setErr("offset {d} is out of range for partition {d}", .{ requested, cursor.pidx });
        return;
    };
    const high_watermark = probe.offset;
    var boundary_buf: [96]u8 = undefined;
    const boundary = if (opts.isolation == .read_committed) blk: {
        listOffsetsLeader(c, alloc, opts.topic, &part, .latest, .read_committed) catch break :blk "";
        break :blk std.fmt.bufPrint(&boundary_buf, "; last stable offset {d}", .{probe.offset}) catch unreachable;
    } else "";
    c.setErr("offset {d} is out of range for partition {d}: log start offset {d}; high watermark {d}{s}", .{
        requested, cursor.pidx, log_start, high_watermark, boundary,
    });
}

test "json record output escapes and includes metadata" {
    var buf: [512]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    const headers = [_]protocol.Header{ .{ .key = "h", .value = "v" }, .{ .key = "n", .value = null } };
    try writeJsonRecord(&w, "t", 2, 41, 1700000000000, .{ .key = "k\"q", .value = "line\nbreak\ttab", .headers = &headers });
    try std.testing.expectEqualStrings(
        "{\"topic\":\"t\",\"partition\":2,\"offset\":41,\"timestamp\":1700000000000,\"key\":\"k\\\"q\",\"headers\":[{\"key\":\"h\",\"value\":\"v\"},{\"key\":\"n\",\"value\":null}],\"value\":\"line\\nbreak\\ttab\"}",
        w.buffered(),
    );
}

test "json record output without key or headers" {
    var buf: [256]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try writeJsonRecord(&w, "t", 0, 0, -1, .{ .value = "x" });
    try std.testing.expectEqualStrings(
        "{\"topic\":\"t\",\"partition\":0,\"offset\":0,\"timestamp\":-1,\"key\":null,\"headers\":[],\"value\":\"x\"}",
        w.buffered(),
    );
}

test "json record output distinguishes tombstone and empty values" {
    var buf: [256]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try writeJsonRecord(&w, "t", 0, 0, 1, .{ .key = "k", .value = null });
    try std.testing.expectEqualStrings(
        "{\"topic\":\"t\",\"partition\":0,\"offset\":0,\"timestamp\":1,\"key\":\"k\",\"headers\":[],\"value\":null}",
        w.buffered(),
    );
    w = .fixed(&buf);
    try writeJsonRecord(&w, "t", 0, 1, 1, .{ .key = "k", .value = "" });
    try std.testing.expectEqualStrings(
        "{\"topic\":\"t\",\"partition\":0,\"offset\":1,\"timestamp\":1,\"key\":\"k\",\"headers\":[],\"value\":\"\"}",
        w.buffered(),
    );
}

test "json record output base64-encodes binary fields" {
    var buf: [512]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    const headers = [_]protocol.Header{.{ .key = "h", .value = &.{0x80} }};
    try writeJsonRecord(&w, "t", 0, 1, 2, .{
        .key = &.{ 0, 0xff, 0x80 },
        .value = &.{ 1, 0x80, 0xfe, 0xff },
        .headers = &headers,
    });
    try std.testing.expectEqualStrings(
        "{\"topic\":\"t\",\"partition\":0,\"offset\":1,\"timestamp\":2,\"key_b64\":\"AP+A\",\"headers\":[{\"key\":\"h\",\"value_b64\":\"gA==\"}],\"value_b64\":\"AYD+/w==\"}",
        w.buffered(),
    );
}

test "json record output keeps valid UTF-8 and control bytes plain" {
    var buf: [512]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    const headers = [_]protocol.Header{.{ .key = "h", .value = "é😀\x01\t\n" }};
    try writeJsonRecord(&w, "t", 0, 1, 2, .{
        .key = "é😀",
        .value = "é😀\x01\t\n",
        .headers = &headers,
    });
    try std.testing.expectEqualStrings(
        "{\"topic\":\"t\",\"partition\":0,\"offset\":1,\"timestamp\":2,\"key\":\"é😀\",\"headers\":[{\"key\":\"h\",\"value\":\"é😀\\u0001\\t\\n\"}],\"value\":\"é😀\\u0001\\t\\n\"}",
        w.buffered(),
    );
}

test "json record output base64-encodes binary header names" {
    var buf: [512]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    const headers = [_]protocol.Header{.{ .key = "\xff", .value = "v" }};
    try writeJsonRecord(&w, "t", 0, 1, 2, .{ .value = "x", .headers = &headers });
    try std.testing.expectEqualStrings(
        "{\"topic\":\"t\",\"partition\":0,\"offset\":1,\"timestamp\":2,\"key\":null,\"headers\":[{\"key_b64\":\"/w==\",\"value\":\"v\"}],\"value\":\"x\"}",
        w.buffered(),
    );
}

test "text record output honors value and tsv formats" {
    var buf: [256]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    var count: u64 = 0;
    var range = Range{};
    const headers = [_]protocol.Header{.{ .key = "h", .value = "v" }};
    var sink = RecordSink{
        .out = &w,
        .count = &count,
        .max = null,
        .min_offset = 0,
        .range = &range,
        .stats = null,
        .format = .value,
        .topic = "t",
        .pidx = 0,
    };
    try onRecord(&sink, 0, 0, .{ .key = "k", .value = "val", .headers = &headers });
    try std.testing.expectEqualStrings("val\n", w.buffered());

    w = .fixed(&buf);
    sink.format = .tsv;
    try onRecord(&sink, 1, 0, .{ .value = "v2", .headers = &headers });
    try std.testing.expectEqualStrings("\th: v\tv2\n", w.buffered());

    w = .fixed(&buf);
    sink.format = .auto;
    try onRecord(&sink, 2, 0, .{ .value = "plain" });
    try onRecord(&sink, 3, 0, .{ .key = "k", .value = "v3" });
    try std.testing.expectEqualStrings("plain\nk\tv3\n", w.buffered());

    w = .fixed(&buf);
    sink.min_offset = 5;
    try onRecord(&sink, 4, 0, .{ .value = "before cursor" });
    try onRecord(&sink, 5, 0, .{ .value = "at cursor" });
    try std.testing.expectEqualStrings("at cursor\n", w.buffered());
    try std.testing.expectEqual(@as(u64, 5), count);
}

test "group leave preserves prior err_ctx when leave heartbeat fails" {
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = client.Client.init(alloc, std.testing.io, &env, &cfg);
    defer c.deinit();
    const now = std.Io.Timestamp.now(c.io, .awake);
    var session: GroupSession = .{
        .c = &c,
        .opts = .{ .topic = "t", .group = "g" },
        .member = @splat('m'),
        .epoch = 1,
        .last_heartbeat = now,
        .last_record = now,
    };
    c.setErr("fetch from broker 1: response exceeds 134217728 byte frame limit", .{});
    session.leave(false);
    try std.testing.expectEqualStrings(
        "fetch from broker 1: response exceeds 134217728 byte frame limit",
        c.errDetail(),
    );
}

test "recreated topic with same or overlapping partitions resets cursors instead of retaining stale offsets" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const host = "127.0.0.1";
    const broker: i32 = 1;
    const old_id: [16]u8 = @splat(0x11);
    const new_id: [16]u8 = @splat(0x22);

    const MockBroker = struct {
        fn readRequest(r: *std.Io.Reader, api: i16, version: i16) !i32 {
            const len = try r.takeInt(u32, .big);
            try std.testing.expect(len >= 8);
            try std.testing.expectEqual(api, try r.takeInt(i16, .big));
            try std.testing.expectEqual(version, try r.takeInt(i16, .big));
            const corr = try r.takeInt(i32, .big);
            try r.discardAll(len - 8);
            return corr;
        }

        fn writeResponse(w: *std.Io.Writer, e: *Encoder) !void {
            try w.writeInt(u32, @intCast(e.written().len), .big);
            try w.writeAll(e.written());
            try w.flush();
        }

        fn serveMetadata(server: *std.Io.net.Server, port: u16) !void {
            const peer = try server.accept(io);
            defer peer.close(io);
            var rbuf: [256]u8 = undefined;
            var wbuf: [256]u8 = undefined;
            var r = peer.reader(io, &rbuf);
            var w = peer.writer(io, &wbuf);
            var e = Encoder.init(alloc);
            defer e.deinit();

            // ApiVersions response
            try e.i32v(try readRequest(&r.interface, protocol.api_key.api_versions, protocol.version.api_versions));
            try e.i16v(0);
            try e.compactArrayLen(1);
            try e.i16v(protocol.api_key.metadata);
            try e.i16v(protocol.version.metadata);
            try e.i16v(protocol.version.metadata);
            try e.tagBuffer();
            try e.i32v(0);
            try e.tagBuffer();
            try writeResponse(&w.interface, &e);

            // Metadata v12 response with new topic_id and partitions 0, 1
            e.reset();
            try e.i32v(try readRequest(&r.interface, protocol.api_key.metadata, protocol.version.metadata));
            try e.tagBuffer();
            try e.i32v(0); // throttle_time_ms
            try e.compactArrayLen(1); // brokers
            try e.i32v(broker);
            try e.compactString(host);
            try e.i32v(@intCast(port));
            try e.compactString(null);
            try e.tagBuffer();
            try e.compactString(null); // cluster_id
            try e.i32v(broker); // controller_id
            try e.compactArrayLen(1); // topics
            try e.i16v(0); // error_code
            try e.compactString("t"); // name
            try e.raw(&new_id); // topic_id
            try e.i8v(0); // is_internal
            try e.compactArrayLen(2); // partitions
            for ([_]i32{ 0, 1 }) |pidx| {
                try e.i16v(0); // error_code
                try e.i32v(pidx); // partition_index
                try e.i32v(broker); // leader_id
                try e.i32v(1); // leader_epoch
                try e.compactArrayLen(1); // replica_nodes
                try e.i32v(broker);
                try e.compactArrayLen(1); // isr_nodes
                try e.i32v(broker);
                try e.compactArrayLen(0); // offline_replicas
                try e.tagBuffer();
            }
            try e.i32v(0); // topic_authorized_operations
            try e.tagBuffer();
            try e.tagBuffer();
            try writeResponse(&w.interface, &e);
        }
    };

    const addr = try std.Io.net.IpAddress.parseIp4(host, 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    const port = server.socket.address.getPort();

    var boot_buf: [32]u8 = undefined;
    const boot = try std.fmt.bufPrint(&boot_buf, "{s}:{d}", .{ host, port });
    var boots = [_][]const u8{boot};
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &boots };
    var c = client.Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    c.topic_id = old_id;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    const now = std.Io.Timestamp.now(io, .awake);
    var session: GroupSession = .{
        .c = &c,
        .opts = .{ .topic = "t", .group = "g" },
        .member = @splat('m'),
        .epoch = 2,
        .last_heartbeat = now,
        .last_record = now,
        .assignment_seen = true,
    };
    defer session.owned.deinit(alloc);
    try session.owned.append(alloc, .{ .topic_id = old_id, .pidx = 0, .leader = broker, .offset = 42, .emitted = 42, .committed = 42 });
    try session.owned.append(alloc, .{ .topic_id = old_id, .pidx = 1, .leader = broker, .offset = 99, .emitted = 99, .committed = 99 });
    defer session.fetch_sessions.deinit(alloc);
    (try session.fetch_sessions.get(alloc, broker, old_id)).accept(42);

    var srv = try io.concurrent(MockBroker.serveMetadata, .{ &server, port });
    defer srv.cancel(io) catch {};

    // Same partition IDs {0, 1}, but under a recreated topic_id!
    const assignment = [_]protocol.TopicAssignment{.{ .topic_id = new_id, .partitions = &.{ 0, 1 } }};
    session.initializeAssignment(&arena, &assignment) catch {};
    try srv.await(io);

    try std.testing.expectEqualSlices(u8, &new_id, &c.topic_id);
    try std.testing.expect(!session.fetch_sessions.brokers.contains(.{ .node = broker, .topic_id = old_id }));
    const fetch_session = try session.fetch_sessions.get(alloc, broker, old_id);
    try std.testing.expectEqual(@as(i32, 0), fetch_session.id);
    try std.testing.expectEqual(@as(i32, 0), fetch_session.next_epoch);
    try std.testing.expectEqual(@as(usize, 2), session.owned.items.len);
    // Cursors MUST be reset for the recreated topic, NOT left at stale offsets 42 / 99!
    for (session.owned.items) |cursor| {
        try std.testing.expect(cursor.awaiting_position);
        try std.testing.expectEqual(@as(i64, -1), cursor.offset);
        try std.testing.expectEqual(@as(i64, -1), cursor.emitted);
        try std.testing.expectEqual(@as(i64, -1), cursor.committed);
    }
}

test "revoke commit retries STALE_MEMBER_EPOCH and REQUEST_TIMED_OUT before releasing" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const host = "127.0.0.1";
    const broker: i32 = 1;
    const tid: [16]u8 = @splat(0x33);

    const MockBroker = struct {
        fn readHeader(r: *std.Io.Reader) !struct { api: i16, version: i16, corr: i32 } {
            const len = try r.takeInt(u32, .big);
            try std.testing.expect(len >= 8);
            const api = try r.takeInt(i16, .big);
            const version = try r.takeInt(i16, .big);
            const corr = try r.takeInt(i32, .big);
            try r.discardAll(len - 8);
            return .{ .api = api, .version = version, .corr = corr };
        }

        fn writeCommitReply(w: *std.Io.Writer, corr: i32, code: protocol.ErrorCode) !void {
            var e = Encoder.init(alloc);
            defer e.deinit();
            try e.i32v(corr);
            try e.tagBuffer();
            try e.i32v(0); // throttle_time_ms
            try e.compactArrayLen(1); // topics
            try e.compactString("t");
            try e.compactArrayLen(1); // partitions
            try e.i32v(0); // partition_index
            try e.i16v(@backingInt(code));
            try e.tagBuffer();
            try e.tagBuffer();
            try e.tagBuffer();
            try w.writeInt(u32, @intCast(e.written().len), .big);
            try w.writeAll(e.written());
            try w.flush();
        }

        fn writeFindCoordinatorReply(w: *std.Io.Writer, corr: i32, port: u16) !void {
            var e = Encoder.init(alloc);
            defer e.deinit();
            try e.i32v(corr);
            try e.tagBuffer();
            try e.i32v(0); // throttle_time_ms
            try e.compactArrayLen(1);
            try e.compactString("g");
            try e.i32v(broker);
            try e.compactString(host);
            try e.i32v(@intCast(port));
            try e.i16v(0); // error_code
            try e.uvarint(0); // null error_message
            try e.tagBuffer();
            try e.tagBuffer();
            try w.writeInt(u32, @intCast(e.written().len), .big);
            try w.writeAll(e.written());
            try w.flush();
        }

        fn serveStaleEpoch(server: *std.Io.net.Server, seen: *usize) !void {
            const peer = try server.accept(io);
            defer peer.close(io);
            var rbuf: [256]u8 = undefined;
            var wbuf: [256]u8 = undefined;
            var r = peer.reader(io, &rbuf);
            var w = peer.writer(io, &wbuf);
            for ([_]protocol.ErrorCode{ .stale_member_epoch, .none }) |code| {
                const hdr = try readHeader(&r.interface);
                try std.testing.expectEqual(protocol.api_key.offset_commit, hdr.api);
                try std.testing.expectEqual(protocol.version.offset_commit, hdr.version);
                seen.* += 1;
                try writeCommitReply(&w.interface, hdr.corr, code);
            }
        }

        fn serveRequestTimeout(server: *std.Io.net.Server, port: u16, commits_seen: *usize, find_coord_seen: *usize) !void {
            // Connection 1: control connection for FindCoordinator after coordinator invalidation.
            const ctrl = try server.accept(io);
            defer ctrl.close(io);
            // Connection 2: initial coordinator connection that returns REQUEST_TIMED_OUT.
            const coord1 = try server.accept(io);
            defer coord1.close(io);
            {
                var rbuf: [256]u8 = undefined;
                var wbuf: [256]u8 = undefined;
                var r = coord1.reader(io, &rbuf);
                var w = coord1.writer(io, &wbuf);
                const hdr = try readHeader(&r.interface);
                try std.testing.expectEqual(protocol.api_key.offset_commit, hdr.api);
                commits_seen.* += 1;
                try writeCommitReply(&w.interface, hdr.corr, .request_timed_out);
            }
            // After REQUEST_TIMED_OUT invalidates the coordinator, client must rediscover via FindCoordinator.
            {
                var rbuf: [256]u8 = undefined;
                var wbuf: [256]u8 = undefined;
                var r = ctrl.reader(io, &rbuf);
                var w = ctrl.writer(io, &wbuf);
                const hdr = try readHeader(&r.interface);
                try std.testing.expectEqual(protocol.api_key.find_coordinator, hdr.api);
                find_coord_seen.* += 1;
                try writeFindCoordinatorReply(&w.interface, hdr.corr, port);
            }
            // Connection 3: fresh coordinator connection for the retried OffsetCommit
            // (client sends ApiVersions on the new connection before retrying OffsetCommit).
            const coord2 = try server.accept(io);
            defer coord2.close(io);
            {
                var rbuf: [256]u8 = undefined;
                var wbuf: [256]u8 = undefined;
                var r = coord2.reader(io, &rbuf);
                var w = coord2.writer(io, &wbuf);
                var hdr = try readHeader(&r.interface);
                if (hdr.api == protocol.api_key.api_versions) {
                    var e = Encoder.init(alloc);
                    defer e.deinit();
                    try e.i32v(hdr.corr);
                    try e.i16v(0); // error_code
                    try e.compactArrayLen(3);
                    try e.i16v(protocol.api_key.metadata);
                    try e.i16v(protocol.version.metadata);
                    try e.i16v(protocol.version.metadata);
                    try e.tagBuffer();
                    try e.i16v(protocol.api_key.offset_commit);
                    try e.i16v(protocol.version.offset_commit);
                    try e.i16v(protocol.version.offset_commit);
                    try e.tagBuffer();
                    try e.i16v(protocol.api_key.find_coordinator);
                    try e.i16v(protocol.version.find_coordinator);
                    try e.i16v(protocol.version.find_coordinator);
                    try e.tagBuffer();
                    try e.i32v(0); // throttle_time_ms
                    try e.tagBuffer();
                    try w.interface.writeInt(u32, @intCast(e.written().len), .big);
                    try w.interface.writeAll(e.written());
                    try w.interface.flush();
                    hdr = try readHeader(&r.interface);
                }
                try std.testing.expectEqual(protocol.api_key.offset_commit, hdr.api);
                commits_seen.* += 1;
                try writeCommitReply(&w.interface, hdr.corr, .none);
            }
        }
    };

    // Case 1: STALE_MEMBER_EPOCH retries past a shorter heartbeat-sized c.group_deadline
    // using the rebalance-sized revoke_commit_timeout_ms budget, then restores c.group_deadline.
    {
        const addr = try std.Io.net.IpAddress.parseIp4(host, 0);
        var server = try addr.listen(io, .{});
        defer server.deinit(io);
        const port = server.socket.address.getPort();

        var env: std.process.Environ.Map = .init(alloc);
        defer env.deinit();
        const cfg: config.Config = .{ .bootstrap_servers = &.{} };
        var c = client.Client.init(alloc, io, &env, &cfg);
        defer c.deinit();
        c.topic_id = tid;
        c.coordinator_group = try alloc.dupe(u8, "g");
        c.coordinator_node = broker;
        const short_hb_deadline = std.Io.Timestamp.now(io, .awake).addDuration(.fromMilliseconds(20));
        c.group_deadline = short_hb_deadline;
        try c.api_ranges.put(alloc, protocol.api_key.offset_commit, .{
            .min = protocol.version.offset_commit,
            .max = protocol.version.offset_commit,
        });
        try c.brokers.ensureUnusedCapacity(alloc, 1);
        c.brokers.putAssumeCapacity(broker, .{ .host = try alloc.dupe(u8, host), .port = port });
        const ckey = (@as(u64, @as(u32, @bitCast(broker))) << 32) | 0xFFFF_FFFE;
        var seen: usize = 0;
        var srv = try io.concurrent(MockBroker.serveStaleEpoch, .{ &server, &seen });
        defer srv.cancel(io) catch {};
        const conn = try transport.connect(io, alloc, &env, host, port, null, null);
        try c.conns.ensureUnusedCapacity(alloc, 1);
        c.conns.putAssumeCapacity(ckey, conn);

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const now = std.Io.Timestamp.now(io, .awake);
        var session: GroupSession = .{
            .c = &c,
            .opts = .{ .topic = "t", .group = "g" },
            .member = @splat('m'),
            .epoch = 2,
            .revoke_commit_timeout_ms = 2000,
            .last_heartbeat = now,
            .last_record = now,
            .assignment_seen = true,
        };
        defer session.owned.deinit(alloc);
        defer session.lost_commits.deinit(alloc);
        try session.owned.append(alloc, .{ .pidx = 0, .leader = broker, .offset = 5, .emitted = 5, .committed = 2 });
        try session.owned.append(alloc, .{ .pidx = 1, .leader = broker, .offset = 3, .emitted = 3, .committed = 2 });
        for (session.owned.items) |*cursor| cursor.topic_id = tid;

        const assignment = [_]protocol.TopicAssignment{.{ .topic_id = tid, .partitions = &.{1} }};
        try session.initializeAssignment(&arena, &assignment);
        try srv.await(io);

        try std.testing.expectEqual(@as(usize, 2), seen);
        try std.testing.expectEqual(short_hb_deadline.nanoseconds, c.group_deadline.?.nanoseconds);
        try std.testing.expectEqual(@as(usize, 1), session.owned.items.len);
        try std.testing.expectEqual(@as(i32, 1), session.owned.items[0].pidx);
        try std.testing.expectEqual(@as(i64, 3), session.owned.items[0].committed);
        try std.testing.expectEqual(@as(?anyerror, null), session.uncommitted_loss);
        try std.testing.expectEqual(@as(usize, 0), session.lost_commits.items.len);
        try std.testing.expect(session.heartbeat_due);
    }

    // Case 2: REQUEST_TIMED_OUT invalidates the coordinator, rediscovers via FindCoordinator,
    // and retries OffsetCommit on a fresh coordinator connection before releasing.
    {
        const addr = try std.Io.net.IpAddress.parseIp4(host, 0);
        var server = try addr.listen(io, .{});
        defer server.deinit(io);
        const port = server.socket.address.getPort();

        var env: std.process.Environ.Map = .init(alloc);
        defer env.deinit();
        const cfg: config.Config = .{ .bootstrap_servers = &.{} };
        var c = client.Client.init(alloc, io, &env, &cfg);
        defer c.deinit();
        c.topic_id = tid;
        c.coordinator_group = try alloc.dupe(u8, "g");
        c.coordinator_node = broker;
        c.group_deadline = std.Io.Timestamp.now(io, .awake).addDuration(.fromMilliseconds(20));
        try c.api_ranges.put(alloc, protocol.api_key.offset_commit, .{
            .min = protocol.version.offset_commit,
            .max = protocol.version.offset_commit,
        });
        try c.api_ranges.put(alloc, protocol.api_key.find_coordinator, .{
            .min = protocol.version.find_coordinator,
            .max = protocol.version.find_coordinator,
        });
        try c.brokers.ensureUnusedCapacity(alloc, 1);
        c.brokers.putAssumeCapacity(broker, .{ .host = try alloc.dupe(u8, host), .port = port });
        const ckey = (@as(u64, @as(u32, @bitCast(broker))) << 32) | 0xFFFF_FFFE;
        var commits_seen: usize = 0;
        var find_coord_seen: usize = 0;
        var srv = try io.concurrent(MockBroker.serveRequestTimeout, .{ &server, port, &commits_seen, &find_coord_seen });
        defer srv.cancel(io) catch {};
        c.control = try transport.connect(io, alloc, &env, host, port, null, null);
        const conn = try transport.connect(io, alloc, &env, host, port, null, null);
        try c.conns.ensureUnusedCapacity(alloc, 1);
        c.conns.putAssumeCapacity(ckey, conn);

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const now = std.Io.Timestamp.now(io, .awake);
        var session: GroupSession = .{
            .c = &c,
            .opts = .{ .topic = "t", .group = "g" },
            .member = @splat('m'),
            .epoch = 2,
            .revoke_commit_timeout_ms = 2000,
            .last_heartbeat = now,
            .last_record = now,
            .assignment_seen = true,
        };
        defer session.owned.deinit(alloc);
        defer session.lost_commits.deinit(alloc);
        try session.owned.append(alloc, .{ .pidx = 0, .leader = broker, .offset = 5, .emitted = 5, .committed = 2 });
        try session.owned.append(alloc, .{ .pidx = 1, .leader = broker, .offset = 3, .emitted = 3, .committed = 2 });
        for (session.owned.items) |*cursor| cursor.topic_id = tid;

        const assignment = [_]protocol.TopicAssignment{.{ .topic_id = tid, .partitions = &.{1} }};
        try session.initializeAssignment(&arena, &assignment);
        try srv.await(io);

        try std.testing.expectEqual(@as(usize, 2), commits_seen);
        try std.testing.expectEqual(@as(usize, 1), find_coord_seen);
        try std.testing.expectEqual(@as(usize, 1), session.owned.items.len);
        try std.testing.expectEqual(@as(i64, 3), session.owned.items[0].committed);
        try std.testing.expectEqual(@as(?anyerror, null), session.uncommitted_loss);
        try std.testing.expect(session.heartbeat_due);
    }
}

test "terminal revoke commit failure releases partition and fails clean idle exit with uncommitted revoked offsets" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const host = "127.0.0.1";
    const broker: i32 = 1;
    const tid: [16]u8 = @splat(0x34);

    const MockBroker = struct {
        fn readRequest(r: *std.Io.Reader, api: i16, version: i16) !?i32 {
            const len = r.takeInt(u32, .big) catch return null;
            try std.testing.expect(len >= 8);
            try std.testing.expectEqual(api, try r.takeInt(i16, .big));
            try std.testing.expectEqual(version, try r.takeInt(i16, .big));
            const corr = try r.takeInt(i32, .big);
            try r.discardAll(len - 8);
            return corr;
        }

        fn writeCommitReply(w: *std.Io.Writer, corr: i32, code: protocol.ErrorCode) !void {
            var e = Encoder.init(alloc);
            defer e.deinit();
            try e.i32v(corr);
            try e.tagBuffer();
            try e.i32v(0); // throttle_time_ms
            try e.compactArrayLen(1); // topics
            try e.compactString("t");
            try e.compactArrayLen(1); // partitions
            try e.i32v(0); // partition_index
            try e.i16v(@backingInt(code));
            try e.tagBuffer();
            try e.tagBuffer();
            try e.tagBuffer();
            try w.writeInt(u32, @intCast(e.written().len), .big);
            try w.writeAll(e.written());
            try w.flush();
        }

        fn serveAlwaysError(server: *std.Io.net.Server, code: protocol.ErrorCode, seen: *usize) !void {
            const peer = try server.accept(io);
            defer peer.close(io);
            var rbuf: [256]u8 = undefined;
            var wbuf: [256]u8 = undefined;
            var r = peer.reader(io, &rbuf);
            var w = peer.writer(io, &wbuf);
            while (try readRequest(&r.interface, protocol.api_key.offset_commit, protocol.version.offset_commit)) |corr| {
                seen.* += 1;
                try writeCommitReply(&w.interface, corr, code);
            }
        }
    };

    // Case 1: STALE_MEMBER_EPOCH retries until deadline expires, releases partition 0,
    // records revoked dirty offset, and causes finishExit to report FinalCommitFailed.
    {
        const addr = try std.Io.net.IpAddress.parseIp4(host, 0);
        var server = try addr.listen(io, .{});
        defer server.deinit(io);
        const port = server.socket.address.getPort();

        var env: std.process.Environ.Map = .init(alloc);
        defer env.deinit();
        const cfg: config.Config = .{ .bootstrap_servers = &.{} };
        var c = client.Client.init(alloc, io, &env, &cfg);
        defer c.deinit();
        c.topic_id = tid;
        c.coordinator_group = try alloc.dupe(u8, "g");
        c.coordinator_node = broker;
        c.group_deadline = std.Io.Timestamp.now(io, .awake).addDuration(.fromMilliseconds(250));
        try c.api_ranges.put(alloc, protocol.api_key.offset_commit, .{
            .min = protocol.version.offset_commit,
            .max = protocol.version.offset_commit,
        });
        try c.brokers.ensureUnusedCapacity(alloc, 1);
        c.brokers.putAssumeCapacity(broker, .{ .host = try alloc.dupe(u8, host), .port = port });
        const ckey = (@as(u64, @as(u32, @bitCast(broker))) << 32) | 0xFFFF_FFFE;
        var seen: usize = 0;
        var srv = try io.concurrent(MockBroker.serveAlwaysError, .{ &server, protocol.ErrorCode.stale_member_epoch, &seen });
        defer srv.cancel(io) catch {};
        const conn = try transport.connect(io, alloc, &env, host, port, null, null);
        try c.conns.ensureUnusedCapacity(alloc, 1);
        c.conns.putAssumeCapacity(ckey, conn);

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const now = std.Io.Timestamp.now(io, .awake);
        var session: GroupSession = .{
            .c = &c,
            .opts = .{ .topic = "t", .group = "g" },
            .member = @splat('m'),
            .epoch = 2,
            .revoke_commit_timeout_ms = 250,
            .last_heartbeat = now,
            .last_record = now,
            .assignment_seen = true,
        };
        defer session.owned.deinit(alloc);
        defer session.lost_commits.deinit(alloc);
        try session.owned.append(alloc, .{ .pidx = 0, .leader = broker, .offset = 63650, .emitted = 63650, .committed = 61383 });
        try session.owned.append(alloc, .{ .pidx = 1, .leader = broker, .offset = 3, .emitted = 3, .committed = 3 });
        for (session.owned.items) |*cursor| cursor.topic_id = tid;

        const assignment = [_]protocol.TopicAssignment{.{ .topic_id = tid, .partitions = &.{1} }};
        try session.initializeAssignment(&arena, &assignment);
        c.dropConn(ckey);
        try srv.await(io);

        // Retried at least once before releasing, released partition 0, and recorded its uncommitted offset.
        try std.testing.expect(seen >= 2);
        try std.testing.expectEqual(@as(usize, 1), session.owned.items.len);
        try std.testing.expectEqual(@as(i32, 1), session.owned.items[0].pidx);
        try std.testing.expect(session.heartbeat_due);
        try std.testing.expectEqual(@as(?anyerror, error.StaleMemberEpoch), session.uncommitted_loss);
        try std.testing.expectEqual(@as(usize, 1), session.lost_commits.items.len);
        try std.testing.expectEqual(@as(i32, 0), session.lost_commits.items[0].pidx);
        try std.testing.expectEqual(@as(i64, 63650), session.lost_commits.items[0].offset);

        // Even with retained partition 1 already committed cleanly, idle exit must report FinalCommitFailed.
        try std.testing.expectError(error.FinalCommitFailed, session.finishExit(&arena));
    }

    // Case 2: non-retriable UNKNOWN_TOPIC_OR_PARTITION does not retry, still releases, and records loss.
    {
        const addr = try std.Io.net.IpAddress.parseIp4(host, 0);
        var server = try addr.listen(io, .{});
        defer server.deinit(io);
        const port = server.socket.address.getPort();

        var env: std.process.Environ.Map = .init(alloc);
        defer env.deinit();
        const cfg: config.Config = .{ .bootstrap_servers = &.{} };
        var c = client.Client.init(alloc, io, &env, &cfg);
        defer c.deinit();
        c.topic_id = tid;
        c.coordinator_group = try alloc.dupe(u8, "g");
        c.coordinator_node = broker;
        c.group_deadline = std.Io.Timestamp.now(io, .awake).addDuration(.fromMilliseconds(2000));
        try c.api_ranges.put(alloc, protocol.api_key.offset_commit, .{
            .min = protocol.version.offset_commit,
            .max = protocol.version.offset_commit,
        });
        try c.brokers.ensureUnusedCapacity(alloc, 1);
        c.brokers.putAssumeCapacity(broker, .{ .host = try alloc.dupe(u8, host), .port = port });
        const ckey = (@as(u64, @as(u32, @bitCast(broker))) << 32) | 0xFFFF_FFFE;
        var seen: usize = 0;
        var srv = try io.concurrent(MockBroker.serveAlwaysError, .{ &server, protocol.ErrorCode.unknown_topic_or_partition, &seen });
        defer srv.cancel(io) catch {};
        const conn = try transport.connect(io, alloc, &env, host, port, null, null);
        try c.conns.ensureUnusedCapacity(alloc, 1);
        c.conns.putAssumeCapacity(ckey, conn);

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const now = std.Io.Timestamp.now(io, .awake);
        var session: GroupSession = .{
            .c = &c,
            .opts = .{ .topic = "t", .group = "g" },
            .member = @splat('m'),
            .epoch = 2,
            .last_heartbeat = now,
            .last_record = now,
            .assignment_seen = true,
        };
        defer session.owned.deinit(alloc);
        defer session.lost_commits.deinit(alloc);
        try session.owned.append(alloc, .{ .pidx = 0, .leader = broker, .offset = 10, .emitted = 10, .committed = 4 });
        try session.owned.append(alloc, .{ .pidx = 1, .leader = broker, .offset = 3, .emitted = 3, .committed = 3 });
        for (session.owned.items) |*cursor| cursor.topic_id = tid;

        const assignment = [_]protocol.TopicAssignment{.{ .topic_id = tid, .partitions = &.{1} }};
        try session.initializeAssignment(&arena, &assignment);
        c.dropConn(ckey);
        try srv.await(io);

        try std.testing.expectEqual(@as(usize, 1), seen);
        try std.testing.expectEqual(@as(usize, 1), session.owned.items.len);
        try std.testing.expectEqual(@as(?anyerror, error.GroupFailed), session.uncommitted_loss);
        try std.testing.expectError(error.FinalCommitFailed, session.finishExit(&arena));
    }
}

test "exit reports FinalCommitFailed when fencing discards uncommitted progress" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = client.Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const now = std.Io.Timestamp.now(io, .awake);

    // Case 1: pending fenced heartbeat drained on exit after records were emitted.
    var s1: GroupSession = .{
        .c = &c,
        .opts = .{ .topic = "t", .group = "g" },
        .member = @splat('m'),
        .epoch = 3,
        .joined_once = true,
        .last_heartbeat = now,
        .last_record = now,
        .assignment_seen = true,
        .pending_beat = .{
            .sent = now,
            .code = .fenced_member_epoch,
            .member_epoch = 0,
            .heartbeat_interval_ms = 5000,
            .has_assignment = false,
            .assignment = &.{},
        },
    };
    defer s1.owned.deinit(alloc);
    defer s1.lost_commits.deinit(alloc);
    defer s1.deinitPending();
    try s1.owned.append(alloc, .{ .pidx = 0, .leader = 1, .offset = 4, .emitted = 4, .committed = 2 });
    try std.testing.expectError(error.FinalCommitFailed, s1.finishExit(&arena));
    try std.testing.expect(std.mem.indexOf(u8, c.errDetail(), "FencedMemberEpoch") != null);
    try std.testing.expect(std.mem.indexOf(u8, c.errDetail(), "next run may replay records") != null);

    // Case 2: in-loop rejoin discards uncommitted cursors right before stop/max_records exit.
    var s2: GroupSession = .{
        .c = &c,
        .opts = .{ .topic = "t", .group = "g" },
        .member = @splat('m'),
        .epoch = 3,
        .joined_once = true,
        .last_heartbeat = now,
        .last_record = now,
        .assignment_seen = true,
    };
    defer s2.owned.deinit(alloc);
    defer s2.lost_commits.deinit(alloc);
    try s2.owned.append(alloc, .{ .pidx = 0, .leader = 1, .offset = 7, .emitted = 7, .committed = 5 });
    s2.rejoin();
    try std.testing.expectEqual(@as(usize, 0), s2.owned.items.len);
    try std.testing.expectError(error.FinalCommitFailed, s2.finishExit(&arena));
    try std.testing.expect(std.mem.indexOf(u8, c.errDetail(), "next run may replay records") != null);

    // Case 2b: once the group catches up and commits through every discarded offset, exit succeeds.
    s2.clearCaughtUpLoss(0, 6, @splat(0));
    try std.testing.expect(s2.uncommitted_loss != null);
    s2.clearCaughtUpLoss(0, 7, @splat(0));
    try std.testing.expect(s2.uncommitted_loss == null);
    try s2.finishExit(&arena);

    // Case 3: fencing with NO uncommitted progress still exits cleanly.
    var s3: GroupSession = .{
        .c = &c,
        .opts = .{ .topic = "t", .group = "g" },
        .member = @splat('m'),
        .epoch = 3,
        .joined_once = true,
        .last_heartbeat = now,
        .last_record = now,
        .assignment_seen = true,
    };
    defer s3.owned.deinit(alloc);
    defer s3.lost_commits.deinit(alloc);
    try s3.owned.append(alloc, .{ .pidx = 0, .leader = 1, .offset = 7, .emitted = 7, .committed = 7 });
    s3.rejoin();
    try s3.finishExit(&arena);
}
