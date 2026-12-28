//! kite — ultra-lightweight Kafka CLI.
//! `kite produce <topic> < file` sends each stdin line as one record value.

const std = @import("std");
const config = @import("config.zig");
const client = @import("client.zig");
const cli_args = @import("cli.zig");
const yaml = @import("yaml.zig");
const protocol = @import("protocol.zig");
const transport = @import("transport.zig");
const scram = @import("scram.zig");
const csv = @import("csv.zig");
const consumer = @import("consumer.zig");
const term = @import("term.zig");
const stats_mod = @import("stats.zig");
const json = @import("json.zig");
const confluent = @import("confluent.zig");

// unused-import anchors so `zig build test` covers every module
comptime {
    _ = config;
    _ = client;
    _ = cli_args;
    _ = yaml;
    _ = protocol;
    _ = transport;
    _ = scram;
    _ = csv;
    _ = consumer;
    _ = term;
    _ = stats_mod;
    _ = json;
}

// Panics print just the message — pulls in no DWARF/stack-trace machinery.
pub const panic = std.debug.simple_panic;

fn out(comptime fmt: []const u8, args: anytype) void {
    std.debug.print(fmt, args);
}

/// Live stderr status line to erase before printing a fatal error.
var live_stats: ?*stats_mod.Stats = null;
var live_input: ?*term.LiveInput = null;

/// Active transactional client to abort before exiting on a fatal error.
var active_txn: ?*client.Client = null;
var error_format: cli_args.ErrorFormat = .text;

fn initErrorFormat(env: *std.process.Environ.Map, args: []const []const u8) void {
    if (env.get("KITE_ERROR_FORMAT")) |val| {
        if (std.mem.eql(u8, val, "json")) error_format = .json else if (std.mem.eql(u8, val, "text")) error_format = .text;
    }
    var i: usize = 0;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.eql(u8, arg, "--error-format") and i + 1 < args.len) {
            if (std.mem.eql(u8, args[i + 1], "json")) error_format = .json else if (std.mem.eql(u8, args[i + 1], "text")) error_format = .text;
            i += 1;
        } else if (std.mem.startsWith(u8, arg, "--error-format=")) {
            const val = arg["--error-format=".len..];
            if (std.mem.eql(u8, val, "json")) error_format = .json else if (std.mem.eql(u8, val, "text")) error_format = .text;
        }
    }
}

fn writeErrorLine(kind: client.ErrorKind, kafka_code: ?protocol.ErrorCode, message: []const u8) void {
    if (error_format == .json) {
        var buf: [2048]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        w.writeAll("{\"error\":{\"code\":") catch {};
        json.writeString(&w, kind.codeName()) catch {};
        w.print(",\"retryable\":{s},\"message\":", .{if (kind.retryable()) "true" else "false"}) catch {};
        json.writeString(&w, message) catch {};
        if (kafka_code) |kc| {
            w.writeAll(",\"kafka_code\":") catch {};
            json.writeString(&w, kc.name()) catch {};
        }
        w.writeAll("}}\n") catch {};
        out("{s}", .{w.buffered()});
        return;
    }
    if (term.color.enabled)
        out(term.red ++ "kite:" ++ term.reset ++ " {s}\n", .{message})
    else
        out("kite: {s}\n", .{message});
}

fn fatalKind(kind: client.ErrorKind, kafka_code: ?protocol.ErrorCode, comptime fmt: []const u8, args: anytype) noreturn {
    restoreLiveInput();
    if (live_stats) |s| s.clearLine();
    if (active_txn) |c| {
        active_txn = null;
        _ = c.abortTransactionBestEffort();
    }
    var msg_buf: [1024]u8 = undefined;
    const message = std.fmt.bufPrint(&msg_buf, fmt, args) catch msg_buf[0..];
    writeErrorLine(kind, kafka_code, message);
    std.process.exit(kind.exitCode());
}

fn fatalExit(code: u8, comptime fmt: []const u8, args: anytype) noreturn {
    const kind: client.ErrorKind = switch (code) {
        2 => .usage,
        3 => .unreachable_broker,
        4 => .auth,
        124 => .timeout,
        130 => .interrupted,
        else => .runtime,
    };
    restoreLiveInput();
    if (live_stats) |s| s.clearLine();
    if (active_txn) |c| {
        active_txn = null;
        _ = c.abortTransactionBestEffort();
    }
    var msg_buf: [1024]u8 = undefined;
    const message = std.fmt.bufPrint(&msg_buf, fmt, args) catch msg_buf[0..];
    writeErrorLine(kind, null, message);
    std.process.exit(code);
}

fn fatal(comptime fmt: []const u8, args: anytype) noreturn {
    fatalKind(.runtime, null, fmt, args);
}

fn abortInterrupted() noreturn {
    if (live_stats) |s| s.clearLine();
    var aborted = true;
    if (active_txn) |c| {
        active_txn = null;
        aborted = c.abortTransactionBestEffort();
    }
    if (aborted)
        fatalExit(130, "transaction aborted (interrupted)", .{})
    else
        fatalExit(130, "transaction abort outcome unknown (interrupted)", .{});
}

/// A per-item error line in fatal()'s format, without exiting — delete
/// keeps going through the remaining topics.
fn errLine(comptime fmt: []const u8, args: anytype) void {
    if (term.color.enabled)
        out(term.red ++ "kite:" ++ term.reset ++ " " ++ fmt ++ "\n", args)
    else
        out("kite: " ++ fmt ++ "\n", args);
}

fn fatalErr(c: *const client.Client, comptime fmt: []const u8) noreturn {
    const detail = c.errDetail();
    const kind = c.errKind();
    const kc = c.errKafkaCode();
    if (detail.len > 0)
        fatalKind(kind, kc, fmt ++ ": {s}", .{detail})
    else
        fatalKind(kind, kc, fmt, .{});
}

fn bootstrapFatal(c: *const client.Client) noreturn {
    switch (c.errKind()) {
        .auth => fatalErr(c, "authentication failed"),
        .timeout => fatalErr(c, "command timed out"),
        .config => fatalErr(c, "invalid bootstrap configuration"),
        else => fatalErr(c, "could not reach any bootstrap server"),
    }
}

fn writeText(init: std.process.Init, file: std.Io.File, text: []const u8) void {
    var buf: [4096]u8 = undefined;
    var w = file.writer(init.io, &buf);
    w.interface.writeAll(text) catch {};
    w.interface.flush() catch {};
}

fn parseFatal(init: std.process.Init, message: []const u8, usage_text: []const u8) noreturn {
    if (error_format == .json) {
        writeErrorLine(.usage, null, message);
        std.process.exit(client.ErrorKind.usage.exitCode());
    }
    var buf: [4096]u8 = undefined;
    var w = std.Io.File.stderr().writer(init.io, &buf);
    if (term.color.enabled)
        w.interface.print("{s}kite:{s} {s}\n{s}", .{ term.red, term.reset, message, usage_text }) catch {}
    else
        w.interface.print("kite: {s}\n{s}", .{ message, usage_text }) catch {};
    w.interface.flush() catch {};
    std.process.exit(client.ErrorKind.usage.exitCode());
}

/// Parse one stdin line into a record. First TAB-field = key (empty = null),
/// last = value, any middle fields = 'name: value' headers.
fn parseLine(
    alloc: std.mem.Allocator,
    line: []const u8,
    static_headers: []const protocol.Header,
) RecordParseResult {
    if (std.mem.indexOfScalar(u8, line, '\t') == null)
        return .{ .record = .{ .value = line, .headers = static_headers } };

    var it = std.mem.splitScalar(u8, line, '\t');
    const keyf = it.next().?;
    var headers: std.ArrayListUnmanaged(protocol.Header) = .empty;
    headers.appendSlice(alloc, static_headers) catch oom();
    var value: []const u8 = "";
    while (it.next()) |f| {
        if (it.peek() == null) {
            value = f;
        } else {
            const header = cli_args.parseHeaderArg(f) catch return .{
                .invalid = std.fmt.allocPrint(alloc, "malformed header '{s}' (want 'name: value')", .{f}) catch oom(),
            };
            headers.append(alloc, header) catch oom();
        }
    }
    return .{ .record = .{
        .key = if (keyf.len == 0) null else keyf,
        .value = value,
        .headers = headers.items,
    } };
}

test "TSV record parsing returns malformed header diagnostics" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const valid = parseLine(alloc, "k\th: v\tdata", &.{});
    try std.testing.expectEqualStrings("h", valid.record.headers[0].key);
    try std.testing.expectEqualStrings("data", valid.record.value.?);
    const invalid = parseLine(alloc, "k\tbad\tdata", &.{});
    try std.testing.expectEqualStrings("malformed header 'bad' (want 'name: value')", invalid.invalid);
}

/// Per-partition pending record buffer.
const Pending = struct {
    records: std.ArrayListUnmanaged(protocol.Record) = .empty,
    bytes: usize = 0,
};

const StickyPartition = struct {
    current: usize,

    fn init(random: std.Random, nparts: usize) StickyPartition {
        return .{ .current = random.uintLessThan(usize, nparts) };
    }

    fn target(sticky: StickyPartition, key: ?[]const u8, nparts: usize) usize {
        const k = key orelse return sticky.current;
        const h = std.hash.murmur.Murmur2_32.hashWithSeed(k, 0x9747b28c);
        return (h & 0x7fffffff) % nparts;
    }

    fn flushed(sticky: *StickyPartition, nparts: usize, had_records: bool) void {
        if (had_records) sticky.current = (sticky.current + 1) % nparts;
    }
};

test "unkeyed records stick until their batch is flushed" {
    var sticky: StickyPartition = .{ .current = 0 };
    try std.testing.expectEqual(0, sticky.target(null, 2));
    try std.testing.expectEqual(0, sticky.target(null, 2));
    const keyed = sticky.target("key", 2);
    sticky.flushed(2, false);
    try std.testing.expectEqual(0, sticky.target(null, 2));
    sticky.flushed(2, true);
    try std.testing.expectEqual(1, sticky.target(null, 2));
    try std.testing.expectEqual(keyed, sticky.target("key", 2));
    sticky.flushed(2, true);
    sticky.flushed(1, true);
    try std.testing.expectEqual(0, sticky.target(null, 1));
}

test "sticky partition initialization samples the available partitions" {
    var prng = std.Random.DefaultPrng.init(0);
    const random = prng.random();
    try std.testing.expectEqual(0, StickyPartition.init(random, 1).current);
    var seen: [3]bool = @splat(false);
    for (0..32) |_| seen[StickyPartition.init(random, seen.len).current] = true;
    try std.testing.expectEqual(@as([3]bool, @splat(true)), seen);
}

/// std's default `std.process.Init` links a leak-checking allocator into the
/// binary, too large for the size limit, so build the fields kite uses here.
pub fn main(minimal: std.process.Init.Minimal) !void {
    var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    defer arena.deinit();
    var threaded: std.Io.Threaded = .init(std.heap.page_allocator, .{
        .argv0 = .init(minimal.args),
        .environ = minimal.environ,
    });
    defer threaded.deinit();
    var environ_map = try minimal.environ.createMap(arena.allocator());
    return run(.{
        .minimal = minimal,
        .arena = &arena,
        .gpa = std.heap.page_allocator,
        .io = threaded.io(),
        .environ_map = &environ_map,
        .preopens = try .init(arena.allocator()),
    });
}

fn run(init: std.process.Init) !void {
    const io = init.io;
    const alloc = init.arena.allocator();
    term.color = .{ .enabled = term.detect(io, std.Io.File.stderr(), init.environ_map) };

    const args = init.minimal.args.toSlice(alloc) catch fatal("out of memory", .{});
    initErrorFormat(init.environ_map, args[1..]);
    const split = cli_args.splitCommand(alloc, args[1..]);
    const command_args = switch (split) {
        .err => |message| parseFatal(init, message, cli_args.overview_usage),
        .ok => |value| value,
        .help => |command| {
            showHelpPage(init, alloc, if (command) |cmd| cmd.helpPage() else cli_args.overview_help);
            return;
        },
        .action_help => |page| {
            showHelpPage(init, alloc, page);
            return;
        },
        .version => {
            writeText(init, std.Io.File.stdout(), "kite " ++ cli_args.version ++ "\n");
            return;
        },
    };
    switch (command_args.command) {
        .consume, .tail, .peek, .replay => {
            runConsume(init, command_args.command, command_args.rest, alloc);
            return;
        },
        .cluster => {
            runCluster(init, command_args.rest, alloc);
            return;
        },
        .topic => {
            runTopic(init, command_args.rest, alloc);
            return;
        },
        .group => runGroup(init, command_args.rest, alloc),
        .update => runUpdate(init, command_args.rest, alloc),
        .produce => {},
    }
    const parsed = cli_args.parseProduce(alloc, command_args.rest);
    const produce = switch (parsed) {
        .help => {
            showHelpPage(init, alloc, cli_args.produce_help);
            return;
        },
        .err => |message| parseFatal(init, message, cli_args.produce_usage),
        .ok => |value| value,
    };
    const topic = produce.topic;
    const static_headers = produce.headers;
    const verbose = produce.common.verbose;
    const quiet = produce.common.quiet;
    const csv_mode = produce.isCsv();
    const json_mode = produce.common.format == .json;
    const value_mode = produce.common.format == .value;
    const csv_key_col = produce.key_col;

    var source: config.Source = .{};
    var cfg = loadConfig(init, alloc, produce.common, &source);
    if (produce.txn != null and !cfg.enable_idempotence)
        fatalKind(.config, null, "--txn requires enable.idempotence=true", .{});
    var cli = client.Client.init(std.heap.page_allocator, io, init.environ_map, &cfg);
    if (produce.common.timeout_ms) |ms| cli.setCommandDeadline(ms);
    cli.operation = .produce;
    const error_target = ErrorTarget.init(&source, produce.common, init.environ_map);
    const missing: MissingTopic = if (produce.require_existing)
        .require_existing
    else if (produce.create)
        .create
    else if (cfg.allow_auto_create_topics)
        .auto_create
    else
        .fail;
    connectAndResolve(&cli, alloc, topic, "write", error_target, missing);
    if (produce.txn) |txn_id| {
        installSignalHandlers();
        cli.initTransaction(txn_id) catch |err| produceFatal(&cli, err);
        cli.produce_stop = &interrupted;
        active_txn = &cli;
    }

    const nparts = cli.partitionCount();
    cli.routing_partitions = nparts;
    var pend = alloc.alloc(Pending, nparts) catch fatal("out of memory", .{});
    for (pend) |*p| p.* = .{};
    var batch_arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer batch_arena.deinit();
    const batch_alloc = batch_arena.allocator();
    var next_batch_arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer next_batch_arena.deinit();

    var stdin_buf: [64 * 1024]u8 = undefined;
    var stdin = ProduceStdin.init(&cli, topic, std.Io.File.stdin().handle, &stdin_buf);
    const r = &stdin.interface;
    const stderr_tty = std.Io.File.stderr().isTty(io) catch false;
    const stdin_tty = std.Io.File.stdin().isTty(io) catch false;
    if (!quiet and stderr_tty and stdin_tty)
        note("reading records from the terminal, one per line (Ctrl-D to finish)", .{});

    var cols: [][]const u8 = &.{};
    var key_idx: ?usize = null;
    if (csv_mode) {
        const hdr = csv.nextRow(r, alloc) catch {
            if (produce.txn != null and interrupted.load(.acquire)) abortInterrupted();
            fatal("failed reading stdin", .{});
        } orelse fatalKind(.input, null, "empty csv input (no header row)", .{});
        cols = csv.splitHeader(alloc, hdr) catch fatalKind(.input, null, "malformed csv header row", .{});
        var names: std.StringHashMapUnmanaged(usize) = .empty;
        defer names.deinit(alloc);
        for (cols, 0..) |name, index| {
            const entry = names.getOrPut(alloc, name) catch oom();
            if (entry.found_existing) fatalKind(.input, null, "duplicate csv column '{s}'", .{name});
            entry.value_ptr.* = index;
        }
        if (csv_key_col) |kc| {
            key_idx = names.get(kc) orelse fatalKind(.input, null, "--key '{s}': no such csv column", .{kc});
        }
    }

    var seed: u64 = undefined;
    io.random(std.mem.asBytes(&seed));
    var prng = std.Random.DefaultPrng.init(seed);
    var sticky = StickyPartition.init(prng.random(), nparts);
    var total: u64 = 0;
    var input_lineno: u64 = 0;
    var input_error: ?[]const u8 = null;
    var json_field_warnings: JsonFieldWarnings = .{};
    const input_location = if (csv_mode) "csv row" else "line";
    var pending_bytes: usize = 0;
    const pending_budget = 8 << 20;
    const inflight_budget = 32 << 20;
    const timing = init.environ_map.get("KITE_TIME") != null;
    var t_read: u64 = 0;
    var t_flush: u64 = 0;
    var t_drain: u64 = 0;
    var timer = Lap.init(io);
    var stats = stats_mod.Stats.init(io, topic, stderr_tty and !verbose and !quiet);
    stats.pretty = stderr_tty;
    stats.heatstrip = produce.heatstrip;
    stats.initPartitions(nparts);
    defer stats.deinit();
    live_stats = &stats;
    read_loop: while (true) {
        if (produce.txn != null and interrupted.load(.acquire))
            abortInterrupted();
        // The parsed input can be much larger than the encoded records (e.g.
        // skipped JSON whitespace), and each partition has its own batch.
        if (pending_bytes >= pending_budget or batch_arena.queryCapacity() >= pending_budget) {
            flushAll(&cli, topic, pend, &batch_arena, &sticky) catch |err| produceFatal(&cli, err);
            if (produce.txn != null and interrupted.load(.acquire))
                abortInterrupted();
            pending_bytes = 0;
            t_flush += timer.lap();
        }
        if (cli.outstanding_bytes > inflight_budget) {
            cli.produceDrainUntil(topic, inflight_budget) catch |err| produceFatal(&cli, err);
            if (produce.txn != null and interrupted.load(.acquire))
                abortInterrupted();
            stats.maybeRender();
            t_drain += timer.lap();
        }
        if (pending_bytes > 0) {
            const ready = inputReady(&stdin, csv_mode, cfg.linger_ms) catch {
                if (produce.txn != null and interrupted.load(.acquire)) abortInterrupted();
                fatal("failed reading stdin", .{});
            };
            if (produce.txn != null and interrupted.load(.acquire))
                abortInterrupted();
            if (!ready) {
                flushAll(&cli, topic, pend, &batch_arena, &sticky) catch |err| produceFatal(&cli, err);
                pending_bytes = 0;
                stats.maybeRender();
                continue;
            }
        }

        if (stdin_tty and stats.hasHeatstrip()) stats.clearLine();
        const parsed_record: RecordParseResult = if (csv_mode) blk: {
            const row = csv.nextRow(r, batch_alloc) catch {
                if (produce.txn != null and interrupted.load(.acquire)) abortInterrupted();
                fatal("failed reading stdin", .{});
            } orelse break :read_loop;
            input_lineno += 1;
            break :blk csvRecord(batch_alloc, row, cols, key_idx, static_headers);
        } else blk: {
            const owned = nextLine(r, batch_alloc) catch {
                if (produce.txn != null and interrupted.load(.acquire)) abortInterrupted();
                fatal("failed reading stdin", .{});
            } orelse break :read_loop;
            input_lineno += 1;
            if (json_mode) {
                if (std.mem.trim(u8, owned, " \t\r").len == 0) continue;
                break :blk jsonRecord(batch_alloc, owned, static_headers, &json_field_warnings);
            }
            if (value_mode)
                break :blk .{ .record = .{ .value = owned, .headers = static_headers } };
            break :blk parseLine(batch_alloc, owned, static_headers);
        };
        var rec = switch (parsed_record) {
            .record => |record| record,
            .invalid => |message| {
                if (produce.txn != null) fatalKind(.input, null, "{s} {d}: {s}", .{ input_location, input_lineno, message });
                input_error = alloc.dupe(u8, message) catch oom();
                break :read_loop;
            },
        };
        json_field_warnings.report(&stats);
        t_read += timer.lap();
        total += 1;
        const size = recordSize(rec);
        var target = sticky.target(rec.key, nparts);
        var p = &pend[target];
        if (p.records.items.len > 0 and p.bytes + size + batch_overhead > cfg.batch_size) {
            rec = copyRecord(next_batch_arena.allocator(), rec) catch fatal("out of memory", .{});
            flushAll(&cli, topic, pend, &batch_arena, &sticky) catch |err| produceFatal(&cli, err);
            if (produce.txn != null and interrupted.load(.acquire))
                abortInterrupted();
            std.mem.swap(std.heap.ArenaAllocator, &batch_arena, &next_batch_arena);
            target = sticky.target(rec.key, nparts);
            p = &pend[target];
            pending_bytes = 0;
            t_flush += timer.lap();
        }
        stats.addPartition(@intCast(target), 1, size);
        stats.maybeRender();
        p.records.append(batch_alloc, rec) catch fatal("out of memory", .{});
        p.bytes += size;
        pending_bytes += size;
        if (p.bytes + batch_overhead >= cfg.batch_size) {
            // Cap hit: flush every partition's pending buffer in one pipelined
            // round so all leader conns go in flight together.
            flushAll(&cli, topic, pend, &batch_arena, &sticky) catch |err| produceFatal(&cli, err);
            pending_bytes = 0;
            t_flush += timer.lap();
        }
    }

    if (produce.txn != null and interrupted.load(.acquire))
        abortInterrupted();
    if (input_error) |message| {
        if (total == 0) fatalKind(.input, null, "{s} {d}: {s}", .{ input_location, input_lineno, message });
    }
    const flushed: anyerror!void = blk: {
        flushAll(&cli, topic, pend, &batch_arena, &sticky) catch |err| break :blk err;
        break :blk cli.produceDrain(topic);
    };
    flushed catch |err| {
        if (input_error) |message| {
            stats.clearLine();
            note("{s} {d}: {s}; broker acknowledged {d} of {d} earlier record(s)", .{
                input_location, input_lineno, message, cli.acked_records, total,
            });
        }
        produceFatal(&cli, err);
    };
    if (input_error) |message| {
        fatalKind(.input, null, "{s} {d}: {s}; broker acknowledged {d} of {d} earlier record(s)", .{
            input_location, input_lineno, message, cli.acked_records, total,
        });
    }
    if (produce.txn != null) {
        if (interrupted.load(.acquire))
            abortInterrupted();
        active_txn = null;
        cli.endTransaction(true, &interrupted) catch |err| switch (err) {
            error.Interrupted => {
                active_txn = &cli;
                abortInterrupted();
            },
            error.CommitOutcomeUnknown => fatalExit(130, "transaction commit interrupted; outcome unknown (broker may have committed)", .{}),
            else => produceFatal(&cli, err),
        };
    }
    for (cli.last_offsets.items) |po| {
        if (po.offset) |offset| stats.noteOffset(po.pidx, offset);
    }
    if (timing) {
        stats.clearLine();
        std.debug.print("read {d}ms send {d}ms drain {d}ms conns {d}\n", .{ t_read / 1_000_000, t_flush / 1_000_000, (t_drain + timer.lap()) / 1_000_000, cli.conns.count() });
    }

    produceSummary(&cli, &stats, total, nparts, quiet);
    cli.deinit();
}

/// Post-produce report on stderr; stdout stays free for pipeline data.
fn produceSummary(cli: *client.Client, stats: *stats_mod.Stats, total: u64, nparts: usize, quiet: bool) void {
    const parts_used = cli.last_offsets.items.len;
    stats.clearLine();
    if (!quiet and stats.pretty) {
        var detail: [64]u8 = undefined;
        const d = std.fmt.bufPrint(&detail, "{d} of {d} partition{s}", .{ parts_used, nparts, if (nparts == 1) "" else "s" }) catch "";
        var line: [1024]u8 = undefined;
        var w: std.Io.Writer = .fixed(&line);
        stats.writeSummary(&w, "produced to", d, "", if (total == 0) .empty else .ok, term.color.enabled);
        if (total > 0) {
            var lat_buf: [32]u8 = undefined;
            const per_req = if (cli.avgAckMs()) |ms|
                std.fmt.bufPrint(&lat_buf, "{d:.1}ms", .{ms}) catch "?"
            else
                "n/a";
            stats_mod.Stats.writeLabel(&w, term.color.enabled, "requests");
            w.print("{d} sent  {d} retried  {s} avg ack  {d} connection{s}\n", .{
                cli.produce_requests, cli.produce_retries, per_req, cli.conns.count(), if (cli.conns.count() == 1) "" else "s",
            }) catch {};
        }
        std.debug.print("{s}", .{w.buffered()});
    } else if (!quiet) {
        if (term.color.enabled)
            std.debug.print("{s}{d}{s} record(s) produced to '{s}{s}{s}' across {d} of {d} partition(s)\n", .{
                term.bold, total, term.reset, term.cyan, stats.topic, term.reset, parts_used, nparts,
            })
        else
            std.debug.print("{d} record(s) produced to '{s}' across {d} of {d} partition(s)\n", .{
                total, stats.topic, parts_used, nparts,
            });
        stats.finish();
        if (total > 0) {
            var lat_buf: [32]u8 = undefined;
            const per_req = if (cli.avgAckMs()) |ms|
                std.fmt.bufPrint(&lat_buf, "{d:.1}ms", .{ms}) catch "?"
            else
                "n/a";
            std.debug.print("{d} produce request(s), {d} retried batch(es), {s} avg ack latency, {d} connection(s)\n", .{
                cli.produce_requests, cli.produce_retries, per_req, cli.conns.count(),
            });
        }
    }
    if (cli.acked_records != total) {
        if (term.color.enabled)
            std.debug.print("{s}warning:{s} broker acknowledged {d} of {d} record(s)\n", .{ term.yellow, term.reset, cli.acked_records, total })
        else
            std.debug.print("warning: broker acknowledged {d} of {d} record(s)\n", .{ cli.acked_records, total });
    }
}

const RecordParseResult = union(enum) {
    record: protocol.Record,
    invalid: []const u8,
};

const JsonRecordField = enum { key, key_b64, value, value_b64, headers, topic, partition, offset, timestamp };

const JsonFieldWarnings = struct {
    const limit = 16;
    const Entry = struct {
        fingerprint: u64,
        preview: [96]u8 = undefined,
        preview_len: usize = 0,
        truncated: bool = false,

        fn init(fingerprint: u64, name: []const u8) Entry {
            var entry: Entry = .{ .fingerprint = fingerprint };
            var writer = std.Io.Writer.fixed(&entry.preview);
            for (name) |byte| {
                std.zig.stringEscape(&.{byte}, &writer) catch {
                    entry.truncated = true;
                    break;
                };
                entry.preview_len = writer.buffered().len;
            }
            return entry;
        }

        fn text(entry: *const Entry) []const u8 {
            return entry.preview[0..entry.preview_len];
        }
    };

    entries: [limit]Entry = undefined,
    len: usize = 0,
    reported: usize = 0,

    fn add(warnings: *JsonFieldWarnings, name: []const u8) void {
        if (warnings.len == limit) return;
        const fingerprint = std.hash.Wyhash.hash(0, name);
        for (warnings.entries[0..warnings.len]) |*seen| {
            if (fingerprint == seen.fingerprint) return;
        }
        warnings.entries[warnings.len] = .init(fingerprint, name);
        warnings.len += 1;
    }

    fn report(warnings: *JsonFieldWarnings, stats: *stats_mod.Stats) void {
        if (warnings.reported == warnings.len) return;
        stats.clearLine();
        for (warnings.entries[warnings.reported..warnings.len]) |*entry| {
            note("warning: ignoring unknown JSON envelope field \"{s}{s}\"; use --format value to send the whole line", .{ entry.text(), if (entry.truncated) "..." else "" });
        }
        warnings.reported = warnings.len;
        if (warnings.reported == limit)
            note("warning: further unknown JSON envelope fields will not be reported", .{});
    }
};

/// Parse a `--json` input line. A non-string value is forwarded verbatim so
/// JSON objects can be sent directly; headers may be an object or an array.
fn jsonRecord(
    alloc: std.mem.Allocator,
    line: []const u8,
    static_headers: []const protocol.Header,
    warnings: ?*JsonFieldWarnings,
) RecordParseResult {
    var sc = json.Scanner{ .src = line, .alloc = alloc };
    var key: ?[]const u8 = null;
    var value: ?[]const u8 = null;
    var seen: std.EnumSet(JsonRecordField) = .empty;
    var headers: std.ArrayListUnmanaged(protocol.Header) = .empty;
    headers.appendSlice(alloc, static_headers) catch oom();

    const shape = "want {\"key\":..,\"value\":..,\"headers\":{..}}";
    const is_obj = sc.beginObject() catch |err| return jsonScanError(err);
    if (!is_obj) return .{ .invalid = "expected a JSON object (" ++ shape ++ ")" };
    var first = true;
    while (sc.nextMember(first) catch |err| return jsonScanError(err)) |m| : (first = false) {
        const field = std.meta.stringToEnum(JsonRecordField, m.key) orelse {
            if (warnings) |w| w.add(m.key);
            continue;
        };
        if (seen.contains(field)) return .{ .invalid = switch (field) {
            inline else => |f| "duplicate \"" ++ @tagName(f) ++ "\" field",
        } };
        seen.insert(field);
        if (field == .value) {
            if (seen.contains(.value_b64)) return .{ .invalid = "use \"value\" or \"value_b64\", not both" };
            value = m.value.bytes();
        } else if (field == .value_b64) {
            if (seen.contains(.value)) return .{ .invalid = "use \"value\" or \"value_b64\", not both" };
            value = switch (m.value) {
                .null => null,
                .string => |v| decodeJsonBase64(alloc, v) orelse return .{ .invalid = "\"value_b64\" is not valid base64" },
                else => return .{ .invalid = "\"value_b64\" must be a string or null" },
            };
        } else if (field == .key) {
            if (seen.contains(.key_b64)) return .{ .invalid = "use \"key\" or \"key_b64\", not both" };
            key = switch (m.value) {
                .null => null,
                .string => |v| v,
                else => return .{ .invalid = "\"key\" must be a string or null" },
            };
        } else if (field == .key_b64) {
            if (seen.contains(.key)) return .{ .invalid = "use \"key\" or \"key_b64\", not both" };
            key = switch (m.value) {
                .null => null,
                .string => |v| decodeJsonBase64(alloc, v) orelse return .{ .invalid = "\"key_b64\" is not valid base64" },
                else => return .{ .invalid = "\"key_b64\" must be a string or null" },
            };
        } else if (field == .headers) {
            switch (m.value) {
                .null => {},
                .object => |raw| {
                    var hs = json.Scanner{ .src = raw, .alloc = alloc };
                    _ = hs.beginObject() catch unreachable;
                    var hfirst = true;
                    while (hs.nextMember(hfirst) catch |err| return jsonScanError(err)) |h| : (hfirst = false) {
                        const hv = jsonHeaderValue(h.value) catch return .{ .invalid = "header values must be strings or null" };
                        headers.append(alloc, .{ .key = h.key, .value = hv }) catch oom();
                    }
                },
                .array => |raw| {
                    var hs = json.Scanner{ .src = raw, .alloc = alloc };
                    _ = hs.beginArray() catch unreachable;
                    var hfirst = true;
                    while (hs.nextElement(hfirst) catch |err| return jsonScanError(err)) : (hfirst = false) {
                        const is_entry = hs.beginObject() catch |err| return jsonScanError(err);
                        if (!is_entry) return .{ .invalid = "header entries must be objects with \"key\" or \"key_b64\"" };
                        var hk: ?[]const u8 = null;
                        var hk_seen = false;
                        var hk_b64_seen = false;
                        var hv: ?[]const u8 = null;
                        var hv_seen = false;
                        var hv_b64_seen = false;
                        var efirst = true;
                        while (hs.nextMember(efirst) catch |err| return jsonScanError(err)) |e| : (efirst = false) {
                            if (std.mem.eql(u8, e.key, "key")) {
                                if (hk_seen) return .{ .invalid = "duplicate \"key\" field in header entry" };
                                if (hk_b64_seen) return .{ .invalid = "use \"key\" or \"key_b64\", not both, in a header entry" };
                                hk_seen = true;
                                hk = switch (e.value) {
                                    .string => |v| v,
                                    else => return .{ .invalid = "header \"key\" must be a string" },
                                };
                            } else if (std.mem.eql(u8, e.key, "key_b64")) {
                                if (hk_b64_seen) return .{ .invalid = "duplicate \"key_b64\" field in header entry" };
                                if (hk_seen) return .{ .invalid = "use \"key\" or \"key_b64\", not both, in a header entry" };
                                hk_b64_seen = true;
                                const encoded = switch (e.value) {
                                    .string => |v| v,
                                    else => return .{ .invalid = "header \"key_b64\" must be a string" },
                                };
                                hk = decodeJsonBase64(alloc, encoded) orelse return .{ .invalid = "header \"key_b64\" is not valid base64" };
                            } else if (std.mem.eql(u8, e.key, "value")) {
                                if (hv_seen) return .{ .invalid = "duplicate \"value\" field in header entry" };
                                if (hv_b64_seen) return .{ .invalid = "use \"value\" or \"value_b64\", not both" };
                                hv_seen = true;
                                hv = jsonHeaderValue(e.value) catch return .{ .invalid = "header values must be strings or null" };
                            } else if (std.mem.eql(u8, e.key, "value_b64")) {
                                if (hv_b64_seen) return .{ .invalid = "duplicate \"value_b64\" field in header entry" };
                                if (hv_seen) return .{ .invalid = "use \"value\" or \"value_b64\", not both" };
                                hv_b64_seen = true;
                                hv = switch (e.value) {
                                    .null => null,
                                    .string => |v| decodeJsonBase64(alloc, v) orelse return .{ .invalid = "\"value_b64\" is not valid base64" },
                                    else => return .{ .invalid = "header \"value_b64\" must be a string or null" },
                                };
                            }
                        }
                        headers.append(alloc, .{
                            .key = hk orelse return .{ .invalid = "header entry has no \"key\" or \"key_b64\"" },
                            .value = hv,
                        }) catch oom();
                    }
                },
                else => return .{ .invalid = "\"headers\" must be an object or array" },
            }
        }
    }
    if (!sc.atEnd()) return jsonScanError(error.Malformed);
    if (!seen.contains(.value) and !seen.contains(.value_b64))
        return .{ .invalid = "JSON object has no \"value\" or \"value_b64\" field; use --format value to send the whole line" };
    return .{ .record = .{
        .key = key,
        .value = value,
        .headers = headers.items,
    } };
}

fn decodeJsonBase64(alloc: std.mem.Allocator, encoded: []const u8) ?[]const u8 {
    return json.decodeBase64(alloc, encoded) catch |err| switch (err) {
        error.OutOfMemory => oom(),
        error.InvalidBase64 => null,
    };
}

test "JSON produce distinguishes tombstones from empty values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const tombstone = jsonRecord(alloc, "{\"key\":\"k\",\"value\":null}", &.{}, null).record;
    try std.testing.expectEqualStrings("k", tombstone.key.?);
    try std.testing.expect(tombstone.value == null);
    try std.testing.expect(jsonRecord(alloc, "{\"value_b64\":null}", &.{}, null).record.value == null);
    try std.testing.expectEqualStrings("", jsonRecord(alloc, "{\"value\":\"\"}", &.{}, null).record.value.?);
    try std.testing.expectEqualStrings("", jsonRecord(alloc, "{\"value_b64\":\"\"}", &.{}, null).record.value.?);
}

test "JSON produce distinguishes null and empty Base64 keys and header values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const rec = jsonRecord(arena.allocator(),
        \\{"key_b64":null,"value":"x","headers":[{"key":"null","value_b64":null},{"key":"empty","value_b64":""}]}
    , &.{}, null).record;
    try std.testing.expect(rec.key == null);
    try std.testing.expectEqual(@as(usize, 2), rec.headers.len);
    try std.testing.expect(rec.headers[0].value == null);
    try std.testing.expectEqualStrings("", rec.headers[1].value.?);
    try std.testing.expectEqualStrings("", jsonRecord(arena.allocator(), "{\"key_b64\":\"\",\"value\":\"x\"}", &.{}, null).record.key.?);
}

fn jsonScanError(err: json.Error) RecordParseResult {
    return switch (err) {
        error.Malformed => .{ .invalid = "invalid JSON (want {\"key\":..,\"value\":..,\"headers\":{..}})" },
        error.OutOfMemory => oom(),
    };
}

fn jsonHeaderValue(v: json.Value) error{InvalidHeaderValue}!?[]const u8 {
    return switch (v) {
        .null => null,
        .string, .object, .array => v.bytes(),
        .other => error.InvalidHeaderValue,
    };
}

test "JSON record parsing returns a diagnostic without exiting" {
    const alloc = std.testing.allocator;
    const valid = jsonRecord(alloc, "{\"value\":42}", &.{}, null);
    try std.testing.expectEqualStrings("42", valid.record.value.?);
    const invalid = jsonRecord(alloc, "{\"value\":tru}", &.{}, null);
    try std.testing.expect(std.mem.startsWith(u8, invalid.invalid, "invalid JSON"));
    const invalid_header = jsonRecord(alloc, "{\"value\":42,\"headers\":{\"x\":false}}", &.{}, null);
    try std.testing.expectEqualStrings("header values must be strings or null", invalid_header.invalid);
}

test "JSON header entries decode binary key names and reject invalid definitions" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const valid = jsonRecord(alloc, "{\"value\":\"x\",\"headers\":[{\"key_b64\":\"/w==\",\"value\":\"v\"}]}", &.{}, null);
    try std.testing.expectEqualStrings("\xff", valid.record.headers[0].key);
    try std.testing.expectEqualStrings("v", valid.record.headers[0].value.?);
    const invalid_base64 = jsonRecord(alloc, "{\"value\":\"x\",\"headers\":[{\"key_b64\":\"!!!!\"}]}", &.{}, null);
    try std.testing.expectEqualStrings("header \"key_b64\" is not valid base64", invalid_base64.invalid);
    const conflicting = jsonRecord(alloc, "{\"value\":\"x\",\"headers\":[{\"key_b64\":\"/w==\",\"key\":\"h\"}]}", &.{}, null);
    try std.testing.expectEqualStrings("use \"key\" or \"key_b64\", not both, in a header entry", conflicting.invalid);
}

test "JSON records reject duplicate envelope fields but preserve repeated Kafka headers and payload keys" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const probes = [_]struct { line: []const u8, message: []const u8 }{
        .{ .line = "{\"value\":1,\"value\":2}", .message = "duplicate \"value\" field" },
        .{ .line = "{\"value\":null,\"value\":2}", .message = "duplicate \"value\" field" },
        .{ .line = "{\"value_b64\":null,\"value\":2}", .message = "use \"value\" or \"value_b64\", not both" },
        .{ .line = "{\"value_b64\":\"eA==\",\"value_b64\":\"eQ==\"}", .message = "duplicate \"value_b64\" field" },
        .{ .line = "{\"value\":0,\"key\":null,\"\\u006bey\":\"k\"}", .message = "duplicate \"key\" field" },
        .{ .line = "{\"value\":0,\"key_b64\":\"eA==\",\"key_b64\":\"eQ==\"}", .message = "duplicate \"key_b64\" field" },
        .{ .line = "{\"value\":0,\"headers\":null,\"headers\":[]}", .message = "duplicate \"headers\" field" },
        .{ .line = "{\"value\":0,\"partition\":0,\"partition\":1}", .message = "duplicate \"partition\" field" },
        .{ .line = "{\"value\":0,\"headers\":[{\"key\":\"x\",\"key\":\"y\"}]}", .message = "duplicate \"key\" field in header entry" },
        .{ .line = "{\"value\":0,\"headers\":[{\"key_b64\":\"eA==\",\"key_b64\":\"eQ==\"}]}", .message = "duplicate \"key_b64\" field in header entry" },
        .{ .line = "{\"value\":0,\"headers\":[{\"key\":\"h\",\"value\":null,\"value\":\"v\"}]}", .message = "duplicate \"value\" field in header entry" },
        .{ .line = "{\"value\":0,\"headers\":[{\"key\":\"h\",\"value_b64\":\"eA==\",\"value_b64\":\"eQ==\"}]}", .message = "duplicate \"value_b64\" field in header entry" },
    };
    for (probes) |probe| {
        const result = jsonRecord(alloc, probe.line, &.{}, null);
        try std.testing.expectEqualStrings(probe.message, result.invalid);
    }
    const valid = jsonRecord(alloc, "{\"unknown\":1,\"unknown\":2,\"value\":{\"x\":1,\"x\":2},\"headers\":[{\"key\":\"h\"},{\"key\":\"h\"}]}", &.{}, null);
    try std.testing.expectEqualStrings("{\"x\":1,\"x\":2}", valid.record.value.?);
    try std.testing.expectEqual(@as(usize, 2), valid.record.headers.len);
}

test "JSON produce identifies unknown top-level fields but not consume metadata" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var unknown: JsonFieldWarnings = .{};
    const result = jsonRecord(arena.allocator(),
        \\{"topic":"events","partition":0,"offset":5,"timestamp":123,"key":"k","headers":{"source":"app"},"id":1,"value":{"price":100},"price":100}
    , &.{}, &unknown);
    try std.testing.expectEqualStrings("{\"price\":100}", result.record.value.?);
    try std.testing.expectEqual(@as(usize, 2), unknown.len);
    try std.testing.expectEqualStrings("id", unknown.entries[0].text());
    try std.testing.expectEqualStrings("price", unknown.entries[1].text());
}

test "JSON produce caps distinct unknown envelope fields across records" {
    var warnings: JsonFieldWarnings = .{};
    var lines: [JsonFieldWarnings.limit + 2][64]u8 = undefined;
    for (&lines, 0..) |*buf, i| {
        const line = try std.fmt.bufPrint(buf, "{{\"id\":1,\"field{d}\":2,\"value\":3}}", .{i});
        const result = jsonRecord(std.testing.failing_allocator, line, &.{}, &warnings);
        try std.testing.expectEqualStrings("3", result.record.value.?);
        try std.testing.expectEqual(@min(i + 2, JsonFieldWarnings.limit), warnings.len);
    }
    try std.testing.expectEqualStrings("id", warnings.entries[0].text());
    try std.testing.expectEqualStrings("field14", warnings.entries[warnings.len - 1].text());
}

test "JSON produce caps escaped field previews without splitting escape sequences" {
    var warnings: JsonFieldWarnings = .{};
    const prefix: [94]u8 = @splat('a');
    warnings.add(prefix ++ "\x1b" ++ "different tails");
    warnings.add(prefix ++ "\x1b" ++ "are not duplicates");
    try std.testing.expectEqual(@as(usize, 2), warnings.len);
    try std.testing.expectEqualStrings(&prefix, warnings.entries[0].text());
    try std.testing.expect(warnings.entries[0].truncated);
}

test "JSON produce missing value suggests raw value format" {
    const result = jsonRecord(std.testing.allocator, "{\"id\":1}", &.{}, null);
    try std.testing.expect(std.mem.indexOf(u8, result.invalid, "--format value") != null);
}

fn note(comptime fmt: []const u8, args: anytype) void {
    if (term.color.enabled)
        out(term.dim ++ "kite: " ++ fmt ++ term.reset ++ "\n", args)
    else
        out("kite: " ++ fmt ++ "\n", args);
}

/// Success note: a green check mark instead of the dim `kite:` prefix
/// when stderr is colored.
fn done(comptime fmt: []const u8, args: anytype) void {
    if (term.color.enabled)
        out(term.green ++ "\u{2713} " ++ term.reset ++ fmt ++ "\n", args)
    else
        out("kite: " ++ fmt ++ "\n", args);
}

fn stdoutFailed() noreturn {
    if (stdoutClosed()) std.process.exit(0);
    fatal("cannot write stdout", .{});
}

fn writeStyledOut(w: *std.Io.Writer, color: bool, code: []const u8, text: []const u8) void {
    if (color) w.writeAll(code) catch stdoutFailed();
    w.writeAll(text) catch stdoutFailed();
    if (color) w.writeAll(term.reset) catch stdoutFailed();
}

const search_path_hint = "./kite.yaml, ./kite.properties, $XDG_CONFIG_HOME/kite/, ~/.config/kite/";

/// Resolve configuration from flags, environment and properties file.
var dummy_source: config.Source = .{};

fn loadConfig(init: std.process.Init, alloc: std.mem.Allocator, common: cli_args.Common, source: *config.Source) config.Config {
    var cfg = config.load(init.io, alloc, init.environ_map, .{
        .bootstrap = common.bootstrap,
        .config_path = common.config_path,
        .target = common.target,
    }, source) catch |err| switch (err) {
        error.ConfigNotFound => fatalKind(
            .config,
            null,
            "no broker configured. Pass -b HOST:PORT, set BOOTSTRAP_SERVERS, or run 'kite cluster init' to create a kite.yaml (searched {s})",
            .{search_path_hint},
        ),
        error.ConfigFileNotFound => fatalKind(.config, null, "config file '{f}' not found", .{term.escaped(source.requested.?)}),
        error.ConfigFileUnreadable => fatalKind(.config, null, "cannot read config file '{f}'", .{term.escaped(source.requested orelse source.file.?)}),
        error.MissingBootstrapServers => fatalKind(
            .config,
            null,
            "'{f}' has no bootstrap.servers; add it, or pass -b HOST:PORT / set BOOTSTRAP_SERVERS",
            .{term.escaped(source.file.?)},
        ),
        error.InvalidSecurityProtocol => fatalKind(.config, null, "invalid security.protocol (want PLAINTEXT, SSL, SASL_SSL, or SASL_PLAINTEXT)", .{}),
        error.InvalidSaslMechanism => fatalKind(.config, null, "invalid sasl.mechanism (want PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, or OAUTHBEARER)", .{}),
        error.MissingSaslMechanism => fatalKind(.config, null, "security.protocol=SASL_* requires sasl.mechanism", .{}),
        error.MissingSaslCredentials => fatalKind(.config, null, "sasl.mechanism set but sasl.username/sasl.password missing", .{}),
        error.MissingSaslOauthBearerToken => fatalKind(.config, null, "sasl.mechanism=OAUTHBEARER requires sasl.oauthbearer.token", .{}),
        error.MissingSslKeystoreLocation => fatalKind(.config, null, "ssl.keystore.key requires ssl.keystore.location", .{}),
        error.TargetWithoutFile => {
            const target = source.target.?;
            if (!config.validTargetName(target))
                fatalKind(.config, null, "'{f}' is not a valid cluster name (letters, digits, '-' and '_' only)", .{term.escaped(target)});
            fatalKind(.config, null, "cluster '{s}' requires a config file (searched {s}); run 'kite cluster init @{s}' to create a kite.yaml", .{ target, search_path_hint, target });
        },
        error.ConfigSyntax => fatalKind(.config, null, "{f}:{d}: {s}", .{ term.escaped(source.file.?), source.diag.line, source.diag.msg }),
        error.UnknownTarget => unknownTargetFatal(alloc, source),
        error.OutOfMemory => fatal("out of memory", .{}),
    };
    cfg.verbose = common.verbose;
    if (common.verbose) {
        const file = if (source.file) |path| terminalText(alloc, path) else null;
        var layers: std.ArrayListUnmanaged([]const u8) = .empty;
        if (source.flags) layers.append(alloc, "flags") catch oom();
        if (source.target) |target| {
            const layer = std.fmt.allocPrint(alloc, "@{s} ({s})", .{ terminalText(alloc, target), file.? }) catch oom();
            layers.append(alloc, layer) catch oom();
        }
        if (source.env) layers.append(alloc, "environment") catch oom();
        if (file) |path| {
            if (source.target == null) {
                layers.append(alloc, path) catch oom();
            } else if (std.mem.indexOfScalar(config.Origin, &source.origins.values, .file) != null) {
                const layer = std.fmt.allocPrint(alloc, "{s} (shared)", .{path}) catch oom();
                layers.append(alloc, layer) catch oom();
            }
        }
        const trace = if (layers.items.len == 0) "(nothing)" else std.mem.join(alloc, " > ", layers.items) catch oom();
        std.debug.print("kite: config from {s}\n", .{trace});
    }
    return cfg;
}

fn unknownTargetFatal(alloc: std.mem.Allocator, source: *config.Source) noreturn {
    const target = term.escaped(source.target.?);
    const file = term.escaped(source.file.?);
    if (source.file_kind == .properties)
        fatalKind(.config, null, "no cluster '{f}' in {f} (properties files define a single cluster; use kite.yaml for several)", .{ target, file });
    if (source.targets.len == 0)
        fatalKind(.config, null, "no cluster '{f}' in {f} (file defines no clusters)", .{ target, file });
    const names = std.mem.join(alloc, ", ", source.targets) catch fatal("out of memory", .{});
    fatalKind(.config, null, "no cluster '{f}' in {f} (available: {s})", .{ target, file, names });
}

const ErrorTarget = struct {
    name: ?[]const u8,
    config_path: ?[]const u8,
    bootstrap: ?[]const u8,
    quiet: bool,

    fn init(source: *const config.Source, common: cli_args.Common, env: *const std.process.Environ.Map) ErrorTarget {
        return .{
            .name = source.target,
            .config_path = source.requested,
            .bootstrap = if (source.origins.get(.bootstrap_servers) == .env) env.get("BOOTSTRAP_SERVERS") else common.bootstrap,
            .quiet = common.quiet,
        };
    }

    fn context(target: ErrorTarget, alloc: std.mem.Allocator) []const u8 {
        if (target.bootstrap) |bootstrap| {
            const address = terminalText(alloc, bootstrap);
            if (target.name) |name| return std.fmt.allocPrint(alloc, " on bootstrap '{s}' (overriding cluster '{s}')", .{
                address, terminalText(alloc, name),
            }) catch oom();
            return std.fmt.allocPrint(alloc, " on bootstrap '{s}'", .{address}) catch oom();
        }
        const name = target.name orelse return "";
        return std.fmt.allocPrint(alloc, " on cluster '{s}'", .{terminalText(alloc, name)}) catch oom();
    }

    fn listHint(target: ErrorTarget, alloc: std.mem.Allocator, resource: enum { group, topic }) []const u8 {
        for ([_]?[]const u8{ target.name, target.config_path, target.bootstrap }) |value|
            if (value) |arg| if (!isSafeHintArg(arg)) return "";

        var command: std.Io.Writer.Allocating = .init(alloc);
        const w = &command.writer;
        w.writeAll(switch (resource) {
            .group => "; try: kite group list --all",
            .topic => "; try: kite topic list",
        }) catch oom();
        if (target.name) |name| {
            w.writeByte(' ') catch oom();
            writeShellArg(w, std.fmt.allocPrint(alloc, "@{s}", .{name}) catch oom()) catch oom();
        }
        if (target.config_path) |path| {
            w.writeAll(" --config ") catch oom();
            writeShellArg(w, path) catch oom();
        }
        if (target.bootstrap) |bootstrap| {
            w.writeAll(" --bootstrap ") catch oom();
            writeShellArg(w, bootstrap) catch oom();
        }
        return command.toOwnedSlice() catch oom();
    }
};

fn isSafeHintArg(value: []const u8) bool {
    const utf8 = std.unicode.Utf8View.init(value) catch return false;
    var it = utf8.iterator();
    while (it.nextCodepoint()) |cp| {
        if (cp < 0x20 or cp == 0x7f or term.isUnicodeDisplayControl(cp)) return false;
    }
    return true;
}

fn missingTopic(alloc: std.mem.Allocator, target: ErrorTarget, topic: []const u8, code: []const u8, comptime extra: []const u8) []const u8 {
    return std.fmt.allocPrint(alloc, "topic '{s}' does not exist" ++ extra ++ "{s}: {s}{s}", .{
        terminalText(alloc, topic), target.context(alloc), code, target.listHint(alloc, .topic),
    }) catch oom();
}

fn missingGroup(alloc: std.mem.Allocator, target: ErrorTarget, group: []const u8) noreturn {
    fatal("consumer group '{s}' not found{s}: GROUP_ID_NOT_FOUND{s}", .{
        terminalText(alloc, group), target.context(alloc), target.listHint(alloc, .group),
    });
}

/// Read confirmations from /dev/tty rather than stdin, which may be a pipe.
fn openConfirmTerminal(io: std.Io) ?std.Io.File {
    if (!(std.Io.File.stderr().isTty(io) catch false)) return null;
    return std.Io.Dir.cwd().openFile(io, "/dev/tty", .{}) catch null;
}

fn confirm(io: std.Io, tty: std.Io.File, comptime fmt: []const u8, args: anytype) bool {
    if (term.color.enabled)
        out(term.dim ++ "kite: " ++ fmt ++ term.reset, args)
    else
        out("kite: " ++ fmt, args);
    var buf: [256]u8 = undefined;
    var fr = tty.reader(io, &buf);
    const line = fr.interface.takeDelimiter('\n') catch return false;
    const answer = std.mem.trim(u8, line orelse return false, " \t\r");
    return std.ascii.eqlIgnoreCase(answer, "y") or std.ascii.eqlIgnoreCase(answer, "yes");
}

fn formatCreationTarget(alloc: std.mem.Allocator, cfg: *const config.Config, target: ?[]const u8) ![]const u8 {
    const bootstrap = try config.valueString(cfg, alloc, .bootstrap_servers);
    defer alloc.free(bootstrap);
    return if (target) |name|
        std.fmt.allocPrint(alloc, "cluster '{s}' ({s})", .{ name, bootstrap })
    else
        std.fmt.allocPrint(alloc, "the cluster at {s}", .{bootstrap});
}

test "produce creation target names the selected cluster and bootstrap endpoints" {
    const alloc = std.testing.allocator;
    var servers = [_][]const u8{ "broker:9092", "[::1]:9092" };
    const cfg: config.Config = .{ .bootstrap_servers = &servers };
    const named = try formatCreationTarget(alloc, &cfg, "prod");
    defer alloc.free(named);
    try std.testing.expectEqualStrings("cluster 'prod' (broker:9092,[::1]:9092)", named);
    const unnamed = try formatCreationTarget(alloc, &cfg, null);
    defer alloc.free(unnamed);
    try std.testing.expectEqualStrings("the cluster at broker:9092,[::1]:9092", unnamed);
}

fn shouldCreateTopic(cli: *client.Client, topic: []const u8, target: ?[]const u8, without_terminal: bool) bool {
    const tty = openConfirmTerminal(cli.io) orelse return without_terminal;
    defer tty.close(cli.io);
    const label = formatCreationTarget(cli.alloc, cli.cfg, target) catch oom();
    defer cli.alloc.free(label);
    return confirm(cli.io, tty, "topic '{s}' does not exist on {s}. Create it? [y/N] ", .{ topic, label });
}

/// Create the missing topic, then poll metadata until the brokers agree on
/// its partition->leader table (a fresh topic reports no leader briefly).
fn createAndResolve(cli: *client.Client, alloc: std.mem.Allocator, topic: []const u8, access: []const u8, target: ErrorTarget) void {
    if (!shouldCreateTopic(cli, topic, target.name, true))
        fatal("{s}", .{missingTopic(alloc, target, topic, protocol.ErrorCode.unknown_topic_or_partition.name(), " and was not created")});
    // TopicAlreadyExists counts as success: someone else won the race.
    _ = cli.createTopic(topic, .{}) catch |err| switch (err) {
        error.TopicAlreadyExists => client.Client.CreateResult{ .partitions = -1, .replication_factor = -1 },
        error.TopicAuthorizationFailed => fatalKind(
            .unauthorized,
            .topic_authorization_failed,
            "not authorized to create topic '{s}' (check ACLs for this principal)",
            .{topic},
        ),
        else => fatalErr(cli, "could not create topic"),
    };
    if (!target.quiet) done("created topic '{s}'", .{topic});
    waitForTopic(cli, topic, access, target.quiet);
}

/// Poll metadata until the brokers agree on the topic's partition->leader
/// table (a fresh topic reports no leader briefly).
fn waitForTopic(cli: *client.Client, topic: []const u8, access: []const u8, quiet: bool) void {
    const max_attempts = 10;
    const retry_ms = 200;
    var attempt: usize = 0;
    while (true) {
        if (cli.refreshMetadata(topic)) |_| {
            if (attempt > 0 and !quiet) note("topic '{s}' is ready", .{topic});
            return;
        } else |err| switch (err) {
            error.TopicNotFound, error.MetadataFailed, error.MetadataUnavailable => {
                attempt += 1;
                if (attempt >= max_attempts)
                    fatalErr(cli, "topic was created but its metadata did not appear in time; retry the command in a moment");
                if (attempt == 1 and !quiet)
                    note("waiting for the cluster to publish metadata for '{s}' (up to {d} ms) ...", .{ topic, max_attempts * retry_ms });
                cli.sleep(retry_ms);
            },
            error.TopicAuthorizationFailed => fatalKind(
                .unauthorized,
                .topic_authorization_failed,
                "not authorized to {s} topic '{s}' (check ACLs for this principal; on managed clusters this is also what a missing topic looks like)",
                .{ access, topic },
            ),
            else => fatalErr(cli, "metadata lookup failed"),
        }
    }
}

const MissingTopic = enum {
    fail,
    require_existing,
    create,
    auto_create,
};

fn resolveTopic(cli: *client.Client, alloc: std.mem.Allocator, topic: []const u8, access: []const u8, target: ErrorTarget, missing: MissingTopic) void {
    var allow_auto_topic_creation = missing == .auto_create;
    if (allow_auto_topic_creation) {
        if (openConfirmTerminal(cli.io)) |tty| {
            tty.close(cli.io);
            allow_auto_topic_creation = false;
        }
    }
    var retry: client.Retry = .{};
    while (true) {
        cli.refreshMetadataWithAutoCreate(topic, allow_auto_topic_creation) catch |err| switch (err) {
            error.MetadataUnavailable => {
                if (retry.pause(cli)) continue;
                fatalErr(cli, "metadata lookup failed");
            },
            error.TopicNotFound => switch (missing) {
                .fail => fatal("{s}", .{missingTopic(alloc, target, topic, protocol.ErrorCode.unknown_topic_or_partition.name(), "")}),
                .require_existing => fatal("{s}", .{missingTopic(alloc, target, topic, protocol.ErrorCode.unknown_topic_or_partition.name(), " (--require-existing prevents creation)")}),
                .create => createAndResolve(cli, alloc, topic, access, target),
                .auto_create => {
                    if (allow_auto_topic_creation) {
                        // Kafka also returns UNKNOWN_TOPIC_OR_PARTITION while auto-creation is in flight.
                        if (retry.pause(cli)) continue;
                        fatal("{s}", .{missingTopic(alloc, target, topic, protocol.ErrorCode.unknown_topic_or_partition.name(), "")});
                    }
                    if (!shouldCreateTopic(cli, topic, target.name, false))
                        fatal("{s}", .{missingTopic(alloc, target, topic, protocol.ErrorCode.unknown_topic_or_partition.name(), " and was not created")});
                    allow_auto_topic_creation = true;
                    retry = .{};
                    continue;
                },
            },
            error.TopicAuthorizationFailed => fatalKind(
                .unauthorized,
                .topic_authorization_failed,
                "not authorized to {s} topic '{s}' (check ACLs for this principal; on managed clusters this is also what a missing topic looks like)",
                .{ access, topic },
            ),
            else => fatalErr(cli, "metadata lookup failed"),
        };
        return;
    }
}

/// Bootstrap and fetch topic metadata, exiting with a mode-aware message.
fn connectAndResolve(cli: *client.Client, alloc: std.mem.Allocator, topic: []const u8, access: []const u8, target: ErrorTarget, missing: MissingTopic) void {
    cli.bootstrap() catch bootstrapFatal(cli);
    resolveTopic(cli, alloc, topic, access, target, missing);
}

fn writeShellArg(w: *std.Io.Writer, arg: []const u8) std.Io.Writer.Error!void {
    if (arg.len > 0) {
        for (arg) |ch| {
            if (!std.ascii.isAlphanumeric(ch) and std.mem.indexOfScalar(u8, "_-./:,@", ch) == null) break;
        } else return w.writeAll(arg);
    }
    try w.writeByte('\'');
    var parts = std.mem.splitScalar(u8, arg, '\'');
    try w.writeAll(parts.first());
    while (parts.next()) |part| {
        try w.writeAll("'\\''");
        try w.writeAll(part);
    }
    try w.writeByte('\'');
}

fn consumeHintArgs(alloc: std.mem.Allocator, name: []const u8, common: cli_args.Common) ![]const u8 {
    var args: std.Io.Writer.Allocating = .init(alloc);
    defer args.deinit();
    const w = &args.writer;
    try writeShellArg(w, name);
    if (common.target) |target| {
        try w.writeAll(" @");
        try writeShellArg(w, target);
    }
    if (common.bootstrap) |bootstrap| {
        try w.writeAll(" --bootstrap ");
        try writeShellArg(w, bootstrap);
    }
    if (common.config_path) |path| {
        try w.writeAll(" --config ");
        try writeShellArg(w, path);
    }
    return args.toOwnedSlice();
}

test "consume hint arguments preserve explicit connection options" {
    const alloc = std.testing.allocator;
    const args = try consumeHintArgs(alloc, "sales group", .{
        .bootstrap = "[::1]:9092,localhost:9092",
        .config_path = "broker's config.yaml",
        .target = "staging",
        .verbose = true,
    });
    defer alloc.free(args);
    try std.testing.expectEqualStrings("'sales group' @staging --bootstrap '[::1]:9092,localhost:9092' --config 'broker'\\''s config.yaml'", args);
}

fn runConsume(init: std.process.Init, command: cli_args.Command, args: []const []const u8, alloc: std.mem.Allocator) noreturn {
    const parsed = cli_args.parseConsumeCommand(alloc, command, args);
    const consume = switch (parsed) {
        .help => {
            showHelpPage(init, alloc, command.helpPage());
            std.process.exit(0);
        },
        .err => |message| parseFatal(init, message, if (command == .consume) cli_args.consume_usage else cli_args.errCat(alloc, &.{ "Usage: kite ", @tagName(command), " [OPTIONS] [@CLUSTER] TOPIC\n" })),
        .ok => |value| value,
    };
    const topic_name = consume.topic;
    const topic_label = consume.topic_regex orelse if (consume.topics.len > 1)
        std.mem.join(alloc, ",", consume.topics) catch oom()
    else
        topic_name;
    const verbose = consume.common.verbose;
    const quiet = consume.common.quiet;

    var cfg = loadConfig(init, alloc, consume.common, &dummy_source);
    // Periodic metadata replaces broker and partition allocations out of arena order.
    const client_alloc = if (consume.group != null or (consume.follow and consume.partition == null))
        std.heap.page_allocator
    else
        alloc;
    var cli = client.Client.init(client_alloc, init.io, init.environ_map, &cfg);
    if (consume.common.timeout_ms) |ms| cli.setCommandDeadline(ms);
    cli.operation = .consume;
    const target = ErrorTarget.init(&dummy_source, consume.common, init.environ_map);
    cli.bootstrap() catch bootstrapFatal(&cli);
    if (consume.topic_regex == null) {
        if (consume.topics.len > 1) {
            for (consume.topics[1..]) |topic| resolveTopic(&cli, alloc, topic, "read", target, .fail);
        }
        resolveTopic(&cli, alloc, topic_name, "read", target, .fail);
    }

    const stdout_tty = std.Io.File.stdout().isTty(init.io) catch false;
    const stdout_color = stdout_tty and term.detect(init.io, std.Io.File.stdout(), init.environ_map);
    const stderr_tty = std.Io.File.stderr().isTty(init.io) catch false;
    // An explicit record cap or --follow disables the default piped idle bound.
    const idle_ms: ?u64 = if (consume.follow)
        null
    else if (consume.idle_ms) |ms|
        ms
    else if (consume.max_records == null and !stdout_tty)
        default_idle_ms
    else
        null;
    const limits: stats_mod.ConsumeLimits = .{
        .max_records = consume.max_records,
        .idle_ms = idle_ms,
        .follow = consume.follow,
        .default_idle = idle_ms != null and consume.idle_ms == null,
    };

    var stdout_buf: [64 * 1024]u8 = undefined;
    var stdout = std.Io.File.stdout().writer(init.io, &stdout_buf);
    var stats = stats_mod.Stats.init(init.io, topic_label, stderr_tty and !verbose and !quiet);
    stats.pretty = stderr_tty;
    stats.heatstrip = consume.heatstrip;
    stats.mode = .consume;
    if (consume.group != null) stats.rebalance_state = .awaiting;
    defer stats.deinit();
    live_stats = &stats;
    stats.clear_before_output = stdout_tty;
    if (stats.live and stdout_tty) {
        stats.sticky_signals = &sticky_signals;
        std.posix.sigaction(.WINCH, &.{
            .handler = .{ .handler = onResize },
            .mask = std.posix.sigemptyset(),
            .flags = std.posix.SA.RESTART,
        }, null);
    }
    stats.consume_limits = limits;
    stats.waiting = if (consume.group != null) .group_assignment else switch (consume.start) {
        .latest => .latest,
        .earliest => .earliest,
        .offset, .relative, .time => .offset,
    };
    if (verbose) {
        var line: [128]u8 = undefined;
        var w: std.Io.Writer = .fixed(&line);
        limits.writeVerbose(&w) catch unreachable;
        std.debug.print("kite: consuming '{s}'{s}\n", .{ topic_label, w.buffered() });
    }
    installSignalHandlers();
    const tty = if (!quiet and consume.max_records != 0 and stderr_tty) openConfirmTerminal(init.io) else null;
    const input_file: ?std.Io.File = if (tty) |file| file else if (!quiet and consume.max_records != 0 and stderr_tty and
        (std.Io.File.stdin().isTty(init.io) catch false)) .stdin() else null;
    var input = if (input_file) |file| term.LiveInput.init(file.handle) else null;
    var controls: consumer.LiveControls = undefined;
    if (input) |*keys| {
        live_input = keys;
        stats.live_heatstrip = true;
        controls = .{ .input = keys, .format = consume.common.format, .stdout_tty = stdout_tty };
    }
    if (stats.sticky_signals != null or input != null) {
        installSuspendHandler();
        std.posix.sigaction(.CONT, &.{
            .handler = .{ .handler = onContinue },
            .mask = std.posix.sigemptyset(),
            .flags = 0,
        }, null);
    }
    if (consume.max_records != 0 and !stdoutClosed()) stats.maybeRender();
    var diagnostics: consumer.Diagnostics = .{};
    const consumed = consumer.run(&cli, .{
        .topic = topic_name,
        .topics = consume.topics,
        .topic_regex = consume.topic_regex,
        .group = consume.group,
        .group_protocol = consume.group_protocol orelse cfg.group_protocol,
        .group_instance_id = consume.group_instance_id orelse cfg.group_instance_id,
        .isolation = consume.isolation,
        .follow = consume.follow,
        .start = consume.start,
        .offset = consume.offset,
        .partition = consume.partition,
        .max_records = consume.max_records,
        .idle_ms = idle_ms,
        .format = consume.common.format,
        .controls = if (input != null) &controls else null,
        .stats = &stats,
        .diagnostics = &diagnostics,
        .stop = &interrupted,
        .sink_closed = stdoutClosed,
        .color = stdout_color,
    }, &stdout.interface) catch |err| switch (err) {
        error.PartitionNotFound => fatal("partition {d} not found in topic '{s}'{s}; valid partitions: 0..{d}", .{
            consume.partition.?, terminalText(alloc, topic_name), target.context(alloc), cli.partitionCount() - 1,
        }),
        error.GroupNotFound => missingGroup(alloc, target, consume.group.?),
        error.OffsetOutOfRange => fatalErr(&cli, "cannot start consuming"),
        error.WriteFailed => {
            restoreLiveInput();
            const write_err = stdout.err orelse error.Unexpected;
            if (write_err == error.BrokenPipe or stdoutClosed()) {
                stats.clearLine();
                std.process.exit(0);
            }
            fatal("cannot write stdout: {s}", .{@errorName(write_err)});
        },
        error.CommandDeadlineExceeded => fatalErr(&cli, "command timed out"),
        error.FetchFailed => fatalErr(&cli, "consume failed"),
        error.FinalCommitFailed => fatalErr(&cli, "final commit failed"),
        else => fatalErr(&cli, "consume failed"),
    };
    restoreLiveInput();
    if (tty) |file| file.close(init.io);
    stats.beforeOutput();
    stdout.flush() catch |err| switch (err) {
        error.BrokenPipe => {
            stats.clearLine();
            std.process.exit(0);
        },
        else => fatal("cannot write stdout: {s}", .{@errorName(err)}),
    };
    const stopped_by_signal = interrupted.load(.acquire);
    const reason: []const u8 = if (stopped_by_signal)
        "interrupted"
    else if (consume.max_records != null and consumed >= consume.max_records.?)
        ""
    else if (idle_ms != null)
        "idle timeout"
    else
        "";
    stats.clearLine();
    if (!quiet and stats.pretty) {
        const mark: stats_mod.Stats.Mark = if (consumed == 0)
            .empty
        else if (stopped_by_signal)
            .interrupted
        else
            .ok;
        var line: [1024]u8 = undefined;
        var w: std.Io.Writer = .fixed(&line);
        stats.writeSummary(&w, "consumed from", "", reason, mark, term.color.enabled);
        std.debug.print("{s}", .{w.buffered()});
    } else if (!quiet) {
        const old_reason = if (reason.len > 0)
            std.fmt.allocPrint(alloc, " ({s})", .{reason}) catch reason
        else
            reason;
        if (term.color.enabled)
            std.debug.print("{s}{d}{s} record(s) consumed from '{s}{s}{s}'{s}\n", .{
                term.bold, consumed, term.reset, term.cyan, topic_label, term.reset, old_reason,
            })
        else
            std.debug.print("{d} record(s) consumed from '{s}'{s}\n", .{ consumed, topic_label, old_reason });
        stats.finish();
    }
    if (consumed == 0 and !quiet) {
        if (consume.group) |group| {
            if (!diagnostics.assignment_seen) {
                note("no records arrived; the group did not receive a partition assignment", .{});
            } else if (!diagnostics.saved and !diagnostics.saved_offsets_reset and !diagnostics.fresh and !diagnostics.pending) {
                note("no records arrived; this group member has no partitions assigned", .{});
            }
            if (diagnostics.saved) {
                const resumed = if (diagnostics.fresh or diagnostics.saved_offsets_reset or diagnostics.pending)
                    "the group resumed some partitions at saved offsets"
                else
                    "no records arrived; the group resumed at its saved offsets";
                if (group[0] == '@' or group[0] == '-') {
                    note("{s}; inspect the group's offsets", .{resumed});
                } else {
                    const describe_args = consumeHintArgs(alloc, group, consume.common) catch fatal("out of memory", .{});
                    note("{s}; inspect them with kite group describe {s}", .{ resumed, describe_args });
                }
            }
            if (diagnostics.fresh) {
                if (consume.start == .latest)
                    note("assigned partitions without saved offsets started at latest", .{})
                else
                    note("assigned partitions without saved offsets started from the beginning", .{});
            }
            if (diagnostics.saved_offsets_reset) {
                if (consume.start == .latest)
                    note("assigned partitions with out-of-range saved offsets restarted at latest", .{})
                else
                    note("assigned partitions with out-of-range saved offsets restarted from the beginning", .{});
            }
            if (topic_name.len != 0 and (diagnostics.saved or ((diagnostics.fresh or diagnostics.saved_offsets_reset) and consume.start == .latest))) {
                const preview_args = consumeHintArgs(alloc, topic_name, consume.common) catch fatal("out of memory", .{});
                const isolation_arg = if (consume.isolation == .read_uncommitted) " --read-uncommitted" else "";
                note("preview history without changing group offsets: kite consume -o start -n 10 --idle 3s {s}{s}", .{ preview_args, isolation_arg });
            }
            if (diagnostics.pending) {
                if (diagnostics.unstable_commit)
                    note("some group offsets are waiting for a transactional commit to resolve; use --follow to wait", .{})
                else
                    note("some assigned partitions did not resolve their starting offsets", .{});
            }
        } else if (!stats.live and consume.start == .latest) {
            note("no records arrived; consume starts at the latest offset, use -o start to read existing records", .{});
        }
        if (std.mem.eql(u8, reason, "idle timeout") and diagnostics.hidden_records)
            note("open transactions are hiding records; use --follow to wait for them to resolve", .{});
    }
    cli.deinit();
    std.process.exit(if (stopped_by_signal) 130 else 0);
}

/// `kite cluster [list|set NAME]`: pick, list, or persistently select the
/// cluster other commands talk to. Lists without resolving a full Config
/// so incomplete clusters still show.
fn runCluster(init: std.process.Init, args: []const []const u8, alloc: std.mem.Allocator) noreturn {
    const parsed = cli_args.parseCluster(alloc, args);
    const cluster = switch (parsed) {
        .help => {
            showHelpPage(init, alloc, cli_args.cluster_help);
            std.process.exit(0);
        },
        .err => |message| parseFatal(init, message, cli_args.cluster_usage),
        .ok => |value| value,
    };
    const common = cluster.common;
    if (cluster.action == .init) runClusterInit(init, alloc, cluster);

    var source: config.Source = .{};
    const targets = config.listTargets(init.io, alloc, init.environ_map, .{
        .config_path = common.config_path,
    }, &source) catch |err| switch (err) {
        error.ConfigNotFound => fatal("no config file found (searched {s}); run 'kite cluster init' to create a kite.yaml", .{search_path_hint}),
        error.ConfigFileNotFound => fatal("config file '{f}' not found", .{term.escaped(source.requested.?)}),
        error.ConfigFileUnreadable => fatal("cannot read config file '{f}'", .{term.escaped(source.requested orelse source.file.?)}),
        error.ConfigSyntax => fatal("{f}:{d}: {s}", .{ term.escaped(source.file.?), source.diag.line, source.diag.msg }),
        error.UnknownTarget => unknownTargetFatal(alloc, &source),
        error.OutOfMemory => fatal("out of memory", .{}),
        else => unreachable,
    };

    switch (cluster.action) {
        .init => unreachable, // handled above, before listTargets
        .list => {},
        .set => {
            setCurrentCluster(init, alloc, common, cluster.name.?, &source, targets.names);
            std.process.exit(0);
        },
        .pick => {
            if (targets.names.len == 0)
                fatal("{s} defines no clusters", .{source.file.?});
            const stdin_tty = std.Io.File.stdin().isTty(init.io) catch false;
            const stderr_tty = std.Io.File.stderr().isTty(init.io) catch false;
            if (stdin_tty and stderr_tty) {
                var initial: usize = 0;
                if (targets.selected) |sel| {
                    for (targets.names, 0..) |t, i| {
                        if (std.mem.eql(u8, t, sel)) {
                            initial = i;
                            break;
                        }
                    }
                }
                const choice = term.pick(init.io, alloc, targets.names, initial) catch
                    fatal("cannot read terminal", .{});
                const idx = choice orelse fatal("no cluster selected", .{});
                setCurrentCluster(init, alloc, common, targets.names[idx], &source, targets.names);
                std.process.exit(0);
            }
            // Non-interactive (piped) stdin/stderr: list instead of picking.
        },
    }

    var stdout_buf: [4096]u8 = undefined;
    var w = std.Io.File.stdout().writer(init.io, &stdout_buf);
    const outw = &w.interface;
    if (common.format == .json) {
        var jb: std.Io.Writer.Allocating = .init(alloc);
        const jw = &jb.writer;
        jw.writeAll("{\"file\":") catch stdoutFailed();
        json.writeString(jw, source.file.?) catch stdoutFailed();
        jw.writeAll(",\"current\":") catch stdoutFailed();
        if (targets.selected) |t| json.writeString(jw, t) catch stdoutFailed() else jw.writeAll("null") catch stdoutFailed();
        jw.writeAll(",\"clusters\":[") catch stdoutFailed();
        for (targets.names, 0..) |t, i| {
            if (i > 0) jw.writeByte(',') catch stdoutFailed();
            json.writeString(jw, t) catch stdoutFailed();
        }
        jw.writeAll("]}\n") catch stdoutFailed();
        if (term.detect(init.io, std.Io.File.stdout(), init.environ_map))
            term.writeJsonColored(outw, jb.written()) catch stdoutFailed()
        else
            outw.writeAll(jb.written()) catch stdoutFailed();
    } else if (std.Io.File.stdout().isTty(init.io) catch false) {
        const out_color = term.detect(init.io, std.Io.File.stdout(), init.environ_map);
        for (targets.names) |t| {
            if (targets.selected) |sel| {
                if (std.mem.eql(u8, sel, t)) {
                    writeStyledOut(outw, out_color, term.green, "*");
                    outw.writeByte(' ') catch stdoutFailed();
                    writeStyledOut(outw, out_color, term.bold, t);
                    outw.writeByte('\n') catch stdoutFailed();
                    continue;
                }
            }
            outw.writeAll("  ") catch stdoutFailed();
            outw.writeAll(t) catch stdoutFailed();
            outw.writeByte('\n') catch stdoutFailed();
        }
        if (!common.quiet) {
            if (targets.names.len == 0)
                note("{s} defines no clusters", .{source.file.?})
            else
                note("clusters from {s}", .{source.file.?});
        }
    } else {
        for (targets.names) |t| {
            outw.writeAll(t) catch stdoutFailed();
            if (targets.selected) |sel| {
                if (std.mem.eql(u8, sel, t)) outw.writeAll(" *") catch stdoutFailed();
            }
            outw.writeByte('\n') catch stdoutFailed();
        }
        if (!common.quiet) {
            if (targets.names.len == 0)
                note("{s} defines no clusters", .{source.file.?})
            else
                note("clusters from {s}", .{source.file.?});
        }
    }
    outw.flush() catch stdoutFailed();
    std.process.exit(0);
}

/// Run by /bin/sh as `sh -c update_script kite-update CURRENT BIN_DIR [TAG]`.
/// An empty TAG means the latest release, skipped when it is CURRENT. The
/// latest tag comes from the releases/latest redirect, which unlike
/// api.github.com has no 60-requests-per-hour limit.
const update_script =
    \\set -eu
    \\repo=addisonhuddy/kite
    \\current=v$1 bin_dir=$2 want=$3
    \\if command -v curl >/dev/null 2>&1; then
    \\    fetch() { curl -fsSL "$1"; }
    \\    headers() { curl -fsSI "$1"; }
    \\elif command -v wget >/dev/null 2>&1; then
    \\    fetch() { wget -qO- "$1"; }
    \\    headers() { wget -S --spider --max-redirect=0 "$1" 2>&1; }
    \\else echo "kite: curl or wget is required" >&2; exit 1
    \\fi
    \\if [ -z "$want" ]; then
    \\    want=$(headers "https://github.com/$repo/releases/latest" | tr -d '\r' |
    \\        sed -n 's|^ *[Ll]ocation: .*/releases/tag/\([^ ]*\).*|\1|p' | head -n 1)
    \\    [ -n "$want" ] || {
    \\        echo "kite: could not look up the latest release; see https://github.com/$repo/releases" >&2
    \\        exit 1
    \\    }
    \\    if [ "$want" = "$current" ]; then
    \\        echo "kite: already up to date ($current)" >&2
    \\        exit 0
    \\    fi
    \\fi
    \\echo "kite: updating $current to $want" >&2
    \\installer=$(fetch "https://raw.githubusercontent.com/$repo/main/install.sh") || {
    \\    echo "kite: could not download install.sh from github.com/$repo" >&2
    \\    exit 1
    \\}
    \\printf '%s\n' "$installer" | sh -s -- --bin-dir "$bin_dir" --version "$want"
;

/// `kite update [VERSION]`: hand off to install.sh with --bin-dir set to
/// this binary's directory. exec'ing /bin/sh keeps HTTPS out of the binary.
fn runUpdate(init: std.process.Init, args: []const []const u8, alloc: std.mem.Allocator) noreturn {
    const update = switch (cli_args.parseUpdate(alloc, args)) {
        .help => {
            showHelpPage(init, alloc, cli_args.update_help);
            std.process.exit(0);
        },
        .err => |message| parseFatal(init, message, cli_args.update_usage),
        .ok => |value| value,
    };
    const bin_dir = std.process.executableDirPathAlloc(init.io, alloc) catch
        fatal("cannot find the directory that holds the kite binary", .{});
    const argv = [_][]const u8{ "/bin/sh", "-c", update_script, "kite-update", cli_args.version, bin_dir, update.version orelse "" };
    const err = std.process.replace(init.io, .{ .argv = &argv });
    fatal("cannot run /bin/sh: {s}", .{@errorName(err)});
}

/// Print a help page, rendered with colours when stdout is a terminal.
fn showHelpPage(init: std.process.Init, alloc: std.mem.Allocator, text: []const u8) void {
    if (term.detect(init.io, std.Io.File.stdout(), init.environ_map)) {
        term.color.enabled = true;
        const page = term.renderHelp(alloc, text) catch fatal("out of memory", .{});
        writeText(init, std.Io.File.stdout(), page);
    } else writeText(init, std.Io.File.stdout(), text);
}

fn updateErr(cli: *client.Client, alloc: std.mem.Allocator, target: ErrorTarget, name: []const u8, err: anyerror) noreturn {
    switch (err) {
        error.TopicNotFound => fatal("{s}", .{missingTopic(alloc, target, name, cli.errDetail(), "")}),
        error.TopicAuthorizationFailed => fatalKind(.unauthorized, .topic_authorization_failed, "{s}", .{cli_args.errCat(alloc, &.{ "not authorized to alter topic '", name, "' (check ACLs for this principal)" })}),
        else => fatalErr(cli, "could not update topic"),
    }
}

fn runGroup(init: std.process.Init, args: []const []const u8, alloc: std.mem.Allocator) noreturn {
    const opts = switch (cli_args.parseGroup(alloc, args)) {
        .help => |page| {
            showHelpPage(init, alloc, page);
            std.process.exit(0);
        },
        .err => |m| parseFatal(init, m, cli_args.group_usage),
        .ok => |v| v,
    };
    var cfg = loadConfig(init, alloc, opts.common, &dummy_source);
    const target = ErrorTarget.init(&dummy_source, opts.common, init.environ_map);
    var c = client.Client.init(alloc, init.io, init.environ_map, &cfg);
    if (opts.common.timeout_ms) |ms| c.setCommandDeadline(ms);
    c.operation = if (opts.action == .list) .list_groups else .describe_group;
    c.bootstrap() catch bootstrapFatal(&c);
    var buf: [4096]u8 = undefined;
    var writer = std.Io.File.stdout().writer(init.io, &buf);
    const outw = &writer.interface;
    const as_json = opts.common.format == .json;
    const tty = opts.common.format == .auto and (std.Io.File.stdout().isTty(init.io) catch false);
    if (opts.action == .list) {
        const groups = c.listGroups(alloc, opts.all) catch fatalErr(&c, "could not list groups");
        var human_rows: std.ArrayList([2][]const u8) = .empty;
        for (groups) |g| {
            if (as_json) {
                outw.writeAll("{\"group\":") catch stdoutFailed();
                json.writeString(outw, g.group) catch stdoutFailed();
                outw.writeAll(",\"state\":") catch stdoutFailed();
                json.writeString(outw, g.state) catch stdoutFailed();
                outw.writeAll(",\"type\":") catch stdoutFailed();
                json.writeString(outw, g.group_type) catch stdoutFailed();
                outw.writeAll("}\n") catch stdoutFailed();
            } else human_rows.append(alloc, .{ terminalText(alloc, g.group), terminalText(alloc, g.state) }) catch oom();
        }
        if (!as_json) writeGroupTable(2, outw, .{ "GROUP", "STATE" }, human_rows.items, tty) catch stdoutFailed();
        outw.flush() catch stdoutFailed();
        if (!opts.common.quiet) note("{d} group(s)", .{groups.len});
        std.process.exit(0);
    }
    const group = opts.group.?;
    const group_text = terminalText(alloc, group);
    const described = c.describeGroup(alloc, group) catch |err| switch (err) {
        error.GroupNotFound => missingGroup(alloc, target, group),
        else => fatalErr(&c, "could not describe group"),
    };
    const fetched = c.fetchGroupOffsets(alloc, .{ .group = group }) catch |err| switch (err) {
        error.GroupNotFound => missingGroup(alloc, target, group),
        else => fatalErr(&c, "could not fetch group offsets"),
    };
    const Row = struct { topic: []const u8, partition: i32, committed: i64 = -1, member: []const u8 = "", client_id: []const u8 = "" };
    var rows: std.ArrayList(Row) = .empty;
    for (fetched.offsets) |p| rows.append(alloc, .{ .topic = p.topic, .partition = p.partition, .committed = p.offset }) catch oom();
    for (described.partitions) |p| {
        var found = false;
        for (rows.items) |*r| {
            if (r.partition == p.partition and std.mem.eql(u8, r.topic, p.topic)) {
                r.member = p.member_id;
                r.client_id = p.client_id;
                found = true;
            }
        }
        if (!found) rows.append(alloc, .{ .topic = p.topic, .partition = p.partition, .member = p.member_id, .client_id = p.client_id }) catch oom();
    }
    std.sort.heap(Row, rows.items, {}, struct {
        fn less(_: void, a: Row, b: Row) bool {
            const order = std.mem.order(u8, a.topic, b.topic);
            return order == .lt or (order == .eq and a.partition < b.partition);
        }
    }.less);
    var human_rows: std.ArrayList([8][]const u8) = .empty;
    var reported: usize = 0;
    var i: usize = 0;
    while (i < rows.items.len) {
        const topic = rows.items[i].topic;
        const topic_text = terminalText(alloc, topic);
        const available = if (c.refreshMetadata(topic)) |_| true else |err| switch (err) {
            error.TopicNotFound => false,
            error.TopicAuthorizationFailed => {
                note("warning: skipping a topic the current principal is not authorized to describe", .{});
                while (i < rows.items.len and std.mem.eql(u8, topic, rows.items[i].topic)) : (i += 1) {}
                continue;
            },
            else => fatalErr(&c, "could not resolve topic"),
        };
        const cursors = alloc.alloc(consumer.Cursor, if (available) c.partitions.items.len else 0) catch oom();
        if (available) for (c.partitions.items, cursors) |p, *cursor| {
            cursor.* = .{ .pidx = p.index, .leader = p.leader, .offset = -1 };
        };
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        if (available) consumer.listOffsets(&c, &arena, topic, cursors, .latest, .read_uncommitted) catch fatalErr(&c, "could not fetch end offsets");
        while (i < rows.items.len and std.mem.eql(u8, topic, rows.items[i].topic)) : (i += 1) {
            const r = rows.items[i];
            reported += 1;
            var end: ?i64 = null;
            for (cursors) |cursor| if (cursor.pidx == r.partition) {
                end = cursor.offset;
            };
            if (end == null) note("warning: {s}/{d} no longer exists; end and lag unavailable", .{ topic_text, r.partition });
            if (end) |latest| {
                if (r.committed > latest) note("warning: {s}/{d} committed offset exceeds end; lag clamped to 0", .{ topic_text, r.partition });
            }
            const lag = groupLag(r.committed, end);
            if (as_json) {
                outw.writeAll("{\"group\":") catch stdoutFailed();
                json.writeString(outw, group) catch stdoutFailed();
                outw.writeAll(",\"topic\":") catch stdoutFailed();
                json.writeString(outw, topic) catch stdoutFailed();
                outw.print(",\"partition\":{d},\"committed\":", .{r.partition}) catch stdoutFailed();
                if (r.committed < 0) outw.writeAll("null") catch stdoutFailed() else outw.print("{d}", .{r.committed}) catch stdoutFailed();
                outw.writeAll(",\"end\":") catch stdoutFailed();
                if (end) |latest| outw.print("{d}", .{latest}) catch stdoutFailed() else outw.writeAll("null") catch stdoutFailed();
                outw.writeAll(",\"lag\":") catch stdoutFailed();
                if (lag) |value| outw.print("{d}", .{value}) catch stdoutFailed() else outw.writeAll("null") catch stdoutFailed();
                outw.writeAll(",\"member_id\":") catch stdoutFailed();
                json.writeString(outw, r.member) catch stdoutFailed();
                outw.writeAll(",\"client_id\":") catch stdoutFailed();
                json.writeString(outw, r.client_id) catch stdoutFailed();
                outw.writeAll("}\n") catch stdoutFailed();
            } else {
                human_rows.append(alloc, .{
                    group_text,
                    topic_text,
                    groupNumber(alloc, r.partition),
                    groupNumber(alloc, if (r.committed < 0) null else r.committed),
                    groupNumber(alloc, end),
                    groupNumber(alloc, lag),
                    if (r.member.len == 0) "-" else terminalText(alloc, r.member),
                    if (r.client_id.len == 0) "-" else terminalText(alloc, r.client_id),
                }) catch oom();
            }
        }
    }
    const state_text = if (tty or !opts.common.quiet) terminalText(alloc, described.state) else "";
    const terminal_columns = if (tty) term.columns(.stdout()) orelse 80 else null;
    const compact = if (!as_json)
        writeGroupDescription(outw, human_rows.items, group_text, state_text, terminal_columns) catch stdoutFailed()
    else
        false;
    outw.flush() catch stdoutFailed();
    if (!opts.common.quiet) {
        if (compact) note("{d} partition(s)", .{reported}) else note("{s}: {s}, {d} partition(s)", .{ group_text, state_text, reported });
    }
    std.process.exit(0);
}

fn groupNumber(alloc: std.mem.Allocator, value: ?i64) []const u8 {
    return if (value) |number| std.fmt.allocPrint(alloc, "{d}", .{number}) catch oom() else "-";
}

fn terminalText(alloc: std.mem.Allocator, value: []const u8) []const u8 {
    return term.escapeText(alloc, value) catch oom();
}

test "group text escapes row separators and terminal controls but preserves UTF-8" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    try std.testing.expectEqualStrings("café", terminalText(alloc, "café"));
    try std.testing.expectEqualStrings("member\\x09cell\\x0aforged\\x0d\\x1b[2J\\x7f\\\\", terminalText(alloc, "member\tcell\nforged\r\x1b[2J\x7f\\"));
    try std.testing.expectEqualStrings("café\\u{0085}\\u{2028}\\u{2029}雪", terminalText(alloc, "café\u{85}\u{2028}\u{2029}雪"));
    try std.testing.expectEqualStrings(
        "\\u{061c}\\u{200e}\\u{200f}\\u{202a}\\u{202b}\\u{202c}\\u{202d}\\u{202e}\\u{2066}\\u{2067}\\u{2068}\\u{2069}",
        terminalText(alloc, "\u{61c}\u{200e}\u{200f}\u{202a}\u{202b}\u{202c}\u{202d}\u{202e}\u{2066}\u{2067}\u{2068}\u{2069}"),
    );
    try std.testing.expectEqualStrings("\\xe2(\\xa1\\xff猫\\xe2\\x80", terminalText(alloc, "\xe2(\xa1\xff猫\xe2\x80"));
}

fn writeGroupTable(comptime columns: usize, writer: *std.Io.Writer, headers: [columns][]const u8, rows: []const [columns][]const u8, tty: bool) !void {
    try writeGroupTableRows(columns, writer, headers, rows, if (tty) groupTableWidths(columns, headers, rows) else null, 0);
}

fn groupCellWidth(cell: []const u8) usize {
    var codepoints = std.unicode.Utf8View.initUnchecked(cell).iterator();
    var width: usize = 0;
    var previous_width: usize = 0;
    var previous_emoji = false;
    var joined = false;
    while (codepoints.nextCodepoint()) |cp| {
        const emoji_base = cp >= 0x1f300 and cp <= 0x1faff;
        const cp_width: usize = if (emoji_base) (if (joined) 0 else 2) else switch (cp) {
            0x0300...0x036f,
            0x1ab0...0x1aff,
            0x200d,
            0x20d0...0x20ff,
            0xfe00...0xfe0e,
            0xfe20...0xfe2f,
            => 0,
            0xfe0f => @intFromBool(previous_width == 1),
            0x1100...0x115f,
            0x2329...0x232a,
            0x2e80...0x303e,
            0x3040...0xa4cf,
            0xac00...0xd7a3,
            0xf900...0xfaff,
            0xfe10...0xfe19,
            0xfe30...0xfe6f,
            0xff01...0xff60,
            0xffe0...0xffe6,
            0x20000...0x3fffd,
            => 2,
            else => 1,
        };
        width += cp_width;
        previous_width = if (cp == 0xfe0f) 0 else cp_width;
        if (cp_width != 0) previous_emoji = emoji_base or cp == 0xfe0f;
        joined = cp == 0x200d and previous_emoji;
    }
    return width;
}

fn groupTableWidths(comptime columns: usize, headers: [columns][]const u8, rows: []const [columns][]const u8) [columns]usize {
    var widths: [columns]usize = undefined;
    for (headers, 0..) |header, i| widths[i] = header.len;
    for (rows) |row| for (row, 0..) |cell, i| {
        widths[i] = @max(widths[i], groupCellWidth(cell));
    };
    return widths;
}

fn writeGroupTableRows(comptime columns: usize, writer: *std.Io.Writer, headers: [columns][]const u8, rows: []const [columns][]const u8, widths: ?[columns]usize, first_column: usize) !void {
    const header_rows: []const [columns][]const u8 = if (widths != null) &.{headers} else &.{};
    for ([_][]const [columns][]const u8{ header_rows, rows }) |section| for (section) |row| {
        for (row[first_column..], first_column..) |cell, i| {
            try writer.writeAll(cell);
            if (i + 1 < columns) {
                if (widths) |w| try writer.splatByteAll(' ', w[i] - groupCellWidth(cell) + 2) else try writer.writeByte('\t');
            }
        }
        try writer.writeByte('\n');
    };
}

const group_description_headers: [8][]const u8 = .{ "GROUP", "TOPIC", "PARTITION", "COMMITTED", "END", "LAG", "MEMBER_ID", "CLIENT_ID" };

fn writeGroupDescription(writer: *std.Io.Writer, rows: []const [8][]const u8, group: []const u8, state: []const u8, terminal_columns: ?u16) !bool {
    const headers = group_description_headers;
    const widths = if (terminal_columns != null) groupTableWidths(headers.len, headers, rows) else null;
    if (widths) |w| {
        const lag_column = 5;
        var compact_lag_end = w[lag_column];
        for (w[1..lag_column]) |width| compact_lag_end += width + 2;
        const full_lag_end = w[0] + 2 + compact_lag_end;
        if (full_lag_end > terminal_columns.?) {
            try writer.print("Group: {s} ({s})\n", .{ group, state });
            if (compact_lag_end <= terminal_columns.?) {
                try writeGroupTableRows(headers.len, writer, headers, rows, widths, 1);
            } else {
                for (rows, 0..) |row, i| {
                    if (i != 0) try writer.writeByte('\n');
                    for (headers[1..], row[1..]) |header, cell| {
                        try writer.print("{s}: {s}\n", .{ header, cell });
                    }
                }
            }
            return true;
        }
    }
    try writeGroupTableRows(headers.len, writer, headers, rows, widths, 0);
    return false;
}

test "group tables align terminal headers and rows and preserve piped TSV" {
    const headers: [8][]const u8 = .{ "GROUP", "TOPIC", "PARTITION", "COMMITTED", "END", "LAG", "MEMBER_ID", "CLIENT_ID" };
    const rows: []const [8][]const u8 = &.{
        .{ "orders", "events", "0", "10", "1234567890", "1234567880", "-", "-" },
        .{ "orders", "longer-topic-name", "123", "-", "-", "-", "member-longer-than-header", "client-longer-than-header" },
    };
    var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer output.deinit();
    try writeGroupTable(8, &output.writer, headers, rows, true);
    var offset: usize = 0;
    for (headers, 0..) |header, column| {
        var width = header.len;
        for (rows) |row| width = @max(width, row[column].len);
        var lines = std.mem.tokenizeScalar(u8, output.written(), '\n');
        const title = lines.next().?;
        try std.testing.expectEqualStrings(header, title[offset..][0..header.len]);
        for (rows) |row| {
            const line = lines.next().?;
            try std.testing.expectEqualStrings(row[column], line[offset..][0..row[column].len]);
        }
        offset += width + 2;
    }
    output.clearRetainingCapacity();
    try writeGroupTable(2, &output.writer, .{ "GROUP", "STATE" }, &.{ .{ "a", "Stable" }, .{ "long-group-name", "Empty" } }, true);
    try std.testing.expectEqualStrings("GROUP            STATE\na                Stable\nlong-group-name  Empty\n", output.written());
    output.clearRetainingCapacity();
    try writeGroupTable(2, &output.writer, .{ "GROUP", "STATE" }, &.{ .{ "a", "Stable" }, .{ "long-group-name", "Empty" } }, false);
    try std.testing.expectEqualStrings("a\tStable\nlong-group-name\tEmpty\n", output.written());
    output.clearRetainingCapacity();
    try writeGroupTable(2, &output.writer, .{ "GROUP", "STATE" }, &.{}, true);
    try std.testing.expectEqualStrings("GROUP  STATE\n", output.written());
    output.clearRetainingCapacity();
    try writeGroupTable(2, &output.writer, .{ "GROUP", "STATE" }, &.{}, false);
    try std.testing.expectEqualStrings("", output.written());
    var full = std.Io.Writer.fixed(&.{});
    try std.testing.expectError(error.WriteFailed, writeGroupTable(2, &full, .{ "GROUP", "STATE" }, &.{}, true));
}

test "group description moves the group above the table only when lag would not fit" {
    const group = "orders-inventory-reconciliation-service-production-west";
    const rows: []const [8][]const u8 = &.{
        .{ group, "events", "0", "10", "13", "3", "-", "-" },
        .{ group, "events", "1", "2", "1234567890", "1234567888", "member", "client" },
    };
    var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer output.deinit();
    try std.testing.expect(try writeGroupDescription(&output.writer, rows, group, "Stable", 80));
    try std.testing.expectEqualStrings(
        "Group: " ++ group ++ " (Stable)\n" ++
            "TOPIC   PARTITION  COMMITTED  END         LAG         MEMBER_ID  CLIENT_ID\n" ++
            "events  0          10         13          3           -          -\n" ++
            "events  1          2          1234567890  1234567888  member     client\n",
        output.written(),
    );
    output.clearRetainingCapacity();
    try std.testing.expect(!try writeGroupDescription(&output.writer, rows, group, "Stable", 160));
    var wide: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer wide.deinit();
    try writeGroupTable(8, &wide.writer, group_description_headers, rows, true);
    try std.testing.expectEqualStrings(wide.written(), output.written());
    output.clearRetainingCapacity();
    try std.testing.expect(!try writeGroupDescription(&output.writer, rows, group, "Stable", null));
    try std.testing.expectEqualStrings(
        group ++ "\tevents\t0\t10\t13\t3\t-\t-\n" ++
            group ++ "\tevents\t1\t2\t1234567890\t1234567888\tmember\tclient\n",
        output.written(),
    );
}

test "group descriptions measure multibyte names in terminal cells" {
    const group = repeatBytes("é", 18) ++ "猫";
    const rows: []const [8][]const u8 = &.{.{ group, "events", "0", "10", "13", "3", "-", "-" }};
    var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer output.deinit();
    try std.testing.expect(!try writeGroupDescription(&output.writer, rows, group, "Empty", 60));
    try std.testing.expectEqualStrings(
        "GROUP                 TOPIC   PARTITION  COMMITTED  END  LAG  MEMBER_ID  CLIENT_ID\n" ++
            group ++ "  events  0          10         13   3    -          -\n",
        output.written(),
    );
    output.clearRetainingCapacity();
    try std.testing.expect(try writeGroupDescription(&output.writer, rows, group, "Empty", 59));
}

fn repeatBytes(comptime bytes: []const u8, comptime count: usize) [bytes.len * count]u8 {
    var result: [bytes.len * count]u8 = undefined;
    for (0..count) |i| @memcpy(result[i * bytes.len ..][0..bytes.len], bytes);
    return result;
}

test "emoji and combining marks keep lag values aligned with the header" {
    const emoji = &comptime repeatBytes("😀", 20);
    const combining = &comptime repeatBytes("e\u{0301}", 20);
    const heart = &comptime repeatBytes("❤\u{fe0f}", 20);
    const text_heart = &comptime repeatBytes("❤\u{fe0e}", 20);
    const family = &comptime repeatBytes("👨\u{200d}👩\u{200d}👧", 10);
    const joined_text = &comptime repeatBytes("a\u{200d}b", 20);
    const joined_heart = &comptime repeatBytes("❤\u{fe0f}\u{200d}🔥", 10);
    const joined_emoji_and_text = &comptime repeatBytes("😀\u{200d}b", 14);
    const cases = [_]struct { group: []const u8, group_width: usize, columns: u16, compact: bool, lag_index: usize }{
        .{ .group = emoji, .group_width = 40, .columns = 80, .compact = true, .lag_index = 46 },
        .{ .group = emoji, .group_width = 40, .columns = 160, .compact = false, .lag_index = 88 },
        .{ .group = combining, .group_width = 20, .columns = 80, .compact = false, .lag_index = 68 },
        .{ .group = combining, .group_width = 20, .columns = 160, .compact = false, .lag_index = 68 },
        .{ .group = heart, .group_width = 40, .columns = 80, .compact = true, .lag_index = 46 },
        .{ .group = heart, .group_width = 40, .columns = 160, .compact = false, .lag_index = 88 },
        .{ .group = text_heart, .group_width = 20, .columns = 80, .compact = false, .lag_index = 68 },
        .{ .group = family, .group_width = 20, .columns = 80, .compact = false, .lag_index = 68 },
        .{ .group = family, .group_width = 20, .columns = 160, .compact = false, .lag_index = 68 },
        .{ .group = joined_text, .group_width = 40, .columns = 80, .compact = true, .lag_index = 46 },
        .{ .group = joined_text, .group_width = 40, .columns = 160, .compact = false, .lag_index = 88 },
        .{ .group = joined_heart, .group_width = 20, .columns = 80, .compact = false, .lag_index = 68 },
        .{ .group = joined_emoji_and_text, .group_width = 42, .columns = 80, .compact = true, .lag_index = 46 },
    };
    var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer output.deinit();
    for (cases) |case| {
        const rows: []const [8][]const u8 = &.{.{ case.group, "kite-group-resume", "0", "1", "13", "12", "-", "-" }};
        try std.testing.expectEqual(case.compact, try writeGroupDescription(&output.writer, rows, case.group, "Empty", case.columns));
        var lines = std.mem.tokenizeScalar(u8, output.written(), '\n');
        if (case.compact) _ = lines.next().?;
        const header = lines.next().?;
        const row = lines.next().?;
        const value_index = std.mem.indexOf(u8, row, "12").?;
        const value_cell = if (case.compact) value_index else value_index - case.group.len + case.group_width;
        try std.testing.expectEqual(case.lag_index, std.mem.indexOf(u8, header, "LAG").?);
        try std.testing.expectEqual(case.lag_index, value_cell);
        output.clearRetainingCapacity();
    }
}

fn groupLag(committed: i64, end: ?i64) ?i64 {
    if (committed < 0) return null;
    return @max(0, (end orelse return null) - committed);
}

test "group lag handles missing and truncated offsets" {
    try std.testing.expectEqual(@as(?i64, 3), groupLag(2, 5));
    try std.testing.expectEqual(@as(?i64, 0), groupLag(8, 5));
    try std.testing.expect(groupLag(-1, 5) == null);
    try std.testing.expect(groupLag(2, null) == null);
}

/// `kite topic [list|create|delete|update]`: topic administration over the
/// admin APIs (Metadata/CreateTopics/DeleteTopics/CreatePartitions/
/// IncrementalAlterConfigs), sent to the controller when it is known.
fn runTopic(init: std.process.Init, args: []const []const u8, alloc: std.mem.Allocator) noreturn {
    const parsed = cli_args.parseTopic(alloc, args);
    const topic = switch (parsed) {
        .help => |page| {
            showHelpPage(init, alloc, page);
            std.process.exit(0);
        },
        .err => |message| parseFatal(init, message, cli_args.topic_usage),
        .ok => |value| value,
    };
    const quiet = topic.common.quiet;

    const confirm_tty = if (topic.action == .delete and !topic.yes)
        openConfirmTerminal(init.io) orelse fatal("refusing to delete without --yes when stderr is not a terminal", .{})
    else
        null;

    var source: config.Source = .{};
    var cfg = loadConfig(init, alloc, topic.common, &source);
    if (confirm_tty) |tty| {
        defer tty.close(init.io);
        var quoted: std.ArrayListUnmanaged(u8) = .empty;
        for (topic.topics, 0..) |t, i| {
            if (i > 0) quoted.appendSlice(alloc, ", ") catch oom();
            quoted.append(alloc, '\'') catch oom();
            quoted.appendSlice(alloc, terminalText(alloc, t)) catch oom();
            quoted.append(alloc, '\'') catch oom();
        }
        const bootstrap = std.mem.join(alloc, ", ", cfg.bootstrap_servers) catch oom();
        const bootstrap_origin = switch (source.origins.get(.bootstrap_servers)) {
            .flag => "; -b override",
            .env => if (source.target != null) "; brokers from BOOTSTRAP_SERVERS" else "",
            .file => if (source.target != null) "; brokers from shared file" else "",
            .target, .default => "",
        };
        const ok = confirm(
            init.io,
            tty,
            "Delete {s} on {s}{s} ({s}{s}) and all {s} records? [y/N] ",
            .{
                quoted.items,
                if (source.target != null) "@" else "",
                if (source.target) |target| terminalText(alloc, target) else "brokers",
                terminalText(alloc, bootstrap),
                bootstrap_origin,
                if (topic.topics.len == 1) "its" else "their",
            },
        );
        if (!ok) fatal("topics were not deleted", .{});
    }

    const target = ErrorTarget.init(&source, topic.common, init.environ_map);
    var cli = client.Client.init(alloc, init.io, init.environ_map, &cfg);
    if (topic.common.timeout_ms) |ms| cli.setCommandDeadline(ms);
    cli.operation = switch (topic.action) {
        .list => .metadata,
        .create => .create,
        .delete => .delete,
        .update => .{ .update = .{
            .partitions = topic.partitions != null,
            .configs = topic.set.len + topic.unset.len > 0,
        } },
    };
    cli.bootstrap() catch bootstrapFatal(&cli);

    switch (topic.action) {
        .list => {
            const topics = cli.listTopics() catch fatalErr(&cli, "could not list topics");
            var buf: [4096]u8 = undefined;
            var w = std.Io.File.stdout().writer(init.io, &buf);
            const outw = &w.interface;
            var shown: usize = 0;
            var hidden: usize = 0;
            const stdout_tty = std.Io.File.stdout().isTty(init.io) catch false;
            if (topic.common.format != .json and stdout_tty) {
                const out_color = term.detect(init.io, std.Io.File.stdout(), init.environ_map);
                var width: usize = "TOPIC".len;
                for (topics) |t| {
                    if (t.internal and !topic.all) continue;
                    if (t.name.len > width) width = t.name.len;
                }
                writeStyledOut(outw, out_color, term.bold, "TOPIC");
                outw.splatByteAll(' ', width - "TOPIC".len) catch stdoutFailed();
                outw.writeAll("  ") catch stdoutFailed();
                writeStyledOut(outw, out_color, term.bold, "PARTITIONS");
                outw.writeAll("  ") catch stdoutFailed();
                writeStyledOut(outw, out_color, term.bold, "REPLICATION");
                outw.writeByte('\n') catch stdoutFailed();
                for (topics) |t| {
                    if (t.internal and !topic.all) {
                        hidden += 1;
                        continue;
                    }
                    shown += 1;
                    if (t.internal and out_color) outw.writeAll(term.dim) catch stdoutFailed();
                    writeStyledOut(outw, out_color and !t.internal, term.cyan, t.name);
                    outw.splatByteAll(' ', width - t.name.len) catch stdoutFailed();
                    outw.print("  {d:>10}  {d:>11}", .{ t.partitions, t.replication_factor }) catch stdoutFailed();
                    if (t.internal) {
                        outw.writeAll("  internal") catch stdoutFailed();
                        if (out_color) outw.writeAll(term.reset) catch stdoutFailed();
                    }
                    outw.writeByte('\n') catch stdoutFailed();
                }
                outw.flush() catch stdoutFailed();
                if (!quiet) {
                    if (shown == 0) {
                        note("{s}", .{"no topics"});
                    } else if (hidden == 0) {
                        note("{d} topic{s}", .{ shown, if (shown == 1) "" else "s" });
                    } else {
                        note("{d} topic{s}, {d} internal hidden (-a to show)", .{
                            shown, if (shown == 1) "" else "s", hidden,
                        });
                    }
                }
                std.process.exit(0);
            }
            for (topics) |t| {
                if (t.internal and !topic.all) continue;
                shown += 1;
                if (topic.common.format == .json) {
                    var jb: [512]u8 = undefined;
                    var jw: std.Io.Writer = .fixed(&jb);
                    jw.writeAll("{\"name\":") catch stdoutFailed();
                    json.writeString(&jw, t.name) catch stdoutFailed();
                    jw.print(",\"partitions\":{d},\"replication_factor\":{d},\"internal\":{s}}}\n", .{
                        t.partitions, t.replication_factor, if (t.internal) "true" else "false",
                    }) catch stdoutFailed();
                    if (term.detect(init.io, std.Io.File.stdout(), init.environ_map))
                        term.writeJsonColored(outw, jw.buffered()) catch stdoutFailed()
                    else
                        outw.writeAll(jw.buffered()) catch stdoutFailed();
                } else {
                    outw.writeAll(t.name) catch stdoutFailed();
                    outw.writeByte('\n') catch stdoutFailed();
                }
            }
            outw.flush() catch stdoutFailed();
            if (shown == 0 and !quiet) note("{s}", .{"no topics"});
            std.process.exit(0);
        },
        .create => {
            const name = topic.topics[0];
            const res = cli.createTopic(name, .{
                .partitions = topic.partitions orelse -1,
                .replication_factor = topic.replication_factor orelse -1,
                .configs = topic.set,
            }) catch |err| switch (err) {
                error.TopicAlreadyExists => {
                    if (topic.if_not_exists) {
                        if (!quiet) note("{s}", .{cli_args.errCat(alloc, &.{ "topic '", name, "' already exists" })});
                        std.process.exit(0);
                    }
                    fatal("{s}", .{cli_args.errCat(alloc, &.{ "topic '", name, "' already exists" })});
                },
                error.TopicAuthorizationFailed => fatal("{s}", .{cli_args.errCat(alloc, &.{ "not authorized to create topic '", name, "' (check ACLs for this principal)" })}),
                else => fatalErr(&cli, "could not create topic"),
            };
            if (!quiet)
                done("created topic '{s}' with {d} partition(s), replication factor {d}", .{ name, res.partitions, res.replication_factor });
            waitForTopic(&cli, name, "write", quiet);
            std.process.exit(0);
        },
        .delete => {
            var failed = false;
            for (topic.topics) |name| {
                cli.deleteTopic(name) catch |err| {
                    switch (err) {
                        error.TopicNotFound => if (topic.if_exists) {
                            if (!quiet) note("{s}", .{cli_args.errCat(alloc, &.{ "topic '", name, "' does not exist" })});
                            continue;
                        } else {
                            failed = true;
                            errLine("{s}", .{missingTopic(alloc, target, name, cli.errDetail(), "")});
                        },
                        error.TopicAuthorizationFailed => {
                            failed = true;
                            errLine("{s}", .{cli_args.errCat(alloc, &.{ "not authorized to delete topic '", name, "' (check ACLs for this principal)" })});
                        },
                        else => {
                            failed = true;
                            errLine("{s}", .{cli_args.errCat(alloc, &.{ "could not delete topic '", name, "'", if (cli.errDetail().len > 0) ": " else "", cli.errDetail() })});
                        },
                    }
                    continue;
                };
                if (!quiet) done("{s}", .{cli_args.errCat(alloc, &.{ "deleted topic '", name, "'" })});
            }
            std.process.exit(if (failed) 1 else 0);
        },
        .update => {
            const name = topic.topics[0];
            const nconfigs = topic.set.len + topic.unset.len;
            var grew = false;
            if (topic.partitions) |n| {
                if (nconfigs > 0) {
                    cli.alterTopicConfigs(name, topic.set, topic.unset, true) catch |err| updateErr(&cli, alloc, target, name, err);
                }
                grew = true;
                cli.createPartitions(name, n) catch |err| {
                    if (nconfigs == 0 or err != error.PartitionsUnchanged) updateErr(&cli, alloc, target, name, err);
                    grew = false;
                };
                if (!quiet) done("topic '{s}' now has {d} partition(s)", .{ name, n });
            }
            if (nconfigs > 0) {
                cli.alterTopicConfigs(name, topic.set, topic.unset, false) catch |err| {
                    if (grew) errLine("partitions increased on '{s}', retry the config changes without --partitions", .{name});
                    updateErr(&cli, alloc, target, name, err);
                };
                if (!quiet) done("updated {d} config(s) on topic '{s}'", .{ nconfigs, name });
            }
            std.process.exit(0);
        },
    }
}

/// `kite cluster init`: interactive wizard that asks questions on stderr,
/// reads answers line-by-line from stdin (TTY or piped), and splices the
/// resulting cluster into kite.yaml. Does not need an existing config file.
fn runClusterInit(init: std.process.Init, alloc: std.mem.Allocator, cluster: cli_args.ClusterArgs) noreturn {
    const common = cluster.common;
    const io = init.io;
    const env = init.environ_map;
    term.color.enabled = term.detect(io, std.Io.File.stderr(), env);
    const requested_name = config.requestedTarget(env, common.target);
    if (requested_name) |name| {
        if (!config.validTargetName(name))
            fatal("'{f}' is not a valid cluster name (letters, digits, '-' and '_' only)", .{term.escaped(name)});
    }

    const path = (config.findConfigFile(io, alloc, env, .{ .config_path = common.config_path }) catch
        oom()) orelse
        config.defaultYamlPath(alloc, env) catch
        fatal("cannot pick a config file location (HOME is unset)", .{});
    if (!config.isYamlPath(path))
        fatal("kite cluster init writes kite.yaml; {s} is a properties file (use --config kite.yaml)", .{path});

    const existing: []const u8 = std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(1 << 20)) catch |err| switch (err) {
        error.FileNotFound => "clusters:\n",
        error.OutOfMemory => oom(),
        else => fatal("cannot read {s}", .{path}),
    };
    // Fail early on syntax errors before asking anything.
    var diag: yaml.Diag = .{};
    const top = yaml.parse(alloc, existing, &diag) catch
        fatal("{f}:{d}: {s}", .{ term.escaped(path), diag.line, diag.msg });
    var known: std.ArrayListUnmanaged([]const u8) = .empty;
    if (top.get("clusters")) |node| switch (node) {
        .scalar => {},
        .map => |m| {
            var it = m.iterator();
            while (it.next()) |e|
                known.append(alloc, e.key_ptr.*) catch oom();
        },
    };

    var stdin_buf: [4096]u8 = undefined;
    var stdin_reader = std.Io.File.stdin().reader(io, &stdin_buf);
    const r = &stdin_reader.interface;

    const cloud = if (cluster.confluent) discoverConfluent(io, alloc, r) else null;
    const base_name = if (cluster.confluent)
        confluent.defaultName(alloc, if (cloud) |c| c.cluster.name else "") catch oom()
    else
        "local";
    const name = name_blk: {
        var n: usize = 2;
        var default = requested_name orelse base_name;
        if (requested_name == null) {
            while (hasName(known.items, default)) {
                default = std.fmt.allocPrint(alloc, "{s}-{d}", .{ base_name, n }) catch oom();
                n += 1;
            }
        }
        while (true) {
            const answer = ask(r, alloc, "Cluster name ({s}): ", .{default}) orelse fatal("aborted", .{});
            const chosen = if (answer.len == 0) default else answer;
            if (!config.validTargetName(chosen)) {
                out("kite: '{s}' is not a valid cluster name (letters, digits, '-' and '_' only)\n", .{chosen});
                continue;
            }
            if (hasName(known.items, chosen)) {
                const ow = ask(r, alloc, "Cluster '{s}' exists; overwrite? [y/N] ", .{chosen}) orelse fatal("aborted", .{});
                if (!answeredYes(ow)) continue;
            }
            break :name_blk chosen;
        }
    };

    const bootstrap = bootstrap_blk: {
        if (cloud) |c| if (c.cluster.endpoint.len > 0)
            break :bootstrap_blk confluent.normalizeEndpoint(c.cluster.endpoint);
        if (cluster.confluent) {
            const answer = ask(r, alloc, "Confluent Cloud bootstrap server (HOST:PORT): ", .{}) orelse fatal("aborted", .{});
            if (answer.len == 0) fatal("a Confluent Cloud bootstrap server is required", .{});
            break :bootstrap_blk confluent.normalizeEndpoint(answer);
        }
        while (true) {
            const answer = ask(r, alloc, "Bootstrap servers (localhost:9092): ", .{}) orelse fatal("aborted", .{});
            if (answer.len == 0) break :bootstrap_blk @as([]const u8, "localhost:9092");
            break :bootstrap_blk answer;
        }
    };

    const minted = if (cloud) |c| maybeCreateConfluentKey(io, alloc, r, c) else null;
    const username = if (minted) |key| key.api_key else if (cluster.confluent)
        ask(r, alloc, "Kafka API key: ", .{}) orelse fatal("aborted", .{})
    else
        ask(r, alloc, "SASL username (empty for a PLAINTEXT cluster): ", .{}) orelse fatal("aborted", .{});
    if (cluster.confluent and username.len == 0) fatal("a Kafka API key is required", .{});
    var password: ?[]const u8 = null;
    if (minted) |key| {
        password = key.api_secret;
    } else if (username.len > 0) {
        const secret = if (cluster.confluent)
            askSecret(r, alloc, "Kafka API secret (empty to use $SASL_PASSWORD): ", .{}) orelse fatal("aborted", .{})
        else
            askSecret(r, alloc, "SASL password (empty to leave it out and use $SASL_PASSWORD): ", .{}) orelse fatal("aborted", .{});
        password = if (secret.len == 0) null else secret;
    }
    if (cluster.confluent and (!singleLine(bootstrap) or !singleLine(username) or
        (password != null and !singleLine(password.?))))
    {
        revokeConfluentKey(minted);
        fatal("Confluent bootstrap server and credentials must be nonempty single-line values", .{});
    }

    var block = std.Io.Writer.Allocating.init(alloc);
    const bw = &block.writer;
    bw.print("  {s}:\n", .{name}) catch oom();
    bw.print("    bootstrap.servers: {s}\n", .{yamlScalar(alloc, bootstrap)}) catch oom();
    if (username.len > 0) {
        bw.print("    security.protocol: SASL_SSL\n", .{}) catch oom();
        bw.print("    sasl.mechanism: PLAIN\n", .{}) catch oom();
        bw.print("    sasl.username: {s}\n", .{yamlScalar(alloc, username)}) catch oom();
        if (password) |p| bw.print("    sasl.password: {s}\n", .{yamlScalar(alloc, p)}) catch oom();
    }

    const new_text = spliceCluster(alloc, existing, name, block.written()) catch oom();
    if (cluster.confluent) {
        const env_password = env.get("SASL_PASSWORD") orelse "";
        if (password == null and env_password.len == 0)
            fatal("set SASL_PASSWORD or enter the Kafka API secret to verify the profile before saving", .{});
        const cfg = config.resolveYamlCluster(alloc, env, new_text, name) catch |err| {
            revokeConfluentKey(minted);
            fatal("cannot resolve the new Confluent cluster profile ({s})", .{@errorName(err)});
        };
        var verifier = client.Client.init(alloc, io, env, &cfg);
        defer verifier.deinit();
        var hinted = false;
        while (true) {
            verifier.verifyBootstrap() catch |err| {
                if (minted != null and err == error.SaslAuthFailed) {
                    if (!hinted) {
                        note("new Kafka API keys can take a few minutes to activate; if you abandon setup:", .{});
                        revokeConfluentKey(minted);
                        hinted = true;
                    }
                    if (ask(r, alloc, "Retry verification? [y/N] ", .{})) |answer| {
                        if (answeredYes(answer)) continue;
                    }
                }
                if (!hinted) revokeConfluentKey(minted);
                fatal("{s} ({s})", .{ confluentVerificationMessage(err), @errorName(err) });
            };
            break;
        }
        if (!common.quiet) done("verified Confluent Cloud connection", .{});
    }
    if (username.len > 0 and password == null and !common.quiet)
        note("sasl.password left unset; set SASL_PASSWORD when using '{s}'", .{name});

    writeClusterProfile(alloc, .cwd(), io, path, new_text) catch |err| {
        revokeConfluentKey(minted);
        fatal("cannot write {s} ({s})", .{ path, @errorName(err) });
    };

    // Defensive: the file we just wrote must parse and list cleanly.
    var src2: config.Source = .{};
    _ = config.listTargets(io, alloc, env, .{ .config_path = path, .target = name }, &src2) catch |err| switch (err) {
        error.ConfigSyntax => fatal("{f}:{d}: {s}", .{ term.escaped(path), src2.diag.line, src2.diag.msg }),
        error.OutOfMemory => oom(),
        else => fatal("wrote {s} but it did not re-parse cleanly ({s})", .{ path, @errorName(err) }),
    };

    if (!common.quiet) done("wrote cluster '{s}' to {s}", .{ name, path });
    config.writeCurrentCluster(io, alloc, env, name) catch |err|
        fatal("cannot store current cluster ({s})", .{@errorName(err)});
    if (!common.quiet) {
        done("cluster set to '{s}'", .{name});
        note("try: kite consume -B @{s} TOPIC", .{name});
    }
    std.process.exit(0);
}

fn singleLine(value: []const u8) bool {
    if (value.len == 0) return false;
    for (value) |byte| if (std.ascii.isControl(byte)) return false;
    return true;
}

fn confluentVerificationMessage(err: anyerror) []const u8 {
    return switch (err) {
        error.InvalidBootstrapServer => "invalid Confluent bootstrap server; use the Kafka HOST:PORT from Confluent Cloud",
        error.TlsCaLoadFailed, error.TlsHandshakeAuthFailed => "Confluent broker certificate verification failed; check the endpoint hostname and trusted CA certificates",
        error.TlsFailed, error.TlsClientAuthFailed, error.TlsClientIdentityLoadFailed => "Confluent broker TLS handshake failed; check that the endpoint and port accept TLS",
        error.SaslAuthFailed, error.SaslHandshakeFailed => "Confluent broker SASL authentication failed; check that the Kafka API key and secret are valid for this cluster",
        error.HostNotFound, error.ConnectFailed, error.ConnectionRefused, error.ConnectTimedOut, error.GroupDeadlineExceeded, error.IoFailed, error.IoTimedOut, error.EndOfStream => "could not reach or communicate with the Confluent broker; check the bootstrap server, network and firewall",
        else => "could not verify the Confluent broker's Kafka handshake; check that the endpoint is a supported Kafka broker",
    };
}

fn writeClusterProfile(alloc: std.mem.Allocator, dir: std.Io.Dir, io: std.Io, path: []const u8, contents: []const u8) !void {
    var resolved: ?[]u8 = null;
    defer if (resolved) |owned| alloc.free(owned);
    var target_buffer: [std.fs.max_path_bytes]u8 = undefined;
    for (0..40) |_| {
        const candidate = resolved orelse path;
        const len = dir.readLink(io, candidate, &target_buffer) catch |err| switch (err) {
            error.NotLink, error.FileNotFound => break,
            else => return err,
        };
        if (len == target_buffer.len) return error.NameTooLong;
        const target = target_buffer[0..len];
        const next = if (!std.fs.path.isAbsolute(target) and std.fs.path.dirname(candidate) != null)
            try std.fs.path.join(alloc, &.{ std.fs.path.dirname(candidate).?, target })
        else
            try alloc.dupe(u8, target);
        if (resolved) |owned| alloc.free(owned);
        resolved = next;
    } else return error.SymLinkLoop;

    var atomic = try dir.createFileAtomic(io, resolved orelse path, .{
        .permissions = .fromMode(0o600),
        .replace = true,
        .make_path = true,
    });
    defer atomic.deinit(io);
    try atomic.file.setPermissions(io, .fromMode(0o600));
    try atomic.file.writeStreamingAll(io, contents);
    try atomic.replace(io);
}

test "cluster profile is atomically replaced with owner-only permissions" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    try tmp.dir.writeFile(io, .{ .sub_path = "kite.yaml", .data = "old profile" });
    const old = try tmp.dir.openFile(io, "kite.yaml", .{});
    defer old.close(io);
    try writeClusterProfile(std.testing.allocator, tmp.dir, io, "kite.yaml", "new profile");
    var previous: [11]u8 = undefined;
    try std.testing.expectEqual(previous.len, try old.readPositionalAll(io, &previous, 0));
    try std.testing.expectEqualStrings("old profile", &previous);
    const updated = try tmp.dir.readFileAlloc(io, "kite.yaml", std.testing.allocator, .limited(100));
    defer std.testing.allocator.free(updated);
    try std.testing.expectEqualStrings("new profile", updated);
    try std.testing.expectEqual(@as(u32, 0o600), (try tmp.dir.statFile(io, "kite.yaml", .{})).permissions.toMode() & 0o777);
    try std.testing.expectError(error.NotDir, writeClusterProfile(std.testing.allocator, tmp.dir, io, "kite.yaml/other.yaml", ""));
}

test "cluster profile save follows relative symlinks and preserves them" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    try tmp.dir.createDirPath(io, "config");
    try tmp.dir.writeFile(io, .{ .sub_path = "profile.yaml", .data = "old profile" });
    try tmp.dir.symLink(io, "../profile.yaml", "config/shared.yaml", .{});
    try tmp.dir.symLink(io, "shared.yaml", "config/kite.yaml", .{});
    try writeClusterProfile(alloc, tmp.dir, io, "config/kite.yaml", "new profile");

    var target: [64]u8 = undefined;
    const first = try tmp.dir.readLink(io, "config/kite.yaml", &target);
    try std.testing.expectEqualStrings("shared.yaml", target[0..first]);
    const second = try tmp.dir.readLink(io, "config/shared.yaml", &target);
    try std.testing.expectEqualStrings("../profile.yaml", target[0..second]);
    const updated = try tmp.dir.readFileAlloc(io, "profile.yaml", alloc, .limited(100));
    defer alloc.free(updated);
    try std.testing.expectEqualStrings("new profile", updated);
    try std.testing.expectEqual(@as(u32, 0o600), (try tmp.dir.statFile(io, "profile.yaml", .{})).permissions.toMode() & 0o777);

    try tmp.dir.symLink(io, "loop.yaml", "loop.yaml", .{});
    try std.testing.expectError(error.SymLinkLoop, writeClusterProfile(alloc, tmp.dir, io, "loop.yaml", "unused"));
}

test "Confluent verification distinguishes network, certificate and authentication failures" {
    try std.testing.expect(std.mem.startsWith(u8, confluentVerificationMessage(error.ConnectTimedOut), "could not reach"));
    try std.testing.expect(std.mem.startsWith(u8, confluentVerificationMessage(error.TlsHandshakeAuthFailed), "Confluent broker certificate"));
    try std.testing.expect(std.mem.startsWith(u8, confluentVerificationMessage(error.SaslAuthFailed), "Confluent broker SASL"));
}

const ConfluentCluster = struct {
    environment: confluent.Resource,
    cluster: confluent.Resource,
};

fn discoverConfluent(io: std.Io, alloc: std.mem.Allocator, r: *std.Io.Reader) ?ConfluentCluster {
    const env_cmd = &.{ "confluent", "environment", "list", "-o", "json" };
    var envs = confluent.run(alloc, io, env_cmd) catch |err| {
        if (err == error.FileNotFound)
            note("Confluent CLI not found; enter the bootstrap server manually", .{})
        else
            note("could not run the Confluent CLI; enter the bootstrap server manually", .{});
        return null;
    };
    if (!confluent.succeeded(envs.term) and confluent.loginRequired(envs.stderr)) {
        if (!(std.Io.File.stdin().isTty(io) catch false)) {
            note("Confluent CLI login required; run 'confluent login' in a terminal to enable discovery", .{});
            return null;
        }
        const answer = ask(r, alloc, "Confluent CLI login required. Run 'confluent login'? [y/N] ", .{}) orelse return null;
        if (!answeredYes(answer)) return null;
        const logged_in = login: {
            var child = std.process.spawn(io, .{
                .argv = &.{ "confluent", "login" },
                .stdout = .{ .file = .stderr() },
            }) catch break :login false;
            defer child.kill(io);
            break :login confluent.succeeded(child.wait(io) catch break :login false);
        };
        if (!logged_in) {
            note("Confluent CLI login failed; enter the bootstrap server manually", .{});
            return null;
        }
        envs = confluent.run(alloc, io, env_cmd) catch {
            note("could not list Confluent environments; enter the bootstrap server manually", .{});
            return null;
        };
    }
    const environment = pickConfluent(io, alloc, r, "environment", envs) orelse return null;
    const clusters = confluent.run(alloc, io, &.{ "confluent", "kafka", "cluster", "list", "--environment", environment.id, "-o", "json" }) catch {
        note("could not list Confluent Kafka clusters; enter the bootstrap server manually", .{});
        return null;
    };
    const selected = pickConfluent(io, alloc, r, "Kafka cluster", clusters) orelse return null;
    return .{ .environment = environment, .cluster = selected };
}

fn pickConfluent(io: std.Io, alloc: std.mem.Allocator, r: *std.Io.Reader, kind: []const u8, result: std.process.RunResult) ?confluent.Resource {
    const resources = if (confluent.succeeded(result.term))
        confluent.parseResources(alloc, result.stdout) catch &.{}
    else
        &.{};
    if (resources.len == 0) {
        note("no Confluent {s} could be discovered; enter the bootstrap server manually", .{kind});
        return null;
    }
    if (resources.len == 1) return resources[0];

    const items = alloc.alloc([]const u8, resources.len) catch oom();
    for (resources, items) |resource, *item|
        item.* = std.fmt.allocPrint(alloc, "{f} ({s})", .{ term.escaped(resource.name), resource.id }) catch oom();
    if ((std.Io.File.stdin().isTty(io) catch false) and (std.Io.File.stderr().isTty(io) catch false)) {
        note("choose a Confluent {s}", .{kind});
        const choice = term.pick(io, alloc, items, 0) catch return null;
        return if (choice) |idx| resources[idx] else null;
    }
    for (items, 1..) |item, i| out("  {d}. {s}\n", .{ i, item });
    while (true) {
        const answer = ask(r, alloc, "Choose a Confluent {s} (number, empty for manual setup): ", .{kind}) orelse return null;
        if (answer.len == 0) return null;
        const idx = std.fmt.parseInt(usize, answer, 10) catch 0;
        if (idx > 0 and idx <= resources.len) return resources[idx - 1];
    }
}

fn maybeCreateConfluentKey(io: std.Io, alloc: std.mem.Allocator, r: *std.Io.Reader, cloud: ConfluentCluster) ?confluent.ApiKey {
    if (!std.mem.startsWith(u8, cloud.cluster.id, "lkc-")) return null;
    const answer = ask(r, alloc, "Create a new Kafka API key for {s} instead of using an existing key? [y/N] ", .{cloud.cluster.id}) orelse
        fatal("aborted", .{});
    if (!answeredYes(answer)) return null;
    const result = confluent.run(alloc, io, &.{ "confluent", "api-key", "create", "--resource", cloud.cluster.id, "--environment", cloud.environment.id, "-o", "json" }) catch
        fatal("could not complete Confluent API key creation; check 'confluent api-key list' before retrying", .{});
    const key = confluent.parseApiKey(alloc, result.stdout) catch
        fatal("could not read the result of Confluent API key creation; check 'confluent api-key list' before retrying", .{});
    if (!confluent.succeeded(result.term) or key.api_secret.len == 0) {
        revokeConfluentKey(key);
        fatal("Confluent CLI did not return a usable API key", .{});
    }
    return key;
}

fn revokeConfluentKey(key: ?confluent.ApiKey) void {
    if (key) |created|
        note("revoke the newly created API key with: confluent api-key delete {s}", .{created.api_key});
}

fn oom() noreturn {
    fatal("out of memory", .{});
}

fn hasName(names: []const []const u8, name: []const u8) bool {
    for (names) |n|
        if (std.mem.eql(u8, n, name)) return true;
    return false;
}

fn answeredYes(answer: []const u8) bool {
    return std.ascii.eqlIgnoreCase(answer, "y") or std.ascii.eqlIgnoreCase(answer, "yes");
}

/// Print a prompt on stderr (bold on a terminal).
fn printPrompt(comptime fmt: []const u8, args: anytype) void {
    if (term.color.enabled)
        out(term.bold ++ fmt ++ term.reset, args)
    else
        out(fmt, args);
}

/// Prompt and return the trimmed answer line; null at EOF.
fn ask(r: *std.Io.Reader, alloc: std.mem.Allocator, comptime fmt: []const u8, args: anytype) ?[]const u8 {
    printPrompt(fmt, args);
    const line = nextLine(r, alloc) catch fatal("failed reading stdin", .{}) orelse return null;
    return std.mem.trim(u8, line, " \t");
}

/// Like `ask` but echoes '*' per character on a terminal.
fn askSecret(r: *std.Io.Reader, alloc: std.mem.Allocator, comptime fmt: []const u8, args: anytype) ?[]const u8 {
    printPrompt(fmt, args);
    const fd = std.posix.STDIN_FILENO;
    const saved = std.posix.tcgetattr(fd) catch {
        // Not a terminal (piped): plain line read, nothing echoed.
        const line = nextLine(r, alloc) catch fatal("failed reading stdin", .{}) orelse return null;
        return std.mem.trim(u8, line, " \t");
    };
    var raw = saved;
    raw.lflag.ECHO = false;
    raw.lflag.ICANON = false;
    raw.cc[@backingInt(std.posix.V.MIN)] = 1;
    raw.cc[@backingInt(std.posix.V.TIME)] = 0;
    std.posix.tcsetattr(fd, .NOW, raw) catch {};
    defer std.posix.tcsetattr(fd, .NOW, saved) catch {};

    var buf: std.ArrayListUnmanaged(u8) = .empty;
    var ch: [1]u8 = undefined;
    while (true) {
        const n = std.posix.read(fd, &ch) catch {
            std.posix.tcsetattr(fd, .NOW, saved) catch {};
            fatal("failed reading stdin", .{});
        };
        const b = if (n == 0) 0x04 else ch[0];
        switch (b) {
            '\n', '\r' => {
                out("\n", .{});
                return std.mem.trim(u8, buf.items, " \t");
            },
            0x04 => {
                if (buf.items.len == 0) {
                    out("\n", .{});
                    return null;
                }
                if (n == 0) {
                    out("\n", .{});
                    return std.mem.trim(u8, buf.items, " \t");
                }
            },
            0x03 => {
                std.posix.tcsetattr(fd, .NOW, saved) catch {};
                out("\n", .{});
                fatal("aborted", .{});
            },
            0x7f, 0x08 => {
                // Drop one UTF-8 character: continuation bytes plus the lead.
                var erased = false;
                while (buf.items.len > 0) {
                    const popped = buf.pop().?;
                    erased = true;
                    if (popped < 0x80 or popped > 0xBF) break;
                }
                if (erased) out("\x08 \x08", .{});
            },
            else => {
                if (b < 0x20) continue;
                buf.append(alloc, b) catch oom();
                // One '*' per character: continuation bytes add none.
                if (b < 0x80 or b > 0xBF) out("*", .{});
            },
        }
    }
}

/// The value spelled so the yaml parser reads it back unchanged: double
/// quotes (with \" and \\ escaped) whenever a plain scalar would not
/// round-trip — a '#', a ':' before a space, edge whitespace, a leading
/// quote, or a leading indicator character.
fn yamlScalar(alloc: std.mem.Allocator, v: []const u8) []const u8 {
    var need = v.len == 0 or
        std.mem.indexOfScalar(u8, v, '#') != null or
        std.mem.indexOf(u8, v, ": ") != null or
        v[v.len - 1] == ':' or
        !std.mem.eql(u8, v, std.mem.trim(u8, v, " \t"));
    if (!need) switch (v[0]) {
        '"', '\'', '[', ']', '{', '}', '&', '*', '|', '>', '-', '!', '%', '@', '`', '#', '?' => need = true,
        else => {},
    };
    if (!need) return v;
    var outb: std.ArrayListUnmanaged(u8) = .empty;
    outb.append(alloc, '"') catch oom();
    for (v) |c| {
        if (c == '"' or c == '\\') outb.append(alloc, '\\') catch oom();
        outb.append(alloc, c) catch oom();
    }
    outb.append(alloc, '"') catch oom();
    return outb.items;
}

/// Textual splice of `block` ("  NAME:\n    key: v\n...") into `text`
/// under the top-level `clusters:` key, preserving all other content:
/// replaces NAME's block when it exists, appends to the section, or adds
/// the whole `clusters:` section at the end.
fn spliceCluster(alloc: std.mem.Allocator, text: []const u8, name: []const u8, block: []const u8) error{OutOfMemory}![]const u8 {
    const blank = 0;
    const comment = 1;
    const content = 2;
    const Kind = struct {
        fn of(line: []const u8) usize {
            const t = std.mem.trimStart(u8, line, " ");
            if (t.len == 0) return blank;
            if (t[0] == '#') return comment;
            return content;
        }
        fn indent(line: []const u8) usize {
            var i: usize = 0;
            while (i < line.len and line[i] == ' ') i += 1;
            return i;
        }
    };

    var lines: std.ArrayListUnmanaged([]const u8) = .empty;
    var lit = std.mem.splitScalar(u8, text, '\n');
    while (lit.next()) |l| try lines.append(alloc, l);
    if (lines.items.len > 0 and lines.items[lines.items.len - 1].len == 0)
        lines.items.len -= 1;

    var block_lines: std.ArrayListUnmanaged([]const u8) = .empty;
    var bit = std.mem.splitScalar(u8, block, '\n');
    while (bit.next()) |l| try block_lines.append(alloc, l);
    if (block_lines.items.len > 0 and block_lines.items[block_lines.items.len - 1].len == 0)
        block_lines.items.len -= 1;

    // Top-level `clusters:` line: indent 0, key spelled plainly.
    var clusters_idx: ?usize = null;
    for (lines.items, 0..) |line, i| {
        if (Kind.of(line) != content or Kind.indent(line) != 0) continue;
        const body = line[Kind.indent(line)..];
        if (std.mem.startsWith(u8, body, "clusters:") or std.mem.startsWith(u8, body, "clusters :")) {
            clusters_idx = i;
            break;
        }
    }
    const ci = clusters_idx orelse {
        // No section: a blank line (when the file has content), then
        // `clusters:` and the new block at the end.
        if (lines.items.len > 0) try lines.append(alloc, "");
        try lines.append(alloc, "clusters:");
        try lines.appendSlice(alloc, block_lines.items);
        return joinLines(alloc, lines.items);
    };

    // The section runs until the next indent-0 key or EOF.
    var section_end = lines.items.len;
    for (lines.items[ci + 1 ..], ci + 1..) |line, i| {
        if (Kind.of(line) == content and Kind.indent(line) == 0) {
            section_end = i;
            break;
        }
    }

    // NAME's existing block: a `  NAME:` line, through the next line at
    // indent <=2 (the next cluster or a dedent).
    var replace_start: ?usize = null;
    var replace_end: usize = 0;
    for (lines.items[ci + 1 .. section_end], ci + 1..) |line, i| {
        if (Kind.of(line) != content or Kind.indent(line) != 2) continue;
        const body = line[2..];
        if (body.len > name.len and std.mem.startsWith(u8, body, name) and body[name.len] == ':') {
            replace_start = i;
            replace_end = i + 1;
            while (replace_end < section_end and
                !(Kind.of(lines.items[replace_end]) == content and Kind.indent(lines.items[replace_end]) <= 2))
                replace_end += 1;
            break;
        }
    }

    var out_lines: std.ArrayListUnmanaged([]const u8) = .empty;
    if (replace_start) |rs| {
        try out_lines.appendSlice(alloc, lines.items[0..rs]);
        try out_lines.appendSlice(alloc, block_lines.items);
        try out_lines.appendSlice(alloc, lines.items[replace_end..]);
    } else {
        // After the last section line, before any trailing blank lines.
        var at = section_end;
        while (at > ci + 1 and Kind.of(lines.items[at - 1]) == blank) at -= 1;
        try out_lines.appendSlice(alloc, lines.items[0..at]);
        try out_lines.appendSlice(alloc, block_lines.items);
        try out_lines.appendSlice(alloc, lines.items[at..]);
    }
    return joinLines(alloc, out_lines.items);
}

fn joinLines(alloc: std.mem.Allocator, lines: []const []const u8) ![]const u8 {
    var outb: std.ArrayListUnmanaged(u8) = .empty;
    for (lines) |l| {
        try outb.appendSlice(alloc, l);
        try outb.append(alloc, '\n');
    }
    return outb.items;
}

/// Store NAME as the current cluster; NAME must exist in the loaded doc.
fn setCurrentCluster(
    init: std.process.Init,
    alloc: std.mem.Allocator,
    common: cli_args.Common,
    name: []const u8,
    source: *config.Source,
    names: []const []const u8,
) void {
    var known = false;
    for (names) |t| {
        if (std.mem.eql(u8, t, name)) known = true;
    }
    if (!known) {
        source.target = name;
        unknownTargetFatal(alloc, source);
    }
    config.writeCurrentCluster(init.io, alloc, init.environ_map, name) catch |err|
        fatal("cannot store current cluster ({s})", .{@errorName(err)});
    if (!common.quiet) {
        done("cluster set to '{s}'", .{name});
        if (init.environ_map.get("KITE_TARGET")) |target| {
            if (target.len > 0 and !std.mem.eql(u8, target, name))
                note("KITE_TARGET still selects active cluster '@{s}'", .{target});
        }
    }
}

/// Idle bound applied to `kite consume` when stdout is not a terminal and no
/// --max/--idle/--follow was given.
const default_idle_ms: u64 = 5000;

var interrupted = std.atomic.Value(bool).init(false);
var sticky_signals: stats_mod.StickySignals = .{};

fn installSuspendHandler() void {
    std.posix.sigaction(.TSTP, &.{
        .handler = .{ .handler = onSuspend },
        .mask = std.posix.sigemptyset(),
        .flags = 0,
    }, null);
}

fn onSuspend(_: std.posix.SIG) callconv(.c) void {
    if (live_input) |input| input.restore();
    if (live_stats) |stats| stats.invalidateLive();
    if (sticky_signals.active.swap(false, .monotonic)) {
        const reset = "\x1b7\x1b[r\x1b[65535;1H\x1b[2K\x1b8";
        _ = std.posix.system.write(std.posix.STDERR_FILENO, reset, reset.len);
        sticky_signals.suspended.store(true, .monotonic);
        sticky_signals.resized.store(true, .monotonic);
    }
    std.posix.sigaction(.TSTP, &.{
        .handler = .{ .handler = std.posix.SIG.DFL },
        .mask = std.posix.sigemptyset(),
        .flags = 0,
    }, null);
    std.posix.raise(.TSTP) catch {};
}

fn onContinue(_: std.posix.SIG) callconv(.c) void {
    installSuspendHandler();
    if (live_input) |input| input.activate();
    sticky_signals.resized.store(true, .monotonic);
}

fn onResize(_: std.posix.SIG) callconv(.c) void {
    sticky_signals.resized.store(true, .monotonic);
}

/// True once the reader of stdout has gone away (e.g. `| head` exited).
fn stdoutClosed() bool {
    var fds = [_]std.posix.pollfd{.{ .fd = std.posix.STDOUT_FILENO, .events = 0, .revents = 0 }};
    const n = std.posix.poll(&fds, 0) catch return false;
    return n > 0 and (fds[0].revents & (std.posix.POLL.ERR | std.posix.POLL.HUP)) != 0;
}

fn onInterrupt(_: std.posix.SIG) callconv(.c) void {
    interrupted.store(true, .release);
}

fn restoreLiveInput() void {
    if (live_input) |input| input.restore();
    live_input = null;
}

/// SIGINT/SIGTERM request a graceful stop (summary still printed); SIGPIPE
/// is ignored so a closed downstream surfaces as a write error instead of
/// killing the process with status 141.
fn installSignalHandlers() void {
    const stop: std.posix.Sigaction = .{
        .handler = .{ .handler = onInterrupt },
        .mask = std.posix.sigemptyset(),
        .flags = std.posix.SA.RESTART,
    };
    std.posix.sigaction(.INT, &stop, null);
    std.posix.sigaction(.TERM, &stop, null);
    const ignore: std.posix.Sigaction = .{
        .handler = .{ .handler = std.posix.SIG.IGN },
        .mask = std.posix.sigemptyset(),
        .flags = 0,
    };
    std.posix.sigaction(.PIPE, &ignore, null);
}

/// Lap timer over the monotonic `Io` clock (replaces std.time.Timer).
const Lap = struct {
    io: std.Io,
    last: std.Io.Timestamp,
    fn init(io: std.Io) Lap {
        return .{ .io = io, .last = .now(io, .awake) };
    }
    fn lap(l: *Lap) u64 {
        const n = std.Io.Timestamp.now(l.io, .awake);
        const d = l.last.durationTo(n);
        l.last = n;
        return @intCast(@max(0, d.toNanoseconds()));
    }
};

/// Turn a CSV row into a record: JSON object value, optional column key.
fn csvRecord(
    alloc: std.mem.Allocator,
    row: []u8,
    cols: []const []const u8,
    key_idx: ?usize,
    static_headers: []const protocol.Header,
) RecordParseResult {
    const fields = csv.splitFields(alloc, row) catch |err| switch (err) {
        error.MalformedCsv => return .{ .invalid = "unterminated quoted field" },
        error.TrailingQuotedFieldData => return .{ .invalid = "unexpected text after closing quote" },
        error.OutOfMemory => oom(),
    };
    if (fields.len != cols.len) return .{
        .invalid = std.fmt.allocPrint(alloc, "expected {d} field(s), got {d}", .{ cols.len, fields.len }) catch oom(),
    };
    var jw = std.Io.Writer.Allocating.init(alloc);
    csv.rowJson(&jw.writer, cols, fields) catch oom();
    return .{ .record = .{
        .key = if (key_idx) |ki| fields[ki] else null,
        .value = jw.written(),
        .headers = static_headers,
    } };
}

test "CSV record parsing returns quote and field-count diagnostics" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const cols = &.{ "k", "v" };
    var good = "a,1".*;
    const valid = csvRecord(alloc, &good, cols, 0, &.{});
    try std.testing.expectEqualStrings("a", valid.record.key.?);
    try std.testing.expectEqualStrings("{\"k\":\"a\",\"v\":\"1\"}", valid.record.value.?);
    var bad_quote = "\"c,3".*;
    const invalid_quote = csvRecord(alloc, &bad_quote, cols, null, &.{});
    try std.testing.expectEqualStrings("unterminated quoted field", invalid_quote.invalid);
    var bad_count = "c".*;
    const invalid_count = csvRecord(alloc, &bad_count, cols, null, &.{});
    try std.testing.expectEqualStrings("expected 2 field(s), got 1", invalid_count.invalid);
}

/// Estimated encoded size of a record: key + value + header bytes plus
/// varint framing (~16B/record, ~8B/header). Charged against batch_size so
/// encoded batches stay under the broker's ~1MiB message.max.bytes.
fn recordSize(rec: protocol.Record) usize {
    var n: usize = 16 + if (rec.value) |v| v.len else 0;
    if (rec.key) |k| n += k.len;
    for (rec.headers) |h| {
        n += h.key.len + 8;
        if (h.value) |v| n += v.len;
    }
    return n;
}

fn copyRecord(alloc: std.mem.Allocator, rec: protocol.Record) !protocol.Record {
    const headers = try alloc.alloc(protocol.Header, rec.headers.len);
    for (headers, rec.headers) |*dest, src| dest.* = .{
        .key = try alloc.dupe(u8, src.key),
        .value = if (src.value) |v| try alloc.dupe(u8, v) else null,
    };
    return .{
        .key = if (rec.key) |k| try alloc.dupe(u8, k) else null,
        .value = if (rec.value) |v| try alloc.dupe(u8, v) else null,
        .headers = headers,
    };
}

test "copyRecord preserves tombstones and empty values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    try std.testing.expect((try copyRecord(alloc, .{ .value = null })).value == null);
    try std.testing.expectEqualStrings("", (try copyRecord(alloc, .{ .value = "" })).value.?);
}

/// Record-batch header (61B) plus slack, charged against batch_size on
/// every flush check.
const batch_overhead = 96;

fn stripCr(s: []const u8) []const u8 {
    return if (s.len > 0 and s[s.len - 1] == '\r') s[0 .. s.len - 1] else s;
}

/// Read only into the reusable stdin buffer until a complete record is ready.
/// A partial write must not restart the timer or pin the pending batch arena.
fn inputReady(stdin: *ProduceStdin, csv_mode: bool, linger_ms: u64) !bool {
    const r = &stdin.interface;
    if (recordReady(r, csv_mode)) return true;
    const end = std.Io.Timestamp.now(stdin.client.io, .awake).addDuration(.fromMilliseconds(@min(linger_ms, std.math.maxInt(i32))));
    while (r.buffered().len < r.buffer.len) {
        if (!try stdin.waitReady(end)) return false;
        r.fillMore() catch |err| switch (err) {
            error.EndOfStream => {
                // Terminal EOF is a single event. Finish any unterminated
                // record from the buffer without reading the terminal again.
                r.* = .fixed(r.buffered());
                return true;
            },
            error.ReadFailed => return err,
        };
        if (recordReady(r, csv_mode)) return true;
    }
    // Flush before spilling a long record into the arena.
    return false;
}

fn recordReady(r: *std.Io.Reader, csv_mode: bool) bool {
    return if (csv_mode) csv.rowReady(r) else std.mem.indexOfScalar(u8, r.buffered(), '\n') != null;
}

/// Service broker replies and transactional interrupts even when stdin stalls
/// mid-line or mid-CSV row.
const ProduceStdin = struct {
    fd: std.posix.fd_t,
    client: *client.Client,
    topic: []const u8,
    interface: std.Io.Reader,

    fn init(c: *client.Client, topic: []const u8, fd: std.posix.fd_t, buf: []u8) ProduceStdin {
        return .{
            .fd = fd,
            .client = c,
            .topic = topic,
            .interface = .{
                .vtable = &.{ .stream = stream },
                .buffer = buf,
                .seek = 0,
                .end = 0,
            },
        };
    }

    fn waitReady(self: *ProduceStdin, deadline: ?std.Io.Timestamp) error{ReadFailed}!bool {
        const c = self.client;
        while (true) {
            if (c.produce_stop) |stop| if (stop.load(.acquire)) return error.ReadFailed;
            if (c.commandDeadlineExpired()) produceFatal(c, error.CommandDeadlineExceeded);
            const waiting = if (c.outstanding_bytes != 0)
                c.produceIdle(self.topic) catch |err| produceFatal(c, err)
            else
                false;
            var timeout: i32 = if (deadline) |end| blk: {
                const left = std.Io.Timestamp.now(c.io, .awake).durationTo(end).nanoseconds;
                if (left <= 0) return false;
                break :blk @intCast(std.math.divCeil(i96, left, std.time.ns_per_ms) catch unreachable);
            } else std.math.maxInt(i32);
            if (c.commandRemainingMs() catch produceFatal(c, error.CommandDeadlineExceeded)) |cmd_rem| {
                timeout = @min(timeout, @as(i32, @intCast(@min(cmd_rem, std.math.maxInt(i32)))));
            }
            // Probe without blocking on incomplete broker frames or idle stdin.
            if (waiting) timeout = @min(timeout, 5);
            if (c.produce_stop != null) timeout = @min(timeout, 100);
            var fds = [_]std.posix.pollfd{.{ .fd = self.fd, .events = std.posix.POLL.IN, .revents = 0 }};
            const nready = std.posix.poll(&fds, timeout) catch return error.ReadFailed;
            if (c.produce_stop) |stop| if (stop.load(.acquire)) return error.ReadFailed;
            if (c.commandDeadlineExpired()) produceFatal(c, error.CommandDeadlineExceeded);
            if (nready != 0) return true;
        }
    }

    fn stream(io_r: *std.Io.Reader, w: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
        const self: *ProduceStdin = @fieldParentPtr("interface", io_r);
        while (true) {
            _ = try self.waitReady(null);
            const dest = limit.slice(try w.writableSliceGreedy(1));
            const rc = std.posix.system.read(self.fd, dest.ptr, dest.len);
            switch (std.posix.errno(rc)) {
                .SUCCESS => {
                    const n: usize = @intCast(rc);
                    if (n == 0) return error.EndOfStream;
                    w.advance(n);
                    return n;
                },
                .INTR => continue,
                else => return error.ReadFailed,
            }
        }
    }
};

/// Read one line (without the trailing newline). Lines longer than the
/// reader's buffer spill into the arena. Returns null at EOF.
fn nextLine(r: *std.Io.Reader, alloc: std.mem.Allocator) !?[]const u8 {
    const maybe = r.takeDelimiter('\n') catch |err| switch (err) {
        error.ReadFailed => return error.ReadFailed,
        error.StreamTooLong => {
            var lw = std.Io.Writer.Allocating.init(alloc);
            _ = r.streamDelimiterEnding(&lw.writer, '\n') catch |e2| switch (e2) {
                error.WriteFailed => return error.OutOfMemory,
                error.ReadFailed => return error.ReadFailed,
            };
            // Consume the newline if the line was newline-terminated.
            if (r.peekByte()) |b| {
                if (b == '\n') r.toss(1);
            } else |_| {}
            return stripCr(lw.written());
        },
    };
    const line = maybe orelse return null;
    const owned = try alloc.dupe(u8, stripCr(line));
    return owned;
}

fn flushAll(c: *client.Client, topic: []const u8, pend: []Pending, arena: *std.heap.ArenaAllocator, sticky: *StickyPartition) !void {
    const alloc = arena.allocator();
    var parts: std.ArrayListUnmanaged(usize) = .empty;
    var sets: std.ArrayListUnmanaged([]const protocol.Record) = .empty;
    for (pend, 0..) |*p, i| {
        if (p.records.items.len == 0) continue;
        try parts.append(alloc, i);
        try sets.append(alloc, p.records.items);
    }
    if (parts.items.len != 0) try c.produceEnqueue(topic, parts.items, sets.items);
    sticky.flushed(pend.len, pend[sticky.current].records.items.len != 0);
    for (parts.items) |i| pend[i] = .{};
    _ = arena.reset(.{ .retain_with_limit = 1 << 20 });
}

fn produceFatal(c: *client.Client, err: anyerror) noreturn {
    if (err == error.Interrupted and active_txn != null) abortInterrupted();
    if (err == error.CommandDeadlineExceeded or c.commandDeadlineExpired()) {
        if (c.txn_commit_dispatched) {
            fatalKind(.runtime, null, "transaction commit timed out; outcome unknown (broker may have committed)", .{});
        }
        fatalKind(.timeout, null, "command timed out", .{});
    }
    switch (err) {
        error.ProduceFailed, error.MetadataFailed, error.AdminFailed => {
            const detail = c.errDetail();
            if (detail.len > 0) fatalKind(c.errKind(), c.errKafkaCode(), "{s}", .{detail});
            fatalKind(c.errKind(), c.errKafkaCode(), "produce failed", .{});
        },
        else => fatalKind(c.errKind(), c.errKafkaCode(), "produce failed: {s}", .{@errorName(err)}),
    }
}
