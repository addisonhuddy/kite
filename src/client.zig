//! Kafka client: bootstrap connect, ApiVersions handshake, SASL auth,
//! Metadata v12 topic resolution, Produce v11 with retries.

const std = @import("std");
const config = @import("config.zig");
const protocol = @import("protocol.zig");
const transport = @import("transport.zig");
const scram = @import("scram.zig");
const term = @import("term.zig");
const stats = @import("stats.zig");
const cli = @import("cli.zig");

const Encoder = protocol.Encoder;
const Decoder = protocol.Decoder;
const Conn = transport.Conn;

const BrokerAddr = struct { host: []const u8, port: u16 };

fn parseBootstrapServer(server: []const u8) !BrokerAddr {
    if (std.mem.startsWith(u8, server, "[")) {
        const end = std.mem.indexOfScalar(u8, server, ']') orelse return error.InvalidBootstrapServer;
        const literal = server[1..end];
        if (std.Io.net.Ip6Address.Unresolved.parse(literal) != .success) return error.InvalidBootstrapServer;
        const suffix = server[end + 1 ..];
        if (suffix.len == 0) return .{ .host = literal, .port = 9092 };
        if (suffix[0] != ':') return error.InvalidBootstrapServer;
        return .{ .host = literal, .port = try parsePort(suffix[1..]) };
    }
    const colon = std.mem.lastIndexOfScalar(u8, server, ':') orelse
        return .{ .host = server, .port = 9092 };
    const host = server[0..colon];
    if (host.len == 0) return error.InvalidBootstrapServer;
    return .{ .host = host, .port = try parsePort(server[colon + 1 ..]) };
}

fn parsePort(port_text: []const u8) !u16 {
    const port = std.fmt.parseInt(u16, port_text, 10) catch return error.InvalidBootstrapServer;
    if (port == 0) return error.InvalidBootstrapServer;
    return port;
}

pub const ErrorKind = enum {
    runtime,
    usage,
    config,
    input,
    unreachable_broker,
    auth,
    unauthorized,
    timeout,
    interrupted,

    pub fn exitCode(k: ErrorKind) u8 {
        return switch (k) {
            .runtime => 1,
            .usage, .config, .input => 2,
            .unreachable_broker => 3,
            .auth, .unauthorized => 4,
            .timeout => 124,
            .interrupted => 130,
        };
    }

    pub fn codeName(k: ErrorKind) []const u8 {
        return switch (k) {
            .runtime => "runtime_error",
            .usage => "invalid_usage",
            .config => "invalid_config",
            .input => "invalid_input",
            .unreachable_broker => "broker_unreachable",
            .auth => "auth_failed",
            .unauthorized => "unauthorized",
            .timeout => "timeout",
            .interrupted => "interrupted",
        };
    }

    pub fn retryable(k: ErrorKind) bool {
        return switch (k) {
            .unreachable_broker, .timeout => true,
            else => false,
        };
    }

    pub fn fromKafkaCode(code: protocol.ErrorCode) ErrorKind {
        return switch (code) {
            .sasl_authentication_failed, .unsupported_sasl_mechanism, .illegal_sasl_state => .auth,
            .topic_authorization_failed, .group_authorization_failed, .cluster_authorization_failed, .transactional_id_authorization_failed => .unauthorized,
            .request_timed_out => .timeout,
            .broker_not_available, .network_exception, .coordinator_not_available => .unreachable_broker,
            else => .runtime,
        };
    }
};

pub const Partition = struct { index: i32, leader: i32, epoch: i32 = -1 };

const ApiRange = struct { min: i16, max: i16 };
const ApiVersions = struct {
    ranges: std.AutoHashMapUnmanaged(i16, ApiRange) = .empty,
    txn_version_max: i16 = 0,
};

pub const Retry = struct {
    started: ?std.Io.Timestamp = null,
    /// Unjittered delay of the next pause; null until the first one.
    backoff_ms: ?u64 = null,
    window_ms: u64 = 30_000,

    /// KIP-580: exponential retry.backoff.ms with ±20% jitter, capped at
    /// retry.backoff.max.ms.
    fn nextDelay(r: *Retry, c: *Client) u64 {
        const base = r.backoff_ms orelse c.cfg.retry_backoff_ms;
        r.backoff_ms = @min(base *| 2, c.cfg.retry_backoff_max_ms);
        var random: [8]u8 = undefined;
        c.io.random(&random);
        return jitteredBackoff(base, c.cfg.retry_backoff_max_ms, std.mem.readInt(u64, &random, .little));
    }

    pub fn pause(r: *Retry, c: *Client) bool {
        return r.pauseUnlessStopped(c, null);
    }

    pub fn pauseOrAbort(r: *Retry, c: *Client) error{WaitHookAborted}!bool {
        if (c.commandDeadlineExpired()) return false;
        const now = std.Io.Timestamp.now(c.io, .awake);
        const start = r.started orelse now;
        r.started = start;
        const elapsed = start.durationTo(now).toMilliseconds();
        if (c.group_deadline == null and elapsed >= r.window_ms) return false;
        var remaining = if (c.group_deadline != null) c.groupRemainingMs() catch return false else r.window_ms - @as(u64, @intCast(elapsed));
        if (c.commandRemainingMs() catch return false) |cmd_rem| remaining = @min(remaining, cmd_rem);
        const delay = @min(remaining, r.nextDelay(c));
        if (c.sleepAbortable(delay)) return error.WaitHookAborted;
        if (c.commandDeadlineExpired()) return false;
        _ = c.groupRemainingMs() catch return false;
        return c.group_deadline != null or start.durationTo(std.Io.Timestamp.now(c.io, .awake)).toMilliseconds() < r.window_ms;
    }

    fn pauseUnlessStopped(r: *Retry, c: *Client, stop: ?*const std.atomic.Value(bool)) bool {
        if (c.commandDeadlineExpired()) return false;
        const now = std.Io.Timestamp.now(c.io, .awake);
        const start = r.started orelse now;
        r.started = start;
        const elapsed = start.durationTo(now).toMilliseconds();
        if (c.group_deadline == null and elapsed >= r.window_ms) return false;
        var remaining = if (c.group_deadline != null) c.groupRemainingMs() catch return false else r.window_ms - @as(u64, @intCast(elapsed));
        if (c.commandRemainingMs() catch return false) |cmd_rem| remaining = @min(remaining, cmd_rem);
        const delay = @min(remaining, r.nextDelay(c));
        if (stop) |flag| {
            const until = now.addDuration(.fromMilliseconds(@intCast(delay)));
            while (!flag.load(.acquire)) {
                const left = std.Io.Timestamp.now(c.io, .awake).durationTo(until).toMilliseconds();
                if (left <= 0) break;
                c.sleep(@intCast(@min(left, 50)));
            }
            if (flag.load(.acquire)) return false;
        } else c.sleep(delay);
        if (c.commandDeadlineExpired()) return false;
        _ = c.groupRemainingMs() catch return false;
        return c.group_deadline != null or start.durationTo(std.Io.Timestamp.now(c.io, .awake)).toMilliseconds() < r.window_ms;
    }
};

fn jitteredBackoff(base_ms: u64, max_ms: u64, random: u64) u64 {
    return @min(base_ms *| (80 + random % 41) / 100, max_ms);
}

pub const Client = struct {
    operation: union(enum) {
        metadata,
        produce,
        consume,
        list_groups,
        describe_group,
        create,
        delete,
        update: struct { partitions: bool, configs: bool },
    } = .metadata,
    group_deadline: ?std.Io.Timestamp = null,
    command_deadline: ?std.Io.Timestamp = null,
    wait_hook: ?transport.WaitHook = null,
    control_busy: bool = false,
    alloc: std.mem.Allocator,
    io: std.Io,
    env: *std.process.Environ.Map,
    cfg: *const config.Config,
    /// conn_key (node<<32 | slot) -> connection. Produce uses slot 0.
    conns: std.AutoHashMapUnmanaged(u64, *Conn),
    /// pidx -> its pinned broker and outstanding count.
    inflight: std.AutoHashMapUnmanaged(i32, Inflight),
    /// conn used for metadata; also the bootstrap connection
    control: ?*Conn,
    /// node_id -> advertised broker address from metadata
    brokers: std.AutoHashMapUnmanaged(i32, BrokerAddr),
    /// controller node_id from the last Metadata response (-1 = unknown)
    controller_id: i32 = -1,
    coordinator_group: ?[]const u8 = null,
    coordinator_node: i32 = -1,
    coordinator_discovery_cursor: usize = 0,
    /// partition index -> leader node_id for the target topic
    partitions: std.ArrayListUnmanaged(Partition),
    topic_id: [16]u8 = @splat(0),
    /// api_key -> negotiated range, from the last ApiVersions response
    api_ranges: std.AutoHashMapUnmanaged(i16, ApiRange),
    txn_version_max: i16 = 0,
    ca: ?std.crypto.Certificate.Bundle,
    tls_identity: ?transport.TlsIdentity = null,
    /// diagnostic detail for error messages
    err_ctx: [512]u8,
    err_kind: ErrorKind = .runtime,
    err_kafka_code: ?protocol.ErrorCode = null,
    /// Queue of sent-but-unacknowledged ProduceRequests; drained by
    /// produceDrain(). Lets callers keep filling batches while responses fly.
    outstanding: std.ArrayListUnmanaged(Outstanding),
    /// Memory reserved by queued encoders and their per-request buffers.
    outstanding_bytes: usize,
    produce_throttles: std.AutoHashMapUnmanaged(i32, std.Io.Timestamp) = .empty,
    produce_stop: ?*const std.atomic.Value(bool) = null,
    routing_partitions: ?usize = null,
    /// Idempotent produce state: issued by InitProducerId (-1 = none/off).
    producer_id: i64 = -1,
    producer_epoch: i16 = -1,
    producer_inited: bool = false,
    producer_reset_pending: bool = false,
    /// Transactional produce state (null = non-transactional).
    txn_id: ?[]const u8 = null,
    txn_v2: bool = false,
    txn_coordinator_node: i32 = -1,
    /// Partitions acknowledged by AddPartitionsToTxn in this transaction.
    txn_added_parts: std.AutoHashMapUnmanaged(i32, void) = .empty,
    /// Set once an AddPartitionsToTxn request has been sent on a coordinator
    /// connection, so error cleanup still aborts if the reply is lost.
    txn_add_attempted: bool = false,
    txn_produce_state: enum { idle, attempted, acknowledged } = .idle,
    txn_produce_unsettled_until: ?std.Io.Timestamp = null,
    /// Active cancellation flag during EndTxn(commit) discovery/reconnect.
    txn_stop: ?*const std.atomic.Value(bool) = null,
    /// Set once any transactional RPC reports PRODUCER_FENCED or INVALID_PRODUCER_EPOCH,
    /// so cleanup does not send EndTxn after a replacement producer took over.
    txn_fenced: bool = false,
    /// Specific fencing error code reported by the broker, if known.
    txn_fence_code: ?protocol.ErrorCode = null,
    /// Set once EndTxn(commit) has been dispatched on the wire for this transaction;
    /// a subsequent fence cannot prove the transaction was aborted.
    txn_commit_dispatched: bool = false,
    last_offset: ?i64 = null,
    /// Acked partitions (sorted by pidx), with their highest known offsets.
    last_offsets: std.ArrayListUnmanaged(PartOffset) = .empty,
    acked_records: u64 = 0,
    produce_requests: u64 = 0,
    produce_retries: u64 = 0,
    /// Send-complete→response-received time for ProduceRequests. Per-attempt:
    /// each retried request is timed separately; failed sends/receives are
    /// excluded; pipelined requests include time queued behind earlier
    /// responses on the same connection.
    produce_ack_ns: u64 = 0,
    produce_acked: u64 = 0,
    /// pidx -> idempotent sequence state.
    seqs: std.AutoHashMapUnmanaged(i32, ProduceSequence),

    pub fn init(alloc: std.mem.Allocator, io: std.Io, env: *std.process.Environ.Map, cfg: *const config.Config) Client {
        return .{
            .alloc = alloc,
            .io = io,
            .env = env,
            .cfg = cfg,
            .conns = .empty,
            .inflight = .empty,
            .control = null,
            .brokers = .empty,
            .partitions = .empty,
            .api_ranges = .empty,
            .ca = null,
            .err_ctx = std.mem.zeroes([512]u8),
            .outstanding = .empty,
            .outstanding_bytes = 0,
            .seqs = .empty,
        };
    }

    pub fn deinit(c: *Client) void {
        if (c.coordinator_group) |g| c.alloc.free(g);
        c.dropControl();
        var it = c.conns.valueIterator();
        while (it.next()) |conn| {
            conn.*.close();
            c.alloc.destroy(conn.*);
        }
        c.conns.deinit(c.alloc);
        c.inflight.deinit(c.alloc);
        c.produce_throttles.deinit(c.alloc);
        c.freeBrokers(&c.brokers);
        c.partitions.deinit(c.alloc);
        c.api_ranges.deinit(c.alloc);
        for (c.outstanding.items) |*o| o.deinit(c.alloc);
        c.outstanding.deinit(c.alloc);
        c.seqs.deinit(c.alloc);
        c.txn_added_parts.deinit(c.alloc);
        c.last_offsets.deinit(c.alloc);
        if (c.ca) |*b| b.deinit(c.alloc);
        if (c.tls_identity) |*identity| identity.deinit(c.alloc);
    }

    pub fn setCommandDeadline(c: *Client, timeout_ms: u64) void {
        c.command_deadline = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(@intCast(timeout_ms)));
    }

    pub fn commandDeadlineExpired(c: *const Client) bool {
        const deadline = c.command_deadline orelse return false;
        return std.Io.Timestamp.now(c.io, .awake).nanoseconds >= deadline.nanoseconds;
    }

    pub fn commandRemainingMs(c: *Client) error{CommandDeadlineExceeded}!?u64 {
        const deadline = c.command_deadline orelse return null;
        const remaining = std.Io.Timestamp.now(c.io, .awake).durationTo(deadline).nanoseconds;
        if (remaining <= 0) {
            c.setErrKind(.timeout, null, "command deadline exceeded", .{});
            return error.CommandDeadlineExceeded;
        }
        return @intCast(std.math.divCeil(i96, remaining, std.time.ns_per_ms) catch unreachable);
    }

    pub fn checkCommandDeadline(c: *Client) error{CommandDeadlineExceeded}!void {
        _ = try c.commandRemainingMs();
    }

    pub fn setErr(c: *Client, comptime fmt: []const u8, args: anytype) void {
        c.err_kind = .runtime;
        c.err_kafka_code = null;
        _ = std.mem.printSentinel(&c.err_ctx, fmt, args, 0) catch {};
    }
    pub fn setErrKind(c: *Client, kind: ErrorKind, kafka_code: ?protocol.ErrorCode, comptime fmt: []const u8, args: anytype) void {
        c.err_kind = kind;
        c.err_kafka_code = kafka_code;
        _ = std.mem.printSentinel(&c.err_ctx, fmt, args, 0) catch {};
    }
    pub fn errDetail(c: *const Client) []const u8 {
        return std.mem.sliceTo(&c.err_ctx, 0);
    }
    pub fn errKind(c: *const Client) ErrorKind {
        return c.err_kind;
    }
    pub fn errKafkaCode(c: *const Client) ?protocol.ErrorCode {
        return c.err_kafka_code;
    }

    pub const PartOffset = struct { pidx: i32, offset: ?i64 };

    fn notePartitionAck(c: *Client, pidx: i32, off: ?i64) !void {
        var i: usize = 0;
        while (i < c.last_offsets.items.len and c.last_offsets.items[i].pidx < pidx) i += 1;
        if (i < c.last_offsets.items.len and c.last_offsets.items[i].pidx == pidx) {
            const prev = &c.last_offsets.items[i].offset;
            if (off) |last| {
                if (prev.* == null or last > prev.*.?) prev.* = last;
            }
            return;
        }
        try c.last_offsets.insert(c.alloc, i, .{ .pidx = pidx, .offset = off });
    }

    const ProduceResult = struct {
        code: protocol.ErrorCode = .none,
        message: ?[]const u8 = null,
        base_offset: i64 = -1,
    };

    fn produceErr(c: *Client, topic: []const u8, pidx: i32, result: ProduceResult, batch_len: usize) void {
        var size_buf: [32]u8 = undefined;
        switch (result.code) {
            .message_too_large => c.setErr(
                "produce to {s}[{d}]: batch of {s} exceeds the broker's max.message.bytes (split the input or raise the topic/broker limit)",
                .{ topic, pidx, stats.fmtBytes(batch_len, &size_buf) },
            ),
            .topic_authorization_failed => c.setErrKind(
                .unauthorized,
                .topic_authorization_failed,
                "produce to {s}: not authorized to write (check ACLs for this principal)",
                .{topic},
            ),
            else => c.setErrKind(ErrorKind.fromKafkaCode(result.code), result.code, "produce to {s}[{d}]: {s}", .{ topic, pidx, result.code.name() }),
        }
        if (result.message) |message| {
            const hint = if (result.code == .invalid_record and std.ascii.findIgnoreCase(message, "without key") != null)
                "; if the topic is compacted, records need a non-null key"
            else
                "";
            c.appendProduceErr(message, hint);
        }
    }

    fn appendProduceErr(c: *Client, message: []const u8, hint: []const u8) void {
        const separator = ": ";
        const suffix = c.err_ctx[c.errDetail().len..];
        if (suffix.len <= hint.len) return;
        const available = suffix.len - hint.len - 1;
        const len = @min(message.len, available -| separator.len);
        var pos: usize = 0;
        if (len > 0) {
            @memcpy(suffix[0..separator.len], separator);
            for (suffix[separator.len..][0..len], message[0..len]) |*out, byte| {
                out.* = if (std.ascii.isPrint(byte)) byte else '?';
            }
            pos = separator.len + len;
        }
        @memcpy(suffix[pos..][0..hint.len], hint);
        suffix[pos + hint.len] = 0;
    }

    /// Verbose diagnostic to stderr, gated on `cfg.verbose` (-v).
    pub fn vlog(c: *Client, comptime fmt: []const u8, args: anytype) void {
        if (!c.cfg.verbose) return;
        if (term.color.enabled)
            std.debug.print("{s}kite:{s} " ++ fmt ++ "\n", .{ term.dim, term.reset } ++ args)
        else
            std.debug.print("kite: " ++ fmt ++ "\n", args);
    }

    fn loadCa(c: *Client) !*std.crypto.Certificate.Bundle {
        if (c.ca) |*b| return b;
        var bundle: std.crypto.Certificate.Bundle = .empty;
        if (c.cfg.ssl_truststore_location) |path| {
            const f = std.Io.Dir.cwd().openFile(c.io, path, .{}) catch {
                c.setErrKind(.config, null, "cannot open ssl.truststore.location '{s}'", .{path});
                return error.TlsCaLoadFailed;
            };
            defer f.close(c.io);
            var fbuf: [4096]u8 = undefined;
            var fr = f.reader(c.io, &fbuf);
            const now_sec = std.Io.Timestamp.now(c.io, .real).toSeconds();
            bundle.addCertsFromFile(c.alloc, &fr, now_sec) catch {
                c.setErrKind(.config, null, "failed parsing CA bundle '{s}'", .{path});
                return error.TlsCaLoadFailed;
            };
        } else {
            bundle.rescan(c.alloc, c.io, .now(c.io, .real)) catch {
                c.setErrKind(.config, null, "failed loading system CA bundle", .{});
                return error.TlsCaLoadFailed;
            };
        }
        c.ca = bundle;
        return &c.ca.?;
    }

    fn loadTlsOptions(c: *Client) !transport.TlsOptions {
        const ca = try c.loadCa();
        if (c.cfg.ssl_keystore_location) |path| {
            if (c.tls_identity == null)
                c.tls_identity = transport.TlsIdentity.load(c.io, c.alloc, path, c.cfg.ssl_keystore_key) catch |err| {
                    c.setErrKind(.auth, null, "cannot load TLS client credentials (check ssl.keystore.location and ssl.keystore.key): {s}", .{@errorName(err)});
                    return error.TlsClientIdentityLoadFailed;
                };
        }
        return .{ .ca = ca, .identity = if (c.tls_identity) |*identity| identity else null };
    }

    const ConnectionRole = enum { control, broker, group_coordinator };

    fn connectOne(c: *Client, host: []const u8, port: u16, role: ConnectionRole) !*Conn {
        const cmd_rem = try c.commandRemainingMs();
        const remaining = try c.groupRemainingMs();
        const connect_timeout: ?u64 = if (cmd_rem) |cr|
            if (c.group_deadline != null) @min(cr, remaining) else cr
        else if (c.group_deadline != null)
            remaining
        else
            null;
        const tls_options: ?transport.TlsOptions = if (c.cfg.needsTls())
            try c.loadTlsOptions()
        else
            null;
        const conn = transport.connect(c.io, c.alloc, c.env, host, port, tls_options, connect_timeout) catch |err| {
            switch (err) {
                error.TlsHandshakeAuthFailed => {
                    c.setErrKind(
                        .auth,
                        null,
                        "TLS certificate verification failed for {s}:{d} (check ssl.truststore.location)",
                        .{ host, port },
                    );
                    return error.TlsHandshakeAuthFailed;
                },
                error.TlsFailed => c.setErrKind(.auth, null, "TLS handshake failed for {s}:{d}", .{ host, port }),
                error.TlsClientAuthFailed => {
                    c.setErrKind(.auth, null, "TLS client authentication failed for {s}:{d} (requires TLS 1.3 and a supported client key)", .{ host, port });
                    return error.TlsClientAuthFailed;
                },
                error.ConnectionRefused => c.setErrKind(
                    .unreachable_broker,
                    null,
                    "connection refused by {s}:{d} (is a broker listening there?)",
                    .{ host, port },
                ),
                error.ConnectTimedOut => {
                    if (c.commandDeadlineExpired()) {
                        c.setErrKind(.timeout, null, "timed out connecting to {s}:{d} (command deadline exceeded)", .{ host, port });
                        return error.CommandDeadlineExceeded;
                    }
                    c.setErrKind(
                        .unreachable_broker,
                        null,
                        "cannot reach {s}:{d} (timed out or unreachable; check network/firewall)",
                        .{ host, port },
                    );
                },
                error.HostNotFound => c.setErrKind(.unreachable_broker, null, "cannot resolve host '{s}'", .{host}),
                else => c.setErrKind(.unreachable_broker, null, "cannot connect to {s}:{d}", .{ host, port }),
            }
            return error.AllBootstrapFailed;
        };
        if (c.txn_stop) |flag| {
            if (flag.load(.acquire)) {
                conn.close();
                c.alloc.destroy(conn);
                return error.Interrupted;
            }
            var dl = c.group_deadline orelse std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(15000));
            if (c.command_deadline) |cdl| if (cdl.nanoseconds < dl.nanoseconds) {
                dl = cdl;
            };
            conn.setReadCancellation(flag, dl);
        } else if (c.command_deadline) |cdl| {
            conn.setReadDeadline(cdl);
        }
        c.postConnect(conn, role) catch |err| {
            conn.close();
            c.alloc.destroy(conn);
            if (err == error.WaitHookAborted) return error.WaitHookAborted;
            if (c.txn_stop) |flag| if (flag.load(.acquire)) return error.Interrupted;
            if (err == error.CommandDeadlineExceeded or c.commandDeadlineExpired()) {
                c.setErrKind(.timeout, null, "handshake {s}:{d}: command deadline exceeded", .{ host, port });
                return error.CommandDeadlineExceeded;
            }
            var prev: [512]u8 = undefined;
            const d = c.errDetail();
            const n = @min(d.len, prev.len);
            @memcpy(prev[0..n], d[0..n]);
            const prev_kafka = c.err_kafka_code;
            const kind: ErrorKind = switch (err) {
                error.SaslAuthFailed, error.SaslHandshakeFailed, error.ScramFailed => .auth,
                error.IoTimedOut => .timeout,
                else => if (c.err_kind != .runtime) c.err_kind else .unreachable_broker,
            };
            if (n > 0)
                c.setErrKind(kind, prev_kafka, "handshake {s}:{d}: {s} — {s}", .{ host, port, @errorName(err), prev[0..n] })
            else
                c.setErrKind(kind, prev_kafka, "handshake {s}:{d}: {s}", .{ host, port, @errorName(err) });
            if (kind == .auth) return error.SaslAuthFailed;
            return error.AllBootstrapFailed;
        };
        conn.setReadCancellation(null, null);
        return conn;
    }

    /// Establish the control connection: try each bootstrap server until one
    /// fully connects (TCP + TLS + ApiVersions + SASL).
    pub fn bootstrap(c: *Client) !void {
        var best_err_ctx: [512]u8 = undefined;
        var best_kind: ErrorKind = .unreachable_broker;
        var best_kafka: ?protocol.ErrorCode = null;
        var have_err = false;
        for (c.cfg.bootstrap_servers) |server| {
            if (c.txn_stop) |flag| if (flag.load(.acquire)) return error.Interrupted;
            try c.checkCommandDeadline();
            const addr = parseBootstrapServer(server) catch {
                c.setErrKind(.config, null, "invalid bootstrap server '{s}' (want HOST or HOST:PORT with port 1..65535)", .{server});
                if (!have_err) {
                    @memcpy(&best_err_ctx, &c.err_ctx);
                    best_kind = c.err_kind;
                    best_kafka = c.err_kafka_code;
                    have_err = true;
                }
                continue;
            };
            const conn = c.connectOne(addr.host, addr.port, .control) catch |err| {
                if (err == error.CommandDeadlineExceeded or err == error.Interrupted) return err;
                if (err == error.TlsCaLoadFailed or err == error.TlsClientIdentityLoadFailed) return err;
                const prefer_new = !have_err or
                    ((best_kind == .unreachable_broker or best_kind == .timeout) and
                        (c.err_kind == .auth or c.err_kind == .unauthorized));
                if (prefer_new) {
                    @memcpy(&best_err_ctx, &c.err_ctx);
                    best_kind = c.err_kind;
                    best_kafka = c.err_kafka_code;
                    have_err = true;
                }
                continue;
            };
            c.control = conn;
            c.vlog("bootstrap connected {s}:{d}", .{ addr.host, addr.port });
            return;
        }
        if (have_err) {
            @memcpy(&c.err_ctx, &best_err_ctx);
            c.err_kind = best_kind;
            c.err_kafka_code = best_kafka;
        }
        return error.AllBootstrapFailed;
    }

    pub fn verifyBootstrap(c: *Client) !void {
        c.group_deadline = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(5000));
        defer c.group_deadline = null;
        const tls_options = try c.loadTlsOptions();
        var first_error: ?anyerror = null;
        for (c.cfg.bootstrap_servers) |server| {
            c.verifyEndpoint(tls_options, server) catch |err| {
                if (first_error == null) first_error = err;
                continue;
            };
            return;
        }
        return first_error orelse error.InvalidBootstrapServer;
    }

    fn verifyEndpoint(c: *Client, tls_options: transport.TlsOptions, server: []const u8) !void {
        const addr = try parseBootstrapServer(server);
        const conn = try transport.connect(c.io, c.alloc, c.env, addr.host, addr.port, tls_options, try c.groupRemainingMs());
        defer c.alloc.destroy(conn);
        defer conn.close();
        conn.debug = false;
        conn.setReadDeadline(c.group_deadline);
        try c.postConnect(conn, .control);
    }

    /// Negotiate APIs before SASL on every fresh connection.
    fn postConnect(c: *Client, conn: *Conn, role: ConnectionRole) !void {
        var versions = try c.apiVersions(conn);
        defer versions.ranges.deinit(c.alloc);
        const ranges = &versions.ranges;
        conn.fetch_by_id = preferredVersion(ranges.get(protocol.api_key.fetch), 13, 13) != null;
        conn.epoch_lookup = preferredVersion(ranges.get(protocol.api_key.offset_for_leader_epoch), 4, 4) != null;
        if (c.cfg.needsSasl()) {
            const auth = preferredVersion(ranges.get(protocol.api_key.sasl_authenticate), 1, protocol.version.sasl_authenticate);
            const handshake = ranges.get(protocol.api_key.sasl_handshake);
            if (auth != null and preferredVersion(handshake, 1, protocol.version.sasl_handshake) != null) {
                try c.saslAuth(conn, 1, auth);
            } else if (preferredVersion(handshake, 0, 0) != null) {
                try c.saslAuth(conn, 0, null);
            } else {
                c.setErr("broker does not support a compatible SASL handshake and token exchange", .{});
                return error.SaslHandshakeFailed;
            }
        }
        if (role == .group_coordinator) {
            // These APIs are only sent to the coordinator. Retain the control
            // broker's FindCoordinator range for subsequent rediscovery.
            const keys = protocol.api_key;
            try c.api_ranges.ensureUnusedCapacity(c.alloc, 3);
            for ([_]i16{ keys.offset_fetch, keys.describe_groups, keys.consumer_group_describe }) |key| {
                if (ranges.get(key)) |range| {
                    c.api_ranges.putAssumeCapacity(key, range);
                } else {
                    _ = c.api_ranges.remove(key);
                }
            }
            return;
        }
        std.mem.swap(@TypeOf(c.api_ranges), ranges, &c.api_ranges);
        errdefer std.mem.swap(@TypeOf(c.api_ranges), ranges, &c.api_ranges);
        try c.requireVersion(protocol.api_key.metadata, protocol.version.metadata, "Metadata");
        // ListOffsets is optional and must be checked on the actual leader.
        conn.list_offsets_supported = c.checkVersion(protocol.api_key.list_offsets, protocol.version.list_offsets);
        if (role == .control or c.operation == .produce or c.operation == .consume)
            try c.requireCommandApis();
        // A fetch leader's capabilities must never gate coordinator requests.
        if (role == .broker) {
            std.mem.swap(@TypeOf(c.api_ranges), ranges, &c.api_ranges);
        } else {
            c.txn_version_max = versions.txn_version_max;
        }
    }

    fn requireCommandApis(c: *Client) !void {
        const keys = protocol.api_key;
        const versions = protocol.version;
        switch (c.operation) {
            .metadata => {},
            .produce => try c.requireVersion(keys.produce, versions.produce, "Produce"),
            .consume => try c.requireVersion(keys.fetch, versions.fetch, "Fetch"),
            .list_groups => try c.requireVersion(keys.list_groups, versions.list_groups, "ListGroups"),
            .describe_group => try c.requireVersion(keys.find_coordinator, versions.find_coordinator, "FindCoordinator"),
            .create => try c.requireVersion(keys.create_topics, versions.create_topics, "CreateTopics"),
            .delete => try c.requireVersion(keys.delete_topics, versions.delete_topics, "DeleteTopics"),
            .update => |updates| {
                if (updates.partitions) try c.requireVersion(keys.create_partitions, versions.create_partitions, "CreatePartitions");
                if (updates.configs) try c.requireVersion(keys.incremental_alter_configs, versions.incremental_alter_configs, "IncrementalAlterConfigs");
            },
        }
    }

    const Resp = transport.Response;

    fn sendRequest(
        c: *Client,
        conn: *Conn,
        key: i16,
        ver: i16,
        ctx: anytype,
        comptime body_fn: fn (*Encoder, @TypeOf(ctx)) protocol.ProtoError!void,
    ) !Resp {
        return c.sendRequestAlloc(c.alloc, conn, key, ver, ctx, body_fn);
    }

    pub fn sendRequestAlloc(
        c: *Client,
        alloc: std.mem.Allocator,
        conn: *Conn,
        key: i16,
        ver: i16,
        ctx: anytype,
        comptime body_fn: fn (*Encoder, @TypeOf(ctx)) protocol.ProtoError!void,
    ) !Resp {
        try c.renewSasl(conn);
        return c.sendRequestWire(alloc, conn, key, ver, ctx, body_fn);
    }

    fn sendRequestWire(
        c: *Client,
        alloc: std.mem.Allocator,
        conn: *Conn,
        key: i16,
        ver: i16,
        ctx: anytype,
        comptime body_fn: fn (*Encoder, @TypeOf(ctx)) protocol.ProtoError!void,
    ) !Resp {
        const server_wait: u64 = switch (key) {
            protocol.api_key.create_topics, protocol.api_key.delete_topics, protocol.api_key.create_partitions => 30000,
            else => if (comptime @typeInfo(@TypeOf(ctx)) == .@"struct" and @hasField(@TypeOf(ctx), "max_wait_ms")) ctx.max_wait_ms else 0,
        };
        const timeout = switch (key) {
            protocol.api_key.join_group, protocol.api_key.sync_group => try c.groupRemainingMs(),
            else => try c.requestTimeoutMs(server_wait),
        };
        transport.setTimeout(conn, timeout);
        var e = Encoder.init(alloc);
        defer e.deinit();
        const flexible = key != protocol.api_key.sasl_handshake and
            !(key == protocol.api_key.sasl_authenticate and ver < 2);
        const resp_tags = flexible and key != protocol.api_key.api_versions;
        try protocol.encodeRequest(&e, key, ver, flexible, c.cfg.client_id, ctx, body_fn);
        const fetch_idle_deadline: ?std.Io.Timestamp = if (comptime @typeInfo(@TypeOf(ctx)) == .@"struct" and @hasField(@TypeOf(ctx), "fetch_idle_deadline"))
            ctx.fetch_idle_deadline
        else
            null;
        if (fetch_idle_deadline) |deadline| {
            if (std.Io.Timestamp.now(c.io, .awake).nanoseconds >= deadline.nanoseconds) return error.FetchIdleExpired;
        }
        return c.exchangeRequest(conn, alloc, key, e.written(), timeout, resp_tags, fetch_idle_deadline);
    }

    noinline fn exchangeRequest(c: *Client, conn: *Conn, alloc: std.mem.Allocator, key: i16, request: []const u8, timeout: u64, resp_tags: bool, fetch_idle_deadline: ?std.Io.Timestamp) !Resp {
        try transport.send(conn, request);
        const on_control = c.control != null and conn == c.control.?;
        const prev_control_busy = c.control_busy;
        if (on_control) c.control_busy = true;
        defer if (on_control) {
            c.control_busy = prev_control_busy;
        };
        const active_hook: ?transport.WaitHook =
            if (c.wait_hook != null and key != protocol.api_key.consumer_group_heartbeat and key != protocol.api_key.heartbeat and key != protocol.api_key.find_coordinator and
            key != protocol.api_key.api_versions and key != protocol.api_key.sasl_handshake and key != protocol.api_key.sasl_authenticate)
                c.wait_hook
            else
                null;
        const prev_hook = conn.net_reader.wait_hook;
        const prev_cancel = conn.net_reader.cancellation;
        if (active_hook) |hook| conn.net_reader.wait_hook = hook;
        var idle_cancel = false;
        var cmd_cancel = false;
        if (active_hook != null or c.group_deadline != null or c.command_deadline != null or fetch_idle_deadline != null) {
            var dl = c.group_deadline orelse std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(@intCast(timeout)));
            if (c.command_deadline) |cdl| if (cdl.nanoseconds <= dl.nanoseconds) {
                dl = cdl;
                cmd_cancel = true;
            };
            if (prev_cancel) |pc| if (pc.deadline.nanoseconds < dl.nanoseconds) {
                dl = pc.deadline;
                cmd_cancel = false;
            };
            if (fetch_idle_deadline) |deadline| if (deadline.nanoseconds <= dl.nanoseconds) {
                dl = deadline;
                idle_cancel = true;
                cmd_cancel = false;
            };
            const stop = if (prev_cancel) |pc| pc.stop else null;
            conn.setReadCancellation(stop, dl);
        }
        defer {
            conn.net_reader.wait_hook = prev_hook;
            conn.net_reader.cancellation = prev_cancel;
        }
        return transport.recv(conn, alloc, protocol.lastCorrelationId(), resp_tags) catch |err| {
            if (err == error.IoTimedOut and (cmd_cancel or c.commandDeadlineExpired())) {
                c.setErrKind(.timeout, null, "command deadline exceeded", .{});
                return error.CommandDeadlineExceeded;
            }
            if (idle_cancel and err == error.IoTimedOut) return error.FetchIdleExpired;
            return err;
        };
    }

    fn requestTimeoutMs(c: *Client, server_wait_ms: u64) !u64 {
        var timeout = @max(c.cfg.request_timeout_ms, server_wait_ms +| 1000);
        if (try c.commandRemainingMs()) |cmd_rem| {
            timeout = @min(timeout, cmd_rem);
        }
        if (c.group_deadline == null) return timeout;
        const remaining = try c.groupRemainingMs();
        if (remaining <= server_wait_ms) return error.GroupDeadlineExceeded;
        return @min(remaining, timeout);
    }

    // -- ApiVersions ---------------------------------------------------------

    fn apiVersions(c: *Client, conn: *Conn) !ApiVersions {
        const Ctx = struct {};
        const body = struct {
            fn f(e: *Encoder, _: Ctx) protocol.ProtoError!void {
                try e.compactString("kite");
                try e.compactString(cli.version);
                try e.tagBuffer();
            }
        }.f;
        const resp = try c.sendRequestWire(c.alloc, conn, protocol.api_key.api_versions, protocol.version.api_versions, Ctx{}, body);
        defer c.alloc.free(resp.frame);
        return c.parseApiVersions(resp.body);
    }

    fn parseApiVersions(c: *Client, body: []const u8) !ApiVersions {
        var d = Decoder.init(body);
        const err_code = try d.i16v();
        if (err_code != 0) {
            c.setErr("ApiVersions: {s}", .{protocol.ErrorCode.name(@fromBackingInt(@intCast(err_code)))});
            return error.MalformedResponse;
        }
        const n = try d.compactArrayLen();
        if (n < 0) return error.MalformedResponse;
        var versions: ApiVersions = .{};
        errdefer versions.ranges.deinit(c.alloc);
        var i: i64 = 0;
        while (i < n) : (i += 1) {
            const k = try d.i16v();
            const mn = try d.i16v();
            const mx = try d.i16v();
            try d.tagBuffer();
            try versions.ranges.put(c.alloc, k, .{ .min = mn, .max = mx });
        }
        _ = try d.i32v(); // throttle_time_ms
        var tags = try d.uvarint();
        var finalized_epoch: i64 = -1;
        while (tags > 0) : (tags -= 1) {
            const tag = try d.uvarint();
            const size = std.math.cast(usize, try d.uvarint()) orelse return error.Overflow;
            const start = d.pos;
            try d.skip(size);
            var field = Decoder.init(d.data[start..d.pos]);
            switch (tag) {
                1 => finalized_epoch = try field.i64v(), // FinalizedFeaturesEpoch
                2 => { // FinalizedFeatures
                    var count = try field.compactArrayLen();
                    if (count < 0) return error.MalformedResponse;
                    while (count > 0) : (count -= 1) {
                        const name = (try field.compactString()) orelse return error.MalformedResponse;
                        const max = try field.i16v();
                        _ = try field.i16v(); // min_version_level
                        try field.tagBuffer();
                        if (std.mem.eql(u8, name, "transaction.version")) versions.txn_version_max = max;
                    }
                },
                else => continue,
            }
            if (field.pos != field.data.len) return error.MalformedResponse;
        }
        if (finalized_epoch < 0) versions.txn_version_max = 0;
        return versions;
    }

    pub fn checkVersion(c: *Client, key: i16, want: i16) bool {
        return preferredVersion(c.api_ranges.get(key), want, want) != null;
    }

    fn preferredVersion(range: ?ApiRange, min: i16, max: i16) ?i16 {
        const r = range orelse return null;
        const upper = @min(max, r.max);
        return if (upper >= @max(min, r.min)) upper else null;
    }

    // -- SASL ----------------------------------------------------------------

    fn saslRenewalDue(c: *Client, conn: *const Conn) bool {
        const renewal = conn.sasl_renewal orelse return false;
        return !conn.closed and std.Io.Timestamp.now(c.io, .awake).nanoseconds >= renewal.due.nanoseconds;
    }

    fn renewSasl(c: *Client, conn: *Conn) !void {
        if (!c.saslRenewalDue(conn)) return;
        errdefer conn.close();
        if (conn.sasl_renewal.?.not_before) |not_before| {
            if (c.group_deadline) |deadline| {
                if (deadline.nanoseconds <= not_before.nanoseconds) return error.GroupDeadlineExceeded;
            }
            // Kafka accepts a renewal handshake even after session expiration.
            try not_before.withClock(.awake).wait(c.io);
        }
        try c.saslAuth(conn, 1, conn.sasl_auth_version.?);
    }

    fn saslRenewalSchedule(handshake_received: std.Io.Timestamp, lifetime_ms: i64, reauthenticating: bool) ?Conn.SaslRenewal {
        if (lifetime_ms <= 0) return null;
        const half = @max(1, @divTrunc(lifetime_ms, 2));
        const min_interval_ms = 1000;
        if (!reauthenticating or half >= min_interval_ms) {
            return .{ .due = handshake_received.addDuration(.fromMilliseconds(half)) };
        }
        // Measure from receipt of the handshake reply so the broker's one-second
        // minimum between reauthentications has elapsed before the next handshake.
        const earliest = handshake_received.addDuration(.fromMilliseconds(min_interval_ms));
        const renew_by = lifetime_ms - @divTrunc(lifetime_ms, 10);
        if (renew_by >= min_interval_ms) return .{ .due = earliest };
        return .{ .due = handshake_received.addDuration(.fromMilliseconds(renew_by)), .not_before = earliest };
    }

    fn saslAuth(c: *Client, conn: *Conn, handshake_version: i16, auth_version: ?i16) !void {
        const mech = config.mechName(c.cfg.sasl_mechanism.?);

        const hs = struct {
            fn f(e: *Encoder, m: []const u8) protocol.ProtoError!void {
                try e.string(m);
            }
        }.f;
        const resp = try c.sendRequestWire(c.alloc, conn, protocol.api_key.sasl_handshake, handshake_version, mech, hs);
        defer c.alloc.free(resp.frame);
        var d = Decoder.init(resp.body);
        const err_code = try d.i16v();
        if (err_code != 0) {
            const ec: protocol.ErrorCode = @fromBackingInt(@intCast(err_code));
            c.setErrKind(.auth, ec, "SaslHandshake mechanism={s}: {s}", .{ mech, ec.name() });
            return error.SaslHandshakeFailed;
        }

        const handshake_received = std.Io.Timestamp.now(c.io, .awake);
        const lifetime_ms = switch (c.cfg.sasl_mechanism.?) {
            .plain => try c.saslPlain(conn, auth_version),
            .scram_sha_256 => try c.saslScram(conn, auth_version, .sha256),
            .scram_sha_512 => try c.saslScram(conn, auth_version, .sha512),
            .oauthbearer => try c.saslOauthBearer(conn, auth_version),
        };
        conn.sasl_renewal = saslRenewalSchedule(handshake_received, lifetime_ms, conn.sasl_auth_version != null);
        conn.sasl_auth_version = auth_version;
    }

    const SaslReply = struct {
        frame: []u8,
        auth_bytes: []const u8,
        err_code: i16,
        err_msg: ?[]const u8,
        lifetime_ms: i64 = 0,
    };

    /// One SaslAuthenticate round. Caller frees `reply.frame` after consuming
    /// auth_bytes / err_msg (both slice into it).
    fn saslToken(c: *Client, conn: *Conn, auth_version: ?i16, token: []const u8) !SaslReply {
        const ver = auth_version orelse {
            try transport.sendSaslToken(conn, token);
            const frame = try transport.recvSaslToken(conn, c.alloc);
            return .{ .frame = frame, .auth_bytes = frame, .err_code = 0, .err_msg = null };
        };
        const Token = struct { ver: i16, bytes: []const u8 };
        const body = struct {
            fn f(e: *Encoder, t: Token) protocol.ProtoError!void {
                if (t.ver >= 2) {
                    try e.compactBytes(t.bytes);
                    try e.tagBuffer();
                } else {
                    try e.i32v(std.math.cast(i32, t.bytes.len) orelse return error.Overflow);
                    try e.raw(t.bytes);
                }
            }
        }.f;
        const resp = try c.sendRequestWire(c.alloc, conn, protocol.api_key.sasl_authenticate, ver, Token{ .ver = ver, .bytes = token }, body);
        errdefer c.alloc.free(resp.frame);
        var d = Decoder.init(resp.body);
        const code = try d.i16v();
        const msg = if (ver >= 2) try d.compactString() else blk: {
            const n = try d.i16v();
            if (n == -1) break :blk null;
            if (n < 0) return error.MalformedResponse;
            const start = d.pos;
            try d.skip(@intCast(n));
            break :blk d.data[start..d.pos];
        };
        const auth_bytes = if (ver >= 2) (try d.compactBytes()) orelse "" else blk: {
            const n = try d.i32v();
            if (n < 0) return error.MalformedResponse;
            const start = d.pos;
            try d.skip(@intCast(n));
            break :blk d.data[start..d.pos];
        };
        const lifetime_ms = try d.i64v();
        if (ver >= 2) try d.tagBuffer();
        return .{ .frame = resp.frame, .auth_bytes = auth_bytes, .err_code = code, .err_msg = msg, .lifetime_ms = lifetime_ms };
    }

    fn saslPlain(c: *Client, conn: *Conn, auth_version: ?i16) !i64 {
        const user = c.cfg.sasl_username.?;
        const pass = c.cfg.sasl_password.?;
        const token = try std.fmt.allocPrint(c.alloc, "\x00{s}\x00{s}", .{ user, pass });
        defer c.alloc.free(token);
        const r = try c.saslToken(conn, auth_version, token);
        defer c.alloc.free(r.frame);
        if (r.err_code != 0) {
            const ec: protocol.ErrorCode = @fromBackingInt(@intCast(r.err_code));
            c.setErrKind(.auth, ec, "SASL PLAIN auth failed: {s}", .{r.err_msg orelse ec.name()});
            return error.SaslAuthFailed;
        }
        return r.lifetime_ms;
    }

    fn saslOauthBearer(c: *Client, conn: *Conn, auth_version: ?i16) !i64 {
        const bearer = c.cfg.sasl_oauthbearer_token.?;
        const token = try std.fmt.allocPrint(c.alloc, "n,,\x01auth=Bearer {s}\x01\x01", .{bearer});
        defer {
            std.crypto.secureZero(u8, token);
            c.alloc.free(token);
        }
        const r = try c.saslToken(conn, auth_version, token);
        defer c.alloc.free(r.frame);
        if (r.err_code != 0) {
            return c.oauthBearerFailure(bearer, r.err_msg orelse protocol.ErrorCode.name(@fromBackingInt(@intCast(r.err_code))));
        }
        if (r.auth_bytes.len != 0) {
            const ack = c.saslToken(conn, auth_version, "\x01") catch null;
            if (ack) |reply| c.alloc.free(reply.frame);
            return c.oauthBearerFailure(bearer, r.auth_bytes);
        }
        return r.lifetime_ms;
    }

    fn oauthBearerFailure(c: *Client, bearer: []const u8, detail: []const u8) error{SaslAuthFailed} {
        c.err_kind = .auth;
        c.err_kafka_code = .sasl_authentication_failed;
        const safe_detail = if (std.mem.indexOf(u8, detail, bearer) == null) detail else "<redacted>";
        var out = std.Io.Writer.fixed(c.err_ctx[0 .. c.err_ctx.len - 1]);
        out.print("SASL OAUTHBEARER auth failed: {f}", .{term.escaped(safe_detail)}) catch {};
        c.err_ctx[out.end] = 0;
        return error.SaslAuthFailed;
    }

    fn saslScram(c: *Client, conn: *Conn, auth_version: ?i16, comptime sha: scram.Sha) !i64 {
        const S = scram.Scram(sha);
        const first = try S.clientFirst(c.io, c.alloc, c.cfg.sasl_username.?);
        defer c.alloc.free(first.msg);
        defer c.alloc.free(first.state.client_first_bare);
        var st = first.state;

        const r = try c.saslToken(conn, auth_version, first.msg);
        defer c.alloc.free(r.frame);
        if (r.err_code != 0) {
            const ec: protocol.ErrorCode = @fromBackingInt(@intCast(r.err_code));
            c.setErrKind(.auth, ec, "SCRAM client-first rejected: {s}", .{r.err_msg orelse ec.name()});
            return error.SaslAuthFailed;
        }

        const final_msg = st.serverFirst(c.alloc, r.auth_bytes, c.cfg.sasl_password.?) catch |err| {
            switch (err) {
                error.IterationsTooLow => c.setErrKind(.auth, null, "SCRAM server iteration count is below the minimum of {d}", .{scram.min_iterations}),
                else => c.setErrKind(.auth, null, "SCRAM server-first parse failed", .{}),
            }
            return error.ScramFailed;
        };
        defer c.alloc.free(final_msg);

        const r2 = try c.saslToken(conn, auth_version, final_msg);
        defer c.alloc.free(r2.frame);
        if (r2.err_code != 0) {
            const ec: protocol.ErrorCode = @fromBackingInt(@intCast(r2.err_code));
            c.setErrKind(.auth, ec, "SCRAM client-final rejected: {s}", .{r2.err_msg orelse ec.name()});
            return error.SaslAuthFailed;
        }
        st.serverFinal(r2.auth_bytes) catch {
            c.setErrKind(.auth, null, "SCRAM server signature verification failed", .{});
            return error.SaslAuthFailed;
        };
        return r2.lifetime_ms;
    }

    // -- Metadata ------------------------------------------------------------

    /// Fetch metadata for `topic` over the control connection; refreshes the
    /// broker map and the topic's partition->leader table.
    pub fn refreshMetadata(c: *Client, topic: []const u8) !void {
        return c.refreshMetadataWithAutoCreate(topic, false);
    }

    pub fn refreshMetadataWithAutoCreate(c: *Client, topic: []const u8, allow_auto_topic_creation: bool) !void {
        const resp = try c.metadataRequest(.{ .topic = topic, .allow_auto_topic_creation = allow_auto_topic_creation });
        defer c.alloc.free(resp.frame);

        var d = Decoder.init(resp.body);
        _ = try d.i32v(); // throttle
        try c.decodeBrokers(&d);
        _ = try d.compactString(); // cluster id
        c.controller_id = try d.i32v();

        if (try d.compactArrayLen() != 1) return error.MalformedResponse;
        const terr: protocol.ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
        const name = (try d.compactString()) orelse return error.MalformedResponse;
        if (!std.mem.eql(u8, name, topic)) return error.MalformedResponse;
        if (terr != .none) {
            c.setErrKind(ErrorKind.fromKafkaCode(terr), terr, "metadata for topic '{s}': {s}", .{ topic, terr.name() });
            return switch (terr) {
                .unknown_topic_or_partition => error.TopicNotFound,
                .topic_authorization_failed => error.TopicAuthorizationFailed,
                else => if (terr.retriable()) error.MetadataUnavailable else error.MetadataFailed,
            };
        }
        if (d.data.len - d.pos < 16) return error.Truncated;
        const topic_id = d.data[d.pos..][0..16].*;
        try d.skip(16);
        _ = try d.boolean(); // is_internal
        const nparts = try d.compactArrayLen();
        if (nparts <= 0) {
            c.setErr("topic '{s}' has no partitions", .{topic});
            return error.MetadataFailed;
        }
        var partitions: std.ArrayListUnmanaged(Partition) = .empty;
        defer partitions.deinit(c.alloc);
        var p: i64 = 0;
        while (p < nparts) : (p += 1) {
            const part_error = try d.i16v();
            const pidx = try d.i32v();
            const leader = try d.i32v();
            const epoch = try d.i32v();
            try d.skipCompactI32Array(); // replicas
            try d.skipCompactI32Array(); // isr
            try d.skipCompactI32Array(); // offline replicas
            try d.tagBuffer();
            try partitions.append(c.alloc, .{ .index = pidx, .leader = if (part_error == 0) leader else -1, .epoch = epoch });
        }
        _ = try d.i32v(); // topic_authorized_operations
        try d.tagBuffer();
        try d.tagBuffer();
        std.mem.swap(std.ArrayListUnmanaged(Partition), &c.partitions, &partitions);
        c.topic_id = topic_id;
        if (c.routing_partitions) |count| {
            if (c.partitionCount() > count) {
                std.debug.print("kite: topic '{s}' grew to {d} partitions, keeping the original {d} for this stream. Restart producers together to use new partitions.\n", .{ topic, c.partitionCount(), count });
                c.routing_partitions = null;
            }
        }
        c.vlog("metadata: topic '{s}' has {d} partition(s)", .{ topic, c.partitions.items.len });
    }

    pub fn partitionCount(c: *const Client) usize {
        return c.partitions.items.len;
    }

    fn brokerNodeAt(c: *Client, idx: usize) ?i32 {
        const count = c.brokers.count();
        if (count == 0) return null;
        const target = idx % count;
        var it = c.brokers.keyIterator();
        var i: usize = 0;
        while (it.next()) |node| : (i += 1) {
            if (i == target) return node.*;
        }
        return null;
    }

    fn candidateDeadline(c: *const Client, remaining_candidates: usize) ?std.Io.Timestamp {
        const dl = c.group_deadline orelse return null;
        if (remaining_candidates <= 1) return dl;
        const now = std.Io.Timestamp.now(c.io, .awake);
        const rem = now.durationTo(dl).toMilliseconds();
        if (rem <= 0) return dl;
        const share: u64 = @max(@as(u64, 150), @as(u64, @intCast(rem)) / remaining_candidates);
        const cap = @min(@as(u64, @intCast(rem)), share);
        return now.addDuration(.fromMilliseconds(@intCast(cap)));
    }

    pub fn findCoordinator(c: *Client, group: []const u8) !i32 {
        if (c.coordinator_group) |cached| {
            if (std.mem.eql(u8, cached, group) and c.coordinator_node >= 0) return c.coordinator_node;
        }
        try c.requireVersion(protocol.api_key.find_coordinator, protocol.version.find_coordinator, "FindCoordinator");
        var retry: Retry = .{};
        var tried_control: usize = 0;
        while (true) {
            const resp = if (c.control_busy) blk: {
                const count = c.brokers.count();
                if (count == 0) return error.MetadataFailed;
                var tried: usize = 0;
                var last_err: anyerror = error.MetadataFailed;
                while (tried < count) : (tried += 1) {
                    const node = c.brokerNodeAt(c.coordinator_discovery_cursor) orelse break;
                    c.coordinator_discovery_cursor +%= 1;
                    const prev_deadline = c.group_deadline;
                    c.group_deadline = c.candidateDeadline(count - tried);
                    defer c.group_deadline = prev_deadline;
                    const conn = c.connFor(node, connKey(node, 0xFFFF_FFFC)) catch |err| {
                        c.dropConn(connKey(node, 0xFFFF_FFFC));
                        last_err = err;
                        continue;
                    };
                    if (c.sendRequest(conn, protocol.api_key.find_coordinator, protocol.version.find_coordinator, group, protocol.findCoordinatorRequest)) |r| {
                        break :blk r;
                    } else |err| {
                        c.dropConn(connKey(node, 0xFFFF_FFFC));
                        last_err = err;
                        continue;
                    }
                }
                if (try retry.pauseOrAbort(c)) continue;
                _ = try c.groupRemainingMs();
                return last_err;
            } else blk: {
                const count = c.brokers.count();
                const rem_candidates = if (count > tried_control) count - tried_control else 1;
                const prev_deadline = c.group_deadline;
                c.group_deadline = c.candidateDeadline(rem_candidates);
                const attempt: anyerror!Resp = inner: {
                    defer c.group_deadline = prev_deadline;
                    if (c.control == null) {
                        const skipped = c.reconnectControlAt(c.coordinator_discovery_cursor) catch |err| break :inner err;
                        if (skipped > 0) {
                            tried_control += skipped;
                            c.coordinator_discovery_cursor +%= skipped;
                            c.group_deadline = prev_deadline;
                            const send_rem = if (count > tried_control) count - tried_control else 1;
                            c.group_deadline = c.candidateDeadline(send_rem);
                        }
                    }
                    break :inner c.sendRequest(c.control.?, protocol.api_key.find_coordinator, protocol.version.find_coordinator, group, protocol.findCoordinatorRequest);
                };
                break :blk attempt catch |err| {
                    c.dropControl();
                    c.coordinator_discovery_cursor +%= 1;
                    tried_control += 1;
                    if (count > 1 and tried_control < count) {
                        if (c.groupRemainingMs()) |_| continue else |_| {}
                    }
                    tried_control = 0;
                    if (try retry.pauseOrAbort(c)) continue;
                    _ = try c.groupRemainingMs();
                    return err;
                };
            };
            defer c.alloc.free(resp.frame);
            var d = Decoder.init(resp.body);
            const coord = try protocol.coordinatorResponse(&d);
            if (isCoordinatorError(coord.code) and try retry.pauseOrAbort(c)) continue;
            _ = try c.groupRemainingMs();
            try c.groupResult(coord.code);
            if (coord.node < 0 or coord.host.len == 0 or coord.port < 1 or coord.port > 65535) return error.MalformedResponse;
            const name = try c.alloc.dupe(u8, group);
            errdefer c.alloc.free(name);
            const host = try c.alloc.dupe(u8, coord.host);
            errdefer c.alloc.free(host);
            const entry = try c.brokers.getOrPut(c.alloc, coord.node);
            if (entry.found_existing) c.alloc.free(entry.value_ptr.host);
            entry.value_ptr.* = .{ .host = host, .port = @intCast(coord.port) };
            if (c.coordinator_group) |old| c.alloc.free(old);
            c.coordinator_group = name;
            c.coordinator_node = coord.node;
            return coord.node;
        }
    }

    pub fn groupRemainingMs(c: *Client) !u64 {
        const deadline = c.group_deadline orelse return 15000;
        const remaining = std.Io.Timestamp.now(c.io, .awake).durationTo(deadline).toMilliseconds();
        if (remaining <= 0) return error.GroupDeadlineExceeded;
        return @intCast(remaining);
    }

    pub fn isCoordinatorError(code: protocol.ErrorCode) bool {
        return code == .not_coordinator or code == .coordinator_not_available or code == .group_load_in_progress;
    }

    pub fn groupResult(c: *Client, code: protocol.ErrorCode) !void {
        if (code == .none) return;
        c.setErrKind(ErrorKind.fromKafkaCode(code), code, "consumer group: {s}", .{code.name()});
        if (code == .fenced_member_epoch) return error.FencedMemberEpoch;
        if (code == .unknown_member_id) return error.UnknownMemberId;
        if (code == .illegal_generation) return error.IllegalGeneration;
        if (code == .rebalance_in_progress) return error.RebalanceInProgress;
        if (code == .fenced_instance_id) return error.FencedInstanceId;
        if (code == .stale_member_epoch) return error.StaleMemberEpoch;
        if (code == .group_id_not_found) return error.GroupNotFound;
        return error.GroupFailed;
    }

    pub fn invalidateCoordinator(c: *Client) void {
        if (c.coordinator_node >= 0) {
            c.dropConn(connKey(c.coordinator_node, 0xFFFF_FFFE));
            c.dropConn(connKey(c.coordinator_node, 0xFFFF_FFFD));
        }
        c.coordinator_node = -1;
    }

    const GroupResp = struct {
        resp: Resp,
        node: i32,
    };

    fn invalidateCoordinatorEndpoint(c: *Client, node: i32, slot: u32) void {
        if (node >= 0) c.dropConn(connKey(node, slot));
        if (c.coordinator_node == node) c.coordinator_node = -1;
    }

    pub fn groupRequest(c: *Client, alloc: std.mem.Allocator, group: []const u8, key: i16, ver: i16, api: []const u8, ctx: anytype, comptime encode: fn (*Encoder, @TypeOf(ctx)) protocol.ProtoError!void) !GroupResp {
        if (c.operation != .describe_group) try c.requireVersion(key, ver, api);
        const slot: u32 = if (key == protocol.api_key.consumer_group_heartbeat or key == protocol.api_key.heartbeat) 0xFFFF_FFFD else 0xFFFF_FFFE;
        var retry: Retry = .{};
        var request = ctx;
        while (true) {
            const node = try c.findCoordinator(group);
            const conn = c.connFor(node, connKey(node, slot)) catch |err| {
                c.invalidateCoordinatorEndpoint(node, slot);
                if (comptime @TypeOf(ctx) == protocol.Heartbeat) request = request.forRetry();
                if (try retry.pauseOrAbort(c)) continue;
                _ = try c.groupRemainingMs();
                return err;
            };
            if (c.operation == .describe_group) {
                if (key == protocol.api_key.consumer_group_describe and !c.checkVersion(key, ver))
                    return error.ConsumerGroupDescribeUnsupported;
                try c.requireVersion(key, ver, api);
            }
            const resp = c.sendRequestAlloc(alloc, conn, key, ver, request, encode) catch |err| {
                if (err == error.WaitHookAborted) {
                    c.dropConn(connKey(node, slot));
                    return err;
                }
                c.invalidateCoordinatorEndpoint(node, slot);
                if (comptime @TypeOf(ctx) == protocol.Heartbeat) request = request.forRetry();
                if (try retry.pauseOrAbort(c)) continue;
                _ = try c.groupRemainingMs();
                return err;
            };
            return .{ .resp = resp, .node = node };
        }
    }

    pub const InFlightHeartbeat = struct {
        node: i32,
        corr: i32,
        sent: std.Io.Timestamp,
        deadline: std.Io.Timestamp,
        acc: transport.FrameAccumulator = .{},

        pub fn deinit(self: *InFlightHeartbeat, alloc: std.mem.Allocator) void {
            self.acc.deinit(alloc);
        }
    };

    pub fn inFlightHeartbeatFd(c: *Client, inflight: *const InFlightHeartbeat) ?std.posix.socket_t {
        const conn = c.conns.get(connKey(inflight.node, 0xFFFF_FFFD)) orelse return null;
        if (conn.closed) return null;
        return conn.stream.socket.handle;
    }

    pub fn inFlightHeartbeatHasBuffered(c: *Client, inflight: *const InFlightHeartbeat) bool {
        const conn = c.conns.get(connKey(inflight.node, 0xFFFF_FFFD)) orelse return false;
        return transport.hasBuffered(conn);
    }

    pub fn abortInFlightHeartbeat(c: *Client, inflight: *InFlightHeartbeat) void {
        inflight.deinit(c.alloc);
        c.invalidateCoordinatorEndpoint(inflight.node, 0xFFFF_FFFD);
    }

    pub fn startHeartbeat(c: *Client, alloc: std.mem.Allocator, req: protocol.Heartbeat, sent: std.Io.Timestamp, deadline: std.Io.Timestamp) !InFlightHeartbeat {
        try c.requireVersion(protocol.api_key.consumer_group_heartbeat, protocol.version.consumer_group_heartbeat, "ConsumerGroupHeartbeat");
        const prev_deadline = c.group_deadline;
        c.group_deadline = deadline;
        defer c.group_deadline = prev_deadline;
        const node = try c.findCoordinator(req.group);
        const conn = c.connFor(node, connKey(node, 0xFFFF_FFFD)) catch |err| {
            c.invalidateCoordinatorEndpoint(node, 0xFFFF_FFFD);
            return err;
        };
        c.renewSasl(conn) catch |err| {
            c.invalidateCoordinatorEndpoint(node, 0xFFFF_FFFD);
            return err;
        };
        const timeout = try c.requestTimeoutMs(0);
        transport.setTimeout(conn, timeout);
        var e = Encoder.init(alloc);
        defer e.deinit();
        try protocol.encodeRequest(&e, protocol.api_key.consumer_group_heartbeat, protocol.version.consumer_group_heartbeat, true, c.cfg.client_id, req, protocol.heartbeatRequest);
        const corr = protocol.lastCorrelationId();
        transport.send(conn, e.written()) catch |err| {
            c.invalidateCoordinatorEndpoint(node, 0xFFFF_FFFD);
            return err;
        };
        return .{ .node = node, .corr = corr, .sent = sent, .deadline = deadline };
    }

    pub fn pollHeartbeat(c: *Client, alloc: std.mem.Allocator, inflight: *InFlightHeartbeat) !?protocol.HeartbeatResult {
        const conn = c.conns.get(connKey(inflight.node, 0xFFFF_FFFD)) orelse {
            inflight.deinit(c.alloc);
            return error.IoFailed;
        };
        const maybe_resp = inflight.acc.step(conn, c.alloc, inflight.corr, true) catch |err| {
            inflight.deinit(c.alloc);
            c.invalidateCoordinatorEndpoint(inflight.node, 0xFFFF_FFFD);
            return err;
        };
        if (maybe_resp) |resp| {
            defer c.alloc.free(resp.frame);
            var d = Decoder.init(resp.body);
            const result = try protocol.heartbeatResponse(&d, alloc);
            if (isCoordinatorError(result.code)) {
                c.invalidateCoordinatorEndpoint(inflight.node, 0xFFFF_FFFD);
            }
            return result;
        }
        if (std.Io.Timestamp.now(c.io, .awake).nanoseconds >= inflight.deadline.nanoseconds) {
            inflight.deinit(c.alloc);
            c.invalidateCoordinatorEndpoint(inflight.node, 0xFFFF_FFFD);
            return error.GroupDeadlineExceeded;
        }
        return null;
    }

    pub fn heartbeat(c: *Client, alloc: std.mem.Allocator, req: protocol.Heartbeat) !protocol.HeartbeatResult {
        var retry: Retry = .{};
        var request = req;
        while (true) {
            const res = try c.groupRequest(alloc, req.group, protocol.api_key.consumer_group_heartbeat, protocol.version.consumer_group_heartbeat, "ConsumerGroupHeartbeat", request, protocol.heartbeatRequest);
            var d = Decoder.init(res.resp.body);
            const result = try protocol.heartbeatResponse(&d, alloc);
            if (isCoordinatorError(result.code)) {
                c.invalidateCoordinatorEndpoint(res.node, 0xFFFF_FFFD);
                request = request.forRetry();
                if (try retry.pauseOrAbort(c)) continue;
                _ = try c.groupRemainingMs();
            }
            return result;
        }
    }

    fn retryClassicGroup(c: *Client, retry: *Retry, node: i32, slot: u32, code: protocol.ErrorCode) !bool {
        if (!isCoordinatorError(code)) return false;
        c.invalidateCoordinatorEndpoint(node, slot);
        if (try retry.pauseOrAbort(c)) return true;
        _ = try c.groupRemainingMs();
        return false;
    }

    pub fn joinGroup(c: *Client, alloc: std.mem.Allocator, req: protocol.JoinGroup) !protocol.JoinResult {
        var retry: Retry = .{};
        var request = req;
        while (true) {
            const res = try c.groupRequest(alloc, req.group, protocol.api_key.join_group, protocol.version.join_group, "JoinGroup", request, protocol.joinGroupRequest);
            var d = Decoder.init(res.resp.body);
            const result = try protocol.joinGroupResponse(&d, alloc);
            if (try c.retryClassicGroup(&retry, res.node, 0xFFFF_FFFE, result.code)) continue;
            if (result.code == .member_id_required and request.member_id.len == 0 and result.member_id.len != 0) {
                request.member_id = result.member_id;
                continue;
            }
            try c.groupResult(result.code);
            return result;
        }
    }

    pub fn syncGroup(c: *Client, alloc: std.mem.Allocator, req: protocol.SyncGroup) ![]const u8 {
        var retry: Retry = .{};
        while (true) {
            const res = try c.groupRequest(alloc, req.member.group, protocol.api_key.sync_group, protocol.version.sync_group, "SyncGroup", req, protocol.syncGroupRequest);
            var d = Decoder.init(res.resp.body);
            const result = try protocol.syncGroupResponse(&d);
            if (try c.retryClassicGroup(&retry, res.node, 0xFFFF_FFFE, result.code)) continue;
            try c.groupResult(result.code);
            return result.assignment;
        }
    }

    pub fn classicHeartbeat(c: *Client, alloc: std.mem.Allocator, req: protocol.ClassicHeartbeat) !void {
        var retry: Retry = .{};
        while (true) {
            const res = try c.groupRequest(alloc, req.group, protocol.api_key.heartbeat, protocol.version.heartbeat, "Heartbeat", req, protocol.classicHeartbeatRequest);
            var d = Decoder.init(res.resp.body);
            const code = try protocol.classicHeartbeatResponse(&d);
            if (try c.retryClassicGroup(&retry, res.node, 0xFFFF_FFFD, code)) continue;
            return c.groupResult(code);
        }
    }

    pub fn leaveGroup(c: *Client, alloc: std.mem.Allocator, req: protocol.LeaveGroup) !void {
        var retry: Retry = .{};
        while (true) {
            const res = try c.groupRequest(alloc, req.group, protocol.api_key.leave_group, protocol.version.leave_group, "LeaveGroup", req, protocol.leaveGroupRequest);
            var d = Decoder.init(res.resp.body);
            const code = try protocol.leaveGroupResponse(&d);
            if (try c.retryClassicGroup(&retry, res.node, 0xFFFF_FFFE, code)) continue;
            return c.groupResult(code);
        }
    }

    pub fn commitGroupOffsets(c: *Client, alloc: std.mem.Allocator, req: protocol.OffsetCommit) !void {
        var retry: Retry = .{};
        while (true) {
            const res = try c.groupRequest(alloc, req.group, protocol.api_key.offset_commit, protocol.version.offset_commit, "OffsetCommit", req, protocol.offsetCommitRequest);
            var d = Decoder.init(res.resp.body);
            const result = try protocol.offsetCommitResponse(&d, alloc);
            var code: protocol.ErrorCode = .none;
            for (result) |p| {
                if (p.code == .fenced_instance_id) return c.groupResult(p.code);
                if (p.code != .none) code = p.code;
            }
            if (isCoordinatorError(code) or code == .request_timed_out) {
                c.invalidateCoordinatorEndpoint(res.node, 0xFFFF_FFFE);
                if (try retry.pauseOrAbort(c)) continue;
                _ = try c.groupRemainingMs();
            }
            try c.groupResult(code);
            return;
        }
    }

    pub fn listGroups(c: *Client, alloc: std.mem.Allocator, all: bool) ![]protocol.ListedGroup {
        try c.requireVersion(protocol.api_key.list_groups, protocol.version.list_groups, "ListGroups");
        const topics = try c.listTopics();
        for (topics) |t| c.alloc.free(t.name);
        c.alloc.free(topics);
        var groups: std.ArrayList(protocol.ListedGroup) = .empty;
        var answered: usize = 0;
        var nodes = c.brokers.keyIterator();
        while (nodes.next()) |node| {
            const result = c.listGroupsOnNode(alloc, node.*, all) catch |err| {
                c.dropConn(connKey(node.*, 0xFFFF_FFFE));
                std.debug.print("kite: warning: group list broker {d} failed ({s}); results may be incomplete\n", .{ node.*, @errorName(err) });
                continue;
            };
            answered += 1;
            for (result) |g| {
                var duplicate = false;
                for (groups.items) |old| {
                    if (std.mem.eql(u8, old.group, g.group)) duplicate = true;
                }
                if (!duplicate) try groups.append(alloc, g);
            }
        }
        if (answered == 0) return error.GroupFailed;
        std.sort.heap(protocol.ListedGroup, groups.items, {}, struct {
            fn less(_: void, a: protocol.ListedGroup, b: protocol.ListedGroup) bool {
                return std.mem.lessThan(u8, a.group, b.group);
            }
        }.less);
        return groups.toOwnedSlice(alloc);
    }

    fn listGroupsOnNode(c: *Client, alloc: std.mem.Allocator, node: i32, all: bool) ![]protocol.ListedGroup {
        const conn = try c.connFor(node, connKey(node, 0xFFFF_FFFE));
        var retry: Retry = .{};
        while (true) {
            const resp = try c.sendRequestAlloc(alloc, conn, protocol.api_key.list_groups, protocol.version.list_groups, all, protocol.listGroupsRequest);
            var d = Decoder.init(resp.body);
            const result = try protocol.listGroupsResponse(&d, alloc);
            if (isCoordinatorError(result.code) and retry.pause(c)) continue;
            try c.groupResult(result.code);
            return result.groups;
        }
    }

    pub fn describeGroup(c: *Client, alloc: std.mem.Allocator, group: []const u8) !protocol.DescribedGroup {
        if (c.operation == .describe_group or c.checkVersion(protocol.api_key.consumer_group_describe, protocol.version.consumer_group_describe)) {
            if (c.describeGroupOnCoordinator(alloc, group, false)) |result| {
                return result;
            } else |err| switch (err) {
                error.GroupNotFound, error.ConsumerGroupDescribeUnsupported => {},
                else => return err,
            }
        }
        return c.describeGroupOnCoordinator(alloc, group, true);
    }

    fn describeGroupOnCoordinator(c: *Client, alloc: std.mem.Allocator, group: []const u8, comptime classic: bool) !protocol.DescribedGroup {
        const key = if (classic) protocol.api_key.describe_groups else protocol.api_key.consumer_group_describe;
        const ver = if (classic) protocol.version.describe_groups else protocol.version.consumer_group_describe;
        const api = if (classic) "DescribeGroups" else "ConsumerGroupDescribe";
        const decode = if (classic) protocol.describeClassicGroupResponse else protocol.describeGroupResponse;
        var retry: Retry = .{};
        while (true) {
            const res = try c.groupRequest(alloc, group, key, ver, api, group, protocol.describeGroupRequest);
            var d = Decoder.init(res.resp.body);
            const result = try decode(&d, alloc);
            if (!classic and result.code == .unsupported_version) return error.ConsumerGroupDescribeUnsupported;
            if (isCoordinatorError(result.code)) {
                c.invalidateCoordinatorEndpoint(res.node, 0xFFFF_FFFE);
                if (retry.pause(c)) continue;
            }
            try c.groupResult(result.code);
            return result;
        }
    }

    pub fn fetchGroupOffsets(c: *Client, alloc: std.mem.Allocator, req: protocol.OffsetFetch) !protocol.FetchedOffsets {
        var retry: Retry = .{};
        while (true) {
            const res = try c.groupRequest(alloc, req.group, protocol.api_key.offset_fetch, protocol.version.offset_fetch, "OffsetFetch", req, protocol.offsetFetchRequest);
            var d = Decoder.init(res.resp.body);
            const result = try protocol.offsetFetchResponse(&d, alloc);
            var code = result.code;
            for (result.offsets) |p| {
                // GroupSession retries pending partitions while fetching from the stable ones.
                if (req.require_stable and p.code == .unstable_offset_commit) continue;
                if (p.code != .none) code = p.code;
            }
            if (isCoordinatorError(code)) {
                c.invalidateCoordinatorEndpoint(res.node, 0xFFFF_FFFE);
                if (try retry.pauseOrAbort(c)) continue;
            }
            if (code == .unstable_offset_commit and try retry.pauseOrAbort(c)) continue;
            _ = try c.groupRemainingMs();
            try c.groupResult(code);
            return result;
        }
    }

    // -- Topic administration --------------------------------------------------

    /// Fail with AdminFailed when the broker's ApiVersions range does not
    /// cover `key` v`ver`.
    fn requireVersion(c: *Client, key: i16, ver: i16, api_name: []const u8) !void {
        if (c.checkVersion(key, ver)) return;
        const r = c.api_ranges.get(key);
        c.setErr(
            "broker lacks {s} v{d} (api_key {d}, range {d}..{d})",
            .{ api_name, ver, key, if (r) |x| x.min else -1, if (r) |x| x.max else -1 },
        );
        return error.AdminFailed;
    }

    /// Admin requests go to the controller when its node id/address is known
    /// — that is the only broker that can change topics — else to the control
    /// connection. The controller uses a separate slot from Produce.
    fn adminConn(c: *Client) !*Conn {
        const conn = c.control orelse {
            c.setErr("no control connection", .{});
            return error.AdminFailed;
        };
        if (c.controller_id >= 0 and c.brokers.contains(c.controller_id))
            return c.connFor(c.controller_id, connKey(c.controller_id, 0xFFFF_FFFF)) catch conn;
        return conn;
    }

    /// Map a per-topic admin response code: none = ok, the named cases are
    /// the typed errors callers switch on (TopicNotFound records the code),
    /// everything else is AdminFailed with err_ctx "{api} '{topic}': {CODE} ({msg})".
    fn adminResult(c: *Client, api: []const u8, topic: []const u8, code: protocol.ErrorCode, msg: ?[]const u8) !void {
        switch (code) {
            .none => {},
            .topic_already_exists => return error.TopicAlreadyExists,
            .unknown_topic_or_partition, .unknown_topic_id => {
                c.setErr("{s}", .{code.name()});
                return error.TopicNotFound;
            },
            .topic_authorization_failed, .cluster_authorization_failed => return error.TopicAuthorizationFailed,
            else => {
                if (msg) |m| {
                    if (m.len > 0) {
                        c.setErr("{s} '{s}': {s} ({s})", .{ api, topic, code.name(), m });
                        return error.AdminFailed;
                    }
                }
                c.setErr("{s} '{s}': {s}", .{ api, topic, code.name() });
                return error.AdminFailed;
            },
        }
    }

    pub const TopicSpec = struct {
        /// -1 = broker default.
        partitions: i32 = -1,
        /// -1 = broker default.
        replication_factor: i16 = -1,
        configs: []const protocol.ConfigEntry = &.{},
    };

    pub const CreateResult = struct { partitions: i32, replication_factor: i16 };

    /// Create `topic` (CreateTopics v7) and report the partitions/replication
    /// factor the broker picked. A stale controller id gets one retry on the
    /// control connection (NOT_CONTROLLER).
    pub fn createTopic(c: *Client, topic: []const u8, spec: TopicSpec) !CreateResult {
        try c.requireVersion(protocol.api_key.create_topics, protocol.version.create_topics, "CreateTopics");
        const Ctx = struct { t: []const u8, spec: TopicSpec };
        const body = struct {
            fn f(e: *Encoder, ctx: Ctx) protocol.ProtoError!void {
                try e.compactArrayLen(1);
                try e.compactString(ctx.t);
                try e.i32v(ctx.spec.partitions); // -1 = broker default
                try e.i16v(ctx.spec.replication_factor);
                try e.compactArrayLen(0); // assignments
                try e.compactArrayLen(ctx.spec.configs.len);
                for (ctx.spec.configs) |cfg| {
                    try e.compactString(cfg.name);
                    try e.compactString(cfg.value);
                    try e.tagBuffer();
                }
                try e.tagBuffer();
                try e.i32v(30000); // timeout_ms
                try e.boolean(false); // validate_only
                try e.tagBuffer();
            }
        }.f;

        var conn = try c.adminConn();
        var attempt: usize = 0;
        while (attempt < 2) : (attempt += 1) {
            const resp = c.sendRequest(conn, protocol.api_key.create_topics, protocol.version.create_topics, Ctx{ .t = topic, .spec = spec }, body) catch {
                if (attempt == 0 and c.control != null and conn != c.control.?) {
                    c.dropNode(c.controller_id);
                    conn = c.control.?;
                    continue;
                }
                c.setErr("CreateTopics request failed", .{});
                return error.AdminFailed;
            };
            defer c.alloc.free(resp.frame);
            var d = Decoder.init(resp.body);
            _ = try d.i32v(); // throttle
            const n = try d.compactArrayLen();
            if (n < 1) {
                c.setErr("CreateTopics: empty topics array", .{});
                return error.AdminFailed;
            }
            _ = try d.compactString(); // name (we sent exactly one topic)
            try d.skip(16); // topic_id uuid
            const code: protocol.ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
            const msg = try d.compactString();
            const nparts = try d.i32v();
            const rf = try d.i16v();
            switch (code) {
                .not_controller => {
                    // Our controller id was stale or we never learned it;
                    // one retry through the control connection.
                    if (attempt == 0 and c.control != null and conn != c.control.?) {
                        conn = c.control.?;
                        continue;
                    }
                    c.setErr("CreateTopics '{s}': {s}", .{ topic, code.name() });
                    return error.AdminFailed;
                },
                else => {
                    try c.adminResult("CreateTopics", topic, code, msg);
                    c.vlog("CreateTopics '{s}': {s}", .{ topic, code.name() });
                    return .{ .partitions = nparts, .replication_factor = rf };
                },
            }
        }
        unreachable;
    }

    /// One-shot admin request shared by deleteTopic, createPartitions, and
    /// alterTopicConfigs: `key` selects the request layout at runtime so the
    /// encoder and sendRequest instantiate once.
    const AdminReq = struct {
        key: i16,
        ver: i16,
        api: []const u8,
        t: []const u8,
        count: i32 = 0,
        validate_only: bool = false,
        set: []const protocol.ConfigEntry = &.{},
        unset: []const []const u8 = &.{},
    };

    fn adminReqBody(e: *Encoder, r: AdminReq) protocol.ProtoError!void {
        if (r.key == protocol.api_key.delete_topics) {
            try e.compactArrayLen(1);
            try e.compactString(r.t);
            try e.raw(&@as([16]u8, @splat(0))); // topic_id: zero uuid
            try e.tagBuffer();
            try e.i32v(30000); // timeout_ms
            try e.tagBuffer();
        } else if (r.key == protocol.api_key.create_partitions) {
            try e.compactArrayLen(1);
            try e.compactString(r.t);
            try e.i32v(r.count);
            try e.uvarint(0); // assignments: null (broker assigns)
            try e.tagBuffer();
            try e.i32v(30000); // timeout_ms
            try e.boolean(false); // validate_only
            try e.tagBuffer();
        } else { // incremental_alter_configs
            try e.compactArrayLen(1);
            try e.i8v(2); // resource_type: TOPIC
            try e.compactString(r.t);
            try e.compactArrayLen(r.set.len + r.unset.len);
            for (r.set) |cfg| {
                try e.compactString(cfg.name);
                try e.i8v(0); // SET
                try e.compactString(cfg.value);
                try e.tagBuffer();
            }
            for (r.unset) |name| {
                try e.compactString(name);
                try e.i8v(1); // DELETE
                try e.compactString(null);
                try e.tagBuffer();
            }
            try e.tagBuffer();
            try e.boolean(r.validate_only);
            try e.tagBuffer();
        }
    }

    fn adminRequest(c: *Client, r: AdminReq) !void {
        try c.requireVersion(r.key, r.ver, r.api);
        var conn = try c.adminConn();
        var attempt: usize = 0;
        while (attempt < 2) : (attempt += 1) {
            const resp = c.sendRequest(conn, r.key, r.ver, r, adminReqBody) catch {
                if (attempt == 0 and c.control != null and conn != c.control.?) {
                    c.dropNode(c.controller_id);
                    conn = c.control.?;
                    continue;
                }
                c.setErr("{s} request failed", .{r.api});
                return error.AdminFailed;
            };
            defer c.alloc.free(resp.frame);
            var d = Decoder.init(resp.body);
            _ = try d.i32v(); // throttle
            const n = try d.compactArrayLen();
            if (n < 1) {
                c.setErr("{s}: empty results array", .{r.api});
                return error.AdminFailed;
            }
            var code: protocol.ErrorCode = undefined;
            var msg: ?[]const u8 = null;
            if (r.key == protocol.api_key.incremental_alter_configs) {
                code = @fromBackingInt(@intCast(try d.i16v()));
                msg = try d.compactString();
                _ = try d.i8v(); // resource_type
                _ = try d.compactString(); // resource_name
            } else {
                _ = try d.compactString(); // name
                if (r.key == protocol.api_key.delete_topics)
                    try d.skip(16); // topic_id uuid
                code = @fromBackingInt(@intCast(try d.i16v()));
                msg = try d.compactString();
            }
            try d.tagBuffer();
            if (code == .not_controller and attempt == 0 and c.control != null and conn != c.control.?) {
                conn = c.control.?;
                continue;
            }
            // Kafka uses INVALID_PARTITIONS for both equality and attempted
            // shrinkage. Only accept explicit confirmation from the controller.
            if (r.key == protocol.api_key.create_partitions and code == .invalid_partitions) {
                var buf: [64]u8 = undefined;
                const same = std.fmt.bufPrint(&buf, "Topic already has {d} partition(s).", .{r.count}) catch unreachable;
                if (std.mem.eql(u8, msg orelse "", same)) {
                    c.setErr("{s} '{s}': {s} ({s})", .{ r.api, r.t, code.name(), same });
                    return error.PartitionsUnchanged;
                }
            }
            try c.adminResult(r.api, r.t, code, msg);
            return;
        }
    }

    /// Delete one topic (DeleteTopics v6).
    pub fn deleteTopic(c: *Client, topic: []const u8) !void {
        try c.adminRequest(.{
            .key = protocol.api_key.delete_topics,
            .ver = protocol.version.delete_topics,
            .api = "DeleteTopics",
            .t = topic,
        });
    }

    /// Grow `topic` to `count` partitions (CreatePartitions v3). Shrinking is
    /// INVALID_PARTITIONS; the broker's message is passed through in err_ctx.
    pub fn createPartitions(c: *Client, topic: []const u8, count: i32) !void {
        try c.adminRequest(.{
            .key = protocol.api_key.create_partitions,
            .ver = protocol.version.create_partitions,
            .api = "CreatePartitions",
            .t = topic,
            .count = count,
        });
    }

    /// Apply --set/--unset topic configs (IncrementalAlterConfigs v1): one
    /// resource (type TOPIC=2) with one op per entry, SET=0 / DELETE=1.
    pub fn alterTopicConfigs(c: *Client, topic: []const u8, set: []const protocol.ConfigEntry, unset: []const []const u8, validate_only: bool) !void {
        try c.adminRequest(.{
            .key = protocol.api_key.incremental_alter_configs,
            .ver = protocol.version.incremental_alter_configs,
            .api = "IncrementalAlterConfigs",
            .validate_only = validate_only,
            .t = topic,
            .set = set,
            .unset = unset,
        });
    }

    pub const TopicInfo = struct {
        id: [16]u8 = @splat(0),
        name: []const u8,
        partitions: u32,
        replication_factor: u32,
        internal: bool,
    };

    /// A null topic asks for all topics.
    const MetadataReq = struct {
        topic: ?[]const u8,
        allow_auto_topic_creation: bool = false,
    };

    fn metadataBody(e: *Encoder, req: MetadataReq) protocol.ProtoError!void {
        if (req.topic) |name| {
            try e.compactArrayLen(1);
            try e.raw(&@as([16]u8, @splat(0))); // topic_id: zero uuid
            try e.compactString(name);
            try e.tagBuffer();
        } else {
            try e.uvarint(0); // topics: null = all topics
        }
        try e.boolean(req.topic != null and req.allow_auto_topic_creation);
        try e.boolean(false); // include_topic_authorized_operations
        try e.tagBuffer();
    }

    /// Metadata on the control connection, falling back to discovered and
    /// configured addresses until one answers.
    fn metadataRequest(c: *Client, req: MetadataReq) !Resp {
        if (c.control) |conn| {
            if (c.sendRequest(conn, protocol.api_key.metadata, protocol.version.metadata, req, metadataBody)) |resp| {
                return resp;
            } else |err| {
                c.vlog("metadata request failed — reconnecting control connection", .{});
                c.dropControl();
                if (err == error.WaitHookAborted) return err;
            }
        }
        var brokers = c.brokers.valueIterator();
        while (brokers.next()) |addr| {
            return c.connectMetadata(req, addr.*) catch |err| {
                if (err == error.WaitHookAborted) return err;
                continue;
            };
        }
        for (c.cfg.bootstrap_servers) |server| {
            const addr = parseBootstrapServer(server) catch continue;
            return c.connectMetadata(req, addr) catch |err| {
                if (err == error.WaitHookAborted) return err;
                continue;
            };
        }
        c.setErr("metadata request failed", .{});
        return error.MetadataFailed;
    }

    fn connectMetadata(c: *Client, req: MetadataReq, addr: BrokerAddr) !Resp {
        const conn = try c.connectOne(addr.host, addr.port, .control);
        errdefer {
            conn.close();
            c.alloc.destroy(conn);
        }
        const prev_control_busy = c.control_busy;
        c.control_busy = true;
        defer c.control_busy = prev_control_busy;
        const resp = try c.sendRequest(conn, protocol.api_key.metadata, protocol.version.metadata, req, metadataBody);
        c.dropControl();
        c.control = conn;
        c.vlog("control connected {s}:{d}", .{ addr.host, addr.port });
        return resp;
    }

    /// Every topic the principal can see (Metadata v12, topics = null),
    /// sorted by name; per-topic errors are skipped. Refreshes the broker
    /// map/controller id like refreshMetadata but leaves `partitions` alone.
    /// Names are duped into c.alloc — the response frame is freed.
    pub fn listTopics(c: *Client) ![]TopicInfo {
        const resp = try c.metadataRequest(.{ .topic = null });
        defer c.alloc.free(resp.frame);

        var d = Decoder.init(resp.body);
        _ = try d.i32v(); // throttle
        try c.decodeBrokers(&d);
        _ = try d.compactString(); // cluster id
        c.controller_id = try d.i32v();

        var topics: std.ArrayListUnmanaged(TopicInfo) = .empty;
        errdefer {
            for (topics.items) |topic| c.alloc.free(topic.name);
            topics.deinit(c.alloc);
        }
        const ntopics = try d.compactArrayLen();
        var t: i64 = 0;
        while (t < ntopics) : (t += 1) {
            const terr: protocol.ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
            const name = (try d.compactString()) orelse "";
            const id_pos = d.pos;
            try d.skip(16); // topic_id uuid
            const id = d.data[id_pos..][0..16].*;
            const internal = try d.boolean();
            const nparts = try d.compactArrayLen();
            var rf: u32 = 0;
            var p: i64 = 0;
            while (p < nparts) : (p += 1) {
                _ = try d.i16v(); // partition error
                _ = try d.i32v(); // partition index
                _ = try d.i32v(); // leader
                _ = try d.i32v(); // leader epoch
                const nreplicas = try d.compactArrayLen();
                if (nreplicas > 0) try d.skip(@as(usize, @intCast(nreplicas)) * 4);
                if (p == 0) rf = @intCast(@max(0, nreplicas));
                try d.skipCompactI32Array(); // isr
                try d.skipCompactI32Array(); // offline replicas
                try d.tagBuffer();
            }
            _ = try d.i32v(); // topic_authorized_operations
            try d.tagBuffer();
            if (terr != .none) continue;
            try topics.ensureUnusedCapacity(c.alloc, 1);
            topics.appendAssumeCapacity(.{
                .name = try c.alloc.dupe(u8, name),
                .id = id,
                .partitions = @intCast(@max(0, nparts)),
                .replication_factor = rf,
                .internal = internal,
            });
        }
        // Insertion sort by name; topic counts are small.
        if (topics.items.len > 1) {
            for (topics.items[1..], 1..) |item, i| {
                var j = i;
                while (j > 0 and std.mem.order(u8, topics.items[j - 1].name, item.name) == .gt) : (j -= 1)
                    topics.items[j] = topics.items[j - 1];
                topics.items[j] = item;
            }
        }
        return topics.toOwnedSlice(c.alloc);
    }

    /// Decode the Metadata broker array into c.brokers.
    const BrokerMap = std.AutoHashMapUnmanaged(i32, BrokerAddr);

    fn freeBrokers(c: *Client, brokers: *BrokerMap) void {
        var it = brokers.valueIterator();
        while (it.next()) |addr| c.alloc.free(addr.host);
        brokers.deinit(c.alloc);
    }

    fn decodeBrokers(c: *Client, d: *Decoder) !void {
        const nbrokers = try d.compactArrayLen();
        if (nbrokers < 0) return error.MalformedResponse;
        var brokers: BrokerMap = .empty;
        defer c.freeBrokers(&brokers);
        var i: i64 = 0;
        while (i < nbrokers) : (i += 1) {
            const node = try d.i32v();
            const host = (try d.compactString()) orelse "";
            const port = try d.i32v();
            _ = try d.compactString(); // rack
            try d.tagBuffer();
            if (node < 0 or host.len == 0 or port < 1 or port > 65535) continue;
            if (brokers.contains(node)) return error.MalformedResponse;
            const owned_host = try c.alloc.dupe(u8, host);
            errdefer c.alloc.free(owned_host);
            try brokers.put(c.alloc, node, .{ .host = owned_host, .port = @intCast(port) });
        }
        var old = c.brokers.iterator();
        while (old.next()) |entry| {
            if (brokers.get(entry.key_ptr.*)) |next| {
                if (next.port == entry.value_ptr.port and std.mem.eql(u8, next.host, entry.value_ptr.host)) continue;
            }
            c.dropNode(entry.key_ptr.*);
        }
        std.mem.swap(BrokerMap, &c.brokers, &brokers);
    }

    // -- Idempotent produce: InitProducerId ----------------------------------

    /// Ask the broker for a producer id + epoch (idempotent produce). Sends
    /// InitProducerId v4 on the control connection; retries transient errors.
    fn initProducerId(c: *Client, retry: *Retry) !void {
        if (!c.checkVersion(protocol.api_key.init_producer_id, protocol.version.init_producer_id)) {
            const r = c.api_ranges.get(protocol.api_key.init_producer_id);
            c.setErr(
                "broker lacks InitProducerId v{d} (range {d}..{d}); set enable.idempotence=false",
                .{ protocol.version.init_producer_id, if (r) |x| x.min else -1, if (r) |x| x.max else -1 },
            );
            return error.MalformedResponse;
        }
        const Ctx = struct {};
        const body = struct {
            fn f(e: *Encoder, _: Ctx) protocol.ProtoError!void {
                try e.compactString(null); // transactional_id: null = idempotent-only
                try e.i32v(60000); // transaction_timeout_ms (unused without txn id)
                try e.i64v(-1); // producer_id: -1 = broker assigns
                try e.i16v(-1); // producer_epoch
                try e.tagBuffer();
            }
        }.f;
        while (true) {
            if (c.control == null) c.reconnectControl() catch {
                if (retry.pause(c)) continue;
                return error.ProduceFailed;
            };
            const conn = c.control.?;
            const resp = c.sendRequest(conn, protocol.api_key.init_producer_id, protocol.version.init_producer_id, Ctx{}, body) catch {
                c.setErr("InitProducerId request failed", .{});
                c.reconnectControl() catch {};
                if (retry.pause(c)) continue;
                return error.ProduceFailed;
            };
            defer c.alloc.free(resp.frame);
            var d = Decoder.init(resp.body);
            _ = try d.i32v(); // throttle
            const code: protocol.ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
            const pid = try d.i64v();
            const epoch = try d.i16v();
            if (code == .none) {
                c.producer_id = pid;
                c.producer_epoch = epoch;
                c.producer_inited = true;
                c.vlog("idempotent producer: id={d} epoch={d}", .{ pid, epoch });
                return;
            }
            if (!code.retriable() or !retry.pause(c)) {
                c.setErr("InitProducerId: {s}", .{code.name()});
                return error.ProduceFailed;
            }
        }
    }

    /// Ensure a producer id exists when idempotence is enabled.
    fn ensureProducerId(c: *Client) !void {
        if (c.cfg.enable_idempotence and !c.producer_inited) {
            var retry: Retry = .{};
            try c.initProducerId(&retry);
        }
    }

    // -- Transactional produce -----------------------------------------------

    const txn_coord_slot: u32 = 0xFFFF_FFFD;

    fn invalidateTxnCoordinator(c: *Client) void {
        if (c.txn_coordinator_node >= 0) c.dropConn(connKey(c.txn_coordinator_node, txn_coord_slot));
        c.txn_coordinator_node = -1;
    }

    fn findTxnCoordinator(c: *Client, stop: ?*const std.atomic.Value(bool)) !i32 {
        if (c.txn_coordinator_node >= 0) return c.txn_coordinator_node;
        const txn_id = c.txn_id orelse return error.ProduceFailed;
        var retry: Retry = .{};
        while (true) {
            if (stop) |flag| if (flag.load(.acquire)) return error.Interrupted;
            _ = try c.groupRemainingMs();
            if (c.control == null) c.reconnectControl() catch {
                if (retry.pauseUnlessStopped(c, stop)) continue;
                c.setErr("FindCoordinator (txn '{s}'): control broker unreachable", .{txn_id});
                return error.ProduceFailed;
            };
            const conn = c.control.?;
            if (stop != null) {
                const wait_ms = try c.requestTimeoutMs(0);
                const until = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(@intCast(wait_ms)));
                conn.setReadCancellation(stop, until);
            }
            const resp = c.sendRequest(
                conn,
                protocol.api_key.find_coordinator,
                protocol.version.find_coordinator,
                txn_id,
                protocol.findTxnCoordinatorRequest,
            ) catch {
                c.dropControl();
                if (retry.pauseUnlessStopped(c, stop)) continue;
                c.setErr("FindCoordinator (txn '{s}'): request failed", .{txn_id});
                return error.ProduceFailed;
            };
            conn.setReadCancellation(null, null);
            defer c.alloc.free(resp.frame);
            var d = Decoder.init(resp.body);
            const coord = try protocol.coordinatorResponse(&d);
            if ((isCoordinatorError(coord.code) or coord.code.retriable()) and retry.pauseUnlessStopped(c, stop)) continue;
            if (coord.code != .none) {
                c.setErr("FindCoordinator (txn '{s}'): {s}", .{ txn_id, coord.code.name() });
                return error.ProduceFailed;
            }
            if (coord.node < 0 or coord.host.len == 0 or coord.port < 1 or coord.port > 65535)
                return error.MalformedResponse;
            const host = try c.alloc.dupe(u8, coord.host);
            errdefer c.alloc.free(host);
            const entry = try c.brokers.getOrPut(c.alloc, coord.node);
            if (entry.found_existing) c.alloc.free(entry.value_ptr.host);
            entry.value_ptr.* = .{ .host = host, .port = @intCast(coord.port) };
            c.txn_coordinator_node = coord.node;
            c.vlog("txn coordinator for '{s}': broker {d} ({s}:{d})", .{ txn_id, coord.node, coord.host, coord.port });
            return coord.node;
        }
    }

    /// Initialize a transactional producer: discover the transaction
    /// coordinator and obtain a producer id + epoch.
    pub fn initTransaction(c: *Client, txn_id: []const u8) !void {
        try c.requireVersion(protocol.api_key.find_coordinator, protocol.version.find_coordinator, "FindCoordinator");
        c.txn_v2 = c.txn_version_max >= 2 and
            c.checkVersion(protocol.api_key.init_producer_id, protocol.version.init_producer_id_tv2) and
            c.checkVersion(protocol.api_key.produce, protocol.version.produce_tv2) and
            c.checkVersion(protocol.api_key.end_txn, protocol.version.end_txn_tv2);
        if (!c.txn_v2) {
            try c.requireVersion(protocol.api_key.init_producer_id, protocol.version.init_producer_id, "InitProducerId");
            try c.requireVersion(protocol.api_key.add_partitions_to_txn, protocol.version.add_partitions_to_txn, "AddPartitionsToTxn");
            try c.requireVersion(protocol.api_key.produce, protocol.version.produce, "Produce");
            try c.requireVersion(protocol.api_key.end_txn, protocol.version.end_txn, "EndTxn");
        }
        c.txn_id = txn_id;
        try c.initProducerIdTxn(txn_id);
    }

    fn isFencedError(code: protocol.ErrorCode) bool {
        return code == .producer_fenced or code == .invalid_producer_epoch;
    }

    fn recordFenced(c: *Client, code: protocol.ErrorCode) void {
        if (!isFencedError(code)) return;
        c.txn_fenced = true;
        if (c.txn_fence_code == null) c.txn_fence_code = code;
    }

    fn initProducerIdTxn(c: *Client, txn_id: []const u8) !void {
        const InitArgs = struct { id: []const u8, timeout_ms: i32 };
        const body = struct {
            fn f(e: *Encoder, args: InitArgs) protocol.ProtoError!void {
                try e.compactString(args.id);
                try e.i32v(args.timeout_ms); // transaction_timeout_ms
                try e.i64v(-1); // producer_id
                try e.i16v(-1); // producer_epoch
                try e.tagBuffer();
            }
        }.f;
        const init_args: InitArgs = .{
            .id = txn_id,
            .timeout_ms = c.cfg.transaction_timeout_ms,
        };
        var retry: Retry = .{};
        while (true) {
            const node = try c.findTxnCoordinator(null);
            const conn = c.connFor(node, connKey(node, txn_coord_slot)) catch {
                c.invalidateTxnCoordinator();
                if (retry.pause(c)) continue;
                c.setErr("InitProducerId (txn '{s}'): coordinator unreachable", .{txn_id});
                return error.ProduceFailed;
            };
            const ver = if (c.txn_v2) protocol.version.init_producer_id_tv2 else protocol.version.init_producer_id;
            const resp = c.sendRequest(conn, protocol.api_key.init_producer_id, ver, init_args, body) catch {
                c.invalidateTxnCoordinator();
                if (retry.pause(c)) continue;
                c.setErr("InitProducerId (txn '{s}'): request failed", .{txn_id});
                return error.ProduceFailed;
            };
            defer c.alloc.free(resp.frame);
            var d = Decoder.init(resp.body);
            _ = try d.i32v(); // throttle_time_ms
            const code: protocol.ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
            const pid = try d.i64v();
            const epoch = try d.i16v();
            try d.tagBuffer();
            if (code == .none) {
                c.producer_id = pid;
                c.producer_epoch = epoch;
                c.producer_inited = true;
                c.seqs.clearRetainingCapacity();
                c.vlog("transactional producer '{s}': id={d} epoch={d}", .{ txn_id, pid, epoch });
                return;
            }
            c.recordFenced(code);
            if (isCoordinatorError(code)) c.invalidateTxnCoordinator();
            if ((isCoordinatorError(code) or code.retriable()) and retry.pause(c)) continue;
            c.setErr("InitProducerId (txn '{s}'): {s}", .{ txn_id, code.name() });
            return error.ProduceFailed;
        }
    }

    fn addPartitionsToTxn(c: *Client, topic: []const u8, parts: []const i32) !void {
        const txn_id = c.txn_id orelse return;
        var remaining: std.ArrayListUnmanaged(i32) = .empty;
        defer remaining.deinit(c.alloc);
        try remaining.appendSlice(c.alloc, parts);

        var retry: Retry = .{};
        while (remaining.items.len > 0) {
            const node = try c.findTxnCoordinator(null);
            const conn = c.connFor(node, connKey(node, txn_coord_slot)) catch {
                c.invalidateTxnCoordinator();
                if (retry.pause(c)) continue;
                c.setErr("AddPartitionsToTxn ({s}): coordinator unreachable", .{topic});
                return error.ProduceFailed;
            };
            c.txn_add_attempted = true;
            const resp = c.sendRequest(
                conn,
                protocol.api_key.add_partitions_to_txn,
                protocol.version.add_partitions_to_txn,
                protocol.AddPartitionsToTxn{
                    .txn_id = txn_id,
                    .producer_id = c.producer_id,
                    .producer_epoch = c.producer_epoch,
                    .topic = topic,
                    .partitions = remaining.items,
                },
                protocol.addPartitionsToTxnRequest,
            ) catch {
                c.invalidateTxnCoordinator();
                if (retry.pause(c)) continue;
                c.setErr("AddPartitionsToTxn ({s}): request failed", .{topic});
                return error.ProduceFailed;
            };
            defer c.alloc.free(resp.frame);
            var d = Decoder.init(resp.body);
            const results = try protocol.addPartitionsToTxnResponse(&d, c.alloc);
            defer c.alloc.free(results);

            var coord_err = false;
            var next: std.ArrayListUnmanaged(i32) = .empty;
            errdefer next.deinit(c.alloc);
            for (results) |res| {
                if (res.code == .none) {
                    try c.txn_added_parts.put(c.alloc, res.partition, {});
                } else if (isCoordinatorError(res.code)) {
                    coord_err = true;
                    try next.append(c.alloc, res.partition);
                } else if (res.code == .operation_not_attempted or res.code.retriable()) {
                    try next.append(c.alloc, res.partition);
                } else {
                    c.recordFenced(res.code);
                    c.setErr("AddPartitionsToTxn ({s}[{d}]): {s}", .{ topic, res.partition, res.code.name() });
                    return error.ProduceFailed;
                }
            }
            for (remaining.items) |p| {
                if (!c.txn_added_parts.contains(p)) {
                    var listed = false;
                    for (next.items) |np| if (np == p) {
                        listed = true;
                        break;
                    };
                    if (!listed) return error.MalformedResponse;
                }
            }
            remaining.deinit(c.alloc);
            remaining = next;
            if (remaining.items.len == 0) return;
            if (coord_err) c.invalidateTxnCoordinator();
            if (!retry.pause(c)) {
                c.setErr("AddPartitionsToTxn ({s}): timed out after 30s", .{topic});
                return error.ProduceFailed;
            }
        }
    }

    pub fn hasActiveTxn(c: *const Client) bool {
        return c.txn_id != null and c.producer_inited and
            (c.txn_added_parts.count() > 0 or c.txn_add_attempted or c.txn_produce_state != .idle);
    }

    fn clearTxnState(c: *Client) void {
        c.txn_added_parts.clearRetainingCapacity();
        c.txn_add_attempted = false;
        c.txn_produce_state = .idle;
        c.txn_produce_unsettled_until = null;
        c.txn_commit_dispatched = false;
    }

    fn noteFencedAbort(c: *const Client, txn_id: []const u8, code: ?protocol.ErrorCode) void {
        const reason = if (code) |ec| ec.name() else "producer fenced";
        std.debug.print(
            "kite: transaction '{s}' aborted by Kafka: {s} (transaction.timeout.ms={d} exceeded, or another producer used this transactional ID)\n",
            .{ txn_id, reason, c.cfg.transaction_timeout_ms },
        );
    }

    /// Commit (`commit=true`) or abort (`commit=false`) the active transaction.
    /// No-op when no partition registration (TV1) or produce (TV2) was attempted.
    /// When `commit` is true and `stop` becomes set before the first commit
    /// request is dispatched, returns `error.Interrupted` so the caller can
    /// safely abort. Once a commit request has been dispatched, any lost or
    /// malformed reply or coordinator-movement error means the broker may have
    /// appended `PrepareCommit`: retries send only commit, and if `stop` is set
    /// it returns `error.CommitOutcomeUnknown` instead of switching to abort.
    /// When `commit` is false and the producer has been fenced (broker timeout
    /// or replacement producer) without a dispatched commit, Kafka is aborting
    /// the transaction, so local state is cleared and the abort succeeds.
    pub fn endTransaction(c: *Client, commit: bool, stop: ?*const std.atomic.Value(bool)) !void {
        if (!c.hasActiveTxn()) return;
        const txn_id = c.txn_id.?;
        const ver = if (c.txn_v2) protocol.version.end_txn_tv2 else protocol.version.end_txn;
        const verb = if (commit) "commit" else "abort";
        const commit_stop = if (commit) stop else null;
        const previous_stop = c.txn_stop;
        c.txn_stop = commit_stop;
        defer c.txn_stop = previous_stop;
        if (!commit and c.txn_commit_dispatched) {
            c.setErr("EndTxn (abort '{s}'): commit already dispatched (outcome unknown)", .{txn_id});
            return error.ProduceFailed;
        }
        // Skip settling in-flight produces when already fenced: the coordinator's
        // epoch bump and abort markers fence any stale requests on added partitions.
        if (!commit and c.txn_fenced) {
            c.clearTxnState();
            c.noteFencedAbort(txn_id, c.txn_fence_code);
            return;
        }
        const unsettled = if (!commit) c.settleProduceBeforeAbort() else false;
        // Fires when settling in-flight Produce responses itself discovers the fence.
        if (!commit and c.txn_fenced) {
            c.clearTxnState();
            c.noteFencedAbort(txn_id, c.txn_fence_code);
            return;
        }
        const previous_deadline = c.group_deadline;
        defer c.group_deadline = previous_deadline;
        const deadline = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(30000));
        c.group_deadline = if (previous_deadline) |prev| .{ .nanoseconds = @min(prev.nanoseconds, deadline.nanoseconds) } else deadline;
        var retry: Retry = .{};
        var commit_ambiguous = commit and c.txn_commit_dispatched;
        while (true) {
            if (commit) if (stop) |s| if (s.load(.acquire)) {
                return if (commit_ambiguous) error.CommitOutcomeUnknown else error.Interrupted;
            };
            const node = c.findTxnCoordinator(commit_stop) catch |err| {
                if (commit) if (stop) |s| if (s.load(.acquire)) {
                    return if (commit_ambiguous) error.CommitOutcomeUnknown else error.Interrupted;
                };
                if (commit_ambiguous) {
                    c.setErr("EndTxn (commit '{s}'): coordinator lookup failed (outcome unknown; broker may have committed)", .{txn_id});
                    return error.ProduceFailed;
                }
                return err;
            };
            if (commit) if (stop) |s| if (s.load(.acquire)) {
                return if (commit_ambiguous) error.CommitOutcomeUnknown else error.Interrupted;
            };
            const conn = c.connFor(node, connKey(node, txn_coord_slot)) catch {
                c.invalidateTxnCoordinator();
                if (commit) if (stop) |s| if (s.load(.acquire)) {
                    return if (commit_ambiguous) error.CommitOutcomeUnknown else error.Interrupted;
                };
                if (retry.pauseUnlessStopped(c, commit_stop)) continue;
                if (commit_stop) |s| if (s.load(.acquire)) continue;
                if (commit_ambiguous)
                    c.setErr("EndTxn (commit '{s}'): coordinator unreachable (outcome unknown; broker may have committed)", .{txn_id})
                else
                    c.setErr("EndTxn ({s} '{s}'): coordinator unreachable", .{ verb, txn_id });
                return error.ProduceFailed;
            };
            // Recheck stop after a fresh connection / ApiVersions handshake,
            // right before dispatching EndTxn on the wire.
            if (commit) if (stop) |s| if (s.load(.acquire)) {
                return if (commit_ambiguous) error.CommitOutcomeUnknown else error.Interrupted;
            };
            if (commit) c.txn_commit_dispatched = true;
            const resp = c.sendRequest(
                conn,
                protocol.api_key.end_txn,
                ver,
                protocol.EndTxn{
                    .txn_id = txn_id,
                    .producer_id = c.producer_id,
                    .producer_epoch = c.producer_epoch,
                    .committed = commit,
                },
                protocol.endTxnRequest,
            ) catch {
                c.invalidateTxnCoordinator();
                if (commit) commit_ambiguous = true;
                if (commit) if (stop) |s| if (s.load(.acquire)) return error.CommitOutcomeUnknown;
                if (retry.pauseUnlessStopped(c, commit_stop)) continue;
                if (commit_stop) |s| if (s.load(.acquire)) return error.CommitOutcomeUnknown;
                if (commit_ambiguous)
                    c.setErr("EndTxn (commit '{s}'): request failed (outcome unknown; broker may have committed)", .{txn_id})
                else
                    c.setErr("EndTxn ({s} '{s}'): request failed", .{ verb, txn_id });
                return error.ProduceFailed;
            };
            defer c.alloc.free(resp.frame);
            var d = Decoder.init(resp.body);
            const result = protocol.endTxnResponse(&d, ver) catch {
                c.invalidateTxnCoordinator();
                if (commit) commit_ambiguous = true;
                if (commit) if (stop) |s| if (s.load(.acquire)) return error.CommitOutcomeUnknown;
                if (retry.pauseUnlessStopped(c, commit_stop)) continue;
                if (commit_stop) |s| if (s.load(.acquire)) return error.CommitOutcomeUnknown;
                if (commit_ambiguous)
                    c.setErr("EndTxn (commit '{s}'): malformed response (outcome unknown; broker may have committed)", .{txn_id})
                else
                    c.setErr("EndTxn ({s} '{s}'): malformed response", .{ verb, txn_id });
                return error.ProduceFailed;
            };
            const code = result.code;
            if (code == .none) {
                c.clearTxnState();
                if (result.producer) |producer| {
                    c.producer_id = producer.id;
                    c.producer_epoch = producer.epoch;
                    c.seqs.clearRetainingCapacity();
                } else if (!commit and unsettled) {
                    std.debug.print("kite: warning: in-flight produce was unconfirmed before abort; if broker partition verification is disabled, check for hanging transactions with: kafka-transactions.sh --bootstrap-server <host:port> find-hanging --topic <topic> --partition <p> --max-transaction-timeout 0 (then abort --topic <topic> --partition <p> --start-offset <n>)\n", .{});
                }
                c.vlog("transaction '{s}' {s}", .{ txn_id, if (commit) "committed" else "aborted" });
                return;
            }
            if (isFencedError(code)) {
                c.recordFenced(code);
                if (!commit) {
                    c.clearTxnState();
                    c.noteFencedAbort(txn_id, code);
                    return;
                }
                if (!commit_ambiguous) {
                    c.clearTxnState();
                    c.setErr(
                        "EndTxn (commit '{s}'): {s}; transaction aborted by Kafka (transaction.timeout.ms={d} exceeded, or another producer used this transactional ID)",
                        .{ txn_id, code.name(), c.cfg.transaction_timeout_ms },
                    );
                    return error.ProduceFailed;
                }
            }
            const opened = if (c.txn_v2) c.txn_produce_state == .acknowledged else c.txn_added_parts.count() > 0;
            if (!commit and !opened and code == .invalid_txn_state) {
                c.clearTxnState();
                return;
            }
            if (isCoordinatorError(code)) c.invalidateTxnCoordinator();
            if (isCoordinatorError(code) or code.retriable()) {
                if (commit) commit_ambiguous = true;
                if (commit) if (stop) |s| if (s.load(.acquire)) return error.CommitOutcomeUnknown;
                if (retry.pauseUnlessStopped(c, commit_stop)) continue;
                if (commit_stop) |s| if (s.load(.acquire)) return error.CommitOutcomeUnknown;
            } else if (commit and code == .transaction_abortable) {
                if (!commit_ambiguous) c.txn_commit_dispatched = false;
                _ = c.abortTransactionBestEffort();
            }
            if (commit_ambiguous)
                c.setErr("EndTxn (commit '{s}'): {s} (outcome unknown; broker may have committed)", .{ txn_id, code.name() })
            else
                c.setErr("EndTxn ({s} '{s}'): {s}", .{ verb, txn_id, code.name() });
            return error.ProduceFailed;
        }
    }

    /// Best-effort abort for fatal/interrupt paths; preserves any prior err_ctx.
    /// Returns true if no transaction was active or the abort is confirmed
    /// (including when the broker already fenced the producer and aborted it).
    pub fn abortTransactionBestEffort(c: *Client) bool {
        if (!c.hasActiveTxn()) return true;
        const saved_err = c.err_ctx;
        const saved_kind = c.err_kind;
        const saved_kafka = c.err_kafka_code;
        const saved_cmd_deadline = c.command_deadline;
        const saved_group_deadline = c.group_deadline;
        defer {
            c.err_ctx = saved_err;
            c.err_kind = saved_kind;
            c.err_kafka_code = saved_kafka;
            c.command_deadline = saved_cmd_deadline;
            c.group_deadline = saved_group_deadline;
        }
        // Grant a short bounded window so abort can still be sent after --timeout expires.
        if (c.commandDeadlineExpired()) {
            c.command_deadline = null;
            c.group_deadline = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(5000));
        }
        const txn_id = c.txn_id.?;
        c.endTransaction(false, null) catch {
            const detail = c.errDetail();
            if (detail.len > 0)
                std.debug.print("kite: warning: transaction abort outcome unknown ({s}); verify with: kafka-transactions.sh --bootstrap-server <host:port> describe --transactional-id '{s}'\n", .{ detail, txn_id })
            else
                std.debug.print("kite: warning: transaction abort outcome unknown; verify with: kafka-transactions.sh --bootstrap-server <host:port> describe --transactional-id '{s}'\n", .{txn_id});
            c.clearTxnState();
            return false;
        };
        return true;
    }

    // -- Produce -------------------------------------------------------------

    fn markProduceUnsettled(c: *Client) void {
        c.markProduceUnsettledFrom(std.Io.Timestamp.now(c.io, .awake));
    }

    fn markProduceUnsettledFrom(c: *Client, sent: std.Io.Timestamp) void {
        if (c.txn_id == null) return;
        const until = sent.addDuration(.fromMilliseconds(@intCast(c.cfg.request_timeout_ms)));
        if (c.txn_produce_unsettled_until) |prev| {
            if (prev.nanoseconds >= until.nanoseconds) return;
        }
        c.txn_produce_unsettled_until = until;
    }

    /// Await responses for every already-dispatched Produce request using one
    /// absolute deadline per response. Returns true if any Produce outcome
    /// could not be confirmed (TV1 cannot fence it atomically on abort).
    fn settleProduceBeforeAbort(c: *Client) bool {
        var unsettled = c.txn_produce_unsettled_until != null;
        for (c.outstanding.items) |*o| {
            if (o.corr < 0) continue;
            const conn = c.conns.get(o.ckey) orelse {
                unsettled = true;
                o.corr = -1;
                continue;
            };
            const deadline = o.sent.addDuration(.fromMilliseconds(@intCast(c.cfg.request_timeout_ms + 1000)));
            const rem_ms = std.Io.Timestamp.now(c.io, .awake).durationTo(deadline).toMilliseconds();
            if (rem_ms <= 0) {
                unsettled = true;
                c.dropConn(o.ckey);
                continue;
            }
            conn.setReadDeadline(deadline);
            var results: std.AutoHashMapUnmanaged(i32, ProduceResult) = .empty;
            defer results.deinit(c.alloc);
            const frame = c.produceRecv(conn, o.corr, &results, null) catch {
                conn.setReadDeadline(null);
                unsettled = true;
                c.dropConn(o.ckey);
                continue;
            };
            defer c.alloc.free(frame);
            conn.setReadDeadline(null);
            for (o.pidx[0..o.pending]) |pidx| {
                if (results.contains(pidx)) continue;
                unsettled = true;
                c.dropConn(o.ckey);
                break;
            }
            o.corr = -1;
        }
        return unsettled or c.txn_produce_unsettled_until != null;
    }

    /// A ProduceRequest. Encoders keep the batches alive for retries.
    const Outstanding = struct {
        ckey: u64,
        corr: i32, // <0 on a queued entry means the batch needs a retry
        pidx: []i32,
        batches: [][]const u8,
        /// Records not yet counted as acknowledged, per batch.
        counts: []u32,
        pending: usize = 0,
        bytes: usize,
        /// When the batch was queued; delivery.timeout.ms counts from here.
        queued: ?std.Io.Timestamp = null,
        /// When the send completed; valid only when corr >= 0.
        sent: std.Io.Timestamp = undefined,
        encoders: std.ArrayListUnmanaged(Encoder) = .empty,

        fn init(alloc: std.mem.Allocator, key: u64, n: usize) !Outstanding {
            const pidx = try alloc.alloc(i32, n);
            errdefer alloc.free(pidx);
            const batches = try alloc.alloc([]const u8, n);
            errdefer alloc.free(batches);
            return .{
                .ckey = key,
                .corr = -1,
                .pidx = pidx,
                .batches = batches,
                .counts = try alloc.alloc(u32, n),
                .bytes = 0,
            };
        }

        fn deinit(o: *Outstanding, alloc: std.mem.Allocator) void {
            for (o.encoders.items) |*e| e.deinit();
            o.encoders.deinit(alloc);
            alloc.free(o.pidx);
            alloc.free(o.batches);
            alloc.free(o.counts);
        }
    };

    const Inflight = struct { node: i32, n: usize };

    pub fn connKey(node: i32, slot: u32) u64 {
        return (@as(u64, @as(u32, @bitCast(node))) << 32) | slot;
    }

    fn produceLeader(c: *const Client, pidx: i32) ?i32 {
        return if (c.inflight.get(pidx)) |inf| inf.node else c.partitionLeader(pidx);
    }

    /// Pin a partition to its current broker while it has un-acked batches.
    fn claimConn(c: *Client, pidx: i32) !struct { node: i32, key: u64 } {
        if (c.inflight.getPtr(pidx)) |inf| {
            inf.n += 1;
            return .{ .node = inf.node, .key = connKey(inf.node, 0) };
        }
        const node = c.partitionLeader(pidx) orelse {
            c.setErr("no leader for partition {d}", .{pidx});
            return error.MetadataFailed;
        };
        try c.inflight.put(c.alloc, pidx, .{ .node = node, .n = 1 });
        return .{ .node = node, .key = connKey(node, 0) };
    }

    /// One of the partition's outstanding requests resolved; when the count
    /// hits zero the binding is released and the next batch may migrate conns.
    fn releaseConn(c: *Client, pidx: i32) void {
        if (c.inflight.getPtr(pidx)) |inf| {
            inf.n -= 1;
            if (inf.n == 0) _ = c.inflight.remove(pidx);
        }
    }

    fn advanceSequence(base_seq: i32, count: usize) i32 {
        return @as(u31, @intCast(base_seq)) +% @as(u31, @truncate(count));
    }

    const ProduceSequence = struct {
        next: i32 = 0,
        established: bool = false,
    };

    fn produceInflightLimit(c: *const Client, pidx: i32) usize {
        // Kafka can accept a nonzero sequence for a producer it has not seen.
        // Wait for the first batch's ack before a later batch can overtake it.
        const seq = c.seqs.get(pidx) orelse return 1;
        return if (seq.established) max_inflight else 1;
    }

    /// Encode `sets` into record batches and group ready partitions on their
    /// broker's Produce connection.
    /// Returns after the sends complete; call produceDrain() to collect
    /// responses (mandatory before exit, and whenever outstanding_bytes grows).
    pub fn produceEnqueue(
        c: *Client,
        topic: []const u8,
        parts: []const usize,
        sets: []const []const protocol.Record,
    ) !void {
        std.debug.assert(parts.len == sets.len);
        if (parts.len == 0) return;
        try c.ensureProducerId();
        if (c.txn_id != null and !c.txn_v2) {
            var new_parts: std.ArrayListUnmanaged(i32) = .empty;
            defer new_parts.deinit(c.alloc);
            for (parts) |pi| {
                const pidx: i32 = @intCast(pi);
                if (!c.txn_added_parts.contains(pidx)) {
                    var seen = false;
                    for (new_parts.items) |np| if (np == pidx) {
                        seen = true;
                        break;
                    };
                    if (!seen) try new_parts.append(c.alloc, pidx);
                }
            }
            if (new_parts.items.len > 0) try c.addPartitionsToTxn(topic, new_parts.items);
        }
        const remaining = try c.alloc.alloc(usize, parts.len);
        defer c.alloc.free(remaining);
        for (remaining, 0..) |*index, i| index.* = i;
        var pending = remaining;
        var group: std.ArrayListUnmanaged(usize) = .empty;
        defer group.deinit(c.alloc);
        var grouped: std.AutoHashMapUnmanaged(i32, void) = .empty;
        defer grouped.deinit(c.alloc);

        while (pending.len != 0) {
            try c.produceDrainStop(topic, .ready);
            const now = std.Io.Timestamp.now(c.io, .awake).nanoseconds;
            var earliest = pending[0];
            const ready = for (pending) |i| {
                const pidx: i32 = @intCast(parts[i]);
                if (c.throttleUntil(pidx) < c.throttleUntil(@intCast(parts[earliest]))) earliest = i;
                if (c.throttleUntil(pidx) <= now and c.produceBlock(pidx) == null) break i;
            } else {
                const pidx: i32 = @intCast(parts[earliest]);
                if (c.throttleUntil(pidx) > now) {
                    try c.waitForProduce(c.produceLeader(pidx).?, null);
                } else {
                    try c.produceDrainStop(topic, c.produceBlock(pidx).?);
                }
                continue;
            };
            const leader = c.produceLeader(@intCast(parts[ready]));
            group.clearRetainingCapacity();
            grouped.clearRetainingCapacity();
            var kept: usize = 0;
            for (pending) |i| {
                const pidx: i32 = @intCast(parts[i]);
                if ((i == ready or (leader != null and c.produceLeader(pidx) == leader)) and
                    c.produceBlock(pidx) == null and !(try grouped.getOrPut(c.alloc, pidx)).found_existing)
                {
                    try group.append(c.alloc, i);
                } else {
                    pending[kept] = i;
                    kept += 1;
                }
            }
            pending = pending[0..kept];
            try c.enqueueProduceGroup(topic, parts, sets, group.items, leader);
        }
    }

    fn produceBlock(c: *Client, pidx: i32) ?DrainStop {
        if (c.producer_inited) {
            const limit = c.produceInflightLimit(pidx);
            if (c.inflight.get(pidx)) |inf| {
                if (inf.n >= limit) return .{ .partition_inflight = .{ .pidx = pidx, .max = limit - 1 } };
            }
        }
        if (c.produceLeader(pidx)) |node| {
            const key = connKey(node, 0);
            if (c.conns.get(key)) |conn| {
                if (c.saslRenewalDue(conn) and c.hasProduceResponses(key)) return .{ .broker_inflight = key };
            }
        }
        return null;
    }

    fn hasProduceResponses(c: *const Client, key: u64) bool {
        for (c.outstanding.items) |o| {
            if (o.ckey == key and o.corr >= 0) return true;
        }
        return false;
    }

    fn enqueueProduceGroup(c: *Client, topic: []const u8, parts: []const usize, sets: []const []const protocol.Record, group: []const usize, leader: ?i32) !void {
        const key = if (leader) |node| connKey(node, 0) else 0;
        try c.outstanding.ensureUnusedCapacity(c.alloc, 1);
        var o = try Outstanding.init(c.alloc, key, group.len);
        var owned = true;
        defer if (owned) o.deinit(c.alloc);
        o.queued = std.Io.Timestamp.now(c.io, .awake);
        try o.encoders.ensureTotalCapacity(c.alloc, group.len);
        if (leader != null) try c.inflight.ensureUnusedCapacity(c.alloc, @intCast(group.len));
        const page_size = std.heap.pageSize();
        o.bytes = 4 * page_size;
        for (group, 0..) |i, j| {
            const pidx: i32 = @intCast(parts[i]);
            // Assign the batch's base sequence up front; the counter advances
            // at encode time so retries under the same ID keep their sequence.
            const sequence = if (c.producer_inited) blk: {
                const entry = try c.seqs.getOrPut(c.alloc, pidx);
                if (!entry.found_existing) entry.value_ptr.* = .{};
                break :blk entry.value_ptr;
            } else null;
            const base_seq = if (sequence) |seq| seq.next else -1;
            var be = Encoder.init(c.alloc);
            protocol.encodeRecordBatch(
                &be,
                sets[i],
                std.Io.Timestamp.now(c.io, .real).toMilliseconds(),
                c.producer_id,
                c.producer_epoch,
                base_seq,
                c.txn_id != null,
                c.cfg.compression_type,
            ) catch {
                be.deinit();
                return error.OutOfMemory;
            };
            if (sequence) |seq| seq.next = advanceSequence(base_seq, sets[i].len);
            o.encoders.appendAssumeCapacity(be);
            o.pidx[j] = pidx;
            o.batches[j] = be.written();
            o.counts[j] = @intCast(sets[i].len);
            o.bytes += std.mem.alignForward(usize, be.aw.writer.buffer.len, page_size);
        }
        o.pending = group.len;
        if (leader) |node| {
            for (o.pidx) |pidx| _ = c.claimConn(pidx) catch unreachable;
            if (c.connFor(node, key)) |conn| {
                o.corr = c.sendProduceBatches(conn, key, topic, o.pidx, o.batches) catch blk: {
                    c.markProduceUnsettled();
                    c.dropConn(key);
                    break :blk -1;
                };
                if (o.corr >= 0) o.sent = std.Io.Timestamp.now(c.io, .awake);
            } else |_| {}
        }
        c.outstanding_bytes += o.bytes;
        c.outstanding.appendAssumeCapacity(o);
        owned = false;
        // Settle failures before sending later sequences on a new socket.
        if (o.corr < 0 or c.cfg.acks == .none) try c.produceDrain(topic);
    }

    /// Drain every outstanding ProduceResponse in send order, then retry
    /// retriable partitions (backoff + metadata refresh) for up to
    /// delivery.timeout.ms.
    pub fn produceDrain(c: *Client, topic: []const u8) !void {
        return c.produceDrainUntil(topic, 0);
    }

    /// Collect complete replies while waiting for input. Leave retries and
    /// transport failures for normal delivery or transaction abort handling.
    /// Returns true if a reply can still be collected in a later idle probe.
    pub fn produceDrainReady(c: *Client, topic: []const u8) !bool {
        const queued = c.outstanding.items.len;
        var waiting = false;
        try c.produceDrainStop(topic, .{ .complete_response = &waiting });
        if (c.outstanding.items.len < queued)
            c.vlog("drained {d} produce response(s) while waiting for stdin", .{queued - c.outstanding.items.len});
        return waiting;
    }

    /// produceDrainReady, then retry anything it had to leave behind: with
    /// stdin quiet, nothing else would resend it before its delivery timeout.
    /// A transaction's lost connections are left to normal delivery or abort.
    pub fn produceIdle(c: *Client, topic: []const u8) !bool {
        const waiting = try c.produceDrainReady(topic);
        for (c.outstanding.items) |o| {
            if (o.corr >= 0) {
                if (c.txn_id != null) continue;
                if (c.conns.get(o.ckey)) |conn| if (conn.responseStatus() != .failed) continue;
            }
            try c.produceDrain(topic);
            return false;
        }
        return waiting;
    }

    /// Receive responses for the oldest outstanding requests while
    /// outstanding_bytes exceeds `floor` (floor 0 drains all), then retry
    /// retriable partitions. Requests left outstanding stay in flight so the
    /// caller can keep a steady window of batches in flight.
    pub fn produceDrainUntil(c: *Client, topic: []const u8, floor: usize) !void {
        return c.produceDrainStop(topic, .{ .bytes_floor = floor });
    }

    /// Broker requires ≤5 in-flight produce requests per partition for
    /// sequence dedup to hold.
    const max_inflight = 5;

    const DrainStop = union(enum) {
        ready,
        complete_response: *bool,
        /// Drain while outstanding_bytes exceeds the floor.
        bytes_floor: usize,
        /// Drain while partition pidx has more than `max` un-acked requests.
        partition_inflight: struct { pidx: i32, max: usize },
        broker_inflight: u64,
    };

    fn drainStopActive(c: *Client, stop: DrainStop, done: usize) bool {
        return switch (stop) {
            .ready => c.selectReadyResponse(c.outstanding.items[done..], null),
            .complete_response => |waiting| c.selectReadyResponse(c.outstanding.items[done..], waiting),
            .bytes_floor => |f| c.outstanding_bytes > f,
            .partition_inflight => |s| if (c.inflight.get(s.pidx)) |inf| inf.n > s.max else false,
            .broker_inflight => |key| c.hasProduceResponses(key),
        };
    }

    // Process already-arrived quotas before filling a free pipeline slot.
    // Move only the oldest response on a given socket ahead of other sockets.
    fn selectReadyResponse(c: *Client, queue: []Outstanding, waiting: ?*bool) bool {
        var pending = false;
        for (queue, 0..) |o, i| {
            if (o.corr < 0) {
                if (waiting != null) continue;
            } else {
                const conn = c.conns.get(o.ckey) orelse continue;
                switch (conn.responseStatus()) {
                    .complete => {},
                    .failed => if (waiting != null) continue,
                    .oversized => continue,
                    .pending => {
                        pending = true;
                        continue;
                    },
                }
            }
            const first = for (queue[0..i], 0..) |prev, j| {
                if (prev.ckey == o.ckey and (waiting == null or prev.corr >= 0)) break j;
            } else i;
            std.mem.rotate(Outstanding, queue[0 .. first + 1], first);
            return true;
        }
        if (waiting) |out| out.* = pending;
        return false;
    }

    fn needsProducerReset(c: *const Client, code: protocol.ErrorCode) bool {
        if (!c.producer_inited or c.txn_id != null) return false;
        return switch (code) {
            .unknown_producer_id, .out_of_order_sequence_number, .invalid_producer_epoch => true,
            else => false,
        };
    }

    fn produceDrainStop(c: *Client, topic: []const u8, stop: DrainStop) !void {
        const PendingPart = struct { pidx: i32, batch: []u8, count: u32, queued: std.Io.Timestamp };
        var retry: std.ArrayListUnmanaged(PendingPart) = .empty;
        defer retry.deinit(c.alloc);

        var done: usize = 0;
        defer {
            for (c.outstanding.items[0..done]) |*o| o.deinit(c.alloc);
            const rest = c.outstanding.items.len - done;
            std.mem.copyForwards(Outstanding, c.outstanding.items[0..rest], c.outstanding.items[done..]);
            c.outstanding.items.len = rest;
        }

        const idle = stop == .complete_response;
        if (idle and c.producer_reset_pending) return;
        // Settle all responses under the old ID before resequencing rejected batches.
        while (done < c.outstanding.items.len and
            (c.producer_reset_pending or retry.items.len > 0 or c.drainStopActive(stop, done)))
        {
            try c.checkCommandDeadline();
            const o = &c.outstanding.items[done];
            const queued = o.queued orelse std.Io.Timestamp.now(c.io, .awake);
            if (o.corr >= 0 and c.cfg.acks == .none) {
                // The broker sends no response: a completed send is all there is.
                for (o.pidx[0..o.pending], o.counts[0..o.pending]) |pi, *count| {
                    try c.noteUnacked(pi, count);
                    c.releaseConn(pi);
                }
                o.pending = 0;
            } else if (o.corr >= 0 and c.conns.contains(o.ckey)) {
                var results: std.AutoHashMapUnmanaged(i32, ProduceResult) = .empty;
                defer results.deinit(c.alloc);
                if (c.produceRecv(c.conns.get(o.ckey).?, o.corr, &results, .{
                    .node = @intCast(o.ckey >> 32),
                    .pidx = o.pidx[0..o.pending],
                    .counts = o.counts[0..o.pending],
                })) |frame| {
                    defer c.alloc.free(frame);
                    o.corr = -1;
                    c.recordAck(o.sent);
                    for (o.pidx[0..o.pending]) |pi| {
                        if (c.needsProducerReset(results.get(pi).?.code)) c.producer_reset_pending = true;
                    }
                    var failed: ?struct { pidx: i32, batch_len: usize, result: ProduceResult } = null;
                    var left: usize = 0;
                    for (o.pidx[0..o.pending], o.batches[0..o.pending], o.counts[0..o.pending]) |pi, b, count| {
                        const result = results.get(pi).?;
                        const reset = c.needsProducerReset(result.code);
                        switch (result.code) {
                            .none, .duplicate_sequence_number => c.releaseConn(pi),
                            else => if (reset or result.code.retriable()) {
                                o.pidx[left] = pi;
                                o.batches[left] = b;
                                o.counts[left] = count;
                                left += 1;
                                // Replay later sequences behind the failed batch.
                                if (c.producer_inited and !c.producer_reset_pending and c.inflight.get(pi).?.n > 1) c.dropConn(o.ckey);
                            } else {
                                c.releaseConn(pi);
                                if (failed == null) failed = .{ .pidx = pi, .batch_len = b.len, .result = result };
                            },
                        }
                    }
                    o.pending = left;
                    if (failed) |f| {
                        c.produceErr(topic, f.pidx, f.result, f.batch_len);
                        return error.ProduceFailed;
                    }
                } else |err| {
                    c.dropConn(o.ckey);
                    if (err == error.CommandDeadlineExceeded or c.commandDeadlineExpired()) return error.CommandDeadlineExceeded;
                }
            }
            if (idle and c.producer_reset_pending) return;
            if (idle and o.pending != 0) continue;
            try retry.ensureUnusedCapacity(c.alloc, o.pending);
            for (o.pidx[0..o.pending], o.batches[0..o.pending], o.counts[0..o.pending]) |pi, b, count| {
                // The batch slice refers to the encoder's owned, mutable bytes.
                retry.appendAssumeCapacity(.{ .pidx = pi, .batch = @constCast(b), .count = count, .queued = queued });
                c.releaseConn(pi);
            }
            c.outstanding_bytes -= o.bytes;
            done += 1;
        }

        if (retry.items.len == 0) return;
        var budget: Retry = .{ .window_ms = c.cfg.delivery_timeout_ms };
        while (retry.items.len > 0) {
            try c.checkCommandDeadline();
            // Each batch has its own delivery deadline; wait no longer than
            // the earliest one still pending.
            var oldest = retry.items[0].queued;
            for (retry.items[1..]) |pending| {
                if (pending.queued.nanoseconds < oldest.nanoseconds) oldest = pending.queued;
            }
            budget.started = oldest;
            if (!budget.pause(c)) break;
            if (c.produce_stop) |flag| if (flag.load(.acquire)) return error.Interrupted;
            c.produce_retries += retry.items.len;
            c.vlog("retrying {d} batch(es) after metadata refresh", .{retry.items.len});
            {
                const previous = c.boundBy(c.deliveryDeadline(oldest));
                defer c.group_deadline = previous;
                c.refreshMetadata(topic) catch continue;
            }

            if (c.producer_reset_pending) {
                {
                    const deadline = c.deliveryDeadline(oldest);
                    const previous = c.boundBy(deadline);
                    defer c.group_deadline = previous;
                    c.initProducerId(&budget) catch |err| {
                        _ = c.groupRemainingMs() catch break;
                        return err;
                    };
                }
                c.seqs.clearRetainingCapacity();
                for (retry.items) |pp| {
                    const entry = try c.seqs.getOrPut(c.alloc, pp.pidx);
                    if (!entry.found_existing) entry.value_ptr.* = .{};
                    const seq = &entry.value_ptr.next;
                    protocol.resetRecordBatchProducer(pp.batch, c.producer_id, c.producer_epoch, seq.*);
                    seq.* = advanceSequence(seq.*, pp.count);
                }
                c.producer_reset_pending = false;
            }

            const items = try retry.toOwnedSlice(c.alloc);
            defer c.alloc.free(items);
            for (items, 0..) |*pp, i| {
                // Retry ready brokers first, preserving per-partition order.
                if (c.produce_throttles.count() > 0 and c.throttleUntil(pp.pidx) > std.Io.Timestamp.now(c.io, .awake).nanoseconds) {
                    var best = i;
                    for (items[i + 1 ..], i + 1..) |candidate, j| {
                        if (c.throttleUntil(candidate.pidx) < c.throttleUntil(items[best].pidx)) best = j;
                    }
                    std.mem.rotate(PendingPart, items[i .. best + 1], best - i);
                }
                // A later sequence must not pass an earlier failed batch.
                var blocked = false;
                for (retry.items) |pending| {
                    if (pending.pidx == pp.pidx) {
                        blocked = true;
                        break;
                    }
                }
                if (blocked) {
                    try retry.append(c.alloc, pp.*);
                    continue;
                }
                if (c.partitionLeader(pp.pidx)) |node| try c.waitForProduce(node, pp.queued);
                const deadline = c.deliveryDeadline(pp.queued);
                const claim = c.claimConn(pp.pidx) catch {
                    try retry.append(c.alloc, pp.*);
                    continue;
                };
                defer c.releaseConn(pp.pidx);
                const conn = blk: {
                    const previous = c.boundBy(deadline);
                    defer c.group_deadline = previous;
                    break :blk c.connFor(claim.node, claim.key);
                } catch {
                    try retry.append(c.alloc, pp.*);
                    continue;
                };
                if (std.Io.Timestamp.now(c.io, .awake).nanoseconds >= deadline.nanoseconds) {
                    try retry.append(c.alloc, pp.*);
                    continue;
                }
                const corr = c.sendProduceBatches(conn, claim.key, topic, &.{pp.pidx}, &.{pp.batch}) catch {
                    c.markProduceUnsettled();
                    c.dropConn(claim.key);
                    try retry.append(c.alloc, pp.*);
                    continue;
                };
                if (c.cfg.acks == .none) {
                    try c.noteUnacked(pp.pidx, &pp.count);
                    continue;
                }
                const sent = std.Io.Timestamp.now(c.io, .awake);
                var results: std.AutoHashMapUnmanaged(i32, ProduceResult) = .empty;
                defer results.deinit(c.alloc);
                const frame = c.produceRecv(conn, corr, &results, .{
                    .node = claim.node,
                    .pidx = &.{pp.pidx},
                    .counts = (&pp.count)[0..1],
                }) catch {
                    c.markProduceUnsettled();
                    c.dropConn(claim.key);
                    try retry.append(c.alloc, pp.*);
                    continue;
                };
                defer c.alloc.free(frame);
                c.recordAck(sent);
                const result = results.get(pp.pidx).?;
                const code = result.code;
                switch (code) {
                    .none, .duplicate_sequence_number => {},
                    else => if (c.needsProducerReset(code)) {
                        c.producer_reset_pending = true;
                        try retry.appendSlice(c.alloc, items[i..]);
                        break;
                    } else if (code.retriable()) {
                        try retry.append(c.alloc, pp.*);
                    } else {
                        c.produceErr(topic, pp.pidx, result, pp.batch.len);
                        return error.ProduceFailed;
                    },
                }
            }
        }
        if (retry.items.len > 0) {
            c.setErr("produce to {s}: delivery timed out after {d}ms", .{ topic, c.cfg.delivery_timeout_ms });
            return error.ProduceFailed;
        }
    }

    fn deliveryDeadline(c: *const Client, queued: std.Io.Timestamp) std.Io.Timestamp {
        return queued.addDuration(.fromMilliseconds(@intCast(c.cfg.delivery_timeout_ms)));
    }

    /// Tighten group_deadline to `deadline`, returning the value to restore.
    fn boundBy(c: *Client, deadline: std.Io.Timestamp) ?std.Io.Timestamp {
        const previous = c.group_deadline;
        if (previous == null or deadline.nanoseconds < previous.?.nanoseconds) c.group_deadline = deadline;
        return previous;
    }

    /// Mean send-complete→response time across acked ProduceRequests, or
    /// null when nothing received a response.
    pub fn avgAckMs(c: *const Client) ?f64 {
        if (c.produce_acked == 0) return null;
        return @as(f64, @floatFromInt(c.produce_ack_ns)) /
            @as(f64, @floatFromInt(c.produce_acked)) / 1e6;
    }

    fn noteUnacked(c: *Client, pidx: i32, count: *u32) !void {
        try c.notePartitionAck(pidx, null);
        c.acked_records += count.*;
        count.* = 0;
    }

    fn recordAck(c: *Client, sent: std.Io.Timestamp) void {
        c.produce_ack_ns += ackNanos(sent, std.Io.Timestamp.now(c.io, .awake));
        c.produce_acked += 1;
    }

    pub fn partitionInfo(c: *const Client, pidx: i32) ?Partition {
        for (c.partitions.items) |p|
            if (p.index == pidx) return p;
        return null;
    }

    pub fn partitionLeader(c: *const Client, pidx: i32) ?i32 {
        const p = c.partitionInfo(pidx) orelse return null;
        return if (p.leader >= 0) p.leader else null;
    }

    fn dropControl(c: *Client) void {
        if (c.control) |old| {
            old.close();
            c.alloc.destroy(old);
            c.control = null;
        }
    }

    /// Rebuild control through discovered brokers, then configured bootstrap
    /// servers, with the full handshake.
    fn reconnectControl(c: *Client) !void {
        _ = try c.reconnectControlAt(0);
    }

    fn reconnectControlAt(c: *Client, start: usize) !usize {
        c.dropControl();
        const count = c.brokers.count();
        var tried: usize = 0;
        while (tried < count) : (tried += 1) {
            if (c.txn_stop) |flag| if (flag.load(.acquire)) return error.Interrupted;
            const node = c.brokerNodeAt(start +% tried) orelse break;
            const addr = c.brokers.get(node) orelse continue;
            const conn = c.connectOne(addr.host, addr.port, .control) catch continue;
            c.control = conn;
            c.vlog("control connected {s}:{d}", .{ addr.host, addr.port });
            return tried;
        }
        if (c.txn_stop) |flag| if (flag.load(.acquire)) return error.Interrupted;
        try c.bootstrap();
        return count;
    }

    pub fn sleep(c: *Client, ms: u64) void {
        _ = c.sleepAbortable(ms);
    }

    pub fn sleepAbortable(c: *Client, ms: u64) bool {
        if (c.wait_hook == null or ms == 0) {
            std.Io.sleep(c.io, .fromMilliseconds(@intCast(ms)), .awake) catch {};
            return false;
        }
        const end = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(@intCast(ms)));
        var post_deadline_checked = false;
        while (true) {
            const now = std.Io.Timestamp.now(c.io, .awake);
            const left_ns = now.durationTo(end).nanoseconds;
            var watched_fd: ?std.posix.socket_t = null;
            var due_ns: ?i96 = null;
            if (c.wait_hook) |hook| {
                if (hook.watch_fd) |wf| watched_fd = wf(hook.ctx);
                if (hook.next_due(hook.ctx)) |due| {
                    due_ns = now.durationTo(due).nanoseconds;
                }
            }
            if (left_ns <= 0) {
                if (watched_fd == null) {
                    if (!post_deadline_checked) {
                        post_deadline_checked = true;
                        if (due_ns) |until_ns| if (until_ns <= 0) {
                            if (c.wait_hook.?.tick(c.wait_hook.?.ctx)) return true;
                            continue;
                        };
                    }
                    return false;
                }
                post_deadline_checked = true;
            }
            if (due_ns) |until_ns| if (until_ns <= 0) {
                if (c.wait_hook.?.tick(c.wait_hook.?.ctx)) return true;
                continue;
            };
            var step: u64 = if (left_ns > 0) @intCast(@divTrunc(left_ns + std.time.ns_per_ms - 1, std.time.ns_per_ms)) else std.math.maxInt(u64);
            var hook_due = false;
            if (due_ns) |until_ns| {
                const until: u64 = @intCast(@divTrunc(until_ns + std.time.ns_per_ms - 1, std.time.ns_per_ms));
                if (until <= step) {
                    step = until;
                    hook_due = true;
                }
            }
            if (step == std.math.maxInt(u64)) return false;
            if (watched_fd) |wfd| {
                var fds = [_]std.posix.pollfd{.{ .fd = wfd, .events = std.posix.POLL.IN, .revents = 0 }};
                const rc = std.posix.poll(&fds, @intCast(@min(step, std.math.maxInt(i32)))) catch 0;
                if (rc > 0 or hook_due) if (c.wait_hook) |hook| if (hook.tick(hook.ctx)) return true;
            } else {
                std.Io.sleep(c.io, .fromMilliseconds(@intCast(step)), .awake) catch {};
                if (hook_due) if (c.wait_hook) |hook| if (hook.tick(hook.ctx)) return true;
            }
        }
    }

    pub fn connFor(c: *Client, node: i32, key: u64) !*Conn {
        if (node < 0) return error.MetadataFailed;
        if (c.conns.get(key)) |conn| {
            if (!conn.closed) return conn;
            c.dropConn(key);
        }
        const addr = c.brokers.get(node) orelse {
            c.setErr("no address for broker node {d}", .{node});
            return error.MetadataFailed;
        };
        const role: ConnectionRole = if (c.operation == .describe_group and key == connKey(node, 0xFFFF_FFFE)) .group_coordinator else .broker;
        const conn = try c.connectOne(addr.host, addr.port, role);
        errdefer {
            conn.close();
            c.alloc.destroy(conn);
        }
        c.vlog("connected broker {d} at {s}:{d}", .{ node, addr.host, addr.port });
        try c.conns.put(c.alloc, key, conn);
        return conn;
    }

    pub fn dropConn(c: *Client, key: u64) void {
        if (c.conns.fetchRemove(key)) |kv| {
            for (c.outstanding.items) |*o| {
                if (o.ckey == key and o.corr >= 0) {
                    c.markProduceUnsettledFrom(o.sent);
                    o.corr = -1;
                }
            }
            c.vlog("dropping connection to broker {d}", .{key >> 32});
            kv.value.close();
            c.alloc.destroy(kv.value);
        }
    }

    pub fn dropNode(c: *Client, node: i32) void {
        if (node < 0) return;
        while (true) {
            var keys = c.conns.keyIterator();
            var found: ?u64 = null;
            while (keys.next()) |key| {
                if (key.* >> 32 == @as(u32, @intCast(node))) {
                    found = key.*;
                    break;
                }
            }
            c.dropConn(found orelse return);
        }
    }

    /// Send a ProduceRequest covering `pidx`/`batches` (one batch per
    /// partition) on `conn` without waiting for the response; returns the
    /// correlation id. Batch bytes are spliced into the frame verbatim —
    /// never copied into a contiguous request buffer.
    fn sendProduceBatches(
        c: *Client,
        conn: *Conn,
        key: u64,
        topic: []const u8,
        pidx: []const i32,
        batches: []const []const u8,
    ) !i32 {
        if (c.saslRenewalDue(conn) and !c.hasProduceResponses(key)) try c.renewSasl(conn);
        transport.setTimeout(conn, c.cfg.request_timeout_ms + 1000);
        c.produce_requests += 1;
        var parts: std.ArrayListUnmanaged([]const u8) = .empty;
        defer parts.deinit(c.alloc);
        // Small per-partition prefix/tail encoders kept alive until the send
        // completes; their written() slices are the parts.
        var keep: std.ArrayListUnmanaged(Encoder) = .empty;
        defer {
            for (keep.items) |*k| k.deinit();
            keep.deinit(c.alloc);
        }

        var head = Encoder.init(c.alloc);
        const ver = if (c.txn_v2) protocol.version.produce_tv2 else protocol.version.produce;
        try protocol.encodeRequestHeader(&head, protocol.api_key.produce, ver, true, c.cfg.client_id);
        try head.compactString(c.txn_id); // transactional_id
        try head.i16v(@backingInt(c.cfg.acks));
        try head.i32v(@intCast(c.cfg.request_timeout_ms));
        try head.compactArrayLen(1); // one topic
        try head.compactString(topic);
        try head.compactArrayLen(pidx.len);
        try keep.append(c.alloc, head);
        try parts.append(c.alloc, keep.items[keep.items.len - 1].written());

        for (pidx, batches) |p, b| {
            var ph = Encoder.init(c.alloc);
            try ph.i32v(p);
            try ph.uvarint(b.len + 1); // compact records length
            try keep.append(c.alloc, ph);
            try parts.append(c.alloc, keep.items[keep.items.len - 1].written());
            try parts.append(c.alloc, b);
            try parts.append(c.alloc, &.{0}); // partition tags
        }

        var tail = Encoder.init(c.alloc);
        try tail.tagBuffer(); // topic tags
        try tail.tagBuffer(); // request tags
        try keep.append(c.alloc, tail);
        try parts.append(c.alloc, keep.items[keep.items.len - 1].written());

        if (c.txn_v2 and c.txn_produce_state == .idle) c.txn_produce_state = .attempted;
        try transport.sendv(conn, parts.items);
        return protocol.lastCorrelationId();
    }

    fn throttleUntil(c: *Client, pidx: i32) i96 {
        if (c.produce_throttles.count() == 0) return 0;
        const node = c.produceLeader(pidx) orelse return 0;
        return if (c.produce_throttles.get(node)) |until| until.nanoseconds else 0;
    }

    fn waitForProduce(c: *Client, node: i32, retry_start: ?std.Io.Timestamp) !void {
        const until = c.produce_throttles.get(node) orelse return;
        while (true) {
            if (c.produce_stop) |stop| if (stop.load(.acquire)) return error.Interrupted;
            const now = std.Io.Timestamp.now(c.io, .awake);
            const left = now.durationTo(until).nanoseconds;
            if (left <= 0) break;
            if (retry_start) |start| {
                if (start.durationTo(until).toMilliseconds() >= c.cfg.delivery_timeout_ms) {
                    c.setErr("broker {d} throttle exceeds the produce retry deadline", .{node});
                    return error.ProduceFailed;
                }
            }
            const ms = std.math.divCeil(i96, left, std.time.ns_per_ms) catch unreachable;
            c.sleep(@intCast(if (c.produce_stop == null) ms else @min(50, ms)));
        }
        _ = c.produce_throttles.remove(node);
    }

    const ProduceAck = struct { node: i32 = 0, pidx: []const i32, counts: []u32 };

    /// Read the ProduceResponse for correlation id `corr`. The caller owns
    /// the returned frame, which holds the per-partition result messages.
    fn produceRecv(
        c: *Client,
        conn: *Conn,
        corr: i32,
        results: *std.AutoHashMapUnmanaged(i32, ProduceResult),
        ack: ?ProduceAck,
    ) ![]u8 {
        const prev_cancel = conn.net_reader.cancellation;
        if (c.command_deadline) |cmd_dl| {
            const stop = if (prev_cancel) |pc| pc.stop else c.produce_stop;
            const dl: std.Io.Timestamp = if (prev_cancel) |pc|
                .{ .nanoseconds = @min(pc.deadline.nanoseconds, cmd_dl.nanoseconds) }
            else
                cmd_dl;
            conn.setReadCancellation(stop, dl);
        }
        defer conn.net_reader.cancellation = prev_cancel;
        const resp = transport.recv(conn, c.alloc, corr, true) catch |err| {
            if (err == error.IoTimedOut and c.commandDeadlineExpired()) return error.CommandDeadlineExceeded;
            return err;
        };
        errdefer c.alloc.free(resp.frame);
        try c.parseProduceResponse(resp.body, results, ack);
        return resp.frame;
    }

    fn parseProduceResponse(
        c: *Client,
        body: []const u8,
        results: *std.AutoHashMapUnmanaged(i32, ProduceResult),
        ack: ?ProduceAck,
    ) !void {
        var d = Decoder.init(body);
        const ntopics = try d.compactArrayLen();
        var t: i64 = 0;
        while (t < ntopics) : (t += 1) {
            _ = try d.compactString(); // name
            const nparts = try d.compactArrayLen();
            var p: i64 = 0;
            while (p < nparts) : (p += 1) {
                const pidx = try d.i32v();
                const code: protocol.ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
                const base_offset = try d.i64v();
                _ = try d.i64v(); // log_append_time_ms
                _ = try d.i64v(); // log_start_offset
                const nerrs = try d.compactArrayLen(); // record_errors
                var r: i64 = 0;
                while (r < nerrs) : (r += 1) {
                    _ = try d.i32v();
                    _ = try d.compactString();
                    try d.tagBuffer();
                }
                const message = try d.compactString();
                try d.tagBuffer(); // partition tags
                try results.put(c.alloc, pidx, .{ .code = code, .message = message, .base_offset = base_offset });
                if (c.txn_v2 and (code == .none or code == .duplicate_sequence_number))
                    c.txn_produce_state = .acknowledged;
                if (c.txn_id != null) c.recordFenced(code);
            }
            try d.tagBuffer(); // topic tags
        }
        const throttle = try d.i32v();
        try d.tagBuffer();
        if (ack) |batch| {
            for (batch.pidx) |pidx| {
                if (!results.contains(pidx)) return error.MalformedResponse;
            }
        }
        if (throttle > 0) {
            if (ack) |batch| {
                const until = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(throttle));
                const entry = try c.produce_throttles.getOrPut(c.alloc, batch.node);
                if (!entry.found_existing or entry.value_ptr.durationTo(until).nanoseconds > 0)
                    entry.value_ptr.* = until;
            }
            if (term.color.enabled)
                std.debug.print("{s}kite:{s} broker throttled produce {d}ms\n", .{ term.yellow, term.reset, throttle })
            else
                std.debug.print("kite: broker throttled produce {d}ms\n", .{throttle});
        }
        if (ack) |batch| {
            for (batch.pidx, batch.counts) |pidx, *count| {
                if (count.* == 0) continue;
                const result = results.get(pidx).?;
                switch (result.code) {
                    .none, .duplicate_sequence_number => {
                        const last: ?i64 = if (result.base_offset >= 0)
                            std.math.add(i64, result.base_offset, @as(i64, count.*) - 1) catch null
                        else
                            null;
                        try c.notePartitionAck(pidx, last);
                        if (c.seqs.getPtr(pidx)) |seq| seq.established = true;
                        if (last) |offset| {
                            if (c.last_offset == null or offset > c.last_offset.?) c.last_offset = offset;
                        }
                        c.acked_records += count.*;
                        count.* = 0;
                    },
                    else => {},
                }
            }
        }
    }
};

fn encodeProduceResponse(e: *Encoder, pidx: i32, code: protocol.ErrorCode, base_offset: i64) !void {
    try e.compactArrayLen(1);
    try e.compactString("topic");
    try e.compactArrayLen(1);
    try encodeProducePartitionResponse(e, pidx, code, base_offset);
    try e.tagBuffer(); // topic tags
    try e.i32v(0); // throttle_time_ms
    try e.tagBuffer(); // response tags
}

fn encodeProducePartitionResponse(e: *Encoder, pidx: i32, code: protocol.ErrorCode, base_offset: i64) !void {
    try e.i32v(pidx);
    try e.i16v(@backingInt(code));
    try e.i64v(base_offset);
    try e.i64v(-1); // log_append_time_ms
    try e.i64v(-1); // log_start_offset
    try e.compactArrayLen(0); // record_errors
    try e.compactString(null);
    try e.tagBuffer(); // partition tags
}

test "produce batches partitions on one broker socket and retries only the failed partition" {
    const check = struct {
        fn write(w: *std.Io.Writer, e: *Encoder) !void {
            var len: [4]u8 = undefined;
            std.mem.writeInt(u32, &len, @intCast(e.written().len), .big);
            try w.writeAll(&len);
            try w.writeAll(e.written());
            try w.flush();
        }

        fn request(r: *std.Io.Reader, corr: i32, partitions: []const i32) !void {
            const len = std.mem.readInt(u32, try r.takeArray(4), .big);
            var buf: [1024]u8 = undefined;
            try std.testing.expect(len <= buf.len);
            try r.readSliceAll(buf[0..len]);
            var d = Decoder.init(buf[0..len]);
            try std.testing.expectEqual(protocol.api_key.produce, try d.i16v());
            try std.testing.expectEqual(protocol.version.produce, try d.i16v());
            try std.testing.expectEqual(corr, try d.i32v());
            try d.skip(@intCast(try d.i16v())); // client id
            try d.tagBuffer();
            try std.testing.expectEqual(null, try d.compactString()); // transactional id
            try std.testing.expectEqual(-1, try d.i16v()); // acks
            try d.skip(4); // timeout
            try std.testing.expectEqual(1, try d.compactArrayLen());
            try std.testing.expectEqualStrings("topic", (try d.compactString()).?);
            try std.testing.expectEqual(@as(i64, @intCast(partitions.len)), try d.compactArrayLen());
            for (partitions) |pidx| {
                try std.testing.expectEqual(pidx, try d.i32v());
                try std.testing.expect((try d.compactBytes()).?.len > 0);
                try d.tagBuffer();
            }
            try d.tagBuffer();
            try d.tagBuffer();
            try std.testing.expectEqual(len, d.pos);
        }
    };
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    try c.produceEnqueue("topic", &.{}, &.{});
    try std.testing.expectEqual(0, c.produce_requests);

    c.producer_inited = true;
    c.producer_id = 1;
    c.producer_epoch = 0;
    for (0..2) |i| try c.partitions.append(alloc, .{ .index = @intCast(i), .leader = 1 });
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    const port = server.socket.address.getPort();
    const conn = try transport.connect(io, alloc, &env, "127.0.0.1", port, null, null);
    try c.conns.put(alloc, Client.connKey(1, 0), conn);
    const peer = try server.accept(io);
    defer peer.close(io);
    c.control = try transport.connect(io, alloc, &env, "127.0.0.1", port, null, null);
    const control_peer = try server.accept(io);
    defer control_peer.close(io);

    const records: []const protocol.Record = &.{.{ .value = "value" }};
    try c.produceEnqueue("topic", &.{ 0, 1 }, &.{ records, records });
    try std.testing.expectEqual(1, c.produce_requests);
    try std.testing.expectEqual(1, c.conns.count());
    const corr = c.outstanding.items[0].corr;
    var rbuf: [1024]u8 = undefined;
    var reader = peer.reader(io, &rbuf);
    try check.request(&reader.interface, corr, &.{ 0, 1 });

    var body = Encoder.init(alloc);
    defer body.deinit();
    try body.i32v(corr);
    try body.tagBuffer();
    try body.compactArrayLen(1);
    try body.compactString("topic");
    try body.compactArrayLen(2);
    try encodeProducePartitionResponse(&body, 1, .not_leader_or_follower, -1);
    try encodeProducePartitionResponse(&body, 0, .none, 10);
    try body.tagBuffer();
    try body.i32v(0);
    try body.tagBuffer();
    var wbuf: [256]u8 = undefined;
    var writer = peer.writer(io, &wbuf);
    try check.write(&writer.interface, &body);
    try std.testing.expect(!try c.produceDrainReady("topic"));
    try std.testing.expectEqual(1, c.acked_records);
    try std.testing.expectEqual(1, c.outstanding.items[0].pending);
    try std.testing.expect(!c.inflight.contains(0));
    try std.testing.expect(c.seqs.get(0).?.established);
    try std.testing.expect(!c.seqs.get(1).?.established);

    // The retry refreshes metadata, then uses the same socket for partition 1.
    body.reset();
    try body.i32v(corr + 1);
    try body.tagBuffer();
    try body.i32v(0); // throttle
    try body.compactArrayLen(1);
    try body.i32v(1);
    try body.compactString("127.0.0.1");
    try body.i32v(port);
    try body.compactString(null); // rack
    try body.tagBuffer();
    try body.compactString(null); // cluster id
    try body.i32v(1); // controller
    try body.compactArrayLen(1);
    try body.i16v(0); // topic error
    try body.compactString("topic");
    try body.raw(&@as([16]u8, @splat(0)));
    try body.boolean(false);
    try body.compactArrayLen(2);
    for (0..2) |i| {
        try body.i16v(0);
        try body.i32v(@intCast(i));
        try body.i32v(1);
        try body.i32v(0);
        for (0..3) |_| try body.compactArrayLen(0);
        try body.tagBuffer();
    }
    try body.i32v(0);
    try body.tagBuffer();
    try body.tagBuffer();
    var cwbuf: [256]u8 = undefined;
    var control_writer = control_peer.writer(io, &cwbuf);
    try check.write(&control_writer.interface, &body);
    body.reset();
    try body.i32v(corr + 2);
    try body.tagBuffer();
    try encodeProduceResponse(&body, 1, .none, 20);
    try check.write(&writer.interface, &body);
    try c.produceDrain("topic");
    try check.request(&reader.interface, corr + 2, &.{1});
    try std.testing.expectEqual(2, c.produce_requests);
    try std.testing.expectEqual(1, c.produce_retries);
    try std.testing.expectEqual(2, c.acked_records);
    try std.testing.expectEqual(0, c.inflight.count());
    try std.testing.expectEqual(0, c.outstanding_bytes);
    try std.testing.expectEqualSlices(Client.PartOffset, &.{
        .{ .pidx = 0, .offset = 10 },
        .{ .pidx = 1, .offset = 20 },
    }, c.last_offsets.items);

    try c.produceEnqueue("topic", &.{ 0, 1 }, &.{ records, records });
    body.reset();
    try body.i32v(c.outstanding.items[0].corr);
    try body.tagBuffer();
    try body.compactArrayLen(1);
    try body.compactString("topic");
    try body.compactArrayLen(2);
    try encodeProducePartitionResponse(&body, 0, .message_too_large, -1);
    try encodeProducePartitionResponse(&body, 1, .none, 21);
    try body.tagBuffer();
    try body.i32v(0);
    try body.tagBuffer();
    try check.write(&writer.interface, &body);
    try std.testing.expectError(error.ProduceFailed, c.produceDrain("topic"));
    try std.testing.expectEqual(3, c.acked_records);
    try std.testing.expectEqual(0, c.inflight.count());
}

test "idempotent produce replaces rejected identity and resequences only unacknowledged batches" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Broker = struct {
        fn write(peer: std.Io.net.Stream, e: *Encoder) !void {
            var len: [4]u8 = undefined;
            std.mem.writeInt(u32, &len, @intCast(e.written().len), .big);
            var buf: [256]u8 = undefined;
            var writer = peer.writer(io, &buf);
            try writer.interface.writeAll(&len);
            try writer.interface.writeAll(e.written());
            try writer.interface.flush();
        }

        fn header(e: *Encoder, corr: i32) !void {
            e.reset();
            try e.i32v(corr);
            try e.tagBuffer();
        }

        fn produce(peer: std.Io.net.Stream, e: *Encoder, corr: i32, pidx: i32, code: protocol.ErrorCode, mixed: bool) !void {
            try header(e, corr);
            if (mixed) {
                try e.compactArrayLen(1);
                try e.compactString("topic");
                try e.compactArrayLen(2);
                try encodeProducePartitionResponse(e, pidx, code, -1);
                try encodeProducePartitionResponse(e, 1, .none, 10);
                try e.tagBuffer();
                try e.i32v(0);
                try e.tagBuffer();
            } else {
                try encodeProduceResponse(e, pidx, code, if (code == .none) 10 else -1);
            }
            try write(peer, e);
        }

        fn metadata(peer: std.Io.net.Stream, e: *Encoder, corr: i32, port: u16) !void {
            try header(e, corr);
            try e.i32v(0); // throttle
            try e.compactArrayLen(1);
            try e.i32v(1); // node
            try e.compactString("127.0.0.1");
            try e.i32v(port);
            try e.compactString(null); // rack
            try e.tagBuffer();
            try e.compactString(null); // cluster id
            try e.i32v(1); // controller
            try e.compactArrayLen(1);
            try e.i16v(0);
            try e.compactString("topic");
            try e.raw(&@as([16]u8, @splat(0)));
            try e.u8v(0); // internal
            try e.compactArrayLen(2);
            for (0..2) |p| {
                try e.i16v(0);
                try e.i32v(@intCast(p));
                try e.i32v(1); // leader
                try e.i32v(0); // epoch
                for (0..3) |_| try e.compactArrayLen(0);
                try e.tagBuffer();
            }
            try e.i32v(0); // topic authorized operations
            try e.tagBuffer();
            try e.tagBuffer();
            try write(peer, e);
        }

        fn initId(peer: std.Io.net.Stream, e: *Encoder, corr: i32, pid: i64) !void {
            try header(e, corr);
            try e.i32v(0); // throttle
            try e.i16v(0);
            try e.i64v(pid);
            try e.i16v(4);
            try e.tagBuffer();
            try write(peer, e);
        }

        fn checkRequest(reader: *std.Io.Reader, count: i32, sequence: i32, pid: i64, epoch: i16, mixed: bool) !void {
            const len = std.mem.readInt(u32, try reader.takeArray(4), .big);
            var data: [256]u8 = undefined;
            try std.testing.expect(len <= data.len);
            try reader.readSliceAll(data[0..len]);
            var d = Decoder.init(data[0..len]);
            try std.testing.expectEqual(protocol.api_key.produce, try d.i16v());
            try d.skip(6); // version, correlation
            try d.skip(@intCast(try d.i16v())); // client id
            try d.tagBuffer();
            try std.testing.expectEqual(null, try d.compactString()); // transactional id
            try d.skip(6); // acks, timeout
            try std.testing.expectEqual(1, try d.compactArrayLen());
            try std.testing.expectEqualStrings("topic", (try d.compactString()).?);
            try std.testing.expectEqual(@as(i64, if (mixed) 2 else 1), try d.compactArrayLen());
            try std.testing.expectEqual(0, try d.i32v());
            const batch = (try d.compactBytes()).?;
            try std.testing.expectEqual(pid, std.mem.readInt(i64, batch[43..51], .big));
            try std.testing.expectEqual(epoch, std.mem.readInt(i16, batch[51..53], .big));
            try std.testing.expectEqual(sequence, std.mem.readInt(i32, batch[53..57], .big));
            try std.testing.expectEqual(count, std.mem.readInt(i32, batch[57..61], .big));
            try std.testing.expectEqual(protocol.crc32c(batch[21..]), std.mem.readInt(u32, batch[17..21], .big));
        }
    };
    const codes = [_]protocol.ErrorCode{ .unknown_producer_id, .out_of_order_sequence_number, .invalid_producer_epoch };
    for (codes) |code| {
        for ([_]bool{ false, true }) |transactional| {
            var env: std.process.Environ.Map = .init(alloc);
            defer env.deinit();
            const cfg: config.Config = .{ .bootstrap_servers = &.{}, .enable_idempotence = true };
            var c = Client.init(alloc, io, &env, &cfg);
            defer c.deinit();
            c.producer_id = 1;
            c.producer_epoch = 2;
            c.producer_inited = true;
            if (transactional) {
                c.txn_id = "txn";
                try c.txn_added_parts.put(alloc, 0, {});
            }
            try c.partitions.appendSlice(alloc, &.{ .{ .index = 0, .leader = 1 }, .{ .index = 1, .leader = 1 } });
            try c.seqs.put(alloc, 0, .{ .next = 5, .established = true });

            const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
            var server = try addr.listen(io, .{});
            defer server.deinit(io);
            const port = server.socket.address.getPort();
            var peers: [2]std.Io.net.Stream = undefined;
            var n_peers: usize = 0;
            defer for (peers[0..n_peers]) |peer| peer.close(io);
            for (0..if (transactional) @as(usize, 1) else peers.len) |slot| {
                const conn = try transport.connect(io, alloc, &env, "127.0.0.1", port, null, null);
                if (slot == 1)
                    c.control = conn
                else
                    try c.conns.put(alloc, Client.connKey(1, @intCast(slot)), conn);
                peers[slot] = try server.accept(io);
                n_peers += 1;
            }

            const records: []const protocol.Record = &.{ .{ .value = "one" }, .{ .value = "two" } };
            if (transactional)
                try c.produceEnqueue("topic", &.{0}, &.{records})
            else {
                try c.produceDrain("topic");
                try c.produceEnqueue("topic", &.{ 0, 1, 0 }, &.{ records, records[0..1], records[0..1] });
            }
            var e = Encoder.init(alloc);
            defer e.deinit();
            try Broker.produce(peers[0], &e, c.outstanding.items[0].corr, 0, code, !transactional);
            if (transactional) {
                try std.testing.expectError(error.ProduceFailed, c.produceDrain("topic"));
                try std.testing.expect(std.mem.endsWith(u8, c.errDetail(), code.name()));
                try std.testing.expectEqual(code == .invalid_producer_epoch, c.txn_fenced);
                try std.testing.expectEqual(0, c.produce_retries);
                continue;
            }

            if (code == .unknown_producer_id) {
                try std.testing.expect(!try c.produceDrainReady("topic"));
                try std.testing.expect(c.producer_reset_pending);
                try std.testing.expectEqual(0, c.produce_retries);
            }
            try Broker.produce(peers[0], &e, c.outstanding.items[1].corr, 0, .out_of_order_sequence_number, false);
            try c.api_ranges.put(alloc, protocol.api_key.init_producer_id, .{ .min = 0, .max = protocol.version.init_producer_id });
            const corr = protocol.lastCorrelationId();
            try Broker.metadata(peers[1], &e, corr + 1, port);
            try Broker.initId(peers[1], &e, corr + 2, 25);
            const reset_again = code == .invalid_producer_epoch;
            if (reset_again) {
                try Broker.produce(peers[0], &e, corr + 3, 0, .unknown_producer_id, false);
                try Broker.metadata(peers[1], &e, corr + 4, port);
                try Broker.initId(peers[1], &e, corr + 5, 26);
                try Broker.produce(peers[0], &e, corr + 6, 0, .none, false);
                try Broker.produce(peers[0], &e, corr + 7, 0, .none, false);
            } else {
                try Broker.produce(peers[0], &e, corr + 3, 0, .none, false);
                try Broker.produce(peers[0], &e, corr + 4, 0, .none, false);
            }
            try c.produceDrain("topic");

            try std.testing.expectEqual(4, c.acked_records);
            try std.testing.expectEqual(@as(u64, if (reset_again) 4 else 2), c.produce_retries);
            try std.testing.expectEqual(0, c.outstanding.items.len);
            try std.testing.expectEqual(3, c.seqs.get(0).?.next);
            try std.testing.expect(c.seqs.get(0).?.established);
            try std.testing.expect(!c.seqs.contains(1));
            try std.testing.expect(!c.txn_fenced);
            try std.testing.expect(!c.producer_reset_pending);

            var buf: [256]u8 = undefined;
            var reader = peers[0].reader(io, &buf);
            try Broker.checkRequest(&reader.interface, 2, 5, 1, 2, true);
            try Broker.checkRequest(&reader.interface, 1, 7, 1, 2, false);
            try Broker.checkRequest(&reader.interface, 2, 0, 25, 4, false);
            if (reset_again) try Broker.checkRequest(&reader.interface, 2, 0, 26, 4, false);
            try Broker.checkRequest(&reader.interface, 1, 2, if (reset_again) 26 else 25, 4, false);
        }
    }
}

test "idempotent produce waits for the first ack before pipelining a partition" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    c.producer_id = 1;
    c.producer_epoch = 0;
    c.producer_inited = true;
    try c.partitions.append(alloc, .{ .index = 0, .leader = 1 });

    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    const conn = try transport.connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), null, null);
    try c.conns.put(alloc, Client.connKey(1, 0), conn);
    const peer = try server.accept(io);
    defer peer.close(io);

    const records: []const []const protocol.Record = &.{&.{.{ .value = "value" }}};
    try c.produceEnqueue("topic", &.{0}, records);
    try std.testing.expectEqual(0, c.acked_records);

    var body = Encoder.init(alloc);
    defer body.deinit();
    try body.i32v(c.outstanding.items[0].corr);
    try body.tagBuffer();
    try encodeProduceResponse(&body, 0, .none, 0);
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(body.written().len), .big);
    var wbuf: [256]u8 = undefined;
    var writer = peer.writer(io, &wbuf);
    try writer.interface.writeAll(&len);
    try writer.interface.flush();
    try std.testing.expect(try c.produceDrainReady("topic"));
    try std.testing.expectEqual(0, c.acked_records);
    try std.testing.expectEqual(1, c.outstanding.items.len);
    try writer.interface.writeAll(body.written());
    try writer.interface.flush();

    try c.produceEnqueue("topic", &.{0}, records);
    try std.testing.expectEqual(1, c.acked_records);
    try std.testing.expectEqual(1, c.outstanding.items.len);
    try c.produceEnqueue("topic", &.{0}, records);
    try std.testing.expectEqual(2, c.outstanding.items.len);
    try std.testing.expectEqual(3, c.seqs.get(0).?.next);

    try peer.shutdown(io, .send);
    try std.testing.expect(!try c.produceDrainReady("topic"));
    try std.testing.expectEqual(2, c.outstanding.items.len);
    for (c.outstanding.items) |o| {
        try std.testing.expect(o.corr >= 0);
        try std.testing.expect(c.conns.get(o.ckey).?.closed);
    }
}

test "non-idempotent partial failure preserves later replies on the broker socket" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{}, .enable_idempotence = false };
    var c = Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    for (0..2) |i| try c.partitions.append(alloc, .{ .index = @intCast(i), .leader = 1 });

    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    const conn = try transport.connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), null, null);
    const key = Client.connKey(1, 0);
    try c.conns.put(alloc, key, conn);
    const peer = try server.accept(io);
    defer peer.close(io);

    const records: []const protocol.Record = &.{.{ .value = "value" }};
    try c.produceEnqueue("topic", &.{0}, &.{records});
    try c.produceEnqueue("topic", &.{ 0, 1 }, &.{ records, records });
    try std.testing.expectEqual(2, c.inflight.get(0).?.n);

    var frame = Encoder.init(alloc);
    defer frame.deinit();
    var wbuf: [256]u8 = undefined;
    var writer = peer.writer(io, &wbuf);
    for (c.outstanding.items, 0..) |o, i| {
        frame.reset();
        try frame.i32v(o.corr);
        try frame.tagBuffer();
        if (i == 0) {
            try encodeProduceResponse(&frame, 0, .not_leader_or_follower, -1);
        } else {
            try frame.compactArrayLen(1);
            try frame.compactString("topic");
            try frame.compactArrayLen(2);
            try encodeProducePartitionResponse(&frame, 0, .none, 0);
            try encodeProducePartitionResponse(&frame, 1, .none, 0);
            try frame.tagBuffer();
            try frame.i32v(0);
            try frame.tagBuffer();
        }
        var len: [4]u8 = undefined;
        std.mem.writeInt(u32, &len, @intCast(frame.written().len), .big);
        try writer.interface.writeAll(&len);
        try writer.interface.writeAll(frame.written());
    }
    try writer.interface.flush();

    try std.testing.expect(!try c.produceDrainReady("topic"));
    try std.testing.expect(c.conns.contains(key));
    try std.testing.expectEqual(2, c.acked_records);
    try std.testing.expectEqual(1, c.outstanding.items.len);
    try std.testing.expectEqualSlices(i32, &.{0}, c.outstanding.items[0].pidx[0..c.outstanding.items[0].pending]);
}

test "idle produce drain defers retries without waiting for other broker replies" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    c.txn_id = "txn";
    c.producer_inited = true;
    c.producer_id = 1;
    c.producer_epoch = 0;

    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    var peers: [2]std.Io.net.Stream = undefined;
    var n_peers: usize = 0;
    defer for (peers[0..n_peers]) |peer| peer.close(io);
    for (0..2) |i| {
        const pidx: i32 = @intCast(i);
        try c.partitions.append(alloc, .{ .index = pidx, .leader = pidx });
        try c.txn_added_parts.put(alloc, pidx, {});
        const conn = try transport.connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), null, null);
        try c.conns.put(alloc, Client.connKey(pidx, 0), conn);
        peers[i] = try server.accept(io);
        n_peers += 1;
    }

    const records: []const protocol.Record = &.{.{ .value = "value" }};
    try c.produceEnqueue("topic", &.{ 0, 1 }, &.{ records, records });
    for ([_]protocol.ErrorCode{ .not_leader_or_follower, .none }, 0..) |code, i| {
        var frame = Encoder.init(alloc);
        defer frame.deinit();
        try frame.i32v(c.outstanding.items[i].corr);
        try frame.tagBuffer();
        try encodeProduceResponse(&frame, @intCast(i), code, 0);
        var len: [4]u8 = undefined;
        std.mem.writeInt(u32, &len, @intCast(frame.written().len), .big);
        var wbuf: [256]u8 = undefined;
        var writer = peers[i].writer(io, &wbuf);
        try writer.interface.writeAll(&len);
        try writer.interface.writeAll(frame.written());
        try writer.interface.flush();
        try std.testing.expectEqual(i == 0, try c.produceDrainReady("topic"));
        try std.testing.expectEqual(0, c.produce_retries);
        try std.testing.expectEqual(2 - i, c.outstanding.items.len);
        try std.testing.expectEqual(-1, c.outstanding.items[0].corr);
        try std.testing.expectEqual(i, c.acked_records);
    }
    try std.testing.expectEqual(2, c.produce_acked);
    try std.testing.expect(c.drainStopActive(.ready, 0));
    try std.testing.expect(!c.settleProduceBeforeAbort());
}

test "a metadata refresh cannot outlast the delivery timeout" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{}, .delivery_timeout_ms = 300, .retry_backoff_ms = 1 };
    var c = Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    c.producer_inited = true;
    c.producer_id = 1;
    c.producer_epoch = 0;
    try c.partitions.append(alloc, .{ .index = 0, .leader = 1 });

    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    const port = server.socket.address.getPort();
    try c.conns.put(alloc, Client.connKey(1, 0), try transport.connect(io, alloc, &env, "127.0.0.1", port, null, null));
    const peer = try server.accept(io);
    defer peer.close(io);
    c.control = try transport.connect(io, alloc, &env, "127.0.0.1", port, null, null);
    const control_peer = try server.accept(io);
    defer control_peer.close(io);

    const records: []const []const protocol.Record = &.{&.{.{ .value = "value" }}};
    try c.produceEnqueue("topic", &.{0}, records);
    try peer.shutdown(io, .send);
    const started = std.Io.Timestamp.now(io, .awake);
    try std.testing.expectError(error.ProduceFailed, c.produceDrain("topic"));
    try std.testing.expect(started.durationTo(std.Io.Timestamp.now(io, .awake)).toMilliseconds() < 5000);
    try std.testing.expectEqual(1, c.produce_requests);
    try std.testing.expectEqual(null, c.group_deadline);
}

/// Answers Metadata, Produce and InitProducerId on one socket for a
/// two-partition "topic" led by node 1. Partition p rejects its first
/// `rejections[p]` requests with `code`, and partition 1 is leaderless in the
/// first `leaderless` metadata responses.
const MockBroker = struct {
    rejections: [2]u32,
    code: protocol.ErrorCode = .not_leader_or_follower,
    leaderless: u32 = 0,
    answer_init: bool = true,
};

fn mockProduceBroker(io: std.Io, stream: std.Io.net.Stream, broker: *MockBroker) void {
    serveMockProduce(io, stream, broker) catch {};
}

fn serveMockProduce(io: std.Io, stream: std.Io.net.Stream, broker: *MockBroker) !void {
    var rbuf: [4096]u8 = undefined;
    var wbuf: [4096]u8 = undefined;
    var reader = stream.reader(io, &rbuf);
    var writer = stream.writer(io, &wbuf);
    var frame: [4096]u8 = undefined;
    while (true) {
        const len = try reader.interface.takeInt(u32, .big);
        try reader.interface.readSliceAll(frame[0..len]);
        var d = Decoder.init(frame[0..len]);
        const key = try d.i16v();
        _ = try d.i16v();
        const corr = try d.i32v();
        var out = Encoder.init(std.testing.allocator);
        defer out.deinit();
        try out.i32v(corr);
        try out.tagBuffer();
        if (key == protocol.api_key.produce) {
            try d.skip(@intCast(try d.i16v())); // client_id
            try d.tagBuffer();
            _ = try d.compactString(); // transactional_id
            _ = try d.i16v(); // acks
            _ = try d.i32v(); // timeout_ms
            _ = try d.compactArrayLen();
            _ = try d.compactString(); // topic
            _ = try d.compactArrayLen();
            const pidx = try d.i32v();
            const left = &broker.rejections[@intCast(pidx)];
            const code: protocol.ErrorCode = if (left.* > 0) broker.code else .none;
            left.* -|= 1;
            try encodeProduceResponse(&out, pidx, code, 0);
        } else if (key == protocol.api_key.init_producer_id) {
            if (!broker.answer_init) continue;
            try out.i32v(0); // throttle
            try out.i16v(0);
            try out.i64v(25); // producer_id
            try out.i16v(0); // producer_epoch
            try out.tagBuffer();
        } else {
            try out.i32v(0); // throttle
            try out.compactArrayLen(0); // brokers
            try out.compactString(null); // cluster_id
            try out.i32v(1); // controller
            try out.compactArrayLen(1);
            try out.i16v(0);
            try out.compactString("topic");
            for (0..16) |_| try out.boolean(false); // topic_id
            try out.boolean(false); // is_internal
            try out.compactArrayLen(2);
            for (0..2) |p| {
                try out.i16v(0);
                try out.i32v(@intCast(p));
                try out.i32v(if (p == 1 and broker.leaderless > 0) -1 else 1); // leader
                try out.i32v(0); // epoch
                for (0..3) |_| try out.compactArrayLen(0);
                try out.tagBuffer();
            }
            try out.i32v(0); // authorized_operations
            try out.tagBuffer();
            try out.tagBuffer();
            broker.leaderless -|= 1;
        }
        try writer.interface.writeInt(u32, @intCast(out.written().len), .big);
        try writer.interface.writeAll(out.written());
        try writer.interface.flush();
    }
}

/// Connections from a Client to mockProduceBroker threads, which answer once
/// serve() runs. Deinit after the client, whose closing sockets end them.
const MockProduce = struct {
    server: std.Io.net.Server,
    peers: [2]std.Io.net.Stream = undefined,
    threads: [2]?std.Thread = @splat(null),
    n: usize = 0,
    broker: MockBroker,

    fn init(broker: MockBroker) !MockProduce {
        const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
        return .{ .server = try addr.listen(std.testing.io, .{}), .broker = broker };
    }

    fn deinit(m: *MockProduce) void {
        for (m.threads[0..m.n], m.peers[0..m.n]) |thread, peer| {
            if (thread) |t| t.join();
            peer.close(std.testing.io);
        }
        m.server.deinit(std.testing.io);
    }

    fn connect(m: *MockProduce, env: *std.process.Environ.Map) !*Conn {
        const io = std.testing.io;
        const conn = try transport.connect(io, std.testing.allocator, env, "127.0.0.1", m.server.socket.address.getPort(), null, null);
        m.peers[m.n] = try m.server.accept(io);
        m.n += 1;
        return conn;
    }

    fn serve(m: *MockProduce) !void {
        for (m.peers[0..m.n], m.threads[0..m.n]) |peer, *thread|
            thread.* = try std.Thread.spawn(.{}, mockProduceBroker, .{ std.testing.io, peer, &m.broker });
    }

    /// The Produce connection of node 1, plus the control connection.
    fn attach(m: *MockProduce, c: *Client, env: *std.process.Environ.Map) !void {
        c.producer_inited = true;
        c.producer_id = 1;
        c.producer_epoch = 0;
        for (0..2) |p| {
            try c.partitions.append(c.alloc, .{ .index = @intCast(p), .leader = 1 });
        }
        try c.conns.put(c.alloc, Client.connKey(1, 0), try m.connect(env));
        c.control = try m.connect(env);
    }
};

test "an idle producer resends a rejected batch without more input" {
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{}, .retry_backoff_ms = 1 };
    var mock = try MockProduce.init(.{ .rejections = .{ 1, 0 } });
    defer mock.deinit();
    var c = Client.init(alloc, std.testing.io, &env, &cfg);
    defer c.deinit();
    try mock.attach(&c, &env);
    try mock.serve();

    const records: []const []const protocol.Record = &.{&.{.{ .value = "value" }}};
    try c.produceEnqueue("topic", &.{0}, records);
    for (0..5000) |_| {
        _ = try c.produceIdle("topic");
        if (c.outstanding.items.len == 0) break;
        c.sleep(1);
    }
    try std.testing.expectEqual(1, c.acked_records);
    try std.testing.expectEqual(1, c.produce_retries);
}

test "an idle producer replaces a rejected identity without more input" {
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{}, .retry_backoff_ms = 1 };
    var mock = try MockProduce.init(.{ .rejections = .{ 1, 0 }, .code = .unknown_producer_id });
    defer mock.deinit();
    var c = Client.init(alloc, std.testing.io, &env, &cfg);
    defer c.deinit();
    try mock.attach(&c, &env);
    try mock.serve();
    try c.api_ranges.put(alloc, protocol.api_key.init_producer_id, .{ .min = 0, .max = protocol.version.init_producer_id });

    const records: []const []const protocol.Record = &.{&.{.{ .value = "value" }}};
    try c.produceEnqueue("topic", &.{0}, records);
    for (0..5000) |_| {
        _ = try c.produceIdle("topic");
        if (c.outstanding.items.len == 0) break;
        c.sleep(1);
    }
    try std.testing.expectEqual(1, c.acked_records);
    try std.testing.expectEqual(25, c.producer_id);
}

test "replacing a producer id cannot outlast the delivery timeout" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{}, .delivery_timeout_ms = 300, .retry_backoff_ms = 1 };
    var mock = try MockProduce.init(.{ .rejections = .{ 1, 0 }, .code = .unknown_producer_id, .answer_init = false });
    defer mock.deinit();
    var c = Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    try mock.attach(&c, &env);
    try mock.serve();
    try c.api_ranges.put(alloc, protocol.api_key.init_producer_id, .{ .min = 0, .max = protocol.version.init_producer_id });

    const records: []const []const protocol.Record = &.{&.{.{ .value = "value" }}};
    try c.produceEnqueue("topic", &.{0}, records);
    const started = std.Io.Timestamp.now(io, .awake);
    try std.testing.expectError(error.ProduceFailed, c.produceDrain("topic"));
    try std.testing.expect(started.durationTo(std.Io.Timestamp.now(io, .awake)).toMilliseconds() < 5000);
    try std.testing.expect(std.mem.endsWith(u8, c.errDetail(), "delivery timed out after 300ms"));
    try std.testing.expectEqual(null, c.group_deadline);
}

test "an expiring batch does not shorten the delivery window of a newer one" {
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{}, .delivery_timeout_ms = 3000, .retry_backoff_ms = 100, .retry_backoff_max_ms = 100 };
    // Partition 0 succeeds on its first retry; partition 1 needs longer than
    // the 500ms the older batch has left.
    var mock = try MockProduce.init(.{ .rejections = .{ 1, 1 }, .leaderless = 9 });
    defer mock.deinit();
    var c = Client.init(alloc, std.testing.io, &env, &cfg);
    defer c.deinit();
    try mock.attach(&c, &env);

    const records: []const protocol.Record = &.{.{ .value = "value" }};
    try c.produceEnqueue("topic", &.{0}, &.{records});
    try c.produceEnqueue("topic", &.{1}, &.{records});
    c.outstanding.items[0].queued = c.outstanding.items[0].queued.?.addDuration(.fromMilliseconds(-2500));
    try mock.serve();
    try c.produceDrain("topic");
    try std.testing.expectEqual(2, c.acked_records);
}

test "OAUTHBEARER sends RFC 7628 initial response and acknowledges a challenge" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{}, .sasl_oauthbearer_token = "test.token" };
    var c = Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    for ([_][]const u8{ "", "{\"status\":\"invalid_token\"}", "token test.token failed" }) |challenge| {
        const conn = try transport.connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), null, null);
        defer alloc.destroy(conn);
        defer conn.close();
        const peer = try server.accept(io);
        defer peer.close(io);
        var writer_buf: [128]u8 = undefined;
        var writer = peer.writer(io, &writer_buf);
        try writer.interface.writeInt(u32, @intCast(challenge.len), .big);
        try writer.interface.writeAll(challenge);
        if (challenge.len != 0) try writer.interface.writeInt(u32, 0, .big);
        try writer.interface.flush();

        if (challenge.len == 0) {
            try std.testing.expectEqual(@as(i64, 0), try c.saslOauthBearer(conn, null));
        } else {
            try std.testing.expectError(error.SaslAuthFailed, c.saslOauthBearer(conn, null));
            const expected_detail = if (std.mem.indexOf(u8, challenge, "test.token") == null) challenge else "<redacted>";
            try std.testing.expect(std.mem.endsWith(u8, c.errDetail(), expected_detail));
        }
        var reader_buf: [128]u8 = undefined;
        var reader = peer.reader(io, &reader_buf);
        const n = try reader.interface.takeInt(u32, .big);
        const expected = "n,,\x01auth=Bearer test.token\x01\x01";
        try std.testing.expectEqual(@as(u32, expected.len), n);
        try std.testing.expectEqualStrings(expected, try reader.interface.take(n));
        if (challenge.len != 0) {
            try std.testing.expectEqual(@as(u32, 1), try reader.interface.takeInt(u32, .big));
            try std.testing.expectEqual(@as(u8, 1), try reader.interface.takeByte());
        }
    }

    const conn = try transport.connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), null, null);
    defer alloc.destroy(conn);
    defer conn.close();
    const peer = try server.accept(io);
    defer peer.close(io);
    var encoder = Encoder.init(alloc);
    defer encoder.deinit();
    try encoder.i32v(protocol.lastCorrelationId() +% 1);
    try encoder.i16v(58); // SASL_AUTHENTICATION_FAILED
    try encoder.nullableString("broker denied token");
    try encoder.i32v(0);
    try encoder.i64v(0);
    var writer_buf: [128]u8 = undefined;
    var writer = peer.writer(io, &writer_buf);
    try writer.interface.writeInt(u32, @intCast(encoder.written().len), .big);
    try writer.interface.writeAll(encoder.written());
    try writer.interface.flush();
    try std.testing.expectError(error.SaslAuthFailed, c.saslOauthBearer(conn, 1));
    try std.testing.expectEqualStrings("SASL OAUTHBEARER auth failed: broker denied token", c.errDetail());
}

test "SASL renewal respects the broker minimum even when sessions are short" {
    const received: std.Io.Timestamp = .fromNanoseconds(300000000);
    const initial = Client.saslRenewalSchedule(received, 1200, false).?;
    try std.testing.expectEqual(@as(i64, 600), received.durationTo(initial.due).toMilliseconds());
    try std.testing.expectEqual(null, initial.not_before);

    const renewed = Client.saslRenewalSchedule(received, 1200, true).?;
    try std.testing.expectEqual(@as(i64, 1000), received.durationTo(renewed.due).toMilliseconds());
    try std.testing.expectEqual(null, renewed.not_before);

    const short = Client.saslRenewalSchedule(received, 500, true).?;
    try std.testing.expectEqual(@as(i64, 450), received.durationTo(short.due).toMilliseconds());
    try std.testing.expectEqual(@as(i64, 1000), received.durationTo(short.not_before.?).toMilliseconds());

    const long = Client.saslRenewalSchedule(received, 5000, true).?;
    try std.testing.expectEqual(@as(i64, 2500), received.durationTo(long.due).toMilliseconds());
    try std.testing.expectEqual(null, long.not_before);
    try std.testing.expectEqual(null, Client.saslRenewalSchedule(received, 0, true));
}

test "ApiVersions negotiates SASL framing and expiring sessions reauthenticate on the same socket" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const keys = protocol.api_key;
    const versions = protocol.version;
    const plain_token = "\x00user\x00password";
    const Case = struct { handshake: i16, auth: ?i16, lifetime_ms: i64 };
    const Broker = struct {
        fn write(w: *std.Io.Writer, body: []const u8) !void {
            var length: [4]u8 = undefined;
            std.mem.writeInt(u32, &length, @intCast(body.len), .big);
            try w.writeAll(&length);
            try w.writeAll(body);
            try w.flush();
        }

        fn read(r: *std.Io.Reader, buf: []u8) !Decoder {
            const n = std.mem.readInt(u32, try r.takeArray(4), .big);
            if (n > buf.len) return error.ResponseTooLarge;
            try r.readSliceAll(buf[0..n]);
            return Decoder.init(buf[0..n]);
        }

        fn header(d: *Decoder, key: i16, ver: i16, corr: i32, flexible: bool) !void {
            try std.testing.expectEqual(key, try d.i16v());
            try std.testing.expectEqual(ver, try d.i16v());
            try std.testing.expectEqual(corr, try d.i32v());
            const client_id_len = try d.i16v();
            try std.testing.expectEqual(@as(i16, 4), client_id_len);
            try d.skip(4);
            if (flexible) try d.tagBuffer();
        }

        fn replyAuth(w: *std.Io.Writer, e: *Encoder, ca: Case, corr: *i32) !void {
            e.reset();
            corr.* += 1;
            try e.i32v(corr.*);
            try e.i16v(0);
            try e.i32v(1);
            try e.string("PLAIN");
            try write(w, e.written());

            e.reset();
            if (ca.auth) |ver| {
                corr.* += 1;
                try e.i32v(corr.*);
                if (ver == 2) try e.tagBuffer();
                try e.i16v(0);
                if (ver == 2) {
                    try e.compactString(null);
                    try e.compactBytes("");
                } else {
                    try e.nullableString(null);
                    try e.i32v(0);
                }
                try e.i64v(ca.lifetime_ms);
                if (ver == 2) try e.tagBuffer();
            }
            try write(w, e.written());
        }

        fn expectAuth(r: *std.Io.Reader, buf: []u8, ca: Case, corr: *i32) !void {
            var d = try read(r, buf);
            corr.* += 1;
            try header(&d, keys.sasl_handshake, ca.handshake, corr.*, false);
            try std.testing.expectEqualStrings("\x00\x05PLAIN", d.data[d.pos..]);
            d = try read(r, buf);
            if (ca.auth) |ver| {
                corr.* += 1;
                try header(&d, keys.sasl_authenticate, ver, corr.*, ver == 2);
                if (ver == 2) {
                    try std.testing.expectEqualStrings(plain_token, (try d.compactBytes()).?);
                    try d.tagBuffer();
                    try std.testing.expectEqual(d.data.len, d.pos);
                } else {
                    try std.testing.expectEqual(@as(i32, plain_token.len), try d.i32v());
                    try std.testing.expectEqualStrings(plain_token, d.data[d.pos..]);
                }
            } else {
                try std.testing.expectEqualStrings(plain_token, d.data);
            }
        }
    };

    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{
        .bootstrap_servers = &.{},
        .security_protocol = .sasl_plaintext,
        .sasl_mechanism = .plain,
        .sasl_username = "user",
        .sasl_password = "password",
    };
    var c = Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    for ([_]Case{
        .{ .handshake = 1, .auth = 2, .lifetime_ms = 0 },
        .{ .handshake = 1, .auth = 1, .lifetime_ms = 60000 },
        .{ .handshake = 1, .auth = 2, .lifetime_ms = 60000 },
        .{ .handshake = 0, .auth = null, .lifetime_ms = 0 },
    }) |ca| {
        const conn = try transport.connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), null, null);
        defer alloc.destroy(conn);
        defer conn.close();
        const peer = try server.accept(io);
        defer peer.close(io);
        var writer_buf: [128]u8 = undefined;
        var writer = peer.writer(io, &writer_buf);
        var reader_buf: [128]u8 = undefined;
        var reader = peer.reader(io, &reader_buf);
        var frame_buf: [128]u8 = undefined;
        var e = Encoder.init(alloc);
        defer e.deinit();
        const start_corr = protocol.lastCorrelationId();
        var corr = start_corr + 1;
        try e.i32v(corr);
        try e.i16v(0);
        // Administration on this broker only needs Metadata and SASL.
        try e.compactArrayLen(if (ca.auth == null) 2 else 3);
        const ranges = [_][3]i16{
            .{ keys.metadata, 0, versions.metadata },
            .{ keys.sasl_handshake, 0, ca.handshake },
            .{ keys.sasl_authenticate, 0, ca.auth orelse 0 },
        };
        for (ranges[0..if (ca.auth == null) 2 else 3]) |range| {
            for (range) |n| try e.i16v(n);
            try e.tagBuffer();
        }
        try e.i32v(0);
        try e.tagBuffer();
        try Broker.write(&writer.interface, e.written());
        try Broker.replyAuth(&writer.interface, &e, ca, &corr);

        const secondary = ca.auth == null;
        if (secondary) try c.api_ranges.put(alloc, keys.offset_commit, .{ .min = 0, .max = versions.offset_commit });
        try c.postConnect(conn, if (secondary) .broker else .control);
        try std.testing.expectEqual(ca.auth, conn.sasl_auth_version);
        try std.testing.expectEqual(ca.lifetime_ms != 0, conn.sasl_renewal != null);
        if (secondary) {
            try std.testing.expect(c.checkVersion(keys.offset_commit, versions.offset_commit));
        } else {
            try std.testing.expect(c.checkVersion(keys.sasl_authenticate, 1));
        }
        corr = start_corr + 1;
        var d = try Broker.read(&reader.interface, &frame_buf);
        try Broker.header(&d, keys.api_versions, versions.api_versions, corr, true);
        try Broker.expectAuth(&reader.interface, &frame_buf, ca, &corr);

        if (ca.lifetime_ms != 0) {
            conn.sasl_renewal.?.due = .zero;
            try Broker.replyAuth(&writer.interface, &e, ca, &corr);
        }
        e.reset();
        try e.i32v(corr + 1);
        try e.tagBuffer();
        try Broker.write(&writer.interface, e.written());
        const emptyBody = struct {
            fn f(out: *Encoder, _: void) protocol.ProtoError!void {
                try out.tagBuffer();
            }
        }.f;
        const resp = try c.sendRequest(conn, keys.metadata, versions.metadata, {}, emptyBody);
        defer alloc.free(resp.frame);
        if (ca.lifetime_ms != 0) {
            try std.testing.expect(!c.saslRenewalDue(conn));
            corr -= 2;
            try Broker.expectAuth(&reader.interface, &frame_buf, ca, &corr);
        }
        d = try Broker.read(&reader.interface, &frame_buf);
        try Broker.header(&d, keys.metadata, versions.metadata, corr + 1, true);
    }
}

test "produce throttle waits only for the responding broker" {
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = Client.init(alloc, std.testing.io, &env, &cfg);
    defer c.deinit();
    var results: std.AutoHashMapUnmanaged(i32, Client.ProduceResult) = .empty;
    defer results.deinit(alloc);
    var body = Encoder.init(alloc);
    defer body.deinit();
    try encodeProduceResponse(&body, 0, .none, 0);
    const bytes = body.aw.written();
    std.mem.writeInt(i32, bytes[bytes.len - 5 ..][0..4], 20, .big);
    var count: u32 = 1;
    try c.parseProduceResponse(bytes, &results, .{ .node = 7, .pidx = &.{0}, .counts = (&count)[0..1] });
    const until = c.produce_throttles.get(7).?;
    try c.waitForProduce(8, null);
    try std.testing.expect(c.produce_throttles.contains(7));
    try c.waitForProduce(7, null);
    try std.testing.expect(std.Io.Timestamp.now(c.io, .awake).nanoseconds >= until.nanoseconds);
}

test "duplicate sequence retry acknowledges records and partitions once" {
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = Client.init(alloc, std.testing.io, &env, &cfg);
    defer c.deinit();
    var results: std.AutoHashMapUnmanaged(i32, Client.ProduceResult) = .empty;
    defer results.deinit(alloc);
    var body = Encoder.init(alloc);
    defer body.deinit();

    const encodeResponse = struct {
        fn encode(e: *Encoder, pidx: i32, code: protocol.ErrorCode, base_offset: i64) !void {
            e.reset();
            try encodeProduceResponse(e, pidx, code, base_offset);
        }
    }.encode;

    const total = 3;
    var count: u32 = total;
    const pidx = 0;
    const ack: Client.ProduceAck = .{ .pidx = &.{pidx}, .counts = (&count)[0..1] };
    try c.seqs.put(alloc, pidx, .{ .next = total });
    try encodeResponse(&body, pidx, .none, 10);
    try std.testing.expectError(error.Truncated, c.parseProduceResponse(body.written()[0 .. body.written().len - 1], &results, ack));
    try std.testing.expectEqual(0, c.acked_records);
    try std.testing.expectEqual(0, c.last_offsets.items.len);
    try std.testing.expectEqual(1, c.produceInflightLimit(pidx));
    results.clearRetainingCapacity();

    try encodeResponse(&body, pidx, .duplicate_sequence_number, -1);
    try c.parseProduceResponse(body.written(), &results, ack);
    try std.testing.expectEqual(total, c.acked_records);
    try std.testing.expectEqual(Client.max_inflight, c.produceInflightLimit(pidx));
    try std.testing.expectEqualSlices(Client.PartOffset, &.{.{ .pidx = 0, .offset = null }}, c.last_offsets.items);
    try std.testing.expectEqual(null, c.last_offset);

    results.clearRetainingCapacity();
    try c.parseProduceResponse(body.written(), &results, ack);
    try std.testing.expectEqual(total, c.acked_records);

    count = total;
    results.clearRetainingCapacity();
    try encodeResponse(&body, pidx, .duplicate_sequence_number, 20);
    try c.parseProduceResponse(body.written(), &results, ack);
    try std.testing.expectEqual(2 * total, c.acked_records);
    try std.testing.expectEqualSlices(Client.PartOffset, &.{.{ .pidx = 0, .offset = 22 }}, c.last_offsets.items);
    try std.testing.expectEqual(@as(?i64, 22), c.last_offset);
}

test "idempotent sequence advances modulo 2^31" {
    const max = std.math.maxInt(i32);
    try std.testing.expectEqual(max, Client.advanceSequence(max - 1, 1));
    try std.testing.expectEqual(0, Client.advanceSequence(max, 1));
    try std.testing.expectEqual(2, Client.advanceSequence(max - 1, 4));
}

test "classic describe uses the cached coordinator when consumer describe is unavailable" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = Client.init(alloc, io, &env, &cfg);
    defer c.deinit();
    c.coordinator_group = try alloc.dupe(u8, "g");
    c.coordinator_node = 2;
    try c.api_ranges.put(alloc, protocol.api_key.describe_groups, .{ .min = 0, .max = 6 });
    try c.brokers.put(alloc, 3, .{ .host = try alloc.dupe(u8, "unreachable.invalid"), .port = 1 });
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    const conn = try transport.connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), null, null);
    try c.conns.put(alloc, Client.connKey(2, 0xFFFF_FFFE), conn);
    const peer = try server.accept(io);
    defer peer.close(io);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    for (0..4) |case| {
        const unsupported = case == 3;
        const next_corr = protocol.lastCorrelationId() + 1;
        var buffer: [128]u8 = undefined;
        var writer = peer.writer(io, &buffer);
        if (unsupported) {
            try c.api_ranges.put(alloc, protocol.api_key.consumer_group_describe, .{ .min = 0, .max = 0 });
            const body = "\x00\x00\x00\x00\x02\x00\x23\x00\x02g\x01\x00\x00\x00\x00\x00\x00\x00\x00\x01\x01\x80\x00\x00\x00\x00\x00";
            var header: [8]u8 = undefined;
            std.mem.writeInt(u32, header[0..4], 5 + body.len, .big);
            std.mem.writeInt(i32, header[4..8], next_corr, .big);
            try writer.interface.writeAll(&header);
            try writer.interface.writeByte(0);
            try writer.interface.writeAll(body);
        }
        var response = Encoder.init(alloc);
        defer response.deinit();
        try response.i32v(next_corr + @as(i32, @intFromBool(unsupported)));
        try response.tagBuffer();
        try response.i32v(0);
        try response.compactArrayLen(1);
        try response.i16v(switch (case) {
            0, 3 => 0,
            1 => @backingInt(protocol.ErrorCode.group_id_not_found),
            else => @backingInt(protocol.ErrorCode.group_authorization_failed),
        });
        try response.compactString(null);
        for ([_][]const u8{ "g", if (case == 0 or unsupported) "Empty" else "", "", "" }) |field| try response.compactString(field);
        try response.compactArrayLen(0);
        try response.i32v(std.math.minInt(i32));
        try response.tagBuffer();
        try response.tagBuffer();
        var length: [4]u8 = undefined;
        std.mem.writeInt(u32, &length, @intCast(response.written().len), .big);
        try writer.interface.writeAll(&length);
        try writer.interface.writeAll(response.written());
        try writer.interface.flush();
        switch (case) {
            0, 3 => {
                const group = try c.describeGroup(arena.allocator(), "g");
                try std.testing.expectEqualStrings("Empty", group.state);
                try std.testing.expectEqual(@as(usize, 0), group.partitions.len);
            },
            1 => try std.testing.expectError(error.GroupNotFound, c.describeGroup(arena.allocator(), "g")),
            else => try std.testing.expectError(error.GroupFailed, c.describeGroup(arena.allocator(), "g")),
        }
        try std.testing.expectEqual(next_corr + @as(i32, @intFromBool(unsupported)), protocol.lastCorrelationId());
        try std.testing.expect(c.control == null);
        try std.testing.expectEqual(@as(u32, 1), c.conns.count());
    }
}

test "socket request timeouts exceed long polls and respect the recovery deadline" {
    var c: Client = undefined;
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    c.cfg = &cfg;
    c.io = std.testing.io;
    c.group_deadline = null;
    try std.testing.expectEqual(@as(u64, 30000), try c.requestTimeoutMs(0));
    try std.testing.expectEqual(@as(u64, 31000), try c.requestTimeoutMs(30000));
    c.group_deadline = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(10000));
    const timeout = try c.requestTimeoutMs(5000);
    try std.testing.expect(timeout > 5000 and timeout <= 10000);
    try std.testing.expectError(error.GroupDeadlineExceeded, c.requestTimeoutMs(10000));
    c.group_deadline = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(-1));
    try std.testing.expectError(error.GroupDeadlineExceeded, c.requestTimeoutMs(0));
}

test "command deadline rounds positive remaining time up to milliseconds" {
    var vtable = std.Io.failing.vtable.*;
    vtable.now = struct {
        fn now(_: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            return .zero;
        }
    }.now;
    var c: Client = undefined;
    c.io = .{ .userdata = null, .vtable = &vtable };
    c.command_deadline = null;
    try std.testing.expectEqual(null, try c.commandRemainingMs());

    c.command_deadline = .fromNanoseconds(std.time.ns_per_ms + 1);
    try std.testing.expectEqual(@as(?u64, 2), try c.commandRemainingMs());
    c.command_deadline = .fromNanoseconds(1);
    try std.testing.expectEqual(@as(?u64, 1), try c.commandRemainingMs());
    try std.testing.expect(!c.commandDeadlineExpired());

    c.command_deadline = .zero;
    try std.testing.expectError(error.CommandDeadlineExceeded, c.commandRemainingMs());
    try std.testing.expect(c.commandDeadlineExpired());
    try std.testing.expectEqual(ErrorKind.timeout, c.errKind());
}

test "retry backoff jitters by 20 percent and never exceeds the maximum" {
    try std.testing.expectEqual(@as(u64, 80), jitteredBackoff(100, 1000, 0));
    try std.testing.expectEqual(@as(u64, 120), jitteredBackoff(100, 1000, 40));
    try std.testing.expectEqual(@as(u64, 80), jitteredBackoff(100, 1000, 41));
    try std.testing.expectEqual(@as(u64, 1000), jitteredBackoff(1000, 1000, 40));
    try std.testing.expectEqual(@as(u64, 800), jitteredBackoff(1000, 1000, 0));
    try std.testing.expectEqual(@as(u64, 500), jitteredBackoff(2000, 500, 7));
}

test "retry backoff doubles from retry.backoff.ms up to retry.backoff.max.ms" {
    var c: Client = undefined;
    c.io = std.testing.io;
    const cfg: config.Config = .{ .bootstrap_servers = &.{}, .retry_backoff_ms = 3, .retry_backoff_max_ms = 10 };
    c.cfg = &cfg;
    var retry: Retry = .{};
    for ([_]u64{ 6, 10, 10 }) |next| {
        _ = retry.nextDelay(&c);
        try std.testing.expectEqual(@as(?u64, next), retry.backoff_ms);
    }
    c.group_deadline = null;
    c.wait_hook = null;
    var expired: Retry = .{ .window_ms = 1000, .started = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(-1000)) };
    try std.testing.expect(!expired.pause(&c));
    var open: Retry = .{ .window_ms = 120_000, .started = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(-60_000)) };
    try std.testing.expect(open.pause(&c));
}

test "acks=0 keeps a partition on one connection and counts sends as acknowledged" {
    var c: Client = undefined;
    c.alloc = std.testing.allocator;
    const cfg: config.Config = .{ .bootstrap_servers = &.{}, .enable_idempotence = false, .acks = .none };
    c.cfg = &cfg;
    c.partitions = .empty;
    defer c.partitions.deinit(c.alloc);
    try c.partitions.append(c.alloc, .{ .index = 0, .leader = 2 });
    c.inflight = .empty;
    defer c.inflight.deinit(c.alloc);
    for (0..2) |_| {
        const claim = try c.claimConn(0);
        try std.testing.expectEqual(Client.connKey(2, 0), claim.key);
        c.releaseConn(0);
    }
    c.last_offsets = .empty;
    defer c.last_offsets.deinit(c.alloc);
    c.acked_records = 0;
    var count: u32 = 3;
    try c.noteUnacked(0, &count);
    try std.testing.expectEqual(@as(u64, 3), c.acked_records);
    try std.testing.expectEqual(@as(u32, 0), count);
    try std.testing.expectEqual(@as(?i64, null), c.last_offsets.items[0].offset);
}

test "group retry deadline is shared across nested retries" {
    var c: Client = undefined;
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    c.cfg = &cfg;
    c.io = std.testing.io;
    c.group_deadline = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(-1));
    var outer: Retry = .{};
    var inner: Retry = .{};
    try std.testing.expect(!outer.pause(&c));
    try std.testing.expect(!inner.pause(&c));
    try std.testing.expectError(error.GroupDeadlineExceeded, c.groupRemainingMs());
    c.group_deadline = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(45000));
    outer.started = std.Io.Timestamp.now(c.io, .awake).addDuration(.fromMilliseconds(-35000));
    outer.backoff_ms = 0;
    try std.testing.expect(outer.pause(&c));
    try std.testing.expect(try c.groupRemainingMs() > 44000);
    c.group_deadline = null;
    try std.testing.expectEqual(@as(u64, 15000), try c.groupRemainingMs());
    try std.testing.expectError(error.StaleMemberEpoch, c.groupResult(.stale_member_epoch));
}

fn ackNanos(sent: std.Io.Timestamp, now: std.Io.Timestamp) u64 {
    return @intCast(@max(0, sent.durationTo(now).toNanoseconds()));
}

test "avgAckMs averages send-to-ack nanoseconds" {
    var c: Client = undefined;
    c.produce_acked = 0;
    c.produce_ack_ns = 0;
    try std.testing.expectEqual(@as(?f64, null), c.avgAckMs());
    c.produce_acked = 2;
    c.produce_ack_ns = 3_000_000;
    try std.testing.expectEqual(@as(?f64, 1.5), c.avgAckMs());

    const sent: std.Io.Timestamp = .{ .nanoseconds = 1_000 };
    const now: std.Io.Timestamp = .{ .nanoseconds = 2_500 };
    try std.testing.expectEqual(@as(u64, 1_500), ackNanos(sent, now));
    try std.testing.expectEqual(@as(u64, 0), ackNanos(now, sent));
}

test "leaderless partitions cannot be claimed or connected" {
    var c: Client = undefined;
    c.partitions = .empty;
    try std.testing.expectEqual(@as(?i32, null), c.partitionLeader(0));
    try c.partitions.append(std.testing.allocator, .{ .index = 0, .leader = -1 });
    defer c.partitions.deinit(std.testing.allocator);
    c.inflight = .empty;
    try std.testing.expectEqual(@as(?i32, null), c.partitionLeader(0));
    try std.testing.expectError(error.MetadataFailed, c.claimConn(0));
    try std.testing.expectError(error.MetadataFailed, c.connFor(-1, Client.connKey(-1, 0)));
    c.dropNode(-1);
    c.partitions.items[0].leader = 2;
    try std.testing.expectEqual(@as(?i32, 2), c.partitionLeader(0));
}

test "draining all inflight batches releases the old leader binding" {
    var c: Client = undefined;
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    c.cfg = &cfg;
    c.alloc = std.testing.allocator;
    c.partitions = .empty;
    defer c.partitions.deinit(c.alloc);
    try c.partitions.append(c.alloc, .{ .index = 0, .leader = 2 });
    c.inflight = .empty;
    defer c.inflight.deinit(c.alloc);
    try c.inflight.put(c.alloc, 0, .{ .node = 1, .n = 2 });
    c.releaseConn(0);
    try std.testing.expect(c.inflight.contains(0));
    c.releaseConn(0);
    try std.testing.expect(!c.inflight.contains(0));
    const claim = try c.claimConn(0);
    try std.testing.expectEqual(@as(i32, 2), claim.node);
    try std.testing.expectEqual(Client.connKey(2, 0), claim.key);
}

test "rebuilding broker metadata releases old hosts including an empty update" {
    var c: Client = undefined;
    c.alloc = std.testing.allocator;
    c.brokers = .empty;
    defer c.freeBrokers(&c.brokers);
    c.conns = .empty;
    var e = Encoder.init(c.alloc);
    defer e.deinit();
    try e.compactArrayLen(1);
    try e.i32v(1);
    try e.compactString("localhost");
    try e.i32v(9092);
    try e.compactString(null);
    try e.tagBuffer();
    var d = Decoder.init(e.written());
    try c.decodeBrokers(&d);
    d = Decoder.init(e.written());
    try c.decodeBrokers(&d);
    try std.testing.expectEqualStrings("localhost", c.brokers.get(1).?.host);
    d = Decoder.init(e.written()[0 .. e.written().len - 1]);
    try std.testing.expectError(error.Truncated, c.decodeBrokers(&d));
    try std.testing.expectEqualStrings("localhost", c.brokers.get(1).?.host);
    const empty = [_]u8{1};
    d = Decoder.init(&empty);
    try c.decodeBrokers(&d);
    try std.testing.expectEqual(@as(u32, 0), c.brokers.count());
}

test "produce error sanitizes and bounds broker detail" {
    var c: Client = undefined;
    c.err_ctx = @splat(0);
    c.produceErr("topic", 0, .{ .code = .invalid_request, .message = "bad\x1b[31m\n\r\x00\x7f\xff!" }, 0);
    try std.testing.expectEqualStrings("produce to topic[0]: INVALID_REQUEST: bad?[31m?????!", c.errDetail());

    const long_message: [512]u8 = @splat(0x1b);
    c.produceErr("topic", 0, .{ .code = .invalid_request, .message = &long_message }, 0);
    const detail = c.errDetail();
    try std.testing.expectEqual(c.err_ctx.len - 1, detail.len);
    try std.testing.expectEqual(@as(u8, '?'), detail[detail.len - 1]);
}

test "invalid record appends the compaction hint only for a missing key" {
    var c: Client = undefined;
    c.err_ctx = @splat(0);
    c.produceErr("topic", 0, .{ .code = .invalid_record, .message = "schema ID validation failed" }, 0);
    try std.testing.expectEqualStrings(
        "produce to topic[0]: INVALID_RECORD: schema ID validation failed",
        c.errDetail(),
    );

    c.produceErr("topic", 0, .{ .code = .invalid_record }, 0);
    try std.testing.expectEqualStrings("produce to topic[0]: INVALID_RECORD", c.errDetail());

    c.produceErr("topic", 0, .{ .code = .invalid_record, .message = "Compacted topic cannot accept message without key" }, 0);
    try std.testing.expectEqualStrings(
        "produce to topic[0]: INVALID_RECORD: Compacted topic cannot accept message without key; if the topic is compacted, records need a non-null key",
        c.errDetail(),
    );

    const long_message = @as([512]u8, @splat('x')) ++ " WITHOUT KEY";
    c.produceErr("topic", 0, .{ .code = .invalid_record, .message = long_message }, 0);
    const detail = c.errDetail();
    try std.testing.expectEqual(c.err_ctx.len - 1, detail.len);
    try std.testing.expect(std.mem.endsWith(u8, detail, "; if the topic is compacted, records need a non-null key"));
}

test "dropping a produce socket invalidates only its outstanding responses" {
    var c: Client = undefined;
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    c.cfg = &cfg;
    c.alloc = std.testing.allocator;
    c.conns = .empty;
    defer c.conns.deinit(c.alloc);
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    const server = try addr.listen(std.testing.io, .{});
    const conn = try c.alloc.create(Conn);
    conn.stream = .{ .socket = server.socket };
    conn.io = std.testing.io;
    const dropped = Client.connKey(1, 0);
    try c.conns.put(c.alloc, dropped, conn);
    defer c.dropConn(dropped);

    var pending = [_]Client.Outstanding{
        .{ .ckey = dropped, .corr = 1, .pidx = &.{}, .batches = &.{}, .counts = &.{}, .bytes = 0 },
        .{ .ckey = Client.connKey(1, 1), .corr = 2, .pidx = &.{}, .batches = &.{}, .counts = &.{}, .bytes = 0 },
        .{ .ckey = dropped, .corr = 3, .pidx = &.{}, .batches = &.{}, .counts = &.{}, .bytes = 0 },
    };
    c.outstanding = .initBuffer(&pending);
    c.outstanding.items.len = pending.len;
    c.dropConn(dropped);
    try std.testing.expect(!c.conns.contains(dropped));
    try std.testing.expectEqual(@as(i32, -1), pending[0].corr);
    try std.testing.expectEqual(@as(i32, 2), pending[1].corr);
    try std.testing.expectEqual(@as(i32, -1), pending[2].corr);
}

test "bootstrap server parser rejects invalid explicit ports" {
    const defaulted = try parseBootstrapServer("localhost");
    try std.testing.expectEqualStrings("localhost", defaulted.host);
    try std.testing.expectEqual(@as(u16, 9092), defaulted.port);

    const explicit = try parseBootstrapServer("broker.example:19092");
    try std.testing.expectEqualStrings("broker.example", explicit.host);
    try std.testing.expectEqual(@as(u16, 19092), explicit.port);

    try std.testing.expectError(error.InvalidBootstrapServer, parseBootstrapServer("localhost:"));
    try std.testing.expectError(error.InvalidBootstrapServer, parseBootstrapServer("localhost:nope"));
    try std.testing.expectError(error.InvalidBootstrapServer, parseBootstrapServer("localhost:0"));
    try std.testing.expectError(error.InvalidBootstrapServer, parseBootstrapServer("localhost:65536"));
    const v6 = try parseBootstrapServer("[::1]:19092");
    try std.testing.expectEqualStrings("::1", v6.host);
    try std.testing.expectEqualStrings("fe80::1%eth0", (try parseBootstrapServer("[fe80::1%eth0]:9092")).host);
    try std.testing.expectEqual(@as(u16, 19092), v6.port);
    try std.testing.expectEqual(@as(u16, 9092), (try parseBootstrapServer("[::1]")).port);
    for ([_][]const u8{ "[::1", "[::1]x:9092", "[::1]:", "[broker]:9092" }) |invalid|
        try std.testing.expectError(error.InvalidBootstrapServer, parseBootstrapServer(invalid));
}

test "Metadata v12 has only two flags before the tag buffer" {
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    try Client.metadataBody(&e, .{ .topic = null });
    try std.testing.expectEqualStrings("\x00\x00\x00\x00", e.written());
    e.reset();
    try Client.metadataBody(&e, .{ .topic = "t" });
    try std.testing.expectEqualStrings("\x02" ++ @as([16]u8, @splat(0)) ++ "\x02t\x00\x00\x00\x00", e.written());
}

test "Metadata v12 only allows auto-creation for a named topic" {
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    try Client.metadataBody(&e, .{ .topic = "t", .allow_auto_topic_creation = true });
    try std.testing.expectEqualStrings("\x02" ++ @as([16]u8, @splat(0)) ++ "\x02t\x00\x01\x00\x00", e.written());
    e.reset();
    try Client.metadataBody(&e, .{ .topic = null, .allow_auto_topic_creation = true });
    try std.testing.expectEqualStrings("\x00\x00\x00\x00", e.written());
}

test "group APIs check versions lazily and coordinator cache is group scoped" {
    var c: Client = undefined;
    c.operation = .metadata;
    c.alloc = std.testing.allocator;
    c.api_ranges = .empty;
    defer c.api_ranges.deinit(c.alloc);
    c.err_ctx = std.mem.zeroes([512]u8);
    c.coordinator_group = "g";
    c.coordinator_node = 7;
    try std.testing.expectEqual(@as(i32, 7), try c.findCoordinator("g"));
    try std.testing.expectError(error.AdminFailed, c.findCoordinator("other"));
    try std.testing.expectError(error.AdminFailed, c.listGroups(c.alloc, false));
    try std.testing.expectError(error.AdminFailed, c.describeGroup(c.alloc, "g"));
    try std.testing.expectError(error.AdminFailed, c.fetchGroupOffsets(c.alloc, .{ .group = "g" }));
    try std.testing.expectError(error.AdminFailed, c.heartbeat(c.alloc, .{ .group = "g", .member_id = "m", .member_epoch = 0 }));
    try std.testing.expectError(error.AdminFailed, c.commitGroupOffsets(c.alloc, .{ .group = "g", .topics = &.{} }));
    try c.api_ranges.put(c.alloc, protocol.api_key.list_groups, .{ .min = 3, .max = 5 });
    try c.requireVersion(protocol.api_key.list_groups, 5, "ListGroups");
    try std.testing.expectError(error.AdminFailed, c.requireVersion(protocol.api_key.list_groups, 6, "ListGroups"));
    try std.testing.expect(Client.isCoordinatorError(.group_load_in_progress));
    try std.testing.expect(Client.isCoordinatorError(.not_coordinator));
    try std.testing.expect(Client.isCoordinatorError(.coordinator_not_available));
    try std.testing.expect(!Client.isCoordinatorError(.group_authorization_failed));
}

test "transaction negotiation and epoch fencing on the wire" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const keys = protocol.api_key;
    const Case = struct {
        tv2: bool,
        commit: bool,
        new_apis: bool = false,
        feature_level: ?i16 = null,
        end_code: protocol.ErrorCode = .none,
    };
    const Broker = struct {
        fn reply(peer: std.Io.net.Stream, corr: i32, body: []const u8, header_tags: bool) !void {
            var buf: [256]u8 = undefined;
            var writer = peer.writer(io, &buf);
            try writer.interface.writeInt(u32, @intCast(body.len + 4 + @as(usize, @intFromBool(header_tags))), .big);
            try writer.interface.writeInt(i32, corr, .big);
            if (header_tags) try writer.interface.writeByte(0);
            try writer.interface.writeAll(body);
            try writer.interface.flush();
        }

        fn request(reader: *std.Io.Reader, buf: []u8, key: i16, ver: i16, corr: i32) !Decoder {
            const n = try reader.takeInt(u32, .big);
            const frame = buf[0..n];
            try reader.readSliceAll(frame);
            var d = Decoder.init(frame);
            try std.testing.expectEqual(key, try d.i16v());
            try std.testing.expectEqual(ver, try d.i16v());
            try std.testing.expectEqual(corr, try d.i32v());
            try d.skip(@intCast(try d.i16v())); // client ID
            try d.tagBuffer();
            return d;
        }

        fn txnResponse(e: *Encoder, code: protocol.ErrorCode, producer: ?protocol.ProducerIdentity) !void {
            e.reset();
            try e.i32v(0);
            try e.i16v(@backingInt(code));
            if (producer) |p| {
                try e.i64v(p.id);
                try e.i16v(p.epoch);
            }
            try e.tagBuffer();
        }

        fn apiVersions(e: *Encoder, ca: Case) !void {
            e.reset();
            const new_apis = ca.tv2 or ca.new_apis;
            const apis = [_][2]i16{
                .{ keys.metadata, 12 },
                .{ keys.find_coordinator, 6 },
                .{ keys.init_producer_id, if (new_apis) 5 else 4 },
                .{ keys.produce, if (new_apis) 12 else 11 },
                .{ keys.end_txn, if (new_apis) 5 else 4 },
                .{ keys.add_partitions_to_txn, 3 },
            };
            try e.i16v(0);
            const advertised = apis[0 .. apis.len - @as(usize, @intFromBool(ca.tv2))];
            try e.compactArrayLen(advertised.len);
            for (advertised) |api| {
                try e.i16v(api[0]);
                try e.i16v(0);
                try e.i16v(api[1]);
                try e.tagBuffer();
            }
            try e.i32v(0);
            const level = ca.feature_level orelse return e.tagBuffer();
            var features = Encoder.init(alloc);
            defer features.deinit();
            try features.compactArrayLen(1);
            try features.compactString("transaction.version");
            try features.i16v(level);
            try features.i16v(0);
            try features.tagBuffer();
            try e.uvarint(3); // tagged fields
            try e.uvarint(1); // FinalizedFeaturesEpoch
            try e.uvarint(8);
            try e.i64v(1);
            try e.uvarint(2); // FinalizedFeatures
            try e.uvarint(features.written().len);
            try e.raw(features.written());
            try e.uvarint(3); // ZkMigrationReady
            try e.uvarint(1);
            try e.boolean(true);
        }
    };

    const cases: []const Case = &.{
        .{ .tv2 = true, .commit = true, .feature_level = 2 },
        .{ .tv2 = true, .commit = false, .feature_level = 3 },
        .{ .tv2 = true, .commit = false, .end_code = .invalid_txn_state, .feature_level = 2 },
        .{ .tv2 = false, .commit = true },
        .{ .tv2 = false, .commit = true, .feature_level = 2 },
        .{ .tv2 = false, .commit = true, .new_apis = true },
        .{ .tv2 = false, .commit = true, .new_apis = true, .feature_level = 0 },
        .{ .tv2 = false, .commit = false },
    };
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    const port = server.socket.address.getPort();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var body = Encoder.init(alloc);
    defer body.deinit();

    for (cases) |ca| {
        var c = Client.init(alloc, io, &env, &cfg);
        defer c.deinit();
        const coord_conn = try transport.connect(io, alloc, &env, "127.0.0.1", port, null, null);
        try c.conns.put(alloc, Client.connKey(1, Client.txn_coord_slot), coord_conn);
        c.txn_coordinator_node = 1;
        const coord_peer = try server.accept(io);
        defer coord_peer.close(io);
        var coord_buf: [512]u8 = undefined;
        var coord_reader = coord_peer.reader(io, &coord_buf);
        var req: [512]u8 = undefined;

        const produce_key = Client.connKey(1, 0);
        const produce_conn = try transport.connect(io, alloc, &env, "127.0.0.1", port, null, null);
        try c.conns.put(alloc, produce_key, produce_conn);
        const produce_peer = try server.accept(io);
        defer produce_peer.close(io);
        try c.partitions.append(alloc, .{ .index = 0, .leader = 1 });

        var corr = protocol.lastCorrelationId() + 1;
        try Broker.apiVersions(&body, ca);
        const response = body.written();
        try std.testing.expectError(error.Truncated, c.parseApiVersions(response[0 .. response.len - 1]));
        try Broker.reply(coord_peer, corr, body.written(), false);
        try c.postConnect(coord_conn, .control);
        _ = try Broker.request(&coord_reader.interface, &req, keys.api_versions, 3, corr);
        try std.testing.expectEqual(ca.feature_level orelse 0, c.txn_version_max);

        corr += 1;
        try Broker.txnResponse(&body, .none, .{ .id = 7, .epoch = 2 });
        try Broker.reply(coord_peer, corr, body.written(), true);
        try c.initTransaction("txn");
        _ = try Broker.request(&coord_reader.interface, &req, keys.init_producer_id, if (ca.tv2) 5 else 4, corr);
        try std.testing.expect(!c.hasActiveTxn());
        try c.endTransaction(false, null);
        try std.testing.expectEqual(corr, protocol.lastCorrelationId());

        corr += 1;
        if (!ca.tv2) {
            const add_ok = "\x00\x00\x00\x00\x02\x06topic\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00";
            try Broker.reply(coord_peer, corr, add_ok, true);
            corr += 1;
        }
        const records: []const []const protocol.Record = &.{&.{.{ .value = "value" }}};
        try c.produceEnqueue("topic", &.{0}, records);
        if (!ca.tv2) _ = try Broker.request(&coord_reader.interface, &req, keys.add_partitions_to_txn, 3, corr - 1);
        var produce_buf: [512]u8 = undefined;
        var produce_reader = produce_peer.reader(io, &produce_buf);
        var produce = try Broker.request(&produce_reader.interface, &req, keys.produce, if (ca.tv2) 12 else 11, corr);
        try std.testing.expectEqualStrings("txn", (try produce.compactString()).?);
        try std.testing.expect(c.hasActiveTxn());
        try std.testing.expectEqual(if (ca.tv2) @as(u32, 0) else 1, c.txn_added_parts.count());
        try std.testing.expectEqual(1, c.seqs.get(0).?.next);

        if (ca.commit) {
            body.reset();
            try encodeProduceResponse(&body, 0, .none, 0);
            try Broker.reply(produce_peer, corr, body.written(), true);
            try c.produceDrain("topic");
            try std.testing.expectEqual(1, c.acked_records);
        } else {
            c.dropConn(produce_key);
            try std.testing.expect(c.txn_produce_unsettled_until != null);
        }

        corr += 1;
        const new_identity: protocol.ProducerIdentity = .{ .id = 9, .epoch = 3 };
        try Broker.txnResponse(&body, ca.end_code, if (!ca.tv2) null else if (ca.end_code == .none) new_identity else .{ .id = -1, .epoch = -1 });
        try Broker.reply(coord_peer, corr, body.written(), true);
        try c.endTransaction(ca.commit, null);
        var end_txn = try Broker.request(&coord_reader.interface, &req, keys.end_txn, if (ca.tv2) 5 else 4, corr);
        try std.testing.expectEqualStrings("txn", (try end_txn.compactString()).?);
        try std.testing.expectEqual(7, try end_txn.i64v());
        try std.testing.expectEqual(2, try end_txn.i16v());
        try std.testing.expectEqual(ca.commit, try end_txn.boolean());
        try std.testing.expectEqual(corr, protocol.lastCorrelationId());
        const bumped = ca.tv2 and ca.end_code == .none;
        try std.testing.expectEqual(if (bumped) @as(i64, 9) else 7, c.producer_id);
        try std.testing.expectEqual(if (bumped) @as(i16, 3) else 2, c.producer_epoch);
        try std.testing.expectEqual(if (bumped) @as(u32, 0) else 1, c.seqs.count());
        try std.testing.expect(!c.hasActiveTxn());
        try std.testing.expectEqual(null, c.txn_produce_unsettled_until);
    }
}

test "abort treats fenced producer as already aborted by broker while commit still fails" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const cfg: config.Config = .{ .bootstrap_servers = &.{} };
    var c = Client.init(alloc, io, &env, &cfg);
    defer c.deinit();

    // Case 1: already fenced (e.g. Produce returned INVALID_PRODUCER_EPOCH after broker timeout).
    c.txn_id = "tx-fenced";
    c.producer_inited = true;
    c.producer_id = 42;
    c.producer_epoch = 0;
    c.txn_add_attempted = true;
    try c.txn_added_parts.put(alloc, 0, {});
    c.txn_fenced = true;
    try std.testing.expect(c.abortTransactionBestEffort());
    try std.testing.expect(!c.hasActiveTxn());
    try std.testing.expectEqual(@as(u32, 0), c.txn_added_parts.count());

    // Set up a mock transaction coordinator socket for EndTxn responses.
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    const conn = try transport.connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), null, null);
    try c.conns.put(alloc, Client.connKey(1, Client.txn_coord_slot), conn);
    c.txn_coordinator_node = 1;
    const peer = try server.accept(io);
    defer peer.close(io);

    const writeEndTxnRespWithCorr = struct {
        fn send(p: std.Io.net.Stream, a: std.mem.Allocator, corr: i32, code: protocol.ErrorCode) !void {
            var body = Encoder.init(a);
            defer body.deinit();
            try body.i32v(corr);
            try body.tagBuffer();
            try body.i32v(0); // throttle_time_ms
            try body.i16v(@backingInt(code));
            try body.tagBuffer();
            var frame = Encoder.init(a);
            defer frame.deinit();
            try frame.i32v(@intCast(body.written().len));
            try frame.raw(body.written());
            var wbuf: [128]u8 = undefined;
            var w = p.writer(std.testing.io, &wbuf);
            try w.interface.writeAll(frame.written());
            try w.interface.flush();
        }
    }.send;
    const writeEndTxnResp = struct {
        fn send(p: std.Io.net.Stream, a: std.mem.Allocator, code: protocol.ErrorCode) !void {
            try writeEndTxnRespWithCorr(p, a, protocol.lastCorrelationId() + 1, code);
        }
    }.send;

    // Case 2: EndTxn(abort) returns PRODUCER_FENCED -> known aborted, no error.
    c.txn_fenced = false;
    c.txn_add_attempted = true;
    try c.txn_added_parts.put(alloc, 0, {});
    try writeEndTxnResp(peer, alloc, .producer_fenced);
    try std.testing.expect(c.abortTransactionBestEffort());
    try std.testing.expect(c.txn_fenced);
    try std.testing.expect(!c.hasActiveTxn());

    // Case 3: EndTxn(abort) returns INVALID_PRODUCER_EPOCH -> known aborted, no error.
    c.txn_fenced = false;
    c.txn_add_attempted = true;
    try c.txn_added_parts.put(alloc, 0, {});
    try writeEndTxnResp(peer, alloc, .invalid_producer_epoch);
    try std.testing.expect(c.abortTransactionBestEffort());
    try std.testing.expect(c.txn_fenced);
    try std.testing.expect(!c.hasActiveTxn());

    // Case 4a: Unambiguous first EndTxn(commit) returns PRODUCER_FENCED ->
    // fails with "aborted by Kafka" context and clears active txn state.
    c.txn_fenced = false;
    c.txn_fence_code = null;
    c.txn_add_attempted = true;
    try c.txn_added_parts.put(alloc, 0, {});
    try writeEndTxnResp(peer, alloc, .producer_fenced);
    try std.testing.expectError(error.ProduceFailed, c.endTransaction(true, null));
    try std.testing.expect(std.mem.indexOf(u8, c.errDetail(), "aborted by Kafka") != null);
    try std.testing.expect(c.txn_fenced);
    try std.testing.expect(!c.txn_commit_dispatched);
    try std.testing.expect(!c.hasActiveTxn());
    try std.testing.expect(c.abortTransactionBestEffort());

    // Case 4b: Ambiguous retried EndTxn(commit) (first attempt retriable, retry
    // returns PRODUCER_FENCED) -> fails with "outcome unknown", keeps
    // txn_commit_dispatched set, and a subsequent abort must not claim aborted.
    c.txn_fenced = false;
    c.txn_fence_code = null;
    c.txn_add_attempted = true;
    try c.txn_added_parts.put(alloc, 0, {});
    const base_corr = protocol.lastCorrelationId();
    try writeEndTxnRespWithCorr(peer, alloc, base_corr + 1, .concurrent_transactions);
    try writeEndTxnRespWithCorr(peer, alloc, base_corr + 2, .producer_fenced);
    try std.testing.expectError(error.ProduceFailed, c.endTransaction(true, null));
    try std.testing.expect(std.mem.indexOf(u8, c.errDetail(), "outcome unknown") != null);
    try std.testing.expect(c.txn_fenced);
    try std.testing.expect(c.txn_commit_dispatched);
    try std.testing.expectError(error.ProduceFailed, c.endTransaction(false, null));
    try std.testing.expect(!c.abortTransactionBestEffort());
    try std.testing.expect(!c.hasActiveTxn());

    // Case 5: EndTxn(abort) returns a non-fenced fatal error -> still reports failure.
    c.txn_fenced = false;
    c.txn_fence_code = null;
    c.txn_add_attempted = true;
    try c.txn_added_parts.put(alloc, 0, {});
    try writeEndTxnResp(peer, alloc, .transactional_id_authorization_failed);
    try std.testing.expectError(error.ProduceFailed, c.endTransaction(false, null));
    c.clearTxnState();

    // Case 6: Fencing first discovered while settleProduceBeforeAbort() drains
    // an in-flight ProduceResponse skips EndTxn(abort) and succeeds cleanly.
    var prod_server = try addr.listen(io, .{});
    defer prod_server.deinit(io);
    const prod_conn = try transport.connect(io, alloc, &env, "127.0.0.1", prod_server.socket.address.getPort(), null, null);
    const prod_key = Client.connKey(2, 0);
    try c.conns.put(alloc, prod_key, prod_conn);
    const prod_peer = try prod_server.accept(io);
    defer prod_peer.close(io);

    const pidx_slice = try alloc.alloc(i32, 1);
    pidx_slice[0] = 0;
    try c.outstanding.append(alloc, .{
        .ckey = prod_key,
        .corr = 77,
        .pidx = pidx_slice,
        .pending = 1,
        .batches = try alloc.alloc([]const u8, 0),
        .counts = try alloc.alloc(u32, 0),
        .bytes = 0,
        .sent = std.Io.Timestamp.now(io, .awake),
    });

    // Write a ProduceResponse v11 with INVALID_PRODUCER_EPOCH for partition 0.
    var pbody = Encoder.init(alloc);
    defer pbody.deinit();
    try pbody.i32v(77); // correlation_id
    try pbody.tagBuffer(); // response header v1 tags
    try pbody.compactArrayLen(1); // responses (1 topic)
    try pbody.compactString("t"); // topic name
    try pbody.compactArrayLen(1); // partition_responses (1 partition)
    try pbody.i32v(0); // partition index
    try pbody.i16v(@backingInt(protocol.ErrorCode.invalid_producer_epoch));
    try pbody.i64v(-1); // base_offset
    try pbody.i64v(-1); // log_append_time_ms
    try pbody.i64v(-1); // log_start_offset
    try pbody.compactArrayLen(0); // record_errors
    try pbody.compactString(null); // error_message
    try pbody.tagBuffer(); // partition tags
    try pbody.tagBuffer(); // topic tags
    try pbody.i32v(0); // throttle_time_ms
    try pbody.tagBuffer(); // response tags
    var pframe = Encoder.init(alloc);
    defer pframe.deinit();
    try pframe.i32v(@intCast(pbody.written().len));
    try pframe.raw(pbody.written());
    var pwbuf: [256]u8 = undefined;
    var pw = prod_peer.writer(io, &pwbuf);
    try pw.interface.writeAll(pframe.written());
    try pw.interface.flush();

    // Clear coordinator cache so any attempt to send EndTxn(abort) would fail.
    c.txn_coordinator_node = -1;
    c.txn_fenced = false;
    c.txn_fence_code = null;
    c.txn_add_attempted = true;
    try c.txn_added_parts.put(alloc, 0, {});
    try std.testing.expect(c.abortTransactionBestEffort());
    try std.testing.expect(c.txn_fenced);
    try std.testing.expectEqual(@as(?protocol.ErrorCode, .invalid_producer_epoch), c.txn_fence_code);
    try std.testing.expect(!c.hasActiveTxn());
}
