//! Kafka wire protocol: KIP-482 flexible-version encoding primitives,
//! request/response framing, and record batch v2 (magic 2) encoding.

const std = @import("std");
const builtin = @import("builtin");
const decompress = @import("decompress.zig");
const compress = @import("compress.zig");

pub const api_key = struct {
    pub const find_coordinator: i16 = 10;
    pub const join_group: i16 = 11;
    pub const heartbeat: i16 = 12;
    pub const leave_group: i16 = 13;
    pub const sync_group: i16 = 14;
    pub const offset_commit: i16 = 8;
    pub const offset_fetch: i16 = 9;
    pub const describe_groups: i16 = 15;
    pub const list_groups: i16 = 16;
    pub const consumer_group_heartbeat: i16 = 68;
    pub const consumer_group_describe: i16 = 69;
    pub const produce: i16 = 0;
    pub const fetch: i16 = 1;
    pub const list_offsets: i16 = 2;
    pub const metadata: i16 = 3;
    pub const api_versions: i16 = 18;
    pub const create_topics: i16 = 19;
    pub const delete_topics: i16 = 20;
    pub const create_partitions: i16 = 37;
    pub const incremental_alter_configs: i16 = 44;
    pub const sasl_handshake: i16 = 17;
    pub const init_producer_id: i16 = 22;
    pub const offset_for_leader_epoch: i16 = 23;
    pub const add_partitions_to_txn: i16 = 24;
    pub const end_txn: i16 = 26;
    pub const sasl_authenticate: i16 = 36;
};

/// Request versions this client pins, all flexible (Kafka 4.x baseline).
pub const version = struct {
    pub const find_coordinator: i16 = 6;
    pub const join_group: i16 = 9;
    pub const heartbeat: i16 = 4;
    pub const leave_group: i16 = 5;
    pub const sync_group: i16 = 5;
    pub const offset_commit: i16 = 9;
    pub const offset_fetch: i16 = 9;
    pub const describe_groups: i16 = 6;
    pub const list_groups: i16 = 5;
    pub const consumer_group_heartbeat: i16 = 1;
    pub const consumer_group_describe: i16 = 0;
    pub const api_versions: i16 = 3;
    pub const metadata: i16 = 12;
    pub const produce: i16 = 11;
    pub const produce_tv2: i16 = 12;
    pub const fetch: i16 = 12;
    pub const list_offsets: i16 = 8;
    pub const sasl_handshake: i16 = 1;
    pub const sasl_authenticate: i16 = 2;
    pub const init_producer_id: i16 = 4;
    pub const init_producer_id_tv2: i16 = 5;
    pub const offset_for_leader_epoch: i16 = 4;
    pub const add_partitions_to_txn: i16 = 3;
    pub const end_txn: i16 = 4;
    pub const end_txn_tv2: i16 = 5;
    pub const create_topics: i16 = 7;
    pub const delete_topics: i16 = 6;
    pub const create_partitions: i16 = 3;
    pub const incremental_alter_configs: i16 = 1;
};

pub const ErrorCode = enum(i16) {
    none = 0,
    unknown_server_error = -1,
    offset_out_of_range = 1,
    unknown_topic_or_partition = 3,
    leader_not_available = 5,
    not_leader_or_follower = 6,
    request_timed_out = 7,
    broker_not_available = 8,
    replica_not_available = 9,
    message_too_large = 10,
    stale_controller_epoch = 11,
    network_exception = 13,
    group_load_in_progress = 14,
    coordinator_not_available = 15,
    not_coordinator = 16,
    invalid_topic_exception = 17,
    not_enough_replicas = 19,
    not_enough_replicas_after_append = 20,
    out_of_order_sequence_number = 45,
    duplicate_sequence_number = 46,
    invalid_producer_epoch = 47,
    invalid_txn_state = 48,
    invalid_producer_id_mapping = 49,
    invalid_transaction_timeout = 50,
    concurrent_transactions = 51,
    transaction_coordinator_fenced = 52,
    transactional_id_authorization_failed = 53,
    operation_not_attempted = 55,
    unknown_producer_id = 59,
    producer_fenced = 90,
    transactional_id_not_found = 105,
    transaction_abortable = 120,
    invalid_required_acks = 21,
    topic_authorization_failed = 29,
    cluster_authorization_failed = 31,
    unsupported_sasl_mechanism = 33,
    illegal_sasl_state = 34,
    unsupported_version = 35,
    topic_already_exists = 36,
    invalid_partitions = 37,
    invalid_replication_factor = 38,
    invalid_replica_assignment = 39,
    invalid_config = 40,
    not_controller = 41,
    invalid_request = 42,
    policy_violation = 44,
    sasl_authentication_failed = 58,
    topic_deletion_disabled = 73,
    fenced_leader_epoch = 74,
    unknown_leader_epoch = 75,
    unsupported_compression_type = 76,
    offset_not_available = 78,
    invalid_record = 87,
    unknown_topic_id = 100,
    unknown_member_id = 25,
    illegal_generation = 22,
    inconsistent_group_protocol = 23,
    invalid_group_id = 24,
    rebalance_in_progress = 27,
    member_id_required = 79,
    fenced_instance_id = 82,
    unsupported_assignor = 112,
    group_authorization_failed = 30,
    group_id_not_found = 69,
    fetch_session_id_not_found = 70,
    invalid_fetch_session_epoch = 71,
    non_empty_group = 68,
    fenced_member_epoch = 110,
    unreleased_instance_id = 111,
    stale_member_epoch = 113,
    unstable_offset_commit = 88,
    _,

    pub fn name(self: ErrorCode) []const u8 {
        return switch (self) {
            .unknown_member_id => "UNKNOWN_MEMBER_ID",
            .illegal_generation => "ILLEGAL_GENERATION",
            .inconsistent_group_protocol => "INCONSISTENT_GROUP_PROTOCOL",
            .invalid_group_id => "INVALID_GROUP_ID",
            .rebalance_in_progress => "REBALANCE_IN_PROGRESS",
            .member_id_required => "MEMBER_ID_REQUIRED",
            .fenced_instance_id => "FENCED_INSTANCE_ID",
            .unsupported_assignor => "UNSUPPORTED_ASSIGNOR",
            .group_authorization_failed => "GROUP_AUTHORIZATION_FAILED",
            .group_id_not_found => "GROUP_ID_NOT_FOUND",
            .non_empty_group => "NON_EMPTY_GROUP",
            .fenced_member_epoch => "FENCED_MEMBER_EPOCH",
            .unreleased_instance_id => "UNRELEASED_INSTANCE_ID",
            .stale_member_epoch => "STALE_MEMBER_EPOCH",
            .unstable_offset_commit => "UNSTABLE_OFFSET_COMMIT",
            .none => "NONE",
            .unknown_server_error => "UNKNOWN_SERVER_ERROR",
            .offset_out_of_range => "OFFSET_OUT_OF_RANGE",
            .unknown_topic_or_partition => "UNKNOWN_TOPIC_OR_PARTITION",
            .leader_not_available => "LEADER_NOT_AVAILABLE",
            .not_leader_or_follower => "NOT_LEADER_OR_FOLLOWER",
            .request_timed_out => "REQUEST_TIMED_OUT",
            .broker_not_available => "BROKER_NOT_AVAILABLE",
            .replica_not_available => "REPLICA_NOT_AVAILABLE",
            .message_too_large => "MESSAGE_TOO_LARGE",
            .stale_controller_epoch => "STALE_CONTROLLER_EPOCH",
            .network_exception => "NETWORK_EXCEPTION",
            .group_load_in_progress => "COORDINATOR_LOAD_IN_PROGRESS",
            .coordinator_not_available => "COORDINATOR_NOT_AVAILABLE",
            .not_coordinator => "NOT_COORDINATOR",
            .invalid_topic_exception => "INVALID_TOPIC_EXCEPTION",
            .not_enough_replicas => "NOT_ENOUGH_REPLICAS",
            .not_enough_replicas_after_append => "NOT_ENOUGH_REPLICAS_AFTER_APPEND",
            .out_of_order_sequence_number => "OUT_OF_ORDER_SEQUENCE_NUMBER",
            .duplicate_sequence_number => "DUPLICATE_SEQUENCE_NUMBER",
            .invalid_producer_epoch => "INVALID_PRODUCER_EPOCH",
            .invalid_txn_state => "INVALID_TXN_STATE",
            .invalid_producer_id_mapping => "INVALID_PRODUCER_ID_MAPPING",
            .invalid_transaction_timeout => "INVALID_TRANSACTION_TIMEOUT",
            .concurrent_transactions => "CONCURRENT_TRANSACTIONS",
            .transaction_coordinator_fenced => "TRANSACTION_COORDINATOR_FENCED",
            .transactional_id_authorization_failed => "TRANSACTIONAL_ID_AUTHORIZATION_FAILED",
            .operation_not_attempted => "OPERATION_NOT_ATTEMPTED",
            .unknown_producer_id => "UNKNOWN_PRODUCER_ID",
            .producer_fenced => "PRODUCER_FENCED",
            .transactional_id_not_found => "TRANSACTIONAL_ID_NOT_FOUND",
            .transaction_abortable => "TRANSACTION_ABORTABLE",
            .invalid_required_acks => "INVALID_REQUIRED_ACKS",
            .topic_authorization_failed => "TOPIC_AUTHORIZATION_FAILED",
            .cluster_authorization_failed => "CLUSTER_AUTHORIZATION_FAILED",
            .unsupported_sasl_mechanism => "UNSUPPORTED_SASL_MECHANISM",
            .illegal_sasl_state => "ILLEGAL_SASL_STATE",
            .unsupported_version => "UNSUPPORTED_VERSION",
            .topic_already_exists => "TOPIC_ALREADY_EXISTS",
            .invalid_partitions => "INVALID_PARTITIONS",
            .invalid_replication_factor => "INVALID_REPLICATION_FACTOR",
            .invalid_replica_assignment => "INVALID_REPLICA_ASSIGNMENT",
            .invalid_config => "INVALID_CONFIG",
            .not_controller => "NOT_CONTROLLER",
            .invalid_request => "INVALID_REQUEST",
            .policy_violation => "POLICY_VIOLATION",
            .sasl_authentication_failed => "SASL_AUTHENTICATION_FAILED",
            .topic_deletion_disabled => "TOPIC_DELETION_DISABLED",
            .unknown_topic_id => "UNKNOWN_TOPIC_ID",
            .fetch_session_id_not_found => "FETCH_SESSION_ID_NOT_FOUND",
            .invalid_fetch_session_epoch => "INVALID_FETCH_SESSION_EPOCH",
            .fenced_leader_epoch => "FENCED_LEADER_EPOCH",
            .unknown_leader_epoch => "UNKNOWN_LEADER_EPOCH",
            .unsupported_compression_type => "UNSUPPORTED_COMPRESSION_TYPE",
            .offset_not_available => "OFFSET_NOT_AVAILABLE",
            .invalid_record => "INVALID_RECORD",
            _ => "UNKNOWN_ERROR",
        };
    }

    /// Produce/broker errors worth retrying after a metadata refresh.
    pub fn retriable(self: ErrorCode) bool {
        return switch (self) {
            .leader_not_available,
            .not_leader_or_follower,
            .request_timed_out,
            .broker_not_available,
            .network_exception,
            .not_enough_replicas,
            .not_enough_replicas_after_append,
            .unknown_topic_or_partition,
            .fenced_leader_epoch,
            .unknown_leader_epoch,
            .offset_not_available,
            .fetch_session_id_not_found,
            .invalid_fetch_session_epoch,
            .group_load_in_progress,
            .coordinator_not_available,
            .not_coordinator,
            .concurrent_transactions,
            => true,
            else => false,
        };
    }
};

pub const ProtoError = error{
    Truncated,
    Overflow,
    NegativeLength,
    OutOfMemory,
    WriteFailed,
};

// ---------------------------------------------------------------------------
// Encoder
// ---------------------------------------------------------------------------

pub const Encoder = struct {
    aw: std.Io.Writer.Allocating,

    pub fn init(alloc: std.mem.Allocator) Encoder {
        return .{ .aw = std.Io.Writer.Allocating.init(alloc) };
    }

    pub fn deinit(e: *Encoder) void {
        e.aw.deinit();
    }

    pub fn written(e: *Encoder) []u8 {
        return e.aw.written();
    }

    pub fn reset(e: *Encoder) void {
        e.aw.writer.end = 0;
    }

    fn w(e: *Encoder) *std.Io.Writer {
        return &e.aw.writer;
    }

    pub fn raw(e: *Encoder, bytes: []const u8) ProtoError!void {
        e.w().writeAll(bytes) catch return error.OutOfMemory;
    }

    pub fn u8v(e: *Encoder, v: u8) ProtoError!void {
        e.w().writeByte(v) catch return error.OutOfMemory;
    }

    pub fn boolean(e: *Encoder, v: bool) ProtoError!void {
        try e.u8v(if (v) 1 else 0);
    }

    pub fn i8v(e: *Encoder, v: i8) ProtoError!void {
        try e.u8v(@bitCast(v));
    }

    pub fn i16v(e: *Encoder, v: i16) ProtoError!void {
        var b: [2]u8 = undefined;
        std.mem.writeInt(i16, &b, v, .big);
        try e.raw(&b);
    }

    pub fn i32v(e: *Encoder, v: i32) ProtoError!void {
        var b: [4]u8 = undefined;
        std.mem.writeInt(i32, &b, v, .big);
        try e.raw(&b);
    }

    pub fn i64v(e: *Encoder, v: i64) ProtoError!void {
        var b: [8]u8 = undefined;
        std.mem.writeInt(i64, &b, v, .big);
        try e.raw(&b);
    }

    pub fn u32v(e: *Encoder, v: u32) ProtoError!void {
        var b: [4]u8 = undefined;
        std.mem.writeInt(u32, &b, v, .big);
        try e.raw(&b);
    }

    pub fn uvarint(e: *Encoder, v: u64) ProtoError!void {
        var b: [10]u8 = undefined;
        var n = v;
        var i: usize = 0;
        while (true) {
            b[i] = @intCast(n & 0x7f);
            n >>= 7;
            if (n == 0) break;
            b[i] |= 0x80;
            i += 1;
        }
        try e.raw(b[0 .. i + 1]);
    }

    pub fn varint(e: *Encoder, v: i32) ProtoError!void {
        try e.uvarint(@as(u32, @bitCast(v)) << 1 ^ @as(u32, @bitCast(v >> 31)));
    }

    pub fn varlong(e: *Encoder, v: i64) ProtoError!void {
        try e.uvarint(@as(u64, @bitCast(v)) << 1 ^ @as(u64, @bitCast(v >> 63)));
    }

    pub fn compactString(e: *Encoder, s: ?[]const u8) ProtoError!void {
        if (s) |str| {
            try e.uvarint(str.len + 1);
            try e.raw(str);
        } else {
            try e.uvarint(0);
        }
    }

    /// Same on the wire as compactString; kept separate for opaque blobs like
    /// record batches and SASL tokens.
    pub fn compactBytes(e: *Encoder, s: ?[]const u8) ProtoError!void {
        try e.compactString(s);
    }

    /// Element count for a non-nullable COMPACT_ARRAY.
    pub fn compactArrayLen(e: *Encoder, n: usize) ProtoError!void {
        try e.uvarint(n + 1);
    }

    pub fn tagBuffer(e: *Encoder) ProtoError!void {
        try e.uvarint(0);
    }

    /// Legacy (non-compact) NULLABLE_STRING for request header client_id.
    pub fn nullableString(e: *Encoder, s: ?[]const u8) ProtoError!void {
        if (s) |str| {
            try e.i16v(@intCast(str.len));
            try e.raw(str);
        } else {
            try e.i16v(-1);
        }
    }

    /// Legacy (non-compact) non-nullable STRING.
    pub fn string(e: *Encoder, s: []const u8) ProtoError!void {
        try e.i16v(@intCast(s.len));
        try e.raw(s);
    }
};

// ---------------------------------------------------------------------------
// Decoder
// ---------------------------------------------------------------------------

pub const Decoder = struct {
    data: []const u8,
    pos: usize = 0,

    pub fn init(data: []const u8) Decoder {
        return .{ .data = data };
    }

    fn need(d: *Decoder, n: usize) ProtoError!void {
        if (d.pos > d.data.len or n > d.data.len - d.pos) return error.Truncated;
    }

    pub fn u8v(d: *Decoder) ProtoError!u8 {
        try d.need(1);
        defer d.pos += 1;
        return d.data[d.pos];
    }

    pub fn boolean(d: *Decoder) ProtoError!bool {
        return (try d.u8v()) != 0;
    }

    pub fn i8v(d: *Decoder) ProtoError!i8 {
        return @bitCast(try d.u8v());
    }

    pub fn i16v(d: *Decoder) ProtoError!i16 {
        try d.need(2);
        defer d.pos += 2;
        return std.mem.readInt(i16, d.data[d.pos..][0..2], .big);
    }

    pub fn i32v(d: *Decoder) ProtoError!i32 {
        try d.need(4);
        defer d.pos += 4;
        return std.mem.readInt(i32, d.data[d.pos..][0..4], .big);
    }

    pub fn u32v(d: *Decoder) ProtoError!u32 {
        try d.need(4);
        defer d.pos += 4;
        return std.mem.readInt(u32, d.data[d.pos..][0..4], .big);
    }

    pub fn i64v(d: *Decoder) ProtoError!i64 {
        try d.need(8);
        defer d.pos += 8;
        return std.mem.readInt(i64, d.data[d.pos..][0..8], .big);
    }

    pub fn uvarint(d: *Decoder) ProtoError!u64 {
        var result: u64 = 0;
        var shift: u8 = 0;
        while (true) {
            const b = try d.u8v();
            if (shift == 63) {
                if (b > 1) return error.Overflow;
                return result | (@as(u64, b) << 63);
            }
            result |= @as(u64, b & 0x7f) << @intCast(shift);
            if (b & 0x80 == 0) return result;
            shift += 7;
        }
    }

    pub fn varint(d: *Decoder) ProtoError!i32 {
        const v = try d.uvarint();
        const u: u32 = @truncate(v);
        return @bitCast((u >> 1) ^ (0 -% (u & 1)));
    }

    pub fn varlong(d: *Decoder) ProtoError!i64 {
        const v = try d.uvarint();
        return @bitCast((v >> 1) ^ (0 -% (v & 1)));
    }

    fn compactSpan(d: *Decoder, out_slice: *[]const u8) ProtoError!u8 {
        const n = try d.uvarint();
        if (n == 0) return 0;
        const len = n - 1;
        if (len > std.math.maxInt(usize)) return error.Overflow;
        const l: usize = @intCast(len);
        try d.need(l);
        const start = d.pos;
        d.pos += l;
        out_slice.* = d.data[start..][0..l];
        return 1;
    }

    pub fn compactBytes(d: *Decoder) ProtoError!?[]const u8 {
        var s: []const u8 = undefined;
        if ((try d.compactSpan(&s)) == 0) return null;
        return s;
    }

    pub fn compactString(d: *Decoder) ProtoError!?[]const u8 {
        return d.compactBytes();
    }

    /// Returns -1 for a null array.
    pub fn compactArrayLen(d: *Decoder) ProtoError!i64 {
        const n = try d.uvarint();
        if (n == 0) return -1;
        return @intCast(n - 1);
    }

    pub fn tagBuffer(d: *Decoder) ProtoError!void {
        const count = try d.uvarint();
        var i: u64 = 0;
        while (i < count) : (i += 1) {
            _ = try d.uvarint(); // tag
            const size = try d.uvarint();
            if (size > std.math.maxInt(usize)) return error.Overflow;
            try d.need(@intCast(size));
            d.pos += @intCast(size);
        }
    }

    /// Skip n raw bytes.
    pub fn skip(d: *Decoder, n: usize) ProtoError!void {
        try d.need(n);
        d.pos += n;
    }

    /// Skip a COMPACT_ARRAY of fixed 4-byte elements (replica/isr node lists).
    pub fn skipCompactI32Array(d: *Decoder) ProtoError!void {
        const n = try d.compactArrayLen();
        if (n < 0) return;
        try d.need(@as(usize, @intCast(n)) * 4);
        d.pos += @as(usize, @intCast(n)) * 4;
    }
};

// ---------------------------------------------------------------------------
// Group APIs (Apache Kafka 4.0 flexible schemas)
// ---------------------------------------------------------------------------

test "group requests golden bytes" {
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    try findCoordinatorRequest(&e, "g");
    try std.testing.expectEqualStrings("\x00\x02\x02g\x00", e.written());
    e.reset();
    try describeGroupRequest(&e, "g");
    try std.testing.expectEqualStrings("\x02\x02g\x00\x00", e.written());
    e.reset();
    try listGroupsRequest(&e, false);
    try std.testing.expectEqualStrings("\x01\x02\x09consumer\x00", e.written());
    e.reset();
    try listGroupsRequest(&e, true);
    try std.testing.expectEqualStrings("\x01\x01\x00", e.written());
    e.reset();
    try offsetFetchRequest(&e, .{ .group = "g" });
    try std.testing.expectEqualStrings("\x02\x02g\x00\xff\xff\xff\xff\x00\x00\x00\x00", e.written());
    e.reset();
    try offsetFetchRequest(&e, .{
        .group = "g",
        .member_id = "m",
        .member_epoch = 2,
        .topics = &.{.{ .name = "t", .partitions = &.{0} }},
        .require_stable = true,
    });
    try std.testing.expectEqualStrings("\x02\x02g\x02m\x00\x00\x00\x02\x02\x02t\x02\x00\x00\x00\x00\x00\x00\x01\x00", e.written());
    e.reset();
    try offsetCommitRequest(&e, .{ .group = "g", .topics = &.{} });
    try std.testing.expectEqualStrings("\x02g\xff\xff\xff\xff\x01\x00\x01\x00", e.written());
    e.reset();
    try offsetCommitRequest(&e, .{ .group = "g", .member_id = "m", .member_epoch = 2, .topics = &.{.{ .name = "t", .partitions = &.{.{ .partition = 0, .offset = 3 }} }} });
    try std.testing.expectEqualStrings("\x02g\x00\x00\x00\x02\x02m\x00\x02\x02t\x02" ++
        "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x03\xff\xff\xff\xff\x00\x00\x00\x00", e.written());
    e.reset();
    try heartbeatRequest(&e, .{ .group = "g", .member_id = "m", .member_epoch = 0, .rebalance_timeout_ms = 30000, .topics = &.{"t"}, .assignment = &.{} });
    try std.testing.expectEqualStrings("\x02g\x02m\x00\x00\x00\x00\x00\x00\x00\x00\x75\x30\x02\x02t\x00\x00\x01\x00", e.written());
    e.reset();
    try heartbeatRequest(&e, .{ .group = "g", .member_id = "m", .member_epoch = 2 });
    try std.testing.expectEqualStrings("\x02g\x02m\x00\x00\x00\x02\x00\x00\xff\xff\xff\xff\x00\x00\x00\x00\x00", e.written());
    e.reset();
    try heartbeatRequest(&e, .{ .group = "g", .member_id = "m", .member_epoch = -1 });
    try std.testing.expectEqualStrings("\x02g\x02m\xff\xff\xff\xff\x00\x00\xff\xff\xff\xff\x00\x00\x00\x00\x00", e.written());
}

test "group responses empty errors tags and truncation" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var coord = Decoder.init("\x00\x00\x00\x00\x02\x02g\x00\x00\x00\x01\x02h\x00\x00\x23\x84\x00\x00\x00\x00\x01\x04\x02ab");
    const c = try coordinatorResponse(&coord);
    try std.testing.expectEqual(@as(i32, 1), c.node);
    try std.testing.expectEqualStrings("h", c.host);
    try std.testing.expectEqual(coord.data.len, coord.pos);
    var listed = Decoder.init("\x00\x00\x00\x00\x00\x00\x02\x02g\x09consumer\x06Empty\x09consumer\x00\x00");
    const l = try listGroupsResponse(&listed, a);
    try std.testing.expectEqualStrings("g", l.groups[0].group);
    try std.testing.expectEqualStrings("Empty", l.groups[0].state);
    var empty = Decoder.init("\x00\x00\x00\x00\x00\x0e\x01\x00");
    const el = try listGroupsResponse(&empty, a);
    try std.testing.expectEqual(ErrorCode.group_load_in_progress, el.code);
    try std.testing.expectEqual(@as(usize, 0), el.groups.len);
    var offsets = Decoder.init("\x00\x00\x00\x00\x02\x02g\x02\x02t\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x03\xff\xff\xff\xff\x00\x00\x00\x00\x00\x00\x00\x00\x00");
    const fetched = try offsetFetchResponse(&offsets, a);
    try std.testing.expectEqual(@as(i64, 3), fetched.offsets[0].offset);
    try std.testing.expectEqualStrings("t", fetched.offsets[0].topic);
    var no_offsets = Decoder.init("\x00\x00\x00\x00\x02\x02g\x01\x00\x10\x00\x00");
    try std.testing.expectEqual(ErrorCode.not_coordinator, (try offsetFetchResponse(&no_offsets, a)).code);
    var commit = Decoder.init("\x00\x00\x00\x00\x02\x02t\x02\x00\x00\x00\x01\x00\x1e\x00\x00\x00");
    try std.testing.expectEqual(ErrorCode.group_authorization_failed, (try offsetCommitResponse(&commit, a))[0].code);
    var no_commits = Decoder.init("\x00\x00\x00\x00\x01\x00");
    try std.testing.expectEqual(@as(usize, 0), (try offsetCommitResponse(&no_commits, a)).len);
    var hb = Decoder.init("\x00\x00\x00\x00\x00\x00\x00\x02m\x00\x00\x00\x02\x00\x00\x13\x88\x01\x01\x00\x00");
    const h = try heartbeatResponse(&hb, a);
    try std.testing.expectEqual(@as(i32, 5000), h.heartbeat_interval_ms);
    try std.testing.expectEqual(@as(usize, 0), h.assignment.?.len);
    var fenced = Decoder.init("\x00\x00\x00\x00\x00\x6e\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xff\x00");
    const f = try heartbeatResponse(&fenced, a);
    try std.testing.expectEqual(ErrorCode.fenced_member_epoch, f.code);
    try std.testing.expect(f.assignment == null);
    var describe = Decoder.init("\x00\x00\x00\x00\x02\x00\x45\x00\x02g\x01\x00\x00\x00\x00\x00\x00\x00\x00\x01\x01\x80\x00\x00\x00\x00\x00");
    const desc = try describeGroupResponse(&describe, a);
    try std.testing.expectEqual(ErrorCode.group_id_not_found, desc.code);
    try std.testing.expectEqual(@as(usize, 0), desc.partitions.len);
    var truncated = Decoder.init("");
    try std.testing.expectError(error.Truncated, coordinatorResponse(&truncated));
    try std.testing.expectError(error.Truncated, listGroupsResponse(&truncated, a));
    try std.testing.expectError(error.Truncated, offsetFetchResponse(&truncated, a));
    try std.testing.expectError(error.Truncated, offsetCommitResponse(&truncated, a));
    try std.testing.expectError(error.Truncated, heartbeatResponse(&truncated, a));
    try std.testing.expectError(error.Truncated, describeGroupResponse(&truncated, a));
}

test "describe group member assignment" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    try e.raw("\x00\x00\x00\x00\x02\x00\x00\x00\x02g\x07Stable\x00\x00\x00\x01\x00\x00\x00\x01\x06range\x02\x02m\x00\x00\x00\x00\x00\x01\x02c\x02h\x02\x02t\x00\x02");
    try e.raw(&@as([16]u8, @splat(0)));
    try e.raw("\x02t\x02\x00\x00\x00\x00\x00\x00\x01\x00\x00\x80\x00\x00\x00\x00\x00");
    var d = Decoder.init(e.written());
    const result = try describeGroupResponse(&d, arena.allocator());
    try std.testing.expectEqual(ErrorCode.none, result.code);
    try std.testing.expectEqualStrings("Stable", result.state);
    try std.testing.expectEqual(@as(usize, 1), result.partitions.len);
    try std.testing.expectEqualStrings("m", result.partitions[0].member_id);
    try std.testing.expectEqualStrings("c", result.partitions[0].client_id);
    try std.testing.expectEqualStrings("t", result.partitions[0].topic);
    try std.testing.expectEqual(d.data.len, d.pos);
}

test "describe classic group decodes legacy consumer assignments" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const response = "\x00\x00\x00\x00\x02\x00\x00\x00\x02g\x07Stable\x09consumer\x06range\x03" ++
        "\x02m\x02i\x02c\x02h\x02x\x22" ++
        "\x00\x03\x00\x00\x00\x02\x00\x01t\x00\x00\x00\x01\x00\x00\x00\x03" ++
        "\x00\x01u\x00\x00\x00\x01\x00\x00\x00\x04\x00\x00\x00\x01x" ++
        "\x00\x02n\x00\x02d\x02h\x01\x01\x00\x80\x00\x00\x00\x00\x00";
    var d = Decoder.init(response);
    const result = try describeClassicGroupResponse(&d, arena.allocator());
    try std.testing.expectEqual(ErrorCode.none, result.code);
    try std.testing.expectEqualStrings("Stable", result.state);
    const expected: []const AssignedPartition = &.{
        .{ .topic = "t", .partition = 3, .member_id = "m", .client_id = "c" },
        .{ .topic = "u", .partition = 4, .member_id = "m", .client_id = "c" },
    };
    try std.testing.expectEqualDeep(expected, result.partitions);
    try std.testing.expectEqual(d.data.len, d.pos);
}

test "heartbeat owned assignment golden bytes and decode" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    const id: [16]u8 = @splat(0);
    try heartbeatRequest(&e, .{ .group = "g", .member_id = "m", .member_epoch = 2, .assignment = &.{.{ .topic_id = id, .partitions = &.{3} }} });
    const assignment = "\x02" ++ id ++ "\x02\x00\x00\x00\x03\x00";
    try std.testing.expectEqualStrings("\x02g\x02m\x00\x00\x00\x02\x00\x00\xff\xff\xff\xff\x00\x00\x00" ++ assignment ++ "\x00", e.written());
    var d = Decoder.init("\x00\x00\x00\x00\x00\x00\x00\x02m\x00\x00\x00\x02\x00\x00\x13\x88\x01" ++ assignment ++ "\x00\x00");
    const result = try heartbeatResponse(&d, arena.allocator());
    try std.testing.expectEqual(@as(i32, 3), result.assignment.?[0].partitions[0]);
    try std.testing.expectEqualSlices(u8, &id, &result.assignment.?[0].topic_id);
    try std.testing.expectEqual(d.data.len, d.pos);
}

pub fn findCoordinatorRequest(e: *Encoder, group: []const u8) ProtoError!void {
    try e.i8v(0);
    try e.compactArrayLen(1);
    try e.compactString(group);
    try e.tagBuffer();
}

pub fn findTxnCoordinatorRequest(e: *Encoder, txn_id: []const u8) ProtoError!void {
    try e.i8v(1);
    try e.compactArrayLen(1);
    try e.compactString(txn_id);
    try e.tagBuffer();
}

pub const AddPartitionsToTxn = struct {
    txn_id: []const u8,
    producer_id: i64,
    producer_epoch: i16,
    topic: []const u8,
    partitions: []const i32,
};

pub const TxnPartitionResult = struct {
    partition: i32,
    code: ErrorCode,
};

/// AddPartitionsToTxn v3 (flexible client-facing version; v4+ are inter-broker).
pub fn addPartitionsToTxnRequest(e: *Encoder, req: AddPartitionsToTxn) ProtoError!void {
    try e.compactString(req.txn_id);
    try e.i64v(req.producer_id);
    try e.i16v(req.producer_epoch);
    try e.compactArrayLen(1);
    try e.compactString(req.topic);
    try e.compactArrayLen(req.partitions.len);
    for (req.partitions) |p| try e.i32v(p);
    try e.tagBuffer(); // topic tags
    try e.tagBuffer(); // request tags
}

pub fn addPartitionsToTxnResponse(d: *Decoder, alloc: std.mem.Allocator) ProtoError![]TxnPartitionResult {
    _ = try d.i32v(); // throttle_time_ms
    const ntopics = try d.compactArrayLen();
    if (ntopics < 0) return error.NegativeLength;
    var results: std.ArrayListUnmanaged(TxnPartitionResult) = .empty;
    errdefer results.deinit(alloc);
    var t: i64 = 0;
    while (t < ntopics) : (t += 1) {
        _ = try d.compactString(); // topic name
        const nparts = try d.compactArrayLen();
        if (nparts < 0) return error.NegativeLength;
        var p: i64 = 0;
        while (p < nparts) : (p += 1) {
            const partition = try d.i32v();
            const code: ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
            try d.tagBuffer(); // partition tags
            try results.append(alloc, .{ .partition = partition, .code = code });
        }
        try d.tagBuffer(); // topic tags
    }
    try d.tagBuffer(); // response tags
    return results.toOwnedSlice(alloc);
}

pub const EndTxn = struct {
    txn_id: []const u8,
    producer_id: i64,
    producer_epoch: i16,
    committed: bool,
};

pub fn endTxnRequest(e: *Encoder, req: EndTxn) ProtoError!void {
    try e.compactString(req.txn_id);
    try e.i64v(req.producer_id);
    try e.i16v(req.producer_epoch);
    try e.boolean(req.committed);
    try e.tagBuffer();
}

pub const ProducerIdentity = struct {
    id: i64,
    epoch: i16,
};

pub fn endTxnResponse(d: *Decoder, ver: i16) ProtoError!struct { code: ErrorCode, producer: ?ProducerIdentity } {
    _ = try d.i32v(); // throttle_time_ms
    const code: ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
    const producer: ?ProducerIdentity = if (ver >= version.end_txn_tv2)
        .{ .id = try d.i64v(), .epoch = try d.i16v() }
    else
        null;
    try d.tagBuffer();
    return .{ .code = code, .producer = producer };
}

pub const Coordinator = struct {
    key: []const u8,
    node: i32,
    host: []const u8,
    port: i32,
    code: ErrorCode,
    message: ?[]const u8,
};

pub fn coordinatorResponse(d: *Decoder) ProtoError!Coordinator {
    _ = try d.i32v();
    if (try d.compactArrayLen() != 1) return error.NegativeLength;
    const result: Coordinator = .{
        .key = (try d.compactString()) orelse return error.NegativeLength,
        .node = try d.i32v(),
        .host = (try d.compactString()) orelse return error.NegativeLength,
        .port = try d.i32v(),
        .code = @fromBackingInt(@intCast(try d.i16v())),
        .message = try d.compactString(),
    };
    try d.tagBuffer();
    try d.tagBuffer();
    return result;
}

pub fn listGroupsRequest(e: *Encoder, all: bool) ProtoError!void {
    try e.compactArrayLen(0);
    try e.compactArrayLen(if (all) 0 else 1);
    if (!all) try e.compactString("consumer");
    try e.tagBuffer();
}

pub fn describeGroupRequest(e: *Encoder, group: []const u8) ProtoError!void {
    try e.compactArrayLen(1);
    try e.compactString(group);
    try e.boolean(false);
    try e.tagBuffer();
}

pub const ListedGroup = struct { group: []const u8, protocol_type: []const u8, state: []const u8, group_type: []const u8 };
pub const ListedGroups = struct { code: ErrorCode, groups: []ListedGroup };

pub fn listGroupsResponse(d: *Decoder, alloc: std.mem.Allocator) ProtoError!ListedGroups {
    _ = try d.i32v();
    const code: ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
    const n = try groupArrayLen(d);
    const groups = try alloc.alloc(ListedGroup, n);
    for (groups) |*g| {
        g.* = .{ .group = try groupString(d), .protocol_type = try groupString(d), .state = try groupString(d), .group_type = try groupString(d) };
        try d.tagBuffer();
    }
    try d.tagBuffer();
    return .{ .code = code, .groups = groups };
}

fn groupString(d: *Decoder) ProtoError![]const u8 {
    return (try d.compactString()) orelse error.NegativeLength;
}

fn groupArrayLen(d: *Decoder) ProtoError!usize {
    const n = try d.compactArrayLen();
    if (n < 0 or n > d.data.len - d.pos) return error.NegativeLength;
    return @intCast(n);
}

pub const GroupOffset = struct { topic: []const u8, partition: i32, offset: i64, leader_epoch: i32 = -1, code: ErrorCode };
pub const FetchedOffsets = struct { group: []const u8, code: ErrorCode, offsets: []GroupOffset };

pub fn offsetFetchResponse(d: *Decoder, alloc: std.mem.Allocator) ProtoError!FetchedOffsets {
    _ = try d.i32v();
    if (try d.compactArrayLen() != 1) return error.NegativeLength;
    const group = try groupString(d);
    var offsets: std.ArrayList(GroupOffset) = .empty;
    const nt = try groupArrayLen(d);
    for (0..nt) |_| {
        const topic = try groupString(d);
        const np = try groupArrayLen(d);
        for (0..np) |_| {
            const p = try d.i32v();
            const offset = try d.i64v();
            const leader_epoch = try d.i32v();
            _ = try d.compactString();
            const code: ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
            try d.tagBuffer();
            try offsets.append(alloc, .{ .topic = topic, .partition = p, .offset = offset, .leader_epoch = leader_epoch, .code = code });
        }
        try d.tagBuffer();
    }
    const code: ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
    try d.tagBuffer();
    try d.tagBuffer();
    return .{ .group = group, .code = code, .offsets = try offsets.toOwnedSlice(alloc) };
}

pub fn offsetCommitResponse(d: *Decoder, alloc: std.mem.Allocator) ProtoError![]GroupOffset {
    _ = try d.i32v();
    var offsets: std.ArrayList(GroupOffset) = .empty;
    const nt = try groupArrayLen(d);
    for (0..nt) |_| {
        const topic = try groupString(d);
        const np = try groupArrayLen(d);
        for (0..np) |_| {
            const p = try d.i32v();
            const code: ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
            try d.tagBuffer();
            try offsets.append(alloc, .{ .topic = topic, .partition = p, .offset = -1, .code = code });
        }
        try d.tagBuffer();
    }
    try d.tagBuffer();
    return offsets.toOwnedSlice(alloc);
}

pub const AssignedPartition = struct { topic: []const u8, partition: i32, member_id: []const u8, client_id: []const u8 };
pub const DescribedGroup = struct { code: ErrorCode, message: ?[]const u8, group: []const u8, state: []const u8, partitions: []AssignedPartition };

fn describeAssignment(d: *Decoder, alloc: std.mem.Allocator, rows: ?*std.ArrayList(AssignedPartition), member: []const u8, client_id: []const u8) ProtoError!void {
    const nt = try groupArrayLen(d);
    for (0..nt) |_| {
        try d.skip(16);
        const topic = try groupString(d);
        const np = try groupArrayLen(d);
        for (0..np) |_| {
            const p = try d.i32v();
            if (rows) |r| try r.append(alloc, .{ .topic = topic, .partition = p, .member_id = member, .client_id = client_id });
        }
        try d.tagBuffer();
    }
    try d.tagBuffer();
}

pub fn describeGroupResponse(d: *Decoder, alloc: std.mem.Allocator) ProtoError!DescribedGroup {
    _ = try d.i32v();
    if (try d.compactArrayLen() != 1) return error.NegativeLength;
    const code: ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
    const message = try d.compactString();
    const group = try groupString(d);
    const state = try groupString(d);
    _ = try d.i32v();
    _ = try d.i32v();
    _ = try groupString(d);
    var rows: std.ArrayList(AssignedPartition) = .empty;
    const nm = try groupArrayLen(d);
    for (0..nm) |_| {
        const member = try groupString(d);
        _ = try d.compactString();
        _ = try d.compactString();
        _ = try d.i32v();
        const client_id = try groupString(d);
        _ = try groupString(d);
        const ns = try groupArrayLen(d);
        for (0..ns) |_| _ = try groupString(d);
        _ = try d.compactString();
        try describeAssignment(d, alloc, &rows, member, client_id);
        try describeAssignment(d, alloc, null, member, client_id);
        try d.tagBuffer();
    }
    _ = try d.i32v();
    try d.tagBuffer();
    try d.tagBuffer();
    return .{ .code = code, .message = message, .group = group, .state = state, .partitions = try rows.toOwnedSlice(alloc) };
}

fn classicAssignment(bytes: []const u8, alloc: std.mem.Allocator, rows: *std.ArrayList(AssignedPartition), member: []const u8, client_id: []const u8) ProtoError!void {
    var d = Decoder.init(bytes);
    _ = try d.i16v(); // ConsumerProtocolAssignment version; v0-v3 share the same layout.
    const nt = try d.i32v();
    if (nt < 0 or nt > (d.data.len - d.pos) / 6) return error.NegativeLength;
    for (0..@as(usize, @intCast(nt))) |_| {
        const len = try d.i16v();
        if (len < 0) return error.NegativeLength;
        const start = d.pos;
        try d.skip(@intCast(len));
        const topic = d.data[start..d.pos];
        const np = try d.i32v();
        if (np < 0 or np > (d.data.len - d.pos) / 4) return error.NegativeLength;
        for (0..@as(usize, @intCast(np))) |_| {
            const partition = try d.i32v();
            try rows.append(alloc, .{ .topic = topic, .partition = partition, .member_id = member, .client_id = client_id });
        }
    }
    const user_data_len = try d.i32v();
    if (user_data_len < -1) return error.NegativeLength;
    if (user_data_len >= 0) try d.skip(@intCast(user_data_len));
}

pub fn describeClassicGroupResponse(d: *Decoder, alloc: std.mem.Allocator) ProtoError!DescribedGroup {
    _ = try d.i32v();
    if (try d.compactArrayLen() != 1) return error.NegativeLength;
    const code: ErrorCode = @fromBackingInt(@intCast(try d.i16v()));
    const message = try d.compactString();
    const group = try groupString(d);
    const state = try groupString(d);
    const protocol_type = try groupString(d);
    _ = try groupString(d);
    var rows: std.ArrayList(AssignedPartition) = .empty;
    errdefer rows.deinit(alloc);
    const nm = try groupArrayLen(d);
    for (0..nm) |_| {
        const member = try groupString(d);
        _ = try d.compactString();
        const client_id = try groupString(d);
        _ = try groupString(d);
        _ = (try d.compactBytes()) orelse return error.NegativeLength;
        const assignment = (try d.compactBytes()) orelse return error.NegativeLength;
        if (code == .none and assignment.len != 0 and std.mem.eql(u8, protocol_type, "consumer"))
            try classicAssignment(assignment, alloc, &rows, member, client_id);
        try d.tagBuffer();
    }
    _ = try d.i32v();
    try d.tagBuffer();
    try d.tagBuffer();
    return .{ .code = code, .message = message, .group = group, .state = state, .partitions = try rows.toOwnedSlice(alloc) };
}

pub const HeartbeatResult = struct {
    code: ErrorCode,
    message: ?[]const u8,
    member_id: ?[]const u8,
    member_epoch: i32,
    heartbeat_interval_ms: i32,
    assignment: ?[]TopicAssignment,
};

pub fn heartbeatResponse(d: *Decoder, alloc: std.mem.Allocator) ProtoError!HeartbeatResult {
    _ = try d.i32v();
    var result: HeartbeatResult = .{
        .code = @fromBackingInt(@intCast(try d.i16v())),
        .message = try d.compactString(),
        .member_id = try d.compactString(),
        .member_epoch = try d.i32v(),
        .heartbeat_interval_ms = try d.i32v(),
        .assignment = null,
    };
    if (try d.i8v() != -1) {
        const nt = try groupArrayLen(d);
        const assignment = try alloc.alloc(TopicAssignment, nt);
        for (assignment) |*t| {
            if (d.data.len - d.pos < 16) return error.Truncated;
            const id = d.data[d.pos..][0..16].*;
            try d.skip(16);
            const np = try groupArrayLen(d);
            const parts = try alloc.alloc(i32, np);
            for (parts) |*p| p.* = try d.i32v();
            t.* = .{ .topic_id = id, .partitions = parts };
            try d.tagBuffer();
        }
        try d.tagBuffer();
        result.assignment = assignment;
    }
    try d.tagBuffer();
    return result;
}

pub const GroupTopic = struct { name: []const u8, partitions: []const i32 };
pub const OffsetFetch = struct {
    group: []const u8,
    member_id: ?[]const u8 = null,
    member_epoch: i32 = -1,
    topics: ?[]const GroupTopic = null,
    require_stable: bool = false,
};

pub fn offsetFetchRequest(e: *Encoder, req: OffsetFetch) ProtoError!void {
    try e.compactArrayLen(1);
    try e.compactString(req.group);
    try e.compactString(req.member_id);
    try e.i32v(req.member_epoch);
    if (req.topics) |topics| {
        try e.compactArrayLen(topics.len);
        for (topics) |t| {
            try e.compactString(t.name);
            try e.compactArrayLen(t.partitions.len);
            for (t.partitions) |p| try e.i32v(p);
            try e.tagBuffer();
        }
    } else try e.uvarint(0);
    try e.tagBuffer();
    try e.boolean(req.require_stable);
    try e.tagBuffer();
}

pub const CommitPartition = struct { partition: i32, offset: i64, leader_epoch: i32 = -1 };
pub const CommitTopic = struct { name: []const u8, partitions: []const CommitPartition };
pub const OffsetCommit = struct {
    group: []const u8,
    member_id: []const u8 = "",
    member_epoch: i32 = -1,
    group_instance_id: ?[]const u8 = null,
    topics: []const CommitTopic,
};

pub fn offsetCommitRequest(e: *Encoder, req: OffsetCommit) ProtoError!void {
    try e.compactString(req.group);
    try e.i32v(req.member_epoch);
    try e.compactString(req.member_id);
    try e.compactString(req.group_instance_id);
    try e.compactArrayLen(req.topics.len);
    for (req.topics) |t| {
        try e.compactString(t.name);
        try e.compactArrayLen(t.partitions.len);
        for (t.partitions) |p| {
            try e.i32v(p.partition);
            try e.i64v(p.offset);
            try e.i32v(p.leader_epoch);
            try e.compactString(null);
            try e.tagBuffer();
        }
        try e.tagBuffer();
    }
    try e.tagBuffer();
}

pub const TopicAssignment = struct { topic_id: [16]u8, partitions: []const i32 };
pub const Heartbeat = struct {
    group: []const u8,
    member_id: []const u8,
    member_epoch: i32,
    instance_id: ?[]const u8 = null,
    subscribed_topic_regex: ?[]const u8 = null,
    rebalance_timeout_ms: i32 = -1,
    topics: ?[]const []const u8 = null,
    assignment: ?[]const TopicAssignment = null,
    retry_fields: ?struct {
        rebalance_timeout_ms: i32,
        topics: ?[]const []const u8,
        subscribed_topic_regex: ?[]const u8 = null,
        assignment: []const TopicAssignment,
    } = null,

    pub fn forRetry(req: Heartbeat) Heartbeat {
        var full = req;
        if (req.retry_fields) |fields| {
            full.rebalance_timeout_ms = fields.rebalance_timeout_ms;
            full.topics = fields.topics;
            full.subscribed_topic_regex = fields.subscribed_topic_regex;
            full.assignment = fields.assignment;
        }
        return full;
    }
};

pub fn heartbeatRequest(e: *Encoder, req: Heartbeat) ProtoError!void {
    try e.compactString(req.group);
    try e.compactString(req.member_id);
    try e.i32v(req.member_epoch);
    try e.compactString(req.instance_id);
    try e.compactString(null);
    try e.i32v(req.rebalance_timeout_ms);
    if (req.topics) |topics| {
        try e.compactArrayLen(topics.len);
        for (topics) |t| try e.compactString(t);
    } else try e.uvarint(0);
    try e.compactString(req.subscribed_topic_regex);
    try e.compactString(null);
    if (req.assignment) |assignment| {
        try e.compactArrayLen(assignment.len);
        for (assignment) |t| {
            try e.raw(&t.topic_id);
            try e.compactArrayLen(t.partitions.len);
            for (t.partitions) |p| try e.i32v(p);
            try e.tagBuffer();
        }
    } else try e.uvarint(0);
    try e.tagBuffer();
}

// ---------------------------------------------------------------------------
// Classic consumer groups
// ---------------------------------------------------------------------------

pub const JoinGroup = struct {
    group: []const u8,
    member_id: []const u8,
    group_instance_id: ?[]const u8,
    session_timeout_ms: i32,
    rebalance_timeout_ms: i32,
    subscription: []const u8,
};

pub fn joinGroupRequest(e: *Encoder, req: JoinGroup) ProtoError!void {
    try e.compactString(req.group);
    try e.i32v(req.session_timeout_ms);
    try e.i32v(req.rebalance_timeout_ms);
    try e.compactString(req.member_id);
    try e.compactString(req.group_instance_id);
    try e.compactString("consumer");
    try e.compactArrayLen(1);
    try e.compactString("range");
    try e.compactBytes(req.subscription);
    try e.tagBuffer();
    try e.compactString(null);
    try e.tagBuffer();
}

pub const JoinMember = struct { member_id: []const u8, instance_id: ?[]const u8, subscription: []const u8 };
pub const JoinResult = struct {
    code: ErrorCode,
    generation: i32,
    leader: []const u8,
    skip_assignment: bool,
    member_id: []const u8,
    members: []JoinMember,
};

pub fn joinGroupResponse(d: *Decoder, alloc: std.mem.Allocator) ProtoError!JoinResult {
    _ = try d.i32v();
    const code: ErrorCode = @fromBackingInt(try d.i16v());
    const generation = try d.i32v();
    _ = try d.compactString();
    _ = try d.compactString();
    const leader = (try d.compactString()) orelse return error.NegativeLength;
    const skip_assignment = try d.boolean();
    const member_id = (try d.compactString()) orelse return error.NegativeLength;
    const members = try alloc.alloc(JoinMember, try groupArrayLen(d));
    errdefer alloc.free(members);
    for (members) |*m| {
        m.* = .{
            .member_id = (try d.compactString()) orelse return error.NegativeLength,
            .instance_id = try d.compactString(),
            .subscription = (try d.compactBytes()) orelse return error.NegativeLength,
        };
        try d.tagBuffer();
    }
    try d.tagBuffer();
    return .{ .code = code, .generation = generation, .leader = leader, .skip_assignment = skip_assignment, .member_id = member_id, .members = members };
}

pub const ClassicHeartbeat = struct {
    group: []const u8,
    generation: i32,
    member_id: []const u8,
    group_instance_id: ?[]const u8,
};

fn classicMember(e: *Encoder, req: ClassicHeartbeat) ProtoError!void {
    try e.compactString(req.group);
    try e.i32v(req.generation);
    try e.compactString(req.member_id);
    try e.compactString(req.group_instance_id);
}

pub fn classicHeartbeatRequest(e: *Encoder, req: ClassicHeartbeat) ProtoError!void {
    try classicMember(e, req);
    try e.tagBuffer();
}

pub fn classicHeartbeatResponse(d: *Decoder) ProtoError!ErrorCode {
    _ = try d.i32v();
    const code: ErrorCode = @fromBackingInt(try d.i16v());
    try d.tagBuffer();
    return code;
}

pub const SyncAssignment = struct { member_id: []const u8, assignment: []const u8 };
pub const SyncGroup = struct { member: ClassicHeartbeat, assignments: []const SyncAssignment };
pub fn syncGroupRequest(e: *Encoder, req: SyncGroup) ProtoError!void {
    try classicMember(e, req.member);
    try e.compactString("consumer");
    try e.compactString("range");
    try e.compactArrayLen(req.assignments.len);
    for (req.assignments) |m| {
        try e.compactString(m.member_id);
        try e.compactBytes(m.assignment);
        try e.tagBuffer();
    }
    try e.tagBuffer();
}

pub const SyncResult = struct { code: ErrorCode, assignment: []const u8 };
pub fn syncGroupResponse(d: *Decoder) ProtoError!SyncResult {
    _ = try d.i32v();
    const code: ErrorCode = @fromBackingInt(try d.i16v());
    _ = try d.compactString();
    _ = try d.compactString();
    const assignment = (try d.compactBytes()) orelse return error.NegativeLength;
    try d.tagBuffer();
    return .{ .code = code, .assignment = assignment };
}

pub const LeaveGroup = struct { group: []const u8, member_id: []const u8 };
pub fn leaveGroupRequest(e: *Encoder, req: LeaveGroup) ProtoError!void {
    try e.compactString(req.group);
    try e.compactArrayLen(1);
    try e.compactString(req.member_id);
    try e.compactString(null);
    try e.compactString(null);
    try e.tagBuffer();
    try e.tagBuffer();
}

pub fn leaveGroupResponse(d: *Decoder) ProtoError!ErrorCode {
    _ = try d.i32v();
    var code: ErrorCode = @fromBackingInt(try d.i16v());
    const count = try groupArrayLen(d);
    for (0..count) |_| {
        _ = try d.compactString();
        _ = try d.compactString();
        const member_code: ErrorCode = @fromBackingInt(try d.i16v());
        if (code == .none) code = member_code;
        try d.tagBuffer();
    }
    try d.tagBuffer();
    return code;
}

pub fn consumerSubscription(e: *Encoder, topics: []const []const u8, marker: bool) ProtoError!void {
    try e.i16v(0);
    try e.i32v(std.math.cast(i32, topics.len) orelse return error.Overflow);
    for (topics) |topic| {
        if (topic.len > std.math.maxInt(i16)) return error.Overflow;
        try e.string(topic);
    }
    try e.i32v(if (marker) 1 else -1);
    if (marker) try e.u8v(1);
}

fn legacyCount(d: *Decoder, min_item_size: usize) ProtoError!usize {
    const n = try d.i32v();
    if (n < 0) return error.NegativeLength;
    if (n > (d.data.len - d.pos) / min_item_size) return error.Truncated;
    return @intCast(n);
}

fn legacyString(d: *Decoder) ProtoError![]const u8 {
    const n = try d.i16v();
    if (n < 0) return error.NegativeLength;
    const start = d.pos;
    try d.skip(@intCast(n));
    return d.data[start..d.pos];
}

fn skipConsumerUserData(d: *Decoder) ProtoError!void {
    const n = try d.i32v();
    if (n < -1) return error.NegativeLength;
    if (n >= 0) try d.skip(@intCast(n));
}

pub fn readConsumerSubscription(d: *Decoder, alloc: std.mem.Allocator) ProtoError![][]const u8 {
    // Newer subscription versions append fields after the v0 prefix.
    if (try d.i16v() < 0) return error.NegativeLength;
    const topics = try alloc.alloc([]const u8, try legacyCount(d, 2));
    errdefer alloc.free(topics);
    for (topics) |*topic| topic.* = try legacyString(d);
    try skipConsumerUserData(d);
    return topics;
}

pub fn consumerAssignment(e: *Encoder, topics: []const GroupTopic) ProtoError!void {
    try e.i16v(0);
    try e.i32v(std.math.cast(i32, topics.len) orelse return error.Overflow);
    for (topics) |topic| {
        if (topic.name.len > std.math.maxInt(i16)) return error.Overflow;
        try e.string(topic.name);
        try e.i32v(std.math.cast(i32, topic.partitions.len) orelse return error.Overflow);
        for (topic.partitions) |part| try e.i32v(part);
    }
    try e.i32v(-1);
}

pub fn readConsumerAssignment(d: *Decoder, alloc: std.mem.Allocator) ProtoError![]GroupTopic {
    if (try d.i16v() < 0) return error.NegativeLength;
    var used: usize = 0;
    const topics = try alloc.alloc(GroupTopic, try legacyCount(d, 6));
    errdefer alloc.free(topics);
    errdefer for (topics[0..used]) |topic| alloc.free(topic.partitions);
    for (topics) |*topic| {
        const name = try legacyString(d);
        const partitions = try alloc.alloc(i32, try legacyCount(d, 4));
        topic.* = .{ .name = name, .partitions = partitions };
        used += 1;
        for (partitions) |*part| part.* = try d.i32v();
    }
    try skipConsumerUserData(d);
    return topics;
}

pub const RangeMember = struct {
    member_id: []const u8,
    instance_id: ?[]const u8,
    topics: []const []const u8,
};

pub fn rangeAssignment(alloc: std.mem.Allocator, members: []const RangeMember, topics: []const GroupTopic) ProtoError![]SyncAssignment {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const tmp = arena.allocator();
    const ordered = try tmp.dupe(RangeMember, members);
    std.sort.heap(RangeMember, ordered, {}, struct {
        fn less(_: void, a: RangeMember, b: RangeMember) bool {
            if (a.instance_id) |id| {
                if (b.instance_id) |other| return std.mem.lessThan(u8, id, other);
                return true;
            }
            if (b.instance_id != null) return false;
            return std.mem.lessThan(u8, a.member_id, b.member_id);
        }
    }.less);
    const ordered_topics = try tmp.dupe(GroupTopic, topics);
    std.sort.heap(GroupTopic, ordered_topics, {}, struct {
        fn less(_: void, a: GroupTopic, b: GroupTopic) bool {
            return std.mem.lessThan(u8, a.name, b.name);
        }
    }.less);
    const assignments = try tmp.alloc(std.ArrayList(GroupTopic), ordered.len);
    @memset(assignments, .empty);
    const subscribed = try tmp.alloc(usize, ordered.len);
    for (ordered_topics) |topic| {
        var len: usize = 0;
        for (ordered, 0..) |member, i| {
            for (member.topics) |name| if (std.mem.eql(u8, name, topic.name)) {
                subscribed[len] = i;
                len += 1;
                break;
            };
        }
        if (len == 0) continue;
        const parts = try tmp.dupe(i32, topic.partitions);
        std.sort.heap(i32, parts, {}, std.sort.asc(i32));
        const base = parts.len / len;
        const extra = parts.len % len;
        var start: usize = 0;
        for (subscribed[0..len], 0..) |index, rank| {
            const count = base + @intFromBool(rank < extra);
            if (count != 0) try assignments[index].append(tmp, .{ .name = topic.name, .partitions = parts[start..][0..count] });
            start += count;
        }
    }
    var used: usize = 0;
    const result = try alloc.alloc(SyncAssignment, ordered.len);
    errdefer alloc.free(result);
    errdefer for (result[0..used]) |member| alloc.free(member.assignment);
    var e = Encoder.init(tmp);
    defer e.deinit();
    for (ordered, assignments, result) |member, assignment, *out| {
        e.reset();
        try consumerAssignment(&e, assignment.items);
        out.* = .{ .member_id = member.member_id, .assignment = try alloc.dupe(u8, e.written()) };
        used += 1;
    }
    return result;
}

// ---------------------------------------------------------------------------
// Request framing
// ---------------------------------------------------------------------------

var correlation_id: i32 = 0;

/// Request header v2: api key/version, correlation id, client id, tags.
/// The tag buffer is written only when the request version is flexible.
pub fn encodeRequestHeader(
    e: *Encoder,
    key: i16,
    ver: i16,
    flexible: bool,
    client_id: ?[]const u8,
) ProtoError!void {
    correlation_id +%= 1;
    try e.i16v(key);
    try e.i16v(ver);
    try e.i32v(correlation_id);
    try e.nullableString(client_id);
    if (flexible) try e.tagBuffer();
}

/// Writes the request header + body into `e` via `body_fn`.
pub fn encodeRequest(
    e: *Encoder,
    key: i16,
    ver: i16,
    flexible: bool,
    client_id: ?[]const u8,
    ctx: anytype,
    comptime body_fn: fn (*Encoder, @TypeOf(ctx)) ProtoError!void,
) ProtoError!void {
    try encodeRequestHeader(e, key, ver, flexible, client_id);
    try body_fn(e, ctx);
}

pub fn lastCorrelationId() i32 {
    return correlation_id;
}

inline fn crc32cBit(crc: u32) u32 {
    return (crc >> 1) ^ ((crc & 1) * 0x82f63b78);
}

fn crc32cTableEntry(index: u8) u32 {
    const half = crc32cBit(crc32cBit(crc32cBit(crc32cBit(index))));
    return crc32cBit(crc32cBit(crc32cBit(crc32cBit(half))));
}

fn crc32cSoftware(data: []const u8) u32 {
    const table = comptime blk: {
        @setEvalBranchQuota(4096);
        var entries: [256]u32 = undefined;
        for (&entries, 0..) |*entry, index| entry.* = crc32cTableEntry(@intCast(index));
        break :blk entries;
    };
    var crc: u32 = 0xffffffff;
    for (data) |byte| {
        crc = table[@as(u8, @truncate(crc)) ^ byte] ^ (crc >> 8);
    }
    return ~crc;
}

/// CRC-32C (Castagnoli) over `data`: hardware instructions when the target
/// CPU has them (x86 SSE4.2 crc32, Armv8 crc32c*), else a software table.
pub fn crc32c(data: []const u8) u32 {
    if (comptime builtin.cpu.arch == .x86_64 and
        std.Target.x86.featureSetHas(builtin.cpu.features, .sse4_2))
    {
        return crc32cX86(data);
    }
    if (comptime builtin.cpu.arch == .aarch64 and
        std.Target.aarch64.featureSetHas(builtin.cpu.features, .crc))
    {
        return crc32cArm(data);
    }
    return crc32cSoftware(data);
}

fn crc32cX86(data: []const u8) u32 {
    var crc: u64 = 0xffffffff;
    var i: usize = 0;
    while (i + 8 <= data.len) : (i += 8) {
        const v = std.mem.readInt(u64, data[i..][0..8], .little);
        asm ("crc32q %[v], %[c]"
            : [c] "+r" (crc),
            : [v] "r" (v),
        );
    }
    var crc32: u32 = @truncate(crc);
    if (i + 4 <= data.len) {
        const v = std.mem.readInt(u32, data[i..][0..4], .little);
        asm ("crc32l %[v], %[c]"
            : [c] "+r" (crc32),
            : [v] "r" (v),
        );
        i += 4;
    }
    if (i + 2 <= data.len) {
        const v = std.mem.readInt(u16, data[i..][0..2], .little);
        asm ("crc32w %[v], %[c]"
            : [c] "+r" (crc32),
            : [v] "r" (v),
        );
        i += 2;
    }
    while (i < data.len) : (i += 1) {
        asm ("crc32b %[v], %[c]"
            : [c] "+r" (crc32),
            : [v] "r" (data[i]),
        );
    }
    return ~crc32;
}

fn crc32cArm(data: []const u8) u32 {
    var crc: u32 = 0xffffffff;
    var i: usize = 0;
    while (i + 8 <= data.len) : (i += 8) {
        const v = std.mem.readInt(u64, data[i..][0..8], .little);
        asm ("crc32cx %[c:w], %[c:w], %[v:x]"
            : [c] "+r" (crc),
            : [v] "r" (v),
        );
    }
    if (i + 4 <= data.len) {
        const v = std.mem.readInt(u32, data[i..][0..4], .little);
        asm ("crc32cw %[c:w], %[c:w], %[v:w]"
            : [c] "+r" (crc),
            : [v] "r" (v),
        );
        i += 4;
    }
    if (i + 2 <= data.len) {
        const v = std.mem.readInt(u16, data[i..][0..2], .little);
        asm ("crc32ch %[c:w], %[c:w], %[v:w]"
            : [c] "+r" (crc),
            : [v] "r" (v),
        );
        i += 2;
    }
    while (i < data.len) : (i += 1) {
        asm ("crc32cb %[c:w], %[c:w], %[v:w]"
            : [c] "+r" (crc),
            : [v] "r" (data[i]),
        );
    }
    return ~crc;
}

// ---------------------------------------------------------------------------
// Record batch v2 (magic 2)
// ---------------------------------------------------------------------------

pub const Header = struct {
    key: []const u8,
    value: ?[]const u8,
};

/// A topic config name/value pair (--set KEY=VALUE).
pub const ConfigEntry = struct { name: []const u8, value: []const u8 };

/// One record in a batch. Null `key` = unkeyed; null `value` = tombstone.
pub const Record = struct {
    key: ?[]const u8 = null,
    value: ?[]const u8,
    headers: []const Header = &.{},
};

pub const Isolation = enum(i8) { read_uncommitted = 0, read_committed = 1 };

pub const AbortedTransaction = struct {
    producer_id: i64,
    first_offset: i64,

    fn lessThan(_: void, a: AbortedTransaction, b: AbortedTransaction) bool {
        return a.first_offset < b.first_offset;
    }
};

/// Walk Kafka record batch v2 data from a Fetch partition response. The
/// callback is invoked as records are decoded, so its slices remain valid only
/// for the duration of the call.
pub fn decodeBatches(
    alloc: std.mem.Allocator,
    records: []const u8,
    visibility: struct {
        end_offset: ?i64 = null,
        aborted: []AbortedTransaction = &.{},
        batch_epoch: ?*i32 = null,
    },
    ctx: anytype,
    comptime on_record: fn (@TypeOf(ctx), offset: i64, timestamp_ms: i64, rec: Record) anyerror!void,
) !?i64 {
    var pos: usize = 0;
    var next_offset: ?i64 = null;
    std.mem.sort(AbortedTransaction, visibility.aborted, {}, AbortedTransaction.lessThan);
    var pending = visibility.aborted;
    var active: std.AutoHashMapUnmanaged(i64, void) = .empty;
    defer active.deinit(alloc);
    while (records.len -| pos >= 12) {
        const base_offset = std.mem.readInt(i64, records[pos..][0..8], .big);
        if (visibility.end_offset) |end| if (base_offset >= end) break;
        const batch_length = std.mem.readInt(i32, records[pos + 8 ..][0..4], .big);
        pos += 12;
        if (batch_length < 0 or @as(usize, @intCast(batch_length)) > records.len -| pos) break;
        const batch_end = pos + @as(usize, @intCast(batch_length));
        if (batch_length < 49) return error.Truncated;

        const magic = records[pos + 4];
        if (magic != 2) return error.UnsupportedMagic;
        const stored_crc = std.mem.readInt(u32, records[pos + 5 ..][0..4], .big);
        const crc_start = pos + 9;
        if (crc32c(records[crc_start..batch_end]) != stored_crc) return error.BadCrc;

        var d = Decoder.init(records[pos..batch_end]);
        const epoch = try d.i32v();
        // The callback can stop mid-batch at --max. Control and aborted
        // batches also advance a fully consumed partition's position.
        if (visibility.batch_epoch) |out| out.* = epoch;
        _ = try d.u8v(); // magic
        _ = try d.u32v();
        const attributes = try d.i16v();
        const last_offset_delta = try d.i32v();
        const base_timestamp = try d.i64v();
        const max_timestamp = try d.i64v();
        const producer_id = try d.i64v();
        _ = try d.i16v(); // producer epoch
        _ = try d.i32v(); // base sequence
        const records_count = try d.i32v();
        if (records_count < 0) return error.Truncated;
        const compressed_records = records[pos + d.pos .. batch_end];

        const last_offset = base_offset + @as(i64, last_offset_delta);
        while (pending.len > 0 and pending[0].first_offset <= last_offset) {
            try active.put(alloc, pending[0].producer_id, {});
            pending = pending[1..];
        }
        const log_append_time = attributes & (1 << 3) != 0;
        const transactional = attributes & (1 << 4) != 0;
        const control = attributes & (1 << 5) != 0;
        const aborted = active.contains(producer_id);
        if (if (control) aborted else !transactional or !aborted) {
            const codec: u3 = @intCast(@as(u16, @bitCast(attributes)) & 7);
            const decoded = try decompress.decompress(alloc, codec, compressed_records);
            defer alloc.free(decoded);
            var rpos: usize = 0;
            while (rpos < decoded.len) {
                var rd = Decoder.init(decoded[rpos..]);
                const record_len = try rd.varint();
                if (record_len < 0 or rd.pos > decoded.len -| rpos or
                    @as(usize, @intCast(record_len)) > decoded.len - rpos - rd.pos)
                    return error.Truncated;
                const record_end = rpos + rd.pos + @as(usize, @intCast(record_len));
                if (record_end > decoded.len) return error.Truncated;
                const body = decoded[rpos + rd.pos .. record_end];
                var b = Decoder.init(body);
                _ = try b.i8v();
                const timestamp_delta = try b.varlong();
                const offset_delta = try b.varint();
                const key_len = try b.varint();
                const key: ?[]const u8 = if (key_len < 0)
                    null
                else blk: {
                    const n: usize = @intCast(key_len);
                    try b.skip(n);
                    break :blk body[b.pos - n .. b.pos];
                };
                if (control) {
                    if (key) |marker| {
                        // Control key: version (int16), then type (0 = abort).
                        if (marker.len >= 4 and std.mem.readInt(i16, marker[2..4], .big) == 0)
                            _ = active.remove(producer_id);
                    }
                    break;
                }
                const value_len = try b.varint();
                const value: ?[]const u8 = if (value_len < 0)
                    null
                else blk: {
                    const n: usize = @intCast(value_len);
                    try b.skip(n);
                    break :blk body[b.pos - n .. b.pos];
                };
                const header_count = try b.varint();
                if (header_count < 0) return error.Truncated;
                var headers: std.ArrayListUnmanaged(Header) = .empty;
                defer headers.deinit(alloc);
                for (0..@as(usize, @intCast(header_count))) |_| {
                    const hk_len = try b.varint();
                    if (hk_len < 0) return error.Truncated;
                    const hk_n: usize = @intCast(hk_len);
                    const hk_start = b.pos;
                    try b.skip(hk_n);
                    const hk = body[hk_start..b.pos];
                    const hv_len = try b.varint();
                    const hv: ?[]const u8 = if (hv_len < 0)
                        null
                    else blk: {
                        const hv_n: usize = @intCast(hv_len);
                        try b.skip(hv_n);
                        break :blk body[b.pos - hv_n .. b.pos];
                    };
                    try headers.append(alloc, .{ .key = hk, .value = hv });
                }
                const offset = base_offset + offset_delta;
                if (visibility.end_offset) |end| if (offset >= end) break;
                const timestamp = if (log_append_time) max_timestamp else base_timestamp + timestamp_delta;
                try on_record(ctx, offset, timestamp, .{
                    .key = key,
                    .value = value,
                    .headers = headers.items,
                });
                rpos = record_end;
            }
        }
        const batch_next = @min(last_offset + 1, visibility.end_offset orelse std.math.maxInt(i64));
        if (next_offset == null or batch_next > next_offset.?) next_offset = batch_next;
        pos = batch_end;
    }
    return next_offset;
}

inline fn recordBatchPrefixByte(index: u8, batch_length: u32, crc: u32) u8 {
    return switch (index) {
        0...7 => 0, // base offset (broker assigns)
        8...11 => @truncate(batch_length >> @as(u5, @intCast((11 - index) * 8))),
        12...15 => 0xff, // partition leader epoch (-1)
        16 => 2, // magic
        17...20 => @truncate(crc >> @as(u5, @intCast((20 - index) * 8))),
        else => 0,
    };
}

/// Records share the batch base timestamp (delta 0 each). For idempotent
/// produce pass the InitProducerId-issued `producer_id`/`producer_epoch` and
/// the partition's next `base_sequence`; all -1 for a plain (non-idempotent)
/// batch.
pub fn encodeRecordBatch(
    e: *Encoder,
    records: []const Record,
    base_timestamp_ms: i64,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    transactional: bool,
    codec: compress.Codec,
) ProtoError!void {
    var body = Encoder.init(e.aw.allocator);
    defer body.deinit();
    var r = Encoder.init(e.aw.allocator);
    defer r.deinit();

    // attributes: bits 0-2 = codec, ts=CreateTime, bit 4 = transactional
    const transactional_bit: i16 = if (transactional) 0x10 else 0;
    try body.i16v(transactional_bit | @backingInt(codec));
    try body.i32v(@intCast(records.len - 1)); // last offset delta
    try body.i64v(base_timestamp_ms);
    try body.i64v(base_timestamp_ms); // max timestamp
    try body.i64v(producer_id);
    try body.i16v(producer_epoch);
    try body.i32v(base_sequence);
    try body.i32v(@intCast(records.len)); // record count
    var encoded = Encoder.init(e.aw.allocator);
    defer encoded.deinit();
    // Only the records are compressed; uncompressed ones go straight to `body`.
    const sink = if (codec == .none) &body else &encoded;
    for (records, 0..) |rec, idx| {
        r.reset();
        try r.u8v(0); // record attributes
        try r.varlong(0); // timestamp delta
        try r.varint(@intCast(idx)); // offset delta
        if (rec.key) |k| {
            try r.varint(@intCast(k.len));
            try r.raw(k);
        } else {
            try r.varint(-1); // key: null
        }
        if (rec.value) |v| {
            try r.varint(@intCast(v.len));
            try r.raw(v);
        } else {
            try r.varint(-1);
        }
        try r.varint(@intCast(rec.headers.len));
        for (rec.headers) |h| {
            try r.varint(@intCast(h.key.len));
            try r.raw(h.key);
            if (h.value) |v| {
                try r.varint(@intCast(v.len));
                try r.raw(v);
            } else {
                try r.varint(-1);
            }
        }
        try sink.varint(@intCast(r.written().len));
        try sink.raw(r.written());
    }
    if (codec != .none) {
        const compressed = try compress.compress(e.aw.allocator, codec, encoded.written());
        defer e.aw.allocator.free(compressed);
        try body.raw(compressed);
    }

    const body_bytes = body.written();
    const crc = crc32c(body_bytes);

    const batch_length: i32 = @intCast(4 + 1 + 4 + body_bytes.len);
    var prefix: [21]u8 = undefined;
    inline for (&prefix, 0..) |*byte, index| {
        byte.* = recordBatchPrefixByte(index, @bitCast(batch_length), crc);
    }
    try e.raw(&prefix);
    try e.raw(body_bytes);
}

pub fn resetRecordBatchProducer(batch: []u8, producer_id: i64, producer_epoch: i16, base_sequence: i32) void {
    std.mem.writeInt(i64, batch[43..51], producer_id, .big);
    std.mem.writeInt(i16, batch[51..53], producer_epoch, .big);
    std.mem.writeInt(i32, batch[53..57], base_sequence, .big);
    std.mem.writeInt(u32, batch[17..21], crc32c(batch[21..]), .big);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test "uvarint/varint round trip" {
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    try e.uvarint(0);
    try e.uvarint(1);
    try e.uvarint(300);
    try e.uvarint(16384);
    try e.uvarint(std.math.maxInt(u64));
    try e.varint(0);
    try e.varint(-1);
    try e.varint(63);
    try e.varint(-64);
    try e.varint(std.math.minInt(i32));

    var d = Decoder.init(e.written());
    try std.testing.expectEqual(@as(u64, 0), try d.uvarint());
    try std.testing.expectEqual(@as(u64, 1), try d.uvarint());
    try std.testing.expectEqual(@as(u64, 300), try d.uvarint());
    try std.testing.expectEqual(@as(u64, 16384), try d.uvarint());
    try std.testing.expectEqual(std.math.maxInt(u64), try d.uvarint());
    try std.testing.expectEqual(@as(i32, 0), try d.varint());
    try std.testing.expectEqual(@as(i32, -1), try d.varint());
    try std.testing.expectEqual(@as(i32, 63), try d.varint());
    try std.testing.expectEqual(@as(i32, -64), try d.varint());
    try std.testing.expectEqual(std.math.minInt(i32), try d.varint());
}

const DecodeTestSink = struct {
    count: usize = 0,
    offset: i64 = 0,
    timestamp: i64 = 0,
    record: ?Record = null,
};

fn decodeTestRecord(
    sink: *DecodeTestSink,
    offset: i64,
    timestamp_ms: i64,
    rec: Record,
) !void {
    sink.count += 1;
    sink.offset = offset;
    sink.timestamp = timestamp_ms;
    sink.record = rec;
}

test "decodes record batch v2" {
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    const headers = [_]Header{.{ .key = "source", .value = "test" }};
    const input = [_]Record{
        .{ .key = "key", .value = "value", .headers = &headers },
        .{ .value = "empty-key" },
    };
    try encodeRecordBatch(&e, &input, 1000, -1, -1, -1, false, .none);

    var sink = DecodeTestSink{};
    try std.testing.expectEqual(@as(?i64, 2), try decodeBatches(std.testing.allocator, e.written(), .{}, &sink, decodeTestRecord));
    try std.testing.expectEqual(@as(usize, 2), sink.count);
    try std.testing.expectEqual(@as(i64, 1), sink.offset);
    try std.testing.expectEqual(@as(i64, 1000), sink.timestamp);
}

test "record batch v2 uses max timestamp for LogAppendTime" {
    const alloc = std.testing.allocator;
    const input = [_]Record{ .{ .value = "first" }, .{ .value = "second" } };
    var e = Encoder.init(alloc);
    defer e.deinit();
    try encodeRecordBatch(&e, &input, 1000, -1, -1, -1, false, .none);
    const batch = e.written();
    std.mem.writeInt(i64, batch[35..43], 2000, .big);

    const encoded_records = batch[61..];
    var wire = Decoder.init(encoded_records);
    const first_len: usize = @intCast(try wire.varint());
    try wire.skip(first_len);
    _ = try wire.varint(); // second record length
    encoded_records[wire.pos + 1] = 20; // zigzag-encoded timestamp delta of 10

    const Check = struct {
        fn record(remaining: *[]const i64, _: i64, timestamp: i64, _: Record) !void {
            try std.testing.expect(remaining.len > 0);
            try std.testing.expectEqual(remaining.*[0], timestamp);
            remaining.* = remaining.*[1..];
        }
    };
    for ([_]i16{ 0, 1 << 3 }, [_][2]i64{ .{ 1000, 1010 }, .{ 2000, 2000 } }) |attributes, expected| {
        std.mem.writeInt(i16, batch[21..23], attributes, .big);
        std.mem.writeInt(u32, batch[17..21], crc32c(batch[21..]), .big);
        var remaining: []const i64 = &expected;
        try std.testing.expectEqual(@as(?i64, 2), try decodeBatches(alloc, batch, .{}, &remaining, Check.record));
        try std.testing.expectEqual(@as(usize, 0), remaining.len);
    }
}

test "record batch v2 distinguishes tombstone and empty values" {
    const input = [_]Record{ .{ .key = "k", .value = null }, .{ .key = "k", .value = "" } };
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    try encodeRecordBatch(&e, &input, 1000, -1, -1, -1, false, .none);

    const batch_header_len = 61;
    var wire = Decoder.init(e.written()[batch_header_len..]);
    for ([_]u8{ 0x01, 0x00 }) |value_length_byte| {
        const record_len: usize = @intCast(try wire.varint());
        const start = wire.pos;
        try wire.skip(record_len);
        var body = Decoder.init(wire.data[start..wire.pos]);
        _ = try body.i8v(); // attributes
        _ = try body.varlong(); // timestamp delta
        _ = try body.varint(); // offset delta
        const key_len: usize = @intCast(try body.varint());
        try body.skip(key_len);
        try std.testing.expectEqual(value_length_byte, try body.u8v());
    }

    const Check = struct {
        fn record(_: void, offset: i64, _: i64, rec: Record) !void {
            if (offset == 0) {
                try std.testing.expect(rec.value == null);
            } else {
                try std.testing.expectEqualStrings("", rec.value.?);
            }
        }
    };
    try std.testing.expectEqual(@as(?i64, 2), try decodeBatches(std.testing.allocator, e.written(), .{}, {}, Check.record));
}

test "skips control batches and returns next complete offset" {
    var control_encoder = Encoder.init(std.testing.allocator);
    defer control_encoder.deinit();
    const control_input = [_]Record{.{ .value = "control" }};
    try encodeRecordBatch(&control_encoder, &control_input, 1000, -1, -1, -1, false, .none);
    const control = try std.testing.allocator.dupe(u8, control_encoder.written());
    defer std.testing.allocator.free(control);
    std.mem.writeInt(i16, control[21..23], 1 << 5, .big);
    std.mem.writeInt(u32, control[17..21], crc32c(control[21..]), .big);

    var normal_encoder = Encoder.init(std.testing.allocator);
    defer normal_encoder.deinit();
    const normal_input = [_]Record{.{ .value = "normal" }};
    try encodeRecordBatch(&normal_encoder, &normal_input, 2000, -1, -1, -1, false, .none);
    const normal = try std.testing.allocator.dupe(u8, normal_encoder.written());
    defer std.testing.allocator.free(normal);
    std.mem.writeInt(i64, normal[0..8], 1, .big);

    var records: std.ArrayListUnmanaged(u8) = .empty;
    defer records.deinit(std.testing.allocator);
    try records.appendSlice(std.testing.allocator, control);
    try records.appendSlice(std.testing.allocator, normal);

    var sink = DecodeTestSink{};
    try std.testing.expectEqual(
        @as(?i64, 2),
        try decodeBatches(std.testing.allocator, records.items, .{}, &sink, decodeTestRecord),
    );
    try std.testing.expectEqual(@as(usize, 1), sink.count);
    try std.testing.expectEqual(@as(i64, 1), sink.offset);
}

test "filters aborted batches by producer and bounds progress by the last stable offset" {
    const alloc = std.testing.allocator;
    const Batch = struct { producer: i64, attributes: i16, key: ?[]const u8 = null };
    const abort = "\x00\x00\x00\x00";
    const commit = "\x00\x00\x00\x01";
    const batches = [_]Batch{
        .{ .producer = 17, .attributes = 0x10 },
        .{ .producer = 23, .attributes = 0x10 },
        .{ .producer = 17, .attributes = 0x30, .key = abort },
        .{ .producer = 17, .attributes = 0x10 },
        .{ .producer = 23, .attributes = 0x30, .key = abort },
        .{ .producer = 17, .attributes = 0x30, .key = commit },
        .{ .producer = 17, .attributes = 0x10 },
        .{ .producer = 17, .attributes = 0x30, .key = abort },
        .{ .producer = 23, .attributes = 0x10 },
        .{ .producer = 23, .attributes = 0x30, .key = commit },
        .{ .producer = -1, .attributes = 0 },
    };
    var e = Encoder.init(alloc);
    defer e.deinit();
    for (batches, 1..) |batch, offset| {
        const pos = e.written().len;
        try encodeRecordBatch(&e, &.{.{ .key = batch.key, .value = "" }}, 0, batch.producer, 0, 0, false, .none);
        const encoded = e.written()[pos..];
        std.mem.writeInt(i64, encoded[0..8], @intCast(offset), .big);
        std.mem.writeInt(i16, encoded[21..23], batch.attributes, .big);
        std.mem.writeInt(u32, encoded[17..21], crc32c(encoded[21..]), .big);
    }
    const Sink = struct {
        offsets: [batches.len]i64 = undefined,
        count: usize = 0,

        fn record(s: *@This(), offset: i64, _: i64, _: Record) !void {
            s.offsets[s.count] = offset;
            s.count += 1;
        }
    };
    var aborted = [_]AbortedTransaction{
        .{ .producer_id = 23, .first_offset = 2 },
        .{ .producer_id = 17, .first_offset = 0 },
        .{ .producer_id = 17, .first_offset = 7 },
    };
    var sink: Sink = .{};
    try std.testing.expectEqual(@as(?i64, 11), try decodeBatches(alloc, e.written(), .{ .end_offset = 11, .aborted = &aborted }, &sink, Sink.record));
    try std.testing.expectEqualSlices(i64, &.{ 4, 9 }, sink.offsets[0..sink.count]);

    sink = .{};
    try std.testing.expectEqual(@as(?i64, 12), try decodeBatches(alloc, e.written(), .{}, &sink, Sink.record));
    try std.testing.expectEqualSlices(i64, &.{ 1, 2, 4, 7, 9, 11 }, sink.offsets[0..sink.count]);
}

test "varint byte-exact fixtures" {
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    try e.uvarint(300); // protocol docs example
    try std.testing.expectEqualSlices(u8, &.{ 0xAC, 0x02 }, e.written());
    e.reset();
    try e.varint(-1);
    try std.testing.expectEqualSlices(u8, &.{0x01}, e.written());
    e.reset();
    try e.varint(1);
    try std.testing.expectEqualSlices(u8, &.{0x02}, e.written());
}

test "compact string round trip" {
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    try e.compactString("kite");
    try e.compactString(null);
    try e.compactString("");
    try e.compactArrayLen(3);

    var d = Decoder.init(e.written());
    try std.testing.expectEqualStrings("kite", (try d.compactString()).?);
    try std.testing.expect((try d.compactString()) == null);
    try std.testing.expectEqualStrings("", (try d.compactString()).?);
    try std.testing.expectEqual(@as(i64, 3), try d.compactArrayLen());
}

test "tagBuffer skip" {
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    try e.tagBuffer();
    try e.i16v(42);
    var d = Decoder.init(e.written());
    try d.tagBuffer();
    try std.testing.expectEqual(@as(i16, 42), try d.i16v());
}

test "decoder overflow and bounds edges" {
    // need / skip addition overflow when pos > 0 and n = maxInt(usize)
    var d_skip = Decoder.init("abc");
    try d_skip.skip(1);
    try std.testing.expectError(error.Truncated, d_skip.skip(std.math.maxInt(usize)));
    try std.testing.expectEqual(@as(usize, 1), d_skip.pos);

    // uvarint 10th byte with continuation bit set or value > 1 overflows instead of shifting out of u6
    var d_cont = Decoder.init(&.{ 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00 });
    try std.testing.expectError(error.Overflow, d_cont.uvarint());
    try std.testing.expectEqual(@as(usize, 10), d_cont.pos);

    var d_hi = Decoder.init(&.{ 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02 });
    try std.testing.expectError(error.Overflow, d_hi.uvarint());
    try std.testing.expectEqual(@as(usize, 10), d_hi.pos);

    // compactBytes / tagBuffer with max u64 length returns Truncated rather than overflowing pos + len
    var d_cb = Decoder.init(&.{ 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01 });
    try std.testing.expectError(error.Truncated, d_cb.compactBytes());
    try std.testing.expectEqual(@as(usize, 10), d_cb.pos);

    var d_tb = Decoder.init(&.{ 0x01, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01 });
    try std.testing.expectError(error.Truncated, d_tb.tagBuffer());
    try std.testing.expectEqual(@as(usize, 12), d_tb.pos);
}

test "Kafka controller, acknowledgement and assignment error names" {
    const stale: ErrorCode = @fromBackingInt(@intCast(11));
    try std.testing.expectEqualStrings("STALE_CONTROLLER_EPOCH", stale.name());
    try std.testing.expect(!stale.retriable());
    try std.testing.expectEqualStrings("INVALID_REQUIRED_ACKS", ErrorCode.name(@fromBackingInt(@intCast(21))));
    try std.testing.expectEqualStrings("INVALID_REPLICA_ASSIGNMENT", ErrorCode.name(@fromBackingInt(@intCast(39))));
}

test "election and coordinator errors are retriable" {
    for ([_]ErrorCode{ .leader_not_available, .not_leader_or_follower, .network_exception, .group_load_in_progress, .coordinator_not_available, .not_coordinator }) |code| {
        try std.testing.expect(code.retriable());
    }
    try std.testing.expect(!ErrorCode.topic_authorization_failed.retriable());
    try std.testing.expect(!ErrorCode.out_of_order_sequence_number.retriable());
    try std.testing.expectEqualStrings("COORDINATOR_NOT_AVAILABLE", ErrorCode.coordinator_not_available.name());
}

test "Kafka OFFSET_NOT_AVAILABLE is retriable" {
    const code: ErrorCode = @fromBackingInt(@intCast(78));
    try std.testing.expectEqualStrings("OFFSET_NOT_AVAILABLE", code.name());
    try std.testing.expect(code.retriable());
}

test "classic group request bodies use Kafka flexible v9/v5/v4 schemas" {
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    try joinGroupRequest(&e, .{
        .group = "g",
        .member_id = "",
        .group_instance_id = "s",
        .session_timeout_ms = 1,
        .rebalance_timeout_ms = 2,
        .subscription = "x",
    });
    try std.testing.expectEqualSlices(u8, "\x02g\x00\x00\x00\x01\x00\x00\x00\x02\x01\x02s\x09consumer\x02\x06range\x02x\x00\x00\x00", e.written());
    const member: ClassicHeartbeat = .{ .group = "g", .generation = 3, .member_id = "m", .group_instance_id = "s" };
    e.reset();
    try syncGroupRequest(&e, .{ .member = member, .assignments = &.{.{ .member_id = "m", .assignment = "a" }} });
    try std.testing.expectEqualSlices(u8, "\x02g\x00\x00\x00\x03\x02m\x02s\x09consumer\x06range\x02\x02m\x02a\x00\x00", e.written());
    e.reset();
    try classicHeartbeatRequest(&e, member);
    try std.testing.expectEqualSlices(u8, "\x02g\x00\x00\x00\x03\x02m\x02s\x00", e.written());
    e.reset();
    try leaveGroupRequest(&e, .{ .group = "g", .member_id = "m" });
    try std.testing.expectEqualSlices(u8, "\x02g\x02\x02m\x00\x00\x00\x00", e.written());
    e.reset();
    try offsetCommitRequest(&e, .{ .group = "g", .member_epoch = 3, .member_id = "m", .group_instance_id = "s", .topics = &.{} });
    try std.testing.expectEqualSlices(u8, "\x02g\x00\x00\x00\x03\x02m\x02s\x01\x00", e.written());
}

test "classic responses decode member identity, sync assignment and errors" {
    const a = std.testing.allocator;
    var d = Decoder.init("\x00\x00\x00\x00\x00\x4f\xff\xff\xff\xff\x00\x00\x01\x00\x02m\x01\x00");
    const required = try joinGroupResponse(&d, a);
    defer a.free(required.members);
    try std.testing.expectEqual(ErrorCode.member_id_required, required.code);
    try std.testing.expectEqualStrings("m", required.member_id);
    try std.testing.expectEqual(@as(usize, 0), required.members.len);
    d = Decoder.init("\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x09consumer\x06range\x02m\x01\x02m\x02\x02m\x02s\x02x\x00\x00");
    const joined = try joinGroupResponse(&d, a);
    defer a.free(joined.members);
    try std.testing.expectEqual(ErrorCode.none, joined.code);
    try std.testing.expect(joined.skip_assignment);
    try std.testing.expectEqualStrings("m", joined.leader);
    try std.testing.expectEqualStrings("s", joined.members[0].instance_id.?);
    try std.testing.expectEqualStrings("x", joined.members[0].subscription);
    d = Decoder.init("\x00\x00\x00\x00\x00\x00\x09consumer\x06range\x02a\x00");
    try std.testing.expectEqualStrings("a", (try syncGroupResponse(&d)).assignment);
    d = Decoder.init("\x00\x00\x00\x00\x00\x1b\x00");
    try std.testing.expectEqual(ErrorCode.rebalance_in_progress, try classicHeartbeatResponse(&d));
    d = Decoder.init("\x00\x00\x00\x00\x00\x00\x02\x02m\x00\x00\x52\x00\x00");
    try std.testing.expectEqual(ErrorCode.fenced_instance_id, try leaveGroupResponse(&d));
    d = Decoder.init("");
    try std.testing.expectError(error.Truncated, joinGroupResponse(&d, a));
    try std.testing.expectError(error.Truncated, syncGroupResponse(&d));
    try std.testing.expectError(error.Truncated, classicHeartbeatResponse(&d));
    try std.testing.expectError(error.Truncated, leaveGroupResponse(&d));
}

test "classic subscription and range assignment handle topic overlap and empty members" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var e = Encoder.init(a);
    defer e.deinit();
    try consumerSubscription(&e, &.{ "a", "b" }, false);
    try std.testing.expectEqualSlices(u8, "\x00\x00\x00\x00\x00\x02\x00\x01a\x00\x01b\xff\xff\xff\xff", e.written());
    var d = Decoder.init(e.written());
    const names = try readConsumerSubscription(&d, a);
    try std.testing.expectEqualStrings("b", names[1]);
    d = Decoder.init(e.written()[0 .. e.written().len - 1]);
    try std.testing.expectError(error.Truncated, readConsumerSubscription(&d, a));
    const result = try rangeAssignment(a, &.{
        .{ .member_id = "dynamic", .instance_id = null, .topics = &.{"a"} },
        .{ .member_id = "z", .instance_id = "static", .topics = names },
        .{ .member_id = "idle", .instance_id = null, .topics = &.{} },
    }, &.{
        .{ .name = "b", .partitions = &.{0} },
        .{ .name = "a", .partitions = &.{ 2, 0, 1 } },
    });
    try std.testing.expectEqualStrings("z", result[0].member_id);
    d = Decoder.init(result[0].assignment);
    const assigned = try readConsumerAssignment(&d, a);
    try std.testing.expectEqualStrings("a", assigned[0].name);
    try std.testing.expectEqualSlices(i32, &.{ 0, 1 }, assigned[0].partitions);
    try std.testing.expectEqualStrings("b", assigned[1].name);
    d = Decoder.init(result[1].assignment);
    try std.testing.expectEqualSlices(i32, &.{2}, (try readConsumerAssignment(&d, a))[0].partitions);
    d = Decoder.init(result[2].assignment);
    try std.testing.expectEqual(@as(usize, 0), (try readConsumerAssignment(&d, a)).len);
    d = Decoder.init(result[0].assignment[0..4]);
    try std.testing.expectError(error.Truncated, readConsumerAssignment(&d, a));
}

test "consumer heartbeat encodes static instance, regex, and static leave" {
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    try heartbeatRequest(&e, .{
        .group = "g",
        .member_id = "m",
        .member_epoch = 0,
        .instance_id = "s",
        .subscribed_topic_regex = "a.*",
        .assignment = &.{},
    });
    try std.testing.expectEqualSlices(u8, "\x02g\x02m\x00\x00\x00\x00\x02s\x00\xff\xff\xff\xff\x00\x04a.*\x00\x01\x00", e.written());
    e.reset();
    try heartbeatRequest(&e, .{ .group = "g", .member_id = "m", .member_epoch = -2, .instance_id = "s" });
    try std.testing.expectEqualSlices(u8, "\x02g\x02m\xff\xff\xff\xfe\x02s\x00\xff\xff\xff\xff\x00\x00\x00\x00\x00", e.written());
}

test "heartbeat retries restore all fields after lost responses" {
    for ([_][]const TopicAssignment{ &.{}, &.{.{ .topic_id = @splat(1), .partitions = &.{ 0, 2 } }} }) |owned| {
        const incremental: Heartbeat = .{
            .group = "g",
            .member_id = "m",
            .member_epoch = 3,
            .retry_fields = .{ .rebalance_timeout_ms = 30000, .topics = &.{"t"}, .assignment = owned },
        };
        const retry = incremental.forRetry().forRetry();
        try std.testing.expectEqual(@as(i32, 30000), retry.rebalance_timeout_ms);
        try std.testing.expectEqualStrings("t", retry.topics.?[0]);
        try std.testing.expectEqual(owned.len, retry.assignment.?.len);
        try std.testing.expectEqual(incremental.member_epoch, retry.member_epoch);
        var expected = Encoder.init(std.testing.allocator);
        defer expected.deinit();
        try heartbeatRequest(&expected, .{ .group = "g", .member_id = "m", .member_epoch = 3, .rebalance_timeout_ms = 30000, .topics = &.{"t"}, .assignment = owned });
        var actual = Encoder.init(std.testing.allocator);
        defer actual.deinit();
        try heartbeatRequest(&actual, retry);
        try std.testing.expectEqualSlices(u8, expected.written(), actual.written());
    }
}

test "crc32c matches Castagnoli vectors and the software reference" {
    try std.testing.expectEqual(@as(u32, 0), crc32cSoftware(""));
    try std.testing.expectEqual(@as(u32, 0xe3069283), crc32cSoftware("123456789"));
    const data = "123456789\x00\x80\xffabcdefghijklmnop";
    for (0..data.len + 1) |len| {
        const input = data[0..len];
        const expected = std.hash.crc.@"CRC-32/ISCSI".hash(input);
        try std.testing.expectEqual(expected, crc32cSoftware(input));
        try std.testing.expectEqual(expected, crc32c(input));
    }
}

test "record batch v2 prefix golden bytes" {
    const expected = [_]u8{
        0,    0,    0,    0,    0,    0,    0,    0,
        0x01, 0x02, 0x03, 0x04, 0xff, 0xff, 0xff, 0xff,
        2,    0x89, 0xab, 0xcd, 0xef,
    };
    for (expected, 0..) |byte, index| {
        try std.testing.expectEqual(byte, recordBatchPrefixByte(@intCast(index), 0x01020304, 0x89abcdef));
    }
    try std.testing.expectEqual(@as(u8, 0), recordBatchPrefixByte(21, 0xffffffff, 0xffffffff));
}

test "record batch smoke" {
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    const recs = [_]Record{ .{ .value = "a" }, .{ .value = "b" }, .{ .value = "c" } };
    try encodeRecordBatch(&e, &recs, 1700000000000, -1, -1, -1, false, .none);
    const batch = e.written();
    var d = Decoder.init(batch);
    try std.testing.expectEqual(@as(i64, 0), try d.i64v());
    const blen = try d.i32v();
    try std.testing.expectEqual(@as(i32, @intCast(batch.len - 12)), blen);
    try std.testing.expectEqual(@as(i32, -1), try d.i32v());
    try std.testing.expectEqual(@as(u8, 2), try d.u8v());
    const crc = try d.i32v();
    const crc_pos = d.pos;
    const computed = std.hash.crc.@"CRC-32/ISCSI".hash(batch[crc_pos..]);
    try std.testing.expectEqual(@as(u32, @bitCast(crc)), computed);
}

test "transactional record batch sets transactional attribute bit" {
    var e = Encoder.init(std.testing.allocator);
    defer e.deinit();
    const recs = [_]Record{.{ .value = "tx" }};
    try encodeRecordBatch(&e, &recs, 1700000000000, 42, 1, 0, true, .none);
    const batch = e.written();
    const attrs = std.mem.readInt(i16, batch[21..23], .big);
    try std.testing.expectEqual(@as(i16, 0x10), attrs);
    var sink = DecodeTestSink{};
    try std.testing.expectEqual(@as(?i64, 1), try decodeBatches(std.testing.allocator, batch, .{}, &sink, decodeTestRecord));
    try std.testing.expectEqual(@as(usize, 1), sink.count);
}

test "transactional wire requests and responses" {
    const a = std.testing.allocator;

    // FindCoordinator (transaction key_type = 1)
    var fc = Encoder.init(a);
    defer fc.deinit();
    try findTxnCoordinatorRequest(&fc, "my-txn");
    var fcd = Decoder.init(fc.written());
    try std.testing.expectEqual(@as(i8, 1), try fcd.i8v());
    try std.testing.expectEqual(@as(i64, 1), try fcd.compactArrayLen());
    try std.testing.expectEqualStrings("my-txn", (try fcd.compactString()).?);
    try fcd.tagBuffer();
    try std.testing.expectEqual(fcd.data.len, fcd.pos);

    // AddPartitionsToTxn v3 request
    var ap = Encoder.init(a);
    defer ap.deinit();
    try addPartitionsToTxnRequest(&ap, .{
        .txn_id = "my-txn",
        .producer_id = 7,
        .producer_epoch = 2,
        .topic = "orders",
        .partitions = &.{ 0, 3 },
    });
    var apd = Decoder.init(ap.written());
    try std.testing.expectEqualStrings("my-txn", (try apd.compactString()).?);
    try std.testing.expectEqual(@as(i64, 7), try apd.i64v());
    try std.testing.expectEqual(@as(i16, 2), try apd.i16v());
    try std.testing.expectEqual(@as(i64, 1), try apd.compactArrayLen());
    try std.testing.expectEqualStrings("orders", (try apd.compactString()).?);
    try std.testing.expectEqual(@as(i64, 2), try apd.compactArrayLen());
    try std.testing.expectEqual(@as(i32, 0), try apd.i32v());
    try std.testing.expectEqual(@as(i32, 3), try apd.i32v());
    try apd.tagBuffer();
    try apd.tagBuffer();
    try std.testing.expectEqual(apd.data.len, apd.pos);

    // AddPartitionsToTxn v3 response
    var apr = Encoder.init(a);
    defer apr.deinit();
    try apr.i32v(0);
    try apr.compactArrayLen(1);
    try apr.compactString("orders");
    try apr.compactArrayLen(2);
    try apr.i32v(0);
    try apr.i16v(0);
    try apr.tagBuffer();
    try apr.i32v(3);
    try apr.i16v(@backingInt(ErrorCode.concurrent_transactions));
    try apr.tagBuffer();
    try apr.tagBuffer();
    try apr.tagBuffer();
    var aprd = Decoder.init(apr.written());
    const results = try addPartitionsToTxnResponse(&aprd, a);
    defer a.free(results);
    try std.testing.expectEqual(@as(usize, 2), results.len);
    try std.testing.expectEqual(@as(i32, 0), results[0].partition);
    try std.testing.expectEqual(ErrorCode.none, results[0].code);
    try std.testing.expectEqual(@as(i32, 3), results[1].partition);
    try std.testing.expectEqual(ErrorCode.concurrent_transactions, results[1].code);
    try std.testing.expectEqual(aprd.data.len, aprd.pos);

    // EndTxn v4 request & response
    var et = Encoder.init(a);
    defer et.deinit();
    try endTxnRequest(&et, .{ .txn_id = "my-txn", .producer_id = 7, .producer_epoch = 2, .committed = true });
    var etd = Decoder.init(et.written());
    try std.testing.expectEqualStrings("my-txn", (try etd.compactString()).?);
    try std.testing.expectEqual(@as(i64, 7), try etd.i64v());
    try std.testing.expectEqual(@as(i16, 2), try etd.i16v());
    try std.testing.expect(try etd.boolean());
    try etd.tagBuffer();
    try std.testing.expectEqual(etd.data.len, etd.pos);

    var etr = Encoder.init(a);
    defer etr.deinit();
    try etr.i32v(5);
    try etr.i16v(@backingInt(ErrorCode.producer_fenced));
    try etr.tagBuffer();
    var etrd = Decoder.init(etr.written());
    const v4 = try endTxnResponse(&etrd, version.end_txn);
    try std.testing.expectEqual(ErrorCode.producer_fenced, v4.code);
    try std.testing.expectEqual(null, v4.producer);
    try std.testing.expectEqual(etrd.data.len, etrd.pos);
}

test "compressed record batches round-trip for every codec" {
    const a = std.testing.allocator;
    const records = [_]Record{
        .{ .key = "key-1", .value = "value value value value value value value" },
        .{ .value = "value value value value value value value", .headers = &.{.{ .key = "h", .value = "v" }} },
        .{ .key = "key-3", .value = null },
    };
    for (std.enums.values(compress.Codec)) |codec| {
        var e = Encoder.init(a);
        defer e.deinit();
        try encodeRecordBatch(&e, &records, 1000, 42, 1, 0, true, codec);
        const attributes = std.mem.readInt(i16, e.written()[21..23], .big);
        try std.testing.expectEqual(0x10 | @as(i16, @backingInt(codec)), attributes);

        var count: usize = 0;
        _ = try decodeBatches(a, e.written(), .{}, &count, struct {
            fn onRecord(n: *usize, offset: i64, _: i64, record: Record) anyerror!void {
                try std.testing.expectEqual(@as(i64, @intCast(n.*)), offset);
                if (n.* == 1) try std.testing.expectEqualStrings("v", record.headers[0].value.?);
                if (n.* == 2) try std.testing.expect(record.value == null);
                n.* += 1;
            }
        }.onRecord);
        try std.testing.expectEqual(records.len, count);
    }
}

test "EndTxn v5 response decodes the new producer identity before tagged fields" {
    const bytes = [_]u8{
        0, 0, 0, 5, // throttle time
        0, 0, // error code
        0, 0, 0, 0, 0, 0, 1, 2, // producer ID
        0, 3, // producer epoch
        1, 0, 1, 42, // one unknown tag
    };
    var d = Decoder.init(&bytes);
    const result = try endTxnResponse(&d, version.end_txn_tv2);
    try std.testing.expectEqual(ErrorCode.none, result.code);
    try std.testing.expectEqual(ProducerIdentity{ .id = 258, .epoch = 3 }, result.producer.?);
    try std.testing.expectEqual(bytes.len, d.pos);

    d = Decoder.init(bytes[0..15]);
    try std.testing.expectError(error.Truncated, endTxnResponse(&d, version.end_txn_tv2));
}
