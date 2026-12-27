const std = @import("std");
const config = @import("config.zig");
const json = @import("json.zig");

const Allocator = std.mem.Allocator;

pub const Resource = struct {
    id: []const u8 = "",
    name: []const u8 = "",
    endpoint: []const u8 = "",
};

pub const ApiKey = struct {
    api_key: []const u8 = "",
    api_secret: []const u8 = "",
};

pub fn run(alloc: Allocator, io: std.Io, argv: []const []const u8) !std.process.RunResult {
    return std.process.run(alloc, io, .{
        .argv = argv,
        .stdout_limit = .limited(1 << 20),
        .stderr_limit = .limited(1 << 16),
        .timeout = .{ .deadline = .{ .clock = .awake, .raw = std.Io.Timestamp.now(io, .awake).addDuration(.fromMilliseconds(15000)) } },
    });
}

pub fn succeeded(status: std.process.Child.Term) bool {
    return status == .exited and status.exited == 0;
}

pub fn loginRequired(stderr: []const u8) bool {
    for ([_][]const u8{
        "not logged in",
        "must log in",
        "please log in",
        "run 'confluent login'",
        "run `confluent login`",
        "session expired",
        "session has expired",
        "expired token",
        "token is expired",
        "token has expired",
        "token expired",
    }) |message| {
        if (std.ascii.findIgnoreCase(stderr, message) != null) return true;
    }
    return false;
}

fn readObject(comptime T: type, scanner: *json.Scanner) !T {
    if (!try scanner.beginObject()) return error.Malformed;
    var result: T = .{};
    var first = true;
    while (try scanner.nextMember(first)) |member| {
        first = false;
        if (member.value != .string) continue;
        inline for (@typeInfo(T).@"struct".field_names) |name| {
            if (std.mem.eql(u8, member.key, name))
                @field(result, name) = member.value.string;
        }
    }
    return result;
}

pub fn parseResources(alloc: Allocator, output: []const u8) ![]const Resource {
    var scanner: json.Scanner = .{ .src = output, .alloc = alloc };
    if (!try scanner.beginArray()) return error.Malformed;
    var resources: std.ArrayList(Resource) = .empty;
    errdefer resources.deinit(alloc);
    while (try scanner.nextElement(resources.items.len == 0)) {
        const resource = try readObject(Resource, &scanner);
        if (!config.validTargetName(resource.id)) return error.Malformed;
        try resources.append(alloc, resource);
    }
    if (!scanner.atEnd()) return error.Malformed;
    return resources.toOwnedSlice(alloc);
}

pub fn parseApiKey(alloc: Allocator, output: []const u8) !ApiKey {
    var scanner: json.Scanner = .{ .src = output, .alloc = alloc };
    const key = try readObject(ApiKey, &scanner);
    if (!scanner.atEnd() or !config.validTargetName(key.api_key)) return error.Malformed;
    return key;
}

pub fn normalizeEndpoint(endpoint: []const u8) []const u8 {
    const prefix = "SASL_SSL://";
    return if (std.ascii.startsWithIgnoreCase(endpoint, prefix)) endpoint[prefix.len..] else endpoint;
}

pub fn defaultName(alloc: Allocator, name: []const u8) ![]const u8 {
    const trimmed = std.mem.trim(u8, name, " \t\r\n");
    if (trimmed.len == 0) return "confluent";
    const result = try alloc.dupe(u8, trimmed);
    var has_alnum = false;
    for (result) |*ch| switch (ch.*) {
        'A'...'Z', 'a'...'z', '0'...'9' => has_alnum = true,
        '-', '_' => {},
        else => ch.* = '-',
    };
    return if (has_alnum) std.mem.trimStart(u8, result, "-") else "confluent";
}

test "Confluent CLI discovery JSON" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const envs = try parseResources(alloc,
        \\[{"id":"env-123","name":"Main \"Production\"","is_current":true}]
    );
    try std.testing.expectEqual(@as(usize, 1), envs.len);
    try std.testing.expectEqualStrings("env-123", envs[0].id);
    try std.testing.expectEqualStrings("Main \"Production\"", envs[0].name);
    const clusters = try parseResources(alloc,
        \\[{"id":"lkc-123","name":"Kafka Prod","endpoint":"SASL_SSL://broker.example:9092","cloud":"aws"}]
    );
    try std.testing.expectEqualStrings("broker.example:9092", normalizeEndpoint(clusters[0].endpoint));
    try std.testing.expectEqualStrings("broker.example:9092", normalizeEndpoint("broker.example:9092"));
    try std.testing.expectEqualStrings("", normalizeEndpoint(""));
    try std.testing.expectEqualStrings("Kafka-Prod", try defaultName(alloc, " Kafka Prod "));
    try std.testing.expectEqualStrings("confluent", try defaultName(alloc, ""));
    try std.testing.expectEqual(@as(usize, 0), (try parseResources(alloc, "[]")).len);
    try std.testing.expectError(error.Malformed, parseResources(alloc, "[{}]"));
    try std.testing.expectError(error.Malformed, parseResources(alloc, "[] trailing"));
}

test "Confluent CLI key JSON and login detection" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const key = try parseApiKey(alloc,
        \\{"api_key":"TESTKEY","api_secret":"test-secret","expires_at":"2099-01-01"}
    );
    try std.testing.expectEqualStrings("TESTKEY", key.api_key);
    try std.testing.expectEqualStrings("test-secret", key.api_secret);
    try std.testing.expectEqualStrings("", (try parseApiKey(alloc, "{\"api_key\":\"TESTKEY\"}")).api_secret);
    try std.testing.expectError(error.Malformed, parseApiKey(alloc, "{}"));
    try std.testing.expect(loginRequired("Error: not logged in"));
    try std.testing.expect(loginRequired("Error: you must log in to Confluent Cloud"));
    try std.testing.expect(loginRequired("Please log in to Confluent Cloud"));
    try std.testing.expect(loginRequired("Run 'confluent login' to continue"));
    try std.testing.expect(loginRequired("Run `confluent login` to continue"));
    try std.testing.expect(loginRequired("Error: Session has expired"));
    try std.testing.expect(loginRequired("Error: expired token"));
    try std.testing.expect(!loginRequired("Error: permission denied"));
    try std.testing.expect(!loginRequired(""));
}
