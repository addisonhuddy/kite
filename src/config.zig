const std = @import("std");
const term = @import("term.zig");
const transport = @import("transport.zig");
const yaml = @import("yaml.zig");
const compress = @import("compress.zig");

pub const SecurityProtocol = enum { plaintext, ssl, sasl_ssl, sasl_plaintext };
pub const SaslMechanism = enum { plain, scram_sha_256, scram_sha_512, oauthbearer };
pub const GroupProtocol = enum { consumer, classic };

pub const max_fetch_bytes: usize = transport.max_response_len - (1 << 20);
const max_ms: u64 = std.math.maxInt(i32);

/// Values are the ProduceRequest `acks` field.
pub const Acks = enum(i16) { all = -1, none = 0, leader = 1 };

pub const Config = struct {
    bootstrap_servers: [][]const u8,
    security_protocol: SecurityProtocol = .plaintext,
    sasl_mechanism: ?SaslMechanism = null,
    sasl_username: ?[]const u8 = null,
    sasl_password: ?[]const u8 = null,
    sasl_oauthbearer_token: ?[]const u8 = null,
    ssl_truststore_location: ?[]const u8 = null,
    ssl_keystore_location: ?[]const u8 = null,
    ssl_keystore_key: ?[]const u8 = null,
    client_id: []const u8 = "kite",
    /// Higher than Java's 5 ms and 16 KiB: CLI input arrives in bulk.
    linger_ms: u64 = 50,
    batch_size: usize = 1 << 20,
    compression_type: compress.Codec = .none,
    /// Only configurable with enable.idempotence=false.
    acks: Acks = .all,
    request_timeout_ms: u64 = 30_000,
    delivery_timeout_ms: u64 = 120_000,
    retry_backoff_ms: u64 = 100,
    retry_backoff_max_ms: u64 = 1000,
    fetch_max_bytes: usize = 50 << 20,
    max_partition_fetch_bytes: usize = 1 << 20,
    fetch_max_wait_ms: u64 = 500,
    auto_commit_interval_ms: u64 = 5000,
    client_rack: []const u8 = "",
    group_protocol: GroupProtocol = .consumer,
    group_instance_id: ?[]const u8 = null,
    /// Idempotent produce: InitProducerId handshake + per-partition sequence
    /// numbers so broker-side retries/dedup can never duplicate records.
    enable_idempotence: bool = true,
    allow_auto_create_topics: bool = true,
    /// Transaction timeout sent in InitProducerId for `produce --txn`.
    transaction_timeout_ms: i32 = 60_000,
    /// Verbose diagnostics on stderr (-v / --verbose flag).
    verbose: bool = false,

    pub fn needsSasl(self: *const Config) bool {
        return self.security_protocol == .sasl_ssl or self.security_protocol == .sasl_plaintext;
    }

    pub fn needsTls(self: *const Config) bool {
        return self.security_protocol == .ssl or self.security_protocol == .sasl_ssl;
    }
};

pub const LoadError = error{
    ConfigNotFound,
    ConfigFileNotFound,
    ConfigFileUnreadable,
    MissingBootstrapServers,
    InvalidSecurityProtocol,
    InvalidSaslMechanism,
    MissingSaslMechanism,
    MissingSaslCredentials,
    MissingSaslOauthBearerToken,
    MissingSslKeystoreLocation,
    /// A target was selected but the file defines no such cluster.
    UnknownTarget,
    /// @NAME/KITE_TARGET was given but no config file was found.
    TargetWithoutFile,
    /// The config file failed to parse (see source.diag).
    ConfigSyntax,
    OutOfMemory,
};

/// Command-line settings that take precedence over the environment and file.
pub const Overrides = struct {
    bootstrap: ?[]const u8 = null,
    config_path: ?[]const u8 = null,
    /// @NAME: pick the named cluster from the config file.
    target: ?[]const u8 = null,
    /// The stored current cluster (`kite cluster` state file); sits between
    /// $KITE_TARGET and the file's `default:` in precedence. `load` and
    /// `listTargets` fill this from the file so applyProps stays pure.
    current: ?[]const u8 = null,
};

/// Where the effective configuration came from, for `-v` and error messages.
pub const Source = struct {
    /// Properties file that was read, if any.
    file: ?[]const u8 = null,
    /// Explicit path (--config or KAFKA_PROPERTIES) that was requested.
    requested: ?[]const u8 = null,
    env: bool = false,
    flags: bool = false,
    /// Selected cluster name, if any.
    target: ?[]const u8 = null,
    /// Sorted names of the clusters defined in the file.
    targets: [][]const u8 = &.{},
    /// Which file format was read, when a file was found.
    file_kind: FileKind = .none,
    /// Parse diagnostic when load fails with error.ConfigSyntax.
    diag: yaml.Diag = .{},
    /// Per-key provenance (where each effective value came from).
    origins: std.EnumArray(Key, Origin) = .initFill(.default),
};

pub const Key = enum {
    bootstrap_servers,
    security_protocol,
    sasl_mechanism,
    sasl_username,
    sasl_password,
    sasl_oauthbearer_token,
    ssl_truststore_location,
    ssl_keystore_location,
    ssl_keystore_key,
    linger_ms,
    batch_size,
    compression_type,
    fetch_max_bytes,
    fetch_max_wait_ms,
    client_rack,
    group_protocol,
    group_instance_id,
    enable_idempotence,
    allow_auto_create_topics,
    transaction_timeout_ms,
    client_id,
    acks,
    max_partition_fetch_bytes,
    auto_commit_interval_ms,
    request_timeout_ms,
    delivery_timeout_ms,
    retry_backoff_ms,
    retry_backoff_max_ms,
};

pub const Origin = enum { default, file, env, flag, target };

pub const FileKind = enum { none, properties, yaml };

/// Normalized config document: a flat map of shared settings plus an
/// ordered set of named clusters. Properties files produce an empty
/// `clusters` map and no default.
pub const Doc = struct {
    base: Props,
    default_target: ?[]const u8 = null,
    clusters: std.StringArrayHashMapUnmanaged(Props) = .empty,
};

pub const key_names = std.EnumArray(Key, []const u8).init(.{
    .bootstrap_servers = "bootstrap.servers",
    .security_protocol = "security.protocol",
    .sasl_mechanism = "sasl.mechanism",
    .sasl_username = "sasl.username",
    .sasl_password = "sasl.password",
    .sasl_oauthbearer_token = "sasl.oauthbearer.token",
    .ssl_truststore_location = "ssl.truststore.location",
    .ssl_keystore_location = "ssl.keystore.location",
    .ssl_keystore_key = "ssl.keystore.key",
    .linger_ms = "linger.ms",
    .batch_size = "batch.size",
    .compression_type = "compression.type",
    .fetch_max_bytes = "fetch.max.bytes",
    .fetch_max_wait_ms = "fetch.max.wait.ms",
    .client_rack = "client.rack",
    .group_protocol = "group.protocol",
    .group_instance_id = "group.instance.id",
    .enable_idempotence = "enable.idempotence",
    .allow_auto_create_topics = "allow.auto.create.topics",
    .transaction_timeout_ms = "transaction.timeout.ms",
    .client_id = "client.id",
    .acks = "acks",
    .max_partition_fetch_bytes = "max.partition.fetch.bytes",
    .auto_commit_interval_ms = "auto.commit.interval.ms",
    .request_timeout_ms = "request.timeout.ms",
    .delivery_timeout_ms = "delivery.timeout.ms",
    .retry_backoff_ms = "retry.backoff.ms",
    .retry_backoff_max_ms = "retry.backoff.max.ms",
});

fn keyFromName(name: []const u8) ?Key {
    for (std.enums.values(Key)) |k|
        if (std.mem.eql(u8, name, key_names.get(k))) return k;
    return null;
}

/// Effective value of `key` as display text; empty when an optional is unset.
pub fn valueString(cfg: *const Config, alloc: std.mem.Allocator, key: Key) ![]const u8 {
    switch (key) {
        .bootstrap_servers => {
            var aw = std.Io.Writer.Allocating.init(alloc);
            for (cfg.bootstrap_servers, 0..) |s, i| {
                if (i > 0) try aw.writer.writeByte(',');
                try aw.writer.writeAll(s);
            }
            return aw.toOwnedSlice();
        },
        .security_protocol => return protoName(cfg.security_protocol),
        .sasl_mechanism => return if (cfg.sasl_mechanism) |m| mechName(m) else "",
        .sasl_username => return cfg.sasl_username orelse "",
        .sasl_password => return if (cfg.sasl_password != null) "********" else "",
        .sasl_oauthbearer_token => return if (cfg.sasl_oauthbearer_token != null) "********" else "",
        .ssl_truststore_location => return cfg.ssl_truststore_location orelse "",
        .ssl_keystore_location => return cfg.ssl_keystore_location orelse "",
        .ssl_keystore_key => return cfg.ssl_keystore_key orelse "",
        .linger_ms => return fmtInt(alloc, cfg.linger_ms),
        .batch_size => return fmtInt(alloc, cfg.batch_size),
        .compression_type => return @tagName(cfg.compression_type),
        .fetch_max_bytes => return fmtInt(alloc, cfg.fetch_max_bytes),
        .fetch_max_wait_ms => return fmtInt(alloc, cfg.fetch_max_wait_ms),
        .client_rack => return cfg.client_rack,
        .group_protocol => return @tagName(cfg.group_protocol),
        .group_instance_id => return cfg.group_instance_id orelse "",
        .enable_idempotence => return if (cfg.enable_idempotence) "true" else "false",
        .allow_auto_create_topics => return if (cfg.allow_auto_create_topics) "true" else "false",
        .transaction_timeout_ms => return fmtInt(alloc, @intCast(cfg.transaction_timeout_ms)),
        .client_id => return cfg.client_id,
        .acks => return switch (cfg.acks) {
            .all => "all",
            .none => "0",
            .leader => "1",
        },
        .max_partition_fetch_bytes => return fmtInt(alloc, cfg.max_partition_fetch_bytes),
        .auto_commit_interval_ms => return fmtInt(alloc, cfg.auto_commit_interval_ms),
        .request_timeout_ms => return fmtInt(alloc, cfg.request_timeout_ms),
        .delivery_timeout_ms => return fmtInt(alloc, cfg.delivery_timeout_ms),
        .retry_backoff_ms => return fmtInt(alloc, cfg.retry_backoff_ms),
        .retry_backoff_max_ms => return fmtInt(alloc, cfg.retry_backoff_max_ms),
    }
}

fn fmtInt(alloc: std.mem.Allocator, v: u64) ![]const u8 {
    return std.fmt.allocPrint(alloc, "{d}", .{v});
}

pub fn isSecret(key: Key) bool {
    return key == .sasl_password or key == .sasl_oauthbearer_token;
}

fn protoName(p: SecurityProtocol) []const u8 {
    return switch (p) {
        .plaintext => "PLAINTEXT",
        .ssl => "SSL",
        .sasl_ssl => "SASL_SSL",
        .sasl_plaintext => "SASL_PLAINTEXT",
    };
}

fn warn(comptime fmt: []const u8, args: anytype) void {
    if (@import("builtin").is_test) return; // Keep test output quiet.
    std.debug.print("kite: warning: " ++ fmt ++ "\n", args);
}

const Props = std.StringHashMap([]const u8);

/// Parse Java-style `key=value` content into a map. Comments (`#`, `!`) and
/// blank lines are ignored; whitespace around keys and values is trimmed;
/// later duplicate keys win; lines without `=` are skipped with a warning.
pub fn parse(alloc: std.mem.Allocator, text: []const u8) !Props {
    var map = Props.init(alloc);
    var it = std.mem.splitScalar(u8, text, '\n');
    var lineno: usize = 0;
    while (it.next()) |raw| {
        lineno += 1;
        const line = std.mem.trim(u8, raw, " \t\r");
        if (line.len == 0 or line[0] == '#' or line[0] == '!') continue;
        const eq = std.mem.indexOfScalar(u8, line, '=') orelse {
            warn("kite.properties line {d}: ignoring line without '=': {f}", .{ lineno, term.escaped(line) });
            continue;
        };
        const key = std.mem.trim(u8, line[0..eq], " \t");
        const value = std.mem.trim(u8, line[eq + 1 ..], " \t");
        if (key.len == 0) {
            warn("kite.properties line {d}: ignoring empty key", .{lineno});
            continue;
        }
        try map.put(key, value);
    }
    return map;
}

fn appendUnique(alloc: std.mem.Allocator, list: *std.ArrayListUnmanaged([]const u8), p: []const u8) !void {
    for (list.items) |q|
        if (std.mem.eql(u8, q, p)) return;
    try list.append(alloc, p);
}

fn configPaths(alloc: std.mem.Allocator, env: *std.process.Environ.Map, list: *std.ArrayListUnmanaged([]const u8)) !void {
    try appendUnique(alloc, list, "./kite.yaml");
    try appendUnique(alloc, list, "./kite.properties");
    if (env.get("XDG_CONFIG_HOME")) |xdg| {
        if (xdg.len > 0) {
            try appendUnique(alloc, list, try std.fmt.allocPrint(alloc, "{s}/kite/kite.yaml", .{xdg}));
            try appendUnique(alloc, list, try std.fmt.allocPrint(alloc, "{s}/kite/kite.properties", .{xdg}));
        }
    }
    if (env.get("HOME")) |home| {
        if (home.len > 0) {
            try appendUnique(alloc, list, try std.fmt.allocPrint(alloc, "{s}/.config/kite/kite.yaml", .{home}));
            try appendUnique(alloc, list, try std.fmt.allocPrint(alloc, "{s}/.config/kite/kite.properties", .{home}));
        }
    }
}

pub fn isYamlPath(path: []const u8) bool {
    const ext = std.fs.path.extension(path);
    return std.ascii.eqlIgnoreCase(ext, ".yaml") or std.ascii.eqlIgnoreCase(ext, ".yml");
}

/// Turn a parsed YAML document into a Doc: `default:` is a cluster name,
/// `defaults:` and each `clusters: NAME` entry are flat key/value maps.
fn docFromYaml(alloc: std.mem.Allocator, text: []const u8, diag: *yaml.Diag) error{ Syntax, OutOfMemory }!Doc {
    var top = try yaml.parse(alloc, text, diag);
    var doc: Doc = .{ .base = Props.init(alloc) };
    var it = top.iterator();
    while (it.next()) |e| {
        const key = e.key_ptr.*;
        const node = e.value_ptr.*;
        if (std.mem.eql(u8, key, "default")) {
            switch (node) {
                .scalar => |v| doc.default_target = v,
                .map => warn("'default' must be a cluster name", .{}),
            }
        } else if (std.mem.eql(u8, key, "defaults")) {
            switch (node) {
                .scalar => warn("'defaults' must be a map of settings", .{}),
                .map => |m| try collectProps(m, &doc.base, ""),
            }
        } else if (std.mem.eql(u8, key, "clusters")) {
            switch (node) {
                .scalar => warn("'clusters' must be a map of cluster names", .{}),
                .map => |m| {
                    var cit = m.iterator();
                    while (cit.next()) |ce| {
                        const name = ce.key_ptr.*;
                        if (!validTargetName(name)) {
                            warn("unknown config key 'clusters.{f}' ignored", .{term.escaped(name)});
                            continue;
                        }
                        switch (ce.value_ptr.*) {
                            .scalar => warn("cluster '{f}' must be a map of settings", .{term.escaped(name)}),
                            .map => |cm| {
                                const gop = try doc.clusters.getOrPut(alloc, name);
                                gop.value_ptr.* = Props.init(alloc);
                                try collectProps(cm, gop.value_ptr, name);
                            },
                        }
                    }
                },
            }
        } else {
            warn("unknown config key '{f}' ignored", .{term.escaped(key)});
        }
    }
    return doc;
}

pub fn resolveYamlCluster(alloc: std.mem.Allocator, env: *std.process.Environ.Map, text: []const u8, name: []const u8) !Config {
    var source: Source = .{};
    const doc = try docFromYaml(alloc, text, &source.diag);
    return applyProps(alloc, env, doc, .{ .target = name }, &source);
}

/// Copy scalar entries of a yaml map into a Props table. Nested maps are
/// rejected with the unknown-key warning, prefixed by `ctx` when set.
fn collectProps(m: yaml.Map, props: *Props, ctx: []const u8) error{OutOfMemory}!void {
    var it = m.iterator();
    while (it.next()) |e| {
        const key = e.key_ptr.*;
        switch (e.value_ptr.*) {
            .scalar => |v| try props.put(key, v),
            .map => if (ctx.len == 0)
                warn("unknown config key '{f}' ignored", .{term.escaped(key)})
            else
                warn("unknown config key '{f}.{f}' ignored", .{ term.escaped(ctx), term.escaped(key) }),
        }
    }
}

const env_keys = [_][2][]const u8{
    .{ "BOOTSTRAP_SERVERS", "bootstrap.servers" },
    .{ "SECURITY_PROTOCOL", "security.protocol" },
    .{ "SASL_MECHANISM", "sasl.mechanism" },
    .{ "SASL_USERNAME", "sasl.username" },
    .{ "SASL_PASSWORD", "sasl.password" },
    .{ "SASL_OAUTHBEARER_TOKEN", "sasl.oauthbearer.token" },
    .{ "SSL_TRUSTSTORE_LOCATION", "ssl.truststore.location" },
    .{ "SSL_KEYSTORE_LOCATION", "ssl.keystore.location" },
    .{ "SSL_KEYSTORE_KEY", "ssl.keystore.key" },
    .{ "GROUP_PROTOCOL", "group.protocol" },
    .{ "GROUP_INSTANCE_ID", "group.instance.id" },
};

fn overriddenByEnv(env: *std.process.Environ.Map, key: []const u8) bool {
    for (env_keys) |pair| {
        if (!std.mem.eql(u8, key, pair[1])) continue;
        const value = env.get(pair[0]) orelse return false;
        return value.len > 0;
    }
    return false;
}

/// Build the effective Config. Precedence: command-line flags, then
/// environment variables, then the properties file (`--config`/`KAFKA_PROPERTIES`
/// or the first file on the search path). A file is optional as soon as the
/// environment or flags supply bootstrap.servers.
pub fn load(
    io: std.Io,
    alloc: std.mem.Allocator,
    env: *std.process.Environ.Map,
    overrides: Overrides,
    source: *Source,
) LoadError!Config {
    const doc = try readDoc(io, alloc, env, overrides, source);
    var ov = overrides;
    ov.current = validatedCurrent(io, alloc, env, doc, source);
    const cfg = try applyProps(alloc, env, doc, ov, source);
    for (std.enums.values(Key)) |key| {
        if (!isSecret(key)) continue;
        const origin = source.origins.get(key);
        if (origin != .file and origin != .target) continue;
        warnIfLoosePerms(io, source.file.?);
        break;
    }
    return cfg;
}

/// The clusters a config file defines, for `kite cluster`.
pub const Targets = struct {
    /// Sorted cluster names.
    names: [][]const u8,
    /// The cluster @NAME/$KITE_TARGET/`default:` would select, if any.
    selected: ?[]const u8,
};

/// List the clusters in the config file without resolving a Config, so a
/// file that lacks bootstrap.servers or credentials still lists fine.
/// Fails with ConfigNotFound when no file exists and UnknownTarget when
/// the selected name is not defined.
pub fn listTargets(
    io: std.Io,
    alloc: std.mem.Allocator,
    env: *std.process.Environ.Map,
    overrides: Overrides,
    source: *Source,
) LoadError!Targets {
    const doc = (try readDoc(io, alloc, env, overrides, source)) orelse return error.ConfigNotFound;
    source.targets = try sortedClusterNames(alloc, doc);
    var ov = overrides;
    ov.current = validatedCurrent(io, alloc, env, doc, source);
    const selected = selectTarget(env, doc, ov);
    source.target = selected;
    if (selected) |name| {
        if (!doc.clusters.contains(name)) return error.UnknownTarget;
    }
    return .{ .names = source.targets, .selected = selected };
}

/// The config file `load`/`listTargets` would read: the explicit
/// `--config`/`KAFKA_PROPERTIES` path when set, else the first readable
/// file on the search path, else null.
pub fn findConfigFile(
    io: std.Io,
    alloc: std.mem.Allocator,
    env: *std.process.Environ.Map,
    overrides: Overrides,
) error{OutOfMemory}!?[]const u8 {
    if (overrides.config_path) |path| return path;
    if (env.get("KAFKA_PROPERTIES")) |from_env|
        if (from_env.len > 0) return from_env;
    var paths: std.ArrayListUnmanaged([]const u8) = .empty;
    try configPaths(alloc, env, &paths);
    for (paths.items) |p| {
        const f = std.Io.Dir.cwd().openFile(io, p, .{}) catch continue;
        f.close(io);
        return p;
    }
    return null;
}

/// Where `kite cluster init` writes when no config file exists:
/// $XDG_CONFIG_HOME/kite/kite.yaml, else ~/.config/kite/kite.yaml.
pub fn defaultYamlPath(alloc: std.mem.Allocator, env: *std.process.Environ.Map) ![]const u8 {
    if (env.get("XDG_CONFIG_HOME")) |xdg| {
        if (xdg.len > 0) return std.fmt.allocPrint(alloc, "{s}/kite/kite.yaml", .{xdg});
    }
    if (env.get("HOME")) |home| {
        if (home.len > 0) return std.fmt.allocPrint(alloc, "{s}/.config/kite/kite.yaml", .{home});
    }
    return error.NoHomeDirectory;
}

/// Locate and parse the config file (`--config`/`KAFKA_PROPERTIES` or the
/// first hit on the search path). Null when no file was found.
fn readDoc(
    io: std.Io,
    alloc: std.mem.Allocator,
    env: *std.process.Environ.Map,
    overrides: Overrides,
    source: *Source,
) LoadError!?Doc {
    const explicit: ?[]const u8 = overrides.config_path orelse blk: {
        const from_env = env.get("KAFKA_PROPERTIES") orelse break :blk null;
        break :blk if (from_env.len > 0) from_env else null;
    };
    source.requested = explicit;

    var text: ?[]u8 = null;
    if (explicit) |path| {
        text = std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(1 << 20)) catch |err| switch (err) {
            error.FileNotFound => return error.ConfigFileNotFound,
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.ConfigFileUnreadable,
        };
        source.file = path;
    } else if (try findConfigFile(io, alloc, env, overrides)) |path| {
        source.file = path;
        text = std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(1 << 20)) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.ConfigFileUnreadable,
        };
    }

    const body = text orelse return null;
    if (isYamlPath(source.file.?)) {
        source.file_kind = .yaml;
        var diag: yaml.Diag = .{};
        return docFromYaml(alloc, body, &diag) catch |err| switch (err) {
            error.Syntax => {
                source.diag = diag;
                return error.ConfigSyntax;
            },
            error.OutOfMemory => return error.OutOfMemory,
        };
    }
    source.file_kind = .properties;
    return .{ .base = try parse(alloc, body) };
}

fn sortedClusterNames(alloc: std.mem.Allocator, doc: Doc) error{OutOfMemory}![][]const u8 {
    var names: std.ArrayListUnmanaged([]const u8) = .empty;
    var it = doc.clusters.iterator();
    while (it.next()) |e| try names.append(alloc, e.key_ptr.*);
    std.sort.heap([]const u8, names.items, {}, struct {
        fn lt(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.order(u8, a, b) == .lt;
        }
    }.lt);
    return names.items;
}

pub fn requestedTarget(env: *std.process.Environ.Map, target: ?[]const u8) ?[]const u8 {
    if (target) |t| return t;
    if (env.get("KITE_TARGET")) |t| {
        if (t.len > 0) return t;
    }
    return null;
}

/// The cluster name chosen by @NAME, then $KITE_TARGET, then the stored
/// current cluster, then the file's `default:`.
fn selectTarget(env: *std.process.Environ.Map, doc: ?Doc, overrides: Overrides) ?[]const u8 {
    if (requestedTarget(env, overrides.target)) |t| return t;
    if (overrides.current) |t| return t;
    if (doc) |d| return d.default_target;
    return null;
}

/// Path of the file storing the current cluster name:
/// $XDG_CONFIG_HOME/kite/current, else ~/.config/kite/current.
pub fn currentClusterPath(alloc: std.mem.Allocator, env: *std.process.Environ.Map) ![]const u8 {
    if (env.get("XDG_CONFIG_HOME")) |xdg| {
        if (xdg.len > 0) return std.fmt.allocPrint(alloc, "{s}/kite/current", .{xdg});
    }
    if (env.get("HOME")) |home| {
        if (home.len > 0) return std.fmt.allocPrint(alloc, "{s}/.config/kite/current", .{home});
    }
    return error.NoHomeDirectory;
}

/// The stored current cluster name, or null when the file is missing,
/// empty, or unreadable.
pub fn readCurrentCluster(io: std.Io, alloc: std.mem.Allocator, env: *std.process.Environ.Map) ?[]const u8 {
    const path = currentClusterPath(alloc, env) catch return null;
    const text = std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(1 << 16)) catch return null;
    const name = std.mem.trim(u8, text, " \t\r\n");
    return if (name.len == 0) null else name;
}

/// Store the current cluster name (one line); creates the config dir.
pub fn writeCurrentCluster(io: std.Io, alloc: std.mem.Allocator, env: *std.process.Environ.Map, name: []const u8) !void {
    const path = try currentClusterPath(alloc, env);
    if (std.fs.path.dirname(path)) |dir|
        std.Io.Dir.cwd().createDirPath(io, dir) catch {};
    const contents = try std.fmt.allocPrint(alloc, "{s}\n", .{name});
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = contents });
}

/// The stored current cluster when it names a cluster the loaded doc
/// defines; warns and returns null when it does not. Only @NAME and
/// $KITE_TARGET are hard errors; a stale current name is ignored.
fn validatedCurrent(io: std.Io, alloc: std.mem.Allocator, env: *std.process.Environ.Map, doc: ?Doc, source: *Source) ?[]const u8 {
    const name = readCurrentCluster(io, alloc, env) orelse return null;
    const d = doc orelse return null;
    if (!d.clusters.contains(name)) {
        warn("current cluster '{f}' is not defined in {f}; ignoring (kite cluster set)", .{ term.escaped(name), term.escaped(source.file.?) });
        return null;
    }
    return name;
}

pub fn validTargetName(name: []const u8) bool {
    if (name.len == 0) return false;
    for (name) |c| {
        if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return false;
    }
    return true;
}

/// Pure core of `load`: resolve Config from a normalized document,
/// the environment map, and overrides. `doc` is null when no file was
/// found. Value precedence, highest first: flags, the selected cluster's
/// keys, environment, shared/base file keys, defaults. A cluster is
/// chosen by @NAME, then $KITE_TARGET, then the file's `default`.
pub fn applyProps(
    alloc: std.mem.Allocator,
    env: *std.process.Environ.Map,
    doc: ?Doc,
    overrides: Overrides,
    source: *Source,
) LoadError!Config {
    var cfg: Config = .{ .bootstrap_servers = &.{} };

    if (doc) |d| source.targets = try sortedClusterNames(alloc, d);

    const selected = selectTarget(env, doc, overrides);
    source.target = selected;
    if (selected != null and doc == null) return error.TargetWithoutFile;
    const target = if (selected) |name| doc.?.clusters.get(name) orelse return error.UnknownTarget else null;

    if (doc) |*d| {
        var it = d.base.iterator();
        while (it.next()) |e| {
            const key = e.key_ptr.*;
            if (overrides.bootstrap != null and std.mem.eql(u8, key, "bootstrap.servers")) continue;
            // Strict security settings reject invalid values. For tuning keys,
            // retain the shared value if the cluster's override is ignored.
            if (target != null and target.?.contains(key) and
                (std.mem.eql(u8, key, "security.protocol") or std.mem.eql(u8, key, "sasl.mechanism"))) continue;
            if (overriddenByEnv(env, key)) continue;
            try applyKey(&cfg, alloc, source, .file, key, e.value_ptr.*);
        }
    }

    for (env_keys) |pair| {
        if (overrides.bootstrap != null and std.mem.eql(u8, pair[1], "bootstrap.servers")) continue;
        if (target != null and target.?.contains(pair[1])) continue;
        const val = env.get(pair[0]) orelse continue;
        if (val.len == 0) continue;
        source.env = true;
        try applyKey(&cfg, alloc, source, .env, pair[1], val);
    }

    // The selected cluster's keys override ambient env vars: a named
    // cluster is a complete definition, so e.g. BOOTSTRAP_SERVERS must
    // not silently redirect `@prod`, but env still fills keys
    // the cluster omits.
    if (target) |props| {
        var it = props.iterator();
        while (it.next()) |e| {
            const key = e.key_ptr.*;
            if (overrides.bootstrap != null and std.mem.eql(u8, key, "bootstrap.servers")) continue;
            try applyKey(&cfg, alloc, source, .target, key, e.value_ptr.*);
        }
    }

    if (overrides.bootstrap) |b| {
        source.flags = true;
        try applyKey(&cfg, alloc, source, .flag, "bootstrap.servers", b);
    }

    if (cfg.bootstrap_servers.len == 0) {
        if (source.file == null) return error.ConfigNotFound;
        return error.MissingBootstrapServers;
    }

    switch (cfg.security_protocol) {
        .sasl_ssl, .sasl_plaintext => {
            if (cfg.sasl_mechanism == null) return error.MissingSaslMechanism;
        },
        else => {},
    }
    if (cfg.sasl_mechanism) |mechanism| switch (mechanism) {
        .plain, .scram_sha_256, .scram_sha_512 => if (cfg.sasl_username == null or cfg.sasl_password == null)
            return error.MissingSaslCredentials,
        .oauthbearer => {
            const token = cfg.sasl_oauthbearer_token orelse return error.MissingSaslOauthBearerToken;
            if (token.len == 0) return error.MissingSaslOauthBearerToken;
        },
    };
    if (cfg.ssl_keystore_key != null and cfg.ssl_keystore_location == null)
        return error.MissingSslKeystoreLocation;
    if (cfg.enable_idempotence and cfg.acks != .all) {
        warn("acks requires enable.idempotence=false; using acks=all", .{});
        cfg.acks = .all;
        source.origins.set(.acks, .default);
    }
    const min_delivery = @min(cfg.linger_ms +| cfg.request_timeout_ms, max_ms);
    if (cfg.delivery_timeout_ms < min_delivery) {
        if (source.origins.get(.delivery_timeout_ms) != .default)
            warn("delivery.timeout.ms is below linger.ms + request.timeout.ms; using {d}", .{min_delivery});
        cfg.delivery_timeout_ms = min_delivery;
    }
    return cfg;
}

/// Warn when a config file that supplied a secret is readable by
/// group/other users.
fn warnIfLoosePerms(io: std.Io, path: []const u8) void {
    const stat = std.Io.Dir.cwd().statFile(io, path, .{}) catch return;
    if (stat.permissions.toMode() & 0o077 != 0)
        warn("{f} is readable by other users; run chmod 600 {f}", .{ term.escaped(path), term.escaped(path) });
}

fn applyKey(cfg: *Config, alloc: std.mem.Allocator, source: *Source, origin: Origin, key: []const u8, val: []const u8) LoadError!void {
    const k = keyFromName(key) orelse {
        warn("unknown config key '{f}' ignored", .{term.escaped(key)});
        return;
    };
    switch (k) {
        .bootstrap_servers => {
            var servers: std.ArrayListUnmanaged([]const u8) = .empty;
            var sit = std.mem.splitScalar(u8, val, ',');
            while (sit.next()) |s| {
                const sv = std.mem.trim(u8, s, " \t");
                if (sv.len == 0) continue;
                if (std.mem.lastIndexOfScalar(u8, sv, ':') == null)
                    warn("bootstrap.servers entry '{f}' lacks a port; using 9092", .{term.escaped(sv)});
                try servers.append(alloc, sv);
            }
            cfg.bootstrap_servers = servers.items;
        },
        .security_protocol => {
            const v = try lower(alloc, val);
            cfg.security_protocol = std.meta.stringToEnum(SecurityProtocol, v) orelse
                return error.InvalidSecurityProtocol;
        },
        .sasl_mechanism => cfg.sasl_mechanism = mechFromString(val) orelse
            return error.InvalidSaslMechanism,
        .sasl_username => cfg.sasl_username = val,
        .sasl_password => cfg.sasl_password = val,
        .sasl_oauthbearer_token => cfg.sasl_oauthbearer_token = val,
        .ssl_truststore_location => cfg.ssl_truststore_location = val,
        .ssl_keystore_location => cfg.ssl_keystore_location = val,
        .ssl_keystore_key => cfg.ssl_keystore_key = val,
        .client_rack => cfg.client_rack = val,
        .linger_ms => cfg.linger_ms = std.fmt.parseInt(u64, val, 10) catch {
            warn("invalid linger.ms '{f}' ignored", .{term.escaped(val)});
            return;
        },
        .batch_size => cfg.batch_size = std.fmt.parseInt(usize, val, 10) catch {
            warn("invalid batch.size '{f}' ignored", .{term.escaped(val)});
            return;
        },
        .compression_type => {
            const v = try lower(alloc, val);
            cfg.compression_type = std.meta.stringToEnum(compress.Codec, v) orelse {
                warn("invalid compression.type '{f}' ignored", .{term.escaped(val)});
                return;
            };
        },
        .fetch_max_bytes => {
            const parsed = std.fmt.parseInt(usize, val, 10) catch {
                warn("invalid fetch.max.bytes '{f}' ignored", .{term.escaped(val)});
                return;
            };
            if (parsed == 0) {
                warn("invalid fetch.max.bytes '{f}' ignored", .{term.escaped(val)});
                return;
            }
            if (parsed > max_fetch_bytes) {
                warn("fetch.max.bytes '{f}' exceeds maximum {d}; ignored", .{ term.escaped(val), max_fetch_bytes });
                return;
            }
            cfg.fetch_max_bytes = parsed;
        },
        .fetch_max_wait_ms => {
            cfg.fetch_max_wait_ms = std.fmt.parseInt(u64, val, 10) catch {
                warn("invalid fetch.max.wait.ms '{f}' ignored", .{term.escaped(val)});
                return;
            };
            if (cfg.fetch_max_wait_ms >= 15_000) {
                warn("fetch.max.wait.ms '{f}' is too close to socket timeout; using default", .{term.escaped(val)});
                cfg.fetch_max_wait_ms = 500;
            }
        },
        .group_protocol => cfg.group_protocol = std.meta.stringToEnum(GroupProtocol, val) orelse {
            warn("invalid group.protocol '{f}' ignored (want consumer or classic)", .{term.escaped(val)});
            return;
        },
        .group_instance_id => {
            if (val.len == 0) {
                warn("empty group.instance.id ignored", .{});
                return;
            }
            cfg.group_instance_id = try alloc.dupe(u8, val);
        },
        .enable_idempotence => if (std.ascii.eqlIgnoreCase(val, "true")) {
            cfg.enable_idempotence = true;
        } else if (std.ascii.eqlIgnoreCase(val, "false")) {
            cfg.enable_idempotence = false;
        } else {
            warn("invalid enable.idempotence '{f}' ignored", .{term.escaped(val)});
            return;
        },
        .allow_auto_create_topics => if (std.ascii.eqlIgnoreCase(val, "true")) {
            cfg.allow_auto_create_topics = true;
        } else if (std.ascii.eqlIgnoreCase(val, "false")) {
            cfg.allow_auto_create_topics = false;
        } else {
            warn("invalid allow.auto.create.topics '{f}' ignored", .{term.escaped(val)});
            return;
        },
        .transaction_timeout_ms => {
            const parsed = std.fmt.parseInt(i32, val, 10) catch {
                warn("invalid transaction.timeout.ms '{f}' ignored", .{term.escaped(val)});
                return;
            };
            if (parsed <= 0) {
                warn("invalid transaction.timeout.ms '{f}' ignored", .{term.escaped(val)});
                return;
            }
            cfg.transaction_timeout_ms = parsed;
        },
        .client_id => {
            if (val.len > std.math.maxInt(i16)) {
                warn("invalid client.id (too long) ignored", .{});
                return;
            }
            cfg.client_id = val;
        },
        .acks => cfg.acks = if (std.ascii.eqlIgnoreCase(val, "all") or std.mem.eql(u8, val, "-1"))
            .all
        else if (std.mem.eql(u8, val, "0"))
            .none
        else if (std.mem.eql(u8, val, "1"))
            .leader
        else {
            warn("invalid acks '{f}' ignored", .{term.escaped(val)});
            return;
        },
        .max_partition_fetch_bytes => cfg.max_partition_fetch_bytes = parseBounded(key, val, 1, std.math.maxInt(i32)) orelse return,
        .auto_commit_interval_ms => cfg.auto_commit_interval_ms = parseBounded(key, val, 0, max_ms) orelse return,
        .request_timeout_ms => cfg.request_timeout_ms = parseBounded(key, val, 1, max_ms) orelse return,
        .delivery_timeout_ms => cfg.delivery_timeout_ms = parseBounded(key, val, 0, max_ms) orelse return,
        .retry_backoff_ms => cfg.retry_backoff_ms = parseBounded(key, val, 0, max_ms) orelse return,
        .retry_backoff_max_ms => cfg.retry_backoff_max_ms = parseBounded(key, val, 0, max_ms) orelse return,
    }
    source.origins.set(k, origin);
}

fn parseBounded(key: []const u8, val: []const u8, min: u64, max: u64) ?u64 {
    const parsed = std.fmt.parseInt(u64, val, 10) catch null;
    if (parsed) |v| if (v >= min and v <= max) return v;
    warn("invalid {f} '{f}' ignored", .{ term.escaped(key), term.escaped(val) });
    return null;
}

fn lower(alloc: std.mem.Allocator, s: []const u8) ![]u8 {
    const out = try alloc.alloc(u8, s.len);
    return std.ascii.lowerString(out, s);
}

fn mechFromString(s: []const u8) ?SaslMechanism {
    if (std.ascii.eqlIgnoreCase(s, "PLAIN")) return .plain;
    if (std.ascii.eqlIgnoreCase(s, "SCRAM-SHA-256")) return .scram_sha_256;
    if (std.ascii.eqlIgnoreCase(s, "SCRAM-SHA-512")) return .scram_sha_512;
    if (std.ascii.eqlIgnoreCase(s, "OAUTHBEARER")) return .oauthbearer;
    return null;
}

pub fn mechName(m: SaslMechanism) []const u8 {
    return switch (m) {
        .plain => "PLAIN",
        .scram_sha_256 => "SCRAM-SHA-256",
        .scram_sha_512 => "SCRAM-SHA-512",
        .oauthbearer => "OAUTHBEARER",
    };
}

test "parse handles comments, blanks, whitespace, duplicates, missing =" {
    const gpa = std.testing.allocator;
    const text =
        "# comment\n" ++
        "! bang comment\n" ++
        "\n" ++
        "  a = 1  \n" ++
        "b=2\n" ++
        "a = last-wins\n" ++
        "no-equals-here\n" ++
        "  spaced.key = spaced value \n";
    var m = try parse(gpa, text);
    defer m.deinit();
    try std.testing.expectEqualStrings("last-wins", m.get("a").?);
    try std.testing.expectEqualStrings("2", m.get("b").?);
    try std.testing.expectEqualStrings("spaced value", m.get("spaced.key").?);
    try std.testing.expect(m.get("no-equals-here") == null);
}

test "parse empty file" {
    var m = try parse(std.testing.allocator, "");
    defer m.deinit();
    try std.testing.expectEqual(@as(usize, 0), m.count());
}

test "later applyKey calls override earlier values" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var cfg: Config = .{ .bootstrap_servers = &.{} };
    var src: Source = .{};
    try applyKey(&cfg, arena.allocator(), &src, .file, "bootstrap.servers", "a:1, b:2");
    try std.testing.expectEqual(@as(usize, 2), cfg.bootstrap_servers.len);
    try std.testing.expectEqual(Origin.file, src.origins.get(.bootstrap_servers));
    try applyKey(&cfg, arena.allocator(), &src, .file, "bootstrap.servers", "c:3");
    try std.testing.expectEqual(@as(usize, 1), cfg.bootstrap_servers.len);
    try std.testing.expectEqualStrings("c:3", cfg.bootstrap_servers[0]);
    try applyKey(&cfg, arena.allocator(), &src, .file, "security.protocol", "SASL_SSL");
    try std.testing.expectEqual(SecurityProtocol.sasl_ssl, cfg.security_protocol);
    try std.testing.expectError(error.InvalidSaslMechanism, applyKey(&cfg, arena.allocator(), &src, .file, "sasl.mechanism", "nope"));
    try std.testing.expectEqual(Origin.default, src.origins.get(.sasl_mechanism));
}

fn testEnv(alloc: std.mem.Allocator, pairs: []const [2][]const u8) !std.process.Environ.Map {
    var env = std.process.Environ.Map.init(alloc);
    for (pairs) |pair| try env.put(pair[0], pair[1]);
    return env;
}

/// Build a Doc from properties-text fragments: `base` for the flat map and
/// name/text pairs for clusters (parsed with the same props parser).
fn testDoc(
    alloc: std.mem.Allocator,
    base_text: []const u8,
    default_target: ?[]const u8,
    clusters: []const [2][]const u8,
) !Doc {
    var doc: Doc = .{ .base = try parse(alloc, base_text), .default_target = default_target };
    for (clusters) |pair| {
        const gop = try doc.clusters.getOrPut(alloc, pair[0]);
        gop.value_ptr.* = try parse(alloc, pair[1]);
    }
    return doc;
}

test "applyProps: default cluster selects its keys" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const gpa = arena.allocator();
    const doc = try testDoc(gpa, "linger.ms=20\nbootstrap.servers=base:1\n", "dev", &.{
        .{ "dev", "bootstrap.servers=dev:2\n" },
        .{ "prod", "bootstrap.servers=prod:3\nsecurity.protocol=SASL_SSL\nsasl.mechanism=PLAIN\nsasl.username=u\nsasl.password=p\n" },
    });
    var env = try testEnv(alloc, &.{});
    defer env.deinit();
    var src: Source = .{};
    const cfg = try applyProps(gpa, &env, doc, .{}, &src);
    try std.testing.expectEqualStrings("dev:2", cfg.bootstrap_servers[0]);
    try std.testing.expectEqual(Origin.target, src.origins.get(.bootstrap_servers));
    try std.testing.expectEqualStrings("dev", src.target.?);
    try std.testing.expectEqualStrings("dev", src.targets[0]);
    try std.testing.expectEqualStrings("prod", src.targets[1]);
    try std.testing.expectEqual(@as(usize, 2), src.targets.len);
    // Shared defaults still apply for anything the cluster does not set.
    try std.testing.expectEqual(@as(u64, 20), cfg.linger_ms);
}

test "applyProps: override.target beats file default and env, env fills gaps" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const gpa = arena.allocator();
    const doc = try testDoc(gpa, "sasl.mechanism=invalid\nfetch.max.bytes=4096\n", "dev", &.{
        .{ "dev", "bootstrap.servers=dev:2\n" },
        .{ "prod", "bootstrap.servers=prod:3\nsecurity.protocol=SASL_SSL\nsasl.mechanism=PLAIN\nsasl.username=u\nfetch.max.bytes=0\n" },
    });
    var env = try testEnv(alloc, &.{
        .{ "BOOTSTRAP_SERVERS", "env:9" },
        .{ "SASL_PASSWORD", "from-env" },
        .{ "SECURITY_PROTOCOL", "invalid" },
    });
    defer env.deinit();
    var src: Source = .{};
    const cfg = try applyProps(gpa, &env, doc, .{ .target = "prod" }, &src);
    try std.testing.expectEqualStrings("prod:3", cfg.bootstrap_servers[0]);
    try std.testing.expectEqual(Origin.target, src.origins.get(.bootstrap_servers));
    try std.testing.expectEqualStrings("from-env", cfg.sasl_password.?);
    try std.testing.expectEqual(Origin.env, src.origins.get(.sasl_password));
    try std.testing.expectEqual(SecurityProtocol.sasl_ssl, cfg.security_protocol);
    try std.testing.expectEqual(@as(usize, 4096), cfg.fetch_max_bytes);
    try std.testing.expectEqual(Origin.file, src.origins.get(.fetch_max_bytes));
    try std.testing.expectError(error.InvalidSaslMechanism, applyProps(gpa, &env, doc, .{ .target = "dev" }, &src));
}

test "applyProps: OAUTHBEARER accepts a token without username and password" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const base = "bootstrap.servers=broker:9093\nsecurity.protocol=SASL_SSL\nsasl.mechanism=oauthbearer\n";
    var env = try testEnv(alloc, &.{});
    defer env.deinit();
    var src: Source = .{};
    try std.testing.expectError(error.MissingSaslOauthBearerToken, applyProps(alloc, &env, .{ .base = try parse(alloc, base) }, .{}, &src));
    const doc: Doc = .{ .base = try parse(alloc, base ++ "sasl.oauthbearer.token=file-token\n") };
    const file_cfg = try applyProps(alloc, &env, doc, .{}, &src);
    try std.testing.expectEqual(SaslMechanism.oauthbearer, file_cfg.sasl_mechanism.?);
    try std.testing.expectEqualStrings("OAUTHBEARER", mechName(file_cfg.sasl_mechanism.?));
    try std.testing.expectEqualStrings("file-token", file_cfg.sasl_oauthbearer_token.?);
    try std.testing.expectEqual(Origin.file, src.origins.get(.sasl_oauthbearer_token));

    try env.put("SASL_OAUTHBEARER_TOKEN", "env-token");
    const env_cfg = try applyProps(alloc, &env, doc, .{}, &src);
    try std.testing.expectEqualStrings("env-token", env_cfg.sasl_oauthbearer_token.?);
    try std.testing.expectEqual(Origin.env, src.origins.get(.sasl_oauthbearer_token));
    try std.testing.expect(isSecret(.sasl_oauthbearer_token));
    try std.testing.expectEqualStrings("********", try valueString(&env_cfg, alloc, .sasl_oauthbearer_token));
    try std.testing.expectEqualStrings("", try valueString(&.{ .bootstrap_servers = &.{} }, alloc, .sasl_oauthbearer_token));
}

test "applyProps: mTLS paths are optional and may come from config and environment" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const base = "bootstrap.servers=broker:9093\nsecurity.protocol=SSL\n";
    var env = try testEnv(alloc, &.{});
    defer env.deinit();
    var src: Source = .{};
    const doc: Doc = .{ .base = try parse(alloc, base ++ "ssl.keystore.location=chain.pem\n") };
    var cfg = try applyProps(alloc, &env, doc, .{}, &src);
    try std.testing.expectEqualStrings("chain.pem", cfg.ssl_keystore_location.?);
    try std.testing.expectEqual(null, cfg.ssl_keystore_key);
    try env.put("SSL_KEYSTORE_KEY", "key.pem");
    try std.testing.expectError(error.MissingSslKeystoreLocation, applyProps(alloc, &env, .{ .base = try parse(alloc, base) }, .{}, &src));
    try env.put("SSL_KEYSTORE_LOCATION", "env-chain.pem");
    cfg = try applyProps(alloc, &env, doc, .{}, &src);
    try std.testing.expectEqualStrings("env-chain.pem", cfg.ssl_keystore_location.?);
    try std.testing.expectEqualStrings("key.pem", try valueString(&cfg, alloc, .ssl_keystore_key));
    try std.testing.expect(!isSecret(.ssl_keystore_key));
}

test "applyProps: unknown and missing targets" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const gpa = arena.allocator();
    const doc = try testDoc(gpa, "bootstrap.servers=b:1\n", null, &.{
        .{ "dev", "bootstrap.servers=d:2\n" },
    });
    var env = try testEnv(alloc, &.{});
    defer env.deinit();
    var src: Source = .{};
    try std.testing.expectError(error.UnknownTarget, applyProps(gpa, &env, doc, .{ .target = "nope" }, &src));
    const plain = try testDoc(gpa, "bootstrap.servers=b:1\n", null, &.{});
    var src2: Source = .{};
    try std.testing.expectError(error.UnknownTarget, applyProps(gpa, &env, plain, .{ .target = "dev" }, &src2));
    var src3: Source = .{};
    try std.testing.expectError(error.TargetWithoutFile, applyProps(gpa, &env, null, .{ .target = "dev" }, &src3));
}

test "applyProps: no target selected behaves like before" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const gpa = arena.allocator();
    const doc = try testDoc(gpa, "bootstrap.servers=b:1\nlinger.ms=30\n", null, &.{});
    var env = try testEnv(alloc, &.{});
    defer env.deinit();
    var src: Source = .{};
    const cfg = try applyProps(gpa, &env, doc, .{}, &src);
    try std.testing.expect(src.target == null);
    try std.testing.expectEqual(@as(usize, 0), src.targets.len);
    try std.testing.expectEqualStrings("b:1", cfg.bootstrap_servers[0]);
    try std.testing.expectEqual(Origin.file, src.origins.get(.bootstrap_servers));
    try std.testing.expectEqual(@as(u64, 30), cfg.linger_ms);
}

test "applyProps: current cluster beats default, env and @NAME beat it" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const gpa = arena.allocator();
    const doc = try testDoc(gpa, "", "dev", &.{
        .{ "dev", "bootstrap.servers=dev:2\n" },
        .{ "prod", "bootstrap.servers=prod:3\n" },
        .{ "staging", "bootstrap.servers=staging:4\n" },
    });
    // current beats the file's `default:`.
    var env = try testEnv(alloc, &.{});
    defer env.deinit();
    var src: Source = .{};
    const cfg = try applyProps(gpa, &env, doc, .{ .current = "staging" }, &src);
    try std.testing.expectEqualStrings("staging:4", cfg.bootstrap_servers[0]);
    try std.testing.expectEqualStrings("staging", src.target.?);
    // KITE_TARGET beats the stored current cluster.
    var env2 = try testEnv(alloc, &.{
        .{ "KITE_TARGET", "prod" },
    });
    defer env2.deinit();
    var src2: Source = .{};
    const cfg2 = try applyProps(gpa, &env2, doc, .{ .current = "staging" }, &src2);
    try std.testing.expectEqualStrings("prod:3", cfg2.bootstrap_servers[0]);
    try std.testing.expectEqualStrings("prod", src2.target.?);
    // @NAME beats everything.
    var src3: Source = .{};
    const cfg3 = try applyProps(gpa, &env2, doc, .{ .current = "staging", .target = "dev" }, &src3);
    try std.testing.expectEqualStrings("dev:2", cfg3.bootstrap_servers[0]);
    try std.testing.expectEqualStrings("dev", src3.target.?);
}

test "applyProps: -b flag still beats the cluster" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const gpa = arena.allocator();
    const doc = try testDoc(gpa, "", null, &.{
        .{ "dev", "bootstrap.servers=d:2\n" },
    });
    var env = try testEnv(alloc, &.{});
    defer env.deinit();
    var src: Source = .{};
    const cfg = try applyProps(gpa, &env, doc, .{ .target = "dev", .bootstrap = "flag:9" }, &src);
    try std.testing.expectEqualStrings("flag:9", cfg.bootstrap_servers[0]);
    try std.testing.expectEqual(Origin.flag, src.origins.get(.bootstrap_servers));
    try std.testing.expectEqualStrings("dev", src.target.?);
}

test "docFromYaml maps clusters and defaults" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const gpa = arena.allocator();
    var diag: yaml.Diag = .{};
    const doc = try docFromYaml(gpa, "default: dev\n" ++
        "defaults:\n" ++
        "  linger.ms: 20\n" ++
        "clusters:\n" ++
        "  dev:\n" ++
        "    bootstrap.servers: dev:2\n" ++
        "  prod:\n" ++
        "    bootstrap.servers: prod:3\n", &diag);
    try std.testing.expectEqualStrings("dev", doc.default_target.?);
    try std.testing.expectEqualStrings("20", doc.base.get("linger.ms").?);
    try std.testing.expectEqualStrings("dev:2", doc.clusters.get("dev").?.get("bootstrap.servers").?);
    try std.testing.expectEqualStrings("prod:3", doc.clusters.get("prod").?.get("bootstrap.servers").?);
    var diag2: yaml.Diag = .{};
    try std.testing.expectError(error.Syntax, docFromYaml(gpa, "clusters\n", &diag2));
}

test "origins track the highest-precedence writer" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var cfg: Config = .{ .bootstrap_servers = &.{} };
    var src: Source = .{};
    try applyKey(&cfg, arena.allocator(), &src, .file, "sasl.username", "from-file");
    try applyKey(&cfg, arena.allocator(), &src, .env, "sasl.username", "from-env");
    try std.testing.expectEqual(Origin.env, src.origins.get(.sasl_username));
    try std.testing.expectEqualStrings("from-env", cfg.sasl_username.?);
    try applyKey(&cfg, arena.allocator(), &src, .flag, "bootstrap.servers", "h:1");
    try std.testing.expectEqual(Origin.flag, src.origins.get(.bootstrap_servers));
}

test "group config defaults to consumer and accepts static classic membership" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cfg: Config = .{ .bootstrap_servers = &.{} };
    var source: Source = .{};
    try std.testing.expectEqual(GroupProtocol.consumer, cfg.group_protocol);
    try std.testing.expectEqual(@as(?[]const u8, null), cfg.group_instance_id);
    try applyKey(&cfg, a, &source, .file, "group.protocol", "classic");
    try applyKey(&cfg, a, &source, .file, "group.instance.id", "worker-1");
    try applyKey(&cfg, a, &source, .env, "group.protocol", "invalid");
    try applyKey(&cfg, a, &source, .env, "group.instance.id", "");
    try std.testing.expectEqualStrings("classic", try valueString(&cfg, a, .group_protocol));
    try std.testing.expectEqualStrings("worker-1", try valueString(&cfg, a, .group_instance_id));
    try std.testing.expectEqual(Origin.file, source.origins.get(.group_protocol));
}

test "allow.auto.create.topics defaults to true and tracks valid overrides" {
    const alloc = std.testing.allocator;
    var cfg: Config = .{ .bootstrap_servers = &.{} };
    var src: Source = .{};
    const key: Key = .allow_auto_create_topics;
    const name = "allow.auto.create.topics";
    try std.testing.expect(cfg.allow_auto_create_topics);
    try std.testing.expectEqualStrings("true", try valueString(&cfg, alloc, key));
    try std.testing.expectEqual(Origin.default, src.origins.get(key));

    try applyKey(&cfg, alloc, &src, .file, name, "false");
    try std.testing.expect(!cfg.allow_auto_create_topics);
    try std.testing.expectEqualStrings("false", try valueString(&cfg, alloc, key));
    try std.testing.expectEqual(Origin.file, src.origins.get(key));

    try applyKey(&cfg, alloc, &src, .target, name, "invalid");
    try std.testing.expect(!cfg.allow_auto_create_topics);
    try std.testing.expectEqual(Origin.file, src.origins.get(key));

    try applyKey(&cfg, alloc, &src, .target, name, "TRUE");
    try std.testing.expect(cfg.allow_auto_create_topics);
    try std.testing.expectEqualStrings("true", try valueString(&cfg, alloc, key));
    try std.testing.expectEqual(Origin.target, src.origins.get(key));
}

test "transaction.timeout.ms parses positive ints and ignores invalid values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var cfg: Config = .{ .bootstrap_servers = &.{} };
    var src: Source = .{};
    try std.testing.expectEqual(@as(i32, 60_000), cfg.transaction_timeout_ms);
    try applyKey(&cfg, arena.allocator(), &src, .file, "transaction.timeout.ms", "15000");
    try std.testing.expectEqual(@as(i32, 15_000), cfg.transaction_timeout_ms);
    try std.testing.expectEqual(Origin.file, src.origins.get(.transaction_timeout_ms));
    try applyKey(&cfg, arena.allocator(), &src, .file, "transaction.timeout.ms", "0");
    try std.testing.expectEqual(@as(i32, 15_000), cfg.transaction_timeout_ms);
    try applyKey(&cfg, arena.allocator(), &src, .file, "transaction.timeout.ms", "-5");
    try std.testing.expectEqual(@as(i32, 15_000), cfg.transaction_timeout_ms);
}

test "compression.type parses every codec and ignores invalid values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cfg: Config = .{ .bootstrap_servers = &.{} };
    var src: Source = .{};
    try applyKey(&cfg, a, &src, .file, "compression.type", "brotli");
    try std.testing.expectEqual(compress.Codec.none, cfg.compression_type);
    try std.testing.expectEqual(Origin.default, src.origins.get(.compression_type));
    for (std.enums.values(compress.Codec)) |codec| {
        try applyKey(&cfg, a, &src, .file, "compression.type", @tagName(codec));
        try std.testing.expectEqual(codec, cfg.compression_type);
        try std.testing.expectEqualStrings(@tagName(codec), try valueString(&cfg, a, .compression_type));
    }
    try applyKey(&cfg, a, &src, .file, "compression.type", "LZ4");
    try std.testing.expectEqual(compress.Codec.lz4, cfg.compression_type);
}

test "client.rack is an optional string config key" {
    const alloc = std.testing.allocator;
    var cfg: Config = .{ .bootstrap_servers = &.{} };
    var src: Source = .{};
    try std.testing.expectEqualStrings("", cfg.client_rack);
    try applyKey(&cfg, alloc, &src, .file, "client.rack", "west-1");
    try std.testing.expectEqualStrings("west-1", cfg.client_rack);
    try std.testing.expectEqual(Origin.file, src.origins.get(.client_rack));
    try applyKey(&cfg, alloc, &src, .target, "client.rack", "");
    try std.testing.expectEqualStrings("", cfg.client_rack);
}

test "fetch.max.bytes honors transport limit and rejects zero" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var cfg: Config = .{ .bootstrap_servers = &.{} };
    var src: Source = .{};
    try std.testing.expectEqual(@as(usize, 50 << 20), cfg.fetch_max_bytes);
    try applyKey(&cfg, arena.allocator(), &src, .file, "fetch.max.bytes", "33554432");
    try std.testing.expectEqual(@as(usize, 32 << 20), cfg.fetch_max_bytes);
    try std.testing.expectEqual(Origin.file, src.origins.get(.fetch_max_bytes));
    try applyKey(&cfg, arena.allocator(), &src, .env, "fetch.max.bytes", "0");
    try std.testing.expectEqual(@as(usize, 32 << 20), cfg.fetch_max_bytes);
    try std.testing.expectEqual(Origin.file, src.origins.get(.fetch_max_bytes));
    const over = try std.fmt.allocPrint(arena.allocator(), "{d}", .{max_fetch_bytes + 1});
    try applyKey(&cfg, arena.allocator(), &src, .env, "fetch.max.bytes", over);
    try std.testing.expectEqual(@as(usize, 32 << 20), cfg.fetch_max_bytes);
    try std.testing.expectEqual(Origin.file, src.origins.get(.fetch_max_bytes));
    const at_limit = try std.fmt.allocPrint(arena.allocator(), "{d}", .{max_fetch_bytes});
    try applyKey(&cfg, arena.allocator(), &src, .env, "fetch.max.bytes", at_limit);
    try std.testing.expectEqual(max_fetch_bytes, cfg.fetch_max_bytes);
    try std.testing.expectEqual(Origin.env, src.origins.get(.fetch_max_bytes));
}

test "client defaults and their keys" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try testEnv(a, &.{});
    var src: Source = .{};
    var cfg = try applyProps(a, &env, try testDoc(a, "bootstrap.servers=h:1\n", null, &.{}), .{}, &src);
    const defaults = [_]struct { Key, []const u8 }{
        .{ .client_id, "kite" },
        .{ .acks, "all" },
        .{ .max_partition_fetch_bytes, "1048576" },
        .{ .fetch_max_bytes, "52428800" },
        .{ .auto_commit_interval_ms, "5000" },
        .{ .request_timeout_ms, "30000" },
        .{ .delivery_timeout_ms, "120000" },
        .{ .retry_backoff_ms, "100" },
        .{ .retry_backoff_max_ms, "1000" },
    };
    for (defaults) |d| try std.testing.expectEqualStrings(d[1], try valueString(&cfg, a, d[0]));
    for (defaults) |d| {
        const name = key_names.get(d[0]);
        const value = if (d[0] == .client_id) "app" else if (d[0] == .acks) "1" else "7";
        try applyKey(&cfg, a, &src, .file, name, value);
        try std.testing.expectEqualStrings(value, try valueString(&cfg, a, d[0]));
        if (d[0] == .client_id) continue;
        try applyKey(&cfg, a, &src, .env, name, "-2");
        try applyKey(&cfg, a, &src, .env, name, "2147483648");
        try std.testing.expectEqualStrings(value, try valueString(&cfg, a, d[0]));
        try std.testing.expectEqual(Origin.file, src.origins.get(d[0]));
    }
    try applyKey(&cfg, a, &src, .file, "acks", "-1");
    try std.testing.expectEqual(Acks.all, cfg.acks);
}

test "applyProps: acks needs idempotence off and delivery timeout covers a request" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var env = try testEnv(a, &.{});
    var src: Source = .{};
    const idempotent = try applyProps(a, &env, try testDoc(a, "bootstrap.servers=h:1\nacks=1\n", null, &.{}), .{}, &src);
    try std.testing.expectEqual(Acks.all, idempotent.acks);
    try std.testing.expectEqual(Origin.default, src.origins.get(.acks));
    const plain = try applyProps(a, &env, try testDoc(a, "bootstrap.servers=h:1\nacks=0\nenable.idempotence=false\n", null, &.{}), .{}, &src);
    try std.testing.expectEqual(Acks.none, plain.acks);
    const short = try applyProps(a, &env, try testDoc(a, "bootstrap.servers=h:1\ndelivery.timeout.ms=10\n", null, &.{}), .{}, &src);
    try std.testing.expectEqual(@as(u64, 30_050), short.delivery_timeout_ms);
}
