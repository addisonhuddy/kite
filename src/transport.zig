//! Framed request/response transport over TCP, optionally wrapped in TLS
//! via the Zig TLS client.

const std = @import("std");
const protocol = @import("protocol.zig");
const TlsClient = @import("tls_client.zig");
pub const TlsIdentity = @import("tls_identity.zig").Identity;

pub const TlsOptions = struct {
    ca: *std.crypto.Certificate.Bundle,
    identity: ?*const TlsIdentity = null,
};

pub const TransportError = error{
    ConnectFailed,
    ConnectionRefused,
    ConnectTimedOut,
    HostNotFound,
    TlsFailed,
    TlsHandshakeAuthFailed,
    TlsClientAuthFailed,
    IoFailed,
    IoTimedOut,
    WaitHookAborted,
    ResponseTooLarge,
    CorrelationMismatch,
    MalformedResponse,
    OutOfMemory,
};

const rbuf_len = TlsClient.min_buffer_len + 4096;
// Net send buffer: large enough to hold many TLS records so socket writes
// are amortized — ciphertext only reaches the wire on explicit flush.
const wbuf_len = 512 * 1024;
const tls_plain_len = 32 * 1024;
/// Maximum Kafka response frame size (128 MiB): large enough for oversized
/// Fetch responses while bounding allocation against corrupt length prefixes.
pub const max_response_len: usize = 128 << 20;

pub const WaitHook = struct {
    ctx: *anyopaque,
    io: std.Io,
    next_due: *const fn (*anyopaque) ?std.Io.Timestamp,
    tick: *const fn (*anyopaque) bool,
    watch_fd: ?*const fn (*anyopaque) ?std.posix.socket_t = null,
};

const SocketReader = struct {
    interface: std.Io.Reader,
    fd: std.posix.socket_t,
    err: ?TransportError = null,
    cancellation: ?struct {
        stop: ?*const std.atomic.Value(bool),
        deadline: std.Io.Timestamp,
        io: std.Io,
    } = null,
    wait_hook: ?WaitHook = null,
    poll_nonblock: bool = false,
    poll_would_block: bool = false,

    fn readVec(r: *std.Io.Reader, data: [][]u8) std.Io.Reader.Error!usize {
        const self: *SocketReader = @alignCast(@fieldParentPtr("interface", r));
        var buffers: [16][]u8 = undefined;
        const nbufs, const data_size = try r.writableVector(&buffers, data);
        std.debug.assert(nbufs != 0 and buffers[0].len != 0);
        while (true) {
            if (self.poll_nonblock) {
                var fds = [_]std.posix.pollfd{.{ .fd = self.fd, .events = std.posix.POLL.IN, .revents = 0 }};
                const rc = std.posix.poll(&fds, 0) catch {
                    self.err = error.IoFailed;
                    return error.ReadFailed;
                };
                if (rc == 0) {
                    self.poll_would_block = true;
                    return error.ReadFailed;
                }
                const n = std.posix.system.read(self.fd, buffers[0].ptr, buffers[0].len);
                switch (std.posix.errno(n)) {
                    .SUCCESS => {
                        if (n == 0) return error.EndOfStream;
                        const size: usize = @intCast(n);
                        if (size > data_size) r.end += size - data_size;
                        return @min(size, data_size);
                    },
                    .INTR => continue,
                    .AGAIN, .TIMEDOUT => {
                        self.poll_would_block = true;
                        return error.ReadFailed;
                    },
                    else => {
                        self.err = error.IoFailed;
                        return error.ReadFailed;
                    },
                }
            }
            var poll_limit: ?u64 = null;
            var hook_due = false;
            var ready = false;
            if (self.cancellation) |cancel| {
                if (cancel.stop) |flag| if (flag.load(.acquire)) return error.ReadFailed;
                const remaining = std.Io.Timestamp.now(cancel.io, .awake).durationTo(cancel.deadline).toMilliseconds();
                if (remaining <= 0) {
                    if (self.wait_hook != null) {
                        var fds = [_]std.posix.pollfd{.{ .fd = self.fd, .events = std.posix.POLL.IN, .revents = 0 }};
                        if ((std.posix.poll(&fds, 0) catch 0) > 0) ready = true;
                    }
                    if (!ready) {
                        self.err = error.IoTimedOut;
                        return error.ReadFailed;
                    }
                } else {
                    poll_limit = @intCast(if (cancel.stop != null) @min(remaining, 50) else remaining);
                }
            }
            if (!ready) {
                var watched_fd: ?std.posix.socket_t = null;
                if (self.wait_hook) |hook| {
                    if (hook.watch_fd) |wf| watched_fd = wf(hook.ctx);
                    if (hook.next_due(hook.ctx)) |due| {
                        const until = std.Io.Timestamp.now(hook.io, .awake).durationTo(due).toMilliseconds();
                        if (until <= 0) {
                            hook_due = true;
                            poll_limit = 0;
                        } else {
                            const cap: u64 = @intCast(until);
                            poll_limit = if (poll_limit) |p| @min(p, cap) else cap;
                        }
                    }
                }
                if (watched_fd) |wfd| {
                    const timeout_ms: i32 = if (poll_limit) |ms| @intCast(@min(ms, std.math.maxInt(i32))) else -1;
                    var fds = [_]std.posix.pollfd{
                        .{ .fd = self.fd, .events = std.posix.POLL.IN, .revents = 0 },
                        .{ .fd = wfd, .events = std.posix.POLL.IN, .revents = 0 },
                    };
                    const rc = std.posix.poll(&fds, timeout_ms) catch return error.ReadFailed;
                    if (rc == 0) {
                        if (hook_due and self.wait_hook.?.tick(self.wait_hook.?.ctx)) {
                            self.err = error.WaitHookAborted;
                            return error.ReadFailed;
                        }
                        continue;
                    }
                    if (fds[1].revents != 0) {
                        if (self.wait_hook.?.tick(self.wait_hook.?.ctx)) {
                            self.err = error.WaitHookAborted;
                            return error.ReadFailed;
                        }
                        if (fds[0].revents == 0) continue;
                    }
                } else if (poll_limit) |ms| {
                    var fds = [_]std.posix.pollfd{.{ .fd = self.fd, .events = std.posix.POLL.IN, .revents = 0 }};
                    if ((std.posix.poll(&fds, @intCast(@min(ms, std.math.maxInt(i32)))) catch return error.ReadFailed) == 0) {
                        if (hook_due and self.wait_hook.?.tick(self.wait_hook.?.ctx)) {
                            self.err = error.WaitHookAborted;
                            return error.ReadFailed;
                        }
                        continue;
                    }
                }
            }
            const n = std.posix.system.read(self.fd, buffers[0].ptr, buffers[0].len);
            switch (std.posix.errno(n)) {
                .SUCCESS => {
                    if (n == 0) return error.EndOfStream;
                    const size: usize = @intCast(n);
                    if (size > data_size) r.end += size - data_size;
                    return @min(size, data_size);
                },
                .INTR => continue,
                .AGAIN, .TIMEDOUT => self.err = error.IoTimedOut,
                else => self.err = error.IoFailed,
            }
            return error.ReadFailed;
        }
    }

    fn stream(r: *std.Io.Reader, w: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
        var data = [_][]u8{limit.slice(try w.writableSliceGreedy(1))};
        const n = try readVec(r, &data);
        w.advance(n);
        return n;
    }
};

const SocketWriter = struct {
    interface: std.Io.Writer,
    fd: std.posix.socket_t,
    err: ?TransportError = null,

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *SocketWriter = @alignCast(@fieldParentPtr("interface", w));
        const bytes = bytes: {
            if (w.end != 0) break :bytes w.buffered();
            for (data[0 .. data.len - 1]) |part| if (part.len != 0) break :bytes part;
            break :bytes if (splat != 0) data[data.len - 1] else &.{};
        };
        if (bytes.len == 0) return 0;
        var iov = [_]std.posix.iovec_const{.{ .base = bytes.ptr, .len = bytes.len }};
        const msg: std.posix.msghdr_const = .{ .name = null, .namelen = 0, .iov = &iov, .iovlen = 1, .control = null, .controllen = 0, .flags = 0 };
        while (true) {
            const n = std.posix.system.sendmsg(self.fd, &msg, std.posix.MSG.NOSIGNAL);
            switch (std.posix.errno(n)) {
                .SUCCESS => {
                    if (n == 0) {
                        self.err = error.IoFailed;
                        return error.WriteFailed;
                    }
                    return w.consume(@intCast(n));
                },
                .INTR => continue,
                .AGAIN, .TIMEDOUT => self.err = error.IoTimedOut,
                else => self.err = error.IoFailed,
            }
            return error.WriteFailed;
        }
    }
};

pub const Conn = struct {
    stream: std.Io.net.Stream,
    io: std.Io,
    debug: bool,
    rbuf: [rbuf_len]u8,
    wbuf: [wbuf_len]u8,
    tls_rbuf: [tls_plain_len]u8,
    tls_wbuf: [tls_plain_len]u8,
    net_reader: SocketReader,
    net_writer: SocketWriter,
    timeout_ms: u64 = 15000,
    closed: bool = false,
    sasl_auth_version: ?i16 = null,
    list_offsets_supported: bool = false,
    sasl_renewal: ?SaslRenewal = null,
    fetch_by_id: bool = false,
    epoch_lookup: bool = false,
    ca_lock: std.Io.RwLock,
    tls_client: ?TlsClient,
    /// Set when the last send carried a SASL token; the matching response
    /// dump is redacted too.
    redact_next_recv: bool,
    input: *std.Io.Reader,
    output: *std.Io.Writer,
    host: []const u8,
    port: u16,

    pub const SaslRenewal = struct {
        due: std.Io.Timestamp,
        not_before: ?std.Io.Timestamp = null,
    };

    pub fn close(c: *Conn) void {
        if (!c.closed) c.stream.close(c.io);
        c.closed = true;
    }

    pub fn setReadCancellation(c: *Conn, stop: ?*const std.atomic.Value(bool), deadline: ?std.Io.Timestamp) void {
        c.net_reader.cancellation = if (deadline) |dl| .{
            .stop = stop,
            .deadline = dl,
            .io = c.io,
        } else null;
    }

    pub fn setReadDeadline(c: *Conn, deadline: ?std.Io.Timestamp) void {
        c.setReadCancellation(null, deadline);
    }

    pub const ResponseStatus = enum { complete, pending, failed, oversized };

    /// Opportunistic drains must leave partial frames buffered. Oversized
    /// replies that cannot fit here are handled by the normal blocking drain.
    pub fn responseStatus(c: *Conn) ResponseStatus {
        if (c.closed) return .failed;
        const prev = c.net_reader.poll_nonblock;
        c.net_reader.poll_nonblock = true;
        c.net_reader.poll_would_block = false;
        defer {
            c.net_reader.poll_nonblock = prev;
            c.net_reader.poll_would_block = false;
        }
        const header = c.input.peek(4) catch return c.responseReadFailure();
        const len = std.mem.readInt(u32, header[0..4], .big);
        if (len > c.input.buffer.len - 4) return .oversized;
        c.input.fill(@as(usize, len) + 4) catch return c.responseReadFailure();
        return .complete;
    }

    fn responseReadFailure(c: *Conn) ResponseStatus {
        if (c.net_reader.poll_would_block) return .pending;
        c.close();
        return .failed;
    }

    fn ioError(c: *Conn) TransportError {
        if (c.net_reader.err) |err| if (err == error.IoTimedOut or err == error.WaitHookAborted) return err;
        if (c.net_writer.err) |err| if (err == error.IoTimedOut) return err;
        return error.IoFailed;
    }
};

/// Connect TCP to host:port. host may be DNS or IP literal.
fn tcpConnect(io: std.Io, host: []const u8, port: u16, deadline: ?std.Io.Timestamp) !std.Io.net.Stream {
    const s = openStream(io, host, port, deadline) catch |err| return switch (err) {
        error.ConnectionRefused => error.ConnectionRefused,
        error.ConnectTimedOut, error.Timeout, error.HostUnreachable, error.NetworkUnreachable => error.ConnectTimedOut,
        error.HostNotFound, error.UnknownHostName, error.NameServerFailure, error.NoAddressReturned => error.HostNotFound,
        else => error.ConnectFailed,
    };
    // 15s timeouts keep a hung broker from stalling the CLI forever.
    const tv = std.posix.timeval{ .sec = 15, .usec = 0 };
    std.posix.setsockopt(s.socket.handle, std.posix.SOL.SOCKET, std.posix.SO.RCVTIMEO, std.mem.asBytes(&tv)) catch {};
    std.posix.setsockopt(s.socket.handle, std.posix.SOL.SOCKET, std.posix.SO.SNDTIMEO, std.mem.asBytes(&tv)) catch {};
    const one: c_int = 1;
    std.posix.setsockopt(s.socket.handle, std.posix.IPPROTO.TCP, std.posix.TCP.NODELAY, std.mem.asBytes(&one)) catch {};
    // NB: no SO_SNDBUF — explicit values clamp to wmem_max (~208KB here),
    // smaller than tcp autotuning's ceiling.
    return s;
}

fn resolveAddress(io: std.Io, host: []const u8, port: u16) !std.Io.net.IpAddress {
    if (std.mem.indexOfScalar(u8, host, '%')) |sep| {
        const scope = host[sep + 1 ..];
        if (scope.len > 0 and std.mem.indexOfNone(u8, scope, "0123456789") == null) {
            var address = try std.Io.net.Ip6Address.parse(host[0..sep], port);
            address.interface.index = try std.fmt.parseInt(u32, scope, 10);
            return .{ .ip6 = address };
        }
    }
    return std.Io.net.IpAddress.resolve(io, host, port);
}

test "numeric IPv6 scopes are interface indices" {
    const address = try resolveAddress(std.testing.io, "fe80::1%12", 9092);
    try std.testing.expectEqual(@as(u32, 12), address.ip6.interface.index);
}

fn openStream(io: std.Io, host: []const u8, port: u16, deadline: ?std.Io.Timestamp) !std.Io.net.Stream {
    if (resolveAddress(io, host, port)) |address| {
        if (deadline) |dl| return connectAddress(io, address, dl);
        return address.connect(io, .{ .mode = .stream });
    } else |_| {}
    const name = std.Io.net.HostName.init(host) catch return error.HostNotFound;
    if (deadline) |dl| return connectBounded(io, name, port, dl);
    return name.connect(io, port, .{ .mode = .stream });
}

fn connectBounded(io: std.Io, host: std.Io.net.HostName, port: u16, deadline: std.Io.Timestamp) !std.Io.net.Stream {
    var buffer: [32]std.Io.net.HostName.LookupResult = undefined;
    var addresses: std.Io.Queue(std.Io.net.HostName.LookupResult) = .init(&buffer);
    host.lookup(io, &addresses, .{ .port = port }) catch return error.HostNotFound;
    var last_error: error{ HostNotFound, ConnectTimedOut, ConnectFailed, ConnectionRefused } = error.HostNotFound;
    while (addresses.getOne(io)) |result| switch (result) {
        .canonical_name => {},
        .address => |address| {
            if (std.Io.Timestamp.now(io, .awake).durationTo(deadline).toMilliseconds() <= 0) return error.ConnectTimedOut;
            return connectAddress(io, address, deadline) catch |err| {
                last_error = err;
                continue;
            };
        },
    } else |_| {}
    return last_error;
}

fn connectAddress(io: std.Io, address: std.Io.net.IpAddress, deadline: std.Io.Timestamp) !std.Io.net.Stream {
    const p = std.posix;
    const raw_fd = p.system.socket(std.Io.Threaded.posixAddressFamily(&address), p.SOCK.STREAM, p.IPPROTO.TCP);
    if (p.errno(raw_fd) != .SUCCESS) return error.ConnectFailed;
    const fd: p.fd_t = @intCast(raw_fd);
    const stream: std.Io.net.Stream = .{ .socket = .{ .handle = fd, .address = address } };
    errdefer stream.close(io);
    const flags: u32 = @bitCast(p.O{ .NONBLOCK = true });
    if (p.errno(p.system.fcntl(fd, p.F.SETFL, flags)) != .SUCCESS) return error.ConnectFailed;
    if (p.errno(p.system.fcntl(fd, p.F.SETFD, @as(u32, p.FD_CLOEXEC))) != .SUCCESS) return error.ConnectFailed;
    var storage: std.Io.Threaded.PosixAddress = undefined;
    const len = std.Io.Threaded.addressToPosix(&address, &storage);
    const code = p.errno(p.system.connect(fd, &storage.any, len));
    switch (code) {
        .SUCCESS => {},
        .CONNREFUSED => return error.ConnectionRefused,
        .INPROGRESS, .AGAIN => {
            const remaining = std.Io.Timestamp.now(io, .awake).durationTo(deadline).toMilliseconds();
            if (remaining <= 0) return error.ConnectTimedOut;
            var pollfds = [_]p.pollfd{.{ .fd = fd, .events = p.POLL.OUT, .revents = 0 }};
            const rc = p.poll(&pollfds, @intCast(@min(@as(u64, @intCast(remaining)), std.math.maxInt(i32)))) catch return error.ConnectFailed;
            if (rc == 0) return error.ConnectTimedOut;
            var socket_error: u32 = 0;
            var size: p.socklen_t = @sizeOf(u32);
            if (p.errno(p.system.getsockopt(fd, p.SOL.SOCKET, p.SO.ERROR, std.mem.asBytes(&socket_error), &size)) != .SUCCESS) return error.ConnectFailed;
            if (socket_error == @backingInt(p.E.CONNREFUSED)) return error.ConnectionRefused;
            if (socket_error != 0) return error.ConnectFailed;
        },
        else => return error.ConnectFailed,
    }
    if (p.errno(p.system.fcntl(fd, p.F.SETFL, @as(u32, 0))) != .SUCCESS) return error.ConnectFailed;
    return stream;
}

test "socket reads time out normally and discard partial frames" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    const frame = [_]u8{ 0, 0, 0, 6, 0, 0, 0, 1, 0, 'z' };
    for ([_]usize{ 0, 2, 9, frame.len }) |len| {
        const c = try connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), null, 10);
        defer alloc.destroy(c);
        defer c.close();
        const peer = try server.accept(io);
        defer peer.close(io);
        var buf: [32]u8 = undefined;
        var writer = peer.writer(io, &buf);
        try writer.interface.writeAll(frame[0..len]);
        try writer.interface.flush();
        if (len == frame.len) {
            const response = try recv(c, alloc, 1, true);
            defer alloc.free(response.frame);
            try std.testing.expectEqualStrings("z", response.body);
            try std.testing.expect(!c.closed);
        } else {
            try std.testing.expectError(error.IoTimedOut, recv(c, alloc, 1, true));
            try std.testing.expect(c.closed);
            try std.testing.expectError(error.IoFailed, send(c, "not reused"));
            try std.testing.expectError(error.IoFailed, recv(c, alloc, 1, true));
        }
    }
}

test "socket write timeouts are normal errors and close the connection" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    const c = try connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), null, 10);
    defer alloc.destroy(c);
    defer c.close();
    const peer = try server.accept(io);
    defer peer.close(io);
    const small: c_int = 4096;
    try std.posix.setsockopt(c.stream.socket.handle, std.posix.SOL.SOCKET, std.posix.SO.SNDBUF, std.mem.asBytes(&small));
    const payload = try alloc.alloc(u8, 1024 * 1024);
    defer alloc.free(payload);
    @memset(payload, 0);
    try std.testing.expectError(error.IoTimedOut, send(c, payload));
    try std.testing.expect(c.closed);
}

test "bounded group connections succeed and report refused sockets" {
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(std.testing.io, .{});
    const bound = server.socket.address;
    const deadline = std.Io.Timestamp.now(std.testing.io, .awake).addDuration(.fromMilliseconds(100));
    const stream = try connectAddress(std.testing.io, bound, deadline);
    stream.close(std.testing.io);
    server.deinit(std.testing.io);
    try std.testing.expectError(error.ConnectionRefused, connectAddress(std.testing.io, bound, deadline));
}

test "connect enforces shared deadline across TCP and TLS handshake" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    var ca: std.crypto.Certificate.Bundle = .empty;
    defer ca.deinit(alloc);
    const started = std.Io.Timestamp.now(io, .awake);
    try std.testing.expectError(error.ConnectTimedOut, connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), .{ .ca = &ca }, 50));
    try std.testing.expect(started.durationTo(std.Io.Timestamp.now(io, .awake)).toMilliseconds() < 300);
}

test "setReadDeadline enforces absolute deadline across fragmented reads" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    const c = try connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), null, 500);
    defer alloc.destroy(c);
    defer c.close();
    const peer = try server.accept(io);
    const Trickle = struct {
        peer: std.Io.net.Stream,
        io: std.Io,
        fn run(self: @This()) void {
            defer self.peer.close(self.io);
            const frame = [_]u8{ 0, 0, 0, 12, 0, 0, 0, 1, 0, 'a', 'b', 'c', 'd', 'e', 'f', 'g' };
            var buf: [16]u8 = undefined;
            var writer = self.peer.writer(self.io, &buf);
            writer.interface.writeAll(frame[0..4]) catch return;
            writer.interface.flush() catch return;
            for (frame[4..]) |byte| {
                self.io.sleep(.fromMilliseconds(25), .awake) catch return;
                writer.interface.writeAll(&.{byte}) catch return;
                writer.interface.flush() catch return;
            }
        }
    };
    const thread = try std.Thread.spawn(.{}, Trickle.run, .{Trickle{ .peer = peer, .io = io }});
    defer thread.join();
    setTimeout(c, 500);
    const started = std.Io.Timestamp.now(io, .awake);
    c.setReadDeadline(started.addDuration(.fromMilliseconds(60)));
    defer c.setReadDeadline(null);
    try std.testing.expectError(error.IoTimedOut, recv(c, alloc, 1, true));
    try std.testing.expect(started.durationTo(std.Io.Timestamp.now(io, .awake)).toMilliseconds() < 200);
}

/// Establish a connection: TCP, then TLS if configured (SNI + verification on).
pub fn connect(
    io: std.Io,
    alloc: std.mem.Allocator,
    env: *std.process.Environ.Map,
    host: []const u8,
    port: u16,
    tls_options: ?TlsOptions,
    timeout_ms: ?u64,
) TransportError!*Conn {
    const deadline: ?std.Io.Timestamp = if (timeout_ms) |ms|
        std.Io.Timestamp.now(io, .awake).addDuration(.fromMilliseconds(@intCast(ms)))
    else
        null;
    const stream = tcpConnect(io, host, port, deadline) catch |err| return switch (err) {
        error.ConnectionRefused, error.ConnectTimedOut, error.HostNotFound => err,
        else => error.ConnectFailed,
    };
    errdefer stream.close(io);

    const c = try alloc.create(Conn);
    errdefer alloc.destroy(c);
    c.* = .{
        .stream = stream,
        .io = io,
        .debug = env.get("KITE_DEBUG") != null,
        .rbuf = undefined,
        .wbuf = undefined,
        .tls_rbuf = undefined,
        .tls_wbuf = undefined,
        .net_reader = undefined,
        .net_writer = undefined,
        .ca_lock = .init,
        .tls_client = null,
        .redact_next_recv = false,
        .input = undefined,
        .output = undefined,
        .host = host,
        .port = port,
    };
    c.net_reader = .{ .fd = stream.socket.handle, .interface = .{ .vtable = &.{ .stream = SocketReader.stream, .readVec = SocketReader.readVec }, .buffer = &c.rbuf, .seek = 0, .end = 0 } };
    c.net_writer = .{ .fd = stream.socket.handle, .interface = .{ .vtable = &.{ .drain = SocketWriter.drain }, .buffer = &c.wbuf } };
    c.input = &c.net_reader.interface;
    c.output = &c.net_writer.interface;
    if (deadline) |dl| {
        const rem = std.Io.Timestamp.now(io, .awake).durationTo(dl).toMilliseconds();
        if (rem <= 0) return error.ConnectTimedOut;
        setTimeout(c, @intCast(rem));
    }

    if (tls_options) |options| {
        if (deadline) |dl| {
            c.net_reader.cancellation = .{ .io = io, .deadline = dl, .stop = null };
        }
        defer c.net_reader.cancellation = null;
        var entropy: [TlsClient.Options.entropy_len]u8 = undefined;
        io.randomSecure(&entropy) catch io.random(&entropy);
        const client = TlsClient.init(c.input, c.output, .{
            .host = .{ .explicit = host },
            .ca = .{ .bundle = .{ .gpa = alloc, .io = io, .lock = &c.ca_lock, .bundle = options.ca } },
            .identity = options.identity,
            .read_buffer = &c.tls_rbuf,
            .write_buffer = &c.tls_wbuf,
            .entropy = &entropy,
            .realtime_now = .now(io, .real),
        }) catch |err| {
            if (c.net_reader.err) |rerr| {
                if (rerr == error.IoTimedOut) return error.ConnectTimedOut;
            }
            // errdefers above close the stream and free `c`.
            if (c.debug)
                std.debug.print("tls init: {s}\n", .{@errorName(err)});
            const failed: TransportError = switch (err) {
                error.TlsClientAuthFailed => error.TlsClientAuthFailed,
                error.TlsCertificateNotVerified, error.CertificateHostMismatch, error.CertificateIssuerMismatch, error.CertificateExpired, error.CertificateNotYetValid, error.CertificatePublicKeyInvalid, error.CertificateSignatureInvalid, error.UnsupportedCertificateVersion => error.TlsHandshakeAuthFailed,
                else => error.TlsFailed,
            };
            return failed;
        };
        c.tls_client = client;
        c.input = &c.tls_client.?.reader;
        c.output = &c.tls_client.?.writer;
    }
    return c;
}

pub fn setTimeout(c: *Conn, ms: u64) void {
    if (c.closed or c.timeout_ms == ms) return;
    const tv = std.posix.timeval{ .sec = @intCast(ms / 1000), .usec = @intCast((ms % 1000) * 1000) };
    std.posix.setsockopt(c.stream.socket.handle, std.posix.SOL.SOCKET, std.posix.SO.RCVTIMEO, std.mem.asBytes(&tv)) catch {};
    std.posix.setsockopt(c.stream.socket.handle, std.posix.SOL.SOCKET, std.posix.SO.SNDTIMEO, std.mem.asBytes(&tv)) catch {};
    c.timeout_ms = ms;
}

/// Send a framed request (4-byte big-endian length + payload).
pub fn send(c: *Conn, payload: []const u8) TransportError!void {
    return sendv(c, &.{payload});
}

/// Send a framed request assembled from parts — the frame length is the sum
/// of part lengths; parts are written back-to-back without copying into a
/// contiguous buffer (avoids duplicating multi-MB record batches).
pub fn sendv(c: *Conn, parts: []const []const u8) TransportError!void {
    const first = parts[0];
    const redact = first.len >= 2 and
        std.mem.readInt(i16, first[0..2], .big) == protocol.api_key.sasl_authenticate;
    return sendFrame(c, parts, redact);
}

pub fn sendSaslToken(c: *Conn, token: []const u8) TransportError!void {
    return sendFrame(c, &.{token}, true);
}

fn sendFrame(c: *Conn, parts: []const []const u8, redact: bool) TransportError!void {
    if (c.closed) return error.IoFailed;
    errdefer c.close();
    var total: usize = 0;
    for (parts) |p| total += p.len;
    c.redact_next_recv = false;
    if (c.debug) {
        if (redact) {
            c.redact_next_recv = true;
            std.debug.print("send {d}B: <SaslAuthenticate redacted>\n", .{total});
        } else {
            const first = parts[0];
            std.debug.print("send {d}B: {x}\n", .{ total, first[0..@min(first.len, 200)] });
        }
    }
    var hdr: [4]u8 = undefined;
    std.mem.writeInt(u32, &hdr, @intCast(total), .big);
    c.output.writeAll(&hdr) catch return c.ioError();
    for (parts) |p| c.output.writeAll(p) catch return c.ioError();
    c.output.flush() catch |err| {
        if (c.debug)
            std.debug.print("send flush: {s}\n", .{@errorName(err)});
        return c.ioError();
    };
    // The TLS writer's flush encrypts into the net writer's buffer without
    // pushing it out; the underlying flush puts ciphertext on the wire.
    if (c.tls_client != null) c.net_writer.interface.flush() catch return c.ioError();
}

pub const Response = struct {
    /// Full allocation backing the frame; free this, not `body`.
    frame: []u8,
    /// Response body after the v1 header (correlation id + tag buffer).
    body: []u8,
};

/// Receive one framed response and validate its correlation id.
/// `header_tags`: response header v1 carries a tag buffer — every flexible
/// response except ApiVersions, which is always header v0.
pub fn recv(c: *Conn, alloc: std.mem.Allocator, expect_corr: i32, header_tags: bool) TransportError!Response {
    const frame = try recvFrame(c, alloc);
    errdefer c.close();
    errdefer alloc.free(frame);
    var d = protocol.Decoder.init(frame);
    const corr = d.i32v() catch return error.MalformedResponse;
    if (corr != expect_corr) return error.CorrelationMismatch;
    if (header_tags) d.tagBuffer() catch return error.MalformedResponse;
    return .{ .frame = frame, .body = frame[d.pos..] };
}

pub fn recvSaslToken(c: *Conn, alloc: std.mem.Allocator) TransportError![]u8 {
    return recvFrame(c, alloc);
}

fn recvFrame(c: *Conn, alloc: std.mem.Allocator) TransportError![]u8 {
    if (c.closed) return error.IoFailed;
    errdefer c.close();
    const hdr = c.input.takeArray(4) catch |err| {
        if (c.debug) {
            std.debug.print("recv hdr: {s}", .{@errorName(err)});
            if (c.tls_client) |*t| std.debug.print(" read_err={s}", .{@errorName(t.read_err orelse error{NoErr}.NoErr)});
            std.debug.print("\n", .{});
        }
        return c.ioError();
    };
    const len = std.mem.readInt(u32, hdr, .big);
    if (len > max_response_len) return error.ResponseTooLarge;
    const frame = alloc.alloc(u8, len) catch return error.OutOfMemory;
    errdefer alloc.free(frame);
    c.input.readSliceAll(frame) catch return c.ioError();

    if (c.debug) {
        if (c.redact_next_recv) {
            c.redact_next_recv = false;
            std.debug.print("recv {d}B: <redacted>\n", .{frame.len});
        } else {
            const n = @min(frame.len, 512);
            std.debug.print("recv {d}B: {x}\n", .{ frame.len, frame[0..n] });
        }
    }
    return frame;
}

pub fn hasBuffered(c: *const Conn) bool {
    if (c.closed) return false;
    if (c.tls_client) |tls| {
        if (tls.reader.seek < tls.reader.end) return true;
    }
    return c.net_reader.interface.seek < c.net_reader.interface.end;
}

const FrameLengthStatus = enum(u8) { valid, too_short, too_large };

fn frameLengthStatus(len: u32) u8 {
    if (len < 4) return @backingInt(FrameLengthStatus.too_short);
    if (len > max_response_len) return @backingInt(FrameLengthStatus.too_large);
    return @backingInt(FrameLengthStatus.valid);
}

fn frameRemaining(remaining: usize, received: usize) usize {
    return remaining - received;
}

pub const FrameAccumulator = struct {
    len_buf: [4]u8 = undefined,
    len_remaining: usize = 4,
    frame: ?[]u8 = null,
    frame_remaining: usize = 0,

    pub fn deinit(self: *FrameAccumulator, alloc: std.mem.Allocator) void {
        if (self.frame) |f| alloc.free(f);
        self.* = .{};
    }

    fn readChunk(c: *Conn, dst: []u8) TransportError!?usize {
        const buffered = c.input.bufferedLen();
        if (buffered > 0) {
            const take = @min(dst.len, buffered);
            const n = c.input.readSliceShort(dst[0..take]) catch return error.IoFailed;
            return n;
        }
        const n = c.input.readSliceShort(dst) catch |err| {
            if (c.net_reader.poll_would_block) return null;
            c.close();
            return if (err == error.ReadFailed) c.ioError() else error.IoFailed;
        };
        if (n == 0) {
            if (c.net_reader.poll_would_block) return null;
            c.close();
            return error.IoFailed;
        }
        return n;
    }

    pub fn step(self: *FrameAccumulator, c: *Conn, alloc: std.mem.Allocator, expect_corr: i32, header_tags: bool) TransportError!?Response {
        if (c.closed) return error.IoFailed;
        const prev_nonblock = c.net_reader.poll_nonblock;
        c.net_reader.poll_nonblock = true;
        c.net_reader.poll_would_block = false;
        defer {
            c.net_reader.poll_nonblock = prev_nonblock;
            c.net_reader.poll_would_block = false;
        }
        while (self.len_remaining != 0) {
            const n = (try readChunk(c, self.len_buf[self.len_buf.len - self.len_remaining ..])) orelse return null;
            self.len_remaining = frameRemaining(self.len_remaining, n);
        }
        if (self.frame == null) {
            const len = std.mem.readInt(u32, &self.len_buf, .big);
            switch (@as(FrameLengthStatus, @fromBackingInt(@intCast(frameLengthStatus(len))))) {
                .valid => {},
                .too_short => {
                    c.close();
                    return error.MalformedResponse;
                },
                .too_large => {
                    c.close();
                    return error.ResponseTooLarge;
                },
            }
            const buf = alloc.alloc(u8, len) catch return error.OutOfMemory;
            self.frame = buf;
            self.frame_remaining = buf.len;
        }
        const frame = self.frame.?;
        while (self.frame_remaining != 0) {
            const n = (try readChunk(c, frame[frame.len - self.frame_remaining ..])) orelse return null;
            self.frame_remaining = frameRemaining(self.frame_remaining, n);
        }
        self.* = .{};
        errdefer alloc.free(frame);
        var d = protocol.Decoder.init(frame);
        const corr = d.i32v() catch {
            c.close();
            return error.MalformedResponse;
        };
        if (corr != expect_corr) {
            c.close();
            return error.CorrelationMismatch;
        }
        if (header_tags) d.tagBuffer() catch {
            c.close();
            return error.MalformedResponse;
        };
        return .{ .frame = frame, .body = frame[d.pos..] };
    }
};

test "FrameAccumulator resumes buffered fragments and resets after completion" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    var env: std.process.Environ.Map = .init(alloc);
    defer env.deinit();
    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var server = try addr.listen(io, .{});
    defer server.deinit(io);
    const c = try connect(io, alloc, &env, "127.0.0.1", server.socket.address.getPort(), null, 500);
    defer alloc.destroy(c);
    defer c.close();
    const peer = try server.accept(io);
    defer peer.close(io);

    var acc: FrameAccumulator = .{};
    defer acc.deinit(alloc);
    try std.testing.expect((try acc.step(c, alloc, 1, false)) == null);
    try std.testing.expectEqual(@as(usize, 4), acc.len_remaining);

    const chunks = [_][]const u8{ &.{ 0, 0 }, &.{ 0, 5, 0, 0 }, &.{ 0, 1, 'z' } };
    for (chunks, 0..) |chunk, i| {
        @memcpy(c.input.buffer[0..chunk.len], chunk);
        c.input.seek = 0;
        c.input.end = chunk.len;
        const result = try acc.step(c, alloc, 1, false);
        switch (i) {
            0 => {
                try std.testing.expect(result == null);
                try std.testing.expectEqual(@as(usize, 2), acc.len_remaining);
            },
            1 => {
                try std.testing.expect(result == null);
                try std.testing.expectEqual(@as(usize, 3), acc.frame_remaining);
            },
            else => {
                const response = result orelse return error.TestUnexpectedResult;
                defer alloc.free(response.frame);
                try std.testing.expectEqualStrings("z", response.body);
                try std.testing.expectEqual(@as(usize, 4), acc.len_remaining);
                try std.testing.expectEqual(@as(usize, 0), acc.frame_remaining);
                try std.testing.expect(acc.frame == null);
            },
        }
    }

    try std.testing.expectEqual(FrameLengthStatus.valid, @as(FrameLengthStatus, @fromBackingInt(@intCast(frameLengthStatus(4)))));
    try std.testing.expectEqual(FrameLengthStatus.valid, @as(FrameLengthStatus, @fromBackingInt(@intCast(frameLengthStatus(max_response_len)))));
    try std.testing.expectEqual(FrameLengthStatus.too_large, @as(FrameLengthStatus, @fromBackingInt(@intCast(frameLengthStatus(max_response_len + 1)))));
    @memset(c.input.buffer[0..4], 0);
    c.input.seek = 0;
    c.input.end = 4;
    try std.testing.expectError(error.MalformedResponse, acc.step(c, alloc, 1, false));
    try std.testing.expect(c.closed);
}
