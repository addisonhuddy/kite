const std = @import("std");

const Class = std.StaticBitSet(256);
const Node = union(enum) {
    empty,
    bytes: Class,
    start,
    end,
    concat: [2]usize,
    either: [2]usize,
    repeat: struct { child: usize, min: usize, max: ?usize },
};

const Parser = struct {
    alloc: std.mem.Allocator,
    source: []const u8,
    at: usize = 0,
    nodes: std.ArrayList(Node) = .empty,

    fn add(p: *Parser, node: Node) error{OutOfMemory}!usize {
        const i = p.nodes.items.len;
        try p.nodes.append(p.alloc, node);
        return i;
    }

    fn peek(p: *const Parser) ?u8 {
        return if (p.at < p.source.len) p.source[p.at] else null;
    }

    fn take(p: *Parser) error{InvalidRegex}!u8 {
        const b = p.peek() orelse return error.InvalidRegex;
        p.at += 1;
        return b;
    }

    fn expression(p: *Parser, depth: usize) !usize {
        if (depth > 64) return error.InvalidRegex;
        var left = try p.sequence(depth);
        while (p.peek() == '|') {
            p.at += 1;
            left = try p.add(.{ .either = .{ left, try p.sequence(depth) } });
        }
        return left;
    }

    fn sequence(p: *Parser, depth: usize) error{ InvalidRegex, OutOfMemory }!usize {
        var left: ?usize = null;
        while (p.peek()) |b| {
            if (b == ')' or b == '|') break;
            var right = try p.atom(depth);
            right = try p.quantify(right);
            left = if (left) |prev| try p.add(.{ .concat = .{ prev, right } }) else right;
        }
        return left orelse p.add(.empty);
    }

    fn count(p: *Parser) error{InvalidRegex}!usize {
        const start = p.at;
        var n: usize = 0;
        while (p.peek()) |ch| {
            if (!std.ascii.isDigit(ch)) break;
            n = n * 10 + (ch - '0');
            if (n > 4096) return error.InvalidRegex;
            p.at += 1;
        }
        if (p.at == start) return error.InvalidRegex;
        return n;
    }

    fn quantify(p: *Parser, child: usize) error{ InvalidRegex, OutOfMemory }!usize {
        const kind = p.peek() orelse return child;
        switch (kind) {
            '*', '+', '?' => {
                p.at += 1;
                return p.add(.{ .repeat = .{
                    .child = child,
                    .min = @intFromBool(kind == '+'),
                    .max = if (kind == '?') 1 else null,
                } });
            },
            '{' => {
                p.at += 1;
                const min = try p.count();
                const max = if (p.peek() == ',') blk: {
                    p.at += 1;
                    break :blk if (p.peek() == '}') null else try p.count();
                } else min;
                if (try p.take() != '}' or (max orelse min) < min) return error.InvalidRegex;
                return p.add(.{ .repeat = .{ .child = child, .min = min, .max = max } });
            },
            else => return child,
        }
    }

    const ClassItem = union(enum) { byte: u8, class: Class };

    fn escape(p: *Parser) error{InvalidRegex}!ClassItem {
        const b = try p.take();
        var bytes: Class = .empty;
        switch (std.ascii.toLower(b)) {
            'd' => addRange(&bytes, '0', '9'),
            'w' => {
                addRange(&bytes, 'a', 'z');
                addRange(&bytes, 'A', 'Z');
                addRange(&bytes, '0', '9');
                bytes.set('_');
            },
            's' => for (" \t\r\n\x0b\x0c") |space| bytes.set(space),
            else => return .{ .byte = switch (b) {
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                'f' => '\x0c',
                else => b,
            } },
        }
        if (std.ascii.isUpper(b)) bytes.toggleAll();
        return .{ .class = bytes };
    }

    fn classItem(p: *Parser) !ClassItem {
        const b = try p.take();
        return if (b == '\\') p.escape() else .{ .byte = b };
    }

    fn addRange(bytes: *Class, begin: u8, end: u8) void {
        bytes.setRangeValue(.{ .start = begin, .end = @as(usize, end) + 1 }, true);
    }

    fn atom(p: *Parser, depth: usize) error{ InvalidRegex, OutOfMemory }!usize {
        const b = try p.take();
        switch (b) {
            '(' => {
                const child = try p.expression(depth + 1);
                if (try p.take() != ')') return error.InvalidRegex;
                return child;
            },
            '^' => return p.add(.start),
            '$' => return p.add(.end),
            '*', '+', '?', '{' => return error.InvalidRegex,
            else => {},
        }
        var bytes: Class = .empty;
        switch (b) {
            '.' => {
                bytes = .full;
                bytes.unset('\n');
                bytes.unset('\r');
            },
            '[' => {
                const negate = p.peek() == '^';
                if (negate) p.at += 1;
                var first = true;
                while (first or p.peek() != ']') {
                    first = false;
                    const begin = try p.classItem();
                    if (p.peek() == '-' and p.at + 1 < p.source.len and p.source[p.at + 1] != ']') {
                        p.at += 1;
                        const end = try p.classItem();
                        if (begin != .byte or end != .byte or end.byte < begin.byte) return error.InvalidRegex;
                        addRange(&bytes, begin.byte, end.byte);
                    } else switch (begin) {
                        .byte => |ch| bytes.set(ch),
                        .class => |class| bytes.setUnion(class),
                    }
                }
                p.at += 1;
                if (negate) bytes.toggleAll();
            },
            '\\' => switch (try p.escape()) {
                .byte => |ch| bytes.set(ch),
                .class => |class| bytes = class,
            },
            else => bytes.set(b),
        }
        return p.add(.{ .bytes = bytes });
    }
};

const State = union(enum) {
    accept,
    bytes: struct { class: Class, next: usize },
    split: [2]usize,
    start: usize,
    end: usize,
};

pub const Regex = struct {
    states: std.ArrayList(State) = .empty,
    first: usize = 0,

    pub fn compile(alloc: std.mem.Allocator, source: []const u8) !Regex {
        if (source.len > 1024) return error.InvalidRegex;
        var p: Parser = .{ .alloc = alloc, .source = source };
        defer p.nodes.deinit(alloc);
        const root = try p.expression(0);
        if (p.peek() != null) return error.InvalidRegex;
        var regex: Regex = .{};
        errdefer regex.deinit(alloc);
        try regex.states.append(alloc, .accept);
        var budget: usize = 16384;
        regex.first = try regex.emit(alloc, p.nodes.items, root, 0, &budget);
        return regex;
    }

    pub fn deinit(regex: *Regex, alloc: std.mem.Allocator) void {
        regex.states.deinit(alloc);
    }

    fn add(regex: *Regex, alloc: std.mem.Allocator, state: State) !usize {
        const i = regex.states.items.len;
        try regex.states.append(alloc, state);
        return i;
    }

    fn emit(regex: *Regex, alloc: std.mem.Allocator, ast: []const Node, node: usize, next: usize, budget: *usize) error{ InvalidRegex, OutOfMemory }!usize {
        if (budget.* == 0) return error.InvalidRegex;
        budget.* -= 1;
        return switch (ast[node]) {
            .empty => next,
            .bytes => |class| regex.add(alloc, .{ .bytes = .{ .class = class, .next = next } }),
            .start => regex.add(alloc, .{ .start = next }),
            .end => regex.add(alloc, .{ .end = next }),
            .concat => |pair| regex.emit(alloc, ast, pair[0], try regex.emit(alloc, ast, pair[1], next, budget), budget),
            .either => |pair| regex.add(alloc, .{ .split = .{ try regex.emit(alloc, ast, pair[0], next, budget), try regex.emit(alloc, ast, pair[1], next, budget) } }),
            .repeat => |r| blk: {
                var tail = next;
                var min = r.min;
                if (r.max) |max| {
                    for (min..max) |_| {
                        const child = try regex.emit(alloc, ast, r.child, tail, budget);
                        tail = try regex.add(alloc, .{ .split = .{ child, next } });
                    }
                } else {
                    const split = try regex.add(alloc, .accept);
                    const child = try regex.emit(alloc, ast, r.child, split, budget);
                    regex.states.items[split] = .{ .split = .{ child, next } };
                    tail = if (min > 0) child else split;
                    min -|= 1;
                }
                for (0..min) |_| tail = try regex.emit(alloc, ast, r.child, tail, budget);
                break :blk tail;
            },
        };
    }

    pub fn matches(regex: Regex, alloc: std.mem.Allocator, input: []const u8) !bool {
        const n = regex.states.items.len;
        const work = try alloc.alloc(usize, n * 2);
        defer alloc.free(work);
        const visited = try alloc.alloc(bool, n);
        defer alloc.free(visited);
        var current = work[0..n];
        var next = work[n..];
        current[0] = regex.first;
        var current_len: usize = 1;
        for (0..input.len + 1) |pos| {
            @memset(visited, false);
            for (current[0..current_len]) |i| visited[i] = true;
            var read: usize = 0;
            var next_len: usize = 0;
            while (read < current_len) : (read += 1) switch (regex.states.items[current[read]]) {
                .accept => if (pos == input.len) return true,
                .bytes => |b| if (pos < input.len and b.class.isSet(input[pos])) {
                    next[next_len] = b.next;
                    next_len += 1;
                },
                .split => |pair| for (pair) |i| enqueue(current, &current_len, visited, i),
                .start => |i| if (pos == 0) enqueue(current, &current_len, visited, i),
                .end => |i| if (pos == input.len) enqueue(current, &current_len, visited, i),
            };
            if (next_len == 0) return false;
            @memset(visited, false);
            current_len = 0;
            for (next[0..next_len]) |i| enqueue(current, &current_len, visited, i);
        }
        return false;
    }

    fn enqueue(queue: []usize, len: *usize, visited: []bool, i: usize) void {
        if (visited[i]) return;
        visited[i] = true;
        queue[len.*] = i;
        len.* += 1;
    }
};

test "topic regex matches entire names, with groups, classes, anchors and repetition" {
    const a = std.testing.allocator;
    var re = try Regex.compile(a, "^((foo|bar)-[a-c]+\\.?|log[^0-9]?.*)$");
    defer re.deinit(a);
    for ([_][]const u8{ "foo-ac.", "bar-b", "log", "logs-anything" }) |name| try std.testing.expect(try re.matches(a, name));
    for ([_][]const u8{ "", "prefix-foo-a", "foo-d", "bar-" }) |name| try std.testing.expect(!try re.matches(a, name));
    var empty = try Regex.compile(a, "(a?)*");
    defer empty.deinit(a);
    try std.testing.expect(try empty.matches(a, ""));
    try std.testing.expect(try empty.matches(a, "aaa"));
    var escaped = try Regex.compile(a, "events-\\d+[\\w.]");
    defer escaped.deinit(a);
    try std.testing.expect(try escaped.matches(a, "events-42."));
    try std.testing.expect(!try escaped.matches(a, "events-foo"));
    for ([_][]const u8{ "(", "[z-a]", "a**", "\\" }) |bad| try std.testing.expectError(error.InvalidRegex, Regex.compile(a, bad));
}

test "topic regex supports exact, open and bounded repetition" {
    const a = std.testing.allocator;
    var re = try Regex.compile(a, "(ab){2}[0-9]{2,3}x{1,}y{0}");
    defer re.deinit(a);
    for ([_][]const u8{ "abab12x", "abab123xxx" }) |name| try std.testing.expect(try re.matches(a, name));
    for ([_][]const u8{ "", "ab12x", "abab1234x", "abab12", "abab12xy" }) |name| try std.testing.expect(!try re.matches(a, name));
    var empty = try Regex.compile(a, "a{0,0}");
    defer empty.deinit(a);
    try std.testing.expect(try empty.matches(a, ""));
    try std.testing.expect(!try empty.matches(a, "a"));
    for ([_][]const u8{ "x{}", "x{,2}", "x{3,2}", "x{2", "x{2}+", "(x{4096}){4096}" }) |bad|
        try std.testing.expectError(error.InvalidRegex, Regex.compile(a, bad));
}
