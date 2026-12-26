const std = @import("std");

const tls = std.crypto.tls;
const Ed25519 = std.crypto.sign.Ed25519;
const Ecdsa = std.crypto.sign.ecdsa.EcdsaP256Sha256;
const pem_decoder = std.base64.standard.decoderWithIgnore(" \r\n\t");
const ec_oid = "\x2a\x86\x48\xce\x3d\x02\x01";
const p256_oid = "\x2a\x86\x48\xce\x3d\x03\x01\x07";
const ed25519_oid = "\x2b\x65\x70";

pub const Identity = struct {
    certificate_message: []u8,
    key: Key,

    pub fn load(io: std.Io, alloc: std.mem.Allocator, cert_path: []const u8, key_path: ?[]const u8) !Identity {
        const dir = std.Io.Dir.cwd();
        const cert_pem = try dir.readFileAlloc(io, cert_path, alloc, .limited(1 << 20));
        defer {
            std.crypto.secureZero(u8, cert_pem);
            alloc.free(cert_pem);
        }
        const key_pem = if (key_path) |path| try dir.readFileAlloc(io, path, alloc, .limited(1 << 20)) else null;
        defer if (key_pem) |pem| {
            std.crypto.secureZero(u8, pem);
            alloc.free(pem);
        };
        return fromPem(alloc, cert_pem, key_pem orelse cert_pem);
    }

    fn fromPem(alloc: std.mem.Allocator, cert_pem: []const u8, key_pem: []const u8) !Identity {
        var chain: std.ArrayList(u8) = .empty;
        defer chain.deinit(alloc);
        // Handshake header, empty request context, and certificate_list length.
        try chain.appendNTimes(alloc, 0, 8);
        var blocks = cert_pem;
        while (try takePem("CERTIFICATE", &blocks)) |body| {
            if (body.len == 0) return error.InvalidCertificate;
            const start = chain.items.len;
            const buf = try chain.addManyAsSlice(alloc, 3 + pem_decoder.calcSizeUpperBound(body.len) + 2);
            const len = try pem_decoder.decode(buf[3 .. buf.len - 2], body);
            var cert = buf[3..][0..len];
            if ((try takeDer(0x30, &cert)).len == 0 or cert.len != 0) return error.InvalidCertificate;
            std.mem.writeInt(u24, buf[0..3], @intCast(len), .big);
            buf[3 + len ..][0..2].* = .{ 0, 0 }; // per-certificate extensions
            chain.shrinkRetainingCapacity(start + 3 + len + 2);
        }
        if (chain.items.len == 8) return error.MissingCertificate;
        chain.items[0] = @backingInt(tls.HandshakeType.certificate);
        std.mem.writeInt(u24, chain.items[1..4], @intCast(chain.items.len - 4), .big);
        std.mem.writeInt(u24, chain.items[5..8], @intCast(chain.items.len - 8), .big);
        var key = try parseKey(key_pem);
        defer key.clear();
        return .{ .certificate_message = try chain.toOwnedSlice(alloc), .key = key };
    }

    pub fn deinit(self: *Identity, alloc: std.mem.Allocator) void {
        alloc.free(self.certificate_message);
        self.key.clear();
    }
};

const Key = union(enum) {
    p256: Ecdsa.KeyPair,
    ed25519: Ed25519.KeyPair,

    fn clear(self: *Key) void {
        std.crypto.secureZero(u8, std.mem.asBytes(self));
    }

    pub fn scheme(self: *const Key) tls.SignatureScheme {
        return switch (self.*) {
            .p256 => .ecdsa_secp256r1_sha256,
            .ed25519 => .ed25519,
        };
    }

    pub fn sign(self: *const Key, message: []const u8, out: *[Ecdsa.Signature.der_encoded_length_max]u8) ![]const u8 {
        return switch (self.*) {
            .p256 => |key| (try key.sign(message, null)).toDer(out),
            .ed25519 => |key| blk: {
                out[0..Ed25519.Signature.encoded_length].* = (try key.sign(message, null)).toBytes();
                break :blk out[0..Ed25519.Signature.encoded_length];
            },
        };
    }
};

fn takePem(comptime label: []const u8, pem: *[]const u8) !?[]const u8 {
    const begin = "-----BEGIN " ++ label ++ "-----";
    const end = "-----END " ++ label ++ "-----";
    const start = std.mem.indexOf(u8, pem.*, begin) orelse return null;
    const rest = pem.*[start + begin.len ..];
    const stop = std.mem.indexOf(u8, rest, end) orelse return error.InvalidPem;
    pem.* = rest[stop + end.len ..];
    return rest[0..stop];
}

fn takeDer(tag: u8, input: anytype) error{InvalidDer}!@TypeOf(input.*) {
    if (input.len < 2 or input.*[0] != tag) return error.InvalidDer;
    var len: usize = input.*[1];
    input.* = input.*[2..];
    if (len >= 128) {
        const count = len - 128;
        if (count == 0 or count > 3 or count > input.len) return error.InvalidDer;
        len = 0;
        for (input.*[0..count]) |byte| len = (len << 8) | byte;
        input.* = input.*[count..];
    }
    if (len > input.len) return error.InvalidDer;
    const value = input.*[0..len];
    input.* = input.*[len..];
    return value;
}

fn parseKey(pem: []const u8) !Key {
    var blocks = pem;
    const pkcs8 = try takePem("PRIVATE KEY", &blocks);
    blocks = pem;
    const body = pkcs8 orelse (try takePem("EC PRIVATE KEY", &blocks)) orelse return error.MissingPrivateKey;
    var der: [512]u8 = undefined;
    defer std.crypto.secureZero(u8, &der);
    const size = try pem_decoder.decode(&der, body);
    if (pkcs8 == null) return parseEcKey(der[0..size], false);

    var input: []const u8 = der[0..size];
    var sequence = try takeDer(0x30, &input);
    const version = try takeDer(0x02, &sequence);
    if (version.len != 1 or version[0] > 1 or input.len != 0) return error.InvalidPrivateKey;
    var algorithm = try takeDer(0x30, &sequence);
    const oid = try takeDer(0x06, &algorithm);
    var key_bytes = try takeDer(0x04, &sequence);
    if (std.mem.eql(u8, oid, ed25519_oid)) {
        const seed = try takeDer(0x04, &key_bytes);
        if (algorithm.len != 0 or key_bytes.len != 0 or seed.len != Ed25519.KeyPair.seed_length) return error.InvalidPrivateKey;
        return .{ .ed25519 = try Ed25519.KeyPair.generateDeterministic(seed[0..Ed25519.KeyPair.seed_length].*) };
    }
    if (std.mem.eql(u8, oid, ec_oid)) {
        const curve = try takeDer(0x06, &algorithm);
        if (!std.mem.eql(u8, curve, p256_oid) or algorithm.len != 0) return error.UnsupportedPrivateKey;
        return parseEcKey(key_bytes, true);
    }
    return error.UnsupportedPrivateKey;
}

fn parseEcKey(bytes: []const u8, curve_known: bool) !Key {
    var input = bytes;
    var sequence = try takeDer(0x30, &input);
    const version = try takeDer(0x02, &sequence);
    const scalar = try takeDer(0x04, &sequence);
    if (!std.mem.eql(u8, version, "\x01") or input.len != 0 or scalar.len != Ecdsa.SecretKey.encoded_length)
        return error.InvalidPrivateKey;
    if (sequence.len != 0 and sequence[0] == 0xa0) {
        var params = try takeDer(0xa0, &sequence);
        const curve = try takeDer(0x06, &params);
        if (!std.mem.eql(u8, curve, p256_oid) or params.len != 0) return error.UnsupportedPrivateKey;
    } else if (!curve_known) return error.UnsupportedPrivateKey;
    if (sequence.len != 0) _ = try takeDer(0xa1, &sequence);
    if (sequence.len != 0) return error.InvalidPrivateKey;
    return .{ .p256 = try Ecdsa.KeyPair.fromSecretKey(try Ecdsa.SecretKey.fromBytes(scalar[0..Ecdsa.SecretKey.encoded_length].*)) };
}

test "TLS client identity encodes the chain and signs with Ed25519" {
    const alloc = std.testing.allocator;
    const cert = "-----BEGIN CERTIFICATE-----\r\nMAMCAQE=\r\n-----END CERTIFICATE-----\r\n";
    const key = "-----BEGIN PRIVATE KEY-----\nMC4CAQAwBQYDK2VwBCIEIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n-----END PRIVATE KEY-----\n";
    var identity = try Identity.fromPem(alloc, cert ++ cert ++ key, cert ++ cert ++ key);
    defer identity.deinit(alloc);
    try std.testing.expectEqualSlices(u8, &.{
        11, 0, 0, 24,   0, 0,    0, 20,
        0,  0, 5, 0x30, 3, 2,    1, 1,
        0,  0, 0, 0,    5, 0x30, 3, 2,
        1,  1, 0, 0,
    }, identity.certificate_message);
    try std.testing.expectEqual(tls.SignatureScheme.ed25519, identity.key.scheme());
    var signature: [Ecdsa.Signature.der_encoded_length_max]u8 = undefined;
    const message = "test CertificateVerify input";
    const actual = try identity.key.sign(message, &signature);
    const pk = (try Ed25519.KeyPair.generateDeterministic(@splat(0))).public_key;
    try (Ed25519.Signature.fromBytes(actual[0..Ed25519.Signature.encoded_length].*)).verify(message, pk);

    try std.testing.expectError(error.MissingCertificate, Identity.fromPem(alloc, "", key));
    try std.testing.expectError(error.MissingPrivateKey, Identity.fromPem(alloc, cert, ""));
    try std.testing.expectError(error.InvalidPem, Identity.fromPem(alloc, "-----BEGIN CERTIFICATE-----\n", key));
    try std.testing.expectError(error.InvalidDer, Identity.fromPem(alloc, cert, "-----BEGIN PRIVATE KEY-----\nMA==\n-----END PRIVATE KEY-----\n"));
}

test "TLS client identity accepts an Ed25519 PKCS#8 v2 key with a public key" {
    const pem =
        "-----BEGIN PRIVATE KEY-----\n" ++
        "MFECAQEwBQYDK2VwBCIEIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n" ++
        "gSEAO2onvM62pC1io6jQKm8Nc2UyFXcd4kOmOsBIoYtZ2ik=\n" ++
        "-----END PRIVATE KEY-----\n";
    var key = try parseKey(pem);
    defer key.clear();
    try std.testing.expectEqual(tls.SignatureScheme.ed25519, key.scheme());
    const expected = [_]u8{
        0x3b, 0x6a, 0x27, 0xbc, 0xce, 0xb6, 0xa4, 0x2d, 0x62, 0xa3, 0xa8, 0xd0, 0x2a, 0x6f, 0x0d, 0x73,
        0x65, 0x32, 0x15, 0x77, 0x1d, 0xe2, 0x43, 0xa6, 0x3a, 0xc0, 0x48, 0xa1, 0x8b, 0x59, 0xda, 0x29,
    };
    try std.testing.expectEqual(expected, key.ed25519.public_key.toBytes());
}
