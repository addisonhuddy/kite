#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 2 ]]; then
    echo "Usage: bash $0 TOOLCHAIN_REPORT NEW_OUTPUT_DIR" >&2
    exit 2
fi

proof_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
output=$2
mkdir -- "$output"
mkdir -- "$output/project"
cp -- "$proof_dir"/{client.json,zean.json,Common.lean,Helpers.lean,StepHelpers.lean,Need.lean,Skip.lean,U8v.lean,Uvarint.lean,Varint.lean,CompactBytes.lean,TagBuffer.lean} "$output/project/"

awk '
    BEGIN {
        print "const std = @import(\"std\");"
        print ""
        want["need"] = 1
        want["u8v"] = 1
        want["uvarint"] = 1
        want["varint"] = 1
        want["varlong"] = 1
        want["compactSpan"] = 1
        want["compactBytes"] = 1
        want["compactString"] = 1
        want["tagBuffer"] = 1
        want["skip"] = 1
    }
    /^pub const ProtoError = error\{$/ {
        proto_matches++
        in_proto = 1
        print
        next
    }
    in_proto {
        print
        if (/^\};$/) {
            in_proto = 0
            print ""
        }
        next
    }
    /^pub const Decoder = struct \{$/ {
        dec_matches++
        in_dec = 1
        print
        next
    }
    in_dec && /^\};$/ {
        if (copying) exit 1
        in_dec = 0
        print
        next
    }
    in_dec && /^    (data|pos): / {
        field_matches++
        print
        next
    }
    in_dec && /^    (pub )?fn [A-Za-z0-9_]+\(/ {
        line = $0
        sub(/^    (pub )?fn /, "", line)
        sub(/\(.*/, "", line)
        if (line in want) {
            seen[line]++
            copying = 1
            print ""
            print
            next
        }
    }
    copying {
        print
        if (/^    \}$/) copying = 0
        next
    }
    END {
        if (proto_matches != 1 || dec_matches != 1 || field_matches != 2 || copying) exit 1
        for (name in want) {
            if (seen[name] != 1) exit 1
        }
        print ""
        print "export fn check_need(d: *Decoder, n: usize) bool {"
        print "    d.need(n) catch return false;"
        print "    return true;"
        print "}"
        print ""
        print "export fn decode_uvarint(d: *Decoder, out: *u64) bool {"
        print "    out.* = d.uvarint() catch return false;"
        print "    return true;"
        print "}"
        print ""
        print "export fn decode_varint(d: *Decoder, out: *i32) bool {"
        print "    out.* = d.varint() catch return false;"
        print "    return true;"
        print "}"
        print ""
        print "export fn decode_varlong(d: *Decoder, out: *i64) bool {"
        print "    out.* = d.varlong() catch return false;"
        print "    return true;"
        print "}"
        print ""
        print "export fn decode_compact_bytes(d: *Decoder, out_slice: *[]const u8, out_present: *u8) bool {"
        print "    out_present.* = d.compactSpan(out_slice) catch return false;"
        print "    return true;"
        print "}"
        print ""
        print "export fn decode_compact_string(d: *Decoder, out_slice: *[]const u8, out_present: *u8) bool {"
        print "    out_present.* = d.compactSpan(out_slice) catch return false;"
        print "    return true;"
        print "}"
        print ""
        print "export fn decode_tag_buffer(d: *Decoder) bool {"
        print "    d.tagBuffer() catch return false;"
        print "    return true;"
        print "}"
        print ""
        print "export fn decode_skip(d: *Decoder, n: usize) bool {"
        print "    d.skip(n) catch return false;"
        print "    return true;"
        print "}"
    }
' "$proof_dir/../../src/protocol.zig" > "$output/project/decoders.zig" || {
    echo "Could not extract Decoder methods from src/protocol.zig" >&2
    exit 1
}

lake_args=()
if [[ -n ${LAKE:-} ]]; then
    if [[ $LAKE == */* && $LAKE != /* ]]; then
        LAKE=$PWD/$LAKE
    fi
    lake_args=(--lake "$LAKE")
fi
exec "${ZEAN:-zean}" verify-client --project "$output/project" --manifest client.json \
    --toolchain "$1" --output "$output/evidence" "${lake_args[@]}"
