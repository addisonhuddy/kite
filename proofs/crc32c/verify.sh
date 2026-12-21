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
cp -- "$proof_dir"/{client.json,zean.json,Proofs.lean} "$output/project/"

awk '
    /^inline fn crc32cBit\(/ {
        helpers++
        copying = 1
    }
    /^fn crc32cTableEntry\(/ {
        roots++
        copying = 1
        sub(/^fn /, "export fn ")
    }
    copying { print }
    copying && /^}$/ { copying = 0 }
    END { if (roots != 1 || helpers != 1 || copying) exit 1 }
' "$proof_dir/../../src/protocol.zig" > "$output/project/crc32c.zig" || {
    echo "Could not extract crc32cTableEntry and crc32cBit from src/protocol.zig" >&2
    exit 1
}

lake_args=()
if [[ -n ${LAKE:-} ]]; then
    lake_args=(--lake "$LAKE")
fi
exec "${ZEAN:-zean}" verify-client --project "$output/project" --manifest client.json \
    --toolchain "$1" --output "$output/evidence" "${lake_args[@]}"
