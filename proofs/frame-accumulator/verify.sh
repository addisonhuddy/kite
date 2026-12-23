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
    /^pub const max_response_len: / { limit++; print }
    /^const FrameLengthStatus = / { status++; print }
    /^fn frameLengthStatus\(/ { classify++; copying = 1 }
    /^fn frameRemaining\(/ { advance++; copying = 1 }
    copying { sub(/^fn /, "export fn "); print }
    copying && /^}$/ { copying = 0 }
    END { if (limit != 1 || status != 1 || classify != 1 || advance != 1 || copying) exit 1 }
' "$proof_dir/../../src/transport.zig" > "$output/project/frame_accumulator.zig" || {
    echo "Could not extract frame transitions from src/transport.zig" >&2
    exit 1
}

lake_args=()
if [[ -n ${LAKE:-} ]]; then
    lake_args=(--lake "$LAKE")
fi
exec "${ZEAN:-zean}" verify-client --project "$output/project" --manifest client.json \
    --toolchain "$1" --output "$output/evidence" "${lake_args[@]}"
