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
    /^pub const Client = struct \{$/ { in_client = 1 }
    /^\};$/ {
        if (copying) exit 1
        in_client = 0
    }
    in_client && /^    fn advanceSequence\(base_seq: i32, count: usize\) i32 \{$/ {
        matches++
        copying = 1
        sub(/^    fn /, "export fn ")
        print
        next
    }
    copying {
        if (/^    }$/) copying = 0
        sub(/^    /, "")
        print
    }
    END { if (matches != 1 || copying) exit 1 }
' "$proof_dir/../../src/client.zig" > "$output/project/advance_sequence.zig" || {
    echo "Could not extract Client.advanceSequence from src/client.zig" >&2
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
