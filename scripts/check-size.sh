#!/usr/bin/env bash
# Hard gate: zig-out/bin/kite must stay under 1.5 MB (1,500,000 bytes).
set -euo pipefail
cd "$(dirname "$0")/.."

BIN=${1:-zig-out/bin/kite}
MAX=1500000
size=$(stat -c%s "$BIN" 2>/dev/null || stat -f%z "$BIN")
echo "$BIN: $size bytes"
if [ "$size" -ge "$MAX" ]; then
    echo "FAIL: $BIN is over 1.5 MB ($size >= $MAX)" >&2
    exit 1
fi
echo "ok: under 1.5 MB"
