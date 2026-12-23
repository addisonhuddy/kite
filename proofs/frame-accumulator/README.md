# Frame accumulator

Lean checks two scalar transitions used by `FrameAccumulator.step`:

- Once the four-byte prefix has been decoded to a `u32`, lengths below 4 are
  classified as malformed, lengths above 128 MiB as too large, and lengths
  in between (inclusive) as valid.
- For prefix or payload reads that report at most the remaining byte count,
  the new count is exactly the old count minus the bytes read. It stays in
  bounds, reaches zero exactly when the remaining bytes have arrived, and
  stays unchanged exactly when no bytes were read.

The live wrapper starts allocation only after accepting the length, and
resets to a fresh accumulator after the payload count reaches zero. The
proof does not certify the wrapper, including slice construction, handling
would-block and I/O errors, socket/TLS reads, allocation, ownership and reset,
or wire decoding (including prefix byte order, correlation IDs and tags).

## Run the proof

Use the pinned Zean, Zig 0.17.1 instrumented toolchain report and Lean 4.35.0
from [the sequence proof setup](../advance-sequence/README.md). The capture
target is baseline x86_64 Linux with scalar AIR; this does not verify Kite's
full binary.

From Kite's root, with an output directory that does not exist yet:

```sh
ZEAN=/path/to/zean/zig-out/bin/zean LAKE=/path/to/lake \
  bash proofs/frame-accumulator/verify.sh \
  /path/to/instrumented-zig/report.json /path/to/new/proof-run
```

The script extracts both helpers and their definitions from
[`src/transport.zig`](../../src/transport.zig). Zean checks AIR
correspondence, compares ordinary and instrumented objects, and replays the
Lean proofs. The theorem and axiom audit is in `proof-run/evidence/report.json`.
