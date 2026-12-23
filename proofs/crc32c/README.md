# CRC-32C software table

Lean checks all 256 inputs to the live `crc32cTableEntry` helper against eight
reflected Castagnoli steps. Each step shifts the remainder right and XORs in
`0x82F63B78` if the previous remainder was odd. The software fallback uses
the helper at compile time to build its lookup table; the runtime loop uses
one lookup per byte.

The theorem covers table-entry generation. It does not prove the runtime
lookup loop or the initial and final XOR conventions; Zig tests compare the
fallback and dispatch against known vectors and the standard-library
implementation. The x86 SSE4.2 and Arm CRC paths use inline assembly, which
is outside Zean's admitted vocabulary.

## Run the proof

Use the pinned Zean checkout, Zig 0.17.1 instrumented toolchain report, and
Lean 4.35.0 described in [the sequence proof setup](../advance-sequence/README.md).
This proof uses scalar AIR on baseline x86_64 Linux and does not verify
Kite's full binary.

From Kite's root (the output directory must not exist yet):

```sh
ZEAN=/path/to/zean/zig-out/bin/zean LAKE=/path/to/lake \
  bash proofs/crc32c/verify.sh \
  /path/to/instrumented-zig/report.json /path/to/new/proof-run
```

The script extracts the helper from
[`src/protocol.zig`](../../src/protocol.zig). Zean compares ordinary and
instrumented objects, checks the AIR correspondence certificate, and replays
the proof. See `proof-run/evidence/report.json` for the theorem and its axiom
dependencies.
