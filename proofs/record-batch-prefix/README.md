# Record batch v2 produce prefix

Lean checks that the 21 bytes produced by the live
`recordBatchPrefixByte` helper are, in order: eight zero bytes (the broker
assigns the base offset), the four big-endian batch length bytes, four
`0xff` bytes (leader epoch −1), the magic byte 2, and the four big-endian
CRC bytes. The theorem covers every 32-bit input bit pattern for the length
and CRC. `encodeRecordBatch` uses these bytes at compile-time indices 0
through 20 and appends the body.

The proof checks the scalar AIR model of the byte helper, not CRC
calculation, computation of the length input, encoder I/O, or decoding.
It does not verify Kite's full binary.
Kafka protocol behavior remains covered by Specular and end-to-end tests.

## Run the proof

Use the pinned Zean checkout, Zig 0.17.1 instrumented toolchain report, and
Lean 4.35.0 described in [the sequence proof setup](../advance-sequence/README.md).
This proof uses scalar AIR on baseline x86_64 Linux; it does not require the
AArch64 macOS memory capture target.

From Kite's root (the output directory must not exist yet):

```sh
ZEAN=/path/to/zean/zig-out/bin/zean LAKE=/path/to/lake \
  bash proofs/record-batch-prefix/verify.sh \
  /path/to/instrumented-zig/report.json /path/to/new/proof-run
```

The script extracts the helper from
[`src/protocol.zig`](../../src/protocol.zig). Zean compares ordinary and
instrumented objects, checks the AIR correspondence certificate, and replays
the proof. See `proof-run/evidence/report.json` for the checked theorem and
its axiom dependencies.
