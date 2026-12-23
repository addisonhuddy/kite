# Wire decoders

Lean checks the Zean `nested-calls` memory model of the wire decoders in
[`src/protocol.zig`](../../src/protocol.zig) (`need`, `u8v`, `uvarint`,
`varint`, `varlong`, `compactBytes`, `compactString`, `tagBuffer`, and `skip`)
for bounds safety, cursor advancement, and overflow behavior:

- `need`: checks `d.pos <= d.data.len` and `n <= d.data.len - d.pos` without
  addition overflow, returning `error.Truncated` otherwise while leaving the
  decoder unchanged.
- `skip` and `u8v`: advance `d.pos` only when bytes remain in bounds and never
  read out of range.
- `uvarint`: terminates in at most 10 bytes, advances `d.pos` within
  `d.data.len`, rejects tenth-byte overflow (`shift == 63` with `b > 1`), and
  never shifts by an invalid width.
- `varint` and `varlong`: propagate `uvarint` truncation/overflow and decode
  signed 32-bit and 64-bit ZigZag values without signed-overflow faults.
- `compactBytes` and `compactString` (via `compactSpan`): handle null (`0`),
  non-null length `n - 1`, bounds/overflow checks, and slice extraction within
  `d.data`.
- `tagBuffer`: loops over `count` tagged fields, advancing `d.pos` within
  `d.data.len` across each tag/size `uvarint` and payload skip, propagating
  truncation and overflow.

The proof build extracts `ProtoError` and the `Decoder` methods directly from
[`src/protocol.zig`](../../src/protocol.zig) into a standalone capture harness.
There is no separate implementation to keep in sync. Zean captures the
extracted functions with a separate instrumented build of Zig 0.17.1, the
same compiler version Kite uses, on the 64-bit `aarch64-macos` memory profile.
It compares object bytes produced with and without capture enabled, checks the
AIR correspondence certificate in Lean, and replays the proofs. This checks
the extracted decoders' AIR model, not Kite's full binary or Kafka protocol
semantics, which remain covered by Specular and the e2e tests.

## Run the proof

Use [Zean](https://github.com/okcontract/zean/tree/786dc6bf87afe55f49877adf85d7b6c834c107a0)
at commit `786dc6bf87afe55f49877adf85d7b6c834c107a0`. Follow its
[instrumented compiler instructions](https://github.com/okcontract/zean/blob/786dc6bf87afe55f49877adf85d7b6c834c107a0/docs/toolchain.md)
to produce a `report.json`. This requires Zig 0.17.1, LLVM/Clang/LLD 22
development libraries, CMake, and Ninja. In the Zean checkout, run
`zig build -Doptimize=fast` with Zig 0.17.1 to build the development CLI.
Install Lean 4.35.0 with `elan toolchain install leanprover/lean4:v4.35.0`
or supply the pinned Lake executable in `LAKE`.

From Kite's root (the output directory must not exist yet):

```sh
ZEAN=/path/to/zean/zig-out/bin/zean bash proofs/wire-decoders/verify.sh \
  /path/to/instrumented-zig/report.json /path/to/new/proof-run
```

The run writes fresh AIR, generated Lean, and verification receipts under
`proof-run/evidence/`; see `report.json` there for the checked theorems and
their axiom dependencies. The proof is opt-in; building the instrumented
compiler is not part of Kite CI or its normal build.
