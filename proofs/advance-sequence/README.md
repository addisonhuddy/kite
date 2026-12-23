# Sequence number wraparound

Lean checks that the Zean model of `Client.advanceSequence` returns the signed
32-bit value `(base + count) mod 2^31` for every nonnegative `i32` base and
every `usize` count on the 64-bit capture target.

The proof build extracts the current function body from
[`src/client.zig`](../../src/client.zig) into a standalone exported function.
There is no separate implementation to keep in sync. Zean captures the
extracted function with a separate instrumented build of Zig 0.17.1, the
same compiler version Kite uses. It compares object bytes produced with and
without capture enabled, checks the AIR correspondence certificate in Lean,
and replays the proof. This checks the extracted function's AIR model,
not Kite's full binary or the surrounding Kafka code.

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
ZEAN=/path/to/zean/zig-out/bin/zean bash proofs/advance-sequence/verify.sh \
  /path/to/instrumented-zig/report.json /path/to/new/proof-run
```

The run writes fresh AIR, generated Lean, and verification receipts under
`proof-run/evidence/`; see `report.json` there for the checked theorem and
its axiom dependencies. The scalar profile works on Linux x86_64 and does
not require the AArch64 macOS memory profile. The proof is opt-in; building
the instrumented compiler is not part of Kite CI or its normal build.
