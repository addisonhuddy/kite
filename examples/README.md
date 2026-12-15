# examples/

These are copy-pasteable stdin inputs and `kite.properties` templates. They
are not part of the build; the release artifact is `zig-out/bin/kite`.

## Contents

- `data/` — plain lines, keyed/header TSV rows, and CSV files for `--csv` and
  `--csv --key`.
- `wing/` — Confluent Schema Registry and JSON Schema walkthrough, fixtures,
  and a rerunnable kite + wing example.
- `config/` — templates for PLAINTEXT, SSL, SASL_SSL + PLAIN, and SASL +
  SCRAM. Copy one to `./kite.properties` or
  `~/.config/kite/kite.properties`, then edit the broker and credentials.
- `demo.tape` — [VHS](https://github.com/charmbracelet/vhs) script for the
  README's `demo.gif`. Re-record from the repo root with
  `vhs examples/demo.tape` (needs `kite`, `jq`, and a broker on
  `localhost:9092`).

## Bounded reads and topic recreation

`kite consume -B -n 10 -t 500ms orders` stops at ten records or after 500 ms
of inactivity. Leader recovery can take up to 500 ms more in this example.
If `kite consume --follow orders` reports a recreated topic,
run `kite consume -B --follow orders` to include its first records.

See the [Common recipes](../README.md#common-recipes) section in the main
README for the canonical cookbook.

## Resuming a consumer group

If Kite reports log truncation, compare `kite group describe orders-worker`
with the reported epoch end before choosing a new group position.

Run `kite consume -v -g orders-worker orders` to resume processing. If you see
`waiting for stable offsets`, a transaction is updating the group's position.
Run `kite group describe orders-worker` in another terminal to inspect the
last committed offsets while the transaction resolves.
