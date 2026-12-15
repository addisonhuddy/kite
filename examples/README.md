# examples/

These are copy-pasteable stdin inputs and `kite.properties` templates. They
are not part of the build; the release artifact is `zig-out/bin/kite`.

## Contents

- `data/` — plain lines, keyed/header TSV rows, and CSV files for `--csv` and
  `--csv --key`.
  For example, `printf '"id","name"\n1,Ada\n' | kite produce --csv --key id users`
  uses the unique column name `id` as the key.
- `wing/` — Confluent Schema Registry and JSON Schema walkthrough, fixtures,
  and a rerunnable kite + wing example.
- `config/` — templates for PLAINTEXT, SSL, SASL_SSL + PLAIN, and SASL +
  SCRAM. Copy one to `./kite.properties` or
  `~/.config/kite/kite.properties`, then edit the broker and credentials.
  For IPv6 loopback, try `kite topic list -b '[::1]:9092'`.
- `demo.tape` — [VHS](https://github.com/charmbracelet/vhs) script for the
  README's `demo.gif`. Re-record from the repo root with
  `vhs examples/demo.tape` (needs `kite`, `jq`, and a broker on
  `localhost:9092`).

See the [Common recipes](../README.md#common-recipes) section in the main
README for the canonical cookbook.

To inspect a broker that exposes only metadata after the handshake, run
`kite topic list -b localhost:9092`. Listing requires Metadata v12.

## Resuming a consumer group

Run `kite consume -v -g orders-worker orders` to resume processing. If you see
`waiting for stable offsets`, a transaction is updating the group's position.
Run `kite group describe orders-worker` in another terminal to inspect the
last committed offsets while the transaction resolves.

Use `kite group describe orders-worker --format tsv` for headerless rows.
To grow a topic and change retention, run
`kite topic update -p 6 --set retention.ms=3600000 orders`. Repeating the
command with six existing partitions applies the settings again.
