# examples/

These are copy-pasteable stdin inputs and `kite.properties` templates. They
are not part of the build; the release artifact is `zig-out/bin/kite`.

For streaming input, `{ printf 'one\ntw'; sleep 1; printf 'o\n'; } | kite produce events`
sends `one` after the linger wait even while `two` is incomplete. After increasing
the partition count, restart producers together to pick up the new routing.

## Contents

- `data/` — plain lines, keyed/header TSV rows, and CSV files for `--format csv`
  with or without `--key`.
  For example, `printf '"id","name"\n1,Ada\n' | kite produce --format csv --key id users`
  uses the unique column name `id` as the key.
- `wing/` — Confluent Schema Registry and JSON Schema walkthrough, fixtures,
  and a rerunnable kite + wing example.
- `config/` — templates for PLAINTEXT, SSL, SASL_SSL + PLAIN, and SASL +
  SCRAM. Copy one to `./kite.properties` or
  `~/.config/kite/kite.properties`, then edit the broker and credentials.
  For IPv6 loopback, try `kite topic list -b '[::1]:9092'`.
- `demo.tape` — [VHS](https://github.com/charmbracelet/vhs) script for the
  README's `demo.gif`, showing `peek`, `replay`, and `tail` with live terminal
  controls. Re-record from the repo root with `vhs examples/demo.tape` (needs
  `kite` on `PATH` and a disposable Kafka 4.0+ broker on `localhost:9092`;
  the tape deletes and recreates the `events` topic).

## Raw JSON values vs. JSON record envelopes

```sh
# Store the full JSON object as the record value.
printf '%s\n' '{"id":1,"value":"sale","price":100}' | kite produce --format value events

# Store "sale" as the value with a separate Kafka key and headers.
printf '%s\n' '{"key":"1","value":"sale","headers":{"source":"app"}}' | kite produce --format json events

# Copy existing records and stop after 5 seconds without a record.
kite replay --format json events | kite produce --format json events-copy
```

`--format json` expects `value` or `value_b64` in the envelope. It ignores consume metadata
and warns once per other unknown top-level field, up to 16 distinct fields.
To keep every field of a raw JSON object as part of the value, use `--format value`.

## Bounded reads and topic recreation

`kite consume -o start -n 10 --idle 500ms orders` stops at ten records or after 500 ms
of inactivity. Leader recovery can take up to 500 ms more in this example.
If `kite consume --follow orders` reports a recreated topic,
run `kite consume -o start --follow orders` to include its first records.

See [Records and pipelines](https://github.com/addisonhuddy/kite/wiki/Records-and-Pipelines)
for more recipes.

To inspect a broker that exposes only metadata after the handshake, run
`kite topic list -b localhost:9092`. Listing requires Metadata v12.

## Resuming a consumer group

If Kite reports log truncation, compare `kite group describe orders-worker`
with the reported epoch end before choosing a new group position.

Run `kite consume -v -g orders-worker orders` to resume processing. If you see
`waiting for stable offsets`, a transaction is updating the group's position.
Run `kite group describe orders-worker` in another terminal to inspect the
last committed offsets while the transaction resolves.

Use `kite group describe orders-worker --format tsv` for headerless rows.
To grow a topic and change retention, run
`kite topic update -p 6 --set retention.ms=3600000 orders`. Repeating the
command with six existing partitions applies the settings again.
