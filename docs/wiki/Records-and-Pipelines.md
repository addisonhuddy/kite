# Records and pipelines

These examples assume a configured cluster (see [Configuration](Configuration.md)). Sample inputs are in [examples/data](https://github.com/addisonhuddy/kite/tree/main/examples/data). Run `kite produce --help` or `kite consume --help` for every flag.

## Produce records

```sh
printf 'hello\n' | kite produce events
printf 'user-42\tsigned in\n' | kite produce -H 'source: import' events
kite produce --csv --key user_id events < examples/data/events.csv
kite produce --txn import-1 events < examples/data/lines.txt
tail -f app.log | kite produce logs
```

Produce sends summaries and diagnostics to stderr, not stdout. If the topic is missing, kite prompts when stderr is a terminal and it can open the controlling terminal; **piping stdin alone does not bypass that prompt**. Otherwise it attempts to create the topic with broker defaults. Broker policy or ACLs can still refuse the create. Consume never creates topics.

Produce batches records and uses broker deduplication for retries by default. Idempotence isn't end-to-end exactly-once processing. With `--txn ID`, EOF commits the input as one transaction; malformed input, failures, or an interrupt before commit trigger abort. If commit was sent but cannot be confirmed on interruption, kite reports an unknown result and exits 130 rather than trying to abort. Transactions require `enable.idempotence=true` and broker-side `transaction.partition.verification.enable=true`.

## Consume records

```sh
kite consume -B -n 100 --idle 3s events                  # bounded batch
kite consume --partition 0 --offset 42 -n 10 --idle 3s events
kite consume -f events | grep ERROR                      # continuous pipe
kite consume -B --json events | jq -c 'select(.partition == 0) | .value'
kite consume -B --json src | kite produce --json dst    # copy key, headers, value
```

Without a group or explicit offset, consume starts at the latest offset for its isolation level. `-B` starts at the earliest available offset; `--offset N` applies to each selected partition, and `--partition P` selects just one. For group resume rules, see [Topics and consumer groups](Topics-and-Consumer-Groups.md#join-a-consumer-group).

- With no explicit bound, a terminal read follows and a pipe or file stops after 5 seconds without a record.
- `-n` caps **record count** and disables the default idle stop. Pair it with `--idle` so an empty topic doesn't wait indefinitely. Idle is silence, not a total runtime limit.
- `-f` never stops on idle and cannot be used with `--idle`. Use a separate wall-clock deadline when the script requires one.

Read-committed is the default, including for group reads. It skips aborted records and doesn't emit records at or beyond the last stable offset: an open transaction can hide records even with `-B`. Use `--read-uncommitted` to read up to the high watermark, including open and aborted records. Neither mode emits transaction markers. An idle stop is not proof that a complete snapshot was read.

## Record formats

| Format | Produce input | Consume output |
| --- | --- | --- |
| `auto` (default) | TAB-separated shapes below | Value alone if no key or headers, otherwise TAB-separated |
| `value` | Whole line as value; TAB isn't special | Value only |
| `tsv` | Same as `auto` | Always a key field (empty if null), then headers if any, then value |
| `json` / `--json` | One JSON object per line | One JSON object per record, with metadata |
| `csv` / `--csv` | RFC 4180 file with a header row | Not supported |

TAB-separated shapes:

```text
value
key<TAB>value
key<TAB>name: value<TAB>...<TAB>value
```

TAB and newline separators are not escaped; null and empty fields aren't always distinguishable. Use JSON for binary data or exact preservation of bytes. CSV uses the first row for names, emits each row as a JSON object with string fields, and supports quoted commas, embedded newlines, CRLF, and a UTF-8 BOM. `--key COL` uses one column as the key without removing it from the value. Repeat `-H 'name: value'` to attach static headers.

### JSON records

`kite consume --json` emits metadata along with the key, headers, and value:

```json
{"topic":"events","partition":1,"offset":7,"timestamp":1789579403024,"key":null,"headers":[{"key":"h","value":"v"}],"value":"line one"}
{"topic":"events","partition":1,"offset":8,"timestamp":1789579403025,"key_b64":"AP+A","headers":[{"key":"trace","value_b64":"gA=="}],"value_b64":"AYD+/w=="}
```

UTF-8 bytes become strings; invalid UTF-8 uses sibling fields with standard padded Base64: `key_b64` or `value_b64`, including on header entries. Current source preserves the distinction between tombstones and empty values; this fix is newer than v0.5.0. JSON payloads in Kafka are still bytes: to parse a string value containing JSON, use a tool such as `jq '.value | fromjson'`.

`kite produce --json` accepts the same shape; only `value` or `value_b64` is required. A JSON string is sent as decoded bytes; an object, array, number, or Boolean is sent as its original JSON text. A null value is a tombstone. Headers may be an object or an array of entries; use the array to preserve duplicate names or represent binary names/values. A consume-to-produce pipe doesn't preserve source partition, offset, timestamp, or inter-partition ordering. An invalid record stops produce: without a transaction, valid earlier records may already be written; with a transaction, the input is aborted instead.

## Schema Registry

kite doesn't connect to Schema Registry. For Confluent Schema Registry and JSON Schema, use [wing](https://github.com/addisonhuddy/wing) before produce and after consume:

```sh
wing write orders < examples/wing/orders.jsonl | kite produce --json orders
kite consume -B -n 2 --idle 3s --json orders | wing read | jq -c .value
```

Configure Kafka and Schema Registry separately. Set `pipefail` in shells that support it so the pipeline reports an upstream validation failure; it does not undo records already produced. See the [wing walkthrough](https://github.com/addisonhuddy/kite/tree/main/examples/wing) for broker setup, schema registration, and validation examples.

## Exit status and diagnostics

Exit 0 means success (including an idle stop or downstream closing a consume pipe), 1 means failure, and 130 signals an interrupted consume or transactional produce. Usage errors include the applicable help hint. `-q` suppresses progress and summaries, not warnings or errors; `-v` adds connection and retry details. `KITE_DEBUG=1` enables frame/TLS diagnostics; `KITE_TIME=1` enables producer timings. Terminal output may be styled; `NO_COLOR` or `KITE_COLOR=never` disables color.
