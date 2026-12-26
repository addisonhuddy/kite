# Producing

## JSON Lines

To produce JSON Lines, pick the input format based on what each line represents:

```sh
# Raw JSON: the entire object is the Kafka message value.
printf '%s\n' '{"id":1,"value":"sale","price":100}' | kite produce --format value events

# JSON envelope: only "sale" is the value, with a separate key and headers.
printf '%s\n' '{"key":"1","value":"sale","headers":{"source":"app"}}' | kite produce --format json events
```

Use `--format json` for envelopes. To copy existing records and stop after 5 seconds
without a record:

```sh
kite replay --format json src | kite produce --format json dst
```

The producer ignores consume metadata (`topic`, `partition`, `offset`, `timestamp`)
and warns once per other unknown top-level field, up to 16 distinct fields.

## Produce a transaction

Send a batch of JSON Lines as one transaction:

```sh
printf '%s\n' '{"key":"a","value":"sale"}' '{"key":"b","value":"refund"}' |
  kite produce --format json --txn events-import-1 events
kite consume -o start --idle 3s events
```

Kite commits at end of input, so default (read-committed) consumers see none
of the transaction's records until it commits, even across partitions. A bad
line (such as malformed JSON with `--format json`) or Ctrl-C before the commit request
is sent makes Kite try to abort the whole transaction. If you interrupt a
commit already in flight, Kite exits 130 and reports an unknown outcome
rather than aborting. For debugging, run
`kite consume -o start --idle 3s --read-uncommitted events` to also see records
already written to Kafka from open or aborted transactions.

Pick a stable ID for each logical producer and use distinct IDs for producers
that run concurrently. Reusing an ID on restart lets Kafka fence the old
producer: once the new producer takes over, the old one can no longer write
or commit under that ID.

Kafka aborts a transaction that stays open past `transaction.timeout.ms`
(60,000 ms by default in Kite). To change it, put a line such as
`transaction.timeout.ms=120000` in a properties file and pass
`--config FILE` to `kite produce`. Allow enough time to finish sending the
batch and commit.

Transactions require `enable.idempotence=true` (Kite's default) and broker
`transaction.partition.verification.enable=true` (the Kafka 3.6+ default).

## Compression

`kite produce` sends uncompressed batches by default. Set `compression.type`
to `gzip`, `snappy`, `lz4`, or `zstd` in your config file (`none` turns it
off), for example in a properties file passed with `--config FILE`:

```properties
compression.type=zstd
```

`kite consume` decodes all of these codecs without any setting.

## CSV input

CSV input accepts a UTF-8 BOM before the header. Column names must be unique,
and a closing quote must be followed by a comma or the end of the row.

## Missing topics

`kite produce` checks for the topic before reading stdin. By default, it asks
the broker to auto-create a missing topic if the broker's
`auto.create.topics.enable` is enabled. Set `allow.auto.create.topics=false` in
the Kite config to disable this request. If the broker does not create the
topic, Kite reports it missing after the metadata retry window.

Use `kite produce --create TOPIC` to explicitly create a missing topic with
`CreateTopics`, even when broker auto-creation is disabled. Use
`kite produce --require-existing TOPIC` to fail without prompting or creating
the topic. These flags cannot be combined.

When creation is allowed and stderr is a terminal with `/dev/tty` available,
Kite prompts first, even with piped input or `-q`. Otherwise, including when
stderr is redirected, it requests creation without prompting. This can happen
even if stdin is empty or the input is invalid.

## Producer partition changes

Producers use the partition count at startup for the entire stream, including
retries. After growing a topic, drain and restart all producers together.
Changing the partition count can move a key and affect ordering.

For live producer status, see [the partition heatstrip](consuming.md#partition-heatstrip).
