<div align="center">
<pre>
     /\
    /||\
   / || \
  /  ||  \
 &lt;===++===&gt;
  \  ||  /
   \ || /
    \||/
     \/
      \
       )-&gt;&lt;
      (
       )-&gt;&lt;
      (
</pre>

<h1>kite</h1>

<p>
  <a href="https://github.com/addisonhuddy/kite/actions/workflows/ci.yml"><img src="https://github.com/addisonhuddy/kite/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/addisonhuddy/kite/actions/workflows/release.yml"><img src="https://github.com/addisonhuddy/kite/actions/workflows/release.yml/badge.svg" alt="Release"></a>
  <a href="https://github.com/addisonhuddy/kite/releases/latest"><img src="https://img.shields.io/github/v/release/addisonhuddy/kite?sort=semver&display_name=tag&label=version" alt="Version"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/addisonhuddy/kite" alt="License"></a>
</p>
</div>

**kite is a small Kafka CLI for scripts, CI, and AI agents.** Produce from
stdin, consume to stdout, manage topics, and inspect consumer group lag. It
speaks the Kafka protocol directly from a single Zig binary: no JVM,
librdkafka, or daemon.

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/addisonhuddy/kite/main/install.sh | sh
kite --version
```

To pin v0.6.0, pass `--version v0.6.0` after `sh -s --`.
The installer verifies release checksums. Binaries are available for Linux
and macOS on x86_64 and arm64. See [Releases](https://github.com/addisonhuddy/kite/releases)
and [installation options](https://github.com/addisonhuddy/kite/wiki/Installation) for pinned installs,
source builds, updates, and shell completions.

## Quickstart

Use a reachable Kafka 4.0+ broker where you can create, read, and write topics.
If you don't have a broker, [run a local one with Docker](https://github.com/addisonhuddy/kite/wiki/Local-Kafka-and-Troubleshooting#run-a-local-broker).
Replace `localhost:9092` with your broker's address if needed.

For sh, bash, or zsh:

```sh
export BOOTSTRAP_SERVERS=localhost:9092
topic=$(mktemp -u kite-quickstart-XXXXXXXX) &&
  kite topic create "$topic" &&
  printf 'hello\n' | kite produce "$topic" &&
  kite consume -o start -n 1 --idle 3s "$topic"
```

In fish, replace the `topic=` line with:

```fish
set topic (mktemp -u kite-quickstart-XXXXXXXX) &&
```

Each run creates a fresh topic. The last command prints `hello` to stdout.
Diagnostics and summaries go to stderr. `-o start` reads existing records;
`-n 1` caps the record count and `--idle 3s` stops the read if no record arrives.

![Kite v0.6.0 demo: peek at recent events, replay history as TSV, and tail a live stream with a sticky sparkline, partition heatstrip, and keyboard controls](examples/demo.gif)

## Commands

| Command | Use it to |
| --- | --- |
| `kite produce TOPIC` | Write plain text, TSV, JSON Lines, or CSV from stdin; optionally use a transaction. |
| `kite consume TOPIC` | Read records to stdout, optionally joining a Kafka 4.0 consumer group with `-g GROUP`. |
| `kite tail TOPIC` | Follow new records, starting at the end. |
| `kite peek TOPIC` | Preview up to 10 recent records, with a 1 s idle limit. |
| `kite replay TOPIC` | Read from the start, stopping after 5 s without a record. |
| `kite topic [list\|create\|update\|delete]` | Manage topics and topic settings. |
| `kite group [list\|describe]` | Inspect consumer groups and lag without changing offsets. |
| `kite cluster [list\|set\|init]` | Select or save named clusters. |
| `kite update [VERSION]` | Update the installed binary. |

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

### Produce a transaction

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

### Other command notes

Use `kite group list --format tsv` for headerless output on terminals.
Listings report stdout failures. Combined topic updates validate configuration
before growing partitions. If growth succeeds and applying settings fails,
retry the settings alone or repeat the same combined command.

When a transaction is updating a group's offsets, `kite consume -g GROUP` waits
for the transaction to commit or abort before resuming those partitions.
It can still read from partitions with stable offsets.

`-o start` starts at the beginning only for group partitions without a saved offset.
For a caught-up group, inspect offsets with `kite group describe GROUP` or run
`kite consume -o start -n 10 --idle 3s TOPIC` without `-g` to preview history without
changing group offsets.

For compatible brokers, `kite topic list` requires Metadata v12 after the
connection handshake. Produce and Fetch are checked for their respective commands.

Run `kite --help` for an overview, or `kite help <command>`, `kite --help <command>`,
or `kite <command> --help` for Core and Advanced/Protocol options. For example,
`kite topic create --help` and `kite group describe --help` show just that
action. Leading `-h`/`--help` never runs the command. Run `kite --version` or
`kite -V` without extra arguments.

kite supports PLAINTEXT, TLS, and SASL (PLAIN and SCRAM-SHA-256/512). It doesn't manage ACLs
or reset group offsets. For Confluent Schema Registry with JSON Schema, use
[wing](https://github.com/addisonhuddy/wing) in the pipeline.

CSV input accepts a UTF-8 BOM before the header. Column names must be unique,
and a closing quote must be followed by a comma or the end of the row.

`kite produce` checks for the topic before reading stdin. If it is missing,
Kite prompts when stderr is a terminal and `/dev/tty` is available, even with
piped input or `-q`. Otherwise, including when stderr is redirected, Kite
creates the topic without prompting. This can happen even if stdin is empty
or the input is invalid. Use `kite produce --require-existing TOPIC` in scripts
that should fail if a topic is missing instead of prompting or creating it.

### Connecting to brokers

Use brackets for IPv6 brokers, as in `kite topic list -b '[::1]:9092'`.
For TLS, use a DNS name covered by the broker certificate.
Named cluster settings override matching environment variables before validation.

### Producer partition changes

Producers use the partition count at startup for the entire stream, including
retries. After growing a topic, drain and restart all producers together.
Changing the partition count can move a key and affect ordering.

### Consumer positions and live controls

`-o/--offset` sets the starting position per partition: `start` (earliest
retained record), `end` (default), absolute `N`, `-N` offsets back from the end
(clamped to the earliest retained offset), or a timestamp lookback such as
`5m` (start at the first record at or after that time, or end if none match).
Lookbacks accept `ms`, `s`, `m`, or `h`. With `-g`, only `start` and `end`
are valid, and saved offsets take priority.

The convenience verbs use the same flags as consume. `peek` starts 10 offsets
back **per partition** and stops after 10 records total or 1 s idle; it is not
a globally sorted snapshot. Override the position or limits with `-o`, `--max`,
`--idle`, or `--follow`. For example, `kite replay -o 5m --format json events`
reads from five minutes ago until idle. No verb joins a group unless you pass
`-g`.

On a foreground terminal, consume shows a live status line on stderr
unless `--quiet` or `--verbose` is set. It stays at the bottom when records
and status share a terminal and there is room; otherwise status is inline.
When space allows, the line shows a recent throughput sparkline and, for
`-n`/`--max` reads, a progress bar. An ETA appears once a rate is available.

With a foreground terminal on stderr (unless `--quiet`), press `p` to
pause/resume after the current fetch; group heartbeats and commits continue.
Press `f` to cycle value, TSV, and JSON on terminal stdout. It never changes
piped output. Press `h` to show or hide the partition heatstrip. Status and
key feedback go only to stderr, and piped stdout never gets ANSI styling.

Pass `--heatstrip` to `kite produce`, `kite consume`, or a consume shortcut
such as `kite tail` to show the panel from startup instead of the single
status line. On produce it shows activity and flags skew; on consume it
shows lag from the current position
to the broker high watermark (which can include records not yet visible in
read-committed mode), flags stalled partitions with lag, and shows group
rebalance state. The panel is off by default and suppressed by `--quiet`
or `--verbose`.

Existing scripts can still use `-B`/`--from-beginning`, `--json`, `--csv`,
and `-t`; prefer `-o start`, `--format json`, `--format csv`, and `--idle`.

### Consumer limits and recovery

`--max` stops decoding at the last requested record and disables the default
5 s idle timeout for piped or redirected output. It can wait indefinitely for
the requested count; pair it with `--idle 3s` to stop early if no record arrives
for 3 seconds. Independent consumers bound each Fetch by the remaining idle
time. During leader recovery, metadata and a zero-wait Fetch can take up to
one extra idle interval, capped at one second. A standalone `--follow` exits
with an error if the topic ID changes.
Run again with `-o start` to read the replacement topic from the beginning.

Group consumers commit the leader epoch of the last consumed batch. On
resume and after leader changes, Kite checks known epochs when the broker
supports OffsetForLeaderEpoch v4. If the epoch ends before the saved position,
Kite stops so you can investigate log truncation before resetting the group.
If a topic is deleted and recreated while a group consumer is running, Kite
resets cursors for the new topic ID instead of reusing or committing offsets
from the replaced topic. Before releasing revoked partitions, Kite retries
retriable revoke-commit errors (such as `STALE_MEMBER_EPOCH` or
`REQUEST_TIMED_OUT`, rediscovering the coordinator on request timeout) up to
the 30 s rebalance timeout, then releases the partitions so rebalancing does
not stall. If fencing, a failed revoke commit, or an exit-time drain leaves
uncommitted offsets unrecovered, Kite reports a commit failure instead of
exiting 0.

With `--group` and `--idle`, Kite snapshots end offsets before the first
assignment starts the idle clock. If assignment setup uses up the window before
any Fetch is sent, Kite makes a bounded zero-wait check for queued records below
those offsets. Records at or beyond the snapshot are left for a later read.
If a partition has no usable snapshot, Kite skips its fallback check and warns
on stderr that queued records were deferred.

## Documentation

- [GitHub wiki](https://github.com/addisonhuddy/kite/wiki): setup, configuration, recipes, and troubleshooting.
- [Architecture](https://github.com/addisonhuddy/kite/wiki/Architecture) and [code paths](https://github.com/addisonhuddy/kite/wiki/Code-Paths): how kite works.
- [Agent reference](llms.txt): concise command and output contracts.
- [Contributing](CONTRIBUTING.md) and [testing](TESTING.md): build and validate changes.

kite is licensed under the [Apache License 2.0](LICENSE).
