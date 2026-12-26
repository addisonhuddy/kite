---
name: kite
description: Use the kite Kafka CLI to inspect topics, preview or stream records, replay retained history, produce records, manage topics, or check consumer group offsets and lag.
---

# kite v0.6.0

Use a reachable Apache Kafka 4.0+ broker and credentials authorized for the task. Install the CLI with Homebrew:

```sh
brew install addisonhuddy/tap/kite
```

Or use the standalone installer to pin v0.6.0:

```sh
curl -fsSL https://raw.githubusercontent.com/addisonhuddy/kite/v0.6.0/install.sh | sh -s -- --version v0.6.0
```

Verify with `kite --version`. Run `kite --help` or action-specific help such as `kite topic create --help`.

## Choose the cluster

- For a local broker, use `-b localhost:9092` per command or set `BOOTSTRAP_SERVERS=localhost:9092` in the environment.
- For named clusters, use `./kite.yaml` with a `clusters:` map. For example:

  ```yaml
  default: dev
  clusters:
    dev:
      bootstrap.servers: localhost:9092
  ```

  Run `kite cluster list --format json` to see the configured clusters and effective selection without connecting. Use `kite topic list --format json @dev` to check the broker. `@dev` selects that cluster for this run only; otherwise selection falls back to `KITE_TARGET`, saved current cluster, then YAML `default:`. `kite cluster set NAME` saves the current selection; `kite cluster init` is an interactive config wizard.
- `--config FILE` selects a specific YAML or properties file. Settings resolve as flags > selected cluster > environment > shared file settings > built-in defaults. For authenticated brokers, use an existing config or injected environment variables (`SECURITY_PROTOCOL`, `SASL_MECHANISM`, `SASL_USERNAME`, `SASL_PASSWORD`, optional PEM CA bundle via `SSL_TRUSTSTORE_LOCATION`). Don't put credentials in examples or logs.

## Read and inspect

Examples use the configured broker and an `events` topic; replace names with the intended targets.

| Goal | Command and behavior |
| --- | --- |
| Preview | `kite peek --format json events` starts 10 offsets back per partition and stops after 10 records total or 1 s idle. Not a globally sorted snapshot. |
| Follow | `kite tail --format json events` starts at the end and follows new records with no idle timeout. |
| Replay | `kite replay --format json events` starts at the earliest retained offset. Each fetched record resets the 5 s idle timer, so this is not a point-in-time snapshot and can run indefinitely on an active topic. Add `-n N` to cap records or use an external timeout to cap runtime. |
| Bound a sample | `kite consume -o start -n 10 --idle 3s --format json events` reads up to 10 records, stopping early after 3 s idle. `-n` alone can wait indefinitely. |
| List topics | `kite topic list --format json` returns one JSON object per topic; `-a` includes internal topics. |
| Inspect groups | `kite group list --all --format json` includes classic groups. `kite group describe --format tsv my-group` shows committed offsets, end offsets, lag, and members. End offsets and lag use the high watermark, not the last stable offset, so lag can be nonzero while an open transaction leaves nothing readable in read-committed mode. Neither command changes offsets. |

Consume and its shortcuts write records to stdout; choose an explicit `--format value`, `tsv`, or `json` (JSON Lines) for scripts. Diagnostics, summaries, and live TTY status go to stderr; piped stdout has no ANSI styling. Live keys require foreground terminal stderr and are disabled by `-q`: `p` pauses/resumes fetching, `h` toggles the partition heatstrip (disabled under `-v`), and `f` cycles formats only on terminal stdout. `-q` suppresses progress and summaries, not errors. Plain `consume` starts at the end and defaults to 5 s idle on piped/redirected stdout when `--max`, `--idle`, and `--follow` are absent.

## Produce and manage topics

```sh
printf '%s\n' 'hello' | kite produce --require-existing --format value events
```

Produce reads stdin and does not write to stdout. Use `--format value` for raw text or raw JSON, `--format tsv` for keyed tab-separated input, `--format json` for JSON Lines envelopes (e.g. `{"key":"1","value":"sale"}`), or `--format csv --key COLUMN` for keyed CSV input. Without `--require-existing`, a missing topic can be created before stdin is read, without prompting in noninteractive runs.

- Create deliberately with `kite topic create --if-not-exists events`.
- Change settings with `kite topic update --set retention.ms=604800000 events`; `--unset KEY` removes a setting and `-p N` only grows partitions. Growth can remap keys; coordinate draining and restarting producers.
- `kite topic delete -y events` bypasses confirmation and deletes data. Confirm the cluster and topic, and get explicit authorization before deleting or making other mutations.

## Kafka safety

- For read-only inspection, omit `-g`. `kite consume -g my-group -o start events` joins a Kafka 4.0 consumer group, resumes valid committed offsets, and commits progress after flushing stdout, not after downstream processing. `-o start` sets the initial position when there is no committed offset and resets to the earliest retained offset if a saved offset is out of range. Crashes can replay records; don't use an application's group just to preview data.
- Reads are **read committed** by default. Open transactions can keep later records invisible and cause an idle exit with no output. Use `--read-uncommitted` only when you intend to see open and aborted records too.
- Produce sends uncompressed batches unless the config file sets `compression.type` to `gzip`, `snappy`, `lz4`, or `zstd`.
- Produce is idempotent by default, but rerunning a command can still duplicate records. `--txn ID` commits records atomically at EOF for read-committed consumers; `--read-uncommitted` can see records while the transaction is open. Without `--require-existing`, topic auto-creation happens outside the transaction. Use distinct IDs for concurrent producers. If an interrupt leaves a commit outcome unknown, verify it before retrying.

## References

- [Agent reference (llms.txt)](https://github.com/addisonhuddy/kite/blob/v0.6.0/llms.txt)
- [Connecting and CLI reference](https://github.com/addisonhuddy/kite/blob/main/docs/reference.md) and [config examples](https://github.com/addisonhuddy/kite/tree/v0.6.0/examples/config)
- [Consuming](https://github.com/addisonhuddy/kite/blob/main/docs/consuming.md) and [producing](https://github.com/addisonhuddy/kite/blob/main/docs/producing.md)
