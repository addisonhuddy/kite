<div align="center">
<img src="docs/logo.jpg" alt="Kite logo" width="220">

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

With Homebrew:

```sh
brew install addisonhuddy/tap/kite
```

Or use the standalone installer:

```sh
curl -fsSL https://raw.githubusercontent.com/addisonhuddy/kite/main/install.sh | sh
kite --version
```

To pin v0.7.1, pass `--version v0.7.1` after `sh -s --`.
The installer verifies release checksums. Binaries are available for Linux
and macOS on x86_64 and arm64. See [Releases](https://github.com/addisonhuddy/kite/releases)
and [installation options](https://github.com/addisonhuddy/kite/wiki/Installation) for pinned installs,
source builds, updates, and shell completions.

Install the agent skill with `npx skills add addisonhuddy/kite`.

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

### Confluent Cloud

With Kite v0.7.0 or later, use the setup wizard to verify and save a named cluster:

```sh
kite cluster init --confluent @cloud
kite topic list @cloud
```

The wizard can discover clusters through the Confluent CLI or use a Kafka
bootstrap server you enter. See the [Confluent Cloud guide](docs/confluent.md)
for API key setup and `client.properties` reuse.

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

Run `kite --help` for commands and `kite --version` for the installed version.
Kite supports PLAINTEXT, TLS (including mutual TLS), and SASL (PLAIN, SCRAM-SHA-256/512, and OAUTHBEARER); use [wing](https://github.com/addisonhuddy/wing) for Confluent Schema Registry with JSON Schema.

For scripts and AI agents, pass `--timeout DUR` to cap total wall-clock runtime and `--error-format json` (or `KITE_ERROR_FORMAT=json`) for single-line JSON errors on stderr (`{"error":{"code","retryable","message","kafka_code"?}}`). Exit codes distinguish retryable failures from stop conditions: `2` usage/config/input, `3` unreachable broker, `4` auth/TLS/ACL failure, `124` timeout, `1` other runtime errors, `130` interrupted. See [CLI reference](docs/reference.md#exit-codes-and-machine-readable-errors) and [llms.txt](llms.txt).

## Documentation

- [Producing](docs/producing.md): input formats, transactions, and partition changes.
- [Consuming](docs/consuming.md): offsets, live controls, limits, and recovery.
- [Connecting and CLI reference](docs/reference.md): broker connections, protocol requirements, and command notes.
- [Confluent Cloud](docs/confluent.md): discover and verify a cloud cluster or reuse client.properties.
- [Design Decisions and Tradeoffs](docs/design-decisions.md): why Kite uses one command loop, streams to stdout, and targets modern Kafka.
- [GitHub wiki](https://github.com/addisonhuddy/kite/wiki): setup, configuration, recipes, and troubleshooting.
- [Architecture](https://github.com/addisonhuddy/kite/wiki/Architecture) and [code paths](https://github.com/addisonhuddy/kite/wiki/Code-Paths): how kite works.
- [Agent reference](llms.txt): concise command and output contracts.
- [Contributing](CONTRIBUTING.md) and [testing](TESTING.md): build and validate changes.

kite is licensed under the [Apache License 2.0](LICENSE).
