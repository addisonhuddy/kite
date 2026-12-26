# Testing kite

## Unit tests

```sh
zig build test
```

This covers the wire encoders, record batches, properties parser, CSV reader,
SCRAM vectors, and the isolated CLI parser.

## CLI regression checks

The offline CLI checks require Python 3 with POSIX PTY support. Build first,
then run:

```sh
scripts/cli-check.sh
```

The script points `HOME`, `XDG_CONFIG_HOME`, and the working directory at an
empty temporary tree. It checks help pages and actionable parser errors
without a broker, and uses Python 3 to check delete prompts in a pseudo-terminal.

## Shell completions

```sh
scripts/completion-check.sh
```

For each of bash, zsh, and fish that is installed (others are skipped), the
script installs the completion file into a temporary `HOME` as the
[shell completion guide](https://github.com/addisonhuddy/kite/wiki/Installation#shell-completions) shows, then drives the shell's real
completion machinery (`_kite` under bash, `compinit` + a zpty-driven widget
under zsh, `complete -C` under fish). It checks command-specific flags and
values, such as `kite tail --off` suggesting `--offset`, `kite consume --format`
offering the supported formats, and `kite replay --heat` suggesting
`--heatstrip`. It also checks help targets and named-cluster completion.

## Binary size

```sh
scripts/check-size.sh
```

The default stripped binary must stay below 1 MB (1,000,000 bytes). `scripts/pack.sh` is an
optional UPX/LZMA packaging step.

## End-to-end tests

The broker-dependent checks live in `scripts/smoke.sh` and run in one of two
ways: against a broker you already have (this section), or inside a throwaway
Docker broker that `scripts/e2e-docker.sh` starts for you (next section). CI
uses the Docker harness.

### Existing Kafka 4.0+ broker

Point kite at a broker with `BOOTSTRAP_SERVERS` (or copy an [`examples/config/`](examples/config)
template to `./kite.properties` and set `bootstrap.servers` plus any
authentication), build, and run:

```sh
export BOOTSTRAP_SERVERS=localhost:9092
zig build
scripts/smoke.sh TOPIC
```

Pre-create the topic if broker auto-creation is disabled (consume never
creates topics). `smoke.sh` produces
marked plain and keyed records, consumes them from the beginning with an idle
timeout, compares the roundtrip, checks a JSON-envelope produce/consume roundtrip
(key, nested value, headers), and asserts that an out-of-range `--offset`
fails with offset diagnostics instead of replaying the partition.

### Docker harness

`scripts/e2e-docker.sh` runs the full suite against a real broker with no
setup beyond Docker, JDK 17+ (to compile the transaction fixture), and util-linux
`script` (for pseudo-terminal coverage). It pulls
`apache/kafka` (pinned tag), starts a
single-node KRaft container on `127.0.0.1:9092`, creates a `kite-e2e` topic,
and runs `smoke.sh` plus broker-dependent edge cases (a quickstart-style
round trip on a fresh topic, produce auto-creation with both terminal and
redirected stderr, empty or invalid input, and `-q`; named cluster prompts;
`--require-existing` with missing and existing topics; config opt-out and
explicit `--create`; `-n` vs `--idle`
stopping behaviour, early pipe closure,
`/dev/full` write errors, and `kite topic` management: create with
partitions/configs, `--if-not-exists`, partition growth, `--set`/`--unset`
verified via `kafka-configs.sh`, delete with `-y`, and `--if-exists`).
The suite also verifies transactional produce (`--txn` commit, empty stdin,
reuse, and abort on mid-stream error or SIGINT), and that standalone and group
consumers skip aborted and open transactions by default, that
`--read-uncommitted` exposes both without outputting markers, and that latest
offsets and group commits respect isolation. A Java producer also holds a
transactional offset update open during group assignment. The suite checks
that Kite resumes at the new offset after commit and the prior offset after abort.
It also checks that other partitions can drain while the transaction is open.

```sh
zig build
scripts/e2e-docker.sh
```

Environment overrides: `KITE_KAFKA_IMAGE` (default `apache/kafka:4.0.0`),
`KITE_E2E_TIMEOUT` (broker readiness deadline in seconds, default 120),
`KITE_E2E_KEEP=1` (keep the container for debugging). On failure the script
dumps the broker logs and always removes the container otherwise.

This runs in CI as the `e2e` job (blocking, after the unit job).

For a manual check of the live display on a terminal, run
`kite consume -o start -n 100 --idle 5s EXISTING_TOPIC` on a topic with a
continuing supply of records. Watch the sticky bottom status line, throughput
sparkline, and bounded progress/ETA. Press `h` to switch to the heatstrip and
back, `p` to pause and resume, and `f` to cycle terminal output formats.

Other behaviours worth checking by hand:

```sh
kite consume EXISTING_TOPIC           # bottom waiting row; Ctrl-C -> summary, exit 130
kite consume -o start EXISTING_TOPIC | head -2   # exits 0 promptly once head closes the pipe
kite consume -o start EXISTING_TOPIC | wc -l     # stops after 5 s idle
seq 1 100000 | kite produce EXISTING_TOPIC # live rate line, then produce summary with per-partition offsets
kite consume -b 127.0.0.1:1 EXISTING_TOPIC # 'connection refused by 127.0.0.1:1'
```

For compression coverage, produce batches with another client using `none`,
`gzip`, `snappy`, `lz4`, and `zstd`, and with `kite produce` under each
`compression.type`, then compare kite's output with the other client's:

```sh
zig-out/bin/kite consume -o start --idle 3s EXISTING_TOPIC | sort
```

## Debugging

Set `KITE_DEBUG=1` to dump frames and TLS details to stderr:

```sh
KITE_DEBUG=1 sh -c 'echo hi | ./zig-out/bin/kite produce EXISTING_TOPIC'
```
