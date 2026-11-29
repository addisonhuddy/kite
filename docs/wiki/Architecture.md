# Architecture

kite is a single-process, single-threaded Kafka CLI. A command turns arguments, local configuration, and (for produce) stdin into requests on the native Kafka wire protocol. The Kafka broker owns the durable log, transactions, and group offsets; kite owns the process's connections, retry state, and cursors. It does not run a daemon or use a Kafka client library.

This map uses [a pinned source snapshot](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/main.zig) so line references remain stable. See [Code paths](Code-Paths.md) for the ordering of calls.

## System map

```mermaid
flowchart LR
    Args["Args, environment, and config files"] --> CLI["cli.zig / config.zig"]
    CLI --> Main["main.zig: command handlers"]
    Input["stdin"] --> Main
    Main --> Consume["consumer.zig: seek, fetch, group loop"]
    Main --> Client["client.zig: metadata, routing, producer, admin"]
    Consume --> Client
    Consume --> Protocol["protocol.zig: schemas and record batches"]
    Client --> Protocol
    Client --> Transport["transport.zig: TCP/TLS and request frames"]
    Transport <--> Kafka["Kafka brokers"]
    Consume --> Output["stdout: records"]
    Main --> Output
    Main --> Diagnostics["stderr: status and diagnostics"]
```

Produce, topic, and group inspection commands go from the CLI straight to the client. Consume inserts a cursor and group-state layer between the CLI and the client. Cluster commands operate on local files; self-update uses the installer, not Kafka.

## Where to start reading

| Layer | Source | Owns |
| --- | --- | --- |
| Command boundary | [main.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/main.zig#L161), [cli.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/cli.zig#L198) | Dispatch, flag parsing and conflicts, stdio, process exit, signals |
| Configuration | [config.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/config.zig#L326), [yaml.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/yaml.zig) | File discovery, named-cluster selection, precedence, validation, config origins |
| Broker client | [client.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/client.zig#L79) | Bootstrap, advertised brokers, partition leaders, connection pool, producer and coordinator RPCs, admin calls |
| Consumer | [consumer.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/consumer.zig#L77) | Per-partition cursors, ListOffsets/Fetch, assignment and commit state, record emission |
| Wire format | [protocol.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/protocol.zig#L227), [decompress.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/decompress.zig) | Kafka primitives and tagged fields, request schemas, CRC-32C and Record Batch v2, bounded gzip/Snappy/LZ4 decode; no zstd |
| Network and auth | [transport.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/transport.zig#L212), [scram.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/scram.zig) | TCP deadlines and I/O, TLS, frame boundaries and correlation IDs; SCRAM proof generation and verification |
| Record and terminal I/O | [json.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/json.zig), [csv.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/csv.zig), [stats.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/stats.zig), [term.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/term.zig) | JSON scanning, CSV conversion, throughput stats, color and the cluster picker |

## Connections and Kafka API versions

A bootstrap address provides the first control connection, not a permanent destination for every request. `Client.bootstrap` tries configured addresses; a connection runs TCP, then TLS if configured, SASL if configured, and ApiVersions. Metadata provides advertised addresses, controller, topic ID, and the partition-to-leader map. Produce and Fetch use leader connections, group operations discover a group coordinator, and transactional operations discover a transaction coordinator. Admin operations use metadata and controller discovery where needed.

[Request versions](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/src/protocol.zig#L33) are pinned, not selected by downgrading to the broker's highest advertised version. The base connection checks Produce v11, Metadata v12, Fetch v12, and ListOffsets v8. Command-specific operations can additionally require, for example, ConsumerGroupHeartbeat v1 or EndTxn v4. Kafka 4.0 is the compatibility baseline; another broker must implement the APIs the command uses.

`protocol.Encoder` and `Decoder` handle Kafka's big-endian primitives, varints, compact strings/arrays, and tag buffers. The transport sends length-prefixed payloads and checks response length and correlation ID. Flexible API messages and response headers have explicit exceptions (for example, ApiVersions v3 responds with an untagged header; SaslHandshake v1 is not flexible).

## State and buffer boundaries

- **Command-local.** Settings and temporary storage live for one process. The cluster picker and init/set commands are exceptions to read-only local configuration: they can write the current cluster or YAML file.
- **Producer.** Parsed input is staged in per-partition buffers, separate from the encoded batches retained until acknowledgments and retries settle. This is why resetting the input arena doesn't discard retry data or producer sequence numbers.
- **Consumer.** Per-partition cursors outlive the temporary fetch/response arena. Group cursors track fetch progress separately from the pending commit; the loop flushes stdout before submitting a commit. Nothing in Kafka can tell whether the downstream pipe reader acted on those bytes.
- **Transport.** Control, leader, and coordinator roles have distinct routing needs. Group heartbeats are single-flight and make progress through the same event loop as fetches, including during eligible network waits, rather than through a background thread.
- **Broker.** Producer identity, transaction outcome, and committed group offsets are broker authority. Losing an acknowledgment isn't proof that a write or commit didn't happen.

## Development checks

[build.zig](https://github.com/addisonhuddy/kite/blob/2ed99dfa252d1a8a0fde15dbeec97e4b108d1e3f/build.zig) makes a stripped `ReleaseSmall` binary by default. [Testing kite](https://github.com/addisonhuddy/kite/blob/main/TESTING.md) distinguishes unit tests, offline CLI and completion checks, and real or scripted broker integration tests. The Linux x86_64 size check in CI enforces the one-megabyte limit on the default build. See [Code paths](Code-Paths.md) to follow a command and pick the right test layer.
