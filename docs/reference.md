# Connecting and CLI reference

## Connecting to brokers

Use brackets for IPv6 brokers, as in `kite topic list -b '[::1]:9092'`.
For TLS, use a DNS name covered by the broker certificate.
Named cluster settings override matching environment variables before validation.
For Confluent Cloud, see [cluster setup and client.properties reuse](confluent.md).

kite supports PLAINTEXT, TLS, and SASL (PLAIN, SCRAM-SHA-256/512, and OAUTHBEARER).
SCRAM requires the broker to advertise at least 4096 PBKDF2 iterations.
For OAUTHBEARER, set `sasl.mechanism=OAUTHBEARER` and provide an existing access
token using `SASL_OAUTHBEARER_TOKEN` or `sasl.oauthbearer.token`. Use
`security.protocol=SASL_SSL` to avoid sending the token in cleartext. kite
doesn't obtain or refresh the token.

For mutual TLS over TLS 1.3 (`SSL` or `SASL_SSL`), set
`ssl.keystore.location` (`SSL_KEYSTORE_LOCATION`) to a PEM certificate chain
with the client certificate first. Include an unencrypted P-256 or Ed25519
private key in the same PEM, or set `ssl.keystore.key` (`SSL_KEYSTORE_KEY`) to a
separate PEM key file. Restrict read permissions on files containing private
keys. Use `ssl.truststore.location` to configure trust for the broker certificate
when the system CA bundle does not contain its issuer.

For compatible brokers, `kite topic list` requires Metadata v12 after the
connection handshake. Produce and Fetch are checked for their respective commands.

## Client settings

Set these in a properties file or a cluster config, under the Kafka names.

| Key | Kite default | Java 4.0 default | Notes |
| --- | --- | --- | --- |
| `client.id` | `kite` | empty | Sent with every request. |
| `acks` | `all` | `all` | `0`, `1` or `all`; `0` and `1` need `enable.idempotence=false`. With `0`, a record counts as acknowledged once sent and may be lost. |
| `linger.ms` | `50` | `5` | Kite override: larger batches for piped input. |
| `batch.size` | `1048576` | `16384` | Kite override, as above. |
| `request.timeout.ms` | `30000` | `30000` | |
| `delivery.timeout.ms` | `120000` | `120000` | Raised to at least `linger.ms` + `request.timeout.ms`. |
| `retry.backoff.ms` | `100` | `100` | Doubles on each retry, with ±20% jitter. |
| `retry.backoff.max.ms` | `1000` | `1000` | |
| `fetch.max.bytes` | `52428800` | `52428800` | Per Fetch response. |
| `max.partition.fetch.bytes` | `1048576` | `1048576` | Per partition; a larger first batch is still returned. |
| `auto.commit.interval.ms` | `5000` | `5000` | Minimum gap between group commits; exit and revocation commit at once. |

Consume also defaults to `isolation.level=read_committed` (Java:
`read_uncommitted`), so aborted and open transactions stay hidden; pass
`--read-uncommitted` to see them.

## Topic and group commands

Use `kite group list --format tsv` for headerless output on terminals.
Listings report stdout failures. Combined topic updates validate configuration
before growing partitions. If growth succeeds and applying settings fails,
retry the settings alone or repeat the same combined command.

## Exit codes and machine-readable errors

All commands accept `--timeout DUR` (e.g. `5s`, `500ms`, `1m`) to enforce a wall-clock deadline and `--error-format text|json` (or `KITE_ERROR_FORMAT=json`) to emit fatal errors as a single JSON line on stderr while keeping stdout data-only:

```json
{"error":{"code":"auth_failed","retryable":false,"message":"authentication failed: ...","kafka_code":"SASL_AUTHENTICATION_FAILED"}}
```

| Exit code | Error `code` | Retryable | Meaning |
| --- | --- | --- | --- |
| `0` | — | — | Success |
| `1` | `runtime_error` | `false` | General runtime or I/O error |
| `2` | `invalid_usage`, `invalid_config`, `invalid_input` | `false` | Bad CLI flags, missing/invalid config, or malformed input |
| `3` | `broker_unreachable` | `true` | Unreachable broker, refused connection, DNS or network error |
| `4` | `auth_failed`, `unauthorized` | `false` | SASL/TLS authentication or Kafka ACL authorization failure |
| `124` | `timeout` | `true` | Command deadline (`--timeout`) or broker request timeout exceeded |
| `130` | `interrupted` | `false` | Interrupted by `SIGINT` / `SIGTERM` |

## Scope

Kite doesn't manage ACLs or reset group offsets. For Confluent Schema Registry
with JSON Schema, use [wing](https://github.com/addisonhuddy/wing) in the pipeline.

## Help and version

Run `kite --help` for an overview, or `kite help <command>`, `kite --help <command>`,
or `kite <command> --help` for Core and Advanced/Protocol options. For example,
`kite topic create --help` and `kite group describe --help` show just that
action. Leading `-h`/`--help` never runs the command. Run `kite --version` or
`kite -V` without extra arguments.
