# Configuration

For a one-off connection, use `kite topic list -b localhost:9092` or export `BOOTSTRAP_SERVERS`. For reusable settings, use `kite.properties` or `kite.yaml`. [Example configurations](https://github.com/addisonhuddy/kite/tree/main/examples/config) cover plaintext, TLS, and SASL.

## File and value precedence

`--config FILE` takes precedence over `$KAFKA_PROPERTIES`. An explicit missing file is an error. If neither is set, kite uses the first file found, in this order:

1. `./kite.yaml`, then `./kite.properties`
2. `$XDG_CONFIG_HOME/kite/kite.yaml`, then `$XDG_CONFIG_HOME/kite/kite.properties`
3. `~/.config/kite/kite.yaml`, then `~/.config/kite/kite.properties`

A file isn't needed if a flag or the environment supplies the brokers and no named cluster is selected. For individual settings, highest precedence wins:

**Flags → selected cluster settings → environment → YAML base/defaults or properties file → built-in defaults.**

A selected cluster can supply its own `bootstrap.servers`, overriding ambient `BOOTSTRAP_SERVERS`. Environment variables still fill in keys the selected cluster doesn't set. Pass `-v` on a broker command to see configuration origins; passwords are redacted.

| Property | Environment variable | Default |
| --- | --- | --- |
| `bootstrap.servers` | `BOOTSTRAP_SERVERS` | Required; comma-separated `host:port` |
| `security.protocol` | `SECURITY_PROTOCOL` | `PLAINTEXT`; also `SSL`, `SASL_SSL`, `SASL_PLAINTEXT` |
| `sasl.mechanism` | `SASL_MECHANISM` | Required for SASL; `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` |
| `sasl.username`, `sasl.password` | `SASL_USERNAME`, `SASL_PASSWORD` | Required with a SASL mechanism |
| `ssl.truststore.location` | `SSL_TRUSTSTORE_LOCATION` | System CAs; optionally a PEM bundle |
| `batch.size` | — | 1,048,576 bytes per producer partition buffer |
| `linger.ms` | — | 50 ms before flushing pending records when stdin stalls |
| `fetch.max.bytes` | — | 8,388,608 requested bytes per fetch |
| `fetch.max.wait.ms` | — | 500 ms maximum broker wait for a fetch |
| `enable.idempotence` | — | `true`, deduplicating retried producer batches |
| `transaction.timeout.ms` | — | 60,000 ms for `produce --txn` |

Prefer `SASL_SSL` for remote SASL connections, and don't commit credentials. If supplying passwords through a config file, restrict its permissions.

## Named clusters

The YAML parser accepts block mappings, plain or quoted scalars, and comments; it rejects sequences, flow syntax, anchors, and block scalars. A properties file is a `key=value` subset and does not define named clusters.

```yaml
default: dev
defaults:
  linger.ms: 20
clusters:
  dev:
    bootstrap.servers: localhost:9092
  prod:
    bootstrap.servers: kafka.example.com:9092
    security.protocol: SASL_SSL
    sasl.mechanism: SCRAM-SHA-512
    sasl.username: example-user
```

Cluster selection is separate from settings precedence: **`@NAME` → `KITE_TARGET` → saved current cluster → YAML `default:`**. Unknown explicit names are errors. A stale saved choice is ignored with a warning. Names use letters, digits, underscores, and hyphens.

```sh
kite cluster list --json     # inspect names and effective cluster, no broker connection
kite cluster                # picker with terminal stdin and stderr; otherwise lists
kite cluster set prod        # save the current cluster
kite consume @dev -B -n 5 --idle 3s events  # override for one command
kite cluster init            # add a cluster, then make it current
```

The saved name lives at `$XDG_CONFIG_HOME/kite/current`, or `~/.config/kite/current` when the variable is unset. The init wizard writes to the selected YAML file or the default user config location; for SCRAM or custom TLS settings, edit the YAML directly. Use just one cluster per invocation. See [a fuller sample](https://github.com/addisonhuddy/kite/blob/main/kafka-configs.yaml).
