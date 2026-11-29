# Local Kafka and troubleshooting

## Run a local broker

This starts the Kafka version the kite CI suite uses, on loopback only:

```sh
docker run -d --name kite-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.0.0

# Wait until the broker answers; inspect docker logs if it doesn't start.
docker exec kite-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Once the readiness command succeeds, follow the [README quickstart](https://github.com/addisonhuddy/kite#quickstart). Stop and remove this disposable broker with `docker rm -f kite-kafka`. See [Testing kite](https://github.com/addisonhuddy/kite/blob/main/TESTING.md#docker-harness) for the broker-backed test harness.

## Remapped ports and multiple brokers

Bootstrap is only the first connection: Kafka metadata advertises the addresses of partition leaders and other brokers. Each advertised address needed by kite must be reachable from the machine running kite. Publishing container port 9092 as host port 19092 does not change the advertised address. Configure the broker to advertise `localhost:19092`, then probe from the host (a command inside the container would follow that same address).

For example, to run a single-node Kafka on host port 19092:

```sh
docker run -d --name kite-kafka-remapped -p 127.0.0.1:19092:9092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:19092 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  apache/kafka:4.0.0
kite topic list -b localhost:19092   # retry once the broker is ready
```

For multiple Docker brokers, configure an internal listener with container hostnames for broker traffic and a separate external listener per broker for clients on the host. Give every external listener its own published port and matching advertised address. See the [multi-broker test setup](https://github.com/addisonhuddy/kite/blob/main/scripts/e2e-multibroker.sh) for a working Docker topology. The same rule applies to tunnels and port-forwarding: a successful bootstrap does not make an internal hostname or private address reachable. kite does not rewrite advertised addresses.

## Diagnose common failures

| Symptom | What to check |
| --- | --- |
| `no broker configured` | Pass `-b`, export `BOOTSTRAP_SERVERS`, or add a [config file](Configuration.md). |
| Bootstrap succeeds but another broker is unreachable | Check advertised listeners and routing. `-v` shows connection addresses. |
| Authentication or TLS fails | Check the security protocol, SASL mechanism, credentials, and CA bundle. `KITE_DEBUG=1` adds TLS diagnostics. |
| Topic creation or read/write is denied | Check topic ACLs and broker policy. Create the topic explicitly if necessary. |
| An oversized record or batch is rejected | Check the record size and topic/broker message limits. Smaller input records or batches may be needed. |
| Explicit offset is out of range | Use the printed log start and high watermark (and last stable offset for read-committed) or choose `-B`. |
| Consume waits or returns no records | Default starts at latest. Use `-B` for retained records; an open transaction can still hide them. Pair `-n` with `--idle`. |
| Group output replays after restart | Confirm stdout drains within the session timeout; a flush is not downstream processing. See [group commits](Topics-and-Consumer-Groups.md#join-a-consumer-group). |
| `jq` is unavailable | Install it separately or remove it from the pipeline; kite doesn't require it. |

## Upgrade from kite 0.1

Since 0.2, the old mode flags are subcommands: use `kite produce TOPIC` or `kite consume TOPIC` instead of bare `kite TOPIC` or `kite -c TOPIC`. Use `kite cluster list` in place of `--targets`, `@NAME` or `kite cluster set NAME` in place of `--target NAME`, and `-v` to see configuration sources in place of `--show-config`.
