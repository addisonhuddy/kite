# Topics and consumer groups

Pass `--help` to `kite topic`, `kite group`, or `kite consume` for available options. Commands accept `-b HOSTS`, `--config FILE`, and named clusters (see [Configuration](Configuration.md)).

## Manage topics

```sh
kite topic list @prod           # sorted names in a pipe; table on a terminal
kite topic list -a --json        # include internal topics, one JSON object per topic
kite topic create --if-not-exists -p 6 -r 2 -s retention.ms=86400000 events
kite topic update -p 12 events   # increase partition count
kite topic update --set cleanup.policy=compact events
kite topic update --unset retention.ms events
kite topic delete -y --if-exists old-a old-b
```

Bare `kite topic` lists topics. JSON rows have `name`, `partitions`, `replication_factor`, and `internal`. Partition count can grow but not shrink; topic update does not change the replication factor. Delete permanently removes records. Without an accessible confirmation terminal, delete requires `-y` / `--yes`.

## Inspect groups and lag

```sh
kite group list @prod
kite group list --all --json      # include classic groups
kite group describe orders --json
```

The list queries every known broker, warning if only partial results are available. Describe supports consumer-protocol and classic groups. Current source shows one row per assigned or committed partition with group, topic, partition, committed offset, end, lag, member ID, and client ID. In v0.5.0, classic groups show committed offsets only, without member/client IDs. A terminal gets an aligned table; a pipe gets headerless TSV, or JSON Lines with `--json`. Missing commits, end offsets, and lag are `-` in TSV and `null` in JSON. An unassigned row has empty member/client IDs in JSON.

Lag is a snapshot measured against the **high watermark**, not the read-committed last stable offset. Negative lag after truncation is clamped to zero. A deleted topic may leave committed offsets but no end or lag. Depending on ACLs, kite may warn and skip an assigned classic-group topic, and Kafka can silently omit denied committed-offset rows for an inactive group. Neither command changes offsets.

## Join a consumer group

```sh
kite consume -g orders -B -n 100 --idle 3s events
```

`-g` joins a Kafka 4.0 consumer-protocol (KIP-848) group and shares partitions. It resumes committed offsets; `-B` chooses earliest only for partitions without a commit, otherwise the fallback for an uncommitted partition is latest. `--offset` and `--partition` can't be combined with `-g`. Standalone consume doesn't join a group or commit offsets.

**A commit means stdout accepted the records, not that a downstream process handled them.** Commits use flushed fetch positions, or the last emitted offset plus one when `-n` stops mid-batch. Routine commits have a 1-second floor, bypassed when revoking partitions or leaving. Output failures don't commit the failed round; an interruption, crash, or timeout can replay records. A normal idle, count-limit, or SIGINT stop attempts to commit flushed progress and leave. A broken pipe leaves without committing the failed output round.

Use the same isolation mode across members. A read-uncommitted member can commit past records still hidden from read-committed members. To replay with different isolation, use a new group and `-B`; an existing group resumes at its commit.

Idle timing excludes joining and the initial position-resolution pass; an empty assignment can still idle out. Drain stdout within the broker session timeout (45 seconds by default) or the broker can expire the member. Bounded recovery can fail with a replay warning if a member, partition leader, or pending commit doesn't recover in time. `--follow` allows ongoing recovery attempts; fetching pauses behind a failed commit while heartbeats and commit retries continue. See [Group consume internals](Code-Paths.md#group-consume) for how these paths interact.
