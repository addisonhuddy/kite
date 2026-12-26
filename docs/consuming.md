# Consuming

## Starting positions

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

Existing scripts can still use `-B`/`--from-beginning`, `--json`, `--csv`,
and `-t`; prefer `-o start`, `--format json`, `--format csv`, and `--idle`.

## Live status and keyboard controls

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

### Partition heatstrip

Pass `--heatstrip` to `kite produce`, `kite consume`, or a consume shortcut
such as `kite tail` to show the panel from startup instead of the single
status line. On produce it shows activity and flags skew; on consume it
shows lag from the current position
to the broker high watermark (which can include records not yet visible in
read-committed mode), flags stalled partitions with lag, and shows group
rebalance state. The panel is off by default and suppressed by `--quiet`
or `--verbose`.

## Consumer limits and recovery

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
the log was truncated and Kite, like the Java consumer, resumes from the offset
where that epoch ends. Records from there on may differ from, or repeat, ones
already consumed. If the broker cannot name that offset, Kite resets to the
beginning with `-o start`, or to the end otherwise. `-v` reports either case.
Each Fetch also carries the last consumed epoch, so standalone consumers detect
truncation too; with a numeric `-o` offset they stop with an error instead.
If a topic is deleted and recreated while a group consumer is running, Kite
resets cursors for the new topic ID instead of reusing or committing offsets
from the replaced topic. Before releasing revoked partitions, Kite retries
retriable revoke-commit errors (such as `STALE_MEMBER_EPOCH` or
`REQUEST_TIMED_OUT`, rediscovering the coordinator on request timeout) up to
the 30 s rebalance timeout, then releases the partitions so rebalancing does
not stall. If fencing, a failed revoke commit, or an exit-time drain leaves
uncommitted offsets unrecovered, Kite reports a commit failure instead of
exiting 0.

With `--group` and `--idle`, startup has a separate budget of up to 45 seconds
to join, reconcile the assignment, resolve offsets, and complete the first
normal Fetch for each assigned partition. An explicitly empty assignment starts
the idle clock immediately. Terminal startup errors, including running out of
the startup budget, exit nonzero.

After startup, only emitted records reset the idle clock. The broker's Fetch
wait and the RPC timeout are independent of `--idle`. When the idle window
expires, Kite stops fetching, flushes output, commits progress, and leaves the
group. It does not make a final Fetch after the idle window.

## Group subscriptions and membership

Use comma-separated topic names or a full-topic-name regex with `--group`:

```sh
kite consume --group audit --offset start login,logout
kite consume --group audit --regex '^audit-(login|logout)$'
kite consume --group audit --group-protocol classic --group-instance-id worker-1 login
```

Kite defaults to the `consumer` protocol and falls back to `classic` if the
broker does not support the consumer heartbeat. Select either mode with
`--group-protocol` or the `group.protocol` config key. Classic groups use
Kafka's range assignor and match regex subscriptions against non-internal
topic names locally; use `--format json` to include the topic on each record.

Use `--group-instance-id` or `group.instance.id` to give each member a stable,
unique ID. On clean shutdown, a classic static member does not leave the
group; restart it with the same ID before its session expires. A static
`consumer` member sends Kafka's static-member leave heartbeat instead.

## Group offsets

When a transaction is updating a group's offsets, `kite consume -g GROUP` waits
for the transaction to commit or abort before resuming those partitions.
It can still read from partitions with stable offsets.

`-o start` starts at the beginning only for group partitions without a saved offset.
For a caught-up group, inspect offsets with `kite group describe GROUP` or run
`kite consume -o start -n 10 --idle 3s TOPIC` without `-g` to preview history without
changing group offsets.
