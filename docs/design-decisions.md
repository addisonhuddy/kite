# Design Decisions and Tradeoffs

Kite is a command-line tool for scripts, CI, and interactive use, not a Kafka
client library embedded in a long-running application. That distinction drives
how it handles I/O, state, and shutdown.

## One command loop instead of a background network thread

Most RPCs in [`client.zig`](../src/client.zig) send a request and wait for its
matching response through [`transport.zig`](../src/transport.zig). The command
loop owns the sockets and drives progress. By contrast, the Java client's
[`NetworkClient`](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java)
provides asynchronous I/O (the class itself is not thread-safe). The Java
producer's [sender](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java)
and the async consumer's [network thread](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerNetworkThread.java)
drive network progress separately from the application thread.

Kite avoids cross-thread coordination, but a slow RPC can delay other work on
the same loop. It overlaps work explicitly where needed: the producer can
queue sent-but-unacknowledged requests, and the group consumer can service
heartbeats through a socket wait hook while waiting for other replies. Neither
requires a background Kafka worker.

## State lives with the code that drives it

`Client` owns broker connections, routing, and producer state.
`GroupSession` and per-partition `Cursor`s in
[`consumer.zig`](../src/consumer.zig) hold membership, fetch, and offset state.
Rather than splitting each responsibility into a separate manager, as Java's
async consumer does with its
[`RequestManagers`](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/RequestManagers.java),
Kite keeps transitions near the loop that invokes them. This makes ownership
and operation order explicit, but it concentrates coordination in a few larger
modules: changes to recovery can also affect fetching, heartbeats, and commits.

## Stream records to stdout instead of prefetching

The consume loop decodes Fetch responses into the stdout writer set up by
[`main.zig`](../src/main.zig); diagnostics and status go to stderr. Kite
buffers network responses and stdout writes, but it does not maintain a queue
of completed fetches filled by a background worker, like the Java async
consumer's [`FetchBuffer`](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchBuffer.java).
This lets a pipe exert backpressure and lets `--max` stop decoding at the
requested record. The tradeoff is that a slow reader delays the next Fetch
and can delay other work in the same loop.

## The CLI owns startup and shutdown

A script can stop a read by record count or by time without a record.
`--idle` measures the latter, not the total runtime or a broker RPC timeout.
For a group read with an idle limit, Kite gives group startup a separate
45-second budget to obtain an assignment, resolve positions, and complete
the first normal Fetch for each assigned partition. An explicitly empty
assignment is ready immediately. The budget starts after CLI bootstrap and
excludes time spent paused or writing output. Startup can therefore take
longer than `--idle`; if the startup budget runs out, Kite exits with an
error rather than reporting an empty read.

When group consumption stops on idle, Kite stops fetching, flushes output,
commits progress, and leaves according to the group's membership protocol.
That gives a script a clean stopping point, not a hard wall-clock deadline.
Piped or redirected reads default to five seconds idle unless a record cap,
explicit idle limit, or `--follow` is set. See [Consuming](consuming.md) for
limits, recovery, and static membership.

## Read committed records by default

Unlike the Java consumer's default, Kite skips aborted records and only reads
below the last stable offset. That keeps tentative data out of pipelines, but
an open transaction can hold back later records in the same partition. An idle
read can therefore finish while the broker still has newer data.
Use `--read-uncommitted` when inspecting open or aborted transactions matters
more than restricting the output to committed data.

## Target modern Kafka and ship one small binary

Kite targets Kafka 4.0+ and checks the wire versions it needs using the broker's
`ApiVersions` response. For example, `kite topic list` requires Metadata v12.
This limits the number of older schemas Kite has to maintain, at the cost of
not promising compatibility with older brokers.

Kite speaks Kafka directly, with no JVM, librdkafka, daemon, or third-party
runtime library to install. [`build.zig`](../build.zig) defaults to optimizing
for size and stripping symbols; the build uses Zig 0.17.1, and
[`scripts/check-size.sh`](../scripts/check-size.sh) requires the Linux x86-64
CI binary to stay below 1,500,000 bytes. This keeps distribution simple, but
Kite owns its wire encoding, decoding, and compatibility checks instead of
delegating them to another client. Stripping and omitting stack traces also
means less information is available from the release executable when debugging.

## Prove decoder primitives, not the entire client

The opt-in [wire decoder proofs](../proofs/wire-decoders/README.md) extract
selected decoder methods from [`protocol.zig`](../src/protocol.zig). Zean
captures their Zig 0.17.1 AIR (an intermediate representation), and Lean checks
the correspondence certificate and replays the proofs on the
`aarch64-macos` memory profile. The proofs cover properties such as
bounds-safe cursor movement, varint overflow handling, and safe access to
compact fields and tag buffers.

Extracting from the source avoids maintaining a second decoder implementation,
but the proof requires a separate instrumented compiler and is not part of
normal CI. It covers the extracted methods' AIR model, not the full binary
or Kafka protocol semantics. [Tests](../TESTING.md) still cover behavior such
as wire encoding and interaction with a real broker.
