# Connecting and CLI reference

## Connecting to brokers

Use brackets for IPv6 brokers, as in `kite topic list -b '[::1]:9092'`.
For TLS, use a DNS name covered by the broker certificate.
Named cluster settings override matching environment variables before validation.

kite supports PLAINTEXT, TLS, and SASL (PLAIN and SCRAM-SHA-256/512).

For compatible brokers, `kite topic list` requires Metadata v12 after the
connection handshake. Produce and Fetch are checked for their respective commands.

## Topic and group commands

Use `kite group list --format tsv` for headerless output on terminals.
Listings report stdout failures. Combined topic updates validate configuration
before growing partitions. If growth succeeds and applying settings fails,
retry the settings alone or repeat the same combined command.

## Scope

Kite doesn't manage ACLs or reset group offsets. For Confluent Schema Registry
with JSON Schema, use [wing](https://github.com/addisonhuddy/wing) in the pipeline.

## Help and version

Run `kite --help` for an overview, or `kite help <command>`, `kite --help <command>`,
or `kite <command> --help` for Core and Advanced/Protocol options. For example,
`kite topic create --help` and `kite group describe --help` show just that
action. Leading `-h`/`--help` never runs the command. Run `kite --version` or
`kite -V` without extra arguments.
