# Connecting and CLI reference

## Connecting to brokers

Use brackets for IPv6 brokers, as in `kite topic list -b '[::1]:9092'`.
For TLS, use a DNS name covered by the broker certificate.
Named cluster settings override matching environment variables before validation.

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
