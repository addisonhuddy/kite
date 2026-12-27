# Connect to Confluent Cloud

## Save a named cluster

`kite cluster init --confluent` is available since v0.7.0.

```sh
kite cluster init --confluent @cloud
kite topic list @cloud
```

`@cloud` is optional. If the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/overview.html)
is installed, Kite lists your environments and Kafka clusters. It skips a
selection when there is only one choice and offers to run `confluent login` in
a terminal if your session is missing or expired. Without discovery, paste the
Kafka bootstrap server from the Confluent Cloud console (not the REST endpoint).

By default, enter an existing **Kafka cluster** API key and secret. Kite masks
the secret in a terminal. To keep it out of `kite.yaml`, set `SASL_PASSWORD`
in Kite's environment and leave the secret prompt blank. The variable is
required both to verify the connection and when you use that profile later.

When Kite discovers a Kafka cluster, you can explicitly confirm creation of a
new Kafka API key through the Confluent CLI. That option stores the secret in
the profile; use an existing key for environment-only credentials. New keys
can take a few minutes to become usable. If authentication fails, you can
wait for the key to activate and retry verification. Kite shows the key ID
and revoke command before asking you to retry, so you can revoke the key if
you abandon setup. Kite also shows the revoke command if the profile write fails.

Kite checks the broker connection, TLS certificate, and SASL authentication
before writing anything. A failed check leaves your existing profiles and
current selection unchanged. On success, Kite atomically writes `kite.yaml`
with mode `0600` and makes the new profile current. Keep files with secrets
out of version control.

## Reuse a client.properties file

```sh
kite topic list --config client.properties
```

Keep the Kafka `bootstrap.servers` endpoint (as `HOST:PORT`),
`security.protocol=SASL_SSL`, and `sasl.mechanism=PLAIN`.
Kite ignores Java's `sasl.jaas.config`. Set `SASL_USERNAME` to the Kafka API
key and `SASL_PASSWORD` to its secret in Kite's environment, or configure
`sasl.username` and `sasl.password` directly in the properties file. If you
store the secret in that file, restrict its permissions to `0600`.
