#!/usr/bin/env bash
# End-to-end test against a real Kafka in Docker: single-node KRaft broker,
# then scripts/smoke.sh plus a few broker-dependent edge cases.
#
# Needs: docker, JDK 17+, a built zig-out/bin/kite (built here if missing).
# Env: KITE_KAFKA_IMAGE (default apache/kafka:4.0.0),
#      KITE_KAFKA_IMAGE_PRELOADED=1 to use an image already loaded into Docker,
#      KITE_E2E_SHARD (produce, consume-admin, transactions or groups; default all),
#      KITE_E2E_TIMEOUT (broker readiness deadline, seconds; default 120),
#      KITE_E2E_KEEP=1 to keep the container running for debugging.
set -euo pipefail
cd "$(dirname "$0")/.."

SHARD=${KITE_E2E_SHARD:-all}
case "$SHARD" in
    all|produce|consume-admin|transactions|groups) ;;
    *) echo "Invalid KITE_E2E_SHARD: $SHARD (expected all, produce, consume-admin, transactions or groups)" >&2; exit 2 ;;
esac

IMAGE=${KITE_KAFKA_IMAGE:-apache/kafka:4.0.0}
NAME=kite-e2e-kafka
TIMEOUT=${KITE_E2E_TIMEOUT:-120}
TMP=$(mktemp -d)
status=1
tasks=()
pids=()

cleanup() {
    local pid
    if [ "${#pids[@]}" -gt 0 ]; then
        for pid in "${pids[@]}"; do
            kill -- "-$pid" 2>/dev/null || true
        done
        for pid in "${pids[@]}"; do
            wait "$pid" 2>/dev/null || true
        done
    fi
    rm -rf "$TMP"
    if [ "${KITE_E2E_KEEP:-0}" = 1 ]; then
        echo "keeping container $NAME (KITE_E2E_KEEP=1)"
        return
    fi
    if [ "$status" -ne 0 ]; then
        echo "== broker logs (tail) ==" >&2
        docker logs --tail 200 "$NAME" >&2 2>/dev/null || true
    fi
    docker rm -f "$NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

fail() { echo "FAIL $1"; exit 1; }

start_task() {
    local name=$1
    shift
    # Give each task a process group so cleanup can also stop its children.
    set -m
    (set +m; "$@") </dev/null >"$TMP/$name.log" 2>&1 &
    pids+=("$!")
    set +m
    tasks+=("$name")
}

wait_tasks() {
    local i rc failed=0 results=()
    for i in "${!pids[@]}"; do
        rc=0
        wait "${pids[i]}" || rc=$?
        unset 'pids[i]'
        results+=("$rc")
    done
    for i in "${!tasks[@]}"; do
        echo "== ${tasks[i]} (exit ${results[i]}) =="
        cat "$TMP/${tasks[i]}.log"
        if [ "${results[i]}" -ne 0 ]; then
            failed=1
        fi
    done
    tasks=()
    [ "$failed" -eq 0 ] || fail "one or more $shard tasks failed"
}

if [ "${KITE_KAFKA_IMAGE_PRELOADED:-0}" != 1 ]; then
    echo "== pull $IMAGE =="
    docker pull "$IMAGE" >/dev/null || fail "image-pull: cannot pull $IMAGE"
fi

docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --rm --name "$NAME" -p 127.0.0.1:9092:9092 -p 127.0.0.1:19092:19092 \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,OBSERVER://:19092 \
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092,OBSERVER://localhost:19092 \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,OBSERVER:SASL_PLAINTEXT \
    -e KAFKA_CONNECTIONS_MAX_REAUTH_MS=5000 \
    -e KAFKA_SASL_ENABLED_MECHANISMS=PLAIN \
    -e 'KAFKA_LISTENER_NAME_OBSERVER_PLAIN_SASL_JAAS_CONFIG=org.apache.kafka.common.security.plain.PlainLoginModule required user_kite_observer="kite-e2e";' \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer \
    -e KAFKA_SUPER_USERS=User:ANONYMOUS \
    -e KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=true "$IMAGE" >/dev/null

echo "== wait for broker (up to ${TIMEOUT}s) =="
deadline=$((SECONDS + TIMEOUT))
ready=0
while [ "$SECONDS" -lt "$deadline" ]; do
    if docker exec "$NAME" /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
        ready=1
        break
    fi
    sleep 2
done
[ "$ready" -eq 1 ] || fail "readiness: broker did not answer kafka-topics --list within ${TIMEOUT}s"

export BOOTSTRAP_SERVERS=127.0.0.1:9092
[ -x zig-out/bin/kite ] || zig build

check_quickstart_smoke() {

local topic=kite-e2e
docker exec "$NAME" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --topic "$topic" \
    --partitions 1 --replication-factor 1 >/dev/null

zig-out/bin/kite topic create kite-quickstart
printf 'older record\n' | zig-out/bin/kite produce kite-quickstart
mkdir "$TMP/quickstart"
install -m 755 zig-out/bin/kite "$TMP/quickstart/kite"
quickstart=$(zig-out/bin/kite --help | awk '
    /^Quickstart/ { show=1; next }
    show && /^$/ { exit }
    show { sub(/^  /, ""); print }
')
for run in 1 2; do
    (cd "$TMP/quickstart" && env -i HOME="$PWD" PATH="$PWD:$PATH" bash -ec "$quickstart") \
        >"$TMP/quickstart.out" || fail "quickstart run $run"
    cmp "$TMP/quickstart.out" <(printf 'hello\n') || fail "quickstart run $run did not print hello"
done
echo "PASS standalone quickstart prints hello on both runs"

SASL_TOPIC="kite-sasl-$(date +%s)-$RANDOM"
printf 'before\n' | zig-out/bin/kite produce "$SASL_TOPIC"
(
    sleep 7
    printf 'after\n' | zig-out/bin/kite produce "$SASL_TOPIC"
) &
sasl_writer=$!
KITE_DEBUG=1 SECURITY_PROTOCOL=SASL_PLAINTEXT SASL_MECHANISM=PLAIN \
    SASL_USERNAME=kite_observer SASL_PASSWORD=kite-e2e \
    timeout 20s zig-out/bin/kite consume --bootstrap 127.0.0.1:19092 \
    --follow -B -n 2 --format value "$SASL_TOPIC" >"$TMP/sasl.out" 2>"$TMP/sasl.log" \
    || { cat "$TMP/sasl.log" >&2; fail "SASL follow failed"; }
wait "$sasl_writer"
cmp "$TMP/sasl.out" <(printf 'before\nafter\n') || fail "SASL follow lost records"
awk '/^send [0-9]+B: 00110001/ { handshake++ }
     /^send [0-9]+B: 00120003/ { versions++ }
     END { exit !(versions > 0 && handshake > versions) }' "$TMP/sasl.log" \
    || fail "SASL did not reauthenticate on a live socket"
echo "PASS SASL follow reauthenticates without reconnecting"

# Failure-output contract against the live broker:
# 1) wrong SASL credentials -> exit 4, auth_failed, retryable=false, empty stdout
# 2) consume --follow --timeout 400ms on an idle topic -> exit 124, timeout, retryable=true, empty stdout
python3 - "$SASL_TOPIC" <<'PY'
import json
import os
import subprocess
import sys

topic = sys.argv[1]
base_env = {k: v for k, v in os.environ.items() if not k.startswith(("SECURITY_", "SASL_", "SSL_", "KITE_ERROR_"))}

bad_sasl = subprocess.run(
    ["zig-out/bin/kite", "topic", "list", "--bootstrap", "127.0.0.1:19092", "--error-format", "json"],
    env={
        **base_env,
        "SECURITY_PROTOCOL": "SASL_PLAINTEXT",
        "SASL_MECHANISM": "PLAIN",
        "SASL_USERNAME": "kite_observer",
        "SASL_PASSWORD": "wrong-password",
    },
    stdin=subprocess.DEVNULL,
    capture_output=True,
    text=True,
    timeout=15,
)
assert bad_sasl.returncode == 4, f"bad SASL exit {bad_sasl.returncode}: {bad_sasl.stderr!r}"
assert bad_sasl.stdout == "", f"bad SASL stdout {bad_sasl.stdout!r}"
err = json.loads(bad_sasl.stderr.strip())["error"]
assert err["code"] == "auth_failed" and err["retryable"] is False, err
assert err.get("kafka_code") == "SASL_AUTHENTICATION_FAILED", err
assert "could not reach any bootstrap server" not in err["message"], err

timed_out = subprocess.run(
    ["zig-out/bin/kite", "consume", "--bootstrap", "127.0.0.1:9092", "--follow", "--offset", "end", "--timeout", "400ms", "--error-format", "json", topic],
    env=base_env,
    stdin=subprocess.DEVNULL,
    capture_output=True,
    text=True,
    timeout=15,
)
assert timed_out.returncode == 124, f"timeout exit {timed_out.returncode}: {timed_out.stderr!r}"
assert timed_out.stdout == "", f"timeout stdout {timed_out.stdout!r}"
err = json.loads(timed_out.stderr.strip())["error"]
assert err["code"] == "timeout" and err["retryable"] is True, err
print("PASS live-broker failure contract (bad SASL -> 4, follow --timeout -> 124)")
PY

echo "== smoke.sh =="
scripts/smoke.sh "$topic"

}

check_stream_produce() {

# Stream more input than the producer's address space limit and check the
# entire single-partition roundtrip (bytes, count, and order).
STREAM_TOPIC="kite-stream-$(date +%s)-$RANDOM"
docker exec "$NAME" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --topic "$STREAM_TOPIC" \
    --partitions 1 --replication-factor 1 >/dev/null
stream_fixture() {
    python3 - <<'PY'
import sys
for i in range(5000):
    sys.stdout.write(f"{i:05d}" + "x" * (32768 - 5) + "\n")
PY
}
stream_fixture | (ulimit -v 131072; exec timeout 60s zig-out/bin/kite produce --format value "$STREAM_TOPIC") \
    || fail "stream-produce: could not produce 5000 x 32 KiB under a 128 MiB limit"
timeout 60s zig-out/bin/kite consume -B --idle 2s --format value "$STREAM_TOPIC" | cmp - <(stream_fixture) \
    || fail "stream-produce: consumed records differ from input"
echo "PASS stream-produce: 5000 x 32 KiB under a 128 MiB limit, exact roundtrip"

WIDE_TOPIC="$STREAM_TOPIC-wide"
docker exec "$NAME" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --topic "$WIDE_TOPIC" \
    --partitions 16 --replication-factor 1 >/dev/null
printf 'enable.idempotence=false\n' >"$TMP/stream.properties"
stream_fixture | (ulimit -v 131072; exec timeout 60s zig-out/bin/kite produce \
    --config "$TMP/stream.properties" --format value "$WIDE_TOPIC") \
    || fail "stream-produce: in-flight batches exceeded the memory limit"
timeout 60s zig-out/bin/kite consume -B --idle 2s --json "$WIDE_TOPIC" | python3 -c '
import json
import sys
tail = "x" * (32768 - 5)
last_record = {}
seen = set()
for line in sys.stdin.buffer:
    row = json.loads(line)
    partition, value = row["partition"], row["value"]
    i = int(value[:5])
    assert i > last_record.get(partition, -1) and i not in seen and value[5:] == tail, i
    last_record[partition] = i
    seen.add(i)
assert seen == set(range(5000)) and set(last_record) == set(range(16))
' || fail "stream-produce: missing, corrupt, or out-of-order records across 16 partitions"
echo "PASS stream-produce: 16 partitions with idempotence disabled under a 128 MiB limit"

}

check_produce_formats() {

# README Quickstart, verbatim apart from the topic name: a fresh topic is
# auto-created by produce, and `-B -n 1 --idle 3s --json | jq -r .value` must print
# exactly the record just produced (a consume without -B starts at latest and
# prints nothing).
QS_TOPIC="kite-quickstart-$(date +%s)-$RANDOM"
printf 'hello\n' | zig-out/bin/kite produce "$QS_TOPIC"
if command -v jq >/dev/null 2>&1; then
    got=$(zig-out/bin/kite consume -B -n 1 --idle 3s --json "$QS_TOPIC" 2>/dev/null | jq -r .value)
else
    got=$(zig-out/bin/kite consume -B -n 1 --idle 3s --json "$QS_TOPIC" 2>/dev/null | sed -n 's/.*"value":"\([^"]*\)".*/\1/p')
fi
[ "$got" = "hello" ] || fail "quickstart: expected 'hello' from the README consume line, got '$got'"
echo "PASS quickstart"

JSON_ENVELOPE="kite-json-envelope-$(date +%s)-$RANDOM"
JSON_RAW="kite-json-raw-$(date +%s)-$RANDOM"
zig-out/bin/kite topic create -p 1 "$JSON_ENVELOPE" >/dev/null
raw='{"id":1,"value":"sale","price":100}'
printf '%s\n' "$raw" '{"id":2,"value":"refund","price":50}' \
    | zig-out/bin/kite produce --json "$JSON_ENVELOPE" 2>"$TMP/json-envelope.err"
for field in id price; do
    [ "$(grep -Fc "ignoring unknown JSON envelope field \"$field\"; use --format value" "$TMP/json-envelope.err")" -eq 1 ] \
        || { cat "$TMP/json-envelope.err"; fail "json-envelope: expected one warning for $field"; }
done
got=$(zig-out/bin/kite consume -B -n 2 --idle 3s --format value "$JSON_ENVELOPE")
[ "$got" = $'sale\nrefund' ] || fail "json-envelope: unexpected payloads [$got]"
printf '%s\n' "$raw" | zig-out/bin/kite produce --format value "$JSON_RAW"
got=$(zig-out/bin/kite consume -B -n 1 --idle 3s --format value "$JSON_RAW")
[ "$got" = "$raw" ] || fail "json-raw: expected the whole line, got [$got]"
echo "PASS JSON envelope warnings and raw JSON values"

JSON_WIDE="kite-json-wide-$(date +%s)-$RANDOM"
python3 -c '
import sys
padding = b"x" * (4 << 20)
for index in [0, 1, 2, 0, *range(3, 18)]:
    sys.stdout.buffer.write(b"{\"wide-%02d-" % index + padding + b"\":1,\"value\":\"ok\"}\n")
' | (ulimit -v 65536; exec timeout 30s zig-out/bin/kite produce --json "$JSON_WIDE") \
    2>"$TMP/json-wide.err" || { tail -c 2048 "$TMP/json-wide.err"; fail "json-wide: produce under 64 MiB"; }
grep -Fq '19 record(s) produced' "$TMP/json-wide.err" || fail "json-wide: expected to produce all records"
awk '
    /ignoring unknown JSON envelope field/ {
        warnings++
        if (length($0) > 200 || $0 !~ /\.\.\."/ || $0 ~ /"wide-1[67]-/) bad = 1
        if ($0 ~ /"wide-00-/) first++
    }
    /further unknown JSON envelope fields will not be reported/ { final++ }
    END { exit !(warnings == 16 && first == 1 && final == 1 && !bad) }
' "$TMP/json-wide.err" || fail "json-wide: expected 16 bounded warnings and one suppression notice"
echo "PASS wide JSON envelope fields across produce batches under 64 MiB"

CREATE_TOPIC="kite-auto-create-$(date +%s)-$RANDOM"
export CREATE_TOPIC
prompt="topic '$CREATE_TOPIC-tty' does not exist on the cluster at $BOOTSTRAP_SERVERS. Create it? [y/N]"
rc=0
printf 'n\n' | KITE_COLOR=never timeout 15s script -qec \
    'printf "hello\n" | zig-out/bin/kite produce -q "$CREATE_TOPIC-tty"' /dev/null \
    >"$TMP/create-declined.out" || rc=$?
[ "$rc" -eq 1 ] || fail "produce auto-create: declining with -q exited $rc, want 1"
grep -Fq "$prompt" "$TMP/create-declined.out" || fail "produce auto-create: -q prompt missing topic or endpoint"
topics=$(zig-out/bin/kite topic list)
if grep -Fxq "$CREATE_TOPIC-tty" <<<"$topics"; then
    fail "produce auto-create: declining created the topic"
fi
printf 'y\n' | KITE_COLOR=never timeout 15s script -qec \
    'printf "hello\n" | zig-out/bin/kite produce -q "$CREATE_TOPIC-tty"' /dev/null \
    >"$TMP/create-accepted.out" || fail "produce auto-create: accepting the prompt failed"
grep -Fq "$prompt" "$TMP/create-accepted.out" || fail "produce auto-create: missing prompt on acceptance"

export CREATE_CONFIG="$TMP/create.yaml"
printf 'default: default-cluster\nclusters:\n  default-cluster:\n    bootstrap.servers: %s\n  explicit-cluster:\n    bootstrap.servers: %s\n' \
    "$BOOTSTRAP_SERVERS" "$BOOTSTRAP_SERVERS" >"$CREATE_CONFIG"
for target in default-cluster explicit-cluster; do
    export CREATE_SELECTOR=""
    if [ "$target" = explicit-cluster ]; then CREATE_SELECTOR="@explicit-cluster"; fi
    rc=0
    printf 'n\n' | env -u KITE_TARGET XDG_CONFIG_HOME="$TMP" KITE_COLOR=never timeout 15s script -qec \
        'printf "hello\n" | zig-out/bin/kite produce --config "$CREATE_CONFIG" ${CREATE_SELECTOR:+"$CREATE_SELECTOR"} "$CREATE_TOPIC-named"' /dev/null \
        >"$TMP/create-named.out" || rc=$?
    [ "$rc" -eq 1 ] || fail "produce auto-create: declining on $target exited $rc, want 1"
    grep -Fq "topic '$CREATE_TOPIC-named' does not exist on cluster '$target' ($BOOTSTRAP_SERVERS). Create it? [y/N]" \
        "$TMP/create-named.out" || fail "produce auto-create: missing cluster name or endpoint for $target"
done

CREATE_STDERR="$TMP/create-redirected.err" timeout 15s script -qec \
    'printf "hello\n" | zig-out/bin/kite produce -q "$CREATE_TOPIC-redirected" 2>"$CREATE_STDERR"' /dev/null \
    </dev/null >"$TMP/create-redirected.out" || fail "produce auto-create: redirected stderr failed"
[ ! -s "$TMP/create-redirected.err" ] || fail "produce auto-create: redirected stderr was not quiet"
for suffix in tty redirected; do
    got=$(zig-out/bin/kite consume -q -B -n 1 --idle 3s --format value "$CREATE_TOPIC-$suffix")
    [ "$got" = hello ] || fail "produce auto-create: $suffix did not write the piped record"
done

zig-out/bin/kite produce -q "$CREATE_TOPIC-empty" </dev/null 2>"$TMP/create-empty.err" \
    || fail "produce auto-create: empty input failed"
[ ! -s "$TMP/create-empty.err" ] || fail "produce auto-create: empty input was not quiet"
rc=0
printf '%s\n' '{"value":tru}' | zig-out/bin/kite produce -q --json "$CREATE_TOPIC-invalid" 2>"$TMP/create-invalid.err" || rc=$?
[ "$rc" -eq 1 ] || fail "produce auto-create: malformed JSON exited $rc, want 1"
grep -Fq 'kite: line 1: invalid JSON' "$TMP/create-invalid.err" || fail "produce auto-create: missing JSON error with -q"
topics=$(zig-out/bin/kite topic list)
for suffix in empty invalid; do
    grep -Fxq "$CREATE_TOPIC-$suffix" <<<"$topics" || fail "produce auto-create: missing topic after $suffix input"
done
echo "PASS produce auto-create: terminal prompts, redirected stderr, quiet, empty and malformed input"

rc=0
printf 'hello\n' | zig-out/bin/kite produce --require-existing "$CREATE_TOPIC-strict-pipe" \
    2>"$TMP/create-strict-pipe.err" || rc=$?
[ "$rc" -eq 1 ] || fail "produce require-existing: redirected stderr exited $rc, want 1"
grep -Fq "topic '$CREATE_TOPIC-strict-pipe' does not exist (--require-existing prevents creation)" \
    "$TMP/create-strict-pipe.err" || fail "produce require-existing: missing error with redirected stderr"
rc=0
printf 'y\n' | KITE_COLOR=never timeout 15s script -qec \
    'printf "hello\n" | zig-out/bin/kite produce --require-existing "$CREATE_TOPIC-strict-tty"' /dev/null \
    >"$TMP/create-strict-tty.out" || rc=$?
[ "$rc" -eq 1 ] || fail "produce require-existing: terminal stderr exited $rc, want 1"
grep -Fq "topic '$CREATE_TOPIC-strict-tty' does not exist (--require-existing prevents creation)" \
    "$TMP/create-strict-tty.out" || fail "produce require-existing: missing terminal error"
if grep -Fq 'Create it?' "$TMP/create-strict-tty.out"; then
    fail "produce require-existing: prompted with terminal stderr"
fi
topics=$(zig-out/bin/kite topic list)
if grep -Fxq -e "$CREATE_TOPIC-strict-pipe" -e "$CREATE_TOPIC-strict-tty" <<<"$topics"; then
    fail "produce require-existing: created a missing topic"
fi
printf 'strict\n' | zig-out/bin/kite produce -q --require-existing "$CREATE_TOPIC-redirected"
got=$(zig-out/bin/kite consume -q -B -n 2 --idle 3s --format value "$CREATE_TOPIC-redirected")
[ "$got" = $'hello\nstrict' ] || fail "produce require-existing: did not write to the existing topic"
echo "PASS produce require-existing: refuses missing topics and writes to existing topics"

no_auto_create="$TMP/no-auto-create.properties"
printf 'bootstrap.servers=%s\nallow.auto.create.topics=false\n' "$BOOTSTRAP_SERVERS" >"$no_auto_create"
rc=0
printf 'hello\n' | zig-out/bin/kite produce --config "$no_auto_create" "$CREATE_TOPIC-explicit" \
    2>"$TMP/create-disabled.err" || rc=$?
[ "$rc" -eq 1 ] || fail "produce auto-creation disabled: exited $rc, want 1"
grep -Fq "topic '$CREATE_TOPIC-explicit' does not exist" "$TMP/create-disabled.err" \
    || fail "produce auto-creation disabled: missing error"
topics=$(zig-out/bin/kite topic list)
if grep -Fxq "$CREATE_TOPIC-explicit" <<<"$topics"; then
    fail "produce auto-creation disabled: created a missing topic"
fi
printf 'hello\n' | zig-out/bin/kite produce -q --config "$no_auto_create" --create "$CREATE_TOPIC-explicit" \
    2>"$TMP/create-explicit.err" || fail "produce --create: explicit creation failed"
got=$(zig-out/bin/kite consume -q -B -n 1 --idle 3s --format value "$CREATE_TOPIC-explicit")
[ "$got" = hello ] || fail "produce --create: did not write to the created topic"
echo "PASS produce creation config: opt-out refuses missing topics; --create overrides opt-out"

# Invalid UTF-8 in record fields must survive a jq pass and a JSON produce.
B64_SRC="kite-b64-src-$(date +%s)-$RANDOM"
B64_DST="kite-b64-dst-$(date +%s)-$RANDOM"
printf '%s\n' '{"key_b64":"gP9r","value_b64":"AYD+/w==","headers":[{"key":"trace","value_b64":"gGg="}]}' \
    | zig-out/bin/kite produce --json "$B64_SRC"
zig-out/bin/kite consume -B -n 1 --idle 3s --json "$B64_SRC" 2>/dev/null \
    | jq -c . \
    | zig-out/bin/kite produce --json "$B64_DST" 2>"$TMP/json-base64-copy.err"
if grep -Fq 'ignoring unknown JSON envelope field' "$TMP/json-base64-copy.err"; then
    cat "$TMP/json-base64-copy.err"
    fail "json-base64: warnings for consume metadata"
fi
source_bytes=$(zig-out/bin/kite consume -B -n 1 --idle 3s --json "$B64_SRC" 2>/dev/null \
    | jq -c '[.key_b64,.headers,.value_b64]')
destination_bytes=$(zig-out/bin/kite consume -B -n 1 --idle 3s --json "$B64_DST" 2>/dev/null \
    | jq -c '[.key_b64,.headers,.value_b64]')
[ "$destination_bytes" = "$source_bytes" ] || fail "json-base64: bytes changed across consume | jq | produce"
echo "PASS json-base64 jq roundtrip"

HEADER_SRC="kite-header-src-$(date +%s)-$RANDOM"
HEADER_DST="kite-header-dst-$(date +%s)-$RANDOM"
HEADER_NAME=$'h\xff\\name'
HEADER_B64=$(printf '%s' "$HEADER_NAME" | base64)
printf 'payload\n' | zig-out/bin/kite produce -H "$HEADER_NAME: header-value" "$HEADER_SRC"
zig-out/bin/kite consume -B -n 1 --idle 3s --json "$HEADER_SRC" \
    | zig-out/bin/kite produce --json "$HEADER_DST"
zig-out/bin/kite consume -B -n 1 --idle 3s --json "$HEADER_SRC" \
    | jq -c . \
    | zig-out/bin/kite produce --json "$HEADER_DST-jq"
for destination in "$HEADER_DST" "$HEADER_DST-jq"; do
    headers=$(zig-out/bin/kite consume -B -n 1 --idle 3s --json "$destination" | jq -c '.headers')
    [ "$headers" = "[{\"key_b64\":\"$HEADER_B64\",\"value\":\"header-value\"}]" ] \
        || fail "json-binary-header: header name changed on $destination: [$headers]"
done
echo "PASS JSON binary header-name roundtrip (direct and through jq)"

TOMBSTONE_SRC="kite-tombstone-src-$(date +%s)-$RANDOM"
TOMBSTONE_DST="kite-tombstone-dst-$(date +%s)-$RANDOM"
printf '%s\n' '{"key":"k","value":null}' '{"key":"k","value":""}' '{"key":"k","value_b64":null}' \
    | zig-out/bin/kite produce --json "$TOMBSTONE_SRC"
timeout 30s docker exec "$NAME" /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic "$TOMBSTONE_SRC" --from-beginning --max-messages 3 \
    --property print.key=true --property print.value=true --property null.literal=null \
    >"$TMP/tombstones-console.out"
printf 'k\tnull\nk\t\nk\tnull\n' >"$TMP/tombstones-console.expected"
diff -u "$TMP/tombstones-console.expected" "$TMP/tombstones-console.out" \
    || fail "json-tombstones: Kafka console output did not distinguish tombstones and empty values"
echo "PASS json-tombstones Kafka console consumer"
zig-out/bin/kite consume -B -n 3 --idle 3s --json "$TOMBSTONE_SRC" 2>/dev/null \
    | jq -c . \
    | tee "$TMP/tombstones.jsonl" \
    | zig-out/bin/kite produce --json "$TOMBSTONE_DST"
zig-out/bin/kite consume -B -n 3 --idle 3s --json "$TOMBSTONE_DST" >"$TMP/tombstones-copy.jsonl" 2>/dev/null
for records in "$TMP/tombstones.jsonl" "$TMP/tombstones-copy.jsonl"; do
    got=$(jq -sc 'map(select(has("value") and (has("value_b64") | not)) | [.key, .value])' "$records")
    [ "$got" = '[["k",null],["k",""],["k",null]]' ] || fail "json-tombstones: unexpected records: $got"
done
echo "PASS json-tombstones jq roundtrip"

TOMBSTONE_COMPACT="kite-tombstone-compact-$(date +%s)-$RANDOM"
zig-out/bin/kite topic create -p 1 -r 1 --set cleanup.policy=compact "$TOMBSTONE_COMPACT"
if printf '%s\n' '{"value":null}' | zig-out/bin/kite produce --json "$TOMBSTONE_COMPACT" 2>"$TMP/invalid-record.err"; then
    fail "json-tombstones: compacted topic accepted a keyless tombstone"
fi
grep -Eiq 'INVALID_RECORD: .*Compacted topic cannot accept message without key.*; if the topic is compacted, records need a non-null key' \
    "$TMP/invalid-record.err" \
    || { cat "$TMP/invalid-record.err"; fail "json-tombstones: missing INVALID_RECORD hint or broker detail"; }
echo "PASS json-tombstones compacted topic diagnostics"

expect_json_produce_error() {
    local input=$1 expected=$2 label=$3 rc
    set +e
    printf '%s\n' "$input" | zig-out/bin/kite produce --json "$B64_SRC" >"$TMP/$label.out" 2>"$TMP/$label.err"
    rc=$?
    set -e
    [ "$rc" -eq 1 ] && grep -Fq "$expected" "$TMP/$label.err" || {
        echo "FAIL $label: expected status 1 and '$expected'"
        cat "$TMP/$label.err"
        exit 1
    }
}
expect_json_produce_error '{"value_b64":"!!!!"}' 'line 1: "value_b64" is not valid base64' invalid-value-base64
expect_json_produce_error '{"key_b64":"????","value":"x"}' 'line 1: "key_b64" is not valid base64' invalid-key-base64
expect_json_produce_error '{"value":"x","value_b64":"eA=="}' 'line 1: use "value" or "value_b64", not both' conflicting-value-fields
expect_json_produce_error '{"key":"k","key_b64":"aw==","value":"x"}' 'line 1: use "key" or "key_b64", not both' conflicting-key-fields
expect_json_produce_error '{"value":"x","headers":[{"key":"h","value":"x","value_b64":"eA=="}]}' \
    'line 1: use "value" or "value_b64", not both' conflicting-header-fields
expect_json_produce_error '{"key":"k"}' 'JSON object has no "value" or "value_b64" field' missing-json-value
expect_json_produce_error '{"id":1,"price":100}' 'use --format value to send the whole line' missing-json-value-hint
echo "PASS json-base64 input errors"

expect_json_produce_error '{"value":tru}' 'kite: line 1: invalid JSON' invalid-json-literal
expect_json_produce_error '{"value":{"x":}}' 'kite: line 1: invalid JSON' invalid-json-object-value
expect_json_produce_error '{"value":[1,]}' 'kite: line 1: invalid JSON' invalid-json-array
expect_json_produce_error '{"value":01}' 'kite: line 1: invalid JSON' invalid-json-number
expect_json_produce_error $'\n\t\n{"value":tru}' 'kite: line 3: invalid JSON' invalid-json-line-number
if grep -Fq 'broker acknowledged' "$TMP/invalid-json-literal.err" "$TMP/invalid-json-line-number.err"; then
    fail "malformed JSON without prior records should not report an acknowledgment count"
fi
echo "PASS malformed JSON input errors"

JSON_PARTIAL="kite-json-partial-$(date +%s)-$RANDOM"
zig-out/bin/kite topic create "$JSON_PARTIAL" >/dev/null
set +e
printf '%s\n' '{"value":1}' '{"value":2}' '{"value":tru}' '{"value":3}' \
    | zig-out/bin/kite produce --json "$JSON_PARTIAL" 2>"$TMP/json-partial.err"
rc=$?
set -e
[ "$rc" -eq 1 ] || fail "json-partial: malformed produce exited $rc, want 1"
grep -Eq 'kite: line 3: invalid JSON .*broker acknowledged 2 of 2 earlier record\(s\)' "$TMP/json-partial.err" \
    || fail "json-partial: missing malformed line or broker acknowledgment count"
got=$(zig-out/bin/kite consume -B -n 3 --idle 1s --format value "$JSON_PARTIAL")
[ "$got" = $'1\n2' ] || fail "json-partial: expected only the records before the malformed line, got [$got]"
echo "PASS malformed JSON preserves prior nontransactional records"

expect_partial_produce_error() {
    local format=$1 input=$2 expected_error=$3 expected_records=$4
    local topic="kite-$format-partial-$(date +%s)-$RANDOM" rc got
    zig-out/bin/kite topic create "$topic" >/dev/null
    set +e
    printf '%s' "$input" | zig-out/bin/kite produce --format "$format" "$topic" 2>"$TMP/$format-partial.err"
    rc=$?
    set -e
    [ "$rc" -eq 1 ] || fail "$format-partial: malformed produce exited $rc, want 1"
    grep -Fq "$expected_error; broker acknowledged 2 of 2 earlier record(s)" "$TMP/$format-partial.err" \
        || fail "$format-partial: missing malformed record or broker acknowledgment count"
    got=$(zig-out/bin/kite consume -B -n 3 --idle 1s --format value "$topic")
    [ "$got" = "$expected_records" ] || fail "$format-partial: expected only earlier records, got [$got]"
    echo "PASS malformed $format preserves prior nontransactional records"
}
expect_partial_produce_error csv $'k,v\na,1\nb,2\n"c,3\n' \
    'kite: csv row 3: unterminated quoted field' $'{"k":"a","v":"1"}\n{"k":"b","v":"2"}'
expect_partial_produce_error tsv $'k\t1\nk\t2\nk\tbad\t3\nk\t4\n' \
    "kite: line 3: malformed header 'bad' (want 'name: value')" $'1\n2'

python3 - <<'PY'
import json
import subprocess
import uuid

kite = "zig-out/bin/kite"
topic = "kite-linger-" + uuid.uuid4().hex
subprocess.run([kite, "topic", "create", "-p", "1", topic], check=True)
with subprocess.Popen([kite, "produce", topic], stdin=subprocess.PIPE) as stream:
    stream.stdin.write(b"first\nkey\tpart")
    stream.stdin.flush()
    first = subprocess.check_output([kite, "consume", "-B", "-n", "1", "--idle", "5s", topic], timeout=10)
    assert first == b"first\n", first
    subprocess.run([kite, "topic", "update", "-p", "3", topic], check=True)
    stream.communicate(b"ial\n" + b"".join(f"k{i}\tvalue\n".encode() for i in range(50)), timeout=10)
    assert stream.returncode == 0
rows = subprocess.check_output([kite, "consume", "-B", "--json", "-n", "52", "--idle", "5s", topic], timeout=10)
records = [json.loads(line) for line in rows.splitlines()]
assert len(records) == 52 and records[1]["value"] == "partial", records
assert {r["partition"] for r in records} == {0}
print("PASS linger with partial stdin and fixed routing across partition growth")
PY

python3 - <<'PY'
import re
import subprocess
import time
import uuid

kite = "zig-out/bin/kite"
topic = "kite-ack-latency-" + uuid.uuid4().hex
subprocess.run([kite, "topic", "create", "-p", "1", topic], check=True)
with subprocess.Popen([kite, "produce", topic], stdin=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as stream:
    stream.stdin.write("first\n")
    stream.stdin.flush()
    first = subprocess.check_output([kite, "consume", "-B", "-n", "1", "--idle", "5s", topic], timeout=10)
    assert first == b"first\n", first
    time.sleep(3)
    _, stderr = stream.communicate(timeout=10)
    assert stream.returncode == 0, stderr
latency = re.search(r"([0-9.]+)ms avg ack latency", stderr)
assert latency and float(latency[1]) < 1000, stderr
print(f"PASS ack latency: {latency[1]}ms with stdin open for 3s after delivery")
PY

}

check_consume() {

# Stopping bounds: `-n 1` on an empty topic bounds records, not time, so it
# must outlast the default 5s piped idle timeout; explicit idle still stops it.
EMPTY_TOPIC="kite-empty-$(date +%s)-$RANDOM"
docker exec "$NAME" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --topic "$EMPTY_TOPIC" \
    --partitions 1 --replication-factor 1 >/dev/null
set +e
timeout -k 2s 7s zig-out/bin/kite consume -v -B -n 1 "$EMPTY_TOPIC" >/dev/null 2>"$TMP/cap.err"
rc=$?
set -e
[ "$rc" -eq 124 ] || fail "bounds: 'kite consume -n 1' on an empty topic exited $rc before 7s; -n should only bound records"
grep -Fxq "kite: consuming '$EMPTY_TOPIC'; stop after 1 record; no idle timeout" "$TMP/cap.err" \
    || fail "bounds: missing cap-only diagnostic: $(<"$TMP/cap.err")"
set +e
timeout 10s zig-out/bin/kite consume -v -B -n 1 --idle 500ms "$EMPTY_TOPIC" >/dev/null 2>"$TMP/cap-idle.err"
rc=$?
set -e
[ "$rc" -eq 0 ] || fail "bounds: 'kite consume -n 1 --idle 500ms' on an empty topic exited $rc; expected a clean idle stop"
grep -Fxq "kite: consuming '$EMPTY_TOPIC'; stop after 1 record; idle timeout: 500 ms" "$TMP/cap-idle.err" \
    || fail "bounds: missing cap-and-idle diagnostic: $(<"$TMP/cap-idle.err")"
echo "PASS bounds"

STATUS_TOPIC="kite-status-$(date +%s)-$RANDOM"
zig-out/bin/kite topic create -p 1 -r 1 "$STATUS_TOPIC"
printf 'one\ntwo\n' | zig-out/bin/kite produce "$STATUS_TOPIC"
python3 - "$EMPTY_TOPIC" "$STATUS_TOPIC" <<'PY'
import errno
import json
import os
import pty
import re
import select
import shlex
import signal
import subprocess
import sys
import termios
import time

empty, topic = sys.argv[1:]
kite = ["zig-out/bin/kite", "consume"]
env = dict(os.environ, NO_COLOR="1")

def with_status(args, cols=80, stdout=subprocess.PIPE):
    master, slave = pty.openpty()
    termios.tcsetwinsize(slave, (24, cols))
    try:
        proc = subprocess.Popen(kite + args, stdout=stdout, stderr=slave, env=env)
    finally:
        os.close(slave)
    return proc, master

def finish(proc, master):
    try:
        out, _ = proc.communicate(timeout=12)
        err = bytearray()
        try:
            while chunk := os.read(master, 4096):
                err.extend(chunk)
        except OSError as exc:
            if exc.errno != errno.EIO:
                raise
        assert proc.returncode == 0, err
        return out, bytes(err)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        os.close(master)

read_end, write_end = os.pipe()
os.close(read_end)
proc, master = with_status(["-B", "-n", "1", topic], stdout=write_end)
os.close(write_end)
_, err = finish(proc, master)
assert err == b"", err

proc, master = with_status(["-n", "1", empty])
try:
    assert select.select([master], [], [], 8)[0], "no waiting status"
    assert b"waiting for 1 record" in os.read(master, 4096)
finally:
    proc.stdout.close()
_, err = finish(proc, master)
assert err.endswith(b"\r\x1b[K"), err
print("PASS consume clears status on closed stdout")

proc, master = with_status(["-B", topic])
out, err = finish(proc, master)
assert out == b"one\ntwo\n", out
frames = re.findall(rb"\r\x1b\[K([^\r\n]+)", err)
assert any(b"2 msgs  idle 5000 ms" in frame for frame in frames), frames
assert all(len(frame.decode("utf-8")) < 80 for frame in frames), frames
assert any(re.search("[▁-█]", frame.decode("utf-8")) for frame in frames), frames
assert not re.search(rb"\x1b\[1;\d+r", err), err
assert b"default for non-terminal stdout" not in err, err
print("PASS consume status fits an 80-column PTY")

def read_status(master, expected):
    deadline = time.monotonic() + 8
    output = bytearray()
    while expected not in output:
        assert select.select([master], [], [], max(0, deadline - time.monotonic()))[0], output
        output.extend(os.read(master, 4096))
    return output

master, slave = pty.openpty()
termios.tcsetwinsize(slave, (24, 80))
try:
    proc = subprocess.Popen(kite + ["-n", "1", empty], stdout=slave, stderr=slave,
                            env=env, process_group=0)
finally:
    os.close(slave)
try:
    setup = b"\x1b[1;23r"
    reset = b"\x1b[r"
    read_status(master, setup)
    for _ in range(2):
        proc.send_signal(signal.SIGTSTP)
        read_status(master, reset)
        deadline = time.monotonic() + 5
        while True:
            pid, status = os.waitpid(proc.pid, os.WNOHANG | os.WUNTRACED)
            if pid:
                assert os.WIFSTOPPED(status) and os.WSTOPSIG(status) == signal.SIGTSTP, status
                break
            assert time.monotonic() < deadline, "consume did not suspend"
            time.sleep(0.01)
        proc.send_signal(signal.SIGCONT)
        read_status(master, setup)
    proc.send_signal(signal.SIGINT)
    assert proc.wait(timeout=8) == 130
    read_status(master, reset)
finally:
    if proc.poll() is None:
        proc.kill()
        proc.wait()
    os.close(master)
print("PASS sticky consume resets margins on suspend and restores them on resume")

group = topic + "-group"
first = subprocess.check_output(kite + ["-q", "-g", group, "-B", "-n", "1", "--idle", "8s", topic], timeout=12)
assert first == b"one\n", first
proc, master = with_status(["-g", group, "-n", "1", "--idle", "8s", topic], cols=120)
out, err = finish(proc, master)
assert out == b"two\n" and b"waiting for 1 record" in err, (out, err)
assert b"new records only" not in err and b"-o start" not in err, err
print("PASS consume group resumes after its committed record without a misleading hint")

def command(*args, **kwargs):
    return subprocess.check_output([kite[0], *args], env=env, timeout=12, **kwargs)

assert command("peek", "-q", "--partition", "0", topic) == b"one\ntwo\n"
assert command("replay", "-q", "-o", "-1", "-n", "1", topic) == b"two\n"
assert command("replay", "-q", "-o", "5m", "-n", "2", topic) == b"one\ntwo\n"
assert command("replay", "-q", "-o", "0ms", "--idle", "300ms", topic) == b""
print("PASS peek and replay resolve relative and timestamp offsets")

def wait_for(fd, token):
    deadline = time.monotonic() + 8
    received = bytearray()
    while token not in received:
        assert select.select([fd], [], [], max(0, deadline - time.monotonic()))[0], received
        received.extend(os.read(fd, 4096))
    return bytes(received)

for piped in [False, True]:
    master, slave = pty.openpty()
    out_master, out_slave = pty.openpty()
    termios.tcsetwinsize(slave, (24, 80))
    before = termios.tcgetattr(slave)
    proc = subprocess.Popen(
        [kite[0], "tail", "--format", "json" if piped else "value", "-n", "1",
         *(["--heatstrip"] if piped else []), topic],
        stdin=slave, stdout=subprocess.PIPE if piped else out_slave, stderr=slave,
        env=dict(env, KITE_COLOR="always" if piped else "never"),
    )
    try:
        if piped:
            initial = wait_for(master, b"lag ")
            assert re.search(rb"(?m)^p0 +.*lag ", initial), initial
            os.write(master, b"h")
        wait_for(master, b"waiting for 1 record")
        os.write(master, b"p")
        wait_for(master, b"kite: paused")
        os.write(master, b"fh")
        feedback = wait_for(master, b"lag ")
        assert b"heatstrip on" in feedback, feedback
        assert b"[paused]" in feedback, feedback
        assert re.search(rb"(?m)^p0 +.*lag ", feedback), feedback
        assert (b"format tsv" in feedback) == (not piped), feedback
        value = b"pipe-record" if piped else b"tty-record"
        command("produce", "-q", topic, input=value + b"\n")
        output_fd = proc.stdout.fileno() if piped else out_master
        assert not select.select([output_fd], [], [], 0.6)[0], "received output while paused"
        os.write(master, b"h")
        hidden = wait_for(master, b"paused (p to resume)")
        erase = b"\x1b[2A\x1b[2K\x1b[1B\x1b[2K\x1b[1A"
        assert erase in hidden and b"heatstrip off" in hidden, hidden
        assert b"lag " not in hidden.split(b"heatstrip off", 1)[1], hidden
        os.write(master, b"p")
        wait_for(master, b"kite: resumed")
        output = wait_for(output_fd, b"\n")
        if piped:
            assert b"\x1b" not in output and json.loads(output)["value"].encode() == value, output
        else:
            assert output == b"\t" + value + b"\r\n", output
        assert proc.wait(timeout=10) == 0
        assert termios.tcgetattr(slave) == before, "terminal settings left modified"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        for fd in [master, slave, out_master, out_slave]:
            os.close(fd)
print("PASS consume PTY pause, format, heatstrip render and erase, clean pipe and terminal restore")

shell, master = pty.fork()
if shell == 0:
    termios.tcsetwinsize(0, (24, 80))
    os.execvpe("bash", ["bash", "--noprofile", "--norc", "-i"],
               dict(env, PS1="kite-test$ ", PROMPT_COMMAND="", TERM="dumb", KITE_COLOR="never"))
try:
    wait_for(master, b"kite-test$ ")
    os.write(master, shlex.join([kite[0], "tail", topic]).encode() + b"\n")
    setup = b"\x1b[1;23r"
    reset = b"\x1b[r"
    wait_for(master, setup)
    os.write(master, b"h")
    enabled = wait_for(master, b"lag ")
    assert reset in enabled and b"heatstrip on" in enabled, enabled
    os.write(master, b"h")
    disabled = wait_for(master, setup)
    assert b"heatstrip off" in disabled, disabled
    os.write(master, b"\x1a")
    stopped = wait_for(master, b"kite-test$ ")
    assert reset in stopped and b"Stopped" in stopped, stopped
    os.write(master, b"fg\n")
    wait_for(master, setup)
    os.write(master, b"\x03")
    exited = wait_for(master, b"kite-test$ ")
    assert reset in exited, exited
    print("PASS sticky consume switches to heatstrip and survives Ctrl-Z/fg with live controls")

    tail = shlex.join([kite[0], "tail", "--heatstrip", topic])
    os.write(master, tail.encode() + b"\n")
    initial = wait_for(master, b"lag ")
    assert re.search(rb"(?m)^p0 +.*lag ", initial), initial
    os.write(master, b"\x1a")
    stopped = wait_for(master, b"kite-test$ ")
    assert b"Stopped" in stopped, stopped
    os.write(master, b"printf '%s\\n' 'shell output after suspend'; fg\n")
    resumed = wait_for(master, b"lag ")
    marker = b"\r\nshell output after suspend\r\n"
    assert marker in resumed, resumed
    assert not re.search(rb"\x1b\[\d*A", resumed.split(marker, 1)[1]), resumed
finally:
    os.close(master)
    os.kill(shell, signal.SIGKILL)
    os.waitpid(shell, 0)
print("PASS consume PTY foregrounding redraws heatstrip without erasing shell output")
PY

FOLLOW_TOPIC="kite-follow-$(date +%s)-$RANDOM"
zig-out/bin/kite topic create -p 1 -r 1 "$FOLLOW_TOPIC" >/dev/null
trap 'if [ -n "${FOLLOW_PID:-}" ]; then
    kill "$FOLLOW_PID" 2>/dev/null || true
    wait "$FOLLOW_PID" 2>/dev/null || true
fi' EXIT
KITE_FOLLOW_METADATA_MS=250 timeout -k 2s 20s zig-out/bin/kite consume \
    -B --follow -n 6 --format json "$FOLLOW_TOPIC" >"$TMP/follow.json" 2>"$TMP/follow.err" &
FOLLOW_PID=$!
printf '%s\n' before-0 before-1 | zig-out/bin/kite produce --format value "$FOLLOW_TOPIC"
deadline=$((SECONDS + 8))
until grep -q '"value":"before-1"' "$TMP/follow.json"; do
    [ "$SECONDS" -lt "$deadline" ] || fail "follow: did not read the initial partition: $(<"$TMP/follow.err")"
    sleep 0.1
done
zig-out/bin/kite topic update --partitions 4 "$FOLLOW_TOPIC" >/dev/null
# Force one record per batch so sticky routing visits every partition.
printf 'batch.size=1\n' >"$TMP/follow-produce.properties"
printf '%s\n' after-0 after-1 after-2 after-3 | zig-out/bin/kite produce --config "$TMP/follow-produce.properties" --format value "$FOLLOW_TOPIC"
wait "$FOLLOW_PID" || fail "follow: did not read all records after expansion: $(<"$TMP/follow.err")"
unset FOLLOW_PID
for p in 0 1 2 3; do
    offset=0
    if [ "$p" -eq 0 ]; then offset=2; fi
    grep -F "\"partition\":$p,\"offset\":$offset," "$TMP/follow.json" | grep -Fq '"value":"after-' \
        || fail "follow: missing record at partition $p offset $offset"
done
echo "PASS follow discovers new partitions and preserves existing offsets"

python3 - "$FOLLOW_TOPIC-recreated" "$TMP" <<'PY'
import os, signal, subprocess, sys, time
from pathlib import Path

topic, tmp = sys.argv[1:]
kite = "zig-out/bin/kite"

def run(*args, data=None):
    subprocess.run([kite, *args, topic], input=data, check=True, timeout=15)

run("topic", "create", "-p", "1")
props = Path(tmp) / "long-fetch.properties"
props.write_text("fetch.max.wait.ms=3000\n")
start = time.monotonic()
idle = subprocess.run([kite, "consume", "-t", "100ms", "--config", str(props), topic],
                      stdout=subprocess.PIPE, check=True, timeout=2)
assert not idle.stdout and time.monotonic() - start < 2
run("produce", data=b"one\ntwo\n")
with subprocess.Popen([kite, "consume", "-B", "--follow", topic], stdout=subprocess.PIPE,
                      stderr=subprocess.PIPE, env=dict(os.environ, KITE_FOLLOW_METADATA_MS="250")) as follower:
    try:
        import select
        assert select.select([follower.stdout], [], [], 10)[0]
        assert follower.stdout.read(8) == b"one\ntwo\n"
        follower.send_signal(signal.SIGSTOP)
        run("topic", "delete", "-y")
        time.sleep(1)
        run("topic", "create", "-p", "1")
        run("produce", data=b"new1\nnew2\nnew3\n")
        follower.send_signal(signal.SIGCONT)
        out, err = follower.communicate(timeout=10)
        assert follower.returncode == 1 and not out and b"was recreated" in err, (out, err)
    finally:
        if follower.poll() is None:
            follower.kill()
print("PASS idle caps Fetch and follow stops on replacement topic")
PY

# The group consume above creates __consumer_offsets. It must be hidden without -a.
if zig-out/bin/kite topic list -a | grep -qx '__consumer_offsets'; then
    if zig-out/bin/kite topic list | grep -qx '__consumer_offsets'; then
        fail "topic: __consumer_offsets visible without -a"
    fi
else
    echo "SKIP topic: __consumer_offsets assertion (broker has not created it)"
fi

}

check_csv_pipe() {

# CSV over a pipe must yield the same records as file redirection (a pipe's
# first read is not seekable and used to be mistaken for EOF), including
# --key column selection; a slow, chunked writer must not truncate or hang.
csv_topic() {
    local t="kite-csv-$1-$(date +%s)-$RANDOM"
    docker exec "$NAME" /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 --create --topic "$t" \
        --partitions 1 --replication-factor 1 >/dev/null
    echo "$t"
}
# One JSON line per record with the per-topic/per-run fields dropped so two
# topics can be compared (values with embedded newlines stay on one line).
csv_dump() {
    timeout 20s zig-out/bin/kite consume -B --idle 2s --json "$1" 2>/dev/null \
        | sed -E 's/^\{"topic":"[^"]*","partition":[0-9]+,"offset":([0-9]+),"timestamp":[0-9]+,/{"offset":\1,/'
}
for fixture in users events; do
    file="examples/data/$fixture.csv"
    if [ "$fixture" = events ]; then keyopt=(--key user_id); records=8; else keyopt=(); records=6; fi
    t_file=$(csv_topic "file-$fixture")
    t_pipe=$(csv_topic "pipe-$fixture")
    t_slow=$(csv_topic "slow-$fixture")
    zig-out/bin/kite produce --csv "${keyopt[@]}" "$t_file" <"$file"
    cat "$file" | timeout 20s zig-out/bin/kite produce --csv "${keyopt[@]}" "$t_pipe" \
        || fail "csv-pipe: 'cat $file | kite produce --csv' exited $?"
    while IFS= read -r line || [ -n "$line" ]; do
        printf '%s\n' "$line"
        sleep 0.2
    done <"$file" | timeout 30s zig-out/bin/kite produce --csv "${keyopt[@]}" "$t_slow" \
        || fail "csv-pipe: slow chunked pipe for $file exited $?"
    want=$(csv_dump "$t_file")
    n=$(printf '%s\n' "$want" | grep -c .)
    [ "$n" -eq "$records" ] || fail "csv-pipe: file redirection of $file produced $n records, expected $records"
    [ "$(csv_dump "$t_pipe")" = "$want" ] || fail "csv-pipe: pipe input of $file differs from file redirection"
    [ "$(csv_dump "$t_slow")" = "$want" ] || fail "csv-pipe: slow pipe input of $file differs from file redirection"
    if [ "$fixture" = events ]; then
        printf '%s\n' "$want" | grep -qF '"key":"u-1","headers":[],"value":"{\"event_id\":\"e-1\",\"user_id\":\"u-1\"' \
            || fail "csv-pipe: --key user_id did not set the key / keep the user_id field"
    fi
done
csv_header_topic=$(csv_topic header)
for keyopt in "" "--key a"; do
    if printf 'a,"a"\n1,2\n' | zig-out/bin/kite produce --csv $keyopt "$csv_header_topic" 2>"$TMP/csv.err"; then
        fail "csv: duplicate column accepted"
    fi
    grep -Fq "duplicate csv column 'a'" "$TMP/csv.err" || fail "csv: missing duplicate column diagnostic"
done
if printf 'id,value\n1,"a"xx\n' | zig-out/bin/kite produce --csv "$csv_header_topic" 2>"$TMP/csv.err"; then
    fail "csv: trailing text accepted"
fi
grep -Fq "unexpected text after closing quote" "$TMP/csv.err" || fail "csv: missing trailing text diagnostic"
printf '\357\273\277"id","value"\n1,x\n' | zig-out/bin/kite produce --csv --key id "$csv_header_topic"
csv_output=$(csv_dump "$csv_header_topic")
[[ "$csv_output" == *'"offset":0,"key":"1"'* && "$csv_output" == *'\"id\":\"1\",\"value\":\"x\"'* ]] \
    || fail "csv: unexpected BOM or rejected-row output $csv_output"
echo "PASS csv-pipe"

}

check_pipes_and_topics() {

local topic=kite-e2e-pipe
zig-out/bin/kite topic create -p 1 "$topic"
printf '%01024d\n' {1..256} | zig-out/bin/kite produce --format value "$topic"

# Early pipe closure: once `head` exits, kite sees the closed sink and must
# exit 0 without SIGPIPE noise on stderr (README: status 0).
err="$TMP/early-pipe.err"
set +e
zig-out/bin/kite consume -B -t 5s "$topic" 2>"$err" | head -n 1 >/dev/null
rc=${PIPESTATUS[0]}
set -e
[ "$rc" -eq 0 ] || fail "early-pipe: kite consume exited $rc after head closed the pipe"
if grep -qiE 'sigpipe|broken pipe' "$err"; then
    cat "$err"
    fail "early-pipe: SIGPIPE noise on stderr"
fi
rm -f "$err"
echo "PASS early-pipe"

# /dev/full: a write error must surface as a nonzero exit with a kite: line.
if [ -w /dev/full ] && ! echo probe >/dev/full 2>/dev/null; then
    err="$TMP/dev-full.err"
    set +e
    zig-out/bin/kite consume -B -t 5s "$topic" >/dev/full 2>"$err"
    rc=$?
    set -e
    [ "$rc" -ne 0 ] || fail "dev-full: kite consume exited 0 despite full sink"
    grep -q "kite: cannot write stdout" "$err" || {
        cat "$err"
        fail "dev-full: no 'cannot write stdout' error line"
    }
    rm -f "$err"
    echo "PASS dev-full"
else
    echo "SKIP dev-full"
fi

# ---------------------------------------------------------------- topics
echo "== topic management =="
TT=kite-topic-e2e
TERR="$TMP/topic.err"
zig-out/bin/kite topic delete -y --if-exists "$TT" >/dev/null 2>&1 || true

zig-out/bin/kite topic create -p 3 -r 1 --set retention.ms=3600000 "$TT" 2>"$TERR" || {
    cat "$TERR"; fail "topic: create -p 3 -r 1 failed";
}
zig-out/bin/kite topic list | grep -qx "$TT" || fail "topic: $TT missing from 'topic list'"
line=$(zig-out/bin/kite topic list --json | grep "\"name\":\"$TT\"")
{ grep -q '"partitions":3' <<<"$line" &&
  grep -q '"replication_factor":1' <<<"$line" &&
  grep -q '"internal":false' <<<"$line"; } \
    || fail "topic: list --json row wrong: $line"

set +e
err=$(zig-out/bin/kite topic create "$TT" 2>&1 >/dev/null)
rc=$?
set -e
[ "$rc" -eq 1 ] && grep -q "topic '$TT' already exists" <<<"$err" \
    || fail "topic: second create exited $rc, want 1 'already exists' ($err)"
zig-out/bin/kite topic create --if-not-exists "$TT" 2>/dev/null \
    || fail "topic: create --if-not-exists did not exit 0"

if zig-out/bin/kite topic update -p 5 --set retention.ms=oops "$TT" 2>"$TERR"; then
    fail "topic: invalid combined update succeeded"
fi
grep -q INVALID_CONFIG "$TERR" || fail "topic: expected INVALID_CONFIG"
line=$(zig-out/bin/kite topic list --json | grep -F "\"name\":\"$TT\"")
grep -q '"partitions":3,' <<<"$line" || fail "topic: invalid update increased partition count"
zig-out/bin/kite topic update --partitions 5 --set retention.ms=3600000 "$TT" 2>/dev/null \
    || fail "topic: update --partitions 5 failed"
# CreatePartitions can succeed before the broker publishes the new metadata.
deadline=$((SECONDS + 15))
line=
while (( (remaining = deadline - SECONDS) > 0 )); do
    line=$(timeout -s KILL "${remaining}s" zig-out/bin/kite topic list --json | grep -F "\"name\":\"$TT\"") || true
    if grep -q '"partitions":5,' <<<"$line"; then
        break
    fi
    sleep 0.1
done
grep -q '"partitions":5,' <<<"$line" || fail "topic: partitions not 5 after update: [$line]"

diagnostic_config="$TMP/diagnostic config's.yaml"
diagnostic_config_arg="'$TMP/diagnostic config'\\''s.yaml'"
diagnostic_bin_dir="$PWD/zig-out/bin"
printf 'default: e2e\nclusters:\n  e2e:\n    bootstrap.servers: %s\n  e2e-env:\n    bootstrap.servers: %s\n  e2e-other:\n    bootstrap.servers: 127.0.0.1:1\n' "$BOOTSTRAP_SERVERS" "$BOOTSTRAP_SERVERS" >"$diagnostic_config"
expect_missing_error() {
    local expected=$1 rc=0
    shift
    KITE_COLOR=never "$diagnostic_bin_dir/kite" "$@" >"$TMP/missing.out" 2>"$TMP/missing.err" || rc=$?
    if [ "$rc" -ne 1 ] || [ -s "$TMP/missing.out" ] || ! cmp -s "$TMP/missing.err" <(printf '%s\n' "$expected"); then
        cat "$TMP/missing.out" "$TMP/missing.err"
        fail "missing resource: $* exited $rc; expected exit 1, empty stdout and stderr line: $expected"
    fi
}
replay_list_hint() {
    local hint
    hint=$(sed -n 's/^.*; try: //p' "$TMP/missing.err")
    env -u KITE_TARGET -u KAFKA_PROPERTIES -u BOOTSTRAP_SERVERS \
        PATH="$diagnostic_bin_dir:$PATH" KITE_COLOR=never bash -c "$hint --verbose" \
        >"$TMP/replay.out" 2>"$TMP/replay.err" \
        || { cat "$TMP/replay.err"; fail "missing resource: list hint did not replay: $hint"; }
    if [ "$#" -gt 0 ]; then
        grep -Fq "@$1 ($diagnostic_config)" "$TMP/replay.err" || fail "missing resource: list hint did not use cluster '$1': $hint"
    fi
    grep -Fxq "$TT" "$TMP/replay.out" || fail "missing resource: list hint did not reach the fixture broker: $hint"
}
expect_missing_error "kite: consumer group 'kite-e2e-ghost' not found on cluster 'e2e': GROUP_ID_NOT_FOUND; try: kite group list --all @e2e --config $diagnostic_config_arg" \
    group describe kite-e2e-ghost @e2e --config "$diagnostic_config"
KITE_TARGET= expect_missing_error "kite: topic 'kite-e2e-missing' does not exist on cluster 'e2e': UNKNOWN_TOPIC_OR_PARTITION; try: kite topic list @e2e --config $diagnostic_config_arg" \
    consume kite-e2e-missing --config "$diagnostic_config"
KITE_TARGET=e2e-env expect_missing_error "kite: topic 'kite-e2e-missing' does not exist on cluster 'e2e-env': UNKNOWN_TOPIC_OR_PARTITION; try: kite topic list @e2e-env --config $diagnostic_config_arg" \
    consume kite-e2e-missing --config "$diagnostic_config"
replay_list_hint e2e-env
(
    mkdir "$TMP/env-config"
    cd "$TMP/env-config"
    printf 'clusters:\n  e2e-env:\n    bootstrap.servers: 127.0.0.1:1\n' >kite.yaml
    KAFKA_PROPERTIES="$diagnostic_config" KITE_TARGET=e2e-env BOOTSTRAP_SERVERS=127.0.0.1:1 \
        expect_missing_error "kite: topic 'kite-e2e-missing' does not exist on cluster 'e2e-env': UNKNOWN_TOPIC_OR_PARTITION; try: kite topic list @e2e-env --config $diagnostic_config_arg" \
        consume kite-e2e-missing
    replay_list_hint e2e-env
)
(
    mkdir "$TMP/env-bootstrap"
    cd "$TMP/env-bootstrap"
    printf 'bootstrap.servers=127.0.0.1:1\n' >kite.properties
    KAFKA_PROPERTIES= KITE_TARGET= BOOTSTRAP_SERVERS="$BOOTSTRAP_SERVERS" \
        expect_missing_error "kite: topic 'kite-e2e-missing' does not exist on bootstrap '$BOOTSTRAP_SERVERS': UNKNOWN_TOPIC_OR_PARTITION; try: kite topic list --bootstrap $BOOTSTRAP_SERVERS" \
        consume kite-e2e-missing
    replay_list_hint
)
expect_missing_error "kite: partition 9 not found in topic '$TT' on cluster 'e2e'; valid partitions: 0..4" \
    consume --partition 9 "$TT" @e2e --config "$diagnostic_config"
expect_missing_error "kite: topic 'kite-e2e-missing' does not exist on bootstrap '$BOOTSTRAP_SERVERS': UNKNOWN_TOPIC_OR_PARTITION; try: kite topic list --bootstrap $BOOTSTRAP_SERVERS" \
    topic update --partitions 2 kite-e2e-missing --bootstrap "$BOOTSTRAP_SERVERS"
expect_missing_error "kite: topic 'kite-e2e-missing' does not exist on bootstrap '$BOOTSTRAP_SERVERS' (overriding cluster 'e2e-other'): UNKNOWN_TOPIC_OR_PARTITION; try: kite topic list @e2e-other --config $diagnostic_config_arg --bootstrap $BOOTSTRAP_SERVERS" \
    consume kite-e2e-missing @e2e-other --config "$diagnostic_config" --bootstrap "$BOOTSTRAP_SERVERS"
replay_list_hint e2e-other
expect_missing_error "kite: topic 'kite-e2e-missing' does not exist (--require-existing prevents creation) on cluster 'e2e': UNKNOWN_TOPIC_OR_PARTITION; try: kite topic list @e2e --config $diagnostic_config_arg" \
    produce --require-existing kite-e2e-missing @e2e --config "$diagnostic_config"
for unsafe_path in "$TMP/"$'new\nline.yaml' "$TMP/"$'bidi\u202e.yaml'; do
    cp "$diagnostic_config" "$unsafe_path"
    expect_missing_error "kite: topic 'kite-e2e-missing' does not exist on cluster 'e2e': UNKNOWN_TOPIC_OR_PARTITION" \
        consume kite-e2e-missing @e2e --config "$unsafe_path"
done
echo "PASS missing resource diagnostics"

zig-out/bin/kite topic update -p 5 --set retention.ms=7200000 "$TT" 2>/dev/null \
    || fail "topic: update --set failed"
docker exec "$NAME" /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server localhost:9092 --entity-type topics \
    --entity-name "$TT" --describe 2>/dev/null | grep -q 'retention.ms=7200000' \
    || fail "topic: retention.ms=7200000 not visible to kafka-configs"
zig-out/bin/kite topic update --unset retention.ms "$TT" 2>/dev/null \
    || fail "topic: update --unset failed"
if docker exec "$NAME" /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server localhost:9092 --entity-type topics \
    --entity-name "$TT" --describe 2>/dev/null | grep -q 'retention.ms='; then
    fail "topic: retention.ms still set after --unset"
fi

set +e
err=$(zig-out/bin/kite topic update --partitions 2 "$TT" 2>&1 >/dev/null)
rc=$?
set -e
[ "$rc" -eq 1 ] && grep -q "INVALID_PARTITIONS" <<<"$err" \
    || fail "topic: shrink exited $rc, want 1 INVALID_PARTITIONS ($err)"

zig-out/bin/kite topic delete -y "$TT" 2>/dev/null || fail "topic: delete -y failed"
gone=0
for _ in 1 2 3 4 5 6 7 8 9 10; do
    zig-out/bin/kite topic list | grep -qx "$TT" || { gone=1; break; }
    sleep 1
done
[ "$gone" -eq 1 ] || fail "topic: $TT still in list after delete"
set +e
err=$(zig-out/bin/kite topic delete -y "$TT" 2>&1 >/dev/null)
rc=$?
set -e
[ "$rc" -eq 1 ] && grep -q "topic '$TT' does not exist" <<<"$err" \
    || fail "topic: second delete exited $rc, want 1 'does not exist' ($err)"
grep -Eq 'UNKNOWN_TOPIC_(OR_PARTITION|ID); try: kite topic list' <<<"$err" \
    || fail "topic: missing Kafka code or list hint after second delete ($err)"
zig-out/bin/kite topic delete -y --if-exists "$TT" 2>/dev/null \
    || fail "topic: delete --if-exists did not exit 0"

# A freshly created topic is consumable immediately (waitForTopic poll).
zig-out/bin/kite topic create "$TT" 2>/dev/null || fail "topic: recreate failed"
timeout 15s zig-out/bin/kite consume -n 0 --idle 500ms "$TT" >/dev/null 2>&1 \
    || fail "topic: consume on fresh topic failed"
zig-out/bin/kite topic delete -y "$TT" >/dev/null 2>&1 || true
rm -f "$TERR"
echo "PASS topic"

}

check_txn() {

echo "== transactional produce =="
TXN_TOPIC=kite-txn-e2e
zig-out/bin/kite topic delete -y --if-exists "$TXN_TOPIC" >/dev/null 2>&1 || true
zig-out/bin/kite topic create -p 3 -r 1 "$TXN_TOPIC" >/dev/null 2>&1 \
    || fail "txn: create $TXN_TOPIC failed"

printf 'k1\tv1\nk2\tv2\nk3\tv3\nk4\tv4\nk5\tv5\nk6\tv6\n' \
    | zig-out/bin/kite produce --txn kite-e2e-tx1 "$TXN_TOPIC" 2>/dev/null \
    || fail "txn: committed produce failed"
got=$(zig-out/bin/kite consume -B -n 6 --idle 3s --format value "$TXN_TOPIC" 2>/dev/null | sort)
want=$(printf 'v1\nv2\nv3\nv4\nv5\nv6')
[ "$got" = "$want" ] || fail "txn: committed consume mismatch: got=[$got]"

# Empty stdin with --txn succeeds cleanly.
zig-out/bin/kite produce --txn kite-e2e-tx1 "$TXN_TOPIC" </dev/null 2>/dev/null \
    || fail "txn: empty stdin failed"

# Reusing the same transactional ID commits a second transaction.
printf 'k7\tv7\n' \
    | zig-out/bin/kite produce --txn kite-e2e-tx1 "$TXN_TOPIC" 2>/dev/null \
    || fail "txn: second run with same --txn ID failed"
got=$(zig-out/bin/kite consume -B -n 7 --idle 3s --format value "$TXN_TOPIC" 2>/dev/null | sort)
want=$(printf 'v1\nv2\nv3\nv4\nv5\nv6\nv7')
[ "$got" = "$want" ] || fail "txn: second commit mismatch: got=[$got]"

TXN_DRAIN_VALUE=kite-abort-fixture-drain
printf 'batch.size=1\n' >"$TMP/txn-abort.properties"
abort_after_records_visible() (
    local mode=$1 topic=$2 tid=$3 input=$4 expected=$5 drain_line=${6-}
    local fifo="$TMP/$tid.stdin" log="$TMP/$tid.err" consume_log="$TMP/$tid.consume.err"
    local pid= seen rc expected_rc i count=1
    local args=(--config "$TMP/txn-abort.properties" --txn "$tid")
    if [ "$mode" != sigint ]; then
        args+=(--json)
    fi

    mkfifo "$fifo" || fail "txn: could not create stdin for $tid"
    trap 'if [ -n "$pid" ]; then kill -KILL "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi' EXIT
    zig-out/bin/kite produce "${args[@]}" "$topic" <"$fifo" 2>"$log" &
    pid=$!
    exec 3>"$fifo" || fail "txn: could not open stdin for $tid"
    printf '%s\n' "$input" >&3 || fail "txn: could not send input to $tid"
    if [ -n "$drain_line" ]; then
        # Five more batches on the second record's partition fill its in-flight
        # window, forcing the producer to drain (and retry) both fixture batches.
        for ((i = 0; i < 5; i++)); do
            printf '%s\n' "$drain_line" >&3
        done
        count=7
    fi

    # CompleteAbort alone does not prove the broker appended the records.
    if ! seen=$(timeout -s KILL 15s zig-out/bin/kite consume -B --read-uncommitted \
        -n "$count" --idle 3s --format value "$topic" 2>"$consume_log" \
        | awk -v count="$count" -v drain="$TXN_DRAIN_VALUE" 'count == 1 || $0 != drain' | sort); then
        cat "$log" "$consume_log" >&2
        fail "txn: could not read the pre-abort records of $tid"
    fi
    if [ "$seen" != "$expected" ]; then
        if [ "$mode" = malformed ] && [ -z "$seen" ] && kill -0 "$pid" 2>/dev/null; then
            # Line 2 must be malformed, so no filler can trigger a drain.
            # Retry only this unconfirmed setup, never the parse/abort checks.
            echo "txn: $tid's valid record was not visible; retrying setup" >&2
            return 75
        fi
        cat "$log" "$consume_log" >&2
        fail "txn: $tid did not send the expected records before abort: [$seen]"
    fi

    if [ "$mode" = invalid ]; then
        printf 'not-valid-json\n' >&3
        expected_rc=1
    elif [ "$mode" = malformed ]; then
        # Send both malformed lines together before the producer can close stdin.
        python3 -c 'import os, sys; os.write(3, ("\n".join(sys.argv[1:]) + "\n").encode())' \
            '{"value":tru}' '{"value":{"x":}}' \
            || fail "txn: could not send malformed input to $tid"
        expected_rc=1
    else
        printf 'k3\tpartial-without-newline' >&3
        # Exercise an interrupted mid-line read, not just an idle pipe.
        timeout 5s python3 - <<'PY' || fail "txn: $tid did not read the partial line"
import array
import fcntl
import termios
import time

pending = array.array("i", [0])
while True:
    fcntl.ioctl(3, termios.FIONREAD, pending)
    if pending[0] == 0:
        break
    time.sleep(0.01)
PY
        kill -INT "$pid" || fail "txn: could not signal $tid"
        expected_rc=130
    fi
    # Keep stdin open so EOF cannot commit the transaction.
    rc=0
    wait "$pid" || rc=$?
    pid=
    if [ "$rc" -ne "$expected_rc" ]; then
        cat "$log" >&2
        fail "txn: $tid produce exited $rc, want $expected_rc"
    fi
)

# Aborted run (mid-stream parse error after both records are visible):
# read_committed sees nothing; --read-uncommitted sees the flushed records.
TXN_ABORT=kite-txn-abort-e2e
zig-out/bin/kite topic delete -y --if-exists "$TXN_ABORT" >/dev/null 2>&1 || true
zig-out/bin/kite topic create -p 3 -r 1 "$TXN_ABORT" >/dev/null 2>&1 \
    || fail "txn: create $TXN_ABORT failed"
abort_after_records_visible invalid "$TXN_ABORT" kite-e2e-abort \
    "$(printf '{"key":"a","value":"before-err-1"}\n{"key":"b","value":"before-err-2"}')" \
    "$(printf 'before-err-1\nbefore-err-2')" "{\"key\":\"b\",\"value\":\"$TXN_DRAIN_VALUE\"}"
wait_complete_abort() {
    local tid=$1
    local desc=""
    local deadline=$(( $(date +%s%3N) + 15000 ))
    local remaining duration
    while (( (remaining = deadline - $(date +%s%3N)) > 0 )); do
        printf -v duration '%d.%03ds' "$((remaining / 1000))" "$((remaining % 1000))"
        desc=$(timeout -s KILL "$duration" docker exec "$NAME" /opt/kafka/bin/kafka-transactions.sh --bootstrap-server localhost:9092 describe --transactional-id "$tid" 2>/dev/null || true)
        if echo "$desc" | grep -q "CompleteAbort"; then
            return 0
        fi
        (( (remaining = deadline - $(date +%s%3N)) > 0 )) || break
        (( remaining <= 200 )) || remaining=200
        printf -v duration '0.%03ds' "$remaining"
        sleep "$duration"
    done
    fail "txn: $tid did not reach CompleteAbort: [$desc]"
}

wait_complete_abort kite-e2e-abort
printf '{"key":"a","value":"sentinel-a"}\n{"key":"b","value":"sentinel-b"}\n' \
    | zig-out/bin/kite produce --txn kite-e2e-abort-sentinel --json "$TXN_ABORT" >/dev/null 2>&1 \
    || fail "txn: committed sentinel produce to $TXN_ABORT failed"
rc_out=$(zig-out/bin/kite consume -B -n 2 --idle 3s --format value "$TXN_ABORT" 2>/dev/null | sort)
rc_want=$(printf 'sentinel-a\nsentinel-b')
[ "$rc_out" = "$rc_want" ] || fail "txn: read_committed did not see only sentinels after abort: [$rc_out]"
ru_out=$(zig-out/bin/kite consume -B --read-uncommitted -n 9 --idle 3s --format value "$TXN_ABORT" 2>/dev/null \
    | awk -v drain="$TXN_DRAIN_VALUE" '$0 != drain' | sort)
ru_want=$(printf 'before-err-1\nbefore-err-2\nsentinel-a\nsentinel-b')
[ "$ru_out" = "$ru_want" ] || fail "txn: read_uncommitted did not see aborted + sentinel records: [$ru_out]"

for attempt in 1 2 3; do
    TXN_INVALID_JSON="kite-txn-invalid-json-$(date +%s)-$RANDOM-$attempt"
    TXN_INVALID_ID="kite-e2e-invalid-json-$RANDOM-$attempt"
    zig-out/bin/kite topic create "$TXN_INVALID_JSON" >/dev/null
    if abort_after_records_visible malformed "$TXN_INVALID_JSON" "$TXN_INVALID_ID" '{"value":42}' 42; then
        break
    else
        rc=$?
    fi
    [ "$rc" -eq 75 ] || exit "$rc"
    [ "$attempt" -lt 3 ] || fail "txn: valid record not visible in any malformed JSON setup"
done
grep -Fq 'kite: line 2: invalid JSON' "$TMP/$TXN_INVALID_ID.err" \
    || fail "txn: malformed JSON produce did not report the invalid line"
wait_complete_abort "$TXN_INVALID_ID"
got=$(zig-out/bin/kite consume -B --read-uncommitted -n 2 --idle 1s --format value "$TXN_INVALID_JSON")
[ "$got" = 42 ] || fail "txn: expected only the flushed record before malformed JSON, got [$got]"
got=$(zig-out/bin/kite consume -B -n 1 --idle 1s --format value "$TXN_INVALID_JSON")
[ -z "$got" ] || fail "txn: malformed JSON committed records: [$got]"
echo "PASS malformed JSON aborts an already-sent record (CompleteAbort)"

# Aborted run on SIGINT after records flushed: read_committed sees only later sentinels.
TXN_INT=kite-txn-sigint-e2e
zig-out/bin/kite topic delete -y --if-exists "$TXN_INT" >/dev/null 2>&1 || true
zig-out/bin/kite topic create -p 3 -r 1 "$TXN_INT" >/dev/null 2>&1 \
    || fail "txn: create $TXN_INT failed"
abort_after_records_visible sigint "$TXN_INT" kite-e2e-sigint \
    "$(printf 'k1\tbefore-int-1\nk2\tbefore-int-2')" \
    "$(printf 'before-int-1\nbefore-int-2')" "$(printf 'k2\t%s' "$TXN_DRAIN_VALUE")"
wait_complete_abort kite-e2e-sigint
printf 'k1\tsentinel-int-1\nk2\tsentinel-int-2\n' \
    | zig-out/bin/kite produce --txn kite-e2e-sigint-sentinel "$TXN_INT" >/dev/null 2>&1 \
    || fail "txn: committed sentinel produce to $TXN_INT failed"
rc_out=$(zig-out/bin/kite consume -B -n 2 --idle 3s --format value "$TXN_INT" 2>/dev/null | sort)
rc_want=$(printf 'sentinel-int-1\nsentinel-int-2')
[ "$rc_out" = "$rc_want" ] || fail "txn: read_committed did not see only sentinels after SIGINT abort: [$rc_out]"
ru_out=$(zig-out/bin/kite consume -B --read-uncommitted -n 9 --idle 3s --format value "$TXN_INT" 2>/dev/null \
    | awk -v drain="$TXN_DRAIN_VALUE" '$0 != drain' | sort)
ru_want=$(printf 'before-int-1\nbefore-int-2\nsentinel-int-1\nsentinel-int-2')
[ "$ru_out" = "$ru_want" ] || fail "txn: read_uncommitted did not see SIGINT-aborted + sentinel records: [$ru_out]"

zig-out/bin/kite topic delete -y "$TXN_TOPIC" "$TXN_ABORT" "$TXN_INT" >/dev/null 2>&1 || true
echo "PASS txn"

}

check_groups() {
    local suite=$1
    local group_log=${KITE_GROUP_LOG_DIR:-$HOME/kite-group-e2e-$(date +%s)}
    mkdir -p "$group_log"
    echo "group logs: $group_log"
    python3 scripts/check-groups.py "$PWD/zig-out/bin/kite" "$group_log" "$suite"
}

shards=("$SHARD")
if [ "$SHARD" = all ]; then
    shards=(produce consume-admin transactions groups)
fi
for shard in "${shards[@]}"; do
    echo "== shard: $shard =="
    case "$shard" in
        produce)
            start_task quickstart-smoke check_quickstart_smoke
            start_task stream-produce check_stream_produce
            start_task produce-formats check_produce_formats
            ;;
        consume-admin)
            start_task consume check_consume
            start_task csv-pipe check_csv_pipe
            start_task pipes-and-topics check_pipes_and_topics
            ;;
        transactions)
            start_task transactional-produce check_txn
            start_task txn-faults python3 scripts/check-txn-faults.py "$PWD/zig-out/bin/kite" "$NAME"
            start_task txn-streaming timeout 180s python3 scripts/check-txn-streaming.py "$PWD/zig-out/bin/kite"
            start_task txn-group-offsets check_groups transactions
            ;;
        groups)
            # The ACL checks must run without other tasks sharing the broker.
            check_groups membership
            ;;
    esac
    wait_tasks
done

status=0
echo "ok: e2e against $IMAGE"
