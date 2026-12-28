#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

BIN=$(realpath "${1:-zig-out/bin/kite}")
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

[ -x "$BIN" ] || { echo "run zig build first" >&2; exit 1; }
mkdir -p "$TMP/home" "$TMP/xdg" "$TMP/work"

run_case() {
    local name=$1 expected_status=$2 expected_out=$3 expected_err=$4
    shift 4
    local out="$TMP/$name.out" err="$TMP/$name.err" status
    set +e
    (cd "$TMP/work" && HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" "$BIN" "$@" >"$out" 2>"$err")
    status=$?
    set -e
    if [ "$status" -ne "$expected_status" ]; then
        echo "FAIL $name: exit $status (want $expected_status)"
        return 1
    fi
    if [ "$expected_out" = nonempty ] && [ ! -s "$out" ]; then
        echo "FAIL $name: stdout is empty"
        return 1
    elif [ "$expected_out" = empty ] && [ -s "$out" ]; then
        echo "FAIL $name: stdout is not empty"
        return 1
    fi
    if [ "$expected_err" = empty ] && [ -s "$err" ]; then
        echo "FAIL $name: stderr is not empty"
        return 1
    elif [ "$expected_err" != empty ] && ! grep -Fq "$expected_err" "$err"; then
        echo "FAIL $name: stderr lacks '$expected_err'"
        return 1
    fi
    echo "PASS $name"
}

run_case root-help 0 nonempty empty --help
grep -Fq "Precedence (highest first): flags, selected cluster settings," "$TMP/root-help.out"
grep -Fq "environment variables, shared file settings, built-in defaults." "$TMP/root-help.out"
cp "$TMP/root-help.out" "$TMP/root-help.long"
run_case no-args 0 nonempty empty
cmp -s "$TMP/root-help.out" "$TMP/no-args.out" || {
    echo "FAIL bare kite help differs from --help"
    exit 1
}
run_case root-short-help 0 nonempty empty -h
cmp -s "$TMP/root-help.out" "$TMP/root-short-help.out" || {
    echo "FAIL root help differs between -h and --help"
    exit 1
}
run_case consume-help 0 nonempty empty consume --help
grep -q -- '--heatstrip.*live partition activity' "$TMP/consume-help.out"
grep -q -- 'h  Show or hide the partition heatstrip' "$TMP/consume-help.out"
grep -q -- '--max MAX.*can wait indefinitely' "$TMP/consume-help.out" &&
    grep -q -- 'Pair with --idle 3s to bound empty reads' "$TMP/consume-help.out" || {
    echo "FAIL consume help omits how --max affects idle waits"
    exit 1
}
grep -q -- '--read-uncommitted' "$TMP/consume-help.out" || {
    echo "FAIL consume help omits --read-uncommitted"
    exit 1
}
run_case consume-short-help 0 nonempty empty consume -h
cmp -s "$TMP/consume-help.out" "$TMP/consume-short-help.out" || {
    echo "FAIL consume help differs between -h and --help"
    exit 1
}
cmp -s "$TMP/root-help.out" "$TMP/consume-help.out" && {
    echo "FAIL consume help is identical to root help"
    exit 1
}
run_case produce-help 0 nonempty empty produce --help
for page in "$TMP/root-help.out" "$TMP/produce-help.out"; do
    if ! grep -Fq "printf 'hello\\n' | kite produce" "$page" ||
        grep -Fq 'examples/' "$page"; then
        echo "FAIL help must show a self-contained produce example"; exit 1
    fi
done
grep -Fq 'Quickstart (sh/bash/zsh;' "$TMP/root-help.out" &&
    grep -Fxq '  set topic (mktemp -u kite-quickstart-XXXXXXXX) &&' "$TMP/root-help.out" || {
    echo "FAIL quickstart must identify the shell and show the fish replacement"; exit 1
}
if command -v fish >/dev/null; then
    awk '
        /^Quickstart/ { show=1; next }
        show && /^$/ { show=0 }
        /^Fish:/ { getline; fish=$0 }
        show { line[++n]=$0 }
        END { for (i=1; i<=n; i++) print (line[i] ~ /^  topic=/ ? fish : line[i]) }
    ' "$TMP/root-help.out" | fish --no-config -n || {
        echo "FAIL fish quickstart syntax"; exit 1
    }
    echo "PASS fish quickstart syntax"
fi
grep -Fq -- 'kite produce --format value events' "$TMP/produce-help.out" &&
    grep -Fq -- 'kite produce --format json events' "$TMP/produce-help.out" || {
    echo "FAIL produce help omits raw JSON or JSON envelope example"; exit 1
}
for text in 'If stderr is a terminal and /dev/tty is available' \
    '(including redirected stderr), kite requests creation without prompting.' \
    'Creation happens before stdin is read, even if input is empty or invalid.' \
    'Set allow.auto.create.topics=false to disable this request.' \
    '--create             Explicitly create a missing topic' \
    '--require-existing   Fail if the topic does not exist'; do
    grep -Fq -- "$text" "$TMP/produce-help.out" || {
        echo "FAIL produce help omits '$text'"
        exit 1
    }
done
run_case cluster-help 0 nonempty empty cluster --help
run_case topic-help 0 nonempty empty topic --help
run_case group-help 0 nonempty empty group --help
run_case group-list-help 0 nonempty empty group list --help
run_case group-describe-help 0 nonempty empty group describe --help
for action in list create delete update; do
    run_case "topic-$action-help" 0 nonempty empty topic "$action" --help
    grep -q "^Usage: kite topic $action " "$TMP/topic-$action-help.out"
done
grep -q '^Usage: kite group describe ' "$TMP/group-describe-help.out"
! grep -q -- '--all' "$TMP/group-describe-help.out"
for verb in tail peek replay; do
    run_case "$verb-help" 0 nonempty empty "$verb" --help
    grep -q '^Core:' "$TMP/$verb-help.out"
    grep -q '^Advanced/Protocol:' "$TMP/$verb-help.out"
    ! grep -Eq -- '(^| )(-B|--json|--csv|--from-beginning|-t)( |,|$)' "$TMP/$verb-help.out"
done
run_case group-missing-name 2 empty "missing GROUP" group describe
run_case group-unknown-action 2 empty "want list or describe" group reset
run_case group-describe-all 2 empty "kite: --all is only valid for group list" group describe g --all
run_case consume-group-offset 2 empty "kite: --group cannot be combined with --offset" consume -g g --offset 0 t
run_case consume-group-partition 2 empty "kite: --group cannot be combined with --partition" consume --partition 0 --group=g t
run_case consume-group-empty 2 empty "kite: --group must not be empty" consume --group= t
run_case update-help 0 nonempty empty update --help
run_case update-bad-tag 2 empty "kite: 'main' is not a release tag (want e.g. v0.3.0)" update main
run_case update-extra 2 empty "kite: unexpected argument 'v2'" update v1 v2
run_case update-unknown 2 empty "kite: unknown option '--bogus'" update --bogus
run_case topic-short-help 0 nonempty empty topic -h
cmp -s "$TMP/topic-help.out" "$TMP/topic-short-help.out" || {
    echo "FAIL topic help differs between -h and --help"
    exit 1
}
run_case help-consume 0 nonempty empty help consume
cmp "$TMP/consume-help.out" "$TMP/help-consume.out"
run_case help-unknown-command 2 empty "unknown command 'comsume'; did you mean 'consume'? Usage: kite help COMMAND" help comsume
run_case help-target-flag 2 empty "unknown command '--target' (usage: kite help COMMAND)" help --target prod
run_case help-target-cluster 2 empty "unknown command '@prod' (usage: kite help COMMAND)" help @prod
run_case help-bare 0 nonempty empty help
cmp "$TMP/root-help.out" "$TMP/help-bare.out"
run_case leading-help-unknown-command 0 nonempty empty --help comsume
cmp "$TMP/root-help.out" "$TMP/leading-help-unknown-command.out"

(
    mkdir "$TMP/bin"
    printf '#!/bin/sh\n: > "$KITE_TEST_UPDATER"\nexit 1\n' >"$TMP/bin/curl"
    chmod +x "$TMP/bin/curl"
    export PATH="$TMP/bin:$PATH"
    export KITE_TEST_UPDATER="$TMP/updater-ran"
    export BOOTSTRAP_SERVERS=127.0.0.1:1
    printf 'clusters:\n  prod:\n    bootstrap.servers: 127.0.0.1:1\n' >"$TMP/leading-help.yaml"
    for invocation in "topic create demo" "topic delete -y demo" "produce demo" "cluster set prod" "update"; do
        read -r -a command <<<"$invocation"
        if [ "${command[0]}" = cluster ]; then
            command+=(--config "$TMP/leading-help.yaml")
        fi
        for flag in -h --help -V --version; do
            name="leading${flag}-${invocation// /-}"
            case "$flag" in
                -h|--help)
                    run_case "$name" 0 nonempty empty "$flag" "${command[@]}"
                    help_page=${command[0]}
                    if [ "$help_page" = topic ]; then
                        help_page="topic-${command[1]}"
                    fi
                    cmp "$TMP/$help_page-help.out" "$TMP/$name.out"
                    ;;
                -V|--version)
                    run_case "$name" 2 empty "kite: --version does not take arguments" "$flag" "${command[@]}"
                    ;;
            esac
        done
    done
    [ ! -e "$TMP/xdg/kite/current" ] || { echo "FAIL leading flag wrote cluster selection"; exit 1; }
    [ ! -e "$KITE_TEST_UPDATER" ] || { echo "FAIL leading flag ran updater"; exit 1; }
) </dev/null

for page in "$TMP/root-help.out" "$TMP/consume-help.out" "$TMP/produce-help.out" "$TMP/cluster-help.out" "$TMP/topic-help.out" "$TMP/update-help.out"; do
    if awk 'length($0) > 80 { bad=1 } END { exit bad }' "$page"; then :; else
        echo "FAIL help line exceeds 80 columns"; exit 1
    fi
    if LC_ALL=C grep -q $'\033' "$page"; then
        echo "FAIL help contains an ESC byte"; exit 1
    fi
done

run_case consume-no-args 2 empty "kite: missing TOPIC" consume
run_case produce-no-args 2 empty "kite: missing TOPIC" produce
run_case alias-produce-no-args 2 empty "kite: missing TOPIC" p
run_case alias-consume-no-args 2 empty "kite: missing TOPIC" c
run_case empty-topic 2 empty "kite: TOPIC must not be empty" produce ""
run_case unknown-command 2 empty "kite: unknown command 'events' (kite now needs a command: kite produce events)" events
run_case unknown-command-suggest 2 empty "kite: unknown command 'produse'; did you mean 'produce'?" produse
run_case unknown-option-first 2 empty "kite: unknown option '--bogus'" --bogus
run_case unknown-option 2 empty "kite: unknown option '--bogus'" produce --bogus
run_case missing-header 2 empty "kite: -H requires a value" produce -H
run_case malformed-header 2 empty "kite: malformed header 'nocolon'" produce -H nocolon demo
run_case missing-key 2 empty "kite: --key requires a value" produce --key
run_case key-without-csv 2 empty "kite: --key requires --format csv" produce --key id demo
run_case missing-txn 2 empty "kite: --txn requires a value" produce --txn
run_case empty-txn 2 empty "kite: --txn must not be empty" produce --txn= demo
run_case txn-in-consume 2 empty "kite: '--txn' is a produce option; use 'kite produce [OPTIONS] TOPIC'" consume --txn tx1 demo
run_case create-no-topic 2 empty "kite: missing TOPIC" produce --create
run_case create-in-consume 2 empty "kite: '--create' is a produce option; use 'kite produce [OPTIONS] TOPIC'" consume --create demo
run_case create-require-existing-conflict 2 empty "kite: --create conflicts with --require-existing" produce --create --require-existing demo
run_case require-existing-no-topic 2 empty "kite: missing TOPIC" produce --require-existing
run_case require-existing-in-consume 2 empty "kite: '--require-existing' is a produce option; use 'kite produce [OPTIONS] TOPIC'" consume --require-existing demo
run_case extra-topic 2 empty "kite: unexpected argument 'b'" produce a b
run_case offset-text 2 empty "kite: --offset: invalid position 'abc'" consume --offset abc demo
run_case offset-negative 2 empty "kite: --offset: invalid position '-1x'" consume --offset -1x demo
run_case offset-overflow 2 empty "kite: --offset: invalid position '99999999999999999999'" consume --offset 99999999999999999999 demo
run_case partition-text 2 empty "kite: --partition: 'x' is not a non-negative integer" consume --partition x demo
run_case count-text 2 empty "kite: -n: 'x' is not a non-negative integer" consume -n x demo
run_case timeout-negative 2 empty "kite: -t: '-5' is not a duration (want e.g. 3000, 3s, 500ms, 1m)" consume -t -5 demo
run_case idle-text 2 empty "kite: --idle: 'abc' is not a duration" consume --idle abc demo
run_case follow-idle 2 empty "kite: --follow cannot be combined with --idle" consume -f --idle 1s demo
run_case max-text 2 empty "kite: --max: 'x' is not a non-negative integer" consume --max x demo
run_case produce-only-in-consume 2 empty "kite: '-H' is a produce option; use 'kite produce [OPTIONS] TOPIC'" consume -H 'a: b' demo
run_case consume-only-in-produce 2 empty "kite: '--offset' is a consume option; use 'kite consume [OPTIONS] TOPIC'" produce --offset 1 demo
run_case csv-json 2 empty "kite: --csv cannot be combined with --json" produce --csv --json demo
run_case bootstrap-missing 2 empty "kite: -b requires a value" produce -b
run_case config-missing 2 empty "kite: --config requires a value" produce --config
run_case conflict-first 2 empty "kite: --offset cannot be combined with --from-beginning" consume --from-beginning --offset 1 demo
run_case conflict-second 2 empty "kite: --offset cannot be combined with --from-beginning" consume --offset 1 --from-beginning demo
run_case consume-unknown 2 empty "kite: unknown option '--bogus'" consume --bogus demo
run_case consume-extra 2 empty "kite: unexpected argument 'b'" consume a b
run_case quiet-verbose 2 empty "kite: --quiet cannot be combined with --verbose" produce -q -v demo
run_case format-bad 2 empty "kite: --format: 'x' is not a format (want value, tsv, json, or csv)" produce --format x demo
run_case format-conflict 2 empty "kite: --json cannot be combined with --format tsv" produce --json --format tsv demo
run_case consume-format-csv 2 empty "kite: --format csv is only valid when producing" consume --format csv demo
run_case typo-suggest 2 empty "did you mean '--from-beginning'?" consume --from-begining demo
run_case cmd-timeout-zero 2 empty "kite: --timeout must be greater than 0" consume --timeout 0 demo
run_case cmd-timeout-bad 2 empty "kite: --timeout: 'nope' is not a duration" consume --timeout nope demo
run_case error-format-bad 2 empty "kite: --error-format: 'xml' is not an error format (want text or json)" consume --error-format xml demo

# 0.1 spellings get migration errors, not silent reinterpretation.
run_case migrate-dash-c 2 empty "kite: '-c' is now a command: kite consume [@CLUSTER] TOPIC" -c demo
run_case migrate-consume 2 empty "kite: '--consume' is now a command: kite consume [@CLUSTER] TOPIC" --consume demo
run_case migrate-show-config 2 empty "kite: '--show-config' was removed; use 'kite cluster list' to see the selected cluster" --show-config
run_case migrate-config 2 empty "kite: 'kite config' was removed; use 'kite cluster list' to see the selected cluster" config
run_case migrate-targets 2 empty "kite: '--targets' is now: kite cluster list" --targets
run_case migrate-targets-cmd 2 empty "kite: 'kite targets' is now: kite cluster list" targets
run_case migrate-target 2 empty "kite: '--target NAME' was replaced by the @NAME positional (e.g. @prod)" --target x produce demo
run_case migrate-target-eq 2 empty "kite: '--target NAME' was replaced by the @NAME positional (e.g. @prod)" --target=prod
run_case migrate-target-mid 2 empty "kite: '--target NAME' was replaced by the @NAME positional (e.g. @prod)" produce --target x events

run_case produce-no-config 2 empty "no broker configured. Pass -b HOST:PORT, set BOOTSTRAP_SERVERS, or run 'kite cluster init'" produce demo
run_case consume-no-config 2 empty "no broker configured" consume demo
run_case config-file-missing 2 empty "kite: config file 'nope.properties' not found" produce --config nope.properties demo
run_case version 0 nonempty empty --version
run_case version-short 0 nonempty empty -V
run_case version-extra 2 empty "unknown option '--bogus'" --version --bogus
run_case option-looking-value 2 empty "requires --format csv" produce --key -c demo

# -b / BOOTSTRAP_SERVERS bypass the properties-file search entirely and
# reach the connect step (which fails fast against a closed port).
run_case bootstrap-flag 3 empty "connection refused by 127.0.0.1:1" produce -b 127.0.0.1:1 demo
run_case bootstrap-invalid-port 2 empty "invalid bootstrap server '127.0.0.1:notaport'" produce -b 127.0.0.1:notaport demo
set +e
(cd "$TMP/work" && HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" BOOTSTRAP_SERVERS=127.0.0.1:1 "$BIN" consume demo >"$TMP/bootstrap-env.out" 2>"$TMP/bootstrap-env.err")
status=$?
set -e
[ "$status" -eq 3 ] || { echo "FAIL bootstrap-env: exit $status"; exit 1; }
grep -Fq "connection refused by 127.0.0.1:1" "$TMP/bootstrap-env.err" || {
    echo "FAIL bootstrap-env: stderr lacks connect error"; cat "$TMP/bootstrap-env.err"; exit 1;
}
echo "PASS bootstrap-env"
printf 'bootstrap.servers=127.0.0.1:2\n' >"$TMP/work/kite.properties"
run_case flag-over-file 3 empty "connection refused by 127.0.0.1:1" produce -b 127.0.0.1:1 demo
run_case file-used 3 empty "connection refused by 127.0.0.1:2" produce demo
printf 'security.protocol=BAD\nbootstrap.servers=127.0.0.1:2\n' >"$TMP/work/kite.properties"
set +e
(cd "$TMP/work" && HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" SECURITY_PROTOCOL=PLAINTEXT "$BIN" produce demo >"$TMP/env-over-invalid-file.out" 2>"$TMP/env-over-invalid-file.err")
status=$?
set -e
[ "$status" -eq 3 ] && grep -Fq "connection refused by 127.0.0.1:2" "$TMP/env-over-invalid-file.err" || {
    echo "FAIL env-over-invalid-file"; cat "$TMP/env-over-invalid-file.err"; exit 1;
}
echo "PASS env-over-invalid-file"
printf 'security.protocol=PLAINTEXT\n' >"$TMP/work/kite.properties"
run_case file-without-bootstrap 2 empty "has no bootstrap.servers; add it, or pass -b HOST:PORT / set BOOTSTRAP_SERVERS" produce demo
rm "$TMP/work/kite.properties"

# kite cluster: pick, list, or persistently select the current cluster.
# In a script (no TTY) bare `kite cluster` prints the same list as `list`.
run_case cluster-no-file 1 empty "kite: no config file found" cluster list
run_case cluster-picker-no-file 1 empty "run 'kite cluster init' to create a kite.yaml" cluster
run_case cluster-bad-action 2 empty "kite: unexpected argument 'demo'" cluster demo
run_case cluster-topic 2 empty "kite: unexpected argument 'demo'" cluster list demo
run_case cluster-bootstrap 2 empty "kite: --bootstrap is not valid with kite cluster" cluster -b x:1
run_case cluster-at 2 empty "use 'kite cluster set NAME' to switch clusters" cluster @prod
run_case cluster-set-missing 2 empty "kite: missing NAME" cluster set
run_case cluster-set-extra 2 empty "kite: unexpected argument 'b'" cluster set a b
run_case cluster-json-set 2 empty "kite: --json is only valid with kite cluster list" cluster set prod --json
run_case cluster-format 2 empty "kite: --format: only json is valid with kite cluster list" cluster list --format tsv

# kite topic: offline parser validation — all of these fail before any
# config load or broker connection.
run_case topic-bad-action 2 empty "kite: unknown topic action 'bogus' (want list, create, delete, or update)" topic bogus
run_case topic-create-missing 2 empty "kite: missing TOPIC" topic create
run_case topic-update-missing 2 empty "kite: missing TOPIC" topic update
run_case topic-delete-missing 2 empty "kite: missing TOPIC" topic delete
run_case topic-list-extra 2 empty "kite: unexpected argument 'x'" topic list x
run_case topic-list-partitions 2 empty "kite: '--partitions' is not valid with kite topic list" topic list --partitions 3
run_case topic-create-all 2 empty "kite: '--all' is not valid with kite topic create" topic create --all x
run_case topic-update-rf 2 empty "kite: '-r' is not valid with kite topic update" topic update -r 2 x
run_case topic-update-nothing 2 empty "kite: nothing to update (want --partitions, --set, or --unset)" topic update events
run_case topic-set-malformed 2 empty "kite: --set: 'nokey' is not KEY=VALUE" topic create --set nokey x
run_case topic-partitions-zero 2 empty "kite: --partitions: '0' is not a positive integer" topic create -p 0 x
run_case topic-json-create 2 empty "kite: --json is only valid with kite topic list" topic create --json x
# delete without --yes refuses before connecting (stderr is a pipe here).
run_case topic-delete-refuse 1 empty "kite: refusing to delete without --yes when stderr is not a terminal" topic delete events
run_case topic-no-broker 2 empty "no broker configured" topic list

# kite cluster init: a wizard that writes a cluster into kite.yaml.
run_case init-extra 2 empty "kite: unexpected argument 'extra'" cluster init extra
run_case init-json 2 empty "kite: --json is only valid with kite cluster list" cluster init --json
run_case init-props 1 empty "is a properties file (use --config kite.yaml)" cluster init --config x.properties
run_case list-confluent 2 empty "kite: --confluent is only valid with kite cluster init" cluster list --confluent
(cd "$TMP/work" && HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg-confluent" python3 - "$BIN" <<'PY'
import json
import os
from pathlib import Path
import socket
import ssl
import struct
import subprocess
import sys
from threading import Thread

bin_path = sys.argv[1]
path = Path("confluent-test.yaml")
current = Path(os.environ["XDG_CONFIG_HOME"]) / "kite/current"
secret = "test-api-secret"
cli_dir = Path("mock-cli").absolute()
cli_dir.mkdir()
cli = cli_dir / "confluent"
cli.write_text("""#!/bin/sh
case "$*" in
  'environment list -o json') echo '[{"id":"env-test","name":"Sandbox"}]' ;;
  'kafka cluster list --environment env-test -o json') printf '%s\\n' "$MOCK_CLUSTERS" ;;
  'api-key create --resource lkc-test --environment env-test -o json')
    echo '{"api_key":"TESTKEY","api_secret":"test-api-secret"}' ;;
  *) echo "unexpected Confluent CLI invocation" >&2; exit 2 ;;
esac
""")
cli.chmod(0o700)
base_env = dict(os.environ, PATH=str(cli_dir), SASL_PASSWORD=secret,
                SSL_TRUSTSTORE_LOCATION=str(Path("mock-ca.pem").absolute()))
subprocess.run(
    ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "mock-key.pem",
     "-out", "mock-ca.pem", "-subj", "/CN=localhost", "-addext", "basicConstraints=CA:TRUE",
     "-addext", "subjectAltName=DNS:localhost", "-days", "1"],
    check=True, capture_output=True,
)
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
ctx.load_cert_chain("mock-ca.pem", "mock-key.pem")

def run(answers, status, env, *args):
    result = subprocess.run([bin_path, "cluster", "init", "--confluent",
                             "--config", str(path), *args], input=answers, env=env,
                            capture_output=True, text=True, timeout=10)
    assert secret not in result.stderr and secret not in result.stdout, "secret appeared in output"
    assert result.returncode == status, result.stderr
    return result.stderr

def exchange(answers, auth_codes, status, *args):
    errors = []
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(8)
        endpoint = f"SASL_SSL://localhost:{listener.getsockname()[1]}"
        env = dict(base_env, MOCK_CLUSTERS=json.dumps([
            {"id": "lkc-test", "name": "Test Cloud", "endpoint": endpoint}
        ]))

        def verify(auth_code):
            try:
                with listener.accept()[0] as conn, ctx.wrap_socket(conn, server_side=True) as tls:
                    tls.settimeout(5)
                    with tls.makefile("rb") as reader:
                        def reply(expected_api, body):
                            length = reader.read(4)
                            assert len(length) == 4, f"missing Kafka request {expected_api}"
                            size, = struct.unpack(">i", length)
                            request = reader.read(size)
                            api, _, correlation = struct.unpack_from(">hhi", request)
                            assert api == expected_api, api
                            if api == 36:
                                assert (b"\0TESTKEY\0" + secret.encode()) in request, "wrong PLAIN token"
                            header = struct.pack(">i", correlation) + (b"\0" if api == 36 else b"")
                            tls.sendall(struct.pack(">i", len(header) + len(body)) + header + body)

                        ranges = b"".join(struct.pack(">hhhB", api, low, high, 0)
                                          for api, low, high in [(3, 12, 12), (17, 1, 1), (36, 2, 2)])
                        reply(18, b"\0\0\x04" + ranges + b"\0" * 5)
                        reply(17, struct.pack(">hih", 0, 1, 5) + b"PLAIN")
                        reply(36, struct.pack(">hBBqB", auth_code, 0, 1, 0, 0))
            except Exception as exc:
                errors.append(exc)

        def broker():
            for code in auth_codes:
                verify(code)
                if errors:
                    break

        thread = Thread(target=broker)
        thread.start()
        try:
            stderr = run(answers, status, env, *args)
        finally:
            thread.join()
            assert not errors, errors
        return stderr

stderr = exchange("\n\nTESTKEY\n\n", [0], 0)
assert "verified Confluent Cloud connection" in stderr, stderr
assert "Choose a Confluent" not in stderr, stderr
profile = path.read_bytes()
assert b"  Test-Cloud:" in profile and b"SASL_SSL://" not in profile, profile
assert b"sasl.username: TESTKEY" in profile and b"sasl.password:" not in profile, profile
assert path.stat().st_mode & 0o777 == 0o600
selection = current.read_bytes()
assert selection == b"Test-Cloud\n", selection
print("PASS confluent discovery, TLS/SASL verification and environment-only profile")

stderr = exchange("\ny\ny\n", [58], 1, "@Test-Cloud")
assert "SASL authentication failed" in stderr, stderr
assert "Retry verification? [y/N]" in stderr, stderr
assert stderr.count("confluent api-key delete TESTKEY") == 1, stderr
assert stderr.index("confluent api-key delete TESTKEY") < stderr.index("Retry verification? [y/N]"), stderr
assert path.read_bytes() == profile and current.read_bytes() == selection
print("PASS confluent authentication failure preserves profile and current, with revoke hint")

stderr = exchange("\ny\n\nTESTKEY\n\n", [58], 1, "@Test-Cloud")
assert "SASL authentication failed" in stderr and "Retry verification?" not in stderr, stderr
assert path.read_bytes() == profile and current.read_bytes() == selection
print("PASS confluent existing key authentication failure does not prompt for retry")

manual_env = dict(base_env, PATH=str(cli_dir / "missing"), SASL_PASSWORD="")
stderr = run("\nlocalhost:9092\nTESTKEY\n\n", 1, manual_env)
assert "Confluent CLI not found" in stderr and "set SASL_PASSWORD" in stderr, stderr
assert path.read_bytes() == profile and current.read_bytes() == selection
print("PASS confluent manual fallback requires credentials before saving")

stderr = exchange("\ny\ny\ny\ny\n", [58, 58, 0], 0, "@Test-Cloud")
assert stderr.count("Retry verification? [y/N]") == 2, stderr
assert "verified Confluent Cloud connection" in stderr, stderr
assert stderr.count("confluent api-key delete TESTKEY") == 1, stderr
assert b"sasl.password: " + secret.encode() in path.read_bytes()
assert current.read_bytes() == selection
print("PASS confluent retries verification of a newly created key until it activates")
PY
)
# Piped answers: a SASL_SSL cluster lands in a fresh file, mode 600, made
# the current cluster.
set +e
(cd "$TMP/work" && printf 'demo\nb1:9092,b2:9092\nuser\npw\n' | \
    HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" "$BIN" cluster init --config "$TMP/work/init.yaml" \
    >"$TMP/init.out" 2>"$TMP/init.err")
status=$?
set -e
[ "$status" -eq 0 ] || { echo "FAIL init-sasl: exit $status"; cat "$TMP/init.err"; exit 1; }
printf 'clusters:\n  demo:\n    bootstrap.servers: b1:9092,b2:9092\n    security.protocol: SASL_SSL\n    sasl.mechanism: PLAIN\n    sasl.username: user\n    sasl.password: pw\n' \
    | cmp -s - "$TMP/work/init.yaml" || {
    echo "FAIL init-sasl: file contents"; cat "$TMP/work/init.yaml"; exit 1;
}
[ "$(stat -c%a "$TMP/work/init.yaml")" = 600 ] || {
    echo "FAIL init-sasl: mode is $(stat -c%a "$TMP/work/init.yaml"), want 600"; exit 1;
}
[ "$(cat "$TMP/xdg/kite/current")" = demo ] || {
    echo "FAIL init-sasl: current file"; exit 1;
}
echo "PASS init-sasl"
# A second cluster is appended; the first block stays put and the
# current cluster moves to the new one.
set +e
(cd "$TMP/work" && printf 'dev2\nlocalhost:9093\n\n' | \
    HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" "$BIN" cluster init --config "$TMP/work/init.yaml" \
    >"$TMP/init2.out" 2>"$TMP/init2.err")
status=$?
set -e
[ "$status" -eq 0 ] \
    && grep -q '^  demo:$' "$TMP/work/init.yaml" \
    && grep -q '^  dev2:$' "$TMP/work/init.yaml" \
    && grep -q 'sasl.password: pw' "$TMP/work/init.yaml" \
    && [ "$(cat "$TMP/xdg/kite/current")" = dev2 ] || {
    echo "FAIL init-append"; cat "$TMP/work/init.yaml"; exit 1;
}
echo "PASS init-append"
# Answering y to the overwrite prompt replaces only that block.
set +e
(cd "$TMP/work" && printf 'demo\ny\nnew:9092\n\n' | \
    HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" "$BIN" cluster init --config "$TMP/work/init.yaml" \
    >"$TMP/init3.out" 2>"$TMP/init3.err")
status=$?
set -e
[ "$status" -eq 0 ] \
    && [ "$(grep -c '^  demo:$' "$TMP/work/init.yaml")" = 1 ] \
    && grep -q 'bootstrap.servers: new:9092' "$TMP/work/init.yaml" \
    && grep -q '^  dev2:$' "$TMP/work/init.yaml" \
    && [ "$(cat "$TMP/xdg/kite/current")" = demo ] || {
    echo "FAIL init-overwrite"; cat "$TMP/work/init.yaml"; exit 1;
}
echo "PASS init-overwrite"
# Comments and default:/defaults: above clusters: survive the splice.
cat >"$TMP/work/seed.yaml" <<'EOF'
# my comment
default: dev
defaults:
  linger.ms: 20
clusters:
  dev:
    bootstrap.servers: dev:2
EOF
set +e
(cd "$TMP/work" && printf 'new\n\n\n' | \
    HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" "$BIN" cluster init --config "$TMP/work/seed.yaml" \
    >"$TMP/init4.out" 2>"$TMP/init4.err")
status=$?
set -e
[ "$status" -eq 0 ] \
    && grep -q '^# my comment$' "$TMP/work/seed.yaml" \
    && grep -q '^default: dev$' "$TMP/work/seed.yaml" \
    && grep -q 'linger.ms: 20' "$TMP/work/seed.yaml" \
    && grep -q '^  new:$' "$TMP/work/seed.yaml" || {
    echo "FAIL init-preserve"; cat "$TMP/work/seed.yaml"; exit 1;
}
echo "PASS init-preserve"
# EOF on stdin mid-wizard aborts.
set +e
(cd "$TMP/work" && : | HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" "$BIN" cluster init --config "$TMP/work/f.yaml" \
    >"$TMP/init5.out" 2>"$TMP/init5.err")
status=$?
set -e
[ "$status" -eq 1 ] && grep -Fq "kite: aborted" "$TMP/init5.err" || {
    echo "FAIL init-eof"; cat "$TMP/init5.err"; exit 1;
}
echo "PASS init-eof"
rm -f "$TMP/work/init.yaml" "$TMP/work/seed.yaml" "$TMP/work/f.yaml"

# @NAME: named clusters in kite.yaml.
run_case at-target-no-file 2 empty "run 'kite cluster init @x' to create a kite.yaml" produce @x demo
run_case at-target-empty 2 empty "'@' must be followed by a cluster name" produce @ demo
run_case at-target-conflict 2 empty "kite: @prod cannot be combined with @dev" produce @prod @dev demo
run_case at-target-repeat 2 empty "cluster 'x' requires a config file" produce @x @x demo
KITE_TARGET=prod run_case env-target-no-file 2 empty "run 'kite cluster init @prod' to create a kite.yaml" produce demo
for mode in env selector custom; do
    target=prod
    prompt=prod
    answer=
    selector=()
    if [ "$mode" = selector ]; then
        target=dev
        prompt=$target
        selector=("@$target")
    elif [ "$mode" = custom ]; then
        target=custom
        answer=$target
    fi
    printf '%s\n\n\n' "$answer" | (
        cd "$TMP/work"
        HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg-$mode" KITE_TARGET=prod "$BIN" cluster init "${selector[@]}"
    ) >"$TMP/init-$mode.out" 2>"$TMP/init-$mode.err" || {
        echo "FAIL init-$mode"; cat "$TMP/init-$mode.err"; exit 1;
    }
    grep -Fq "Cluster name ($prompt):" "$TMP/init-$mode.err" &&
        grep -Fq "try: kite consume -B @$target TOPIC" "$TMP/init-$mode.err" &&
        grep -qx "  $target:" "$TMP/xdg-$mode/kite/kite.yaml" &&
        [ "$(cat "$TMP/xdg-$mode/kite/current")" = "$target" ] || {
        echo "FAIL init-$mode: cluster name or follow-up command"; cat "$TMP/init-$mode.err"; exit 1;
    }
    echo "PASS init-$mode cluster name and follow-up command"
done
cat >"$TMP/work/kite.yaml" <<'EOF'
defaults:
  linger.ms: 20
  bootstrap.servers: base:1
clusters:
  dev:
    bootstrap.servers: dev:2
  prod:
    bootstrap.servers: prod:3
EOF
# `kite cluster list` lists clusters without needing a complete config;
# '*' marks the effective one, and stderr carries only the source note.
run_case cluster-list 0 nonempty "kite: clusters from ./kite.yaml" cluster list
printf 'dev\nprod\n' | cmp -s - "$TMP/cluster-list.out" || {
    echo "FAIL cluster-list: unexpected stdout"; cat "$TMP/cluster-list.out"; exit 1;
}
run_case cluster-set 0 empty "kite: cluster set to 'prod'" cluster set prod
[ "$(cat "$TMP/xdg/kite/current")" = prod ] || {
    echo "FAIL cluster-set: current file"; cat "$TMP/xdg/kite/current" 2>/dev/null; exit 1;
}
echo "PASS cluster-set writes current file"
run_case cluster-list-after-set 0 nonempty empty cluster list -q
printf 'dev\nprod *\n' | cmp -s - "$TMP/cluster-list-after-set.out" || {
    echo "FAIL cluster-list-after-set: unexpected stdout"; cat "$TMP/cluster-list-after-set.out"; exit 1;
}
# Exercise cluster list color with terminal and piped streams.
(cd "$TMP/work" && HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" python3 - "$BIN" <<'PY'
import errno
import os
import pty
import subprocess
import sys

def list_clusters(env, **streams):
    return subprocess.run(
        [sys.argv[1], "cluster", "list"], env=env, check=True, timeout=10, **streams,
    )


def list_with_pty(env, stdout_tty=False):
    master, slave = pty.openpty()
    try:
        try:
            result = list_clusters(
                env,
                stdout=slave if stdout_tty else subprocess.PIPE, stderr=slave,
            )
        finally:
            os.close(slave)
        terminal_output = b""
        try:
            while chunk := os.read(master, 4096):
                terminal_output += chunk
        except OSError as exc:
            if exc.errno != errno.EIO:
                raise
        return result.stdout or b"", terminal_output.replace(b"\r\n", b"\n")
    finally:
        os.close(master)


auto_env = os.environ.copy()
auto_env.pop("NO_COLOR", None)
auto_env.pop("KITE_COLOR", None)
note = b"kite: clusters from ./kite.yaml"
for setting, value in [("NO_COLOR", "1"), ("KITE_COLOR", "never")]:
    for stdout_tty in (True, False):
        stdout, terminal_output = list_with_pty(dict(auto_env, **{setting: value}), stdout_tty)
        output = stdout + terminal_output
        layout = "TTY stdout" if stdout_tty else "piped stdout"
        selected = b"* prod" if stdout_tty else b"prod *"
        if b"\x1b" in output or note not in output or selected not in output:
            sys.exit(f"FAIL cluster-list {setting}={value} ({layout}): {output!r}")
        print(f"PASS cluster-list {setting}={value} ({layout})")

_, auto_stderr = list_with_pty(auto_env)
always_stderr = list_clusters(dict(auto_env, KITE_COLOR="always"), capture_output=True).stderr
for label, stderr in [("auto (TTY stderr)", auto_stderr), ("KITE_COLOR=always (piped stderr)", always_stderr)]:
    if stderr != b"\x1b[2m" + note + b"\x1b[0m\n":
        sys.exit(f"FAIL cluster-list {label}: {stderr!r}")
    print(f"PASS cluster-list {label}")
PY
)
# Non-TTY stdin: bare `kite cluster` falls back to the list.
run_case cluster-fallback 0 nonempty empty cluster -q
printf 'dev\nprod *\n' | cmp -s - "$TMP/cluster-fallback.out" || {
    echo "FAIL cluster-fallback: unexpected stdout"; cat "$TMP/cluster-fallback.out"; exit 1;
}
run_case cluster-set-unknown 2 empty "no cluster 'nope' in ./kite.yaml (available: dev, prod)" cluster set nope
# KITE_TARGET beats the stored current name.
set +e
(cd "$TMP/work" && HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" KITE_TARGET=dev "$BIN" cluster list -q >"$TMP/cluster-env.out" 2>"$TMP/cluster-env.err")
status=$?
set -e
[ "$status" -eq 0 ] && printf 'dev *\nprod\n' | cmp -s - "$TMP/cluster-env.out" || {
    echo "FAIL cluster-env"; cat "$TMP/cluster-env.out"; exit 1;
}
echo "PASS cluster-env"
set +e
(cd "$TMP/work" && HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" "$BIN" cluster list --json >"$TMP/cluster-json.out" 2>"$TMP/cluster-json.err")
status=$?
set -e
[ "$status" -eq 0 ] \
    && [ "$(cat "$TMP/cluster-json.out")" = '{"file":"./kite.yaml","current":"prod","clusters":["dev","prod"]}' ] \
    && [ ! -s "$TMP/cluster-json.err" ] || {
    echo "FAIL cluster-json"; cat "$TMP/cluster-json.out"; cat "$TMP/cluster-json.err"; exit 1;
}
echo "PASS cluster-json"
KITE_TARGET=prod run_case cluster-set-overridden 0 empty "KITE_TARGET still selects active cluster '@prod'" cluster set dev
[ "$(cat "$TMP/xdg/kite/current")" = dev ] || {
    echo "FAIL cluster-set-overridden: current file"; exit 1;
}
# A current name missing from the doc warns and falls back to `default:`.
printf 'gone\n' >"$TMP/xdg/kite/current"
run_case cluster-stale 0 nonempty "current cluster 'gone' is not defined" cluster list
printf 'dev\nprod\n' | cmp -s - "$TMP/cluster-stale.out" || {
    echo "FAIL cluster-stale: unexpected stdout"; cat "$TMP/cluster-stale.out"; exit 1;
}
rm -f "$TMP/xdg/kite/current"
# @NAME is one-shot: it never writes the current file.
set +e
(cd "$TMP/work" && HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" "$BIN" produce @dev demo </dev/null >"$TMP/at-oneshot.out" 2>"$TMP/at-oneshot.err")
status=$?
set -e
[ "$status" -eq 3 ] \
    && [ ! -e "$TMP/xdg/kite/current" ] \
    && ! grep -Fq "now pointing" "$TMP/at-oneshot.err" || {
    echo "FAIL at-oneshot"; cat "$TMP/at-oneshot.err"; exit 1;
}
echo "PASS at-oneshot"
rm -f "$TMP/xdg/kite/current"
printf 'bootstrap.servers=base:1\n' >"$TMP/work/kite.properties"
rm "$TMP/work/kite.yaml"
run_case target-properties-file 2 empty "properties files define a single cluster" produce @dev demo
run_case cluster-properties-file 0 empty "defines no clusters" cluster list
rm "$TMP/work/kite.properties"
cat >"$TMP/work/kite.yaml" <<'EOF'
default: dev
defaults:
  linger.ms: 20
  bootstrap.servers: shared:1
clusters:
  dev:
    bootstrap.servers: dev:2
EOF
run_case cluster-default 0 nonempty empty cluster list -q
printf 'dev *\n' | cmp -s - "$TMP/cluster-default.out" || {
    echo "FAIL cluster-default: unexpected stdout"; cat "$TMP/cluster-default.out"; exit 1;
}
cat >>"$TMP/work/kite.yaml" <<'EOF'
  prod:
    bootstrap.servers: prod:3
    sasl.mechanism: PLAIN
    sasl.username: delete-test-user
    sasl.password: delete-test-password
EOF
chmod 600 "$TMP/work/kite.yaml"
# A controlling terminal is needed even though stdin is redirected.
(
    cd "$TMP/work"
    HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" NO_COLOR=1 python3 - "$BIN" <<'PY'
import errno
import os
import pty
import select
import signal
import sys
from pathlib import Path

binary = sys.argv[1]
current = Path(os.environ["XDG_CONFIG_HOME"]) / "kite/current"

def delete_case(name, args, expected, *, target="", bootstrap="", diagnostic=None, prompt=True):
    env = dict(os.environ, KITE_TARGET=target, BOOTSTRAP_SERVERS=bootstrap, SECURITY_PROTOCOL="PLAINTEXT")
    pid, fd = pty.fork()
    if pid == 0:
        stdin = os.open(os.devnull, os.O_RDONLY)
        os.dup2(stdin, 0)
        os.close(stdin)
        os.execve(binary, [binary, "topic", "delete", *args], env)
    output = b""
    try:
        while True:
            if not select.select([fd], [], [], 5)[0]:
                os.kill(pid, signal.SIGKILL)
                break
            try:
                chunk = os.read(fd, 4096)
            except OSError as err:
                if err.errno != errno.EIO:
                    raise
                break
            if not chunk:
                break
            if prompt and b"[y/N]" not in output and b"[y/N]" in output + chunk:
                os.write(fd, b"n\n")
            output += chunk
    finally:
        os.close(fd)
        _, status = os.waitpid(pid, 0)
    text = output.decode(errors="replace")
    want_code = 1 if prompt else 2
    if (os.waitstatus_to_exitcode(status) != want_code or expected not in text
            or ("[y/N]" in text) != prompt
            or ("topics were not deleted" in text) != prompt
            or (diagnostic is not None and diagnostic not in text.splitlines())
            or any(byte < 0x20 or byte == 0x7f for byte in output.replace(b"\r\n", b""))
            or "delete-test-user" in text or "delete-test-password" in text):
        sys.exit(f"FAIL {name}: {text}")
    print(f"PASS {name}")

delete_case("delete-default", ["orders"],
            "Delete 'orders' on @dev (dev:2) and all its records? [y/N]")
current.write_text("prod\n")
delete_case("delete-current", ["orders"],
            "Delete 'orders' on @prod (prod:3) and all its records? [y/N]")
delete_case("delete-env", ["orders"],
            "Delete 'orders' on @dev (dev:2) and all its records? [y/N]", target="dev")
delete_case("delete-explicit", ["@prod", "orders"],
            "Delete 'orders' on @prod (prod:3) and all its records? [y/N]", target="dev")
delete_case("delete-bootstrap-override", ["@prod", "-b", "override:4,backup:5", "-v", "orders", "other"],
            "Delete 'orders', 'other' on @prod (override:4, backup:5; -b override) and all their records? [y/N]",
            diagnostic="kite: config from flags > @prod (./kite.yaml) > environment > ./kite.yaml (shared)")
delete_case("delete-unknown", ["@unknown", "orders"],
            "no cluster 'unknown' in ./kite.yaml (available: dev, prod)", prompt=False)
with Path("kite.yaml").open("a") as config:
    config.write("  sandbox:\n    fetch.max.wait.ms: 50\n")
delete_case("delete-brokers-from-env", ["@sandbox", "orders"],
            "Delete 'orders' on @sandbox (live:19093; brokers from BOOTSTRAP_SERVERS) and all its records? [y/N]",
            bootstrap="live:19093")
delete_case("delete-brokers-from-shared-file", ["@sandbox", "orders"],
            "Delete 'orders' on @sandbox (shared:1; brokers from shared file) and all its records? [y/N]")
with Path("kite.yaml").open("ab") as config:
    config.write(b"  unsafe:\n    bootstrap.servers: host\tname, host\r\x1b[2J:6\n")
delete_case("delete-escapes-terminal-controls", ["@unsafe", "orders\x7f"],
            r"Delete 'orders\x7f' on @unsafe (host\x09name, host\x0d\x1b[2J:6) and all its records? [y/N]",
            diagnostic=r"kite: warning: bootstrap.servers entry 'host\x09name' lacks a port; using 9092")
delete_case("delete-escapes-config-path", ["--config", "bad\x1b.yaml", "orders"],
            r"config file 'bad\x1b.yaml' not found", prompt=False)
current.unlink()
Path("kite.yaml").write_bytes(b" " * ((1 << 20) + 1))
delete_case("delete-unreadable-autodiscovered-config", ["orders"],
            "cannot read config file './kite.yaml'", prompt=False)
PY
)
printf 'default: dev\nclusters\n  dev:\n' >"$TMP/work/kite.yaml"
run_case target-yaml-syntax 2 empty "kite.yaml:2: missing ':'" produce demo
cat >"$TMP/work/foo.yml" <<'EOF'
clusters:
  prod:
    bootstrap.servers: prod:3
EOF
rm "$TMP/work/kite.yaml"
run_case cluster-yml 0 nonempty empty cluster list -q --config foo.yml
printf 'prod\n' | cmp -s - "$TMP/cluster-yml.out" || {
    echo "FAIL cluster-yml: unexpected stdout"; cat "$TMP/cluster-yml.out"; exit 1;
}
rm "$TMP/work/foo.yml"

grep -Fq "Try 'kite --help' for the list of commands." "$TMP/unknown-option-first.err"
grep -Fq "Try 'kite --help' for the list of commands." "$TMP/migrate-dash-c.err"
grep -Fq "Try 'kite consume --help' for examples." "$TMP/consume-unknown.err"
for name in empty-topic unknown-option missing-header malformed-header missing-key key-without-csv extra-topic; do
    grep -Fq "Try 'kite produce --help' for examples." "$TMP/$name.err" || {
        echo "FAIL $name: missing produce help hint"; exit 1;
    }
done
for name in consume-no-args offset-text offset-negative offset-overflow partition-text count-text timeout-negative conflict-first conflict-second consume-unknown consume-extra; do
    grep -Fq "Try 'kite consume --help' for examples." "$TMP/$name.err" || {
        echo "FAIL $name: missing consume help hint"; exit 1;
    }
done
for name in topic-bad-action topic-create-missing topic-list-partitions topic-update-nothing; do
    grep -Fq "Try 'kite topic --help' for examples." "$TMP/$name.err" || {
        echo "FAIL $name: missing topic help hint"; exit 1;
    }
done
echo "PASS help hints"

# Agent failure-output contract: distinct exit codes, empty stdout, and
# single-line JSON errors on stderr for unreachable brokers, hung deadlines,
# invalid SASL credentials, and usage/config errors.
(cd "$TMP/work" && HOME="$TMP/home" XDG_CONFIG_HOME="$TMP/xdg" python3 - "$BIN" <<'PY'
import json
import os
import socket
import struct
import subprocess
import sys
import time
from threading import Thread

binary = sys.argv[1]
base_env = {k: v for k, v in os.environ.items() if not k.startswith(("BOOTSTRAP_", "SECURITY_", "SASL_", "SSL_", "KAFKA_", "KITE_"))}


def run(args, env=None):
    merged = dict(base_env)
    if env:
        merged.update(env)
    return subprocess.run(
        [binary, *args],
        env=merged,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=10,
    )


def assert_json_err(res, want_exit, want_code, want_retryable, want_substr="", want_kafka=None):
    assert res.returncode == want_exit, f"exit {res.returncode} != {want_exit}: {res.stderr!r}"
    assert res.stdout == "", f"expected empty stdout, got {res.stdout!r}"
    lines = [l for l in res.stderr.splitlines() if l.strip()]
    assert len(lines) == 1, f"expected 1 JSON line on stderr, got {res.stderr!r}"
    doc = json.loads(lines[0])
    err = doc["error"]
    assert err["code"] == want_code, f"code {err['code']!r} != {want_code!r}: {doc}"
    assert err["retryable"] is want_retryable, f"retryable {err['retryable']!r} != {want_retryable!r}: {doc}"
    if want_substr:
        assert want_substr in err["message"], f"{want_substr!r} not in {err['message']!r}"
    if want_kafka is not None:
        assert err.get("kafka_code") == want_kafka, f"kafka_code {err.get('kafka_code')!r} != {want_kafka!r}: {doc}"


# 1. Usage error via --error-format json and KITE_ERROR_FORMAT=json
assert_json_err(run(["consume", "--error-format", "json", "--bogus", "demo"]), 2, "invalid_usage", False, "--bogus")
assert_json_err(run(["--bogus"], env={"KITE_ERROR_FORMAT": "json"}), 2, "invalid_usage", False, "--bogus")

# 2. Invalid config / bootstrap
assert_json_err(run(["topic", "list", "--error-format=json", "-b", "127.0.0.1:notaport"]), 2, "invalid_config", False, "invalid bootstrap server")

# 3. Unreachable broker (connection refused)
assert_json_err(run(["topic", "list", "--error-format", "json", "-b", "127.0.0.1:1"]), 3, "broker_unreachable", True, "connection refused")

# 4. Command deadline against a hung TCP server that accepts and never replies
with socket.create_server(("127.0.0.1", 0)) as listener:
    port = listener.getsockname()[1]
    held = []

    def accept_and_hang():
        listener.settimeout(5)
        try:
            conn, _ = listener.accept()
            held.append(conn)
            time.sleep(2)
        except OSError:
            pass

    t = Thread(target=accept_and_hang, daemon=True)
    t.start()
    start = time.monotonic()
    res = run(["topic", "list", "-b", f"127.0.0.1:{port}", "--timeout", "250ms", "--error-format", "json"])
    elapsed = time.monotonic() - start
    for c in held:
        c.close()
    t.join(timeout=3)
    assert elapsed < 3.0, f"--timeout 250ms took {elapsed:.2f}s"
    assert_json_err(res, 124, "timeout", True, "command timed out")

# 5. Mock SASL_PLAINTEXT broker rejecting credentials with SASL_AUTHENTICATION_FAILED (58)
with socket.create_server(("127.0.0.1", 0)) as listener:
    port = listener.getsockname()[1]

    def sasl_reject_server():
        listener.settimeout(5)
        for _ in range(2):
            try:
                conn, _ = listener.accept()
            except OSError:
                break
            with conn:
                conn.settimeout(5)
                def recv_exact(n):
                    buf = b""
                    while len(buf) < n:
                        chunk = conn.recv(n - len(buf))
                        if not chunk:
                            raise EOFError()
                        buf += chunk
                    return buf
                def send_frame(cid, payload, flexible=False):
                    hdr = struct.pack(">i", cid) + (b"\x00" if flexible else b"")
                    body = hdr + payload
                    conn.sendall(struct.pack(">i", len(body)) + body)
                while True:
                    try:
                        size = struct.unpack(">i", recv_exact(4))[0]
                        req = recv_exact(size)
                    except EOFError:
                        break
                    api_key, api_ver, cid = struct.unpack(">hhi", req[:8])
                    if api_key == 18:  # ApiVersions v3 (non-flexible response header)
                        # err=0, compact array len=4 (3 entries): 18(0..3), 17(0..1), 36(0..2), throttle=0, tag=0
                        entries = b"".join(struct.pack(">hhhB", k, mn, mx, 0) for k, mn, mx in [(18, 0, 3), (17, 0, 1), (36, 0, 2)])
                        send_frame(cid, struct.pack(">hB", 0, 4) + entries + struct.pack(">iB", 0, 0), flexible=False)
                    elif api_key == 17:  # SaslHandshake v1
                        mech = b"PLAIN"
                        send_frame(cid, struct.pack(">hih", 0, 1, len(mech)) + mech, flexible=False)
                    elif api_key == 36:  # SaslAuthenticate v2 (flexible)
                        msg = b"Invalid username or password"
                        # err=58, compact nullable string msg, compact bytes empty, lifetime=0, tag=0
                        send_frame(cid, struct.pack(">hB", 58, len(msg) + 1) + msg + b"\x01" + struct.pack(">qB", 0, 0), flexible=True)
                        break

    t = Thread(target=sasl_reject_server, daemon=True)
    t.start()
    sasl_env = {
        "SECURITY_PROTOCOL": "SASL_PLAINTEXT",
        "SASL_MECHANISM": "PLAIN",
        "SASL_USERNAME": "alice",
        "SASL_PASSWORD": "wrong",
    }
    res_json = run(["topic", "list", "-b", f"127.0.0.1:{port}", "--error-format", "json"], env=sasl_env)
    assert_json_err(res_json, 4, "auth_failed", False, "authentication failed", want_kafka="SASL_AUTHENTICATION_FAILED")
    assert "could not reach any bootstrap server" not in res_json.stderr

    res_text = run(["consume", "-b", f"127.0.0.1:{port}", "demo"], env=sasl_env)
    assert res_text.returncode == 4, f"exit {res_text.returncode} != 4: {res_text.stderr!r}"
    assert res_text.stdout == ""
    assert "authentication failed" in res_text.stderr, res_text.stderr
    assert "could not reach any bootstrap server" not in res_text.stderr, res_text.stderr
    t.join(timeout=3)

print("PASS failure-output contract (usage, config, unreachable, --timeout, SASL auth)")
PY
)
