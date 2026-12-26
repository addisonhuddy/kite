#!/usr/bin/env python3
"""Consumer-group checks against the broker started by e2e-docker.sh."""
import fcntl
import json
import os
from pathlib import Path
import pty
import signal
import struct
import subprocess
import sys
import termios
import time

kite, directory, *args = sys.argv[1:]
suite = args[0] if args else "all"
if len(args) > 1 or suite not in ("all", "membership", "transactions"):
    sys.exit("usage: check-groups.py KITE LOG_DIR [all|membership|transactions]")
root = Path(directory)
workers = []


def run(*args, data=None):
    result = subprocess.run([kite, *args], input=data, text=True,
                            capture_output=True, timeout=90)
    assert result.returncode == 0, (args, result.returncode, result.stderr)
    return result.stdout


def rows(text):
    return [json.loads(line) for line in text.splitlines() if line]


def terminal(*args, columns=0):
    master, slave = pty.openpty()
    try:
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, columns, 0, 0))
        result = subprocess.run([kite, *args], stdout=slave, stderr=subprocess.PIPE,
                                text=True, timeout=90)
        os.close(slave)
        slave = None
        output = b""
        while True:
            try:
                chunk = os.read(master, 4096)
            except OSError:
                break
            if not chunk:
                break
            output += chunk
        assert result.returncode == 0, (args, result.stderr)
        return output.decode().replace("\r\n", "\n")
    finally:
        os.close(master)
        if slave is not None:
            os.close(slave)


def aligned_table(output, headers):
    lines = output.splitlines()
    assert len(lines) > 1, output
    assert lines[0].split() == headers, output
    assert "\t" not in output, output
    starts = [lines[0].index(header) for header in headers]
    for line in lines[1:]:
        cells = [line[start:starts[i + 1]].strip() if i + 1 < len(starts) else line[start:].strip()
                 for i, start in enumerate(starts)]
        assert cells == line.split(), output
        assert all(line[start] != " " for start in starts), output


def consume(group, topic, *args):
    return rows(run("consume", "-g", group, "--json", *args, topic))


def produce(topic, start, end):
    run("produce", topic, data="".join(f"key-{i}\tvalue-{i}\n" for i in range(start, end)))


def wait_for(predicate, label, seconds=45):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        for process, _, errors in workers:
            assert process.poll() is None, (label, "worker exited", process.returncode, errors.read_text())
        time.sleep(0.2)
    raise AssertionError(f"timed out: {label}")


def worker(topic, name):
    path = root / f"group-{name}.jsonl"
    err = root / f"group-{name}.err"
    with path.open("w") as out, err.open("w") as errors:
        process = subprocess.Popen([kite, "consume", "-g", "kite-scale", "-B", "-f",
                                    "-v", "--json", topic], stdout=out, stderr=errors)
    item = (process, path, err)
    workers.append(item)
    return item


def read_worker(item):
    text = item[1].read_text()
    return rows(text[:text.rfind("\n") + 1])


def stop(item):
    workers.remove(item)
    item[0].send_signal(signal.SIGINT)
    assert item[0].wait(timeout=40) == 130, item[2].read_text()


def check_first_fetch_idle():
    topic = "kite-group-idle"
    group = f"{topic}-group"
    run("topic", "create", "-p", "1", topic)
    produce(topic, 0, 1)
    for idle in ("1ms", "2ms"):
        tiny_group = f"{group}-{idle}"
        assert [r["offset"] for r in consume(tiny_group, topic, "-B", "--idle", idle)] == [0]
        assert rows(run("group", "describe", tiny_group, "--json"))[0]["committed"] == 1
    assert [r["offset"] for r in consume(group, topic, "-B", "--idle", "100ms")] == [0]

    log = root / f"{topic}.err"
    with log.open("w") as errors, subprocess.Popen(
            [kite, "consume", "-v", "-g", group, "--idle", "100ms", "--json", topic],
            stdout=subprocess.PIPE, stderr=errors, text=True) as consumer:
        try:
            deadline = time.monotonic() + 15
            while "offsets empty..empty" not in log.read_text():
                assert consumer.poll() is None and time.monotonic() < deadline, log.read_text()
                time.sleep(0.005)
            time.sleep(0.3)
            stopped_before_produce = consumer.poll() == 0
            produce(topic, 1, 2)
            output, _ = consumer.communicate(timeout=5)
            assert stopped_before_produce and not output, (output, log.read_text())
        finally:
            if consumer.poll() is None:
                consumer.kill()
                consumer.wait()

    description = rows(run("group", "describe", group, "--json"))[0]
    assert (description["committed"], description["end"], description["lag"]) == (1, 2, 1), description
    assert [r["offset"] for r in consume(group, topic, "--idle", "100ms")] == [1]
    print("PASS group startup reads queued records and leaves late records for resume", flush=True)


def prepare_transaction_fixture():
    docker = ["docker", "exec", "kite-e2e-kafka"]
    jar_path = subprocess.check_output(
        [*docker, "sh", "-c", "echo /opt/kafka/libs/kafka-clients-*.jar"], text=True
    ).strip()
    jar = root / Path(jar_path).name
    subprocess.run(["docker", "cp", f"kite-e2e-kafka:{jar_path}", jar], check=True)
    source = Path(__file__).with_name("TransactionFixture.java")
    subprocess.run(["javac", "--release", "17", "-cp", jar, "-d", root, source], check=True)
    jar.unlink()
    subprocess.run(["docker", "cp", root / "TransactionFixture.class", "kite-e2e-kafka:/tmp/"], check=True)


def start_transaction(*args):
    fixture_log = root / "transactions.out"
    fixture_errors = root / "transactions.err"
    with fixture_log.open("w") as out, fixture_errors.open("w") as errors:
        fixture = subprocess.Popen(
            ["docker", "exec", "-i", "kite-e2e-kafka", "java",
             "-cp", "/tmp:/opt/kafka/libs/*", "TransactionFixture", *args],
            stdin=subprocess.PIPE, stdout=out, stderr=errors, text=True
        )

    def ready():
        assert fixture.poll() is None, fixture_errors.read_text()
        return "READY" in fixture_log.read_text()

    try:
        wait_for(ready, "open transaction")
    except BaseException:
        fixture.kill()
        fixture.wait()
        raise
    return fixture, fixture_errors


def check_transactional_offsets():
    for outcome, expected in [("commit", 3), ("abort", 1)]:
        topic = f"kite-pending-{outcome}"
        group = f"{topic}-group"
        run("topic", "create", "-p", "1", topic)
        produce(topic, 0, 4)
        assert consume(group, topic, "-B", "-n", "1", "--idle", "10s")[0]["offset"] == 0
        # The group has committed 1. Hold a transactional commit of 3 open during assignment.
        fixture, fixture_errors = start_transaction(topic, group, outcome)
        log = root / f"{topic}.err"
        output = root / f"{topic}.jsonl"
        consumer = None
        try:
            with log.open("w") as errors, output.open("w") as records:
                consumer = subprocess.Popen(
                    [kite, "consume", "-v", "-g", group, "-B", "-n", "1", "--json", topic],
                    stdout=records, stderr=errors
                )

            def waiting():
                assert consumer.poll() is None, log.read_text()
                return "waiting for stable offsets" in log.read_text()

            wait_for(waiting, "unstable group offset", seconds=15)
            assert rows(run("group", "describe", group, "--json"))[0]["committed"] == 1
            assert output.read_text() == "", output.read_text()
            fixture.communicate("\n", timeout=30)
            assert fixture.returncode == 0, fixture_errors.read_text()
            assert consumer.wait(timeout=20) == 0, log.read_text()
            assert [r["offset"] for r in rows(output.read_text())] == [expected], output.read_text()
            assert rows(run("group", "describe", group, "--json"))[0]["committed"] == expected + 1
        finally:
            for process in (consumer, fixture):
                if process is not None and process.poll() is None:
                    process.kill()
                    process.wait()
        print(f"PASS group resumes at offset {expected} after transactional offset {outcome}", flush=True)


def check_partial_transactional_offsets():
    topic = "kite-pending-partition"
    group = f"{topic}-group"
    run("topic", "create", "-p", "2", topic)
    produce(topic, 0, 20)
    fixture, fixture_errors = start_transaction(topic, group, "abort")
    output = root / f"{topic}.jsonl"
    log = root / f"{topic}.err"
    consumer = None
    try:
        with output.open("w") as records, log.open("w") as errors:
            consumer = subprocess.Popen(
                [kite, "consume", "-v", "-g", group, "-B", "--idle", "1s", "--json", topic],
                stdout=records, stderr=errors,
            )

        def stable_partition_read():
            assert consumer.poll() is None, log.read_text()
            return output.stat().st_size > 0

        wait_for(stable_partition_read, "records from partition 1", seconds=15)
        assert {r["partition"] for r in rows(output.read_text())} == {1}
        assert fixture.poll() is None, fixture_errors.read_text()
        fixture.communicate("\n", timeout=30)
        assert fixture.returncode == 0, fixture_errors.read_text()
        assert consumer.wait(timeout=20) == 0, log.read_text()
    finally:
        for process in (consumer, fixture):
            if process is not None and process.poll() is None:
                process.kill()
                process.wait()
    first = rows(output.read_text())
    second = consume(group, topic, "-B", "--idle", "1s")
    assert {r["partition"] for r in first} == {0, 1}, first
    assert len(first) == 20 and not second, (first, second)
    print("PASS stable partitions keep making progress during a pending offset commit", flush=True)


def check_transaction_isolation():
    topic = "kite-transaction-isolation"
    split_topic = "kite-transaction-split"
    run("topic", "create", "-p", "1", topic)
    run("topic", "create", "-p", "1", split_topic)
    assert run("consume", "--offset", "0", "--idle", "1s", split_topic) == ""
    empty_out_of_range = subprocess.run(
        [kite, "consume", "--offset", "1", "--idle", "1s", split_topic],
        text=True, capture_output=True, timeout=15
    )
    assert empty_out_of_range.returncode == 1 and not empty_out_of_range.stdout, empty_out_of_range
    assert (
        "offset 1 is out of range for partition 0: log start offset 0; high watermark 0; last stable offset 0"
    ) in empty_out_of_range.stderr, empty_out_of_range
    latest_log = root / "transactions-latest.err"
    fixture, fixture_errors = start_transaction(topic, split_topic)
    latest = None
    try:
        committed = ["committed"]
        uncommitted = ["aborted-first", "committed", "aborted-last", "open", "after-open"]
        for flags, expected, end, boundary_suffix in [
            ((), committed, 6, "; last stable offset 6"),
            (("--read-uncommitted",), uncommitted, 8, ""),
        ]:
            output = run("consume", "-B", "--format", "value", "--idle", "1s", *flags, topic)
            assert output.splitlines() == expected, (flags, output)
            group = f"kite-isolation-{end}"
            records = consume(group, topic, "-B", "--idle", "2s", *flags)
            assert [r["value"] for r in records] == expected, (flags, records)
            description = rows(run("group", "describe", group, "--json"))
            assert len(description) == 1 and description[0]["committed"] == end, description
            assert description[0]["end"] == 8, description
            out_of_range = subprocess.run(
                [kite, "consume", "--offset", "9", "--idle", "1s", *flags, topic],
                text=True, capture_output=True, timeout=15
            )
            assert out_of_range.returncode == 1 and not out_of_range.stdout, out_of_range
            assert (
                "kite: cannot start consuming: offset 9 is out of range for partition 0: "
                f"log start offset 0; high watermark 8{boundary_suffix}"
            ) in out_of_range.stderr.splitlines(), out_of_range
            assert run("consume", "--offset", "8", "--idle", "1s", *flags, topic) == ""

        assert run("consume", "--offset", "7", "--idle", "1s", "--format", "value", topic) == ""
        assert run("consume", "--offset", "7", "--idle", "1s", "--format", "value",
                   "--read-uncommitted", topic) == "after-open\n"
        print("PASS seek between last stable offset and high watermark, and diagnostics above it", flush=True)
        print("PASS high watermark is a valid seek on empty and nonempty partitions", flush=True)

        # With a one-byte budget Kafka returns one batch at a time for progress.
        tiny_config = root / "tiny-fetch.properties"
        tiny_config.write_text("fetch.max.bytes=1\n")
        tiny_args = ("consume", "--config", str(tiny_config), "--offset", "1", "--json", "--idle", "2s")
        tiny = subprocess.run(
            [kite, *tiny_args, "-v", "-n", "1", split_topic], text=True, capture_output=True, timeout=15
        )
        assert tiny.returncode == 0, tiny.stderr
        assert [(r["offset"], r["value"]) for r in rows(tiny.stdout)] == [(4, "committed")], tiny
        skipped_fetches = [
            line for line in tiny.stderr.splitlines()
            if "offsets empty..empty" in line and not line.endswith("records bytes 0")
        ]
        assert len(skipped_fetches) == 3, tiny.stderr  # Two aborted batches and their abort marker.
        tiny_uncommitted = rows(run(*tiny_args, "--read-uncommitted", "-n", "3", split_topic))
        assert [(r["offset"], r["value"]) for r in tiny_uncommitted] == [
            (1, "aborted-middle"), (2, "aborted-tail"), (4, "committed"),
        ], tiny_uncommitted
        print("PASS seek inside multi-batch abort across small Kafka fetches", flush=True)

        with latest_log.open("w") as errors:
            latest = subprocess.Popen(
                [kite, "consume", "-v", "--format", "value", "-n", "1", "--idle", "15s", topic],
                stdout=subprocess.PIPE, stderr=errors, text=True
            )
        wait_for(lambda: "offsets empty..empty" in latest_log.read_text(), "first fetch at latest", seconds=10)
        fixture.communicate("\n", timeout=30)
        assert fixture.returncode == 0, fixture_errors.read_text()
        output, _ = latest.communicate(timeout=20)
        assert latest.returncode == 0 and output == "open\n", (output, latest_log.read_text())
    finally:
        if latest is not None and latest.poll() is None:
            latest.kill()
            latest.wait()
        if fixture.poll() is None:
            fixture.kill()
            fixture.wait()
    print("PASS Kafka transaction isolation, stable latest and group commits", flush=True)


def check_transactions():
    transactional = "kite-group-transactional"
    run("topic", "create", "-p", "1", transactional)
    result = subprocess.run([
        "docker", "exec", "kite-e2e-kafka", "/opt/kafka/bin/kafka-producer-perf-test.sh",
        "--topic", transactional, "--num-records", "20", "--record-size", "16",
        "--throughput", "-1", "--transactional-id", "kite-txn-writer",
        "--transaction-duration-ms", "100", "--producer-props", "bootstrap.servers=localhost:9092",
    ], text=True, capture_output=True, timeout=90)
    assert result.returncode == 0, result.stderr
    records = consume("kite-txn", transactional, "-B", "--idle", "10s")
    assert len(records) == 20, len(records)
    description = rows(run("group", "describe", "kite-txn", "--json"))
    assert len(description) == 1 and description[0]["lag"] == 0, description
    assert description[0]["end"] > 20, description
    print("PASS groups transactional control markers commit fetch position and lag zero", flush=True)

    prepare_transaction_fixture()
    check_transactional_offsets()
    check_partial_transactional_offsets()
    check_transaction_isolation()


if suite == "transactions":
    check_transactions()
    sys.exit(0)

try:
    topic = "kite-group-resume"
    run("topic", "create", "-p", "1", topic)
    produce(topic, 0, 10)
    first = consume("kite-resume", topic, "-B", "-n", "4", "--idle", "10s")
    assert [r["offset"] for r in first] == list(range(4)), first
    second = consume("kite-resume", topic, "-B", "--idle", "2s")
    assert [r["offset"] for r in second] == list(range(4, 10)), second
    assert consume("kite-resume", topic, "--idle", "2s") == []
    assert consume("kite-latest", topic, "--idle", "2s") == []
    assert consume("kite-earliest", topic, "-B", "-n", "1", "--idle", "10s")[0]["offset"] == 0
    print("PASS groups resume/max and earliest/latest without commits", flush=True)

    check_first_fetch_idle()

    latest = subprocess.run(
        [kite, "consume", "-g", "kite-latest-preview", "--idle", "1s", topic],
        capture_output=True, text=True, timeout=30,
    )
    assert latest.returncode == 0 and not latest.stdout, latest
    assert f"kite consume -o start -n 10 --idle 3s {topic}" in latest.stderr, latest.stderr
    assert "use -o start to read" not in latest.stderr, latest.stderr
    assert rows(run("group", "describe", "kite-latest-preview", "--json"))[0]["committed"] == 10
    assert consume("kite-latest-preview", topic, "-B", "--idle", "1s") == []
    assert [r["offset"] for r in rows(run("consume", "-B", "-n", "10", "--idle", "3s", "--json", topic))] == list(range(10))
    assert rows(run("group", "describe", "kite-latest-preview", "--json"))[0]["committed"] == 10
    print("PASS fresh latest group suggests an independent preview after committing", flush=True)

    produce(topic, 10, 13)
    description = rows(run("group", "describe", "kite-resume", "--json"))
    assert len(description) == 1, description
    assert (description[0]["committed"], description[0]["end"], description[0]["lag"]) == (10, 13, 3), description
    assert description[0]["member_id"] == description[0]["client_id"] == "", description
    assert any(g["group"] == "kite-resume" for g in rows(run("group", "list", "--json")))
    print("PASS groups list/describe lag and leave", flush=True)

    description_table = terminal("group", "describe", "kite-resume")
    aligned_table(description_table, ["GROUP", "TOPIC", "PARTITION", "COMMITTED", "END", "LAG", "MEMBER_ID", "CLIENT_ID"])
    listing_table = terminal("group", "list")
    aligned_table(listing_table, ["GROUP", "STATE"])
    for args in [("group", "list"), ("group", "describe", "kite-resume")]:
        assert terminal(*args, "--format", "tsv") == run(*args)
        with open("/dev/full", "wb") as full:
            failed = subprocess.run([kite, *args, "--json"], stdout=full, stderr=subprocess.PIPE, timeout=30)
            assert failed.returncode == 1 and b"cannot write stdout" in failed.stderr, failed
    (root / "group-describe-terminal.txt").write_text(description_table)
    (root / "group-list-terminal.txt").write_text(listing_table)
    assert run("group", "describe", "kite-resume").splitlines() == [f"kite-resume\t{topic}\t0\t10\t13\t3\t-\t-"]
    assert any(line.split("\t") == ["kite-resume", "Empty"] for line in run("group", "list").splitlines())
    print("PASS groups terminal columns and piped TSV", flush=True)

    long_group = "orders-inventory-reconciliation-service-production-west"
    assert len(consume(long_group, topic, "-B", "-n", "10", "--idle", "10s")) == 10
    describe = ("group", "describe", long_group)
    narrow = terminal(*describe, columns=80)
    heading, _, table = narrow.partition("\n")
    assert heading == f"Group: {long_group} (Empty)", narrow
    headers = ["TOPIC", "PARTITION", "COMMITTED", "END", "LAG", "MEMBER_ID", "CLIENT_ID"]
    aligned_table(table, headers)
    lag_column = table.splitlines()[0].index("LAG")
    assert lag_column + len("LAG") <= 80 and table.splitlines()[1][lag_column] == "3", narrow
    assert terminal(*describe) == narrow
    wide = terminal(*describe, columns=160)
    aligned_table(wide, ["GROUP", *headers])
    assert wide.splitlines()[0].index("LAG") >= 80, wide
    tsv = f"{long_group}\t{topic}\t0\t10\t13\t3\t-\t-\n"
    assert run(*describe) == terminal(*describe, "--format", "tsv", columns=80) == tsv
    jsonl = (f'{{"group":"{long_group}","topic":"{topic}","partition":0,'
             '"committed":10,"end":13,"lag":3,"member_id":"","client_id":""}\n')
    assert run(*describe, "--json") == terminal(*describe, "--json", columns=80) == jsonl
    print("PASS group describe fits LAG on 80-column terminals and preserves wide, TSV, and JSON output", flush=True)

    long_topic = "t" * 64
    run("topic", "create", "-p", "1", long_topic)
    produce(long_topic, 0, 2)
    assert len(consume(long_group, long_topic, "-B", "-n", "1", "--idle", "10s")) == 1
    vertical = terminal(*describe, columns=80)
    assert vertical == (
        f"Group: {long_group} (Empty)\n"
        f"TOPIC: {topic}\nPARTITION: 0\nCOMMITTED: 10\nEND: 13\nLAG: 3\nMEMBER_ID: -\nCLIENT_ID: -\n\n"
        f"TOPIC: {long_topic}\nPARTITION: 0\nCOMMITTED: 1\nEND: 2\nLAG: 1\nMEMBER_ID: -\nCLIENT_ID: -\n"
    ), vertical
    print("PASS group describe uses a vertical layout for a long topic on an 80-column terminal", flush=True)

    scale = "kite-group-scale"
    run("topic", "create", "-p", "6", scale)
    a, b = worker(scale, "a"), worker(scale, "b")

    def both_assigned():
        result = subprocess.run([kite, "group", "describe", "kite-scale", "--json"],
                                text=True, capture_output=True, timeout=90)
        if result.returncode and "GROUP_ID_NOT_FOUND" in result.stderr:
            return False
        assert result.returncode == 0, result.stderr
        assignment = rows(result.stdout)
        return len(assignment) == 6 and len({r["member_id"] for r in assignment if r["member_id"]}) == 2

    wait_for(both_assigned, "two members assigned")
    produce(scale, 0, 600)
    wait_for(lambda: len(read_worker(a)) + len(read_worker(b)) >= 600, "initial 600 records")
    initial_a, initial_b = read_worker(a), read_worker(b)
    assert initial_a and initial_b, (len(initial_a), len(initial_b))
    assert {r["partition"] for r in initial_a}.isdisjoint({r["partition"] for r in initial_b})
    wait_for(lambda: all(r["lag"] == 0 for r in rows(run("group", "describe", "kite-scale", "--json"))), "initial commits")
    stop(a)
    produce(scale, 600, 1200)
    wait_for(lambda: len(read_worker(a)) + len(read_worker(b)) >= 1200, "SIGINT handover")
    stop(b)
    all_rows = read_worker(a) + read_worker(b)
    assert len(all_rows) == 1200, len(all_rows)
    assert {r["value"] for r in all_rows} == {f"value-{i}" for i in range(1200)}
    description = rows(run("group", "describe", "kite-scale", "--json"))
    assert len(description) == 6 and all(r["lag"] == 0 and not r["member_id"] for r in description), description
    print("PASS groups two workers disjoint/full coverage and SIGINT handover", flush=True)

    broken = "kite-group-broken"
    run("topic", "create", "-p", "1", broken)
    run("produce", broken, data="".join(f"{i}:" + "x" * 8192 + "\n" for i in range(64)))
    with (root / "group-broken.err").open("w") as errors:
        process = subprocess.Popen([kite, "consume", "-g", "kite-broken", "-B", "--idle", "3s", broken],
                                   stdout=subprocess.PIPE, stderr=errors)
        head = subprocess.Popen(["head", "-1"], stdin=process.stdout, stdout=subprocess.DEVNULL)
        process.stdout.close()
        assert head.wait(timeout=30) == 0
        assert process.wait(timeout=40) == 0
    replay = consume("kite-broken", broken, "-B", "--idle", "2s")
    assert [r["offset"] for r in replay] == list(range(64)), [r["offset"] for r in replay]
    print("PASS groups broken pipe replays uncommitted round without skips", flush=True)

    if suite == "all":
        check_transactions()

    result = subprocess.run([
        "docker", "exec", "kite-e2e-kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
        "--bootstrap-server", "localhost:9092", "--topic", topic,
        "--group", "kite-classic", "--from-beginning", "--max-messages", "13",
        "--consumer-property", "group.protocol=classic",
    ], text=True, capture_output=True, timeout=90)
    assert result.returncode == 0, result.stderr
    description = rows(run("group", "describe", "kite-classic", "--json"))
    assert len(description) == 1 and description[0]["lag"] == 0, description
    assert not description[0]["member_id"] and not description[0]["client_id"], description
    print("PASS groups inactive classic describe still shows committed offsets", flush=True)

    classic = "kite-classic-no-commits"
    denied = "kite-classic-acl-denied"
    run("topic", "create", "-p", "1", denied)
    with subprocess.Popen([
        "docker", "exec", "kite-e2e-kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
        "--bootstrap-server", "localhost:9092", "--include", f"{denied}|{topic}",
        "--group", classic, "--consumer-property", "group.protocol=classic",
        "--consumer-property", "enable.auto.commit=false", "--timeout-ms", "60000",
    ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as member:
        def classic_is_stable():
            assert member.poll() is None, ("classic member exited", member.returncode)
            return any(g["group"] == classic and g["state"] == "Stable"
                       for g in rows(run("group", "list", "--all", "--json")))

        try:
            wait_for(classic_is_stable, "classic group stable")
            description = rows(run("group", "describe", classic, "--json"))
            assert [p["topic"] for p in description] == [denied, topic], description
            partition = description[1]
            assert partition["topic"] == topic and partition["partition"] == 0, description
            assert partition["committed"] is None and partition["lag"] is None, description
            assert partition["end"] > 0 and partition["member_id"] and partition["client_id"], description
            print("PASS groups active classic describe shows partitions without commits", flush=True)

            acl = ["docker", "exec", "kite-e2e-kafka", "/opt/kafka/bin/kafka-acls.sh",
                   "--bootstrap-server", "localhost:9092", "--deny-principal", "User:kite_observer",
                   "--operation", "Describe", "--topic", denied]
            observer = dict(os.environ, SECURITY_PROTOCOL="SASL_PLAINTEXT", SASL_MECHANISM="PLAIN",
                            SASL_USERNAME="kite_observer", SASL_PASSWORD="kite-e2e")
            subprocess.run([*acl, "--add"], check=True, capture_output=True, text=True, timeout=30)
            try:
                assert classic_is_stable(), "classic group stopped being stable after adding the ACL"
                assert rows(run("group", "describe", classic, "--json")) == description
                result = subprocess.run([kite, "group", "describe", classic, "--json", "-b", "127.0.0.1:19092"],
                                        env=observer, text=True, capture_output=True, timeout=30)
                assert result.returncode == 0, result
                assert rows(result.stdout) == [partition], result.stdout
                assert "warning: skipping a topic the current principal is not authorized to describe" in result.stderr, result.stderr
                print("PASS groups ACL-denied classic describe returns partial JSON and a stderr warning", flush=True)
            finally:
                subprocess.run([*acl, "--remove", "--force"], check=True, capture_output=True, text=True, timeout=30)
        finally:
            if member.poll() is None:
                member.terminate()
finally:
    for process, _, _ in workers:
        if process.poll() is None:
            process.send_signal(signal.SIGINT)
            try:
                process.wait(timeout=40)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
