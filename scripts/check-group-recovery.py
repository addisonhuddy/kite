"""Scripted Kafka broker faults exercise group heartbeat and recovery boundaries."""

import json
import concurrent.futures
import contextlib
import os
import pty
import select
import signal
import socketserver
import ssl
import struct
import subprocess
import sys
import tempfile
import termios
import threading
import time


STARTUP_MODES = ("idle-slow-first-fetch", "idle-empty-assignment", "idle-multi-leader", "idle-startup-error")
SUSPENDED_STARTUP_MODES = ("idle-multi-leader-backpressure", "idle-multi-leader-paused")
MULTI_LEADER_STARTUP_MODES = ("idle-multi-leader", *SUSPENDED_STARTUP_MODES)


def pack(fmt, *values):
    return struct.pack(">" + fmt, *values)


def text(value):
    return bytes([len(value) + 1]) + value


def string(data, pos):
    size = data[pos] - 1
    return data[pos + 1:pos + 1 + size], pos + 1 + size


def uvarint(value):
    encoded = bytearray()
    while value >= 128:
        encoded.append((value & 127) | 128)
        value >>= 7
    encoded.append(value)
    return bytes(encoded)


def batch(offset=0, value=b"kept"):
    record = b"\x00\x00\x00\x01" + uvarint(len(value) * 2) + value + b"\x00"
    record = uvarint(len(record) * 2) + record
    data = pack("hiqqqhii", 0, 0, 0, 0, -1, -1, -1, 1) + record
    crc = 0xffffffff
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82f63b78 if crc & 1 else 0)
    body = pack("ibI", 0, 2, crc ^ 0xffffffff) + data
    return pack("qi", offset, len(body)) + body


class Broker(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, mode, parent=None, ssl_context=None):
        super().__init__(("127.0.0.1", 0), Handler)
        self.ssl_context = ssl_context
        self.joined = None
        self.beats = []
        self.epochs = []
        self.commits = []
        self.mode = mode
        self.delivered = None
        self.fenced = False
        self.generation = 1
        self.parent = parent
        self.node = 2 if parent else 1
        self.secondary = None
        self.tertiary = None
        self.fetch_old_fault = False
        self.fetch_nodes = []
        self.commit_epochs = []
        self.offset_epochs = []
        self.epoch_queries = []
        self.coord_node = 1
        self.coord_discoveries = 0
        self.broker2_beat_conns = set()
        self.revoked = False
        self.reassigned = False
        self.slow_meta_done = False
        self.commit_backoff_started = False
        self.meta_dropped = False
        self.fallback_meta_conn = None
        self.slow_offset_fetch_done = False
        self.left = None
        self.unstable_offset_requested = threading.Event()
        self.list_offsets = []
        self.started = time.monotonic()
        self.reset_started = None
        self.reset_fetches = []
        self.assignment_changed = None
        self.revoked_commit = False
        self.revoked_released = False
        self.partition_deliveries = []
        self.fetches = []
        self.commit_recovered = None
        self.fetch_connections = []
        self.position_fetches = []
        self.position_lists = []
        self.produced = False
        self.first_fetch = threading.Event()
        self.release_fetch = threading.Event()

    def get_request(self):
        sock, addr = super().get_request()
        if self.ssl_context is not None:
            return self.ssl_context.wrap_socket(sock, server_side=True), addr
        return sock, addr


def positions_response(broker, node, api, req):
    pos = 11 + struct.unpack_from(">h", req, 8)[0]
    if api == 3:
        servers = [(1, broker), (2, broker.secondary)]
        if broker.tertiary:
            servers.append((3, broker.tertiary))
        addresses = b"".join(pack("i", n) + text(b"127.0.0.1") + pack("i", server.server_address[1]) + b"\x00\x00" for n, server in servers)
        partitions = b"".join(pack("hiii", 0, p, p + 1 if broker.tertiary else 1 if p == 0 else 2, 1) + b"\x01\x01\x01\x00" for p in range(3))
        topic = b"\x00\x00" + text(b"example") + b"\x00" * 17 + b"\x04" + partitions + b"\x00" * 5
        return b"\x00" * 4 + bytes([len(servers) + 1]) + addresses + b"\x00" + pack("i", 1) + b"\x02" + topic + b"\x00"
    if api == 68:
        _, pos = string(req, pos)
        member, pos = string(req, pos)
        broker.beats.append(time.monotonic())
        assignment = b"\x01\x02" + b"\x00" * 16 + b"\x04" + pack("iii", 0, 1, 2) + b"\x00\x00\x00"
        return b"\x00" * 7 + text(member) + pack("ii", 1, 1000) + assignment
    if api == 9:
        _, pos = string(req, pos + 1)
        _, pos = string(req, pos)
        _, pos = string(req, pos + 5)
        count = req[pos] - 1
        parts = struct.unpack_from(">" + "i" * count, req, pos + 1)
        broker.position_fetches.append(parts)
        offsets = b"".join(pack("iqi", p, -1, -1) + b"\x00" * 4 for p in parts)
        return b"\x00" * 4 + b"\x02" + text(b"g") + b"\x02" + text(b"example") + bytes([count + 1]) + offsets + b"\x00" * 5
    if api == 2:
        _, pos = string(req, pos + 6)
        count = req[pos] - 1
        parts = [struct.unpack_from(">i", req, pos + 1 + 17 * i)[0] for i in range(count)]
        if not broker.beats:
            offsets = b"".join(pack("ihqqi", p, 0, 0, 0, 0) + b"\x00" for p in parts)
            return b"\x00" * 4 + b"\x02" + text(b"example") + bytes([count + 1]) + offsets + b"\x00\x00"
        broker.position_lists.append((node, parts, time.monotonic()))
        if broker.mode == "position-slow-leaders":
            time.sleep(0.3)
        if broker.mode == "position-timeout" and node == 1:
            time.sleep(1)
            return None
        offset = 1 if broker.mode == "position-latest" and broker.produced else 0
        offsets = b"".join(pack("ihqqi", p, 0, 0, offset, 0) + b"\x00" for p in parts)
        return b"\x00" * 4 + b"\x02" + text(b"example") + bytes([count + 1]) + offsets + b"\x00\x00"
    if api == 1:
        _, pos = string(req, pos + 26)
        count = req[pos] - 1
        pos += 1
        if node == 1 and broker.mode != "position-slow-leaders":
            broker.produced = True
            wait, = struct.unpack_from(">i", req, 15 + struct.unpack_from(">h", req, 8)[0])
            time.sleep(wait / 1000)
        parts = b""
        for _ in range(count):
            partition, _, offset = struct.unpack_from(">iiq", req, pos)
            pos += 33
            limit = 1 if broker.mode == "position-slow-leaders" else (4 if broker.mode == "position-timeout" else 1) if partition == 1 else 0
            records = batch(offset) if offset < limit else b""
            parts += pack("ihqqq", partition, 0, limit, limit, -1) + b"\x00" + pack("i", -1) + text(records) + b"\x00"
        return b"\x00" * 10 + b"\x02" + text(b"example") + bytes([count + 1]) + parts + b"\x00\x00"
    if api == 8:
        broker.commits.append(time.monotonic())
        parts = b"".join(pack("ih", p, 0) + b"\x00" for p in range(3))
        return b"\x00" * 4 + b"\x02" + text(b"example") + b"\x04" + parts + b"\x00\x00"


def assignment_response(broker, api, req):
    pos = 11 + struct.unpack_from(">h", req, 8)[0]
    if api == 3:
        address = pack("i", 1) + text(b"127.0.0.1") + pack("i", broker.server_address[1]) + b"\x00\x00"
        partitions = b"".join(pack("hiii", 0, p, 1, 1) + b"\x01\x01\x01\x00" for p in range(4))
        topic = b"\x00\x00" + text(b"example") + b"\x00" * 17 + b"\x05" + partitions + b"\x00" * 5
        return b"\x00" * 4 + b"\x02" + address + b"\x00" + pack("i", 1) + b"\x02" + topic + b"\x00"
    if api == 68:
        _, pos = string(req, pos)
        member, pos = string(req, pos)
        epoch, = struct.unpack_from(">i", req, pos)
        pos += 10  # epoch, null instance/rack, rebalance timeout
        topics = req[pos] - 1
        pos += 1
        for _ in range(max(0, topics)):
            _, pos = string(req, pos)
        pos += 2  # null regex and assignor
        owned = None
        if req[pos] > 1:
            pos += 17  # topic array length and UUID
            count = req[pos] - 1
            owned = list(struct.unpack_from(">" + "i" * count, req, pos + 1))
        if epoch >= 0:
            broker.beats.append(time.monotonic())
            if broker.revoked_commit and owned is not None:
                assert 2 not in owned, owned
                broker.revoked_released = True
        if broker.delivered:
            broker.assignment_changed = broker.assignment_changed or time.monotonic()
        assigned = (0, 1, 3) if broker.assignment_changed else (0, 2)
        assignment = b"\x01\x02" + b"\x00" * 16 + bytes([len(assigned) + 1]) + pack("i" * len(assigned), *assigned) + b"\x00\x00\x00"
        return b"\x00" * 7 + text(member) + pack("ii", 2 if broker.assignment_changed else 1, 1000) + assignment
    if api == 9:
        offsets = b"".join(pack("iqi", p, -1, -1) + b"\x00" * 4 for p in range(4))
        return b"\x00" * 4 + b"\x02" + text(b"g") + b"\x02" + text(b"example") + b"\x05" + offsets + b"\x00" * 5
    if api == 2:
        _, pos = string(req, pos + 6)
        count = req[pos] - 1
        parts = b""
        for i in range(count):
            partition, = struct.unpack_from(">i", req, pos + 1 + 17 * i)
            unresolved = partition == 1 and broker.assignment_changed is not None and time.monotonic() - broker.assignment_changed < 8
            parts += pack("ihqqi", partition, 6 if unresolved else 0, 0, 0, 0) + b"\x00"
        return b"\x00" * 4 + b"\x02" + text(b"example") + bytes([count + 1]) + parts + b"\x00\x00"
    if api == 1:
        _, pos = string(req, pos + 26)
        count = req[pos] - 1
        pos += 1
        parts = b""
        for _ in range(count):
            partition, _, offset = struct.unpack_from(">iiq", req, pos)
            pos += 33
            limit = {0: 2 if broker.revoked_released else 1, 1: 1, 2: 0, 3: 1}[partition]
            records = batch(offset) if offset < limit else b""
            if records:
                broker.partition_deliveries.append((partition, offset, time.monotonic()))
                broker.delivered = broker.delivered or time.monotonic()
            parts += pack("ihqqq", partition, 0, limit, limit, -1) + b"\x00" + pack("i", -1) + text(records) + b"\x00"
        time.sleep(0.01)
        return b"\x00" * 10 + b"\x02" + text(b"example") + bytes([count + 1]) + parts + b"\x00\x00"
    if api == 8:
        broker.commits.append(time.monotonic())
        broker.revoked_commit = bool(broker.assignment_changed)
        code = 3 if broker.revoked_commit and not broker.revoked_released else (14 if not broker.revoked_released else 0)
        parts = b"".join(pack("ih", p, code) + b"\x00" for p in range(4))
        return b"\x00" * 4 + b"\x02" + text(b"example") + b"\x05" + parts + b"\x00\x00"


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        broker = self.server.parent or self.server
        try:
            while header := self.rfile.read(4):
                size, = struct.unpack(">I", header)
                req = self.rfile.read(size)
                api, _, corr = struct.unpack_from(">hhi", req)
                if api == 1 and not broker.mode.startswith("hints-"):
                    broker.fetches.append(time.monotonic())
                    broker.fetch_connections.append(self.connection)
                    if broker.mode == "transport-connection" and len(broker.fetches) == 2:
                        return
                if broker.mode.startswith("position-") and api in (1, 2, 3, 8, 9, 68):
                    response = positions_response(broker, self.server.node, api, req)
                    if response is None:
                        return
                    payload = pack("i", corr) + b"\x00" + response
                    self.wfile.write(pack("I", len(payload)) + payload)
                    continue
                if broker.mode == "assignment" and api in (1, 2, 3, 8, 9, 68):
                    response = assignment_response(broker, api, req)
                    payload = pack("i", corr) + b"\x00" + response
                    self.wfile.write(pack("I", len(payload)) + payload)
                    continue
                if api == 1 and broker.mode == "throttle-idle":
                    payload = pack("i", corr) + b"\x00" + pack("ihi", 30000, 0, 0) + b"\x01\x00"
                    self.wfile.write(pack("I", len(payload)) + payload)
                    continue
                if api == 10 and (broker.mode == "no-join" or (broker.mode == "follow-join" and time.monotonic() - broker.started < 50)):
                    return
                if api == 68 and broker.mode == "no-join-heartbeat":
                    return
                split = broker.mode in ("healthy", "partition-bound", "follow-partition", "reset-fair", *MULTI_LEADER_STARTUP_MODES)
                connection_test = broker.mode.endswith("-connection")
                paired = split or connection_test or broker.mode == "hints-mixed"
                if api == 3 and split and broker.fetch_old_fault and not (broker.mode == "follow-partition" and time.monotonic() - broker.started >= 50):
                    return
                if api == 1 and (broker.mode == "leader" or split):
                    broker.fetch_nodes.append(self.server.node)
                    if self.server.node == 1 and broker.mode not in ("reset-fair", *MULTI_LEADER_STARTUP_MODES) and not (broker.mode == "follow-partition" and time.monotonic() - broker.started >= 50):
                        broker.fetch_old_fault = True
                        time.sleep(1.1)
                        return
                elapsed = time.monotonic() - broker.delivered if broker.delivered else 0
                if broker.mode == "follow-coordinator" and broker.delivered and elapsed < 50 and api in (8, 9, 10, 68):
                    return
                if broker.mode in ("idle-confirmed", "idle-unconfirmed", "bounded", "follow-fetch") and broker.delivered and api == 1:
                    if broker.mode != "follow-fetch" or elapsed < 50:
                        return
                adopting = broker.joined and time.monotonic() - broker.joined < 8
                if adopting and ((broker.mode == "metadata" and api == 3) or (broker.mode == "offsets" and api == 9)):
                    return
                tags = b"\x00"
                if api == 18:
                    if broker.mode == "position-slow-leaders":
                        time.sleep(0.2)
                    tags = b""
                    versions = ((0, 11), (1, 12), (2, 8), (3, 12), (8, 9), (9, 9), (10, 6), (68, 1))
                    if broker.mode.startswith("epoch-"):
                        versions += ((23, 4),)
                    response = b"\x00\x00" + bytes([len(versions) + 1]) + b"".join(pack("hhh", k, v, v) + b"\x00" for k, v in versions) + b"\x00" * 5
                elif api == 3:
                    if broker.mode == "short-heartbeat-metadata-fallback-socket" and broker.fetch_old_fault and not broker.meta_dropped:
                        broker.meta_dropped = True
                        return
                    if broker.mode in ("short-heartbeat-slow-metadata", "short-heartbeat-rediscover-alt-broker", "short-heartbeat-rediscover-silent-broker", "short-heartbeat-metadata-fallback-socket") and broker.fetch_old_fault and not broker.slow_meta_done:
                        broker.slow_meta_done = True
                        if broker.mode == "short-heartbeat-metadata-fallback-socket":
                            broker.fallback_meta_conn = self.connection
                        time.sleep(0.35)
                    host_bytes = b"localhost" if broker.ssl_context is not None else b"127.0.0.1"
                    address = pack("i", 1) + text(host_bytes) + pack("i", broker.server_address[1]) + b"\x00\x00"
                    leader = 2 if broker.mode == "leader" and broker.fetch_old_fault else 1
                    if broker.mode == "metadata" and not broker.joined:
                        leader = -1
                    two_brokers = leader == 2 or split or broker.mode in ("short-heartbeat-coord-failover", "short-heartbeat-rediscover-alt-broker", "short-heartbeat-rediscover-silent-broker")
                    if two_brokers:
                        address += pack("i", 2) + text(b"127.0.0.1") + pack("i", broker.secondary.server_address[1]) + b"\x00\x00"
                    partition = pack("hiii", 0, 0, leader, 1) + b"\x01\x01\x01\x00"
                    if paired:
                        partition += pack("hiii", 0, 1, 2 if split else 1, 1) + b"\x01\x01\x01\x00"
                    topic = b"\x00\x00" + text(b"example") + b"\x00" * 17 + bytes([3 if paired else 2]) + partition + b"\x00" * 5
                    response = b"\x00" * 4 + bytes([3 if two_brokers else 2]) + address + b"\x00" + pack("i", 1) + b"\x02" + topic + b"\x00"
                elif api == 10:
                    if broker.mode == "short-heartbeat-rediscover-alt-broker" and self.server.node == 1 and broker.coord_node == 2:
                        return
                    if broker.mode == "short-heartbeat-rediscover-silent-broker" and self.server.node == 1 and broker.coord_node == 2:
                        time.sleep(2.0)
                        return
                    broker.coord_discoveries += 1
                    cnode = broker.coord_node
                    cport = broker.secondary.server_address[1] if cnode == 2 else broker.server_address[1]
                    host_bytes = b"localhost" if broker.ssl_context is not None else b"127.0.0.1"
                    response = b"\x00" * 4 + b"\x02" + text(b"g") + pack("i", cnode) + text(host_bytes) + pack("i", cport) + b"\x00" * 5
                elif api == 68:
                    pos = 11 + struct.unpack_from(">h", req, 8)[0]
                    _, pos = string(req, pos)
                    member, pos = string(req, pos)
                    epoch, = struct.unpack_from(">i", req, pos)
                    now = time.monotonic()
                    if broker.mode in ("short-heartbeat-coord-failover", "short-heartbeat-rediscover-alt-broker", "short-heartbeat-rediscover-silent-broker") and self.server.node == 1 and broker.coord_node == 2:
                        response = pack("ih", 0, 16) + b"\x00\x00" + pack("ii", 0, 100) + b"\xff\x00"
                        payload = pack("i", corr) + tags + response
                        self.wfile.write(pack("I", len(payload)) + payload)
                        continue
                    if broker.mode in ("short-heartbeat-rediscover-alt-broker", "short-heartbeat-rediscover-silent-broker") and self.server.node == 1 and broker.slow_meta_done and broker.coord_node == 1 and epoch > 0:
                        broker.coord_node = 2
                        response = pack("ih", 0, 16) + b"\x00\x00" + pack("ii", 0, 100) + b"\xff\x00"
                        payload = pack("i", corr) + tags + response
                        self.wfile.write(pack("I", len(payload)) + payload)
                        continue
                    if broker.mode == "short-heartbeat-metadata-fallback-socket" and broker.slow_meta_done and broker.coord_discoveries == 1 and epoch > 0:
                        response = pack("ih", 0, 16) + b"\x00\x00" + pack("ii", 0, 100) + b"\xff\x00"
                        payload = pack("i", corr) + tags + response
                        self.wfile.write(pack("I", len(payload)) + payload)
                        continue
                    if broker.mode in ("short-heartbeat-coord-failover", "short-heartbeat-rediscover-alt-broker", "short-heartbeat-rediscover-silent-broker") and self.server.node == 2 and epoch >= 0:
                        broker.broker2_beat_conns.add(self.connection)
                    if epoch >= 0:
                        broker.joined = broker.joined or now
                        broker.beats.append(now)
                        broker.epochs.append(epoch)
                    elif broker.mode in STARTUP_MODES:
                        broker.left = now
                    if broker.mode == "follow-coordinator" and broker.delivered and not broker.fenced and epoch > 0:
                        broker.fenced = True
                        broker.generation = 2
                        response = pack("ih", 0, 110) + b"\x00\x00" + pack("ii", 0, 1000) + b"\xff\x00"
                        payload = pack("i", corr) + tags + response
                        self.wfile.write(pack("I", len(payload)) + payload)
                        continue
                    if broker.mode == "short-heartbeat-fence-during-fetch" and len(broker.fetches) >= 1 and not broker.fenced and epoch == 1:
                        broker.fenced = True
                        broker.generation = 2
                        response = pack("ih", 0, 110) + b"\x00\x00" + pack("ii", 0, 100) + b"\xff\x00"
                        payload = pack("i", corr) + tags + response
                        self.wfile.write(pack("I", len(payload)) + payload)
                        continue
                    if broker.mode == "short-heartbeat-fence-commit-backoff" and broker.commit_backoff_started and not broker.fenced and epoch == 1:
                        broker.fenced = True
                        broker.generation = 2
                        response = pack("ih", 0, 110) + b"\x00\x00" + pack("ii", 0, 100) + b"\xff\x00"
                        payload = pack("i", corr) + tags + response
                        self.wfile.write(pack("I", len(payload)) + payload)
                        continue
                    session_limit = (
                        2.0 if broker.mode in ("short-heartbeat-slow-125ms", "short-heartbeat-slow-130ms", "short-heartbeat-slow-350ms", "short-heartbeat-slow-125ms-revoke")
                        else 0.35 if broker.mode == "short-heartbeat-lost-reply-after-slow"
                        else 0.30 if broker.mode == "short-heartbeat-lost-reply-tls"
                        else 0.25 if broker.mode in ("short-heartbeat-slow-107ms", "short-heartbeat-lost-reply", "short-heartbeat-fragmented-reply")
                        else 0.15
                    )
                    beat_idx = len(broker.beats)
                    if broker.mode in ("short-heartbeat-session", "short-heartbeat-session-slow-leader", "short-heartbeat-lost-reply", "short-heartbeat-lost-reply-tls", "short-heartbeat-lost-reply-below-min", "short-heartbeat-lost-reply-after-slow", "short-heartbeat-fragmented-reply", "short-heartbeat-slow-metadata", "short-heartbeat-revoke-during-fetch", "short-heartbeat-slow-107ms", "short-heartbeat-slow-125ms", "short-heartbeat-slow-130ms", "short-heartbeat-slow-350ms", "short-heartbeat-slow-125ms-revoke", "short-heartbeat-slow-offset-fetch") and epoch > 0:
                        if beat_idx >= 2 and broker.beats[-1] - broker.beats[-2] > session_limit:
                            broker.fenced = True
                            response = pack("ih", 0, 25) + b"\x00\x00" + pack("ii", 0, 100) + b"\xff\x00"
                            payload = pack("i", corr) + tags + response
                            self.wfile.write(pack("I", len(payload)) + payload)
                            continue
                        if broker.mode in ("short-heartbeat-lost-reply", "short-heartbeat-lost-reply-tls", "short-heartbeat-lost-reply-below-min") and beat_idx == 3:
                            continue
                        if broker.mode == "short-heartbeat-lost-reply-after-slow":
                            if beat_idx in (2, 3):
                                time.sleep(0.22)
                            elif beat_idx == 4:
                                continue
                        if broker.mode in ("short-heartbeat-session", "short-heartbeat-session-slow-leader"):
                            time.sleep(0.06)
                    if broker.mode == "short-heartbeat-slow-107ms" and epoch > 0:
                        time.sleep(0.107)
                    if broker.mode in ("short-heartbeat-slow-125ms", "short-heartbeat-slow-125ms-revoke") and epoch > 0:
                        time.sleep(0.125)
                    if broker.mode == "short-heartbeat-slow-130ms" and epoch > 0:
                        time.sleep(0.130)
                    if broker.mode == "short-heartbeat-slow-350ms" and epoch > 0:
                        time.sleep(0.350)
                    if broker.mode == "short-heartbeat-slow-coordinator" and epoch > 0:
                        time.sleep(0.09)
                    if broker.mode == "short-heartbeat-1000ms-slow" and epoch > 0:
                        time.sleep(0.75)
                    assignment = b"\x01\x02" + b"\x00" * 16 + b"\x02" + pack("i", 0) + b"\x00\x00\x00"
                    if broker.mode in ("short-heartbeat-revoke-during-fetch", "short-heartbeat-slow-125ms-revoke") and broker.delivered:
                        if not broker.revoked and len(broker.fetches) >= 2:
                            broker.revoked = True
                            broker.generation = 2
                            assignment = b"\x01\x01\x00\x00"
                        elif broker.revoked and not broker.reassigned:
                            broker.reassigned = True
                            broker.generation = 3
                    if paired:
                        partitions = (1, 0) if broker.mode in ("reset-fair", *SUSPENDED_STARTUP_MODES) else (0, 1)
                        assignment = b"\x01\x02" + b"\x00" * 16 + b"\x03" + pack("ii", *partitions) + b"\x00\x00\x00"
                    if broker.mode in ("hints-empty", "idle-empty-assignment"):
                        assignment = b"\x01\x01\x00\x00"
                    interval = 1 if broker.mode == "short-heartbeat-1ms" else 2 if broker.mode == "short-heartbeat-2ms" else 1000 if broker.mode == "short-heartbeat-1000ms-slow" else 100 if broker.mode.startswith("short-heartbeat") else 1000
                    response = b"\x00" * 7 + text(member) + pack("ii", broker.generation, interval) + assignment
                    if broker.mode == "short-heartbeat-fragmented-reply" and epoch > 0 and beat_idx == 3:
                        payload = pack("i", corr) + tags + response
                        wire = pack("I", len(payload)) + payload
                        try:
                            self.wfile.write(wire[:4])
                            self.wfile.flush()
                            for i in range(4, min(len(wire), 16)):
                                time.sleep(0.05)
                                self.wfile.write(wire[i : i + 1])
                                self.wfile.flush()
                        except OSError:
                            pass
                        return
                elif api == 23:
                    pos = 11 + struct.unpack_from(">h", req, 8)[0]
                    topic, pos = string(req, pos + 5)
                    broker.epoch_queries.append((topic, *struct.unpack_from(">iii", req, pos + 1)))
                    end = 3 if broker.mode == "epoch-divergent" else 5
                    response = pack("iB", 0, 2) + text(topic) + pack("Bhiiq", 2, 0, 0, 0, end) + bytes(3)
                elif api == 9:
                    if broker.mode == "short-heartbeat-slow-offset-fetch" and not broker.slow_offset_fetch_done:
                        broker.slow_offset_fetch_done = True
                        time.sleep(0.32)
                    if broker.mode == "idle-slow-offset-fetch":
                        broker.slow_offset_fetch_done = True
                        time.sleep(0.3)
                    response = b"\x00" * 4 + b"\x02" + text(b"g") + b"\x02" + text(b"example") + b"\x02" + pack("iqi", 0, -1, -1) + b"\x00" * 9
                    if broker.mode == "idle-slow-offset-fetch":
                        response = response[:-25] + pack("iqi", 0, 0, -1) + bytes(9)
                    if broker.mode.startswith("epoch-"):
                        epoch = -1 if broker.mode == "epoch-unknown" else 0
                        response = response[:-25] + pack("iqi", 0, 5, epoch) + bytes(9)
                    if paired:
                        offset = 0 if broker.mode in MULTI_LEADER_STARTUP_MODES else -1
                        offsets = b"".join(pack("iqi", p, offset, -1) + b"\x00" * 4 for p in (0, 1))
                        response = b"\x00" * 4 + b"\x02" + text(b"g") + b"\x02" + text(b"example") + b"\x03" + offsets + b"\x00" * 5
                    if broker.mode.startswith("hints-"):
                        saved = broker.mode not in ("hints-fresh", "hints-unstable")
                        code = 88 if broker.mode == "hints-unstable" else 0
                        if code == 88:
                            broker.unstable_offset_requested.set()
                        offset = 5 if broker.mode == "hints-reset" else 1 if saved else -1
                        offsets = pack("iqiBhB", 0, offset, -1, 0, code, 0)
                        if paired:
                            offsets += pack("iqiBhB", 1, -1, -1, 0, 0, 0)
                        response = b"\x00" * 4 + b"\x02" + text(b"g") + b"\x02" + text(b"example") + bytes([3 if paired else 2]) + offsets + b"\x00" * 5
                elif api == 2:
                    if broker.mode in STARTUP_MODES:
                        broker.list_offsets.append(broker.joined)
                    code = 6 if broker.mode == "adoption" and adopting else 0
                    if broker.mode == "reset-fail" and broker.reset_started:
                        code = 6
                    offset = 0
                    response = b"\x00" * 4 + b"\x02" + text(b"example") + b"\x02" + pack("ihqqi", self.server.node - 1 if split else 0, code, 0, offset, 0) + b"\x00\x00\x00"
                    if connection_test or broker.mode == "hints-mixed":
                        pos = 11 + struct.unpack_from(">h", req, 8)[0]
                        _, pos = string(req, pos + 6)
                        count = req[pos] - 1
                        parts = b"".join(pack("ihqqi", struct.unpack_from(">i", req, pos + 1 + 17 * i)[0], 0, 0, 0, 0) + b"\x00" for i in range(count))
                        response = b"\x00" * 4 + b"\x02" + text(b"example") + bytes([count + 1]) + parts + b"\x00\x00"
                elif api == 1:
                    if broker.mode.startswith("hints-"):
                        _, fetch_pos = string(req, 37 + struct.unpack_from(">h", req, 8)[0])
                        count = req[fetch_pos] - 1
                        parts = b""
                        for i in range(count):
                            part, _, offset = struct.unpack_from(">iiq", req, fetch_pos + 1 + 33 * i)
                            broker.fetches.append((part, offset))
                            lso = 0 if broker.mode in ("hints-fresh", "hints-reset") or part == 1 else 1
                            high = lso + (broker.mode == "hints-hidden")
                            code = 1 if broker.mode == "hints-reset" and offset == 5 else 0
                            parts += pack("ihqqqBiBB", part, code, high, lso, 0, 0, -1, 1, 0)
                        response = b"\x00" * 10 + b"\x02" + text(b"example") + bytes([count + 1]) + parts + b"\x00\x00"
                        payload = pack("i", corr) + tags + response
                        self.wfile.write(pack("I", len(payload)) + payload)
                        continue
                    fetch_code = 0
                    if broker.mode == "reset-fair" and self.server.node == 1:
                        fetch_code = 1
                    if broker.mode in ("reset", "reset-fail"):
                        broker.reset_started = broker.reset_started or time.monotonic()
                        broker.reset_fetches.append(time.monotonic())
                        if time.monotonic() - broker.reset_started < (50 if broker.mode == "reset-fail" else 40):
                            fetch_code = 1
                            time.sleep(0.05)
                    records = batch(1 if broker.delivered and broker.mode == "follow-fetch" else 0)
                    if broker.mode.startswith("epoch-"):
                        records = batch(3 if broker.mode == "epoch-divergent" else 5)
                    if split:
                        records = batch(broker.fetch_nodes.count(2) - 1)
                        if broker.mode not in ("healthy", "reset-fair") and broker.delivered and not (broker.mode == "follow-partition" and self.server.node == 1):
                            records = b""
                    if broker.mode in ("short-heartbeat-slow-metadata", "short-heartbeat-rediscover-alt-broker", "short-heartbeat-rediscover-silent-broker", "short-heartbeat-metadata-fallback-socket") and not broker.fetch_old_fault:
                        broker.fetch_old_fault = True
                        fetch_code = 6
                        records = b""
                    if broker.mode in ("short-heartbeat-slow-107ms", "short-heartbeat-slow-125ms", "short-heartbeat-slow-130ms", "short-heartbeat-slow-350ms"):
                        time.sleep(0.13)
                    if broker.mode == "short-heartbeat-fence-during-fetch" and len(broker.fetches) == 1:
                        time.sleep(0.25)
                    if broker.mode in ("short-heartbeat-revoke-during-fetch", "short-heartbeat-slow-125ms-revoke") and len(broker.fetches) == 2:
                        time.sleep(0.25)
                    if broker.mode in ("short-heartbeat-slow-leader", "short-heartbeat-session-slow-leader"):
                        time.sleep(0.09)
                    if broker.mode == "short-heartbeat-1000ms-slow":
                        time.sleep(0.30)
                    if broker.mode.startswith("short-heartbeat") and broker.delivered:
                        delay = 1.0 if broker.mode == "short-heartbeat-lost-reply-after-slow" else 0.25 if broker.mode in ("short-heartbeat", "short-heartbeat-session", "short-heartbeat-session-slow-leader", "short-heartbeat-lost-reply", "short-heartbeat-lost-reply-tls", "short-heartbeat-lost-reply-below-min", "short-heartbeat-fragmented-reply") else 0
                        if delay and time.monotonic() - broker.delivered < delay:
                            wait, = struct.unpack_from(">i", req, 15 + struct.unpack_from(">h", req, 8)[0])
                            time.sleep(wait / 1000)
                            records = b""
                        else:
                            records = batch(1)
                    if broker.delivered and broker.mode in ("commit-bound", "follow-commit"):
                        records = b""
                    if broker.mode == "follow-commit":
                        pos = 11 + struct.unpack_from(">h", req, 8)[0]
                        _, pos = string(req, pos + 26)
                        offset, = struct.unpack_from(">q", req, pos + 9)
                        records = batch(offset)
                    if broker.mode == "short-heartbeat-fence-during-fetch" and len(broker.fetches) == 1:
                        pass
                    elif broker.mode in ("short-heartbeat-slow-metadata", "short-heartbeat-rediscover-alt-broker", "short-heartbeat-rediscover-silent-broker", "short-heartbeat-metadata-fallback-socket") and fetch_code == 6:
                        pass
                    else:
                        broker.delivered = broker.delivered or time.monotonic()
                    end = max(1, struct.unpack_from(">q", records)[0] + 1) if records else 1
                    if broker.mode in ("idle-slow-first-fetch", "idle-multi-leader"):
                        wait, = struct.unpack_from(">i", req, 15 + struct.unpack_from(">h", req, 8)[0])
                        assert wait > 100, wait
                        first = len(broker.fetches) == 1 if not split else self.server.node == 2 and broker.fetch_nodes.count(2) == 1
                        if first:
                            time.sleep(0.3)
                        records, end = (batch(0) if first else b""), 1
                    if broker.mode == "idle-startup-error":
                        fetch_code, records = 29, b""
                    if broker.mode in SUSPENDED_STARTUP_MODES:
                        first = broker.fetch_nodes.count(self.server.node) == 1
                        if first and self.server.node == 1:
                            broker.first_fetch.set()
                            if broker.mode == "idle-multi-leader-paused":
                                assert broker.release_fetch.wait(5)
                            records = batch(value=b"x" * (256 * 1024)) if broker.mode == "idle-multi-leader-backpressure" else batch()
                        else:
                            records = batch() if first else b""
                        end = 1
                    length = len(records) + 1
                    size = uvarint(length)
                    part = pack("ihqqq", self.server.node - 1 if split else 0, fetch_code, end, end, -1) + b"\x00" + pack("i", -1) + size + records + b"\x00"
                    response = b"\x00" * 10 + b"\x02" + text(b"example") + b"\x02" + part + b"\x00\x00"
                    if connection_test:
                        parts = b""
                        for p in (0, 1):
                            code = 6 if p == 0 and len(broker.fetches) == 2 else 0
                            records = b"" if code else batch(1 if p == 0 and len(broker.fetches) > 2 else 0)
                            end = 2 if p == 0 else 1
                            parts += pack("ihqqq", p, code, end, end, -1) + b"\x00" + pack("i", -1) + text(records) + b"\x00"
                        response = b"\x00" * 10 + b"\x02" + text(b"example") + b"\x03" + parts + b"\x00\x00"
                        if broker.mode == "request-connection" and len(broker.fetches) == 2:
                            response = pack("ihi", 0, 6, 0) + b"\x01\x00"
                elif api == 8:
                    pos = 11 + struct.unpack_from(">h", req, 8)[0]
                    _, pos = string(req, pos)
                    cepoch, = struct.unpack_from(">i", req, pos)
                    broker.commits.append(time.monotonic())
                    broker.commit_epochs.append(cepoch)
                    if broker.mode.startswith("epoch-") or broker.mode in STARTUP_MODES or broker.mode == "idle-slow-offset-fetch":
                        _, pos = string(req, pos + 4)
                        _, pos = string(req, pos + 2)
                        broker.offset_epochs.append(struct.unpack_from(">iqi", req, pos + 1))
                    code = 14 if broker.mode in ("idle-unconfirmed", "bounded", "commit-bound") or (broker.mode == "follow-commit" and elapsed < 50) or (broker.mode == "idle-confirmed" and elapsed < 1.7) else 0
                    if broker.mode == "short-heartbeat-fence-commit-backoff" and len(broker.commit_epochs) == 1 and cepoch == 1:
                        broker.commit_backoff_started = True
                        code = 14
                    if broker.mode == "short-heartbeat-coord-failover" and self.server.node == 1:
                        broker.coord_node = 2
                        time.sleep(0.18)
                        code = 16
                    if code == 0:
                        broker.commit_recovered = broker.commit_recovered or time.monotonic()
                    response = b"\x00" * 4 + b"\x02" + text(b"example") + b"\x02" + pack("ih", 1 if split or broker.mode == "hints-mixed" else 0, code) + b"\x00\x00\x00"
                else:
                    raise AssertionError(api)
                payload = pack("i", corr) + tags + response
                self.wfile.write(pack("I", len(payload)) + payload)
        except (BrokenPipeError, ConnectionResetError, ssl.SSLError, OSError):
            pass


def make_tls_context(tmpdir):
    cert = os.path.join(tmpdir, "cert.pem")
    key = os.path.join(tmpdir, "key.pem")
    subprocess.run(
        [
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
            "-keyout", key, "-out", cert, "-subj", "/CN=localhost",
            "-addext", "basicConstraints=CA:TRUE",
            "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1", "-days", "1",
        ],
        check=True, capture_output=True,
    )
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(certfile=cert, keyfile=key)
    return ctx, cert


def check_suspended_startup(broker, args, env):
    paused = broker.mode == "idle-multi-leader-paused"
    with contextlib.ExitStack() as stack:
        master, slave = pty.openpty() if paused else (None, None)
        if paused:
            stack.callback(os.close, master)
            stack.callback(os.close, slave)
        consumer = stack.enter_context(subprocess.Popen(
            args, env=env, stdin=slave, stderr=slave if paused else subprocess.PIPE,
            stdout=subprocess.PIPE, text=True, start_new_session=paused,
        ))
        try:
            assert broker.first_fetch.wait(8), broker.fetch_nodes
            if paused:
                os.write(master, b"p")
                broker.release_fetch.set()
                status = b""
                deadline = time.monotonic() + 5
                while b"kite: paused" not in status:
                    assert select.select([master], [], [], max(0, deadline - time.monotonic()))[0], status
                    status += os.read(master, 4096)
                deadline = time.monotonic() + 46
                while (left := deadline - time.monotonic()) > 0:
                    assert consumer.poll() is None, status
                    if select.select([master], [], [], min(left, 1))[0]:
                        status = os.read(master, 4096)
            else:
                assert select.select([consumer.stdout], [], [], 5)[0], "no stdout from leader 1"
                time.sleep(46)
            assert broker.fetch_nodes == [1], broker.fetch_nodes
            if paused:
                assert consumer.poll() is None, status
                os.write(master, b"p")
            stdout, stderr = consumer.communicate(timeout=8)
            return subprocess.CompletedProcess(args, consumer.returncode, stdout, stderr)
        finally:
            if consumer.poll() is None:
                consumer.kill()


def check(mode):
    with contextlib.ExitStack() as stack:
        ssl_ctx = None
        extra_env = {}
        if mode.endswith("-tls"):
            tmpdir = stack.enter_context(tempfile.TemporaryDirectory())
            ssl_ctx, cert_path = make_tls_context(tmpdir)
            extra_env = {"SECURITY_PROTOCOL": "SSL", "SSL_TRUSTSTORE_LOCATION": cert_path}
        if mode == "short-heartbeat-fence-commit-backoff":
            # The fencing heartbeat (100ms) has to land inside the jittered commit backoff.
            props = os.path.join(stack.enter_context(tempfile.TemporaryDirectory()), "kite.properties")
            with open(props, "w") as f:
                f.write("retry.backoff.ms=150\n")
            extra_env = {"KAFKA_PROPERTIES": props}
        broker = stack.enter_context(Broker(mode.removesuffix("-legacy"), ssl_context=ssl_ctx))
        if mode in ("leader", "healthy", "partition-bound", "follow-partition", "reset-fair", *MULTI_LEADER_STARTUP_MODES, "short-heartbeat-coord-failover", "short-heartbeat-rediscover-alt-broker", "short-heartbeat-rediscover-silent-broker") or mode.startswith("position-"):
            broker.secondary = stack.enter_context(Broker(mode, broker))
            threading.Thread(target=broker.secondary.serve_forever, daemon=True).start()
        if mode == "position-slow-leaders":
            broker.tertiary = stack.enter_context(Broker(mode, broker))
            broker.tertiary.node = 3
            threading.Thread(target=broker.tertiary.serve_forever, daemon=True).start()
        threading.Thread(target=broker.serve_forever, daemon=True).start()
        if mode == "idle-slow-offset-fetch":
            flags = ["--idle", "100ms", "-n", "1"]
        elif mode in (*STARTUP_MODES, *SUSPENDED_STARTUP_MODES):
            flags = ["--idle", "100ms"]
        elif mode == "throttle-idle":
            flags = ["--idle", "200ms"]
        elif mode in ("reset", "reset-fail"):
            flags = ["--idle", "2m", "-n", "1"]
        elif mode == "assignment":
            flags = ["-v", "--idle", "20s", "-n", "4"]
        elif mode.startswith("position-"):
            flags = ["--idle", "2s" if mode in ("position-slow-leaders", "position-timeout") else "300ms", "-n", "3" if mode == "position-slow-leaders" else "4" if mode == "position-timeout" else "1"]
        elif "-connection" in mode:
            flags = ["--idle", "20s", "-n", "3"]
        elif mode == "healthy":
            flags = ["--idle", "20s", "-n", "2"]
        elif mode.startswith("short-heartbeat"):
            flags = ["--idle", "5s", "-n", "2"]
        elif mode.startswith("follow"):
            flags = ["--follow", "-n", "1" if mode == "follow-join" else "3" if mode == "follow-commit" else "2"]
        elif mode.startswith("idle"):
            flags = ["--idle", "1500ms"]
        elif mode in ("bounded", "commit-bound", "partition-bound", "no-join", "no-join-heartbeat"):
            flags = ["--idle", "2m"]
        else:
            flags = ["--idle", "20s", "-n", "1"]
        host = "localhost" if mode.endswith("-tls") else "127.0.0.1"
        args = [sys.argv[1], "consume", *([] if mode == "throttle-idle" or mode.endswith("-legacy") else ["-g", "g"]), *([] if mode == "position-latest" else ["-B"]), *flags, "--json", "example"]
        env = {**os.environ, "BOOTSTRAP_SERVERS": f"{host}:{broker.server_address[1]}", **extra_env}
        if mode in SUSPENDED_STARTUP_MODES:
            result = check_suspended_startup(broker, args, env)
        else:
            result = subprocess.run(args, env=env, capture_output=True, text=True, timeout=5 if mode in STARTUP_MODES else 65)
        broker.shutdown()
        if broker.secondary:
            broker.secondary.shutdown()
        if broker.tertiary:
            broker.tertiary.shutdown()
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        if mode in SUSPENDED_STARTUP_MODES:
            assert result.returncode == 0, (result.returncode, result.stderr, broker.fetch_nodes)
            assert broker.fetch_nodes[:2] == [1, 2], broker.fetch_nodes
            assert [(r["partition"], r["offset"]) for r in rows] == [(0, 0), (1, 0)]
            assert broker.commits, result.stderr
            print("PASS group recovery", mode, flush=True)
            return
        if mode == "idle-slow-offset-fetch":
            assert broker.slow_offset_fetch_done, result.stderr
            assert result.returncode == 0 and [r["offset"] for r in rows] == [0], result
            assert broker.fetches and broker.offset_epochs == [(0, 1, 0)], (broker.fetches, broker.offset_epochs)
            print("PASS group recovery", mode, flush=True)
            return
        if mode in STARTUP_MODES:
            assert all(broker.list_offsets), broker.list_offsets
            if mode == "idle-startup-error":
                assert result.returncode != 0 and not rows and not broker.commits and len(broker.fetches) == 1, result
            elif mode == "idle-empty-assignment":
                assert result.returncode == 0 and not rows and not broker.fetches and not broker.commits, result
                assert 0.09 <= broker.left - broker.joined < 1, (broker.left, broker.joined)
            else:
                partition = int(mode == "idle-multi-leader")
                assert result.returncode == 0 and [(r["partition"], r["offset"]) for r in rows] == [(partition, 0)], result
                assert broker.offset_epochs == [(partition, 1, 0)], broker.offset_epochs
                assert broker.left >= broker.commits[-1], (broker.left, broker.commits)
                if partition == 1:
                    assert set(broker.fetch_nodes[:2]) == {1, 2}, broker.fetch_nodes
            print("PASS group recovery", mode, flush=True)
            return
        if mode.startswith("epoch-"):
            expected = [] if mode == "epoch-unknown" else [(b"example", 0, 1, 0)]
            assert broker.epoch_queries == expected, (broker.epoch_queries, result.stderr)
            if mode == "epoch-divergent":
                assert result.returncode == 0 and [r["offset"] for r in rows] == [3], result.stderr
                assert broker.offset_epochs == [(0, 4, 0)], broker.offset_epochs
            else:
                assert result.returncode == 0 and [r["offset"] for r in rows] == [5], result.stderr
                assert broker.offset_epochs == [(0, 6, 0)], broker.offset_epochs
            print("PASS group recovery", mode, flush=True)
            return
        if mode == "throttle-idle":
            assert result.returncode == 0 and not rows, (result.stderr, rows)
            assert time.monotonic() - broker.started < 2, result.stderr
            print("PASS group recovery throttle-idle", flush=True)
            return
        if mode == "reset-fail":
            assert result.returncode == 1 and not rows, result.stderr
            assert "startup timed out" in result.stderr, result.stderr
            assert 44 <= time.monotonic() - broker.reset_started < 52
            print("PASS group recovery reset-fail", flush=True)
            return
        if mode in ("no-join", "no-join-heartbeat"):
            assert result.returncode == 1 and not rows and not broker.beats, result.stderr
            assert "before joining group" in result.stderr, result.stderr
            assert 35 <= time.monotonic() - broker.started < 50
            print(f"PASS group recovery {mode}", flush=True)
            return
        assert rows and all(row["value"] == "kept" for row in rows), (mode, result.stderr, rows)
        if "-connection" in mode:
            assert result.returncode == 0 and len(rows) == 3, (result.stderr, rows)
            assert sorted((r["partition"], r["offset"]) for r in rows) == [(0, 0), (0, 1), (1, 0)], rows
            assert len(set(broker.fetch_connections)) == (1 if mode.startswith("partition") else 2), broker.fetch_connections
            print(f"PASS group recovery {mode}", flush=True)
            return
        assert broker.commits, (mode, result.stderr)
        if mode.startswith("position-"):
            assert result.returncode == 0, (mode, result.stderr)
            assert broker.position_fetches == [(0, 1, 2)], broker.position_fetches
            if mode == "position-slow-leaders":
                assert sorted((r["partition"], r["offset"]) for r in rows) == [(0, 0), (1, 0), (2, 0)], rows
                assert {n for n, _, _ in broker.position_lists} == {1, 2, 3}, broker.position_lists
                assert sum(n == 1 for n, _, _ in broker.position_lists) == 1, broker.position_lists
                assert sum(n == 2 for n, _, _ in broker.position_lists) == 1, broker.position_lists
                assert max(b - a for a, b in zip(broker.beats, broker.beats[1:])) < 2, broker.beats
                assert time.monotonic() - broker.started < 12, result.stderr
                print(f"PASS group recovery {mode}", flush=True)
                return
            assert any(parts == [1, 2] for _, parts, _ in broker.position_lists), broker.position_lists
            assert all(at < broker.fetches[0] for _, _, at in broker.position_lists[:2]), broker.position_lists
            assert [r["offset"] for r in rows] == list(range(4 if mode == "position-timeout" else 1)), rows
            assert all(r["partition"] == 1 for r in rows), rows
            assert time.monotonic() - broker.started < 8, (mode, result.stderr)
            if mode == "position-timeout":
                attempts = [at for n, _, at in broker.position_lists if n == 1]
                assert len(attempts) > 1, broker.position_lists
                for a, b in zip(attempts, attempts[1:]):
                    assert any(a < at < b for at in broker.fetches), (broker.position_lists, broker.fetches)
            print(f"PASS group recovery {mode}", flush=True)
            return
        if mode == "assignment":
            assert result.returncode == 0 and len(rows) == 4, (result.stderr, rows)
            assert sorted((r["partition"], r["offset"]) for r in rows) == [(0, 0), (0, 1), (1, 0), (3, 0)], rows
            assert broker.revoked_released, result.stderr
            for partition, offset, delivered in broker.partition_deliveries:
                if partition == 3 or (partition == 0 and offset == 1):
                    assert delivered - broker.assignment_changed < 8, broker.partition_deliveries
                if partition == 1:
                    assert delivered - broker.assignment_changed >= 8, broker.partition_deliveries
            assert max(b - a for a, b in zip(broker.beats, broker.beats[1:])) < 2, broker.beats
            print("PASS group recovery assignment", flush=True)
            return
        if mode == "partition-bound":
            assert result.returncode == 1 and "startup timed out" in result.stderr, result.stderr
            assert len(rows) == 1 and broker.fetch_nodes.count(2) > 10, (rows, broker.fetch_nodes)
            assert 44 <= time.monotonic() - broker.started < 52
            print("PASS group recovery partition-bound", flush=True)
            return
        if mode in ("idle-unconfirmed", "bounded", "commit-bound"):
            assert result.returncode == 1, (mode, result.stderr)
            assert "final commit failed" in result.stderr and "next run may replay records" in result.stderr, result.stderr
            if mode in ("bounded", "commit-bound"):
                assert 44 <= time.monotonic() - broker.delivered < 52
            if mode == "commit-bound":
                assert len(broker.commits) > 10 and len(broker.beats) > 30
        else:
            assert result.returncode == 0, (mode, result.stderr)
        if mode == "follow-join":
            assert len(rows) == 1 and time.monotonic() - broker.started >= 50, rows
            assert result.stderr.count("recovery ongoing") >= 2, result.stderr
        elif mode.startswith("follow"):
            origin = broker.started if mode == "follow-partition" else broker.delivered
            assert len(rows) == (3 if mode == "follow-commit" else 2) and time.monotonic() - origin >= 50, (mode, rows)
            assert result.stderr.count("recovery ongoing") >= 2, result.stderr
            if mode == "follow-coordinator":
                assert broker.fenced and broker.epochs.count(0) >= 2, broker.epochs
            elif mode == "follow-partition":
                assert [row["partition"] for row in rows] == [1, 0], rows
            elif mode == "follow-commit":
                assert [row["offset"] for row in rows] == [0, 1, 2], rows
                assert len(broker.fetches) == 3 and broker.fetches[1] >= broker.commit_recovered, broker.fetches
                assert len(broker.commits) > 10 and len(broker.beats) > 30, (broker.commits, broker.beats)
                assert max(b - a for a, b in zip(broker.beats, broker.beats[1:])) < 2, broker.beats
            else:
                assert [row["offset"] for row in rows] == [0, 1], rows
        elif mode == "idle-confirmed":
            assert any(t - broker.delivered >= 1.7 for t in broker.commits), broker.commits
        elif mode == "leader":
            assert broker.fetch_nodes == [1, 2], broker.fetch_nodes
        elif mode == "healthy":
            assert broker.fetch_old_fault and broker.fetch_nodes.count(2) == 2, broker.fetch_nodes
            assert len(rows) == 2 and all(row["partition"] == 1 for row in rows), rows
        elif mode.startswith("short-heartbeat"):
            assert [row["offset"] for row in rows] == [0, 1], rows
            assert time.monotonic() - broker.started < (4 if mode in ("short-heartbeat-1000ms-slow", "short-heartbeat-slow-350ms") else 3), result.stderr
            if mode in ("short-heartbeat", "short-heartbeat-session", "short-heartbeat-session-slow-leader", "short-heartbeat-lost-reply", "short-heartbeat-lost-reply-tls", "short-heartbeat-lost-reply-below-min", "short-heartbeat-lost-reply-after-slow", "short-heartbeat-fragmented-reply", "short-heartbeat-slow-metadata", "short-heartbeat-revoke-during-fetch", "short-heartbeat-slow-125ms-revoke"):
                assert len(broker.beats) >= 5 if mode == "short-heartbeat-lost-reply-after-slow" else len(broker.beats) >= 4 if mode in ("short-heartbeat-lost-reply", "short-heartbeat-lost-reply-tls", "short-heartbeat-lost-reply-below-min", "short-heartbeat-fragmented-reply") else len(broker.beats) >= 3, broker.beats
            if mode == "short-heartbeat":
                assert max(b - a for a, b in zip(broker.beats, broker.beats[1:])) < 0.3, broker.beats
            if mode in ("short-heartbeat-session", "short-heartbeat-session-slow-leader", "short-heartbeat-slow-metadata", "short-heartbeat-revoke-during-fetch", "short-heartbeat-slow-offset-fetch"):
                assert not broker.fenced, broker.beats
                assert max(b - a for a, b in zip(broker.beats, broker.beats[1:])) < 0.15, broker.beats
            if mode in ("short-heartbeat-lost-reply", "short-heartbeat-fragmented-reply"):
                assert not broker.fenced, broker.beats
                assert max(b - a for a, b in zip(broker.beats, broker.beats[1:])) < 0.25, broker.beats
            if mode == "short-heartbeat-lost-reply-tls":
                assert not broker.fenced, broker.beats
                assert max(b - a for a, b in zip(broker.beats, broker.beats[1:])) < 0.30, broker.beats
            if mode in ("short-heartbeat-lost-reply-below-min", "short-heartbeat-lost-reply-after-slow"):
                assert broker.fenced, broker.beats
            if mode in ("short-heartbeat-slow-107ms", "short-heartbeat-slow-125ms", "short-heartbeat-slow-130ms", "short-heartbeat-slow-350ms"):
                assert not broker.fenced, broker.beats
            if mode == "short-heartbeat-fence-during-fetch":
                assert broker.fenced and 1 not in broker.commit_epochs, broker.commit_epochs
            if mode == "short-heartbeat-fence-commit-backoff":
                assert broker.fenced and broker.commit_epochs.count(1) == 1, broker.commit_epochs
            if mode in ("short-heartbeat-revoke-during-fetch", "short-heartbeat-slow-125ms-revoke"):
                assert not broker.fenced, broker.beats
                assert broker.revoked and broker.reassigned and 1 in broker.commit_epochs, (broker.revoked, broker.reassigned, broker.commit_epochs)
            if mode == "short-heartbeat-coord-failover":
                assert broker.coord_node == 2 and len(broker.broker2_beat_conns) == 1 and broker.coord_discoveries == 2, (broker.coord_node, len(broker.broker2_beat_conns), broker.coord_discoveries)
            if mode in ("short-heartbeat-rediscover-alt-broker", "short-heartbeat-rediscover-silent-broker"):
                assert broker.coord_node == 2 and len(broker.broker2_beat_conns) >= 1 and broker.coord_discoveries >= 2, (broker.coord_node, len(broker.broker2_beat_conns), broker.coord_discoveries)
            if mode == "short-heartbeat-metadata-fallback-socket":
                assert broker.meta_dropped and broker.slow_meta_done and broker.coord_discoveries >= 2, (broker.meta_dropped, broker.slow_meta_done, broker.coord_discoveries)
        elif mode == "reset":
            assert time.monotonic() - broker.reset_started >= 40
            assert len(broker.reset_fetches) > 400, len(broker.reset_fetches)
            assert "recovery ongoing" not in result.stderr, result.stderr
        elif mode == "reset-fair":
            assert broker.fetch_nodes == [1, 2], broker.fetch_nodes
            assert rows[0]["partition"] == 1, rows
        elif mode in ("adoption", "metadata", "offsets"):
            assert len(broker.beats) >= 8, (mode, broker.beats)
            assert max(b - a for a, b in zip(broker.beats, broker.beats[1:])) < 2, (mode, broker.beats)
            assert broker.epochs[0] == 0 and all(e == 1 for e in broker.epochs[1:]), broker.epochs
        print(f"PASS group recovery {mode}", flush=True)


def check_hints():
    preview = "kite consume -o start -n 10 --idle 3s example"
    describe = "kite group describe g"
    transaction = "open transactions are hiding records"
    replay = "use -o start to read"
    stable = "waiting for a transactional commit"
    for kind, flags, live, expected, forbidden, fetches in [
        ("saved", [], False, ["resumed at its saved offsets", describe, preview], [replay, transaction], {(0, 1)}),
        ("saved", ["-B"], True, ["(saved offsets)", describe, preview], ["from the beginning", transaction], {(0, 1)}),
        ("saved", ["--group=@stage"], False, ["resumed at its saved offsets", preview], ["kite group describe"], {(0, 1)}),
        ("saved", ["--group=--help"], False, ["resumed at its saved offsets", preview], ["kite group describe"], {(0, 1)}),
        ("reset", ["-B"], True, ["(offsets reset)", "restarted from the beginning"], ["resumed at saved group offsets", "(saved offsets)", describe, "no saved group offsets", transaction], {(0, 5), (0, 0)}),
        ("fresh", [], False, ["started at latest", preview], [replay, transaction], {(0, 0)}),
        ("fresh", ["-B"], True, ["(fresh: beginning)"], [replay, preview, transaction], {(0, 0)}),
        ("mixed", [], True, ["(saved + end)", preview], [replay, transaction], {(0, 1), (1, 0)}),
        ("empty", ["-B"], True, ["no partitions assigned"], ["from the beginning", replay, preview, transaction], set()),
        ("unstable", ["--read-uncommitted"], True, ["(unstable offsets)", stable], [replay, preview, transaction], set()),
        ("hidden", ["-B"], False, [transaction, preview], [replay, stable, "--read-uncommitted"], {(0, 1)}),
        ("hidden", ["--read-uncommitted"], False, [f"{preview} --read-uncommitted"], [transaction, stable, f"{describe} --read-uncommitted"], {(0, 1)}),
        ("saved", ["-q"], False, [], [preview, describe, "record(s) consumed"], {(0, 1)}),
    ]:
        with Broker(f"hints-{kind}") as broker:
            threading.Thread(target=broker.serve_forever, daemon=True).start()
            try:
                args = [sys.argv[1], "consume", "-g", "g", "--idle", "250ms", *flags, "example"]
                env = {**os.environ, "BOOTSTRAP_SERVERS": f"127.0.0.1:{broker.server_address[1]}", "NO_COLOR": "1"}
                if kind == "saved" and not flags:
                    bootstrap = env["BOOTSTRAP_SERVERS"]
                    env["BOOTSTRAP_SERVERS"] = "127.0.0.1:1"
                    args.extend(["--bootstrap", bootstrap])
                    expected = [s if s not in (describe, preview) else f"{s} --bootstrap {bootstrap}" for s in expected]
                if live:
                    master, slave = pty.openpty()
                    try:
                        termios.tcsetwinsize(slave, (24, 80))
                        if kind == "unstable":
                            with subprocess.Popen(args, env=env, stdout=subprocess.PIPE, stderr=slave, text=True) as consumer:
                                try:
                                    assert broker.unstable_offset_requested.wait(5)
                                    time.sleep(0.3)
                                    assert consumer.poll() is None
                                    consumer.send_signal(signal.SIGINT)
                                    stdout, _ = consumer.communicate(timeout=5)
                                    result = subprocess.CompletedProcess(args, consumer.returncode, stdout)
                                finally:
                                    if consumer.poll() is None:
                                        consumer.kill()
                        else:
                            result = subprocess.run(args, env=env, stdout=subprocess.PIPE, stderr=slave, text=True, timeout=5)
                        output = os.read(master, 4096).decode()
                    finally:
                        os.close(slave)
                        os.close(master)
                else:
                    result = subprocess.run(args, env=env, capture_output=True, text=True, timeout=5)
                    output = result.stderr
                assert result.returncode == (130 if kind == "unstable" else 0) and not result.stdout, (args, result.returncode, output)
                assert all(s in output for s in expected), (args, expected, output)
                assert not any(s in output for s in forbidden), (args, forbidden, output)
                assert set(broker.fetches) == fetches, (args, broker.fetches)
                assert bool(broker.commits) == (kind in ("fresh", "mixed", "reset")), (args, broker.commits)
            finally:
                broker.shutdown()
    print("PASS empty group read hints: saved, reset, fresh, mixed, empty, unstable, hidden, and quiet", flush=True)


if not sys.argv[2:] or sys.argv[2:] == ["hints"]:
    check_hints()
if sys.argv[2:] == ["hints"]:
    sys.exit(0)

if len(sys.argv) == 2:
    check("idle-slow-offset-fetch")
    for mode in STARTUP_MODES:
        check(mode)

with concurrent.futures.ThreadPoolExecutor() as pool:
    suspended_startups = [pool.submit(check, mode) for mode in SUSPENDED_STARTUP_MODES] if len(sys.argv) == 2 else []
    list(pool.map(check, sys.argv[2:] or ("epoch-divergent", "epoch-resume", "epoch-unknown", "position-slow-leaders", "position-backlog", "position-latest", "position-timeout", "partition-connection", "partition-connection-legacy", "request-connection", "transport-connection", "assignment", "leader", "healthy", "short-heartbeat", "short-heartbeat-slow-coordinator", "short-heartbeat-slow-107ms", "short-heartbeat-slow-125ms", "short-heartbeat-slow-130ms", "short-heartbeat-slow-350ms", "short-heartbeat-slow-125ms-revoke", "short-heartbeat-slow-leader", "short-heartbeat-session", "short-heartbeat-session-slow-leader", "short-heartbeat-lost-reply", "short-heartbeat-lost-reply-tls", "short-heartbeat-lost-reply-below-min", "short-heartbeat-lost-reply-after-slow", "short-heartbeat-fragmented-reply", "short-heartbeat-1000ms-slow", "short-heartbeat-fence-during-fetch", "short-heartbeat-fence-commit-backoff", "short-heartbeat-revoke-during-fetch", "short-heartbeat-coord-failover", "short-heartbeat-rediscover-alt-broker", "short-heartbeat-rediscover-silent-broker", "short-heartbeat-slow-metadata", "short-heartbeat-metadata-fallback-socket", "short-heartbeat-slow-offset-fetch", "short-heartbeat-1ms", "short-heartbeat-2ms", "partition-bound", "reset", "reset-fail", "reset-fair", "throttle-idle", "adoption", "metadata", "offsets", "idle-confirmed", "idle-unconfirmed", "bounded", "commit-bound", "follow-commit", "follow-fetch", "follow-partition", "follow-coordinator", "no-join", "no-join-heartbeat", "follow-join")))
    for startup in suspended_startups:
        startup.result()
