# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Project two-primary benchmark diagnostics onto EC2 serial output."""
import collections
import datetime
import json
import os
import re
import stat
import subprocess
import threading
import time

PREFIX = "RSBENCH_DIAG "
DIR = re.compile(r"[a-z]{20}")
FILE = re.compile(r"[A-Za-z0-9_.-]+_\d{4}(?:-\d{2}){5}-cluster-node-port-(20000|20001)\.log")
HEADER = re.compile(r"^(\d{1,10}):[A-Z] (\d{1,2} [A-Za-z]{3} \d{4} \d\d:\d\d:\d\d\.\d{3}) [.#*\-] (.*)")
OPEN_DIR = os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY
LOCK = threading.Lock()
sequence = 0
recent = collections.defaultdict(collections.deque)

# Only these labels and validated numeric fields reach the console. Many raw
# messages can contain user-controlled names, arguments, keys or crash dumps.
RULES = {
    "sshd": [
        (r"MaxStartups|drop connection .* (past|at) MaxStartups", "MaxStartups throttling"),
        (r"no more sessions|session open refused", "session limit"),
        (r"resource temporarily unavailable|fork:|fork of unprivileged child failed|cannot allocate memory", "resource exhaustion"),
        (r"broken pipe", "broken pipe"),
        (r"timed? out|timeout", "connection timeout"),
        (r"refused|administratively prohibited|connect failed", "connection refused"),
        (r"unable to negotiate|kex_exchange_identification|banner exchange", "handshake error"),
        (r"(?:disconnect|connection closed|connection reset).*\[preauth\]", "pre-authentication disconnect"),
        (r"connection reset", "connection reset"),
        (r"^Received disconnect|^Disconnected from|^Connection closed by|^Connection from .* closed", "peer disconnected"),
        (r"^Accepted (publickey|password|keyboard-interactive)", "authentication accepted"),
        (r"^Failed (publickey|password|keyboard-interactive)", "authentication failed"),
        (r"session opened", "session opened"), (r"session closed", "session closed"),
        (r"^Server listening", "server listening"), (r"^Received signal", "server received signal"),
    ],
    "kernel": [
        (r"oom.kill|out of memory|killed process|oom_reaper", "out of memory"),
        (r"segfault|general protection fault", "process fault"),
        (r"soft lockup|hard lockup|blocked for more than|rcu.*stall", "CPU or task stall"),
        (r"I/O error|EXT4-fs error|nvme.*timeout", "storage error"),
        (r"NETDEV WATCHDOG|transmit queue.*timed out", "network device timeout"),
        (r"nf_conntrack.*table full", "connection tracking exhausted"),
        (r"possible SYN flooding|TCP:.*(memory|overflow)", "TCP resource pressure"),
        (r"link (is )?(up|down)", "network link transition"),
        (r"kernel panic|BUG:|Oops:", "kernel fault"),
    ],
    "redis": [
        (r"Redis is starting|Server initialized", "server starting"),
        (r"Ready to accept connections", "ready to accept connections"),
        (r"Cluster state changed: ok", "cluster state ok"),
        (r"Cluster state changed: fail", "cluster state fail"),
        (r"Received SIG(TERM|INT)|User requested shutdown|ready to exit|shutdown as soon as possible", "shutdown"),
        (r"crashed by signal|REDIS BUG REPORT START|ASSERTION FAILED|Guru Meditation|PANIC:", "crash or assertion"),
        (r"out of memory|can't allocate|cannot allocate", "allocation failed"),
        (r"failed listening|could not create server TCP listening socket|address already in use", "listener failed"),
        (r"short read|fatal error loading|wrong signature trying to load DB", "database load failed"),
        (r"Marking node .* as failing|FAIL message received", "cluster peer failure"),
    ],
}
RULES = {src: [(re.compile(pat, re.I), label) for pat, label in rows] for src, rows in RULES.items()}


def emit(source, message, *, kind="event", ts=None, category=None):
    global sequence
    with LOCK:
        if category:
            # Per-category limits keep normal session churn from hiding faults.
            window = recent[(source, category)]
            now = time.monotonic()
            while window and window[0] < now - 30:
                window.popleft()
            if len(window) >= 4:
                return
            window.append(now)
        sequence += 1
        record = dict(ts=ts if ts is not None else time.time_ns() // 1_000_000,
                      source=source, message=message, kind=kind, seq=sequence)
        print(PREFIX + json.dumps(record, separators=(",", ":")), flush=True)


def classify(source, message):
    return next((label for pattern, label in RULES[source] if pattern.search(message)), None)


def journal(source):
    match = ["_TRANSPORT=kernel"] if source == "kernel" else [
        "SYSLOG_IDENTIFIER=sshd", "SYSLOG_IDENTIFIER=sshd-session"]
    command = ["journalctl", "-q", "-b", "-f", "-n", "120", "-o", "json",
               "--output-fields=MESSAGE,PRIORITY", *match]
    while True:
        with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as proc:
            emit(source, "journal follower started; awaiting records", kind="health")
            observed = False
            for line in proc.stdout:
                try:
                    row = json.loads(line)
                    message = row["MESSAGE"]
                    ts = int(row["__REALTIME_TIMESTAMP"]) // 1000
                    if not isinstance(message, str):
                        continue
                except (KeyError, TypeError, ValueError):
                    continue
                if not observed:
                    emit(source, "journal readable; observed a current-boot record", kind="health")
                    observed = True
                label = classify(source, message)
                priority = str(row.get("PRIORITY", ""))
                if not label and source == "kernel" and priority in {"0", "1", "2", "3", "4"}:
                    label = "unclassified kernel warning or error"
                if label:
                    detail = ""
                    if source == "kernel" and priority in "01234567" and len(priority) == 1:
                        detail = " priority=" + priority
                    if source == "kernel" and label == "out of memory":
                        victim = re.search(r"Killed process (\d{1,10}) \(([^)]{1,32})\)", message, re.I)
                        if victim:
                            process = victim[2] if victim[2] in {"redis-server", "sshd", "sshd-session"} else "other"
                            detail += f" victim={process} pid={victim[1]}"
                    emit(source, label + detail, ts=ts, category=(label, "victim" if " victim=" in detail else "general"))
        emit(source, "journal follower exited; retrying", kind="health", category="restart")
        time.sleep(5)


def redis_line(line, port):
    text = line.decode("utf8", errors="replace")
    match = HEADER.match(text)
    if match:
        pid, stamp, body = match.groups()
        try:
            ts = int(datetime.datetime.strptime(stamp, "%d %b %Y %H:%M:%S.%f").timestamp() * 1000)
        except ValueError:
            return
    else:
        signal = re.match(r"^(\d{1,10}):signal-handler \((\d{9,11})\) (Received SIG(?:TERM|INT).*)", text)
        if not signal:
            return
        pid, timestamp, body = signal.groups()
        ts = int(timestamp) * 1000
    label = classify("redis", body)
    if label:
        emit("redis", f"port={port} pid={pid} {label}", ts=ts, category=(port, label))


def scan(root, cursors):
    live = set()
    for directory in os.listdir(root):
        if not DIR.fullmatch(directory):
            continue
        try:
            subdir = os.open(directory, OPEN_DIR, dir_fd=root)
        except OSError:
            continue
        try:
            if os.fstat(subdir).st_uid != os.geteuid():
                continue
            for name in os.listdir(subdir):
                match = FILE.fullmatch(name)
                if not match:
                    continue
                try:
                    fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=subdir)
                except OSError:
                    continue
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1:
                    os.close(fd)
                    continue
                with os.fdopen(fd, "rb") as stream:
                    port = match.group(1)
                    key = (directory, name, info.st_dev, info.st_ino)
                    live.add(key)
                    if key not in cursors:
                        emit("redis", f"port={port} log attached", kind="health", category=(port, "attach"))
                    offset, partial = cursors.get(key, (0, b""))
                    if offset > info.st_size:
                        offset, partial = 0, b""
                    stream.seek(offset)
                    data = partial + stream.read(131072)
                    lines = data.split(b"\n")
                    for line in lines[:-1]:
                        if len(line) <= 4096:
                            redis_line(line, port)
                    cursors[key] = (stream.tell(), lines[-1][-4096:])
        except OSError:
            pass  # The harness can remove a benchmark directory between polls.
        finally:
            os.close(subdir)
    for key in cursors.keys() - live:
        del cursors[key]


if __name__ == "__main__":
    for source in ("sshd", "kernel"):
        threading.Thread(target=journal, args=(source,), daemon=True).start()
    emit("redis", "watching benchmark logs for ports 20000 and 20001", kind="health")
    root = os.open("/tmp", OPEN_DIR)
    cursors = {}
    while True:
        scan(root, cursors)
        time.sleep(1)
