# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Relay one Search benchmark server's diagnostic records from EC2 to CloudWatch Logs."""

import argparse
import json
import re
import signal
import subprocess
import tempfile
import time
from pathlib import Path

import boto3
from host import classify
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

GROUP = "/redis-benchmarks/diagnostics/cluster-02-shard-1"
PREFIX = "RSBENCH_DIAG "
POLL_SECONDS = 10


def discover(ec2, run_id, sha, started):
    suffix = f"x86_64-oss-cluster-02-primaries-search-m1-r{run_id}-{sha}-DB-1"
    filters = [
        {"Name": "tag:Name", "Values": ["*" + suffix]},
        {"Name": "tag:github_sha", "Values": [sha]},
        {"Name": "tag:github_org", "Values": ["RediSearch"]},
        {"Name": "tag:github_repo", "Values": ["RediSearch"]},
        {"Name": "instance-state-name", "Values": ["running"]},
    ]
    hosts = [host for reservation in ec2.describe_instances(Filters=filters)["Reservations"]
             for host in reservation["Instances"] if host["LaunchTime"].timestamp() >= started]
    if len(hosts) > 1:
        raise ValueError("Multiple EC2 servers match this shard and run")
    return next(iter(hosts), None)


def install(host, console, key, work, instance_connect):
    # The cloud-init block comes via the authenticated EC2 API. A network key scan
    # would trust whoever answered the connection before we presented the CI key.
    keys = re.search(r"(?ms)^-----BEGIN SSH HOST KEY KEYS-----\s*(.*?)^-----END SSH HOST KEY KEYS-----", console)
    public = keys and re.search(r"(?m)^ssh-ed25519 ([A-Za-z0-9+/=]+) ", keys[1])
    if not public or not key.exists() or not host.get("PublicIpAddress"):
        return False
    ident = host["InstanceId"]
    known = work / "known_hosts"
    known.write_text(f"{ident} ssh-ed25519 {public[1]}\n")
    if instance_connect:
        response = instance_connect.send_ssh_public_key(
            InstanceId=ident, AvailabilityZone=host["Placement"]["AvailabilityZone"],
            InstanceOSUser="ubuntu", SSHPublicKey=key.with_suffix(".pub").read_text().strip())
        if not response["Success"]:
            return False
    # redisbench-admin saves the CI key with mode 0644. Paramiko accepts it, but
    # OpenSSH ignores a private key that other users can read.
    identity = work / "identity"
    identity.write_bytes(key.read_bytes())
    identity.chmod(0o600)
    # The Ubuntu user owns the helper. systemd opens the serial device and runs
    # Python as ubuntu; installing the helper grants it no root privileges.
    command = """
set -eu
umask 077
script=$(mktemp "$HOME/benchmark-diag.XXXXXXXX.py")
cat > "$script"
if ! sudo -n systemctl is-active --quiet redisearch-benchmark-diagnostic.service; then
    sudo -n systemd-run --unit=redisearch-benchmark-diagnostic --collect \
        --property=User=ubuntu --property=NoNewPrivileges=yes \
        --property=Restart=on-failure --property=RestartSec=10s \
        --property=StartLimitIntervalSec=5min --property=StartLimitBurst=4 \
        --property=StandardOutput=append:/dev/ttyS0 /usr/bin/python3 -u "$script"
fi
"""
    subprocess.run(["ssh", "-F", "/dev/null", "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes",
                    "-o", "StrictHostKeyChecking=yes", "-o", f"HostKeyAlias={ident}",
                    "-o", "HostKeyAlgorithms=ssh-ed25519", "-o", f"UserKnownHostsFile={known}",
                    "-o", "GlobalKnownHostsFile=/dev/null", "-o", "ConnectTimeout=7",
                    "-i", str(identity), "ubuntu@" + host["PublicIpAddress"], command],
                   input=Path(__file__).with_name("host.py").read_bytes(), check=True, timeout=25)
    return True


# A panic can reach the EC2 serial console after journald and the observer stop.
# printk normally supplies monotonic seconds since boot, not a UTC timestamp.
PRINTK = re.compile(r"^(?:<[0-7]>)?\[\s*(\d{1,12}(?:\.\d{1,9})?)\]\s*(?:\[\s*[TC]\d+\]\s*)?(.*)$")


def diagnostic_event(line, observed_ms):
    if line.startswith(PREFIX):
        message = line[len(PREFIX):]
        try:
            record = json.loads(message)
            event_id = (record["ts"], record["seq"])
            if (not all(type(x) is int for x in event_id)
                    or record["source"] not in ("sshd", "kernel", "redis")
                    or not isinstance(record["message"], str)):
                return None
        except (ValueError, KeyError, TypeError):
            return None
        source, text = record["source"], record["message"]
        coverage = None
        if source in ("sshd", "kernel") and (record.get("kind") == "event" or
                text == "journal readable; observed a current-boot record"):
            coverage = source
        if source == "redis":
            for port in ("20000", "20001"):
                if text.startswith(f"port={port} "):
                    coverage = f"redis:{port}"
        return event_id, {"timestamp": record["ts"], "message": message}, coverage

    match = PRINTK.match(line)
    text = match[2] if match else line
    if text.startswith("Kernel panic - not syncing:"):
        label = "kernel panic"
    elif match:
        label = classify("kernel", text)
    else:
        return None
    if label is None:
        return None
    record = {"source": "kernel", "kind": "event", "message": label,
              "via": "ec2-console", "observed_ts": observed_ms}
    if match:
        record["kernel_uptime_seconds"] = match[1]
    return ("console", line), {"timestamp": observed_ms, "message": json.dumps(record)}, "kernel"


def publish(logs, stream, console, previous, coverage):
    # GetConsoleOutput returns overlapping snapshots capped at 64 KiB. Track all
    # handled IDs, including rejected ones, but confirm coverage only on acceptance.
    current = set()
    pending = []
    observed_ms = time.time_ns() // 1_000_000
    for line in console.splitlines():
        event = diagnostic_event(line, observed_ms)
        if event is None:
            continue
        event_id, payload, source = event
        if event_id not in current and event_id not in previous:
            pending.append((payload, source))
        current.add(event_id)
    if pending:
        pending.sort(key=lambda event: event[0]["timestamp"])
        result = logs.put_log_events(logGroupName=GROUP, logStreamName=stream,
                                     logEvents=[payload for payload, _ in pending])
        rejected = result.get("rejectedLogEventsInfo", {})
        first = max(rejected.get("tooOldLogEventEndIndex", 0), rejected.get("expiredLogEventEndIndex", -1) + 1)
        last = rejected.get("tooNewLogEventStartIndex", len(pending))
        accepted = pending[first:last]
        coverage.update(source for _, source in accepted if source)
        if rejected:
            print(f"::warning::Partial CloudWatch diagnostic batch; rejection indexes: {rejected}", flush=True)
        if accepted and not previous:
            print(f"Published diagnostic records to {GROUP} / {stream}", flush=True)
    return current


def collect(args, work):
    config = Config(connect_timeout=5, read_timeout=10, retries={"total_max_attempts": 2})
    ec2 = boto3.client("ec2", config=config)
    logs = boto3.client("logs", config=config)
    eic = None
    key = Path("/tmp/benchmarks.redislabs.pem")  # Created by redisbench-admin run-remote.
    if args.instance_connect:
        key = work / "diagnostic"
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)], check=True)
        eic = boto3.client("ec2-instance-connect", config=config)
    host = None
    stream = None
    installed = False
    previous = set()
    coverage = set()
    deadline = None

    def finish(signum, frame):
        nonlocal deadline
        # EC2 can publish a final console snapshot after Terraform tears down the server.
        deadline = time.monotonic() + (60 if host else 0)

    signal.signal(signal.SIGTERM, finish)
    signal.signal(signal.SIGINT, finish)
    while deadline is None or time.monotonic() < deadline:
        try:
            host = host or discover(ec2, args.run_id, args.sha, args.started)
            if host:
                ident = host["InstanceId"]
                console = ec2.get_console_output(InstanceId=ident, Latest=True).get("Output") or ""
                if not installed and deadline is None:
                    try:
                        installed = install(host, console, key, work, eic)
                    except (ClientError, BotoCoreError, subprocess.SubprocessError, OSError) as error:
                        print(f"Benchmark observer installation retry: {error}", flush=True)
                if not stream:
                    try:
                        logs.create_log_stream(logGroupName=GROUP, logStreamName=ident)
                    except logs.exceptions.ResourceAlreadyExistsException:
                        pass
                    stream = ident
                    print(f"Watching benchmark server {ident}", flush=True)
                previous = publish(logs, stream, console, previous, coverage)
        except (ClientError, BotoCoreError, subprocess.SubprocessError, OSError) as error:
            print(f"Benchmark diagnostic retry: {error}", flush=True)
        time.sleep(POLL_SECONDS)
    missing = {"sshd", "kernel", "redis:20000", "redis:20001"} - coverage
    if missing:
        print("::warning::Missing confirmed CloudWatch coverage for " + ", ".join(sorted(missing)), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", type=int, required=True)
    parser.add_argument("--sha", required=True)
    parser.add_argument("--started", type=float, default=time.time() - 5,
                        help="Earliest eligible EC2 launch, in epoch seconds. Set to the job start when attaching late.")
    parser.add_argument("--instance-connect", action="store_true", help="Use a temporary EC2 Instance Connect key.")
    args = parser.parse_args()
    if not re.fullmatch("[0-9a-f]{40}", args.sha):
        parser.error("Expected a full Git commit SHA")
    with tempfile.TemporaryDirectory() as directory:
        collect(args, Path(directory))
