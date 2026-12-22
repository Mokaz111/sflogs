"""Linux-only, local VictoriaLogs reference run. Invoke from the workspace root."""

import argparse
import contextlib
import http.client
import json
import math
import os
from pathlib import Path
import resource
import socket
import subprocess
import tempfile
import time
import urllib.parse


def request(port, path, body=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        conn.request("GET" if body is None else "POST", path, body,
                     {"Content-Type": "application/stream+json"})
        response = conn.getresponse()
        data = response.read()
        if not 200 <= response.status < 300:
            raise RuntimeError(response.status, data)
        return data
    finally:
        conn.close()


@contextlib.contextmanager
def instance(binary, root):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    args = [binary, f"-storageDataPath={root}", f"-httpListenAddr=127.0.0.1:{port}",
            "-retentionPeriod=3650d", "-futureRetention=3650d", "-loggerLevel=ERROR"]
    # Each sample owns a disposable child. Graceful exit flushes the last part.
    with subprocess.Popen(args) as process:
        try:
            for _ in range(500):
                if process.poll() is not None:
                    raise RuntimeError("VictoriaLogs failed to start")
                try:
                    request(port, "/health")
                    break
                except ConnectionRefusedError:
                    time.sleep(0.01)
            else:
                raise TimeoutError("VictoriaLogs startup")
            yield port, Path("/proc") / str(process.pid)
        finally:
            process.terminate()
            if process.wait(timeout=30) != 0:
                raise RuntimeError("unclean VictoriaLogs shutdown")


def counter(proc, name, key):
    for line in (proc / name).read_text().splitlines():
        if line.startswith(key + ":"):
            return int(line.split()[1])
    raise RuntimeError(f"missing {key}")


def percentiles(samples):
    return [round(sorted(samples)[math.ceil(len(samples)*p) - 1], 3)
            for p in (0.50, 0.95, 0.99)]


def measure(args, case, root):
    payload = subprocess.check_output([args.generator, case, str(args.rows), "42"])
    lines = payload.splitlines(keepends=True)
    if len(lines) != args.rows:
        raise ValueError("generator row count")
    batches = [b"".join(lines[i:i+4096]) for i in range(0, len(lines), 4096)]
    initial = resource.getrusage(resource.RUSAGE_CHILDREN).ru_oublock
    with instance(args.binary, root) as (port, proc):
        start = time.perf_counter()
        for batch in batches:
            request(port, "/insert/jsonline?_stream_fields=app,host&_time_field=_time&_msg_field=_msg", batch)
        elapsed = time.perf_counter() - start
        request(port, "/internal/force_flush", b"")
        count = request(port, "/select/logsql/query?" + urllib.parse.urlencode(
            {"query": "* | stats count() as hits"}))
        if int(json.loads(count)["hits"]) != args.rows:
            raise RuntimeError("row count mismatch", count)
        rss = counter(proc, "status", "VmHWM")
    # Linux ru_oublock counts 512-byte sectors, including shutdown writes.
    written = (resource.getrusage(resource.RUSAGE_CHILDREN).ru_oublock - initial) * 512

    components = {}
    for file in root.rglob("*"):
        if not file.is_file():
            continue
        if "indexdb" in file.parts:
            component = "indexdb"
        elif "values" in file.name:
            component = "values"
        elif "bloom" in file.name:
            component = "bloom"
        elif "timestamps" in file.name:
            component = "ts"
        else:
            component = "other"
        components[component] = components.get(component, 0) + file.stat().st_size
    disk = sum(components.values())
    query = "/select/logsql/query?" + urllib.parse.urlencode(
        {"query": '{app="checkout"} | fields _time, _msg'})
    latency = {"cold": [], "hot": []}
    reads = {"cold": [], "hot": []}
    for _ in range(args.samples):
        # Evict only this fixture's files, never drop global machine caches.
        for file in root.rglob("*"):
            if file.is_file():
                with file.open("rb") as handle:
                    os.fsync(handle.fileno())
                    os.posix_fadvise(handle.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        with instance(args.binary, root) as (port, proc):
            for kind in ("cold", "hot"):
                before = counter(proc, "io", "read_bytes")
                start = time.perf_counter()
                data = request(port, query)
                latency[kind].append(1000 * (time.perf_counter() - start))
                reads[kind].append(counter(proc, "io", "read_bytes") - before)
                if data.count(b"\n") != (args.rows+3)//4:
                    raise RuntimeError("query row count mismatch")
            rss = max(rss, counter(proc, "status", "VmHWM"))
    return dict(case=case, rows=args.rows, raw=len(payload), disk=disk, components=components,
                ratio=round(len(payload)/disk, 2), mb_s=round(len(payload)/elapsed/1e6, 2),
                rows_s=round(args.rows/elapsed), write_over_disk=round(written/disk, 2),
                rss_kib=rss, samples=args.samples,
                ms={k: percentiles(v) for k, v in latency.items()},
                physical_read_bytes={k: percentiles(v) for k, v in reads.items()})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("--generator", default="target/release/sf-bench")
    parser.add_argument("--rows", type=int, default=65536)
    parser.add_argument("--samples", type=int, default=100)
    options = parser.parse_args()
    if options.samples < 1 or options.rows < 1:
        parser.error("rows and samples must be positive")
    for name in ("k8s", "nginx", "errors", "traces", "bursts", "entropy"):
        with tempfile.TemporaryDirectory() as directory:
            print(json.dumps(measure(options, name, Path(directory))), flush=True)
