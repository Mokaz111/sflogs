"""M2 process-crash gate. Run python3 benches/crash.py after a release build."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import http.client
import json
from pathlib import Path
import queue
import random
import signal
import subprocess
import sys
import tempfile
import threading
import time


INSERT = "/insert/jsonline?_stream_fields=app,host"
FLUSH = "/internal/force_flush"
COMPACT = "/internal/compact"
QUERY = "/select/logsql/query?query=*"


@contextmanager
def instance(root, wal):
    command = ["target/release/sflogs", "--listen", "127.0.0.1:0", "--data-dir", root,
               "--wal", wal, "--retention-days", "0", "--flush-interval", "3600"]
    address = queue.Queue()

    def drain(stderr):
        for line in stderr:
            if line.startswith("sflogs listening on "):
                address.put(line)
            else:
                print(line, end="", file=sys.stderr)
        address.put(None)

    with subprocess.Popen(command, stderr=subprocess.PIPE, text=True) as proc:
        reader = threading.Thread(target=drain, args=(proc.stderr,))
        reader.start()
        try:
            line = address.get(timeout=30)
            if line is None:
                raise RuntimeError("sflogs exited before listening")
            yield proc, int(line.rsplit(":", 1)[1])
            if proc.returncode is None:  # Final verification, no more crashes.
                proc.terminate()
                if proc.wait(timeout=30) != 0:
                    raise RuntimeError("unclean final shutdown", proc.returncode)
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=30)
            reader.join()


def request(port, path, body=None, sent=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        conn.request("GET" if body is None else "POST", path, body,
                     {"Content-Type": "application/stream+json"})
        if sent is not None:
            sent.wait()
        response = conn.getresponse()
        data = response.read()
        if not 200 <= response.status < 300:
            raise RuntimeError(path, response.status, data)
        return data
    finally:
        conn.close()


def batch(number, seq, days):
    rows = {}
    lines = []
    for day in days:
        key = f"r{number}-b{seq}-d{day}"
        row = {"_time": 1_735_689_600_000_000_000 + day * 86_400_000_000_000 + number * 10 + seq,
               "_msg": key, "app": f"a{seq % 2}", "host": f"h{(number + seq + day) % 5}"}
        lines.append(json.dumps(row) + "\n")
        row["_stream"] = '{{app="{app}",host="{host}"}}'.format(**row)
        rows[key] = row
    return "".join(lines).encode(), rows


def crash(proc, port, number, required, delay):
    # Four separate small Parts on one day, alternating the hot partition.
    # Leave a confirmed cross-day batch in the WAL for the racing flush.
    for seq in range(5):
        body, rows = batch(number, seq, [number % 2] if seq < 4 else [0, 1])
        request(port, INSERT, body)
        required.update(rows)
        if seq < 4:
            request(port, FLUSH, b"")

    jobs = [(INSERT, *batch(number, seq, [0, 1])) for seq in range(5, 8)]
    jobs.extend([(FLUSH, b"", {}), (COMPACT, b"", {})])
    sent = threading.Barrier(len(jobs) + 1, timeout=30)
    killing = threading.Event()

    def post(path, body):
        try:
            request(port, path, body, sent)
            return True
        except (ConnectionError, http.client.IncompleteRead):
            if not killing.is_set():
                raise
            return False

    uncertain = {}
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        pending = [(pool.submit(post, path, body), rows) for path, body, rows in jobs]
        sent.wait()  # All five requests are on the wire, not just scheduled.
        time.sleep(delay)
        killing.set()
        proc.kill()
        if proc.wait(timeout=30) != -signal.SIGKILL:
            raise RuntimeError("unexpected server exit", proc.returncode)
        # Include successful responses received even as the process died.
        for future, rows in pending:
            (required if future.result() else uncertain).update(rows)
    return uncertain


def check_parts(root):
    leftovers = list((root / "tmp").iterdir())
    if leftovers:
        raise RuntimeError("unclean tmp", leftovers)
    for day in (root / "tenants" / "0" / "0" / "partitions").iterdir():
        for db in (day / "indexdb", day / "datadb"):
            parts = json.loads((db / "parts.json").read_bytes())["parts"]
            actual = {p.name for p in db.iterdir() if p.is_dir()}
            if len(parts) != len(set(parts)) or set(parts) != actual:
                raise RuntimeError(db, "orphan", actual - set(parts), "missing", set(parts) - actual,
                                   "duplicates", len(parts) - len(set(parts)))


def verify(port, root, required, uncertain):
    observed = {}
    for line in request(port, QUERY).splitlines():
        row = json.loads(line)
        key = row["_msg"]
        if key in observed:
            raise RuntimeError("duplicate", key)
        expected = required.get(key, uncertain.get(key))
        if row != expected:
            raise RuntimeError("unknown or corrupt row", row, expected)
        observed[key] = row
    missing = required.keys() - observed.keys()
    if missing:
        raise RuntimeError("missing rows", len(missing), sorted(missing)[:5])
    check_parts(root)
    return observed


def run(root, args):
    rng = random.Random(args.seed)
    required = {}
    uncertain = {}
    recovered = 0
    for number in range(args.rounds + 1):
        with instance(root, args.wal) as (proc, port):
            if number:
                observed = verify(port, root, required, uncertain)
                recovered += len(observed) - len(required)
                # Ambiguous writes may survive, but cannot vanish on a later restart.
                required = observed
            if number < args.rounds:
                delay = 10 ** rng.uniform(-4, -1.5)
                print(f"round {number + 1}/{args.rounds} kill after {delay * 1000:.3f} ms",
                      flush=True)
                uncertain = crash(proc, port, number + 1, required, delay)
    print(f"PASS wal={args.wal} crashes={args.rounds} acknowledged={len(required) - recovered} "
          f"recovered_without_ack={recovered} rows={len(required)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=100)
    parser.add_argument("--wal", choices=["group_commit", "sync", "async", "none"],
                        default="group_commit", help="none is a negative control; loss fails the gate")
    parser.add_argument("--seed", type=int, help="repeat the sequence of kill delays")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    with tempfile.TemporaryDirectory() as directory:
        run(Path(directory), args)
