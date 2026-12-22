"""Run after cargo build --workspace --release, from the workspace root."""

from collections import Counter
from contextlib import contextmanager
import argparse
import json
from pathlib import Path
import subprocess
import tempfile

from victoria import request


@contextmanager
def instance(root):
    command = ["target/release/sflogs", "--listen", "127.0.0.1:0",
               "--data-dir", root, "--flush-interval", "3600",
               "--wal", "group_commit", "--retention-days", "0"]
    with subprocess.Popen(command, stderr=subprocess.PIPE, text=True) as proc:
        try:
            address = ""
            for line in proc.stderr:
                if line.startswith("sflogs listening on "):
                    address = line
                    break
            if not address.startswith("sflogs listening on "):
                raise RuntimeError(address or proc.stderr.read())
            yield int(address.rsplit(":", 1)[1])
        finally:
            proc.terminate()
            if proc.wait(timeout=30) != 0:
                raise RuntimeError(proc.stderr.read())


def records(payload, add_stream):
    result = Counter()
    for line in payload.splitlines():
        row = json.loads(line)
        if add_stream:
            row["_stream"] = '{{app="{app}",host="{host}"}}'.format(**row)
        result[json.dumps(row, sort_keys=True)] += 1
    return result


def measure(case, root):
    payload = subprocess.check_output(["target/release/sf-bench", case, "65536", "42"])
    expected = records(payload, True)
    with instance(root) as port:
        request(port, "/insert/jsonline?_stream_fields=app,host", payload)
        request(port, "/internal/force_flush", b"")
    with instance(root) as port:
        actual = records(request(port, "/select/logsql/query?query=*"), False)
        if expected != actual or sum(actual.values()) != 65536:
            raise RuntimeError(case, (expected-actual).most_common(1), (actual-expected).most_common(1))
    partitions = Path(root) / "tenants" / "0" / "0" / "partitions"
    metas = [json.loads(p.read_bytes()) for p in partitions.glob("*/datadb/*/metadata.json")]
    raw = sum(meta["raw_bytes"] for meta in metas)
    binary = sum(meta["compressed_bytes"] for meta in metas)
    columns = sum(info["size"] for meta in metas for name, info in meta["files"].items()
                  if name in ("timestamps.bin", "message_values.bin") or name.startswith("values.bin."))
    total = sum(p.stat().st_size for p in partitions.rglob("*") if p.is_file())
    passed = raw >= 10 * total
    print(case, len(payload), raw, columns, binary, total, f"{raw/columns:.2f}",
          f"{raw/total:.2f}", "PASS" if passed else "FAIL", flush=True)
    return passed


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true", help="fail unless every scenario reaches 10:1")
    args = parser.parse_args()
    print("case input normalized columns binary partitions column_ratio storage_ratio gate")
    failures = []
    for scenario in ("k8s", "nginx", "errors", "traces", "bursts", "entropy"):
        with tempfile.TemporaryDirectory() as directory:
            if not measure(scenario, directory):
                failures.append(scenario)
    if failures and args.check:
        raise SystemExit("10:1 storage gate not met: " + ", ".join(failures))
