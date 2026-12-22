"""Independent, uncompressed Native V1 writer for one fixed partition.

Run with Python 3.8+ to check reference.json without any Rust dependencies.
"""

import json
from pathlib import Path
from struct import pack
import sys


def crc(data):
    acc = 0xffffffff
    for byte in data:
        acc ^= byte
        for _ in range(8):
            acc = (acc >> 1) ^ (0x82f63b78 if acc & 1 else 0)
    return ~acc & 0xffffffff


def compact(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()


files = {name: b"" for name in [
    "message_bloom.bin", "message_values.bin", "bloom.bin.0", "bloom.bin.1",
    "values.bin.0", "values.bin.1",
]}


def append(name, payload):
    prefix = pack("<4sHHIIB3x", b"SFLG", 1, 0, len(payload), len(payload), 0)
    frame = prefix + pack("<I", crc(prefix + payload)) + payload
    existing = files.get(name, b"")
    files[name] = existing + frame
    return pack("<QI", len(existing), len(frame))


def tlv(tag, data):
    return pack("<BI", tag, len(data)) + data


def header(column, tag, physical, extra, span=bytes(12), checksum=bytes(4)):
    entry = pack("<IBBI", column, tag, physical, 0) + span + bytes(12)
    entry += checksum + bytes(4) + extra
    return pack("<I", len(entry)) + entry


append("column_names.bin", pack("<II", 2, 0) + b"\x04_msg" + pack("<I", 1) + b"\x01v")
append("column_idxs.bin", pack("<IIB", 1, 1, 1))
labels = {"1": {}}
rows = [{"_time": 1, "_msg": "ok", "v": 2}, {"_time": 2, "_msg": "ok", "v": 10},
        {"_time": 3, "_msg": "ok"}]
for n, start in [(2, 1), (1, 3)]:
    end = start + n - 1
    times = append("timestamps.bin", pack("<IqQB", n, start, n - 1, 0))
    # Unknown optional TLV before the inline constant; no values range.
    msg = pack("<BBIB", 1, 0, n, 6) + b"\x02ok"
    headers = pack("<I", n) + header(0, 1, 6, tlv(73, b"?") + tlv(3, msg))
    offsets = pack("<III", n, 0, 4)
    if n == 2:
        offsets += pack("<II", 1, len(headers))
        span = append("values.bin.1", pack("<BBIqBB", 3, 0, n, 2, 4, 0x80))
        stats = tlv(1, pack("<Bq", 3, 2)) + tlv(2, pack("<Bq", 3, 10))
        headers += header(1, 3, 3, stats, span, files["values.bin.1"][20:24])
    item = pack("<IQIqq", 1, 1, n, start, end) + times
    item += append("columns_header.bin", headers) + append("columns_header_index.bin", offsets)
    index = append("index.bin", item)
    append("metaindex.bin", pack("<IQQqq", 1, 1, 1, start, end) + index)

part = "0000000000000001"
metadata = dict(format_version=1, id=part, rows=3, blocks=2,
                raw_bytes=sum(len(compact(r)) + 1 for r in rows),
                compressed_bytes=sum(map(len, files.values())),
                min_ts=1, max_ts=3, max_wal_lsn=0, streams=labels, num_shards=2,
                files={k: dict(size=len(v), crc32c=crc(v)) for k, v in sorted(files.items())},
                metadata_crc32c=0)
metadata["metadata_crc32c"] = crc(compact(metadata))
sample = dict(rows=rows, metadata=metadata,
              index=dict(format_version=1, streams=labels, crc32c=crc(compact(labels))),
              data=dict(format_version=1, parts=[part], crc32c=crc(compact([part]))),
              hex={k: v.hex() for k, v in sorted(files.items())})
path = Path(__file__).with_name("reference.json")
if sys.argv[1:] == ["--generate"]:
    path.write_text(json.dumps(sample, indent=2) + "\n")
elif json.loads(path.read_text()) != sample:
    sys.exit("Native V1 partition fixture mismatch")
