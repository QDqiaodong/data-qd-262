"""Subprocess entry points for the streaming-archive acceptance scenario.

Each mode runs in a fresh, clean Python process:
  write   : stream 73,728 rows (1,152 groups of 64) into one segment
  archive : export three columns to real byte streams (one file per domain and
            column) and report the peak RSS delta measured from store opening
  scan    : regression probe of the original scan interface on the same library
"""

import argparse
import json
import resource
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from columns import ColumnArchive, ColumnStore  # noqa: E402

SCHEMA = {"name": str, "value": int, "region": str}
ROWS = 73_728
GROUP_ROWS = 64
GROUP_LIMIT = 1_200
GROUPS = ROWS // GROUP_ROWS
ARCHIVE_COLUMNS = ["name", "value", "region"]


def rss_kib():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss


def deterministic_text(index):
    # Exactly 1024 ASCII bytes, reproducible across processes.
    seed = f"row-{index:08d}-"
    alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
    return (seed + alphabet * ((1024 // len(alphabet)) + 1))[:1024]


def row_stream(count):
    for index in range(count):
        yield {"name": deterministic_text(index), "value": index,
               "region": "east" if index % 2 == 0 else "west"}


def mode_write(path):
    store = ColumnStore(path, SCHEMA, group_rows=GROUP_ROWS, group_limit=GROUP_LIMIT)
    segment = store.append(row_stream(ROWS))
    print(json.dumps({"mode": "write", "segment": segment, "groups": GROUPS}))


def mode_archive(path, out_dir):
    store = ColumnStore(path, SCHEMA)
    baseline = rss_kib()
    handles = {}
    written = {}

    def put(shard, column, data):
        key = (shard, column)
        handle = handles.get(key)
        if handle is None:
            handle = open(out_dir / f"shard{shard}-{column}.bin", "wb")
            handles[key] = handle
        handle.write(data)
        written[key] = written.get(key, 0) + len(data)

    manifest = store.export_archive(ARCHIVE_COLUMNS, put)
    for handle in handles.values():
        handle.close()
    (out_dir / "manifest.bin").write_bytes(manifest)
    peak_delta = rss_kib() - baseline
    positions = len(ColumnArchive(manifest, lambda *args: b"").positions())
    print(json.dumps({"mode": "archive", "positions": positions,
                      "manifest_bytes": len(manifest),
                      "written": {f"{shard}/{column}": size
                                  for (shard, column), size in sorted(written.items())},
                      "rss_delta_kib": peak_delta}))


def mode_scan(path):
    store = ColumnStore(path, SCHEMA)
    east = store.scan(["value"], where=("region", "east"))
    everything = store.scan(["name", "value"])
    assert len(everything) == ROWS
    assert everything[0] == (deterministic_text(0), 0)
    assert everything[-1] == (deterministic_text(ROWS - 1), ROWS - 1)
    print(json.dumps({"mode": "scan", "rows": len(everything),
                      "east_count": len(east),
                      "east_sum": sum(value for (value,) in east)}))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("write", "archive", "scan"))
    parser.add_argument("path")
    parser.add_argument("out_dir", nargs="?")
    args = parser.parse_args()
    if args.mode == "write":
        mode_write(Path(args.path))
    elif args.mode == "archive":
        mode_archive(Path(args.path), Path(args.out_dir))
    else:
        mode_scan(Path(args.path))


if __name__ == "__main__":
    main()
