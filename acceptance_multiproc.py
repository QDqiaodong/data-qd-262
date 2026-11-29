"""Cross-process cursor continuity checks, each block in a clean subprocess."""

import argparse
import json
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from columns import CapacityExceeded, ColumnStore  # noqa: E402

SCHEMA = {"name": str, "value": int, "region": str}


def seed(path):
    store = ColumnStore(path, SCHEMA, group_rows=2, group_limit=4)
    segment = store.append([
        {"name": "e0", "value": 0, "region": "east"},
        {"name": "w0", "value": 1, "region": "west"},
        {"name": "e1", "value": 2, "region": "east"},
        {"name": "w1", "value": 3, "region": "west"},
    ])
    scan_id = store.open_scan(["name"], where=("region", "east"))
    print(json.dumps({"segment": segment, "scan_id": scan_id}))


def retire_and_read(path, segment, scan_id):
    store = ColumnStore(path, SCHEMA)
    store.retire(segment)
    position, rows = store.read_group(scan_id)  # cursor opened in another process
    print(json.dumps({"position": position, "rows": rows, "used": store.used_groups()}))


def fail_append_then_retry(path, scan_id):
    store = ColumnStore(path, SCHEMA)
    rows = [{"name": f"n{i}", "value": i, "region": "north"} for i in range(6)]
    try:
        store.append(rows)
    except CapacityExceeded as error:
        blocked = {"required_groups": error.required_groups, "limit": error.limit}
    else:
        raise AssertionError("append should have been blocked")
    position, rows = store.read_group(scan_id)
    store.confirm_group(scan_id, position)
    print(json.dumps({"blocked": blocked, "released_position": position,
                      "used_after_confirm": store.used_groups()}))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("step", choices=("seed", "retire", "append"))
    parser.add_argument("path")
    parser.add_argument("--segment", type=int)
    parser.add_argument("--scan", type=int)
    args = parser.parse_args()
    if args.step == "seed":
        seed(Path(args.path))
    elif args.step == "retire":
        retire_and_read(Path(args.path), args.segment, args.scan)
    else:
        fail_append_then_retry(Path(args.path), args.scan)


if __name__ == "__main__":
    main()
