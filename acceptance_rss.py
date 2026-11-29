"""Subprocess entry points for the memory-bounded acceptance scenario.

Each mode is meant to run in a fresh, clean Python process:
  write   : stream 61,440 rows through a single-pass iterator into one segment
  retire  : open a scan, retire the 960-group segment and deliver its first group

RSS deltas are measured from process import time to the end of the operation.
"""

import argparse
import json
import resource
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from columns import ColumnStore  # noqa: E402

SCHEMA = {"name": str, "value": int, "region": str}
ROWS = 61_440
GROUP_ROWS = 64
GROUP_LIMIT = 1_000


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
    baseline = rss_kib()
    store = ColumnStore(path, SCHEMA, group_rows=GROUP_ROWS, group_limit=GROUP_LIMIT)
    segment = store.append(row_stream(ROWS))
    peak_delta = rss_kib() - baseline
    print(json.dumps({"mode": "write", "segment": segment,
                      "groups": ROWS // GROUP_ROWS, "rss_delta_kib": peak_delta}))


def mode_retire(path):
    baseline = rss_kib()
    store = ColumnStore(path, SCHEMA)
    scan_id = store.open_scan(["name", "value"])  # full first group: all 64 rows
    before = store.used_groups()
    import sqlite3
    with sqlite3.connect(path) as db:
        segment_id = db.execute("SELECT segment FROM groups ORDER BY segment LIMIT 1").fetchone()[0]
    store.retire(segment_id)
    position, rows = store.read_group(scan_id)
    after_read = store.used_groups()
    store.confirm_group(scan_id, position)
    after_confirm = store.used_groups()
    peak_delta = rss_kib() - baseline
    expected_first = deterministic_text(0)
    assert position == (segment_id, 0), position
    assert len(rows) == GROUP_ROWS, len(rows)
    assert rows[0] == (expected_first, 0), rows[0]
    assert rows[-1] == (deterministic_text(63), 63), rows[-1]
    for index, (text, value) in enumerate(rows):
        assert text == deterministic_text(index) and value == index
        assert len(text) == 1024 and text.isascii()
    assert store.scan(["name"]) == (), "retired segment must be invisible to a fresh scan"
    print(json.dumps({"mode": "retire", "position": position, "first_rows": len(rows),
                      "first_text_len": len(rows[0][0]),
                      "used_before": before, "used_after_read": after_read,
                      "used_after_confirm": after_confirm, "rss_delta_kib": peak_delta}))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("write", "retire"))
    parser.add_argument("path")
    args = parser.parse_args()
    if args.mode == "write":
        mode_write(Path(args.path))
    else:
        mode_retire(Path(args.path))


if __name__ == "__main__":
    main()
