import json
import os
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from columns import ColumnArchive

PROJECT = Path(__file__).resolve().parent
LIMIT_KIB = 48 * 1024  # 48 MiB peak RSS growth for the streaming export
ROWS = 73_728
GROUPS = 1_152


def deterministic_text(index):
    seed = f"row-{index:08d}-"
    alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
    return (seed + alphabet * ((1024 // len(alphabet)) + 1))[:1024]


# Metered length per column: every value bills 4 bytes plus its value length
# (None -> 1, int -> 8, str -> UTF-8 bytes).
METERED = {
    "name": ROWS * (4 + 1024),
    "value": ROWS * (4 + 8),
    "region": (ROWS // 2) * (4 + 4) + (ROWS // 2) * (4 + 4),
}


class StreamingArchiveAcceptanceTest(unittest.TestCase):
    def test_streaming_export_stays_under_48mib(self):
        with TemporaryDirectory() as directory:
            db_path = Path(directory) / "large.db"
            out_dir = Path(directory) / "archive"
            out_dir.mkdir()
            write = self._run("write", db_path)
            self.assertEqual(write["groups"], GROUPS)
            archive = self._run("archive", db_path, out_dir)
            scan = self._run("scan", db_path)

            # Peak RSS growth from store opening to a delivered manifest.
            self.assertLessEqual(archive["rss_delta_kib"], LIMIT_KIB, archive)
            self.assertEqual(archive["positions"], GROUPS)
            self.assertLessEqual(archive["manifest_bytes"], 64 * 1024 * 1024)

            # Per-column metering against 2L + 4096G total and 3L/4 + 4096G per domain.
            slack = 4096 * GROUPS
            for column, metered in METERED.items():
                per_shard = [archive["written"][f"{shard}/{column}"] for shard in range(3)]
                for size in per_shard:
                    self.assertLessEqual(size, 3 * metered // 4 + slack, (column, per_shard))
                    self.assertGreater(size, 0)
                total = sum(per_shard)
                self.assertLessEqual(total, 2 * metered + slack, (column, per_shard))
                self.assertGreaterEqual(total, metered, (column, per_shard))
                print(f"\n[场景3] {column}: 每域 {per_shard} 字节，累计 {total}，"
                      f"L={metered}（上限 每域 {3 * metered // 4 + slack} / 总计 {2 * metered + slack}）")
            print(f"[场景3] 位置数 {archive['positions']}，清单 {archive['manifest_bytes']} 字节，"
                  f"峰值 RSS 增量 {archive['rss_delta_kib']} KiB（≤ {LIMIT_KIB} KiB）")

            # Original scan regression on the untouched library.
            self.assertEqual(scan["rows"], ROWS)
            self.assertEqual(scan["east_count"], ROWS // 2)
            self.assertEqual(scan["east_sum"], sum(range(0, ROWS, 2)))
            print(f"[场景3] 原 scan 回归：{scan['rows']} 行，east {scan['east_count']} 行，"
                  f"value 合计 {scan['east_sum']}")

            # Offline query from the real byte streams with one domain missing.
            manifest = (out_dir / "manifest.bin").read_bytes()

            def file_fetch(shard, column, offset, length):
                if shard == 1:
                    raise OSError("fault domain 1 is offline")
                with open(out_dir / f"shard{shard}-{column}.bin", "rb") as stream:
                    stream.seek(offset)
                    return stream.read(length)

            reader = ColumnArchive(manifest, file_fetch)
            self.assertEqual(len(reader.positions()), GROUPS)
            rows = reader.read_group((write["segment"], 0), ["name", "value"], where=("value", 5))
            self.assertEqual(rows, ((deterministic_text(5), 5),))
            tail = reader.read_group((write["segment"], GROUPS - 1), ["name"],
                                     where=("value", ROWS - 1))
            self.assertEqual(tail, ((deterministic_text(ROWS - 1),),))
            print(f"[场景3] 故障域 1 离线仍查出 value=5 → {rows[0][0][:12]}… 与末行 "
                  f"value={ROWS - 1} → {tail[0][0][:12]}…")

    def _run(self, mode, db_path, out_dir=None):
        env = dict(os.environ)
        env["PYTHONPATH"] = str(PROJECT)
        command = [sys.executable, "-I", str(PROJECT / "acceptance_archive.py"),
                   mode, str(db_path)]
        if out_dir is not None:
            command.append(str(out_dir))
        completed = subprocess.run(command, cwd=str(PROJECT), env=env, text=True,
                                   capture_output=True, check=True)
        return json.loads(completed.stdout.strip().splitlines()[-1])


if __name__ == "__main__":
    unittest.main()
