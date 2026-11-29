import json
import os
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

PROJECT = Path(__file__).resolve().parent
LIMIT_KIB = 40 * 1024  # 40 MiB peak RSS growth per process


class MemoryBoundedAcceptanceTest(unittest.TestCase):
    def test_two_clean_processes_under_40mib_each(self):
        with TemporaryDirectory() as directory:
            db_path = Path(directory) / "large.db"
            write = self._run("acceptance_rss.py", "write", db_path)
            self.assertEqual(write["groups"], 960)
            retire = self._run("acceptance_rss.py", "retire", db_path)

        self.assertLessEqual(write["rss_delta_kib"], LIMIT_KIB, write)
        self.assertLessEqual(retire["rss_delta_kib"], LIMIT_KIB, retire)
        # Quota accounting: 960 visible groups, first group still owed after retire,
        # then released once it is confirmed.
        self.assertEqual(retire["used_before"], 960)
        self.assertEqual(retire["used_after_read"], 960)
        self.assertEqual(retire["used_after_confirm"], 959)
        self.assertEqual(retire["first_rows"], 64)
        self.assertEqual(retire["first_text_len"], 1024)

    def test_cursor_survives_retirement_and_quota_release_across_clean_processes(self):
        with TemporaryDirectory() as directory:
            db_path = Path(directory) / "groups.db"
            seeded = self._run("acceptance_multiproc.py", "seed", db_path)
            retired = self._run("acceptance_multiproc.py", "retire", db_path,
                                "--segment", str(seeded["segment"]),
                                "--scan", str(seeded["scan_id"]))
            retried = self._run("acceptance_multiproc.py", "append", db_path,
                                "--scan", str(seeded["scan_id"]))

        self.assertEqual(retired["position"], [seeded["segment"], 0])
        self.assertEqual(retired["rows"], [["e0"]])
        self.assertEqual(retired["used"], 2)
        self.assertEqual(retried["blocked"], {"required_groups": 5, "limit": 4})
        self.assertEqual(retried["released_position"], [seeded["segment"], 0])
        self.assertEqual(retried["used_after_confirm"], 1)

    def _run(self, script, mode, db_path, *extra):
        env = dict(os.environ)
        env["PYTHONPATH"] = str(PROJECT)
        completed = subprocess.run(
            [sys.executable, "-I", str(PROJECT / script), mode, str(db_path), *extra],
            cwd=str(PROJECT), env=env, text=True, capture_output=True, check=True)
        return json.loads(completed.stdout.strip().splitlines()[-1])


if __name__ == "__main__":
    unittest.main()
