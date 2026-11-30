"""Correction plans: offline drafting from an archive and safe on-site apply."""

import json
import os
import sqlite3
import unittest
from collections import Counter
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from columns import (
    ArchiveUnavailable,
    ColumnArchive,
    ColumnStore,
    CorrectionConflict,
    CorruptColumn,
)

SCHEMA = {"key": int, "payload": str, "note": str}


def payload_text(index, tag="payload"):
    seed = f"{tag}-{index:04d}-"
    alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
    return (seed + alphabet * ((1024 // len(alphabet)) + 1))[:1024]


def rows(count, tag="payload", start=0):
    return [{"key": index + start,
             "payload": payload_text(index + start, tag),
             "note": None if (index + start) % 3 == 0 else f"note-{index + start}"}
            for index in range(count)]


class Streams:
    def __init__(self):
        self.data = {}
        self.fetch_requests = Counter()

    def put(self, shard, column, data):
        self.data.setdefault((shard, column), bytearray()).extend(data)

    def fetch(self, shard, column, offset, length):
        self.fetch_requests[column] += length
        return bytes(self.data.get((shard, column), b"")[offset:offset + length])

    def requested(self, column):
        return self.fetch_requests[column]

    def dead_shard(self, dead):
        def fetch(shard, column, offset, length):
            self.fetch_requests[column] += length
            if shard == dead:
                raise OSError(f"fault domain {dead} down")
            return self.fetch(shard, column, offset, length)
        return fetch

    def alien_shard(self, alien, alien_shard):
        def fetch(shard, column, offset, length):
            self.fetch_requests[column] += length
            if shard == alien_shard:
                return bytes(alien.data.get((shard, column), b"")[offset:offset + length])
            return self.fetch(shard, column, offset, length)
        return fetch


def make_store(path, schema=SCHEMA, group_rows=64, group_limit=8, data=None):
    store = ColumnStore(path, schema, group_rows=group_rows, group_limit=group_limit)
    if data is not None:
        store.append(data)
    return store


def sealed(store, columns=("key", "payload", "note")):
    streams = Streams()
    manifest = store.export_archive(list(columns), streams.put)
    return ColumnArchive(manifest, streams.fetch), streams


class PlanValidationTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"
        self.store = make_store(self.path, data=rows(64))
        self.archive, _ = sealed(self.store)

    def test_rejects_invalid_edits(self):
        good = [(0, {"payload": "x"})]
        for bad in (None, "x", b"x", {}, [], (0, {"payload": "x"}) * 257,
                    [(0, {})], [(0, {"key": "x"})], [(0, {"missing": "x"})],
                    [(True, {"payload": "x"})], [(None, {"payload": "x"})],
                    [("0", {"payload": "x"})], [(0, "not-a-dict")],
                    [(0, {"payload": 5})], [(0, {"payload": "x"}), (0, {"payload": "y"})],
                    [(0, {"payload": "z" * 2000})]):
            with self.assertRaises(ValueError, msg=repr(bad)[:60]):
                self.archive.plan_corrections("key", bad)

    def test_rejects_bad_key_column_and_width(self):
        with self.assertRaises(ValueError):
            self.archive.plan_corrections("missing", [(0, {"payload": "x"})])
        # A 129-byte replacement column name exceeds the 128-byte limit.
        name = "n" * 129
        long_schema = {"key": int, name: str}
        long_store = ColumnStore(Path(self.path.parent) / "long.db", long_schema,
                                 group_rows=4, group_limit=4)
        long_store.append([{"key": 0, name: "v"}])
        long_archive, _ = sealed(long_store, columns=("key", name))
        with self.assertRaises(ValueError):
            long_archive.plan_corrections("key", [(0, {name: "w"})])

    def test_empty_string_key_is_legal(self):
        string_schema = {"key": str, "payload": str}
        store = make_store(Path(self.path.parent) / "s.db", schema=string_schema,
                           data=[{"key": "", "payload": "p"}])
        archive, _ = sealed(store, columns=("key", "payload"))
        plan = archive.plan_corrections("key", [("", {"payload": "new"})])
        self.assertIsInstance(plan, bytes)
        self.assertEqual(store.apply_corrections(plan), 1)
        self.assertEqual(store.scan(["payload"]), (("new",),))


class PlanConflictTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"

    def test_missing_key(self):
        store = make_store(self.path, data=rows(64))
        archive, _ = sealed(store)
        with self.assertRaises(CorrectionConflict) as caught:
            archive.plan_corrections("key", [(999, {"payload": "x"})])
        error = caught.exception
        self.assertEqual((error.reason, error.column, error.key),
                         ("missing_key", "key", 999))

    def test_empty_archive_is_a_missing_key(self):
        store = make_store(self.path)
        archive, _ = sealed(store)
        with self.assertRaises(CorrectionConflict) as caught:
            archive.plan_corrections("key", [(1, {"payload": "x"})])
        self.assertEqual(caught.exception.reason, "missing_key")

    def test_duplicate_across_groups(self):
        duplicate = [{"key": 5, "payload": "a", "note": None}]
        store = make_store(self.path, data=rows(64) + duplicate)
        archive, _ = sealed(store)
        with self.assertRaises(CorrectionConflict) as caught:
            archive.plan_corrections("key", [(5, {"payload": "x"})])
        self.assertEqual((caught.exception.reason, caught.exception.column),
                         ("duplicate_key", "key"))

    def test_first_conflict_in_edit_order(self):
        store = make_store(self.path, data=rows(64))
        archive, _ = sealed(store)
        with self.assertRaises(CorrectionConflict) as caught:
            archive.plan_corrections("key", [(999, {"payload": "x"}),
                                             (998, {"payload": "y"})])
        self.assertEqual(caught.exception.key, 999)

    def test_later_group_key_unavailable_blocks_even_with_key_in_first(self):
        store = make_store(self.path, data=rows(64) + rows(64, tag="second", start=1000))
        streams = Streams()
        manifest = store.export_archive(["key", "payload", "note"], streams.put)

        # Make the key column unreadable from the second group onward only: the
        # first group still has key 5 but the second group's key bytes are gone.
        def fetch(shard, column, offset, length):
            if column == "key" and offset >= 200:
                streams.fetch_requests[column] += length
                raise OSError("later key media gone")
            return streams.fetch(shard, column, offset, length)

        broken = ColumnArchive(manifest, fetch)
        for key in (5, 1005):
            streams.fetch_requests.clear()
            with self.assertRaises(ArchiveUnavailable) as caught:
                broken.plan_corrections("key", [(key, {"payload": "x"})])
            self.assertEqual((caught.exception.column, caught.exception.reason),
                             ("key", "unreadable"))
            self.assertEqual(streams.requested("payload"), 0)
            self.assertIn(caught.exception.position[0], (1, 2))


class ArchiveUnavailablePlanningTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"
        self.store = make_store(self.path, data=rows(64))
        streams = Streams()
        self.manifest = self.store.export_archive(["key", "payload", "note"], streams.put)
        self.streams = streams

    def _archive(self, fetch):
        return ColumnArchive(self.manifest, fetch)

    def test_one_dead_domain_still_reads_original(self):
        original = payload_text(10)
        archive = self._archive(self.streams.dead_shard(1))
        plan = archive.plan_corrections("key", [(10, {"payload": "corr"})])
        store2 = make_store(Path(self.path.parent) / "target2.db", data=rows(64))
        self.assertEqual(store2.apply_corrections(plan), 1)
        self.assertEqual(store2.scan(["payload"], where=("key", 10)), (("corr",),))

    def test_alien_domain_bytes_are_rejected(self):
        alien_store = make_store(Path(self.path.parent) / "alien.db",
                                 data=rows(64, tag="alien"))
        alien_streams = Streams()
        alien_store.export_archive(["key", "payload", "note"], alien_streams.put)
        archive = self._archive(self.streams.alien_shard(alien_streams, 0))
        # A single alien shard still leaves two good shards, so the plan succeeds
        # without ever trusting the foreign bytes; with all three lying it fails.
        plan = archive.plan_corrections("key", [(10, {"payload": "x"})])
        self.assertIsInstance(plan, bytes)

        def all_alien(shard, column, offset, length):
            self.streams.fetch_requests[column] += length
            return bytes(alien_streams.data.get((shard, column), b"")[offset:offset + length])

        with self.assertRaises(ArchiveUnavailable) as caught:
            ColumnArchive(self.manifest, all_alien).plan_corrections(
                "key", [(10, {"payload": "x"})])
        self.assertEqual(caught.exception.column, "payload")

    def test_plan_only_reads_targeted_cells_and_budget(self):
        before = {name: self.streams.requested(name) for name in ("key", "payload", "note")}
        self._archive(self.streams.fetch).plan_corrections(
            "key", [(0, {"payload": "x"}), (31, {"payload": "y"})])
        key_cost = self.streams.requested("key") - before["key"]
        payload_cost = self.streams.requested("payload") - before["payload"]
        # Key column bills 64 * 24 bytes; each payload sample grants 12 KiB.
        self.assertLessEqual(key_cost, 64 * 24)
        self.assertGreater(key_cost, 0)
        self.assertLessEqual(payload_cost, 2 * 12 * 1024)
        self.assertGreater(payload_cost, 0)
        print(f"\n[拟单预算] key 请求 {key_cost} ≤ {64 * 24}，"
              f"payload 请求 {payload_cost} ≤ {2 * 12 * 1024}")
        # The note column was never requested.
        self.assertEqual(self.streams.requested("note") - before["note"], 0)


class ApplyConflictTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"
        self.target_path = Path(directory.name) / "target.db"
        self.store = make_store(self.path, data=rows(64))
        self.archive, _ = sealed(self.store)
        self.target = make_store(self.target_path, data=rows(64))

    def test_missing_and_duplicate_at_apply(self):
        with self.assertRaises(CorrectionConflict) as caught:
            self.target.apply_corrections(self.archive.plan_corrections(
                "key", [(999, {"payload": "x"})]))
        self.assertEqual(caught.exception.reason, "missing_key")
        duplicate = make_store(Path(self.path.parent) / "dup.db",
                               group_rows=2, data=rows(4) + rows(4))
        dup_archive, _ = sealed(duplicate)
        with self.assertRaises(CorrectionConflict) as caught:
            duplicate.apply_corrections(dup_archive.plan_corrections(
                "key", [(1, {"payload": "x"})]))
        self.assertEqual(caught.exception.reason, "duplicate_key")

    def test_value_changed_reports_second_key_and_first_untouched(self):
        # Second key's target field is updated out from under the plan; the first
        # key still matches its verified original.
        self.target.apply_corrections(
            self.archive.plan_corrections("key", [(1, {"payload": "externally-moved"})]))
        plan = self.archive.plan_corrections("key", [(0, {"payload": "again"}),
                                                     (1, {"payload": "second"})])
        with self.assertRaises(CorrectionConflict) as caught:
            self.target.apply_corrections(plan)
        self.assertEqual((caught.exception.key, caught.exception.reason,
                          caught.exception.column), (1, "value_changed", "payload"))
        # Nothing applied: the first key keeps its original value.
        self.assertEqual(self.target.scan(["payload"], where=("key", 0)),
                         ((payload_text(0),),))
        print(f"\n[写回冲突] 第二个键原值已改：{caught.exception.reason} / "
              f"{caught.exception.column}（键 {caught.exception.key}）；"
              f"第一个键保持 {self.target.scan(['payload'], where=('key', 0))}")

    def test_same_value_still_verifies_original(self):
        plan = self.archive.plan_corrections("key", [(10, {"payload": payload_text(10)})])
        self.assertEqual(self.target.apply_corrections(plan), 0)
        # Original differs from current even when current equals target.
        self.target.apply_corrections(
            self.archive.plan_corrections("key", [(10, {"payload": "moved"})]))
        stale = self.archive.plan_corrections("key", [(10, {"payload": "moved"})])
        with self.assertRaises(CorrectionConflict) as caught:
            self.target.apply_corrections(stale)
        self.assertEqual(caught.exception.reason, "value_changed")

    def test_corrupt_target_column(self):
        plan = self.archive.plan_corrections("key", [(10, {"payload": "x"})])
        with closing(sqlite3.connect(self.target_path)) as db, db:
            db.execute("UPDATE group_columns SET encoded = 'broken' WHERE name = 'payload'")
        with self.assertRaises(CorruptColumn):
            self.target.apply_corrections(plan)

    def test_success_keeps_positions_and_archive_original(self):
        with closing(sqlite3.connect(self.target_path)) as db:
            before = db.execute(
                "SELECT segment, gindex, rows FROM groups ORDER BY segment, gindex").fetchall()
        changed = self.target.apply_corrections(
            self.archive.plan_corrections("key", [(2, {"payload": "new"})]))
        self.assertEqual(changed, 1)
        with closing(sqlite3.connect(self.target_path)) as db:
            after = db.execute(
                "SELECT segment, gindex, rows FROM groups ORDER BY segment, gindex").fetchall()
        self.assertEqual(before, after)  # no rows moved, no groups added
        self.assertEqual(self.target.scan(["payload"], where=("key", 2)), (("new",),))
        # The archive predates the change and still reports the old original.
        self.assertEqual(self.archive.read_group((1, 0), ["payload"], where=("key", 2)),
                         ((payload_text(2),),))

    def test_whole_batch_is_atomic(self):
        plan = self.archive.plan_corrections("key", [(0, {"payload": "a"}),
                                                     (1, {"payload": "b"})])
        with closing(sqlite3.connect(self.target_path)) as db, db:
            db.execute("UPDATE group_columns SET encoded = 'broken' WHERE name = 'payload'")
        with self.assertRaises(CorruptColumn):
            self.target.apply_corrections(plan)
        with closing(sqlite3.connect(self.target_path)) as db, db:
            db.execute("UPDATE group_columns SET encoded = ? WHERE name = 'payload'",
                       (json.dumps([payload_text(i) for i in range(64)]),))
        self.assertEqual(self.target.scan(["payload"], where=("key", 0)),
                         ((payload_text(0),),))

    def test_rejects_malformed_and_incompatible_plans(self):
        good = self.archive.plan_corrections("key", [(10, {"payload": "x"})])
        for bad in (b"", b"CLA1", "notbytes", None, good[:-3], b"CCP1{broken"):
            with self.assertRaises(ValueError, msg=repr(bad)[:20]):
                self.target.apply_corrections(bad)
        other = ColumnStore(Path(self.path.parent) / "other.db",
                            {"key": int, "different": str}, group_rows=4, group_limit=4)
        other.append([{"key": 0, "different": "v"}])
        with self.assertRaises(ValueError):
            other.apply_corrections(good)


class CursorVersionTest(unittest.TestCase):
    """A successful write-back changes which rows new query versions match."""

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"
        schema = {"sample_id": int, "region": str, "payload": str}
        self.store = ColumnStore(self.path, schema, group_rows=4, group_limit=8)
        # One batch, two groups: group 0 has no east; group 1 holds sample 10.
        self.segment = self.store.append(
            [{"sample_id": i, "region": "north", "payload": f"p{i}"} for i in range(4)]
            + [{"sample_id": 10 + i,
                "region": "east" if i == 0 else "north",
                "payload": "before" if i == 0 else f"p{i}"}
               for i in range(4)])

    def _seal(self):
        streams = Streams()
        manifest = self.store.export_archive(["sample_id", "region", "payload"], streams.put)
        return ColumnArchive(manifest, streams.fetch)

    def test_older_cursors_keep_their_version(self):
        before = self._seal()
        east = self.store.open_scan(["payload"], where=("region", "east"))
        self.assertEqual(self.store.read_group(east), ((1, 0), ()))  # group 0 has no east
        self.store.confirm_group(east, (1, 0))
        self.assertEqual(self.store.read_group(east), ((self.segment, 1), (("before",),)))
        west_before = self.store.open_scan(["payload"], where=("region", "west"))
        self.assertEqual(self.store.read_group(west_before), ((1, 0), ()))
        self.store.confirm_group(west_before, (1, 0))

        first = self.store.apply_corrections(
            before.plan_corrections("sample_id", [(10, {"region": "west",
                                                        "payload": "middle"})]))
        self.assertEqual(first, 1)
        mid = self._seal()
        west_middle = self.store.open_scan(["payload"], where=("region", "west"))
        self.assertEqual(self.store.read_group(west_middle), ((1, 0), ()))
        self.store.confirm_group(west_middle, (1, 0))

        second = self.store.apply_corrections(
            mid.plan_corrections("sample_id", [(10, {"payload": "after"})]))
        self.assertEqual(second, 1)

        # Same-instance deliveries honour each cursor's opening version.
        self.assertEqual(self.store.read_group(east), ((self.segment, 1), (("before",),)))
        self.assertEqual(self.store.read_group(west_before), ((self.segment, 1), ()))
        self.assertEqual(self.store.read_group(west_middle), ((self.segment, 1), (("middle",),)))
        # Fresh queries see the correction.
        self.assertEqual(self.store.scan(["payload"], where=("sample_id", 10)), (("after",),))

        reopened = ColumnStore(self.path, {"sample_id": int, "region": str, "payload": str})
        self.assertEqual(reopened.read_group(east), ((self.segment, 1), (("before",),)))
        self.assertEqual(reopened.read_group(west_middle), ((self.segment, 1), (("middle",),)))
        self.assertEqual(reopened.scan(["payload"], where=("sample_id", 10)), (("after",),))
        print(f"\n[游标版本] east 仍交付 {('before',)}；两次更正之间打开的 west 交付 "
              f"{('middle',)}；当前查询交付 {('after',)}")

    def test_retirement_uses_each_cursor_version(self):
        before = self._seal()
        east = self.store.open_scan(["payload"], where=("region", "east"))
        self.store.read_group(east)                          # group 0: no east
        self.store.confirm_group(east, (1, 0))
        self.assertEqual(self.store.read_group(east),         # group 1 delivered, unconfirmed
                         ((self.segment, 1), (("before",),)))
        west_before = self.store.open_scan(["payload"], where=("region", "west"))
        self.store.read_group(west_before)                   # group 0 empty at its version
        self.store.confirm_group(west_before, (1, 0))

        self.store.apply_corrections(
            before.plan_corrections("sample_id", [(10, {"region": "west",
                                                        "payload": "middle"})]))
        mid = self._seal()
        west_middle = self.store.open_scan(["payload"], where=("region", "west"))
        self.store.read_group(west_middle)                   # group 0 empty
        self.store.confirm_group(west_middle, (1, 0))
        self.store.apply_corrections(
            mid.plan_corrections("sample_id", [(10, {"payload": "after"})]))

        self.store.retire(self.segment)
        # Reopen after retirement: the earliest east cursor still delivers 'before'.
        reopened = ColumnStore(self.path, {"sample_id": int, "region": str, "payload": str})
        self.assertEqual(reopened.read_group(east), ((self.segment, 1), (("before",),)))
        reopened.confirm_group(east, (self.segment, 1))
        # west_before owed an empty result at group 1; east's rows are now settled.
        self.assertEqual(reopened.used_groups(), 1)          # west_middle still owes rows
        self.assertEqual(reopened.read_group(west_middle), ((self.segment, 1), (("middle",),)))
        self.assertEqual(reopened.used_groups(), 1)
        reopened.confirm_group(west_middle, (self.segment, 1))
        self.assertEqual(reopened.used_groups(), 0)
        # The empty obligation for west_before is still delivered and confirmable.
        self.assertEqual(reopened.read_group(west_before), ((self.segment, 1), ()))
        reopened.confirm_group(west_before, (self.segment, 1))
        self.assertIsNone(reopened.read_group(west_before))
        print("\n[退役计费] 重开后 east 仍交付 before；east 确认后 west_middle 仍占 1 组额度"
              "并交付 middle；确认后归零，west_before 的空结果仍可交付确认")


class WalBudgetTest(unittest.TestCase):
    """Apply 256 row changes and check the WAL grows by at most 4 MiB."""

    def test_wal_growth_after_truncate(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "wal.db"
            schema = {"sample_id": int, "payload": str}
            store = ColumnStore(path, schema, group_rows=64, group_limit=128)
            with closing(sqlite3.connect(path)) as db:
                db.execute("PRAGMA journal_mode=WAL")
            store.append([{"sample_id": index, "payload": payload_text(index)}
                          for index in range(128 * 64)])
            streams = Streams()
            manifest = store.export_archive(["sample_id", "payload"], streams.put)
            archive = ColumnArchive(manifest, streams.fetch)

            new_value = "\x00" + "A" * 1023
            self.assertEqual(len(new_value.encode("utf-8")), 1024)
            edits = []
            for group in range(128):
                for offset in (0, 31):
                    edits.append((group * 64 + offset, {"payload": new_value}))
            plan = archive.plan_corrections("sample_id", edits)

            reader = store.open_scan(["payload"])  # no predicate, projection payload
            with closing(sqlite3.connect(path)) as db:
                db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            # A separate connection opens a read transaction to pin the old view,
            # so the write-back's WAL frames cannot be checkpointed away.
            pin = sqlite3.connect(path)
            self.addCleanup(pin.close)
            pin.execute("BEGIN")
            pin.execute("SELECT COUNT(*) FROM group_columns").fetchone()
            before = os.path.getsize(str(path) + "-wal") if os.path.exists(str(path) + "-wal") else 0

            applied = ColumnStore(path, schema).apply_corrections(plan)
            after = os.path.getsize(str(path) + "-wal") if os.path.exists(str(path) + "-wal") else 0
            self.assertEqual(applied, 256)
            self.assertLessEqual(after - before, 4 * 1024 * 1024)
            self.assertGreater(after, before)
            pin.rollback()

            position, delivered = store.read_group(reader)
            self.assertEqual(delivered, tuple((payload_text(i),) for i in range(64)))
            self.assertEqual(store.scan(["payload"], where=("sample_id", 0)), ((new_value,),))
            self.assertEqual(store.scan(["payload"], where=("sample_id", 1)),
                             ((payload_text(1),),))
            self.assertEqual(store.used_groups(), 128)
            print(f"\n[WAL 预算] 实际提交 256 行，-wal 增长 {after - before} 字节 "
                  f"(≤ {4 * 1024 * 1024})；旧游标仍交付未更正值，新查询交付更正后值")


if __name__ == "__main__":
    unittest.main()
