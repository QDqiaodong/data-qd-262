import os
import sqlite3
import unittest
from collections import Counter
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from columns import ArchiveUnavailable, ColumnArchive, ColumnStore, CorruptColumn

SCHEMA = {"key": int, "payload": str, "note": str}
ROWS_PER_GROUP = 64


def payload_text(index, tag="payload"):
    seed = f"{tag}-{index:04d}-"
    alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
    return (seed + alphabet * ((1024 // len(alphabet)) + 1))[:1024]


def group_rows(tag="payload"):
    return [{"key": index,
             "payload": payload_text(index, tag),
             "note": None if index % 3 == 0 else f"note-{index}"}
            for index in range(ROWS_PER_GROUP)]


class Streams:
    """In-memory stand-in for the three fault domains, with byte accounting."""

    def __init__(self):
        self.data = {}
        self.put_calls = 0
        self.fetch_requests = Counter()

    def put(self, shard, column, data):
        assert isinstance(shard, int) and shard in (0, 1, 2), shard
        assert isinstance(data, bytes) and 0 < len(data) <= 8 * 1024, len(data)
        self.put_calls += 1
        self.data.setdefault((shard, column), bytearray()).extend(data)

    def put_bytes(self, column, shard=None):
        return sum(len(blob) for (s, name), blob in self.data.items()
                   if name == column and (shard is None or s == shard))

    def fetch(self, shard, column, offset, length):
        assert 0 < length <= 4 * 1024, length
        self.fetch_requests[(shard, column)] += length
        blob = self.data.get((shard, column), b"")
        return bytes(blob[offset:offset + length])

    def requested(self, column):
        return sum(length for (shard, name), length in self.fetch_requests.items()
                   if name == column)

    def dead_fetch(self, dead_shard):
        def fetch(shard, column, offset, length):
            if shard == dead_shard:
                self.fetch_requests[(shard, column)] += length  # failed requests count
                raise OSError(f"fault domain {dead_shard} is down")
            return self.fetch(shard, column, offset, length)
        return fetch

    def alien_fetch(self, alien, alien_shard):
        def fetch(shard, column, offset, length):
            if shard == alien_shard:
                self.fetch_requests[(shard, column)] += length
                blob = alien.data.get((shard, column), b"")
                return bytes(blob[offset:offset + length])
            return self.fetch(shard, column, offset, length)
        return fetch


def make_store(path, rows=None):
    store = ColumnStore(path, SCHEMA, group_rows=ROWS_PER_GROUP, group_limit=8)
    if rows is not None:
        store.append(rows)
    return store


class ExportValidationTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"

    def test_requires_grouped_store_and_valid_columns(self):
        legacy = ColumnStore(self.path, SCHEMA)
        with self.assertRaises(ValueError):
            legacy.export_archive(["key"], lambda *args: None)
        store = make_store(self.path)
        for bad in ((), [], ["key", "key"], ["missing"], ["key", 5], "key", None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                store.export_archive(bad, lambda *args: None)
        with self.assertRaises(ValueError):
            store.export_archive(["key"], "not-callable")

    def test_empty_store_exports_an_openable_empty_manifest(self):
        store = make_store(self.path)
        streams = Streams()
        manifest = store.export_archive(["key"], streams.put)
        self.assertIsInstance(manifest, bytes)
        self.assertEqual(streams.put_calls, 0)

        def forbidden_fetch(*args):
            raise AssertionError("fetch must not be called")
        archive = ColumnArchive(manifest, forbidden_fetch)
        self.assertEqual(archive.positions(), ())
        with self.assertRaises(ValueError):
            archive.read_group((1, 0), ["key"])

    def test_constructor_and_positions_never_fetch(self):
        store = make_store(self.path, group_rows())
        streams = Streams()
        manifest = store.export_archive(["key", "payload", "note"], streams.put)

        def forbidden_fetch(*args):
            raise AssertionError("fetch must not be called")
        archive = ColumnArchive(manifest, forbidden_fetch)
        self.assertEqual(archive.positions(), ((1, 0),))
        with self.assertRaises(ValueError):
            ColumnArchive(manifest, None)

    def test_malformed_manifests_are_rejected(self):
        store = make_store(self.path, group_rows())
        streams = Streams()
        manifest = bytearray(store.export_archive(["key"], streams.put))
        fetch = streams.fetch
        for bad in (b"", b"CLA1", b"XXXX" + bytes(manifest[4:]),
                    bytes(manifest[:20]), "not-bytes"):
            with self.assertRaises(ValueError, msg=repr(bad)[:40]):
                ColumnArchive(bad, fetch)
        broken = bytearray(manifest)
        broken[9] ^= 0xFF  # corrupt the JSON header
        with self.assertRaises(ValueError):
            ColumnArchive(bytes(broken), fetch)
        header_length = int.from_bytes(manifest[4:8], "big")
        truncated = bytes(manifest[:8 + header_length])  # drop the whole table tail
        with self.assertRaises(ValueError):
            ColumnArchive(truncated, fetch)

    def test_read_group_argument_validation(self):
        store = make_store(self.path, group_rows())
        streams = Streams()
        archive = ColumnArchive(store.export_archive(["key", "payload", "note"], streams.put),
                                streams.fetch)
        for bad_position in ((1,), (1, 0, 0), ("1", 0), (1, True), [1, 0], (2, 0), (1, 1)):
            with self.assertRaises(ValueError, msg=repr(bad_position)):
                archive.read_group(bad_position, ["key"])
        for bad_projection in ((), ["key", "key"], ["missing"], ["key", 1]):
            with self.assertRaises(ValueError, msg=repr(bad_projection)):
                archive.read_group((1, 0), bad_projection)
        for bad_where in (("missing", 1), ("key", "not-an-int"), ("payload", 1)):
            with self.assertRaises(ValueError, msg=repr(bad_where)):
                archive.read_group((1, 0), ["key"], where=bad_where)

    def test_corrupt_selected_column_fails_export_others_are_unread(self):
        store = make_store(self.path, group_rows())
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE group_columns SET encoded = 'broken' WHERE name = 'payload'")
        with self.assertRaises(CorruptColumn):
            store.export_archive(["key", "payload"], Streams().put)
        streams = Streams()  # the damaged column is simply not selected
        manifest = store.export_archive(["key", "note"], streams.put)
        archive = ColumnArchive(manifest, streams.fetch)
        self.assertEqual(archive.read_group((1, 0), ["key"], where=("key", 7)), ((7,),))

    def test_retired_groups_are_not_archived(self):
        store = make_store(self.path, group_rows())
        second = store.append(group_rows("later"))
        store.retire(second)
        streams = Streams()
        archive = ColumnArchive(store.export_archive(["key"], streams.put), streams.fetch)
        self.assertEqual(archive.positions(), ((1, 0),))


class LegacyOnboardingTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"

    def _legacy_store(self, rows):
        legacy = ColumnStore(self.path, SCHEMA)
        legacy.append(rows)
        return ColumnStore(self.path, SCHEMA, group_rows=ROWS_PER_GROUP, group_limit=8)

    def test_onboarded_groups_archive_and_query(self):
        store = self._legacy_store(group_rows())
        streams = Streams()
        archive = ColumnArchive(store.export_archive(["key", "payload", "note"], streams.put),
                                streams.fetch)
        self.assertEqual(archive.positions(), ((1, 0),))
        self.assertEqual(archive.read_group((1, 0), ["payload"], where=("key", 10)),
                         ((payload_text(10),),))

    def test_oversized_legacy_values_reject_the_selection(self):
        rows = [{"key": 1, "payload": "x" * 2000, "note": "ok"},
                {"key": 2, "payload": "fine", "note": None}]
        store = self._legacy_store(rows)
        with self.assertRaises(ValueError):
            store.export_archive(["key", "payload"], Streams().put)
        streams = Streams()  # leaving the oversized column out exports fine
        archive = ColumnArchive(store.export_archive(["key", "note"], streams.put), streams.fetch)
        self.assertEqual(archive.read_group((1, 0), ["note"], where=("key", 2)), ((None,),))

    def test_out_of_range_legacy_int_rejects_the_selection(self):
        store = self._legacy_store([{"key": 2 ** 63, "payload": "p", "note": "n"}])
        with self.assertRaises(ValueError):
            store.export_archive(["key"], Streams().put)


class AcceptanceScenarioOneTest(unittest.TestCase):
    """One 64-row group, WAL snapshot isolation, fault-domain rotation, 12 KiB budget."""

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"
        self.other_path = Path(directory.name) / "other.db"

    def _export_with_concurrent_append(self):
        store = make_store(self.path, group_rows())
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("PRAGMA journal_mode=WAL")
        streams = Streams()
        appended = []

        def put(shard, column, data):
            streams.put(shard, column, data)
            if not appended:
                appended.append(True)
                # Another connection appends a full group mid-export, after the first put.
                ColumnStore(self.path, SCHEMA).append(group_rows("late"))

        manifest = store.export_archive(["key", "payload", "note"], put)
        self.assertTrue(appended, "the concurrent append did not happen")
        return store, streams, manifest

    def test_scenario_one(self):
        store, streams, manifest = self._export_with_concurrent_append()

        # The manifest only lists the group visible when the export started.
        probe = ColumnArchive(manifest, streams.fetch)
        self.assertEqual(probe.positions(), ((1, 0),))
        # The original store keeps serving through its own interface, late group included.
        self.assertEqual(len(store.scan(["key"])), 2 * ROWS_PER_GROUP)

        # Metering: L = 64 * (4 + 1024), G = 1; per-shard and total bounds hold.
        metered = ROWS_PER_GROUP * (4 + 1024)
        for shard in range(3):
            written = streams.put_bytes("payload", shard)
            self.assertLessEqual(written, 3 * metered // 4 + 4096)
            self.assertGreater(written, 0)
        total = streams.put_bytes("payload")
        self.assertLessEqual(total, 2 * metered + 4096)
        self.assertGreaterEqual(total, metered)
        print(f"\n[场景1] payload 每故障域写入 "
              f"{[streams.put_bytes('payload', s) for s in range(3)]} 字节，"
              f"累计 {total}（上限 每域 {3 * metered // 4 + 4096} / 总计 {2 * metered + 4096}）")

        # A second archive with identical positions but different projection values.
        other_store = make_store(self.other_path, group_rows("alien"))
        alien_streams = Streams()
        alien_manifest = other_store.export_archive(["key", "payload", "note"], alien_streams.put)
        self.assertEqual(ColumnArchive(alien_manifest, alien_streams.fetch).positions(), ((1, 0),))

        # The original library is gone; the archive serves on its own.
        for suffix in ("", "-wal", "-shm"):
            try:
                os.remove(str(self.path) + suffix)
            except FileNotFoundError:
                pass

        budget = 12 * 1024
        for variant in ("dead", "alien"):
            for failed_shard in range(3):
                for key in (0, 32, 63):  # head, middle and tail single-row hits
                    if variant == "dead":
                        fetch = streams.dead_fetch(failed_shard)
                    else:
                        fetch = streams.alien_fetch(alien_streams, failed_shard)
                    archive = ColumnArchive(manifest, fetch)
                    before = streams.requested("payload")
                    rows = archive.read_group((1, 0), ["note", "payload"], where=("key", key))
                    cost = streams.requested("payload") - before
                    expected_note = None if key % 3 == 0 else f"note-{key}"
                    self.assertEqual(rows, ((expected_note, payload_text(key)),),
                                     (variant, failed_shard, key))
                    self.assertLessEqual(cost, budget, (variant, failed_shard, key, cost))
                    print(f"[场景1] {variant} 域{failed_shard} 失效，key={key} 命中一行，"
                          f"payload 请求 {cost} 字节（≤ {budget}）")

        # Full-group delivery keeps the original row order, Nones included.
        archive = ColumnArchive(manifest, streams.dead_fetch(2))
        rows = archive.read_group((1, 0), ["key", "note", "payload"])
        self.assertEqual(len(rows), ROWS_PER_GROUP)
        for index, (key, note, payload) in enumerate(rows):
            self.assertEqual(key, index)
            self.assertEqual(note, None if index % 3 == 0 else f"note-{index}")
            self.assertEqual(payload, payload_text(index))


class AcceptanceScenarioTwoTest(unittest.TestCase):
    """Lost projection media, not_archived selection, and put failure/retry."""

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"
        self.other_path = Path(directory.name) / "other.db"
        self.store = make_store(self.path, group_rows())
        self.streams = Streams()
        self.manifest = self.store.export_archive(["key", "payload", "note"], self.streams.put)

    def _no_payload_fetch(self, streams):
        def fetch(shard, column, offset, length):
            streams.fetch_requests[(shard, column)] += length
            if column == "payload":
                raise OSError("payload media lost in all domains")
            return streams.fetch(shard, column, offset, length)
        return fetch

    def test_unreadable_and_no_match(self):
        streams = self.streams
        archive = ColumnArchive(self.manifest, self._no_payload_fetch(streams))
        # No match: empty result without a single payload request.
        self.assertEqual(archive.read_group((1, 0), ["payload"], where=("key", 10_000)), ())
        self.assertEqual(streams.requested("payload"), 0)
        # Match: the group and column are located, reason is unreadable.
        with self.assertRaises(ArchiveUnavailable) as caught:
            archive.read_group((1, 0), ["payload"], where=("key", 5))
        error = caught.exception
        self.assertEqual((error.position, error.column, error.reason),
                         ((1, 0), "payload", "unreadable"))
        print(f"\n[场景2] 三域 payload 全丢：命中时报 {error.reason} "
              f"position={error.position} column={error.column}；无命中返回 () 且 payload 请求 0 字节")

    def test_wrong_bytes_cannot_be_delivered(self):
        other_store = make_store(self.other_path, group_rows("alien"))
        alien = Streams()
        other_store.export_archive(["key", "payload", "note"], alien.put)

        def fetch(shard, column, offset, length):
            if column == "payload":
                blob = alien.data.get((shard, column), b"")
                return bytes(blob[offset:offset + length])
            return self.streams.fetch(shard, column, offset, length)

        archive = ColumnArchive(self.manifest, fetch)
        with self.assertRaises(ArchiveUnavailable) as caught:
            archive.read_group((1, 0), ["payload"], where=("key", 5))
        self.assertEqual(caught.exception.reason, "unreadable")
        print(f"[场景2] 三域 payload 交回他档字节：{caught.exception.reason}，错误字节未交付")

    def test_not_archived_selection(self):
        streams = Streams()
        manifest = self.store.export_archive(["key", "note"], streams.put)  # payload left out
        archive = ColumnArchive(manifest, streams.fetch)
        with self.assertRaises(ArchiveUnavailable) as caught:
            archive.read_group((1, 0), ["payload"], where=("key", 5))
        self.assertEqual((caught.exception.position, caught.exception.column,
                          caught.exception.reason), ((1, 0), "payload", "not_archived"))
        self.assertEqual(archive.read_group((1, 0), ["payload"], where=("key", 10_000)), ())
        self.assertEqual(archive.read_group((1, 0), ["note"], where=("key", 5)), (("note-5",),))
        # Legality is judged separately from archiving: bad params stay ValueError.
        with self.assertRaises(ValueError):
            archive.read_group((1, 0), ["payload"], where=("key", "not-an-int"))
        with self.assertRaises(ValueError):
            archive.read_group((1, 0), ["missing"], where=("key", 5))
        print(f"[场景2] 省去 payload 重新封存：命中时报 {caught.exception.reason}，无命中仍返回 ()")

    def test_put_failure_hides_the_manifest_and_retry_works(self):
        class MediaFull(Exception):
            pass

        attempts = []

        def flaky_put(shard, column, data):
            attempts.append((shard, column))
            if len(attempts) >= 3:
                raise MediaFull("domain disk full")

        with self.assertRaises(MediaFull):
            self.store.export_archive(["key", "payload"], flaky_put)
        fresh = Streams()  # the caller drops the half-written streams and retries with new ones
        manifest = self.store.export_archive(["key", "payload"], fresh.put)
        archive = ColumnArchive(manifest, fresh.fetch)
        self.assertEqual(archive.read_group((1, 0), ["payload"], where=("key", 1)),
                         ((payload_text(1),),))
        print(f"[场景2] 第 3 次 put 抛 MediaFull，调用方收不到清单；换新流重试后查询成功")


class QuerySemanticsTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"
        rows = [{"key": index,
                 "payload": payload_text(index),
                 "note": None if index % 2 == 0 else f"n{index}"}
                for index in range(2 * ROWS_PER_GROUP)]  # two groups
        self.store = ColumnStore(self.path, SCHEMA, group_rows=ROWS_PER_GROUP, group_limit=8)
        self.store.append(rows)
        self.streams = Streams()
        self.manifest = self.store.export_archive(["key", "payload", "note"], self.streams.put)
        self.archive = ColumnArchive(self.manifest, self.streams.fetch)

    def test_positions_and_projection_order(self):
        self.assertEqual(self.archive.positions(), ((1, 0), (1, 1)))
        rows = self.archive.read_group((1, 1), ["note", "key"], where=("key", ROWS_PER_GROUP + 1))
        self.assertEqual(rows, ((f"n{ROWS_PER_GROUP + 1}", ROWS_PER_GROUP + 1),))

    def test_none_predicate_and_none_projection(self):
        rows = self.archive.read_group((1, 0), ["key"], where=("note", None))
        self.assertEqual(rows, tuple((index,) for index in range(0, ROWS_PER_GROUP, 2)))
        rows = self.archive.read_group((1, 0), ["note"], where=("key", 2))
        self.assertEqual(rows, ((None,),))

    def test_filter_column_shared_with_projection(self):
        rows = self.archive.read_group((1, 0), ["payload", "key"], where=("key", 9))
        self.assertEqual(rows, ((payload_text(9), 9),))

    def test_full_group_without_predicate(self):
        rows = self.archive.read_group((1, 1), ["key"])
        self.assertEqual(rows, tuple((index,) for index in range(ROWS_PER_GROUP, 2 * ROWS_PER_GROUP)))

    def test_short_reads_are_tolerated_like_a_dead_domain(self):
        def short_fetch(shard, column, offset, length):
            if shard == 0:
                return b"\x00" * (length - 1)  # short read: fewer bytes than requested
            return self.streams.fetch(shard, column, offset, length)

        archive = ColumnArchive(self.manifest, short_fetch)
        self.assertEqual(archive.read_group((1, 0), ["payload"], where=("key", 4)),
                         ((payload_text(4),),))

    def test_results_match_the_original_scan(self):
        # No predicate: concatenating both groups must equal the original scan.
        archived = tuple(row for position in self.archive.positions()
                         for row in self.archive.read_group(position, ["key", "note", "payload"]))
        self.assertEqual(archived, self.store.scan(["key", "note", "payload"]))
        # Single-row hit: its group alone delivers exactly what scan returns.
        self.assertEqual(self.archive.read_group((1, 0), ["payload"], where=("key", 3)),
                         self.store.scan(["payload"], where=("key", 3)))
        # None predicate matches in both groups; concatenation preserves scan order.
        archived_none = tuple(row for position in self.archive.positions()
                              for row in self.archive.read_group(position, ["key"],
                                                                 where=("note", None)))
        self.assertEqual(archived_none, self.store.scan(["key"], where=("note", None)))


if __name__ == "__main__":
    unittest.main()
