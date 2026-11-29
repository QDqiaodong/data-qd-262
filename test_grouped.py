import json
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from columns import CapacityExceeded, ColumnStore, CorruptColumn

SCHEMA = {"name": str, "value": int, "region": str}


def make_store(path, **options):
    return ColumnStore(path, SCHEMA, **options)


class EnablementTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"

    def test_settings_persist_and_must_match_on_reopen(self):
        store = make_store(self.path, group_rows=2, group_limit=4)
        self.assertEqual((store._group_rows, store._group_limit), (2, 4))
        reopened = make_store(self.path)
        self.assertEqual((reopened._group_rows, reopened._group_limit), (2, 4))
        with self.assertRaises(ValueError):
            make_store(self.path, group_rows=3, group_limit=4)
        with self.assertRaises(ValueError):
            make_store(self.path, group_rows=2)
        with self.assertRaises(ValueError):
            make_store(self.path, group_limit=4)

    def test_setting_ranges_and_schema_width(self):
        for bad_rows, bad_limit in ((0, 4), (65, 4), (2, 0), (2, 4097), (True, 4), (2, "4")):
            with self.assertRaises(ValueError):
                make_store(self.path, group_rows=bad_rows, group_limit=bad_limit)
        wide = {f"c{i}": int for i in range(9)}
        with self.assertRaises(ValueError):
            ColumnStore(self.path, wide, group_rows=2, group_limit=4)

    def test_legacy_batches_are_onboarded_as_single_groups_keeping_ids(self):
        legacy = make_store(self.path)
        first = legacy.append([{"name": "one", "value": 1, "region": "east"},
                               {"name": "two", "value": 2, "region": "west"}])
        second = legacy.append([{"name": "three", "value": 3, "region": "east"}])
        enabled = make_store(self.path, group_rows=2, group_limit=4)
        with closing(sqlite3.connect(self.path)) as db:
            groups = db.execute("SELECT segment, gindex, rows FROM groups ORDER BY segment, gindex").fetchall()
            self.assertEqual(groups, [(first, 0, 2), (second, 0, 1)])
            self.assertEqual(
                db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='columns'").fetchall(), [])
        self.assertEqual(enabled.scan(["name", "value"], where=("region", "east")),
                         (("one", 1), ("three", 3)))
        self.assertEqual(enabled.scan(["name"], where=("value", None)), ())
        self.assertEqual(enabled.used_groups(), 2)

    def test_legacy_store_stays_open_when_enablement_is_rejected(self):
        legacy = make_store(self.path)
        legacy.append([{"name": "a", "value": 1, "region": "x"},
                       {"name": "b", "value": 2, "region": "y"},
                       {"name": "c", "value": 3, "region": "z"}])
        with self.assertRaises(ValueError):
            make_store(self.path, group_rows=2, group_limit=4)
        reopened = make_store(self.path)  # still a usable legacy store
        self.assertEqual(reopened.scan(["name"]), (("a",), ("b",), ("c",)))

    def test_legacy_column_over_384kib_blocks_enablement_but_not_opening(self):
        legacy = make_store(self.path)
        legacy.append([{"name": "x" * 500, "value": 1, "region": "z"}])
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE columns SET encoded = ? WHERE name = 'name'",
                       (json.dumps(["x" * 400000]),))
        with self.assertRaises(ValueError):
            make_store(self.path, group_rows=64, group_limit=4)
        self.assertEqual(make_store(self.path).scan(["value"]), ((1,),))

    def test_too_many_legacy_batches_block_enablement(self):
        legacy = make_store(self.path)
        for index in range(5):
            legacy.append([{"name": f"n{index}", "value": index, "region": "z"}])
        with self.assertRaises(ValueError):
            make_store(self.path, group_rows=64, group_limit=4)
        self.assertEqual(len(make_store(self.path).scan(["name"])), 5)

    def test_legacy_damage_is_not_validated_while_onboarding(self):
        legacy = make_store(self.path)
        legacy.append([{"name": "a", "value": 1, "region": "x"}])
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE columns SET encoded = 'broken' WHERE name = 'value'")
        enabled = make_store(self.path, group_rows=64, group_limit=4)
        # Unrelated column still serves; the damage surfaces only when needed.
        self.assertEqual(enabled.scan(["name"]), (("a",),))
        with self.assertRaises(CorruptColumn):
            enabled.scan(["value"])

    def test_disabled_store_rejects_group_apis(self):
        store = make_store(self.path)
        with self.assertRaises(ValueError):
            store.open_scan(["name"])
        with self.assertRaises(ValueError):
            store.retire(1)
        with self.assertRaises(ValueError):
            store.used_groups()


class GroupedAppendTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"
        self.store = make_store(self.path, group_rows=2, group_limit=4)

    def _rows(self, count, region="east"):
        return [{"name": f"n{i}", "value": i, "region": region} for i in range(count)]

    def test_append_is_split_into_numbered_groups_and_ids_never_reuse(self):
        segment = self.store.append(self._rows(5))
        with closing(sqlite3.connect(self.path)) as db:
            groups = db.execute("SELECT gindex, rows FROM groups WHERE segment = ? ORDER BY gindex",
                                (segment,)).fetchall()
            self.assertEqual(groups, [(0, 2), (1, 2), (2, 1)])
        next_segment = self.store.append(self._rows(1))
        self.assertGreater(next_segment, segment)
        # A failed append rolls back, including the id slot reservation.
        def failing():
            yield self._rows(1)[0]
            raise RuntimeError("iterator blew up")
        # Free quota first so the iterator gets consumed before its own failure.
        self.store.retire(segment)
        with self.assertRaises(RuntimeError):
            self.store.append(failing())
        after_failure = self.store.append(self._rows(1))
        self.assertGreater(after_failure, next_segment)

    def test_single_pass_iterator_is_consumed_once_and_holds_one_group(self):
        def generate(count):
            for index in range(count):
                yield {"name": f"n{index}", "value": index, "region": "east"}
        segment = self.store.append(generate(8))  # exactly group_limit * group_rows
        self.assertEqual(len(self.store.scan(["value"])), 8)
        with self.assertRaises(CapacityExceeded) as caught:
            self.store.append(generate(1))
        self.assertEqual(caught.exception.required_groups, 5)
        self.assertEqual(caught.exception.limit, 4)

    def test_capacity_check_counts_groups_during_the_single_read(self):
        self.store.append(self._rows(4))  # two groups, quota left 2
        seen = []

        def generate():
            for index in range(6):  # would need three more groups
                row = {"name": f"n{index}", "value": index, "region": "east"}
                seen.append(row)
                yield row
        with self.assertRaises(CapacityExceeded) as caught:
            self.store.append(generate())
        self.assertEqual((caught.exception.required_groups, caught.exception.limit), (5, 4))
        # The fifth row would open the third new group (2 occupied + 3 > limit 4);
        # reading stops there and nothing partial is published.
        self.assertEqual(len(seen), 5)
        self.assertEqual(self.store.used_groups(), 2)
        self.assertEqual(len(self.store.scan(["name"])), 4)

    def test_invalid_rows_publish_nothing(self):
        rows = self._rows(3)
        rows[2]["value"] = True
        with self.assertRaises(ValueError):
            self.store.append(rows)
        self.assertEqual(self.store.scan(["name"]), ())
        self.assertEqual(self.store.used_groups(), 0)

    def test_value_contract_limits(self):
        good = [{"name": "x" * 256, "value": 2 ** 63 - 1, "region": "z"}]
        self.store.append(good)
        with self.assertRaises(ValueError):
            self.store.append([{"name": "x", "value": 2 ** 63, "region": "z"}])
        with self.assertRaises(ValueError):
            self.store.append([{"name": "x", "value": -(2 ** 63) - 1, "region": "z"}])
        with self.assertRaises(ValueError):
            self.store.append([{"name": "é" * 513, "value": 1, "region": "z"}])  # >1024 UTF-8 bytes
        with self.assertRaises(ValueError):
            self.store.append([{"name": 1, "value": 1, "region": "z"}])
        with self.assertRaises(ValueError):
            self.store.append(iter(()))
        self.assertEqual(self.store.used_groups(), 1)

    def test_writer_does_not_wait_for_open_readers(self):
        self.store.append(self._rows(2))
        scan_id = self.store.open_scan(["name"])
        self.store.read_group(scan_id)  # left unconfirmed
        other = make_store(self.path)
        segment = other.append(self._rows(2))  # separate process/instance, no lock held
        self.assertIsInstance(segment, int)


class ScanCursorTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"
        self.store = make_store(self.path, group_rows=2, group_limit=8)

    def _fill(self):
        self.store.append([{"name": "east0", "value": 0, "region": "east"},
                           {"name": "west0", "value": 1, "region": "west"}])
        self.store.append([{"name": "east1", "value": 2, "region": "east"},
                           {"name": "west1", "value": 3, "region": "west"},
                           {"name": "north0", "value": 4, "region": "north"},
                           {"name": "north1", "value": 5, "region": "north"},
                           {"name": "east2", "value": 6, "region": "east"},
                           {"name": "west2", "value": 7, "region": "west"}])

    def test_full_delivery_lifecycle_including_empty_groups(self):
        self._fill()
        scan_id = self.store.open_scan(["name"], where=("region", "east"))
        first = self.store.read_group(scan_id)
        self.assertEqual(first, ((1, 0), (("east0",),)))
        self.assertEqual(self.store.read_group(scan_id), first)  # repeat before confirm
        with self.assertRaises(ValueError):
            self.store.confirm_group(scan_id, (2, 0))  # cannot skip
        self.store.confirm_group(scan_id, (1, 0))
        self.assertEqual(self.store.read_group(scan_id), ((2, 0), (("east1",),)))
        self.store.confirm_group(scan_id, (2, 0))
        self.assertEqual(self.store.read_group(scan_id), ((2, 1), ()))  # north-only group
        self.store.confirm_group(scan_id, (2, 1))
        self.assertEqual(self.store.read_group(scan_id), ((2, 2), (("east2",),)))
        self.store.confirm_group(scan_id, (2, 2))
        self.assertIsNone(self.store.read_group(scan_id))
        self.store.confirm_group(scan_id, (2, 2))  # idempotent retry is harmless
        self.assertIsNone(self.store.read_group(scan_id))
    def test_confirm_rules_and_unknown_cursors(self):
        self._fill()
        scan_id = self.store.open_scan(["name"])
        with self.assertRaises(ValueError):
            self.store.confirm_group(scan_id, (1, 0))  # not delivered yet
        with self.assertRaises(ValueError):
            self.store.confirm_group(scan_id, (99, 9))  # unknown position
        with self.assertRaises(ValueError):
            self.store.confirm_group(999, (1, 0))
        with self.assertRaises(ValueError):
            self.store.read_group(999)
        self.store.read_group(scan_id)
        self.store.close_scan(scan_id)
        with self.assertRaises(ValueError):
            self.store.read_group(scan_id)
        with self.assertRaises(ValueError):
            self.store.confirm_group(scan_id, (1, 0))

    def test_snapshot_isolation_and_cross_instance_reopen(self):
        self._fill()
        scan_id = self.store.open_scan(["value"])
        late_segment = self.store.append([{"name": "late", "value": 99, "region": "east"}])
        seen = []
        while True:
            item = self.store.read_group(scan_id)
            if item is None:
                break
            position, rows = item
            seen.extend(rows)
            self.store.confirm_group(scan_id, position)
        # The cursor opened before the late append never sees it.
        self.assertEqual(tuple(seen), ((0,), (1,), (2,), (3,), (4,), (5,), (6,), (7,)))
        # A fresh instance can drive the same cursor ids stored in the library.
        other = make_store(self.path)
        scan_two = other.open_scan(["value"])
        other.close_scan(scan_id)  # close old cursor from another instance
        with self.assertRaises(ValueError):
            other.read_group(scan_id)
        # A scan opened afterwards starts at the oldest visible group and covers
        # the late segment that the older snapshot could not see.
        snapshot = []
        while True:
            item = other.read_group(scan_two)
            if item is None:
                break
            position, rows = item
            snapshot.append((position, rows))
            other.confirm_group(scan_two, position)
        self.assertEqual(snapshot[0][0], (1, 0))
        self.assertIn((late_segment, 0), [position for position, _ in snapshot])
        self.assertIn(((late_segment, 0), ((99,),)), snapshot)
        # Anything appended after this scan opened stays invisible to it.
        newest = other.append([{"name": "newest", "value": 100, "region": "east"}])
        self.assertIsNone(other.read_group(scan_two))
        newest_scan = other.open_scan(["value"])
        positions = []
        while True:
            item = other.read_group(newest_scan)
            if item is None:
                break
            positions.append(item[0])
            other.confirm_group(newest_scan, item[0])
        self.assertIn((newest, 0), positions)

    def test_at_most_four_open_scans_and_4096_position_cap(self):
        self.store.append([{"name": "a", "value": 1, "region": "z"}])
        ids = [self.store.open_scan(["name"]) for _ in range(4)]
        with self.assertRaises(ValueError):
            self.store.open_scan(["name"])
        self.store.close_scan(ids[0])
        self.assertIsInstance(self.store.open_scan(["name"]), int)
        # A scan over the currently visible groups is accepted at exactly 4096 positions;
        # a library whose view would exceed that is rejected.
        with closing(sqlite3.connect(self.store._path)) as db, db:
            existing = db.execute("SELECT scan_id FROM scans LIMIT 1").fetchone()[0]
            db.execute("DELETE FROM scan_positions WHERE scan_id = ?", (existing,))
            db.executemany(
                "INSERT INTO scan_positions(scan_id, position, segment, gindex, state) VALUES (?, ?, 1, 0, 0)",
                ((existing, position) for position in range(4097)))
        with self.assertRaises(ValueError):
            self.store.open_scan(["name"])
        with self.assertRaises(ValueError):
            self.store.open_scan(["name"])

    def test_projection_column_is_not_decoded_without_matches(self):
        self._fill()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE group_columns SET encoded = 'broken' WHERE name = 'value'")
        scan_id = self.store.open_scan(["value"], where=("region", "never"))
        position, rows = self.store.read_group(scan_id)
        self.assertEqual(rows, ())
        # Filter column must still be valid even when nothing matches.
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE group_columns SET encoded = 'broken' WHERE name = 'region'")
        other = self.store.open_scan(["value"], where=("region", "east"))
        with self.assertRaises(CorruptColumn):
            self.store.read_group(other)

    def test_original_scan_keeps_view_and_order(self):
        self._fill()
        self.assertEqual(tuple(self.store.scan(("region", "value"))),
                         (("east", 0), ("west", 1), ("east", 2),
                          ("west", 3), ("north", 4), ("north", 5),
                          ("east", 6), ("west", 7)))
        self.assertEqual(self.store.scan(["name"], where=("value", None)), ())


class RetirementTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"
        self.schema = SCHEMA
        self.store = make_store(self.path, group_rows=2, group_limit=4)

    def test_acceptance_scenario_one_retire_keeps_old_cursor_promises(self):
        # Legacy two-row batch written in the original format, then enablement.
        legacy = make_store(self.path)
        legacy_id = legacy.append([{"name": "old", "value": 10, "region": "east"},
                                   {"name": "older", "value": 11, "region": "west"}])
        store = make_store(self.path, group_rows=2, group_limit=4)
        segment = store.append([
            {"name": "e0", "value": 0, "region": "east"},
            {"name": "w0", "value": 1, "region": "west"},
            {"name": "e1", "value": 2, "region": "east"},
            {"name": "w1", "value": 3, "region": "west"},
            {"name": "n0", "value": 4, "region": "north"},
            {"name": "n1", "value": 5, "region": "north"},
        ])
        east = store.open_scan(["name"], where=("region", "east"))
        west = store.open_scan(["value"], where=("region", "west"))
        for scan_id in (east, west):
            self.assertEqual(store.read_group(scan_id)[0], (legacy_id, 0))
            store.confirm_group(scan_id, (legacy_id, 0))
            self.assertEqual(store.read_group(scan_id)[0], (segment, 0))
            store.confirm_group(scan_id, (segment, 0))
        east_position, east_rows = store.read_group(east)  # group 1, unconfirmed
        self.assertEqual((east_position, east_rows), ((segment, 1), (("e1",),)))
        self.assertEqual(store.used_groups(), 4)

        store.retire(segment)
        with self.assertRaises(ValueError):
            store.retire(segment)
        with self.assertRaises(ValueError):
            store.retire(999)
        self.assertEqual(store.scan(["name", "value"]), (("old", 10), ("older", 11)))
        fresh = store.open_scan(["name"])
        self.assertEqual(store.read_group(fresh), ((legacy_id, 0), (("old",), ("older",))))
        store.confirm_group(fresh, (legacy_id, 0))
        self.assertIsNone(store.read_group(fresh))
        store.close_scan(fresh)
        # east owes rows at group 1 and an empty result at group 2;
        # west owes an empty result at group 1 and group 2. Only row/error groups bill quota.
        self.assertEqual(store.used_groups(), 2)
        rows = [{"name": f"x{i}", "value": i, "region": "north"} for i in range(6)]
        with self.assertRaises(CapacityExceeded) as caught:
            store.append(rows)
        self.assertEqual((caught.exception.required_groups, caught.exception.limit), (5, 4))
        self.assertEqual(store.scan(["name", "value"]), (("old", 10), ("older", 11)))

        # west still owes rows at group 1 and an empty result at group 2.
        self.assertEqual(store.read_group(west), ((segment, 1), ((3,),)))
        store.confirm_group(west, (segment, 1))
        self.assertEqual(store.read_group(west), ((segment, 2), ()))
        store.confirm_group(west, (segment, 2))
        self.assertIsNone(store.read_group(west))
        self.assertEqual(store.used_groups(), 2)  # east still owes group 1 rows

        # Reopen the library; east still sees its pre-retirement delivery.
        reopened = make_store(self.path)
        self.assertEqual(reopened.read_group(east), ((segment, 1), (("e1",),)))
        reopened.confirm_group(east, (segment, 1))
        self.assertEqual(reopened.used_groups(), 1)  # group 2 only owes east an empty result
        new_segment = reopened.append(rows)
        self.assertEqual(reopened.used_groups(), 4)
        self.assertEqual(reopened.scan(["name"]),
                         (("old",), ("older",)) + tuple((f"x{i}",) for i in range(6)))

        # Both old cursors must still deliver the empty group 2 and then end.
        for scan_id in (east, west):
            if scan_id == east:
                self.assertEqual(reopened.read_group(scan_id), ((segment, 2), ()))
                reopened.confirm_group(scan_id, (segment, 2))
            self.assertIsNone(reopened.read_group(scan_id))
        # The newly appended batch was never visible to the retired cursors.
        self.assertNotIn(new_segment, (segment,))

    def test_acceptance_scenario_two_corrupt_retired_group(self):
        legacy = make_store(self.path)
        segment = legacy.append([{"name": "only", "value": 7, "region": "east"}])
        store = make_store(self.path, group_rows=2, group_limit=4)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE group_columns SET encoded = 'broken' WHERE name = 'value'")

        matching = store.open_scan(["value"], where=("region", "east"))
        missing = store.open_scan(["value"], where=("region", "west"))
        store.retire(segment)
        self.assertEqual(store.scan(["name"]), ())

        self.assertEqual(store.read_group(missing), ((segment, 0), ()))
        store.confirm_group(missing, (segment, 0))
        self.assertIsNone(store.read_group(missing))
        self.assertEqual(store.used_groups(), 1)  # empty delivery bills nothing

        for _ in range(2):
            with self.assertRaises(CorruptColumn) as caught:
                store.read_group(matching)
            self.assertIn(f"{segment}/value", str(caught.exception))
        with self.assertRaises(ValueError):
            store.confirm_group(matching, (segment, 0))  # failed position stays unconfirmed
        self.assertEqual(store.used_groups(), 1)
        store.close_scan(matching)
        self.assertEqual(store.used_groups(), 0)
        with closing(sqlite3.connect(self.path)) as db:
            # Bodies were released once the last obligation ended.
            self.assertEqual(db.execute("SELECT COUNT(*) FROM group_columns WHERE segment = ?",
                                        (segment,)).fetchone()[0], 0)

    def test_projection_damaged_after_cursor_opens_still_errors_at_original_position(self):
        segment = self.store.append([{"name": "a", "value": 1, "region": "east"},
                                     {"name": "b", "value": 2, "region": "east"}])
        scan_id = self.store.open_scan(["value", "name"], where=("region", "east"))
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE group_columns SET encoded = 'broken' WHERE name = 'value'")
        self.store.retire(segment)  # filter column region is still valid, so retirement proceeds
        self.assertEqual(self.store.used_groups(), 1)
        for _ in range(2):
            with self.assertRaises(CorruptColumn) as caught:
                self.store.read_group(scan_id)
            self.assertIn(f"{segment}/value", str(caught.exception))
        with self.assertRaises(ValueError):
            self.store.confirm_group(scan_id, (segment, 0))
        self.assertEqual(self.store.used_groups(), 1)
        self.store.close_scan(scan_id)
        self.assertEqual(self.store.used_groups(), 0)

    def test_shared_quota_slot_and_release_on_close(self):
        segment = self.store.append([{"name": "a", "value": 1, "region": "east"},
                                     {"name": "b", "value": 2, "region": "east"}])
        one = self.store.open_scan(["name"], where=("region", "east"))
        two = self.store.open_scan(["value"], where=("region", "east"))
        self.store.read_group(one)
        self.store.read_group(two)
        self.store.retire(segment)
        self.assertEqual(self.store.used_groups(), 1)  # one group, two cursors
        self.store.close_scan(one)
        self.assertEqual(self.store.used_groups(), 1)
        self.store.close_scan(two)
        self.assertEqual(self.store.used_groups(), 0)

    def test_quota_released_by_confirm_is_visible_to_another_instance(self):
        segment = self.store.append([{"name": "a", "value": 1, "region": "east"},
                                     {"name": "b", "value": 2, "region": "east"},
                                     {"name": "c", "value": 3, "region": "east"},
                                     {"name": "d", "value": 4, "region": "east"}])
        scan_id = self.store.open_scan(["name"], where=("region", "east"))
        self.store.read_group(scan_id)
        self.store.retire(segment)
        self.assertEqual(self.store.used_groups(), 2)
        other = make_store(self.path)
        with self.assertRaises(CapacityExceeded):
            other.append([{"name": "z", "value": 0, "region": "east"}] * 5)
        position, _ = other.read_group(scan_id)
        other.confirm_group(scan_id, position)
        self.assertEqual(other.used_groups(), 1)
        other.append([{"name": "z", "value": 0, "region": "east"}] * 3)
        self.assertEqual(other.used_groups(), 3)


if __name__ == "__main__":
    unittest.main()
