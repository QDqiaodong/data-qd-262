import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from columns import ColumnStore, CorruptColumn


class ColumnStoreTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "columns.db"
        self.schema = {"name": str, "value": int, "region": str}
        self.store = ColumnStore(self.path, self.schema)

    def test_aligned_filter_matches_across_reopened_segments(self):
        self.store.append([{"name": "one", "value": 1, "region": "east"},
                           {"name": "two", "value": None, "region": "west"}])
        self.store.append([{"name": "three", "value": 3, "region": "east"}])
        reopened = ColumnStore(self.path, self.schema)
        self.assertEqual(reopened.scan(["value", "name"], where=("region", "east")), ((1, "one"), (3, "three")))
        self.assertEqual(reopened.scan(["name"], where=("value", None)), (("two",),))
        with self.assertRaises(ValueError):
            ColumnStore(self.path, {"name": int})

    def test_only_needed_columns_are_decoded_and_damage_is_visible(self):
        self.store.append([{"name": "one", "value": 1, "region": "east"}])
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE columns SET encoded = 'broken' WHERE name = 'value'")
        self.assertEqual(self.store.scan(["name"], where=("region", "east")), (("one",),))
        self.assertEqual(self.store.scan(["value"], where=("region", "west")), ())
        with self.assertRaises(CorruptColumn):
            self.store.scan(["value"], where=("region", "east"))

    def test_batch_with_a_late_invalid_row_publishes_nothing(self):
        with self.assertRaises(ValueError):
            self.store.append([{"name": "one", "value": 1, "region": "east"},
                               {"name": "two", "value": True, "region": "west"}])
        self.assertEqual(self.store.scan(["name"]), ())
