"""Local column segments with selective decoding and transactional batch writes."""

import json
import sqlite3
from contextlib import closing, contextmanager


class CorruptColumn(RuntimeError):
    pass


class ColumnStore:
    def __init__(self, path, schema):
        self._path = path
        self._schema = dict(schema)
        if not self._schema or any(not isinstance(name, str) or not name or kind not in (int, str)
                                   for name, kind in self._schema.items()):
            raise ValueError("expected a nonempty schema of int and str columns")
        contract = json.dumps({name: kind.__name__ for name, kind in self._schema.items()}, sort_keys=True)
        with self._transaction(write=True) as db:
            db.execute("CREATE TABLE IF NOT EXISTS contract (id INTEGER PRIMARY KEY, encoding TEXT NOT NULL)")
            db.execute("INSERT OR IGNORE INTO contract VALUES (1, ?)", (contract,))
            if db.execute("SELECT encoding FROM contract WHERE id = 1").fetchone() != (contract,):
                raise ValueError("schema differs from the stored contract")
            db.execute("CREATE TABLE IF NOT EXISTS segments (id INTEGER PRIMARY KEY, rows INTEGER NOT NULL)")
            db.execute("""CREATE TABLE IF NOT EXISTS columns (
                segment INTEGER NOT NULL, name TEXT NOT NULL, encoded TEXT NOT NULL,
                PRIMARY KEY (segment, name), FOREIGN KEY (segment) REFERENCES segments(id)
            )""")

    @contextmanager
    def _transaction(self, *, write=False):
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    def _valid(self, name, value):
        return value is None or type(value) is self._schema[name]

    def append(self, rows):
        columns = {name: [] for name in self._schema}
        count = 0
        for row in rows:
            if row.keys() != columns.keys() or any(not self._valid(name, value) for name, value in row.items()):
                raise ValueError("row differs from the column contract")
            for name in columns:
                columns[name].append(row[name])
            count += 1
        if not count:
            raise ValueError("empty segment")
        with self._transaction(write=True) as db:
            segment = db.execute("INSERT INTO segments(rows) VALUES (?)", (count,)).lastrowid
            db.executemany("INSERT INTO columns VALUES (?, ?, ?)",
                           ((segment, name, json.dumps(values)) for name, values in columns.items()))
        return segment

    def _decode(self, db, segment, name, count):
        row = db.execute("SELECT encoded FROM columns WHERE segment = ? AND name = ?", (segment, name)).fetchone()
        try:
            values = json.loads(row[0]) if row is not None else None
        except (ValueError, TypeError) as error:
            raise CorruptColumn(f"invalid column {segment}/{name}") from error
        if not isinstance(values, list) or len(values) != count or any(not self._valid(name, val) for val in values):
            raise CorruptColumn(f"invalid column {segment}/{name}")
        return values

    def scan(self, projection, *, where=None):
        projection = tuple(projection)
        if not projection or len(set(projection)) != len(projection) or any(name not in self._schema for name in projection):
            raise ValueError("projection must contain unique known columns")
        if where is not None:
            filter_name, expected = where
            if filter_name not in self._schema or not self._valid(filter_name, expected):
                raise ValueError("invalid equality predicate")
        result = []
        with self._transaction() as db:
            for segment, count in db.execute("SELECT id, rows FROM segments ORDER BY id"):
                values = {}
                positions = range(count)
                if where is not None:
                    filtered = self._decode(db, segment, filter_name, count)
                    values[filter_name] = filtered
                    positions = [index for index, actual in enumerate(filtered) if actual == expected]
                if positions:
                    for name in projection:
                        if name not in values:
                            values[name] = self._decode(db, segment, name, count)
                    result.extend(tuple(values[name][index] for name in projection) for index in positions)
        return tuple(result)
