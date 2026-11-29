"""Local column segments with grouped delivery, retirement and group quota."""

import json
import sqlite3
from contextlib import closing, contextmanager

# Cursor position states stored in scan_positions.state.
PENDING = 0      # never successfully delivered
DELIVERED = 1    # last read_group succeeded, waiting for confirm_group
CONFIRMED = 2    # delivery acknowledged
ERROR = 3        # CorruptColumn delivered, position can never be confirmed

MAX_OPEN_SCANS = 4
MAX_SCAN_POSITIONS = 4096
MAX_STRING_BYTES = 1024
MAX_LEGACY_COLUMN_BYTES = 384 * 1024
INT64_MIN = -(2 ** 63)
INT64_MAX = 2 ** 63 - 1


class CorruptColumn(RuntimeError):
    pass


class CapacityExceeded(Exception):
    """Raised when an append would need more groups than the configured quota."""

    def __init__(self, required_groups, limit):
        super().__init__(f"required groups {required_groups} exceed group limit {limit}")
        self.required_groups = required_groups
        self.limit = limit


class ColumnStore:
    def __init__(self, path, schema, *, group_rows=None, group_limit=None):
        self._path = path
        self._schema = dict(schema)
        if not self._schema or any(not isinstance(name, str) or not name or kind not in (int, str)
                                   for name, kind in self._schema.items()):
            raise ValueError("expected a nonempty schema of int and str columns")
        self._enabled = False
        self._group_rows = None
        self._group_limit = None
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
            db.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value INTEGER NOT NULL)")
            db.execute("""CREATE TABLE IF NOT EXISTS groups (
                segment INTEGER NOT NULL, gindex INTEGER NOT NULL, rows INTEGER NOT NULL,
                retired INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (segment, gindex))""")
            db.execute("""CREATE TABLE IF NOT EXISTS group_columns (
                segment INTEGER NOT NULL, gindex INTEGER NOT NULL, name TEXT NOT NULL,
                encoded TEXT NOT NULL, PRIMARY KEY (segment, gindex, name))""")
            db.execute("""CREATE TABLE IF NOT EXISTS scans (
                scan_id INTEGER PRIMARY KEY AUTOINCREMENT,
                projection TEXT NOT NULL, predicate TEXT)""")
            db.execute("""CREATE TABLE IF NOT EXISTS scan_positions (
                scan_id INTEGER NOT NULL, position INTEGER NOT NULL,
                segment INTEGER NOT NULL, gindex INTEGER NOT NULL,
                state INTEGER NOT NULL, nonempty INTEGER NOT NULL DEFAULT 0,
                matched INTEGER, error_name TEXT,
                PRIMARY KEY (scan_id, position))""")
            db.execute("""CREATE TABLE IF NOT EXISTS obligations (
                scan_id INTEGER NOT NULL, segment INTEGER NOT NULL, gindex INTEGER NOT NULL,
                kind TEXT NOT NULL, PRIMARY KEY (scan_id, segment, gindex))""")
            stored = dict(db.execute("SELECT key, value FROM settings").fetchall())
            if stored:
                self._enabled = True
                self._group_rows = stored["group_rows"]
                self._group_limit = stored["group_limit"]
                if group_rows is not None or group_limit is not None:
                    if group_rows != self._group_rows or group_limit != self._group_limit:
                        raise ValueError("group settings differ from the stored configuration")
            elif group_rows is not None or group_limit is not None:
                self._enable(db, group_rows, group_limit)

    @contextmanager
    def _transaction(self, *, write=False):
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    # ------------------------------------------------------------------ enable
    def _enable(self, db, group_rows, group_limit):
        if not self._valid_setting(group_rows, 1, 64):
            raise ValueError("group_rows must be an integer in 1..64")
        if not self._valid_setting(group_limit, 1, 4096):
            raise ValueError("group_limit must be an integer in 1..4096")
        if len(self._schema) > 8:
            raise ValueError("grouped stores support at most 8 columns")
        legacy = db.execute("SELECT id, rows FROM segments ORDER BY id").fetchall()
        if len(legacy) > group_limit:
            raise ValueError("legacy segment count exceeds group_limit")
        for segment, rows in legacy:
            if rows > group_rows:
                raise ValueError(f"legacy segment {segment} has more rows than group_rows")
        for segment, name, encoded in db.execute("SELECT segment, name, encoded FROM columns"):
            if len(encoded.encode("utf-8")) > MAX_LEGACY_COLUMN_BYTES:
                raise ValueError(f"legacy column {segment}/{name} exceeds 384 KiB")
        # Preserve segment ids while switching to AUTOINCREMENT so failed appends
        # can never publish and later reuse a batch id.
        db.execute("CREATE TABLE segments_new (id INTEGER PRIMARY KEY AUTOINCREMENT, rows INTEGER NOT NULL)")
        db.execute("INSERT INTO segments_new(id, rows) SELECT id, rows FROM segments")
        db.execute("""INSERT INTO group_columns(segment, gindex, name, encoded)
                      SELECT segment, 0, name, encoded FROM columns""")
        db.execute("DROP TABLE columns")
        db.execute("DROP TABLE segments")
        db.execute("ALTER TABLE segments_new RENAME TO segments")
        db.execute("INSERT INTO groups(segment, gindex, rows, retired) SELECT id, 0, rows, 0 FROM segments")
        db.executemany("INSERT INTO settings(key, value) VALUES (?, ?)",
                       (("group_rows", group_rows), ("group_limit", group_limit)))
        self._enabled = True
        self._group_rows = group_rows
        self._group_limit = group_limit

    @staticmethod
    def _valid_setting(value, low, high):
        return isinstance(value, int) and not isinstance(value, bool) and low <= value <= high

    def _valid(self, name, value):
        return value is None or type(value) is self._schema[name]

    def _check_row(self, row):
        if not isinstance(row, dict) or row.keys() != self._schema.keys():
            raise ValueError("row differs from the column contract")
        for name, value in row.items():
            if value is None:
                continue
            kind = self._schema[name]
            if kind is int:
                if type(value) is not int or not INT64_MIN <= value <= INT64_MAX:
                    raise ValueError("integer values must be signed 64-bit ints")
            elif type(value) is not str or len(value.encode("utf-8")) > MAX_STRING_BYTES:
                raise ValueError("string values must be at most 1024 UTF-8 bytes")

    # ------------------------------------------------------------------ append
    def append(self, rows):
        if not self._enabled:
            return self._append_legacy(rows)
        with self._transaction(write=True) as db:
            limit = self._group_limit
            used = self._used_groups(db)
            segment = db.execute("INSERT INTO segments(rows) VALUES (0)").lastrowid
            buffer = {name: [] for name in self._schema}
            formed = 0
            total = 0
            first_name = next(iter(self._schema))
            for row in rows:
                self._check_row(row)
                if len(buffer[first_name]) == self._group_rows:
                    self._flush_group(db, segment, formed, buffer)
                    formed += 1
                    buffer = {name: [] for name in self._schema}
                if not buffer[first_name]:
                    # This row opens a new group: account for it before accepting more input.
                    required_groups = used + formed + 1
                    if required_groups > limit:
                        raise CapacityExceeded(required_groups, limit)
                for name in self._schema:
                    buffer[name].append(row[name])
                total += 1
            if not total:
                raise ValueError("empty segment")
            self._flush_group(db, segment, formed, buffer)
            db.execute("UPDATE segments SET rows = ? WHERE id = ?", (total, segment))
            return segment

    def _flush_group(self, db, segment, gindex, buffer):
        count = len(next(iter(buffer.values())))
        db.execute("INSERT INTO groups(segment, gindex, rows, retired) VALUES (?, ?, ?, 0)",
                   (segment, gindex, count))
        db.executemany("INSERT INTO group_columns VALUES (?, ?, ?, ?)",
                       ((segment, gindex, name, json.dumps(values))
                        for name, values in buffer.items()))

    def _append_legacy(self, rows):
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

    # ------------------------------------------------------------------ decode
    def _decode_legacy(self, db, segment, name, count):
        row = db.execute("SELECT encoded FROM columns WHERE segment = ? AND name = ?",
                         (segment, name)).fetchone()
        try:
            values = json.loads(row[0]) if row is not None else None
        except (ValueError, TypeError) as error:
            raise CorruptColumn(f"invalid column {segment}/{name}") from error
        if not isinstance(values, list) or len(values) != count or any(not self._valid(name, val) for val in values):
            raise CorruptColumn(f"invalid column {segment}/{name}")
        return values

    def _decode_group(self, db, segment, gindex, name, count):
        row = db.execute(
            "SELECT encoded FROM group_columns WHERE segment = ? AND gindex = ? AND name = ?",
            (segment, gindex, name)).fetchone()
        try:
            values = json.loads(row[0]) if row is not None else None
        except (ValueError, TypeError) as error:
            raise CorruptColumn(f"invalid column {segment}/{name}") from error
        if not isinstance(values, list) or len(values) != count or any(not self._valid(name, val) for val in values):
            raise CorruptColumn(f"invalid column {segment}/{name}")
        return values

    # ------------------------------------------------------------------- scan
    def _validate_query(self, projection, where):
        projection = tuple(projection)
        if not projection or len(set(projection)) != len(projection) \
                or any(name not in self._schema for name in projection):
            raise ValueError("projection must contain unique known columns")
        if where is not None:
            filter_name, expected = where
            if filter_name not in self._schema or not self._valid(filter_name, expected):
                raise ValueError("invalid equality predicate")
        return projection

    def scan(self, projection, *, where=None):
        projection = self._validate_query(projection, where)
        result = []
        with self._transaction() as db:
            if not self._enabled:
                for segment, count in db.execute("SELECT id, rows FROM segments ORDER BY id"):
                    self._collect_legacy(db, segment, count, projection, where, result)
                return tuple(result)
            for segment, gindex, count in db.execute(
                    "SELECT segment, gindex, rows FROM groups WHERE retired = 0 ORDER BY segment, gindex"):
                self._collect_group(db, segment, gindex, count, projection, where, result)
        return tuple(result)

    def _collect_legacy(self, db, segment, count, projection, where, result):
        values = {}
        positions = range(count)
        if where is not None:
            filter_name, expected = where
            filtered = self._decode_legacy(db, segment, filter_name, count)
            values[filter_name] = filtered
            positions = [index for index, actual in enumerate(filtered) if actual == expected]
        if positions:
            for name in projection:
                if name not in values:
                    values[name] = self._decode_legacy(db, segment, name, count)
            result.extend(tuple(values[name][index] for name in projection) for index in positions)

    def _collect_group(self, db, segment, gindex, count, projection, where, result):
        values = {}
        positions = range(count)
        if where is not None:
            filter_name, expected = where
            filtered = self._decode_group(db, segment, gindex, filter_name, count)
            values[filter_name] = filtered
            positions = [index for index, actual in enumerate(filtered) if actual == expected]
        if positions:
            for name in projection:
                if name not in values:
                    values[name] = self._decode_group(db, segment, gindex, name, count)
            result.extend(tuple(values[name][index] for name in projection) for index in positions)

    # ------------------------------------------------------------- scan cursors
    def open_scan(self, projection, *, where=None):
        if not self._enabled:
            raise ValueError("grouped scans require group_rows and group_limit to be enabled")
        projection = self._validate_query(projection, where)
        predicate = None if where is None else json.dumps(list(where))
        with self._transaction(write=True) as db:
            open_count = db.execute("SELECT COUNT(*) FROM scans").fetchone()[0]
            if open_count >= MAX_OPEN_SCANS:
                raise ValueError("at most four scans may be open at once")
            visible = db.execute(
                "SELECT segment, gindex FROM groups WHERE retired = 0 ORDER BY segment, gindex").fetchall()
            if len(visible) > MAX_SCAN_POSITIONS:
                raise ValueError("a scan can cover at most 4096 positions")
            cursor = db.execute("INSERT INTO scans(projection, predicate) VALUES (?, ?)",
                                (json.dumps(list(projection)), predicate)).lastrowid
            db.executemany(
                "INSERT INTO scan_positions(scan_id, position, segment, gindex, state) VALUES (?, ?, ?, ?, ?)",
                ((cursor, index, segment, gindex, PENDING) for index, (segment, gindex) in enumerate(visible)))
            return cursor

    def _load_scan(self, db, scan_id):
        row = db.execute("SELECT projection, predicate FROM scans WHERE scan_id = ?",
                         (scan_id,)).fetchone()
        if row is None:
            raise ValueError("unknown or closed scan")
        projection = tuple(json.loads(row[0]))
        where = None if row[1] is None else tuple(json.loads(row[1]))
        return projection, where

    def read_group(self, scan_id):
        with self._transaction(write=True) as db:
            projection, where = self._load_scan(db, scan_id)
            pos = db.execute(
                "SELECT position, segment, gindex, state, nonempty, error_name FROM scan_positions "
                "WHERE scan_id = ? AND state <> ? ORDER BY position LIMIT 1",
                (scan_id, CONFIRMED)).fetchone()
            if pos is None:
                return None
            position, segment, gindex, state, nonempty, error_name = pos
            location = (segment, gindex)
            if state == ERROR:
                raise CorruptColumn(f"invalid column {segment}/{error_name}")
            if state == DELIVERED:
                if not nonempty:
                    return location, ()
                rows = self._build_rows(db, segment, gindex, projection, where)
                return location, rows
            # PENDING: retirement may have pre-evaluated the filter column.
            if error_name is not None:
                db.execute("UPDATE scan_positions SET state = ? WHERE scan_id = ? AND position = ?",
                           (ERROR, scan_id, position))
                db.execute(
                    "UPDATE obligations SET kind = 'error' WHERE scan_id = ? AND segment = ? AND gindex = ?",
                    (scan_id, segment, gindex))
                raise CorruptColumn(f"invalid column {segment}/{error_name}")
            cached = db.execute("SELECT matched FROM scan_positions WHERE scan_id = ? AND position = ?",
                                (scan_id, position)).fetchone()[0]
            if cached == 0:
                db.execute("UPDATE scan_positions SET state = ?, nonempty = 0 WHERE scan_id = ? AND position = ?",
                           (DELIVERED, scan_id, position))
                return location, ()
            try:
                rows, has_match = self._evaluate_position(db, segment, gindex, projection, where)
            except CorruptColumn as error:
                bad_name = str(error).rsplit("/", 1)[-1]
                db.execute(
                    "UPDATE scan_positions SET state = ?, error_name = ? WHERE scan_id = ? AND position = ?",
                    (ERROR, bad_name, scan_id, position))
                db.execute(
                    "UPDATE obligations SET kind = 'error' WHERE scan_id = ? AND segment = ? AND gindex = ?",
                    (scan_id, segment, gindex))
                raise
            db.execute(
                "UPDATE scan_positions SET state = ?, nonempty = ?, matched = ? WHERE scan_id = ? AND position = ?",
                (DELIVERED, 1 if has_match else 0, 1 if has_match else 0, scan_id, position))
            return location, rows

    def _evaluate_position(self, db, segment, gindex, projection, where):
        count = db.execute("SELECT rows FROM groups WHERE segment = ? AND gindex = ?",
                           (segment, gindex)).fetchone()[0]
        if where is None:
            indices = range(count)
        else:
            filter_name, expected = where
            filtered = self._decode_group(db, segment, gindex, filter_name, count)
            indices = [index for index, actual in enumerate(filtered) if actual == expected]
        if not indices:
            return (), False
        rows = tuple(
            tuple(self._decode_group(db, segment, gindex, name, count)[index] for name in projection)
            for index in indices)
        return rows, True

    def _build_rows(self, db, segment, gindex, projection, where):
        rows, _ = self._evaluate_position(db, segment, gindex, projection, where)
        return rows

    def confirm_group(self, scan_id, position):
        if not isinstance(position, tuple) or len(position) != 2 \
                or any(not isinstance(value, int) or isinstance(value, bool) for value in position):
            raise ValueError("position must be an (segment_id, group_index) tuple")
        segment, gindex = position
        with self._transaction(write=True) as db:
            self._load_scan(db, scan_id)
            row = db.execute(
                "SELECT position, state FROM scan_positions WHERE scan_id = ? AND segment = ? AND gindex = ?",
                (scan_id, segment, gindex)).fetchone()
            if row is None:
                raise ValueError("position does not belong to this scan")
            target_position, state = row
            if state == CONFIRMED:
                return  # idempotent retry
            current = db.execute(
                "SELECT position, segment, gindex, state FROM scan_positions "
                "WHERE scan_id = ? AND state <> ? ORDER BY position LIMIT 1",
                (scan_id, CONFIRMED)).fetchone()
            if current is None:
                raise ValueError("nothing left to confirm")
            current_position, current_segment, current_gindex, current_state = current
            if current_position != target_position or (current_segment, current_gindex) != (segment, gindex):
                raise ValueError("cannot skip the current delivery position")
            if current_state in (PENDING, ERROR):
                raise ValueError("position has not been successfully delivered")
            db.execute("UPDATE scan_positions SET state = ? WHERE scan_id = ? AND position = ?",
                       (CONFIRMED, scan_id, target_position))
            db.execute("DELETE FROM obligations WHERE scan_id = ? AND segment = ? AND gindex = ?",
                       (scan_id, segment, gindex))
            self._release_bodies(db, segment, gindex)

    def close_scan(self, scan_id):
        with self._transaction(write=True) as db:
            self._load_scan(db, scan_id)
            retained = db.execute(
                "SELECT DISTINCT segment, gindex FROM obligations WHERE scan_id = ?", (scan_id,)).fetchall()
            db.execute("DELETE FROM obligations WHERE scan_id = ?", (scan_id,))
            db.execute("DELETE FROM scan_positions WHERE scan_id = ?", (scan_id,))
            db.execute("DELETE FROM scans WHERE scan_id = ?", (scan_id,))
            for segment, gindex in retained:
                self._release_bodies(db, segment, gindex)

    def _release_bodies(self, db, segment, gindex):
        row = db.execute("SELECT retired FROM groups WHERE segment = ? AND gindex = ?",
                         (segment, gindex)).fetchone()
        if row is None or not row[0]:
            return  # visible groups never hand their bodies to obligation storage
        still_needed = db.execute(
            "SELECT 1 FROM obligations WHERE segment = ? AND gindex = ? LIMIT 1",
            (segment, gindex)).fetchone()
        if still_needed is None:
            db.execute("DELETE FROM group_columns WHERE segment = ? AND gindex = ?", (segment, gindex))

    # ------------------------------------------------------------- retirement
    def retire(self, segment_id):
        if not self._enabled:
            raise ValueError("retirement requires group_rows and group_limit to be enabled")
        with self._transaction(write=True) as db:
            group_rows = db.execute(
                "SELECT gindex, rows, retired FROM groups WHERE segment = ? ORDER BY gindex",
                (segment_id,)).fetchall()
            if not group_rows:
                raise ValueError("unknown segment")
            if any(retired for _, _, retired in group_rows):
                raise ValueError("segment already retired")
            # Pre-evaluate every still-pending delivery so empty results can be
            # served from metadata while only groups owing rows/errors keep bodies.
            pending = db.execute(
                "SELECT sp.scan_id, sp.position, sp.gindex, s.predicate "
                "FROM scan_positions sp JOIN scans s ON s.scan_id = sp.scan_id "
                "WHERE sp.segment = ? AND sp.state = ?", (segment_id, PENDING)).fetchall()
            for scan_id, position, gindex, predicate_text in pending:
                count = next(rows for g, rows, _ in group_rows if g == gindex)
                if predicate_text is None:
                    db.execute("UPDATE scan_positions SET matched = 1 WHERE scan_id = ? AND position = ?",
                               (scan_id, position))
                    continue
                filter_name, expected = json.loads(predicate_text)
                try:
                    values = self._decode_group(db, segment_id, gindex, filter_name, count)
                except CorruptColumn:
                    db.execute(
                        "UPDATE scan_positions SET state = ?, error_name = ? WHERE scan_id = ? AND position = ?",
                        (ERROR, filter_name, scan_id, position))
                    continue
                has_match = any(actual == expected for actual in values)
                db.execute("UPDATE scan_positions SET matched = ? WHERE scan_id = ? AND position = ?",
                           (1 if has_match else 0, scan_id, position))
            db.execute("""INSERT INTO obligations(scan_id, segment, gindex, kind)
                          SELECT scan_id, segment, gindex,
                                 CASE WHEN state = ? THEN 'error' ELSE 'rows' END
                          FROM scan_positions
                          WHERE segment = ? AND state <> ?
                            AND (state = ? OR nonempty = 1 OR matched = 1)""",
                       (ERROR, segment_id, CONFIRMED, ERROR))
            db.execute("UPDATE groups SET retired = 1 WHERE segment = ?", (segment_id,))
            db.execute(
                "DELETE FROM group_columns WHERE segment = ? AND gindex NOT IN "
                "(SELECT DISTINCT gindex FROM obligations WHERE segment = ?)",
                (segment_id, segment_id))

    def used_groups(self):
        if not self._enabled:
            raise ValueError("quota accounting requires group_rows and group_limit to be enabled")
        with self._transaction() as db:
            return self._used_groups(db)

    def _used_groups(self, db):
        visible = db.execute("SELECT COUNT(*) FROM groups WHERE retired = 0").fetchone()[0]
        retained = db.execute(
            "SELECT COUNT(*) FROM (SELECT DISTINCT segment, gindex FROM obligations)").fetchone()[0]
        return visible + retained
