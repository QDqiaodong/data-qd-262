"""Local column segments with grouped delivery, retirement, group quota and archives."""

import hashlib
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

# Archive format constants.
ARCHIVE_MAGIC = b"CLA1"
ARCHIVE_VERSION = 1
ARCHIVE_SHARDS = 3
ARCHIVE_DIGEST_BYTES = 8
ARCHIVE_MAX_PUT = 8 * 1024
ARCHIVE_MAX_FETCH = 4 * 1024
ARCHIVE_MAX_MANIFEST = 64 * 1024 * 1024
MAX_ENCODED_VALUE = 1 + MAX_STRING_BYTES  # type tag plus the largest grouped string

# Correction plan format constants.
PLAN_MAGIC = b"CCP1"
PLAN_VERSION = 1
PLAN_MAX_BYTES = 32 * 1024 * 1024
PLAN_MAX_EDITS = 256
PLAN_MAX_COLUMN_NAME_BYTES = 128


class CorruptColumn(RuntimeError):
    pass


class ArchiveUnavailable(Exception):
    """A query cannot be delivered completely from the archive's fault domains."""

    def __init__(self, position, column, reason):
        super().__init__(f"archive cannot deliver {position}/{column}: {reason}")
        self.position = position
        self.column = column
        self.reason = reason


class CorrectionConflict(Exception):
    """A correction plan cannot be planned or applied without ambiguity."""

    def __init__(self, key, reason, column):
        super().__init__(f"correction conflict on {column} ({reason}): {key!r}")
        self.key = key
        self.reason = reason
        self.column = column


class CapacityExceeded(Exception):
    """Raised when an append would need more groups than the configured quota."""

    def __init__(self, required_groups, limit):
        super().__init__(f"required groups {required_groups} exceed group limit {limit}")
        self.required_groups = required_groups
        self.limit = limit


def _valid_value(schema, name, value):
    return value is None or type(value) is schema[name]


def _validate_query(schema, projection, where):
    projection = tuple(projection)
    if not projection or len(set(projection)) != len(projection) \
            or any(name not in schema for name in projection):
        raise ValueError("projection must contain unique known columns")
    if where is not None:
        filter_name, expected = where
        if filter_name not in schema or not _valid_value(schema, filter_name, expected):
            raise ValueError("invalid equality predicate")
    return projection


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
                projection TEXT NOT NULL, predicate TEXT, version INTEGER NOT NULL DEFAULT 0)""")
            db.execute("""CREATE TABLE IF NOT EXISTS scan_positions (
                scan_id INTEGER NOT NULL, position INTEGER NOT NULL,
                segment INTEGER NOT NULL, gindex INTEGER NOT NULL,
                state INTEGER NOT NULL, nonempty INTEGER NOT NULL DEFAULT 0,
                matched INTEGER, error_name TEXT,
                PRIMARY KEY (scan_id, position))""")
            db.execute("""CREATE TABLE IF NOT EXISTS obligations (
                scan_id INTEGER NOT NULL, segment INTEGER NOT NULL, gindex INTEGER NOT NULL,
                kind TEXT NOT NULL, PRIMARY KEY (scan_id, segment, gindex))""")
            db.execute("""CREATE TABLE IF NOT EXISTS correction_meta (
                id INTEGER PRIMARY KEY, generation INTEGER NOT NULL)""")
            # Base ``group_columns`` blobs stay immutable; corrections live as
            # small per-cell version rows layered over them, keeping writes tiny.
            db.execute("""CREATE TABLE IF NOT EXISTS correction_versions (
                segment INTEGER NOT NULL, gindex INTEGER NOT NULL, row INTEGER NOT NULL,
                name TEXT NOT NULL, generation INTEGER NOT NULL, encoded TEXT NOT NULL,
                PRIMARY KEY (segment, gindex, row, name, generation))""")
            # Older libraries predate cursors pinning a correction version.
            scan_columns = {row[1] for row in db.execute("PRAGMA table_info(scans)")}
            if "version" not in scan_columns:
                db.execute("ALTER TABLE scans ADD COLUMN version INTEGER NOT NULL DEFAULT 0")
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
        return _valid_value(self._schema, name, value)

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
        return _validate_query(self._schema, projection, where)

    def scan(self, projection, *, where=None):
        projection = self._validate_query(projection, where)
        result = []
        with self._transaction() as db:
            if not self._enabled:
                for segment, count in db.execute("SELECT id, rows FROM segments ORDER BY id"):
                    self._collect_legacy(db, segment, count, projection, where, result)
                return tuple(result)
            generation = self._correction_generation(db)
            cache = {}
            for segment, gindex, count in db.execute(
                    "SELECT segment, gindex, rows FROM groups WHERE retired = 0 ORDER BY segment, gindex"):
                self._collect_group(db, segment, gindex, count, projection, where, result,
                                    generation, cache)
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

    def _collect_group(self, db, segment, gindex, count, projection, where, result,
                       version=None, cache=None):
        if version is None:
            version = self._correction_generation(db)
        cache = {} if cache is None else cache

        def values_for(name):
            return self._read_versioned_group(db, cache, segment, gindex, count, name, version)

        values = {}
        positions = range(count)
        if where is not None:
            filter_name, expected = where
            filtered = values_for(filter_name)
            values[filter_name] = filtered
            positions = [index for index, actual in enumerate(filtered) if actual == expected]
        if positions:
            for name in projection:
                if name not in values:
                    values[name] = values_for(name)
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
            version = self._correction_generation(db)
            cursor = db.execute("INSERT INTO scans(projection, predicate, version) VALUES (?, ?, ?)",
                                (json.dumps(list(projection)), predicate, version)).lastrowid
            db.executemany(
                "INSERT INTO scan_positions(scan_id, position, segment, gindex, state) VALUES (?, ?, ?, ?, ?)",
                ((cursor, index, segment, gindex, PENDING) for index, (segment, gindex) in enumerate(visible)))
            return cursor

    def _load_scan(self, db, scan_id):
        row = db.execute("SELECT projection, predicate, version FROM scans WHERE scan_id = ?",
                         (scan_id,)).fetchone()
        if row is None:
            raise ValueError("unknown or closed scan")
        projection = tuple(json.loads(row[0]))
        where = None if row[1] is None else tuple(json.loads(row[1]))
        return projection, where, row[2]

    def read_group(self, scan_id):
        with self._transaction(write=True) as db:
            projection, where, version = self._load_scan(db, scan_id)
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
                rows = self._build_rows(db, segment, gindex, projection, where, version)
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
                rows, has_match = self._evaluate_position(db, segment, gindex, projection, where, version)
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

    def _evaluate_position(self, db, segment, gindex, projection, where, version=None,
                           cache=None):
        count = db.execute("SELECT rows FROM groups WHERE segment = ? AND gindex = ?",
                           (segment, gindex)).fetchone()[0]
        cache = {} if cache is None else cache
        if version is None:
            version = self._correction_generation(db)

        def values_for(name):
            return self._read_versioned_group(db, cache, segment, gindex, count, name, version)

        if where is None:
            indices = range(count)
        else:
            filter_name, expected = where
            filtered = values_for(filter_name)
            indices = [index for index, actual in enumerate(filtered) if actual == expected]
        if not indices:
            return (), False
        rows = tuple(
            tuple(values_for(name)[index] for name in projection)
            for index in indices)
        return rows, True

    def _build_rows(self, db, segment, gindex, projection, where, version=None):
        rows, _ = self._evaluate_position(db, segment, gindex, projection, where, version)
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
            # Version deltas travel with the bodies; drop them together.
            db.execute("DELETE FROM correction_versions WHERE segment = ? AND gindex = ?",
                       (segment, gindex))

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
                "SELECT sp.scan_id, sp.position, sp.gindex, s.predicate, s.version "
                "FROM scan_positions sp JOIN scans s ON s.scan_id = sp.scan_id "
                "WHERE sp.segment = ? AND sp.state = ?", (segment_id, PENDING)).fetchall()
            for scan_id, position, gindex, predicate_text, version in pending:
                count = next(rows for g, rows, _ in group_rows if g == gindex)
                if predicate_text is None:
                    db.execute("UPDATE scan_positions SET matched = 1 WHERE scan_id = ? AND position = ?",
                               (scan_id, position))
                    continue
                filter_name, expected = json.loads(predicate_text)
                try:
                    values = self._read_versioned_group(
                        db, {}, segment_id, gindex, count, filter_name, version)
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
            orphans = ("SELECT gindex FROM groups WHERE segment = ? AND gindex NOT IN "
                       "(SELECT DISTINCT gindex FROM obligations WHERE segment = ?)")
            for table in ("group_columns", "correction_versions"):
                db.execute(f"DELETE FROM {table} WHERE segment = ? AND gindex IN ({orphans})",
                           (segment_id, segment_id, segment_id))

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

    # ----------------------------------------------------------- corrections
    def apply_corrections(self, plan):
        """Apply a standalone correction plan to the current visible rows.

        The whole plan is one SQLite write transaction: keys are located first
        and proven unique across all visible groups, then every targeted field's
        current value must equal the plan's verified original value.  Any
        conflict rolls the entire batch back.  Returns the number of rows whose
        stored values actually changed.
        """
        if not self._enabled:
            raise ValueError("corrections require group_rows and group_limit to be enabled")
        key_column, _key_kind, edits = _parse_plan(plan, self._schema)
        with self._transaction(write=True) as db:
            generation = self._correction_generation(db)
            open_versions = {row[0] for row in
                             db.execute("SELECT DISTINCT version FROM scans")}
            visible = db.execute(
                "SELECT segment, gindex, rows FROM groups WHERE retired = 0 "
                "ORDER BY segment, gindex").fetchall()
            # Stage 1: locate every key among currently visible rows, proving
            # in-batch uniqueness from the same transaction's view.
            located = []
            decoded = {}
            for key, _replacements in edits:
                hits = []
                for segment, gindex, count in visible:
                    values = self._read_versioned_group(
                        db, decoded, segment, gindex, count, key_column, generation)
                    for row, actual in enumerate(values):
                        if actual == key:
                            hits.append((segment, gindex, row, count))
                if not hits:
                    raise CorrectionConflict(key, "missing_key", key_column)
                if len(hits) > 1:
                    raise CorrectionConflict(key, "duplicate_key", key_column)
                located.append(hits[0])
            # Stage 2: every targeted field must still hold its verified original.
            changes = []
            for edit_index, (key, replacements) in enumerate(edits):
                segment, gindex, row, count = located[edit_index]
                for name, target, original in replacements:
                    values = self._read_versioned_group(
                        db, decoded, segment, gindex, count, name, generation)
                    if values[row] != original:
                        raise CorrectionConflict(key, "value_changed", name)
                    if values[row] != target:
                        changes.append((segment, gindex, row, name, target))
            # Stage 3: write version rows for changed cells.  The base blob is
            # untouched, so the WAL grows by only the small deltas.
            if not changes:
                return 0
            new_generation = generation + 1
            pins = sorted(open_versions)
            for segment, gindex, row, name, target in changes:
                db.execute(
                    "INSERT OR REPLACE INTO correction_versions"
                    "(segment, gindex, row, name, generation, encoded) VALUES (?, ?, ?, ?, ?, ?)",
                    (segment, gindex, row, name, new_generation, json.dumps(target)))
                # Each open cursor needs the newest version at or below its pin;
                # a pin below every stored version simply sees the immutable base.
                # Keeping those (at most four distinct pins) plus the current
                # version leaves no more than four old values per cell.
                generations = [gen for (gen,) in db.execute(
                    "SELECT generation FROM correction_versions WHERE segment = ? "
                    "AND gindex = ? AND row = ? AND name = ?", (segment, gindex, row, name))]
                keep = {new_generation}
                for pin in pins:
                    eligible = [gen for gen in generations if gen <= pin]
                    if eligible:
                        keep.add(max(eligible))
                for gen in generations:
                    if gen not in keep:
                        db.execute(
                            "DELETE FROM correction_versions WHERE segment = ? AND gindex = ? "
                            "AND row = ? AND name = ? AND generation = ?",
                            (segment, gindex, row, name, gen))
            self._set_correction_generation(db, new_generation)
            return len({(segment, gindex, row) for segment, gindex, row, _n, _v in changes})

    def _read_versioned_group(self, db, cache, segment, gindex, count, name, version):
        """A group column as a cursor pinned at ``version`` sees it.

        ``group_columns`` stays immutable and holds generation-0 values;
        ``correction_versions`` layers newer values over it.  A cell's value at
        ``version`` is the newest version row with generation <= ``version``, or
        the base value when no such row exists.
        """
        key = (segment, gindex, name, version)
        values = cache.get(key)
        if values is None:
            values = self._decode_group(db, segment, gindex, name, count)
            for row, encoded in db.execute(
                    "SELECT row, encoded FROM correction_versions WHERE segment = ? "
                    "AND gindex = ? AND name = ? AND generation <= ? ORDER BY row, generation",
                    (segment, gindex, name, version)):
                if row < len(values):
                    values[row] = json.loads(encoded)
            cache[key] = values
        return values

    def _correction_generation(self, db):
        row = db.execute("SELECT generation FROM correction_meta WHERE id = 1").fetchone()
        return row[0] if row is not None else 0

    def _set_correction_generation(self, db, generation):
        db.execute("INSERT OR REPLACE INTO correction_meta(id, generation) VALUES (1, ?)",
                   (generation,))

    # ------------------------------------------------------------- archiving
    def export_archive(self, columns, put):
        """Seal the visible groups of the selected columns into three fault domains.

        ``put(shard, column, data)`` appends a nonempty chunk of at most 8 KiB to
        this call's stream for that fault domain and column.  The returned
        manifest is a ``bytes`` value that a standalone ``ColumnArchive`` can
        open without touching this store.
        """
        if not self._enabled:
            raise ValueError("archiving requires group_rows and group_limit to be enabled")
        try:
            selected = tuple(columns)
        except TypeError:
            raise ValueError("columns must be a nonempty sequence of unique known columns") from None
        if not selected or any(not isinstance(name, str) for name in selected) \
                or len(set(selected)) != len(selected) \
                or any(name not in self._schema for name in selected):
            raise ValueError("columns must be a nonempty sequence of unique known columns")
        if not callable(put):
            raise ValueError("put must be callable")
        tables = {}
        with self._transaction() as db:
            groups = db.execute(
                "SELECT segment, gindex, rows FROM groups WHERE retired = 0 "
                "ORDER BY segment, gindex").fetchall()
            if len(groups) > MAX_SCAN_POSITIONS:
                raise ValueError("an archive can cover at most 4096 positions")
            # Pin the correction version the SQLite read view started with, so a
            # correction committed mid-export cannot leak into this manifest.
            version = self._correction_generation(db)
            for name in selected:
                tables[name] = self._export_column(db, name, groups, put, version)
        return self._build_manifest(selected, groups, tables)

    def _export_column(self, db, name, groups, put, version):
        table = bytearray()
        buffers = [bytearray() for _ in range(ARCHIVE_SHARDS)]
        for segment, gindex, count in groups:
            for value in self._read_versioned_group(db, {}, segment, gindex, count, name, version):
                if isinstance(value, str) and len(value.encode("utf-8")) > MAX_STRING_BYTES:
                    raise ValueError(f"legacy value in {segment}/{name} exceeds the grouped string limit")
                if isinstance(value, int) and not INT64_MIN <= value <= INT64_MAX:
                    raise ValueError(f"legacy value in {segment}/{name} exceeds the grouped integer limit")
                encoded = _encode_value(value)
                _write_varint(table, len(encoded))
                table += hashlib.sha256(encoded).digest()[:ARCHIVE_DIGEST_BYTES]
                for shard, fragment in enumerate(_stripe(encoded)):
                    buffers[shard] += fragment
                    while len(buffers[shard]) >= ARCHIVE_MAX_PUT:
                        put(shard, name, bytes(buffers[shard][:ARCHIVE_MAX_PUT]))
                        del buffers[shard][:ARCHIVE_MAX_PUT]
        for shard in range(ARCHIVE_SHARDS):
            if buffers[shard]:
                put(shard, name, bytes(buffers[shard]))
        return bytes(table)

    def _build_manifest(self, selected, groups, tables):
        header = {
            "version": ARCHIVE_VERSION,
            "schema": {name: kind.__name__ for name, kind in self._schema.items()},
            "columns": list(selected),
            "positions": [[segment, gindex, rows] for segment, gindex, rows in groups],
            "tables": {},
        }
        tail = bytearray()
        for name in selected:
            table = tables[name]
            header["tables"][name] = [len(tail), len(table)]
            tail += table
        encoded_header = json.dumps(header, separators=(",", ":")).encode("utf-8")
        manifest = ARCHIVE_MAGIC + len(encoded_header).to_bytes(4, "big") + encoded_header + tail
        if len(manifest) > ARCHIVE_MAX_MANIFEST:
            raise ValueError("manifest exceeds 64 MiB")
        return bytes(manifest)


# ------------------------------------------------------------------ archiving
def _write_varint(out, value):
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return


def _read_varint(blob, position):
    result = 0
    shift = 0
    while True:
        if position >= len(blob) or shift > 63:
            raise ValueError("malformed manifest")
        byte = blob[position]
        position += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, position
        shift += 7


def _encode_value(value):
    if value is None:
        return b"\x00"
    if isinstance(value, int):
        return b"\x01" + value.to_bytes(8, "big", signed=True)
    return b"\x02" + value.encode("utf-8")


def _decode_value(data):
    tag = data[0]
    if tag == 0:
        if len(data) != 1:
            raise ValueError("invalid encoded value")
        return None
    if tag == 1:
        if len(data) != 9:
            raise ValueError("invalid encoded value")
        return int.from_bytes(data[1:], "big", signed=True)
    if tag == 2:
        try:
            return data[1:].decode("utf-8")
        except UnicodeDecodeError:
            raise ValueError("invalid encoded value") from None
    raise ValueError("invalid encoded value")


def _xor_bytes(left, right):
    return (int.from_bytes(left, "big") ^ int.from_bytes(right, "big")).to_bytes(len(left), "big")


def _stripe(encoded):
    """Split an encoded value into two halves plus an XOR parity block."""
    half = (len(encoded) + 1) // 2
    first = encoded[:half]
    second = encoded[half:]
    padded = second + b"\x00" * (len(first) - len(second))
    return first, second, _xor_bytes(first, padded)


def _reassemble(first, second, fragments, offsets):
    """Rebuild an encoded value from any two of its three fragments."""
    if (first, second) == (0, 1):
        return fragments[0] + fragments[1]
    second_length = offsets[1][1]
    if (first, second) == (0, 2):
        return fragments[0] + _xor_bytes(fragments[2], fragments[0])[:second_length]
    padded = fragments[1] + b"\x00" * (offsets[2][1] - second_length)
    return _xor_bytes(fragments[2], padded) + fragments[1]


def _parse_table(blob, positions):
    """Validate a column table, returning per-group (table offset, shard bases)."""
    groups_meta = []
    position = 0
    off0 = off1 = off2 = 0
    for _segment, _gindex, rows in positions:
        groups_meta.append((position, off0, off1, off2))
        for _ in range(rows):
            encoded_length, position = _read_varint(blob, position)
            if not 1 <= encoded_length <= MAX_ENCODED_VALUE:
                raise ValueError("malformed manifest")
            position += ARCHIVE_DIGEST_BYTES
            if position > len(blob):
                raise ValueError("malformed manifest")
            half = (encoded_length + 1) // 2
            off0 += half
            off1 += encoded_length - half
            off2 += half
    if position != len(blob):
        raise ValueError("malformed manifest")
    return tuple(groups_meta)


def _row_fragment(blob, group_meta, row):
    """Locate one row's encoded length, digest and per-shard fragment ranges."""
    position, off0, off1, off2 = group_meta
    for current in range(row + 1):
        encoded_length, position = _read_varint(blob, position)
        digest = blob[position:position + ARCHIVE_DIGEST_BYTES]
        position += ARCHIVE_DIGEST_BYTES
        half = (encoded_length + 1) // 2
        rest = encoded_length - half
        if current == row:
            return digest, ((off0, half), (off1, rest), (off2, half))
        off0 += half
        off1 += rest
        off2 += half


def _encode_plan(key_column, schema, edits):
    """Serialize a verified correction plan to standalone bytes."""
    header = {
        "version": PLAN_VERSION,
        "key_column": key_column,
        "key_kind": schema[key_column].__name__,
    }
    entries = []
    for key, replacements in edits:
        entries.append([_encode_plan_value(schema[key_column], key),
                        [[name, _encode_plan_value(schema[name], target),
                          _encode_plan_value(schema[name], current)]
                         for name, target, current in replacements]])
    body = {"header": header, "edits": entries}
    encoded = json.dumps(body, separators=(",", ":")).encode("utf-8")
    if len(encoded) > PLAN_MAX_BYTES:
        raise ValueError("correction plan exceeds 32 MiB")
    return PLAN_MAGIC + encoded


def _encode_plan_value(kind, value):
    if value is None:
        return None
    if kind is int:
        return ["int", value]
    return ["str", value]


def _decode_plan_value(kind, encoded):
    if encoded is None:
        return None
    if not isinstance(encoded, list) or len(encoded) != 2:
        raise ValueError("malformed correction plan")
    tag, value = encoded
    if kind is int:
        if tag != "int" or type(value) is not int or not INT64_MIN <= value <= INT64_MAX:
            raise ValueError("malformed correction plan")
        return value
    if tag != "str" or not isinstance(value, str) or len(value.encode("utf-8")) > MAX_STRING_BYTES:
        raise ValueError("malformed correction plan")
    return value


def _parse_plan(plan, schema):
    """Parse and validate a correction plan against a live schema."""
    if not isinstance(plan, (bytes, bytearray, memoryview)):
        raise ValueError("correction plan must be bytes")
    blob = bytes(plan)
    if len(blob) > PLAN_MAX_BYTES or len(blob) < 4 or blob[:4] != PLAN_MAGIC:
        raise ValueError("malformed correction plan")
    try:
        body = json.loads(blob[4:])
    except (ValueError, TypeError):
        raise ValueError("malformed correction plan") from None
    if not isinstance(body, dict) or set(body) != {"header", "edits"}:
        raise ValueError("malformed correction plan")
    header = body["header"]
    if not isinstance(header, dict) or set(header) != {"version", "key_column", "key_kind"}:
        raise ValueError("malformed correction plan")
    if header["version"] != PLAN_VERSION:
        raise ValueError("unsupported correction plan version")
    key_column = header["key_column"]
    if not isinstance(key_column, str) or key_column not in schema:
        raise ValueError("correction plan key column is not in the schema")
    key_kind = schema[key_column]
    if header["key_kind"] != key_kind.__name__:
        raise ValueError("correction plan key type does not match the schema")
    raw_edits = body["edits"]
    if not isinstance(raw_edits, list) or not 1 <= len(raw_edits) <= PLAN_MAX_EDITS:
        raise ValueError("malformed correction plan")
    edits = []
    seen_keys = set()
    for entry in raw_edits:
        if not isinstance(entry, list) or len(entry) != 2:
            raise ValueError("malformed correction plan")
        raw_key, raw_replacements = entry
        key = _decode_plan_value(key_kind, raw_key)
        if key is None:
            raise ValueError("correction plan cannot use None as a key")
        if key in seen_keys:
            raise ValueError("correction plan repeats a key")
        seen_keys.add(key)
        if not isinstance(raw_replacements, list) or not raw_replacements:
            raise ValueError("malformed correction plan")
        replacements = []
        names = set()
        for item in raw_replacements:
            if not isinstance(item, list) or len(item) != 3:
                raise ValueError("malformed correction plan")
            name, encoded_target, encoded_original = item
            if not isinstance(name, str) or name not in schema or name == key_column \
                    or name in names or len(name.encode("utf-8")) > PLAN_MAX_COLUMN_NAME_BYTES:
                raise ValueError("malformed correction plan")
            names.add(name)
            target = _decode_plan_value(schema[name], encoded_target)
            original = _decode_plan_value(schema[name], encoded_original)
            replacements.append((name, target, original))
        edits.append((key, tuple(replacements)))
    return key_column, key_kind, tuple(edits)


class ColumnArchive:
    """Offline reader for a manifest produced by ``ColumnStore.export_archive``.

    ``fetch(shard, column, offset, length)`` returns ``length`` bytes of the
    stream that the matching ``put`` calls wrote.  Any single fault domain may
    raise ``OSError``, short-read or hand back foreign bytes; delivered content
    is always verified against the digests bound to this manifest.
    """

    def __init__(self, manifest, fetch):
        if not callable(fetch):
            raise ValueError("fetch must be callable")
        self._fetch = fetch
        self._schema, self._columns, self._positions, self._tables = self._parse(manifest)
        self._by_position = {(segment, gindex): index
                             for index, (segment, gindex, _rows) in enumerate(self._positions)}
        self._bad_shards = set()

    @staticmethod
    def _parse(manifest):
        if not isinstance(manifest, (bytes, bytearray, memoryview)):
            raise ValueError("manifest must be bytes")
        blob = bytes(manifest)
        if len(blob) < 8 or blob[:4] != ARCHIVE_MAGIC:
            raise ValueError("malformed manifest")
        header_length = int.from_bytes(blob[4:8], "big")
        if header_length > len(blob) - 8:
            raise ValueError("malformed manifest")
        try:
            header = json.loads(blob[8:8 + header_length])
        except ValueError:
            raise ValueError("malformed manifest") from None
        tail = blob[8 + header_length:]
        if not isinstance(header, dict) or header.get("version") != ARCHIVE_VERSION:
            raise ValueError("malformed manifest")
        schema = header.get("schema")
        if not isinstance(schema, dict) or not 1 <= len(schema) <= 8 \
                or any(not isinstance(name, str) or not name or kind not in ("int", "str")
                       for name, kind in schema.items()):
            raise ValueError("malformed manifest")
        schema = {name: {"int": int, "str": str}[kind] for name, kind in schema.items()}
        columns = header.get("columns")
        if not isinstance(columns, list) or not 1 <= len(columns) <= 8 \
                or any(not isinstance(name, str) for name in columns) \
                or len(set(columns)) != len(columns) \
                or any(name not in schema for name in columns):
            raise ValueError("malformed manifest")
        positions = header.get("positions")
        if not isinstance(positions, list) or len(positions) > MAX_SCAN_POSITIONS:
            raise ValueError("malformed manifest")
        parsed_positions = []
        seen = set()
        for entry in positions:
            if not isinstance(entry, list) or len(entry) != 3 \
                    or any(not isinstance(value, int) or isinstance(value, bool) for value in entry):
                raise ValueError("malformed manifest")
            segment, gindex, rows = entry
            if segment < 0 or gindex < 0 or not 1 <= rows <= 64:
                raise ValueError("malformed manifest")
            if (segment, gindex) in seen:
                raise ValueError("malformed manifest")
            seen.add((segment, gindex))
            parsed_positions.append((segment, gindex, rows))
        tables_header = header.get("tables")
        if not isinstance(tables_header, dict) or set(tables_header) != set(columns):
            raise ValueError("malformed manifest")
        tables = {}
        for name in columns:
            location = tables_header[name]
            if not isinstance(location, list) or len(location) != 2 \
                    or any(not isinstance(value, int) or isinstance(value, bool) or value < 0
                           for value in location):
                raise ValueError("malformed manifest")
            offset, length = location
            if offset + length > len(tail):
                raise ValueError("malformed manifest")
            table_blob = tail[offset:offset + length]
            tables[name] = (table_blob, _parse_table(table_blob, parsed_positions))
        return schema, tuple(columns), tuple(parsed_positions), tables

    def positions(self):
        return tuple((segment, gindex) for segment, gindex, _rows in self._positions)

    # ----------------------------------------------------------- corrections
    def plan_corrections(self, key_column, edits):
        """Draft a correction plan from this archive's verified original values.

        Every requested key must occur exactly once across all archived groups
        (``None`` keys never participate).  Only the requested key-column and
        replacement-column values of the matching rows are read; the key column
        is always read in full so uniqueness can be proven.  Returns standalone
        plan bytes for ``ColumnStore.apply_corrections``.
        """
        if key_column not in self._schema:
            raise ValueError("key_column must be a schema column")
        key_kind = self._schema[key_column]
        edits = self._validate_plan_request(key_column, key_kind, edits)
        requested = {key for key, _replacements in edits}

        # One full pass over the key column: prove uniqueness for every key.
        matches = {key: [] for key in requested}
        for positions_index, (segment, gindex, rows) in enumerate(self._positions):
            for row in range(rows):
                value = self._read_value((segment, gindex), positions_index, key_column, row)
                if value in matches:
                    matches[value].append((positions_index, row))
        for key, _replacements in edits:
            hits = matches[key]
            if not hits:
                raise CorrectionConflict(key, "missing_key", key_column)
            if len(hits) > 1:
                raise CorrectionConflict(key, "duplicate_key", key_column)

        verified = []
        for key, replacements in edits:
            positions_index, row = matches[key][0]
            segment, gindex, _rows = self._positions[positions_index]
            checked = []
            for name, target in replacements:
                current = self._read_value((segment, gindex), positions_index, name, row)
                checked.append((name, target, current))
            verified.append((key, checked))
        return _encode_plan(key_column, self._schema, verified)

    def _validate_plan_request(self, key_column, key_kind, edits):
        if isinstance(edits, (str, bytes, bytearray, dict)):
            raise ValueError("edits must be a list or tuple of (key, replacement) items")
        try:
            items = list(edits)
        except TypeError:
            raise ValueError("edits must be a list or tuple of (key, replacement) items") from None
        if not 1 <= len(items) <= PLAN_MAX_EDITS:
            raise ValueError("edits must contain 1..256 items")
        normalized = []
        seen_keys = set()
        for item in items:
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                raise ValueError("each edit must be a (key, replacement) pair")
            key, replacements = item
            if key is None or type(key) is not key_kind:
                raise ValueError("key does not match the key column type")
            if key_kind is int:
                if not INT64_MIN <= key <= INT64_MAX:
                    raise ValueError("key is outside the signed 64-bit range")
            elif len(key.encode("utf-8")) > MAX_STRING_BYTES:
                raise ValueError("string keys must be at most 1024 UTF-8 bytes")
            if key in seen_keys:
                raise ValueError("edits repeat a key")
            seen_keys.add(key)
            replacements = self._normalize_replacements(key_column, replacements)
            normalized.append((key, replacements))
        return normalized

    def _normalize_replacements(self, key_column, replacements):
        if not isinstance(replacements, dict) or not replacements:
            raise ValueError("replacement must be a nonempty mapping")
        normalized = []
        for name, target in replacements.items():
            if not isinstance(name, str) or name not in self._schema or name == key_column:
                raise ValueError("replacement names must be known non-key columns")
            size = len(name.encode("utf-8"))
            if size > PLAN_MAX_COLUMN_NAME_BYTES:
                raise ValueError("replacement column names must be at most 128 UTF-8 bytes")
            if not _valid_value(self._schema, name, target):
                raise ValueError(f"replacement value for {name} does not match the column type")
            if self._schema[name] is int:
                if target is not None and not INT64_MIN <= target <= INT64_MAX:
                    raise ValueError(f"replacement value for {name} is out of range")
            elif isinstance(target, str) and len(target.encode("utf-8")) > MAX_STRING_BYTES:
                raise ValueError(f"replacement value for {name} exceeds 1024 UTF-8 bytes")
            normalized.append((name, target))
        return tuple(normalized)

    def read_group(self, position, projection, *, where=None):
        if not isinstance(position, tuple) or len(position) != 2 \
                or any(not isinstance(value, int) or isinstance(value, bool) for value in position):
            raise ValueError("position must be an (segment_id, group_index) tuple")
        group_index = self._by_position.get(position)
        if group_index is None:
            raise ValueError("position is not part of this archive")
        projection = _validate_query(self._schema, projection, where)
        row_count = self._positions[group_index][2]
        cache = {}
        if where is not None:
            filter_name, expected = where
            filtered = [self._read_value(position, group_index, filter_name, row)
                        for row in range(row_count)]
            cache[filter_name] = filtered
            matched = [row for row, actual in enumerate(filtered) if actual == expected]
            if not matched:
                return ()
        else:
            matched = list(range(row_count))
        columns = {}
        for name in projection:
            if name in cache:
                columns[name] = cache[name]
            else:
                columns[name] = {row: self._read_value(position, group_index, name, row)
                                 for row in matched}
        return tuple(tuple(columns[name][row] for name in projection) for row in matched)

    # --------------------------------------------------------------- fetching
    def _read_value(self, position, group_index, name, row):
        table = self._tables.get(name)
        if table is None:
            raise ArchiveUnavailable(position, name, "not_archived")
        blob, groups_meta = table
        digest, offsets = _row_fragment(blob, groups_meta[group_index], row)
        fragments = {}
        digest_failed = []
        for first, second in self._pair_order():
            if not self._ensure(name, fragments, offsets, first, second):
                continue
            candidate = _reassemble(first, second, fragments, offsets)
            if hashlib.sha256(candidate).digest()[:ARCHIVE_DIGEST_BYTES] != digest:
                digest_failed.append((first, second))
                continue
            for failed in digest_failed:
                suspect = set(failed) - {first, second}
                if len(suspect) == 1:
                    self._bad_shards.update(suspect)
            try:
                return _decode_value(candidate)
            except ValueError:
                raise ArchiveUnavailable(position, name, "unreadable") from None
        raise ArchiveUnavailable(position, name, "unreadable")

    def _pair_order(self):
        return sorted(((0, 1), (0, 2), (1, 2)),
                      key=lambda pair: len(self._bad_shards.intersection(pair)))

    def _ensure(self, name, fragments, offsets, *shards):
        for shard in shards:
            if shard not in fragments:
                offset, length = offsets[shard]
                data = self._fetch_range(shard, name, offset, length)
                fragments[shard] = data
                if data is None:
                    self._bad_shards.add(shard)
        return all(fragments[shard] is not None for shard in shards)

    def _fetch_range(self, shard, column, offset, length):
        parts = []
        fetched = 0
        while fetched < length:
            want = min(ARCHIVE_MAX_FETCH, length - fetched)
            try:
                piece = self._fetch(shard, column, offset + fetched, want)
            except OSError:
                return None
            if not isinstance(piece, (bytes, bytearray, memoryview)):
                return None
            piece = bytes(piece)
            if len(piece) != want:
                return None
            parts.append(piece)
            fetched += want
        return b"".join(parts)
