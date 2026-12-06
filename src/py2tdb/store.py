import hashlib
import json
import threading
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from importlib.resources import files
from string.templatelib import Template

import psycopg

from py2tdb.model import (
    Added,
    Changed,
    ChangedSince,
    Delta,
    Edit,
    EmptyCommit,
    Event,
    IdempotencyKeyReused,
    InvalidInput,
    Move,
    OutOfRange,
    RecordedEdit,
    Refused,
    Remove,
    Removed,
    Run,
    SearchUnavailable,
    Set,
    Value,
    aware,
    check_idempotency_key,
    check_source,
)

_KINDS = ("bool", "int", "float", "str")

_EMBEDDING_BATCH = 256

type Embed = Callable[[Sequence[str]], Sequence[Sequence[float]]]

# a key's runs, start to value
type Timeline = dict[datetime, Value | None]

# every key once, ascending, with one index probe per key; SELECT DISTINCT
# reads every row and measured 4.5x slower at 1,000 keys of 200 rows each
_KEYS = t"""
    WITH RECURSIVE keys (key) AS (
        (SELECT key FROM changes ORDER BY key LIMIT 1)
        UNION ALL
        SELECT (
            SELECT c.key FROM changes c
            WHERE c.key > keys.key ORDER BY c.key LIMIT 1
        )
        FROM keys WHERE keys.key IS NOT NULL
    )
"""


def install(connection: psycopg.Connection) -> None:
    """Creates the schema and the pg2tdb_app role.

    Run as the owner of an empty database.
    """
    connection.execute(files("py2tdb").joinpath("schema.sql").read_bytes())


def embed_missing(connection: psycopg.Connection, embed: Embed) -> int:
    """Embeds every fact, in every tenant, that has no embedding yet, and
    returns how many it embedded.

    Run as the database owner, in autocommit mode. Each batch commits on its
    own, so an interrupted run keeps its progress, and rerunning is safe.
    """
    embedded = 0
    while True:
        with connection.transaction():
            rows = connection.execute(t"""
                SELECT c.tenant, c.key, c.valid, c.seq,
                       c.kind, c.bool_value, c.int_value, c.float_value,
                       c.str_value
                FROM changes c
                WHERE c.kind <> 'delete' AND NOT EXISTS (
                    SELECT FROM embeddings e
                    WHERE (e.tenant, e.key, e.valid, e.seq)
                        = (c.tenant, c.key, c.valid, c.seq)
                )
                LIMIT {_EMBEDDING_BATCH}
            """).fetchall()
            if not rows:
                return embedded
            vectors = embed([_text(row[1], _value(row[4:])) for row in rows])
            connection.cursor().executemany(
                """
                INSERT INTO embeddings (tenant, key, valid, seq, embedding)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                [
                    (*row[:4], _vector(vector))
                    for row, vector in zip(rows, vectors, strict=True)
                ],
            )
        embedded += len(rows)


def _encode(
    value: Value | None,
) -> tuple[str, bool | None, int | None, float | None, str | None]:
    match value:
        case None:
            return ("delete", None, None, None, None)
        case bool():
            return ("bool", value, None, None, None)
        case int():
            return ("int", None, value, None, None)
        case float():
            return ("float", None, None, value, None)
        case str():
            return ("str", None, None, None, value)


# the columns of edits from op on
def _edit_columns(edit: Edit) -> tuple:
    match edit:
        case Set(key, start, value):
            return ("set", key, start, None, *_encode(value))
        case Move(key, start, to):
            return ("move", key, start, to, *[None] * 5)
        case Remove(key, start):
            return ("remove", key, start, None, *[None] * 5)


# expects columns: op, key, valid, moved_to, then _decode's
def _edit(columns: Sequence) -> Edit:
    op, key, valid, moved_to, *value = columns
    match op:
        case "set":
            return Set(key, valid, _decode(value))
        case "move":
            return Move(key, valid, moved_to)
        case _:
            return Remove(key, valid)


def _text(key: str, value: Value) -> str:
    return f"{key}: {value}"


def _vector(vector: Sequence[float]) -> str:
    return "[" + ",".join(map(str, vector)) + "]"


# stored with each event committed under an idempotency key, so a change to
# this encoding makes a retry of an earlier request fail as a reused key.
# edits keep their order, which decides their effect; times compare as
# instants.
def _request_hash(
    source: str, edits: Sequence[Edit], based_on: int | None
) -> bytes:
    request = [source, based_on, [_edit_columns(edit) for edit in edits]]
    encoded = json.dumps(
        request, default=lambda time: time.astimezone(UTC).isoformat()
    )
    return hashlib.sha256(encoded.encode()).digest()


# expects columns: kind, bool_value, int_value, float_value, str_value
def _decode(columns: Sequence) -> Value | None:
    return None if columns[0] == "delete" else _value(columns)


# expects _decode's columns, of a kind other than delete
def _value(columns: Sequence) -> Value:
    kind, *values = columns
    return values[_KINDS.index(kind)]


# expects columns: valid, seq, committed_at, source, then _decode's
def _run(row: tuple) -> Run:
    valid, seq, committed_at, source, *value = row
    return Run(valid, _decode(value), seq, committed_at, source)


def _same(a: Value | None, b: Value | None) -> bool:
    """Whether a and b are the same value; 1, 1.0 and True all differ."""
    return type(a) is type(b) and a == b


def _show_time(time: datetime) -> str:
    """time in UTC, as a date if it is midnight UTC."""
    utc = time.astimezone(UTC)
    midnight = utc.replace(hour=0, minute=0, second=0, microsecond=0)
    return utc.date().isoformat() if utc == midnight else utc.isoformat()


def _merged(timeline: Timeline) -> Timeline:
    """timeline without the runs that equal the run before them; before the
    first run, a key has no value.
    """
    merged: Timeline = {}
    before = None
    for start in sorted(timeline):
        if not _same(timeline[start], before):
            merged[start] = before = timeline[start]
    return merged


def _equal(a: Timeline, b: Timeline) -> bool:
    return a.keys() == b.keys() and all(_same(a[s], b[s]) for s in a)


def _apply(timeline: Timeline, edit: Edit) -> Timeline:
    """Returns timeline after edit.

    Raises Refused if edit names a start that timeline lacks, moves a run
    onto or past another run's start, or leaves the key's value the same at
    every valid time.
    """
    key = edit.key
    edited = dict(timeline)
    unchanged = f"{key} would read the same at every valid time"
    match edit:
        case Set(_, start, value):
            edited[start] = value
            unchanged = (
                f"{key} is already {json.dumps(value)} at {_show_time(start)}"
            )
        case Move(_, start) | Remove(_, start) if start not in timeline:
            raise Refused(f"no {key} run starts at {_show_time(start)}")
        case Move(_, start, to):
            if to != start and to in timeline:
                raise Refused(
                    f"a {key} run already starts at {_show_time(to)}"
                )
            passed = [
                s for s in timeline if min(start, to) < s < max(start, to)
            ]
            if passed:
                nearest = min(passed, key=lambda s: abs(s - start))
                raise Refused(
                    f"moving the {key} run at {_show_time(start)} to "
                    f"{_show_time(to)} would pass the run at "
                    f"{_show_time(nearest)}; remove it and set it instead"
                )
            edited[to] = edited.pop(start)
        case Remove(_, start):
            del edited[start]
    if _equal(_merged(timeline), _merged(edited)):
        raise Refused(f"{unchanged}; this edit changes nothing")
    return edited


class Reader:
    """Read access to one tenant's history.

    The connection must be in autocommit mode; each call runs in its own
    read-only transaction, and calls from several threads take turns. embed
    turns text into vectors for search, and must be the model that embedded
    the stored facts; without it, search is off.
    """

    def __init__(
        self,
        connection: psycopg.Connection,
        tenant: int,
        embed: Embed | None = None,
    ) -> None:
        if not connection.autocommit:
            raise ValueError("the connection must be in autocommit mode")
        self._connection = connection
        self.tenant = tenant
        self._embed = embed
        # a connection runs one transaction at a time
        self._lock = threading.RLock()

    @contextmanager
    def _transaction(
        self, *, read_only: bool = True
    ) -> Iterator[psycopg.Connection]:
        with self._lock, self._connection.transaction():
            if read_only:
                self._connection.execute("SET TRANSACTION READ ONLY")
            self._connection.execute(
                t"SELECT set_config('app.tenant', {str(self.tenant)}, true)"
            )
            yield self._connection

    @staticmethod
    def _length(db: psycopg.Connection) -> int:
        [(length,)] = db.execute(
            "SELECT coalesce(max(seq), 0) FROM events"
        ).fetchall()
        return length

    def length(self) -> int:
        """Returns the number of events committed."""
        with self._transaction() as db:
            return self._length(db)

    def is_empty(self) -> bool:
        return self.length() == 0

    def at(self, event_id: int) -> Snapshot:
        """Returns the store as it stood right after event_id was committed,
        valid up to its commit time; event 0 is the empty store, valid up to
        now.

        Raises OutOfRange if there is no such event.
        """
        if event_id == 0:
            return Snapshot(self, 0, datetime.now(UTC))
        with self._transaction() as db:
            row = db.execute(
                t"SELECT committed_at FROM events WHERE seq = {event_id}"
            ).fetchone()
            if row is None:
                raise OutOfRange(event_id, self._length(db))
        return Snapshot(self, event_id, row[0])

    def known_at(self, time: datetime) -> Snapshot:
        """Returns what the store held at wall-clock time, valid up to then."""
        aware(time)
        with self._transaction() as db:
            [(event_id,)] = db.execute(t"""
                SELECT coalesce(max(seq), 0) FROM events
                WHERE committed_at <= {time}
            """).fetchall()
        return Snapshot(self, event_id, time)

    def latest(self) -> Snapshot:
        """Returns the store after its last event, valid up to now."""
        with self._transaction() as db:
            [(event_id, now)] = db.execute("""
                SELECT coalesce(max(seq), 0),
                       greatest(clock_timestamp(), max(committed_at))
                FROM events
            """).fetchall()
        return Snapshot(self, event_id, now)

    def event(self, event_id: int) -> Event:
        """Returns an event and its edits; raises OutOfRange if there is no
        such event.
        """
        with self._transaction() as db:
            row = db.execute(t"""
                SELECT committed_at, source FROM events WHERE seq = {event_id}
            """).fetchone()
            if row is None:
                raise OutOfRange(event_id, self._length(db))
            edits = db.execute(t"""
                SELECT op, key, valid, moved_to,
                       kind, bool_value, int_value, float_value, str_value
                FROM edits WHERE seq = {event_id}
                ORDER BY position
            """).fetchall()
        committed_at, source = row
        return Event(event_id, committed_at, source, tuple(map(_edit, edits)))

    def keys(self) -> list[str]:
        """Returns the sorted keys that ever had a run, ended ones included."""
        with self._transaction() as db:
            rows = db.execute(
                t"{_KEYS:q} SELECT key FROM keys WHERE key IS NOT NULL"
            ).fetchall()
        return [key for (key,) in rows]

    def history(self, key: str) -> list[RecordedEdit]:
        """Returns every edit of key, in the order applied."""
        with self._transaction() as db:
            rows = db.execute(t"""
                SELECT e.seq, ev.committed_at, ev.source,
                       e.op, e.key, e.valid, e.moved_to,
                       e.kind, e.bool_value, e.int_value, e.float_value,
                       e.str_value
                FROM edits e JOIN events ev USING (tenant, seq)
                WHERE e.key = {key}
                ORDER BY e.seq, e.position
            """).fetchall()
        return [
            RecordedEdit(seq, committed_at, source, _edit(columns))
            for seq, committed_at, source, *columns in rows
        ]


class Store(Reader):
    """Read and append access to one tenant's history."""

    def commit(
        self,
        edits: Iterable[Edit],
        *,
        source: str,
        idempotency_key: str | None = None,
        based_on: int | None = None,
    ) -> int:
        """Applies edits in order as one event and returns its ID.

        After the last edit, each run that equals the run before it merges
        into it. Raises EmptyCommit for no edits, before touching the
        database, and Refused, recording nothing, if an edit is refused or
        the edits together change nothing. With search on, also records each
        new run's embedding.

        With based_on, raises ChangedSince if an edit of one of the keys
        edited here was committed after event based_on (0 for an empty
        store), and OutOfRange if there is no such event.

        If this tenant already committed under idempotency_key, returns that
        event and records nothing, or raises IdempotencyKeyReused if that
        event came from a different request.
        """
        edits = list(edits)
        if not edits:
            raise EmptyCommit()
        check_source(source)
        request_hash = None
        if idempotency_key is not None:
            check_idempotency_key(idempotency_key)
            request_hash = _request_hash(source, edits, based_on)
        keys = list(dict.fromkeys(edit.key for edit in edits))
        with self._transaction(read_only=False) as db:
            db.execute(t"SELECT pg_advisory_xact_lock({self.tenant}::bigint)")
            # under the lock, so a concurrent retry waits for the first
            # commit and finds its event here
            if idempotency_key is not None:
                earlier = db.execute(t"""
                    SELECT seq, request_hash FROM events
                    WHERE idempotency_key = {idempotency_key}
                """).fetchone()
                if earlier is not None:
                    event_id, earlier_hash = earlier
                    if earlier_hash != request_hash:
                        raise IdempotencyKeyReused(idempotency_key)
                    return event_id
            if based_on is not None:
                length = self._length(db)
                if not 0 <= based_on <= length:
                    raise OutOfRange(based_on, length)
                changed = db.execute(t"""
                    SELECT DISTINCT key FROM edits
                    WHERE key = ANY({keys}) AND seq > {based_on}
                    ORDER BY key
                """).fetchall()
                if changed:
                    raise ChangedSince([key for (key,) in changed], based_on)
            [(event_id,)] = db.execute(t"""
                INSERT INTO events
                    (seq, committed_at, source, idempotency_key, request_hash)
                SELECT coalesce(max(seq), 0) + 1,
                       greatest(clock_timestamp(), max(committed_at)),
                       {source}, {idempotency_key}, {request_hash}
                FROM events
                RETURNING seq
            """).fetchall()
            live: dict[str, dict[datetime, tuple[Value | None, int]]] = {
                key: {} for key in keys
            }
            for key, valid, seq, *value in db.execute(t"""
                SELECT c.key, c.valid, c.seq,
                       c.kind, c.bool_value, c.int_value, c.float_value,
                       c.str_value
                FROM changes c
                WHERE c.key = ANY({keys}) AND NOT EXISTS (
                    SELECT FROM removals r
                    WHERE (r.tenant, r.key, r.valid, r.seq)
                        = (c.tenant, c.key, c.valid, c.seq)
                )
            """):
                live[key][valid] = (_decode(value), seq)
            timelines = {
                key: {start: value for start, (value, _) in runs.items()}
                for key, runs in live.items()
            }
            for position, edit in enumerate(edits, 1):
                try:
                    timelines[edit.key] = _apply(timelines[edit.key], edit)
                except Refused as error:
                    raise Refused(f"edit {position}: {error}") from None
            removed: list[tuple[str, datetime, int]] = []
            added: list[tuple[str, datetime, Value | None]] = []
            for key in keys:
                runs, merged = live[key], _merged(timelines[key])
                removed += [
                    (key, start, seq)
                    for start, (value, seq) in runs.items()
                    if start not in merged or not _same(merged[start], value)
                ]
                added += [
                    (key, start, value)
                    for start, value in merged.items()
                    if start not in runs or not _same(runs[start][0], value)
                ]
            if not removed and not added:
                raise Refused(
                    "the edits cancel out; this write changes nothing"
                )
            db.cursor().executemany(
                """
                INSERT INTO edits
                    (seq, position, op, key, valid, moved_to, kind,
                     bool_value, int_value, float_value, str_value)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                [
                    (event_id, position, *_edit_columns(edit))
                    for position, edit in enumerate(edits)
                ],
            )
            db.cursor().executemany(
                """
                INSERT INTO removals (key, valid, seq, removed_seq)
                VALUES (%s, %s, %s, %s)
                """,
                [(*run, event_id) for run in removed],
            )
            db.cursor().executemany(
                """
                INSERT INTO changes
                    (seq, key, valid, kind, bool_value, int_value, float_value,
                     str_value)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                [
                    (event_id, key, start, *_encode(value))
                    for key, start, value in added
                ],
            )
            if self._embed is not None:
                held = [
                    (key, start, _text(key, value))
                    for key, start, value in added
                    if value is not None
                ]
                vectors = self._embed([text for _, _, text in held])
                db.cursor().executemany(
                    """
                    INSERT INTO embeddings (seq, key, valid, embedding)
                    VALUES (%s, %s, %s, %s)
                    """,
                    [
                        (event_id, key, start, _vector(vector))
                        for (key, start, _), vector in zip(
                            held, vectors, strict=True
                        )
                    ],
                )
        return event_id


@dataclass(frozen=True)
class Snapshot:
    """The store at one point on each time axis.

    event_id is the last event included (0: before the first event).
    valid_through is the valid time read at.
    """

    reader: Reader
    event_id: int
    valid_through: datetime

    def valid_at(self, time: datetime) -> Snapshot:
        return replace(self, valid_through=aware(time))

    def _live(self) -> Template:
        """Whether row c of changes is a run here, as an SQL condition."""
        return t"""
            c.seq <= {self.event_id}
            AND NOT EXISTS (
                SELECT FROM removals r
                WHERE (r.tenant, r.key, r.valid, r.seq)
                    = (c.tenant, c.key, c.valid, c.seq)
                  AND r.removed_seq <= {self.event_id}
            )
        """

    def _winner(self, key: Template) -> Template:
        """The run deciding the key here, ended ones included, as a query on
        changes; key is an SQL expression.
        """
        return t"""
            SELECT * FROM changes c
            WHERE c.key = {key:q}
              AND c.valid <= {self.valid_through}
              AND {self._live():q}
            ORDER BY c.valid DESC
            LIMIT 1
        """

    def get(self, key: str) -> Value | None:
        winner = self._winner(t"{key}")
        with self.reader._transaction() as db:
            row = db.execute(t"""
                SELECT kind, bool_value, int_value, float_value, str_value
                FROM ({winner:q}) AS w
            """).fetchone()
        return None if row is None else _decode(row)

    def blame(self, key: str) -> Run | None:
        """Returns the run deciding get(key), ended ones included."""
        winner = self._winner(t"{key}")
        with self.reader._transaction() as db:
            row = db.execute(t"""
                SELECT w.valid, w.seq, e.committed_at, e.source,
                       w.kind, w.bool_value, w.int_value, w.float_value,
                       w.str_value
                FROM ({winner:q}) AS w JOIN events e USING (tenant, seq)
            """).fetchone()
        return None if row is None else _run(row)

    def timeline(self, key: str) -> list[Run]:
        """Returns key's runs as of event_id, at every valid time."""
        with self.reader._transaction() as db:
            rows = db.execute(t"""
                SELECT c.valid, c.seq, e.committed_at, e.source,
                       c.kind, c.bool_value, c.int_value, c.float_value,
                       c.str_value
                FROM changes c JOIN events e USING (tenant, seq)
                WHERE c.key = {key} AND {self._live():q}
                ORDER BY c.valid
            """).fetchall()
        return [_run(row) for row in rows]

    def _winners(self) -> Template:
        """The run deciding each key here, ended ones included."""
        return t"""
            {_KEYS:q}
            SELECT w.*
            FROM keys CROSS JOIN LATERAL ({self._winner(t"keys.key"):q}) AS w
        """

    def state(self) -> dict[str, Value]:
        """Returns every key that has a value here, in ascending key order."""
        with self.reader._transaction() as db:
            rows = db.execute(t"""
                SELECT key, kind, bool_value, int_value, float_value, str_value
                FROM ({self._winners():q}) AS w
                WHERE kind <> 'delete'
                ORDER BY key
            """).fetchall()
        return {key: _value(columns) for key, *columns in rows}

    def search(self, text: str, limit: int = 5) -> dict[str, Value]:
        """Returns up to limit values held here, most similar to text first.

        Raises SearchUnavailable if search is off, or if a fact held here
        has no embedding.
        """
        if limit < 1:
            raise InvalidInput(f"limit must be positive, got {limit}")
        embed = self.reader._embed
        if embed is None:
            raise SearchUnavailable("search is off")
        (query,) = embed([text])
        with self.reader._transaction() as db:
            # a fact without an embedding sorts first, so if there is one,
            # the first row shows it
            rows = db.execute(t"""
                SELECT w.key, e.embedding IS NULL, w.kind, w.bool_value,
                       w.int_value, w.float_value, w.str_value
                FROM ({self._winners():q}) AS w
                    LEFT JOIN embeddings e USING (tenant, key, valid, seq)
                WHERE w.kind <> 'delete'
                ORDER BY e.embedding <=> {_vector(query)}::vector NULLS FIRST,
                         w.key
                LIMIT {limit}
            """).fetchall()
        if rows and rows[0][1]:
            raise SearchUnavailable(
                "some facts have no embedding yet; run "
                "`python -m py2tdb.embedding` to embed them"
            )
        return {key: _value(columns) for key, _, *columns in rows}

    def changepoints(self) -> list[datetime]:
        """Returns every valid time when some key changes, as of event_id."""
        with self.reader._transaction() as db:
            rows = db.execute(t"""
                SELECT DISTINCT c.valid FROM changes c
                WHERE {self._live():q}
                ORDER BY c.valid
            """).fetchall()
        return [valid for (valid,) in rows]

    def diff(self, other: Snapshot) -> dict[str, Delta]:
        """Returns how other differs from this snapshot, by key."""
        before, after = self.state(), other.state()
        deltas: dict[str, Delta] = {}
        for key in before.keys() - after.keys():
            deltas[key] = Removed(before[key])
        for key in after.keys() - before.keys():
            deltas[key] = Added(after[key])
        for key in before.keys() & after.keys():
            if not _same(before[key], after[key]):
                deltas[key] = Changed(before[key], after[key])
        return dict(sorted(deltas.items()))
