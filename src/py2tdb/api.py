import os
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from psycopg_pool import ConnectionPool, PoolTimeout
from pydantic import AwareDatetime, BaseModel, Field, model_validator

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
)
from py2tdb.store import Embed, Reader, Snapshot, Store


class At(BaseModel, extra="forbid"):
    """A snapshot: the latest event, or the one named by event or known_at,
    read at valid_at (default: that event's commit time, known_at, or now
    for the latest event and event 0, the empty store).
    """

    event: int | None = None
    known_at: AwareDatetime | None = None
    valid_at: AwareDatetime | None = None

    @model_validator(mode="after")
    def _one_transaction_time(self) -> At:
        if self.event is not None and self.known_at is not None:
            raise ValueError("give event or known_at, not both")
        return self

    def snapshot(self, reader: Reader) -> Snapshot:
        if self.event is not None:
            snapshot = reader.at(self.event)
        elif self.known_at is not None:
            snapshot = reader.known_at(self.known_at)
        else:
            snapshot = reader.latest()
        return (
            snapshot
            if self.valid_at is None
            else snapshot.valid_at(self.valid_at)
        )


class KeyAt(At):
    key: str


class SearchAt(At):
    q: str
    limit: Annotated[int, Field(ge=1, le=50)] = 5


class KeyQuery(BaseModel, extra="forbid"):
    key: str


class DiffQuery(BaseModel, extra="forbid"):
    from_event: int | None = None
    from_known_at: AwareDatetime | None = None
    from_valid_at: AwareDatetime | None = None
    to_event: int | None = None
    to_known_at: AwareDatetime | None = None
    to_valid_at: AwareDatetime | None = None

    @model_validator(mode="after")
    def _sides_are_snapshots(self) -> DiffQuery:
        self.sides()
        return self

    def sides(self) -> tuple[At, At]:
        return (
            At(
                event=self.from_event,
                known_at=self.from_known_at,
                valid_at=self.from_valid_at,
            ),
            At(
                event=self.to_event,
                known_at=self.to_known_at,
                valid_at=self.to_valid_at,
            ),
        )


class SetEdit(BaseModel, extra="forbid"):
    """Gives key value from `from` until the key's next run starts; null
    ends the key.
    """

    op: Literal["set"]
    key: str
    from_: Annotated[AwareDatetime, Field(alias="from")]
    value: Value | None

    def edit(self) -> Edit:
        return Set(self.key, self.from_, self.value)


class MoveEdit(BaseModel, extra="forbid"):
    """Moves the start of key's run at `from` to `to`."""

    op: Literal["move"]
    key: str
    from_: Annotated[AwareDatetime, Field(alias="from")]
    to: AwareDatetime

    def edit(self) -> Edit:
        return Move(self.key, self.from_, self.to)


class RemoveEdit(BaseModel, extra="forbid"):
    """Removes key's run at `from`."""

    op: Literal["remove"]
    key: str
    from_: Annotated[AwareDatetime, Field(alias="from")]

    def edit(self) -> Edit:
        return Remove(self.key, self.from_)


EditJson = Annotated[
    SetEdit | MoveEdit | RemoveEdit, Field(discriminator="op")
]


def _edit_json(edit: Edit) -> SetEdit | MoveEdit | RemoveEdit:
    match edit:
        case Set(key, start, value):
            return SetEdit.model_validate(
                {"op": "set", "key": key, "from": start, "value": value}
            )
        case Move(key, start, to):
            return MoveEdit.model_validate(
                {"op": "move", "key": key, "from": start, "to": to}
            )
        case Remove(key, start):
            return RemoveEdit.model_validate(
                {"op": "remove", "key": key, "from": start}
            )


class CommitIn(BaseModel, extra="forbid"):
    source: str
    based_on: Annotated[int, Field(ge=0)] | None = None
    edits: list[EditJson]


class RunOut(BaseModel):
    """key's value from `from` until its next run starts, and the event
    that recorded it there.
    """

    from_: Annotated[datetime, Field(alias="from")]
    value: Value | None
    event: int
    committed_at: datetime
    source: str

    @classmethod
    def of(cls, run: Run) -> RunOut:
        return cls.model_validate(
            {
                "from": run.start,
                "value": run.value,
                "event": run.event_id,
                "committed_at": run.committed_at,
                "source": run.source,
            }
        )


@dataclass(frozen=True)
class EventOut:
    id: int
    committed_at: datetime
    source: str
    edits: list[EditJson]

    @classmethod
    def of(cls, event: Event) -> EventOut:
        return cls(
            event.id,
            event.committed_at,
            event.source,
            [_edit_json(edit) for edit in event.edits],
        )


@dataclass(frozen=True)
class HistoryEntry:
    event: int
    committed_at: datetime
    source: str
    edit: EditJson

    @classmethod
    def of(cls, entry: RecordedEdit) -> HistoryEntry:
        return cls(
            entry.event_id,
            entry.committed_at,
            entry.source,
            _edit_json(entry.edit),
        )


@dataclass(frozen=True)
class SnapshotOut:
    event: int
    valid_at: datetime

    @classmethod
    def of(cls, snapshot: Snapshot) -> SnapshotOut:
        return cls(snapshot.event_id, snapshot.valid_through)


@dataclass(frozen=True)
class ValueOut:
    snapshot: SnapshotOut
    key: str
    value: Value | None


@dataclass(frozen=True)
class BlameOut:
    snapshot: SnapshotOut
    key: str
    run: RunOut | None


@dataclass(frozen=True)
class TimelineOut:
    snapshot: SnapshotOut
    key: str
    runs: list[RunOut]


@dataclass(frozen=True)
class StateOut:
    snapshot: SnapshotOut
    state: dict[str, Value]


@dataclass(frozen=True)
class Match:
    key: str
    value: Value


@dataclass(frozen=True)
class SearchOut:
    snapshot: SnapshotOut
    matches: list[Match]


@dataclass(frozen=True)
class ChangepointsOut:
    snapshot: SnapshotOut
    changepoints: list[datetime]


@dataclass(frozen=True)
class DeltaOut:
    change: Literal["added", "removed", "changed"]
    before: Value | None
    after: Value | None

    @classmethod
    def of(cls, delta: Delta) -> DeltaOut:
        match delta:
            case Added(value):
                return cls("added", None, value)
            case Removed(value):
                return cls("removed", value, None)
            case Changed(before, after):
                return cls("changed", before, after)


@dataclass(frozen=True)
class DiffOut:
    before: SnapshotOut
    after: SnapshotOut
    changes: dict[str, DeltaOut]


@dataclass(frozen=True)
class Committed:
    """The event, and each edited key's runs right after it."""

    event: int
    timelines: dict[str, list[RunOut]]


_bearer = HTTPBearer(description="An API key from create_api_key.")


def _reader(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials, Depends(_bearer)],
) -> Iterator[Reader]:
    pool: ConnectionPool = request.app.state.pool
    embed: Embed | None = request.app.state.embed
    with pool.connection() as connection:
        [(tenant, writable)] = connection.execute(
            "SELECT tenant, writable FROM api_key_tenant(%s)",
            [credentials.credentials],
        ).fetchall()
        if tenant is None:
            raise HTTPException(
                401, "unknown API key", headers={"WWW-Authenticate": "Bearer"}
            )
        yield (Store if writable else Reader)(connection, tenant, embed)


def _store(reader: Annotated[Reader, Depends(_reader)]) -> Store:
    if not isinstance(reader, Store):
        raise HTTPException(403, "this API key is read-only")
    return reader


type ReaderDep = Annotated[Reader, Depends(_reader)]


def create_app(
    conninfo: str, embed: Embed | None, cors_origin: str | None = None
) -> FastAPI:
    """Returns the HTTP API; conninfo must log in as pg2tdb_app.

    Without embed, search is off and /search answers 503. A page served
    from cors_origin may read through the API from a browser.
    """

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        with ConnectionPool(
            conninfo, kwargs={"autocommit": True}, open=False
        ) as pool:
            pool.open(wait=True)
            app.state.pool = pool
            app.state.embed = embed
            yield

    app = FastAPI(
        title="2TDB",
        summary="A bitemporal key-value store.",
        lifespan=lifespan,
    )
    if cors_origin:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=[cors_origin],
            allow_methods=["GET"],
            allow_headers=["Authorization"],
        )

    @app.exception_handler(InvalidInput)
    @app.exception_handler(EmptyCommit)
    @app.exception_handler(IdempotencyKeyReused)
    def _unprocessable(request: Request, error: Exception) -> JSONResponse:
        return JSONResponse({"detail": str(error)}, status_code=422)

    @app.exception_handler(Refused)
    @app.exception_handler(ChangedSince)
    def _conflict(request: Request, error: Exception) -> JSONResponse:
        return JSONResponse({"detail": str(error)}, status_code=409)

    @app.exception_handler(OutOfRange)
    def _not_found(request: Request, error: OutOfRange) -> JSONResponse:
        return JSONResponse({"detail": str(error)}, status_code=404)

    @app.exception_handler(PoolTimeout)
    def _busy(request: Request, error: PoolTimeout) -> JSONResponse:
        return JSONResponse(
            {"detail": "no database connection free; try again"},
            status_code=503,
        )

    @app.exception_handler(SearchUnavailable)
    def _unavailable(
        request: Request, error: SearchUnavailable
    ) -> JSONResponse:
        return JSONResponse({"detail": str(error)}, status_code=503)

    @app.post("/events", status_code=201)
    def commit(
        body: CommitIn,
        store: Annotated[Store, Depends(_store)],
        idempotency_key: Annotated[
            str | None,
            Header(
                description="The client's name for this request, such as "
                "a UUID, of 1 to 255 characters."
            ),
        ] = None,
    ) -> Committed:
        """Applies the edits in order as one event.

        A refused edit, or edits that together change nothing, get 409 and
        commit nothing. So does a request with based_on, the event its
        writer read (0 for an empty store), if one of its keys was edited
        after that event. A request that repeats an earlier one's
        Idempotency-Key gets the earlier response and commits nothing;
        reusing the key for a different request gets 422.
        """
        edits = [edit.edit() for edit in body.edits]
        event_id = store.commit(
            edits,
            source=body.source,
            idempotency_key=idempotency_key,
            based_on=body.based_on,
        )
        snapshot = store.at(event_id)
        return Committed(
            event_id,
            {
                key: [RunOut.of(run) for run in snapshot.timeline(key)]
                for key in dict.fromkeys(edit.key for edit in edits)
            },
        )

    @app.get("/events/{event_id}")
    def event(event_id: int, reader: ReaderDep) -> EventOut:
        return EventOut.of(reader.event(event_id))

    @app.get("/value")
    def value(query: Annotated[KeyAt, Query()], reader: ReaderDep) -> ValueOut:
        snapshot = query.snapshot(reader)
        return ValueOut(
            SnapshotOut.of(snapshot), query.key, snapshot.get(query.key)
        )

    @app.get("/blame")
    def blame(query: Annotated[KeyAt, Query()], reader: ReaderDep) -> BlameOut:
        """Returns the run deciding key's value, ended ones included."""
        snapshot = query.snapshot(reader)
        run = snapshot.blame(query.key)
        return BlameOut(
            SnapshotOut.of(snapshot),
            query.key,
            None if run is None else RunOut.of(run),
        )

    @app.get("/timeline")
    def timeline(
        query: Annotated[KeyAt, Query()], reader: ReaderDep
    ) -> TimelineOut:
        """Returns key's runs as of the snapshot's event, at every valid
        time.
        """
        snapshot = query.snapshot(reader)
        runs = [RunOut.of(run) for run in snapshot.timeline(query.key)]
        return TimelineOut(SnapshotOut.of(snapshot), query.key, runs)

    @app.get("/state")
    def state(query: Annotated[At, Query()], reader: ReaderDep) -> StateOut:
        snapshot = query.snapshot(reader)
        return StateOut(SnapshotOut.of(snapshot), snapshot.state())

    @app.get("/search")
    def search(
        query: Annotated[SearchAt, Query()], reader: ReaderDep
    ) -> SearchOut:
        """Returns the facts held at the snapshot that are closest in meaning
        to q, closest first.
        """
        snapshot = query.snapshot(reader)
        matches = [
            Match(key, value)
            for key, value in snapshot.search(query.q, query.limit).items()
        ]
        return SearchOut(SnapshotOut.of(snapshot), matches)

    @app.get("/changepoints")
    def changepoints(
        query: Annotated[At, Query()], reader: ReaderDep
    ) -> ChangepointsOut:
        snapshot = query.snapshot(reader)
        return ChangepointsOut(
            SnapshotOut.of(snapshot), snapshot.changepoints()
        )

    @app.get("/diff")
    def diff(
        query: Annotated[DiffQuery, Query()], reader: ReaderDep
    ) -> DiffOut:
        before, after = (side.snapshot(reader) for side in query.sides())
        changes = {
            key: DeltaOut.of(delta)
            for key, delta in before.diff(after).items()
        }
        return DiffOut(SnapshotOut.of(before), SnapshotOut.of(after), changes)

    @app.get("/history")
    def history(
        query: Annotated[KeyQuery, Query()], reader: ReaderDep
    ) -> list[HistoryEntry]:
        """Returns every edit of key, in the order applied."""
        return [HistoryEntry.of(entry) for entry in reader.history(query.key)]

    @app.get("/keys")
    def keys(reader: ReaderDep) -> list[str]:
        """Returns every key that ever had a run, ended ones included."""
        return reader.keys()

    return app


def from_environment() -> FastAPI:
    """The app for `uvicorn --factory`, connecting to PY2TDB_DATABASE_URL.

    PY2TDB_SEARCH is on (the default) or off; search needs the `search`
    extra. PY2TDB_CORS_ORIGIN, if set, names the one origin whose pages may
    read.
    """
    match os.environ.get("PY2TDB_SEARCH", "on"):
        case "on":
            from py2tdb.embedding import Embedder

            embed = Embedder()
        case "off":
            embed = None
        case other:
            raise ValueError(f"PY2TDB_SEARCH must be on or off, not {other!r}")
    return create_app(
        os.environ["PY2TDB_DATABASE_URL"],
        embed,
        os.environ.get("PY2TDB_CORS_ORIGIN"),
    )
