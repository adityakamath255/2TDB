import math
from dataclasses import dataclass
from datetime import datetime

type Value = bool | int | float | str

_INT_MIN = -(2**63)
_INT_MAX = 2**63 - 1


class StoreError(Exception):
    pass


class InvalidInput(StoreError):
    pass


class EmptyCommit(StoreError):
    def __init__(self) -> None:
        super().__init__("cannot commit an empty collection of edits")


class Refused(StoreError):
    """An edit names a run start that doesn't exist, moves a run onto or past
    another's start, or changes nothing; or a write's edits cancel out.
    """


class ChangedSince(StoreError):
    def __init__(self, keys: list[str], event_id: int) -> None:
        super().__init__(
            f"changed after event {event_id}: {', '.join(keys)}; read again "
            "before writing"
        )
        self.keys = keys
        self.event_id = event_id


class IdempotencyKeyReused(StoreError):
    def __init__(self, key: str) -> None:
        super().__init__(
            f"idempotency key {key!r} was used for a different request"
        )
        self.key = key


# not a StoreError, which means input the caller can fix; the agent hands
# those back to the model
class SearchUnavailable(Exception):
    """Search can't run: the reader has no embedder, or some facts have no
    embedding yet.
    """


class OutOfRange(StoreError):
    def __init__(self, event_id: int, length: int) -> None:
        super().__init__(f"no event {event_id}: the log holds {length} events")
        self.event_id = event_id
        self.length = length


def aware(time: datetime) -> datetime:
    """Returns time if it has a UTC offset; raises InvalidInput otherwise."""
    if not isinstance(time, datetime) or time.utcoffset() is None:
        raise InvalidInput(
            f"expected a datetime with a UTC offset, got {time!r}"
        )
    return time


def _check_text(what: str, text: object) -> None:
    if not isinstance(text, str) or text == "" or "\x00" in text:
        raise InvalidInput(
            f"{what} must be a non-empty string without NUL, got {text!r}"
        )


def _check_value(value: object) -> None:
    match value:
        case bool():
            pass
        case int() if not _INT_MIN <= value <= _INT_MAX:
            raise InvalidInput(f"integer {value} does not fit in 64 bits")
        case float() if not math.isfinite(value):
            raise InvalidInput(f"float {value} is not finite")
        case str() if "\x00" in value:
            raise InvalidInput("strings cannot contain NUL")
        case int() | float() | str():
            pass
        case _:
            raise InvalidInput(
                f"unsupported value type {type(value).__name__}"
            )


def check_source(source: object) -> None:
    """Raises InvalidInput unless source can name where an event came from."""
    _check_text("source", source)


def check_idempotency_key(key: str) -> None:
    """Raises InvalidInput unless key is text of 1 to 255 characters."""
    _check_text("an idempotency key", key)
    if len(key) > 255:
        raise InvalidInput(
            f"an idempotency key has at most 255 characters, got {len(key)}"
        )


@dataclass(frozen=True)
class Set:
    """Gives key value from start until the key's next run starts, splitting
    the run in force at start or replacing the one starting there. None ends
    the key from start.
    """

    key: str
    start: datetime
    value: Value | None

    def __post_init__(self) -> None:
        _check_text("key", self.key)
        aware(self.start)
        if self.value is not None:
            _check_value(self.value)


@dataclass(frozen=True)
class Move:
    """Moves the start of key's run at start to to, which must lie between
    the starts of the runs before and after it.
    """

    key: str
    start: datetime
    to: datetime

    def __post_init__(self) -> None:
        _check_text("key", self.key)
        aware(self.start)
        aware(self.to)


@dataclass(frozen=True)
class Remove:
    """Removes key's run at start, so the run before it, if any, lasts until
    the next run starts.
    """

    key: str
    start: datetime

    def __post_init__(self) -> None:
        _check_text("key", self.key)
        aware(self.start)


type Edit = Set | Move | Remove


@dataclass(frozen=True)
class Run:
    """A key's value from start until the key's next run starts, and the
    event that recorded it there.
    """

    start: datetime
    value: Value | None
    event_id: int
    committed_at: datetime
    source: str


@dataclass(frozen=True)
class Event:
    """An event and the edits it applied, in order."""

    id: int
    committed_at: datetime
    source: str
    edits: tuple[Edit, ...]


@dataclass(frozen=True)
class RecordedEdit:
    event_id: int
    committed_at: datetime
    source: str
    edit: Edit


@dataclass(frozen=True)
class Added:
    value: Value


@dataclass(frozen=True)
class Removed:
    value: Value


@dataclass(frozen=True)
class Changed:
    before: Value
    after: Value


type Delta = Added | Removed | Changed
