import random
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import psycopg
import pytest

from py2tdb import (
    Added,
    Changed,
    ChangedSince,
    Edit,
    EmptyCommit,
    Event,
    IdempotencyKeyReused,
    InvalidInput,
    Move,
    OutOfRange,
    RecordedRun,
    Refused,
    Remove,
    Removed,
    Run,
    SearchUnavailable,
    Set,
    Snapshot,
    Store,
    Value,
)
from py2tdb.embedding import Embedder
from py2tdb.store import embed_missing


def day(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


JAN, MAR, MAY, JUL = (day(f"2026-{month:02}-01") for month in (1, 3, 5, 7))


def commit(store: Store, *edits: Edit) -> int:
    return store.commit(edits, source="test")


def runs(snapshot: Snapshot, key: str) -> list[tuple[datetime, Value | None]]:
    return [(run.start, run.value) for run in snapshot.timeline(key)]


def test_transaction_time_travel_reflects_each_commit(store):
    commit(store, Set("x", JAN, 1))
    commit(store, Set("x", JAN, 2), Set("y", JAN, 9))
    commit(store, Set("x", MAR, None))

    assert store.at(0).state() == {}
    assert store.at(1).get("x") == 1
    assert store.at(2).get("x") == 2
    assert store.latest().get("x") is None
    assert store.latest().with_valid_at(JAN).get("x") == 2
    assert store.latest().get("y") == 9
    assert store.length() == 3
    with pytest.raises(OutOfRange) as raised:
        store.at(4)
    assert (raised.value.event_id, raised.value.length) == (4, 3)
    with pytest.raises(OutOfRange):
        store.event(4)


def test_values_round_trip_with_their_types(store):
    commit(
        store,
        Set("b", JAN, True),
        Set("i", JAN, 1),
        Set("f", JAN, 2.5),
        Set("s", JAN, "hi"),
    )

    state = store.latest().state()
    assert state == {"b": True, "i": 1, "f": 2.5, "s": "hi"}
    assert [type(state[key]) for key in "bifs"] == [bool, int, float, str]


def test_a_set_splits_the_run_in_force_up_to_the_next_start(store):
    commit(store, Set("x", JAN, "a"))
    commit(store, Set("x", JUL, "b"))
    commit(store, Set("x", MAR, "c"))

    assert runs(store.latest(), "x") == [(JAN, "a"), (MAR, "c"), (JUL, "b")]
    assert runs(store.at(2), "x") == [(JAN, "a"), (JUL, "b")]


def test_a_set_at_a_run_start_replaces_its_value(store):
    commit(store, Set("x", JAN, 1))
    commit(store, Set("x", JAN, 2))

    assert runs(store.latest(), "x") == [(JAN, 2)]
    assert store.at(1).with_valid_at(JAN).get("x") == 1


def test_a_move_shifts_a_start_and_blame_names_the_correction(store):
    store.commit([Set("seats", JAN, 5), Set("seats", MAY, 8)], source="msg-1")
    store.commit([Move("seats", MAY, MAR)], source="msg-2")

    april = store.latest().with_valid_at(day("2026-04-01"))
    assert runs(april, "seats") == [(JAN, 5), (MAR, 8)]
    assert april.blame("seats") == Run(
        MAR, 8, 2, store.event(2).committed_at, "msg-2"
    )
    assert store.at(1).with_valid_at(day("2026-04-01")).get("seats") == 5


def test_a_removed_run_gives_way_to_the_run_before_it_and_equal_runs_merge(
    store,
):
    commit(
        store,
        Set("plan", JAN, "pro"),
        Set("plan", MAR, "free"),
        Set("plan", MAY, "pro"),
        Set("n", JAN, 1),
        Set("n", MAR, 1.0),
        Set("n", MAY, True),
    )
    commit(store, Remove("plan", MAR))

    now = store.latest()
    assert runs(now, "plan") == [(JAN, "pro")]
    assert now.blame("plan").start == JAN
    assert runs(now, "n") == [(JAN, 1), (MAR, 1.0), (MAY, True)]

    commit(store, Set("plan", JUL, None))
    commit(store, Remove("plan", JAN))

    assert runs(store.latest(), "plan") == []


def test_edits_in_one_write_apply_in_order(store):
    commit(store, Set("x", JAN, 1), Set("x", JAN, 2), Move("x", JAN, MAR))

    assert runs(store.latest(), "x") == [(MAR, 2)]


@pytest.mark.parametrize(
    ("edits", "reason"),
    [
        (
            [Set("plan", JAN, "pro")],
            'edit 1: plan is already "pro" at 2026-01-01',
        ),
        ([Set("plan", day("2026-02-01"), "pro")], "changes nothing"),
        ([Set("plan", day("2025-12-01"), None)], "plan is already null"),
        ([Move("plan", JAN, JAN)], "changes nothing"),
        ([Move("plan", MAR, JUL)], "no plan run starts at 2026-03-01"),
        ([Remove("plan", MAR)], "no plan run starts at 2026-03-01"),
        ([Move("plan", JAN, MAY)], "a plan run already starts at 2026-05-01"),
        ([Move("plan", JAN, JUL)], "would pass the run at 2026-05-01"),
        ([Set("seats", JAN, 1), Remove("plan", MAR)], "edit 2: no plan run"),
        ([Set("plan", MAR, "team"), Remove("plan", MAR)], "cancel out"),
    ],
)
def test_edits_that_change_nothing_or_name_no_run_are_refused(
    store, edits, reason
):
    commit(store, Set("plan", JAN, "pro"), Set("plan", MAY, "free"))

    with pytest.raises(Refused, match=re.escape(reason)):
        commit(store, *edits)
    assert store.length() == 1
    assert store.latest().get("seats") is None


def test_based_on_refuses_a_write_to_keys_changed_since(store):
    read = commit(store, Set("plan", JAN, "pro"), Set("city", JAN, "Pune"))
    commit(store, Set("city", MAR, "Goa"))

    def write(based_on: int, *edits: Edit) -> int:
        return store.commit(edits, source="test", based_on=based_on)

    assert write(read, Set("plan", MAR, "free")) == 3
    with pytest.raises(ChangedSince) as raised:
        write(read, Set("plan", MAY, "team"), Set("city", MAY, "Delhi"))
    assert (raised.value.keys, raised.value.event_id) == (["city", "plan"], 1)
    with pytest.raises(ChangedSince):
        write(0, Set("plan", MAY, "team"))
    with pytest.raises(OutOfRange):
        write(4, Set("phone", JAN, "555-0100"))
    assert write(0, Set("phone", JAN, "555-0100")) == 4


def _merged(timeline: dict) -> dict:
    merged, before = {}, None
    for start in sorted(timeline):
        value = timeline[start]
        if (type(value), value) != (type(before), before):
            merged[start] = before = value
    return merged


def _typed(pairs) -> list:
    return [(start, type(value), value) for start, value in pairs]


def test_reads_agree_with_a_replay_of_the_committed_edits(store):
    random_ = random.Random(2026)
    keys = ["p", "q"]
    starts = [day(f"2026-{month:02}-01") for month in range(1, 7)]
    values = [1, 1.0, True, "a", "b", None]
    committed: list[list[Edit]] = []
    for _ in range(80):
        edits: list[Edit] = []
        for _ in range(random_.randint(1, 3)):
            key = random_.choice(keys)
            held = [run.start for run in store.latest().timeline(key)]
            start = random_.choice(held or starts)
            match random_.randrange(4):
                case 0 | 1:
                    edits.append(
                        Set(
                            key, random_.choice(starts), random_.choice(values)
                        )
                    )
                case 2:
                    edits.append(Move(key, start, random_.choice(starts)))
                case _:
                    edits.append(Remove(key, start))
        try:
            commit(store, *edits)
        except Refused:
            continue
        committed.append(edits)

    replayed: dict[str, dict] = {key: {} for key in keys}
    applied = set()
    assert len(committed) == store.length()
    for event_id, edits in enumerate(committed, 1):
        for edit in edits:
            applied.add(type(edit))
            timeline = replayed[edit.key]
            match edit:
                case Set(_, start, value):
                    timeline[start] = value
                case Move(_, start, to):
                    timeline[to] = timeline.pop(start)
                case Remove(_, start):
                    del timeline[start]
        snapshot = store.at(event_id)
        for key in keys:
            replayed[key] = _merged(replayed[key])
            assert _typed(runs(snapshot, key)) == _typed(
                sorted(replayed[key].items())
            )
            for time_ in starts:
                held = [s for s in replayed[key] if s <= time_]
                expected = replayed[key][max(held)] if held else None
                got = snapshot.with_valid_at(time_).get(key)
                assert (type(got), got) == (type(expected), expected)
    assert applied == {Set, Move, Remove}


def test_known_at_walks_the_log_by_wall_clock(store):
    for value in (1, 2, 3):
        commit(store, Set("x", JAN, value))
        time.sleep(0.002)

    def stamp(event_id: int) -> datetime:
        return store.event(event_id).committed_at

    before = stamp(1) - timedelta(seconds=1)
    assert store.known_at(before).get("x") is None
    assert store.known_at(before).event_id == 0
    assert store.known_at(before).state() == {}
    assert store.known_at(stamp(2)).event_id == 2
    assert store.known_at(stamp(1)).get("x") == 1
    assert store.known_at(stamp(2) - timedelta(microseconds=1)).get("x") == 1
    assert store.known_at(stamp(2)).get("x") == 2
    assert store.known_at(stamp(3) + timedelta(seconds=1)).get("x") == 3


def test_scheduled_changes_wait_for_their_valid_time(store):
    future = datetime.now(UTC) + timedelta(hours=1)
    commit(store, Set("price", JAN, 3), Set("price", future, 4))

    now = store.latest()
    assert now.get("price") == 3
    assert now.with_valid_at(future).get("price") == 4
    assert now.state() == {"price": 3}


def test_state_lists_the_values_at_a_coordinate(store):
    commit(store, Set("b", JAN, 2), Set("a", JAN, 1))
    commit(store, Set("b", MAR, None), Set("c", JAN, 3))

    assert list(store.latest().state().items()) == [("a", 1), ("c", 3)]
    assert list(store.at(1).state().items()) == [("a", 1), ("b", 2)]


def test_diff_spans_both_axes_and_tells_types_apart(store):
    commit(
        store,
        Set("same", JAN, 1),
        Set("flag", JAN, 1),
        Set("drop", JAN, 3),
        Set("x", JAN, 1),
        Set("x", JUL, 2),
    )
    commit(
        store,
        Set("flag", JAN, True),
        Set("drop", JAN, None),
        Set("add", JAN, 4),
    )

    now = store.latest()
    assert store.at(1).diff(now) == {
        "add": Added(4),
        "drop": Removed(3),
        "flag": Changed(1, True),
    }
    assert now.with_valid_at(JAN).diff(now.with_valid_at(JUL)) == {
        "x": Changed(1, 2)
    }


def test_changepoints_enumerate_the_valid_axis(store):
    assert store.latest().changepoints() == []

    commit(store, Set("x", JAN, "a"))
    commit(store, Set("x", MAY, "b"))
    commit(store, Set("y", MAR, True), Set("z", JUL, 1))
    commit(store, Remove("x", MAY))

    assert store.latest().changepoints() == [JAN, MAR, JUL]
    assert store.at(3).changepoints() == [JAN, MAR, MAY, JUL]
    assert store.at(1).changepoints() == [JAN]


def test_blame_names_the_run_in_force_and_its_source(store):
    store.commit([Set("x", JAN, "a")], source="message 1")
    store.commit([Set("x", MAR, "c")], source="message 2")
    store.commit([Set("x", MAY, None)], source="message 3")

    now = store.latest()
    assert now.with_valid_at(day("2026-02-01")).blame("x") == Run(
        JAN, "a", 1, store.event(1).committed_at, "message 1"
    )
    assert (
        now.with_valid_at(day("2026-04-01")).blame("x").source == "message 2"
    )
    assert now.get("x") is None
    ended = now.blame("x")
    assert (ended.event_id, ended.value) == (3, None)
    assert now.blame("y") is None


def test_held_snapshots_stay_fixed_across_connections(store, open_reader):
    first = commit(store, Set("x", JAN, 1))
    reader = open_reader(store.tenant)
    held = reader.latest()
    assert held.get("x") == 1

    # same valid time, so the correction would win at the held snapshot if
    # it could see it
    second = commit(store, Set("x", JAN, 2))
    fresh = reader.latest()

    assert held.event_id == first
    assert held.get("x") == 1
    assert held.state() == {"x": 1}
    assert fresh.event_id == second
    assert fresh.get("x") == 2
    assert fresh.state() == {"x": 2}


def test_keys_list_every_key_that_had_a_run_in_python_order(store):
    assert store.keys() == []
    keys = ["b", "B", "a-c", "ab", "é", "A"]
    commit(store, *(Set(key, JAN, 0) for key in keys))
    commit(store, Set("ab", MAR, None))

    assert store.keys() == sorted(keys)
    assert list(store.latest().state()) == sorted(set(keys) - {"ab"})


def test_history_lists_every_run_with_the_events_that_added_and_withdrew_it(
    store,
):
    store.commit([Set("x", JAN, 1), Set("y", JAN, 9)], source="msg-1")
    store.commit([Move("x", JAN, MAR), Set("x", MAY, None)], source="msg-2")
    store.commit([Remove("x", MAY)], source="msg-3")

    def at(event_id: int) -> datetime:
        return store.event(event_id).committed_at

    assert store.history("x") == [
        RecordedRun(Run(JAN, 1, 1, at(1), "msg-1"), 2),
        RecordedRun(Run(MAR, 1, 2, at(2), "msg-2"), None),
        RecordedRun(Run(MAY, None, 2, at(2), "msg-2"), 3),
    ]
    assert store.event(3) == Event(3, at(3), "msg-3")


def test_commit_takes_any_iterable_and_rejects_empty_input(store):
    with pytest.raises(EmptyCommit):
        store.commit([], source="test")
    assert store.is_empty()

    event_id = store.commit(
        (Set(key, JAN, True) for key in "ab"), source="test"
    )

    assert event_id == 1
    assert store.latest().state() == {"a": True, "b": True}


def test_commit_rolls_back_all_edits_when_one_fails(
    new_tenant, connect_app, open_store
):
    tenant = new_tenant()
    # a vector of the wrong size fails the insert into embeddings, which
    # runs after the rows of the event and its edits are inserted
    broken = Store(
        connect_app(),
        tenant,
        lambda texts: [[0.1] * (3 if t[0] == "z" else 384) for t in texts],
    )
    with pytest.raises(psycopg.errors.DataException):
        commit(broken, Set("a", JAN, 1), Set("z", JAN, 1))

    store = open_store(tenant)
    assert store.is_empty()
    assert store.history("a") == []
    assert commit(store, Set("a", JAN, 2)) == 1


@pytest.mark.parametrize(
    "make",
    [
        lambda: Set("x", JAN, float("nan")),
        lambda: Set("x", JAN, float("inf")),
        lambda: Set("x", JAN, 2**63),
        lambda: Set("x", JAN, b"bytes"),  # pyright: ignore[reportArgumentType]
        lambda: Set("x", JAN, "nul\x00"),
        lambda: Set("", JAN, 1),
        lambda: Set("x", datetime(2026, 1, 1), 1),
        lambda: Move("x", JAN, datetime(2026, 3, 1)),
        lambda: Remove("", JAN),
    ],
)
def test_edits_reject_what_the_store_cannot_hold(make):
    with pytest.raises(InvalidInput):
        make()


def test_reads_reject_timestamps_without_an_offset(store):
    with pytest.raises(InvalidInput):
        store.known_at(datetime(2020, 1, 1))
    with pytest.raises(InvalidInput):
        store.latest().with_valid_at(datetime(2020, 1, 1))


def test_every_event_names_its_source(store):
    with pytest.raises(InvalidInput):
        store.commit([Set("x", JAN, 1)], source="")
    assert store.is_empty()


def test_a_retried_commit_returns_its_event_without_recording_it(store):
    oct_ = day("2026-10-01")
    first = store.commit(
        [Set("city", JAN, "Pune"), Set("plan", oct_, "pro")],
        source="msg-1",
        idempotency_key="k1",
    )
    # the same instant at another offset is the same request
    retry = store.commit(
        [
            Set("city", JAN, "Pune"),
            Set(
                "plan", datetime.fromisoformat("2026-10-01T05:30+05:30"), "pro"
            ),
        ],
        source="msg-1",
        idempotency_key="k1",
    )

    assert retry == first
    assert store.length() == 1


def test_a_reused_idempotency_key_rejects_a_different_request(store):
    store.commit(
        [Set("city", JAN, "Pune")], source="msg-1", idempotency_key="k1"
    )

    for edits, source, based_on in [
        ([Set("city", JAN, "Goa")], "msg-1", None),
        ([Set("city", JAN, "Pune")], "msg-2", None),
        ([Set("city", JAN, "Pune")], "msg-1", 0),
    ]:
        with pytest.raises(IdempotencyKeyReused):
            store.commit(
                edits, source=source, idempotency_key="k1", based_on=based_on
            )
    assert store.length() == 1


def test_idempotency_keys_belong_to_their_tenant(new_store):
    a, b = new_store(), new_store()
    a.commit([Set("x", JAN, 1)], source="test", idempotency_key="k1")

    assert (
        b.commit([Set("x", JAN, 2)], source="test", idempotency_key="k1") == 1
    )
    assert b.latest().get("x") == 2


@pytest.mark.parametrize("key", ["", "k" * 256, "nul\x00"])
def test_idempotency_keys_are_short_nonempty_text(store, key):
    with pytest.raises(InvalidInput):
        store.commit([Set("x", JAN, 1)], source="test", idempotency_key=key)
    assert store.is_empty()


def test_erasing_a_key_removes_it_from_every_snapshot(store, owner):
    request = [Set("phone", JAN, "555-0100"), Set("city", JAN, "Pune")]
    store.commit(request, source="msg-1", idempotency_key="k1")
    commit(store, Move("phone", JAN, MAR))

    [(erasure,)] = owner.execute(
        "SELECT erase_key(%s, 'phone')", [store.tenant]
    ).fetchall()

    assert (erasure, store.event(erasure).source) == (3, "erased key phone")
    assert store.history("phone") == []
    assert store.at(1).state() == {"city": "Pune"}
    assert store.keys() == ["city"]
    with pytest.raises(IdempotencyKeyReused):
        store.commit(request, source="msg-1", idempotency_key="k1")
    with pytest.raises(psycopg.errors.RaiseException):
        owner.execute("SELECT erase_key(%s, 'phone')", [store.tenant])


def test_erasing_a_tenant_deletes_it_and_its_api_keys(new_store, owner):
    a, b = new_store(), new_store()
    commit(a, Set("x", JAN, 1))
    commit(b, Set("x", JAN, 2))
    owner.execute("SELECT create_api_key(%s, true)", [a.tenant])

    owner.execute("SELECT erase_tenant(%s)", [a.tenant])

    assert a.is_empty()
    assert a.keys() == []
    assert b.latest().get("x") == 2
    assert owner.execute(
        "SELECT (SELECT count(*) FROM tenants WHERE id = %(t)s)"
        " + (SELECT count(*) FROM api_keys WHERE tenant = %(t)s)",
        {"t": a.tenant},
    ).fetchall() == [(0,)]


def test_tenants_cannot_see_each_others_history(new_store, connect_app):
    a, b = new_store(), new_store()
    commit(a, Set("secret", JAN, 1))
    commit(a, Set("secret", JAN, 2))

    assert b.is_empty()
    assert b.keys() == []
    assert b.history("secret") == []
    assert b.latest().get("secret") is None
    assert b.latest().timeline("secret") == []
    assert b.latest().state() == {}
    with pytest.raises(OutOfRange):
        b.event(1)

    app = connect_app()
    assert app.execute(
        "SELECT (SELECT count(*) FROM events) + (SELECT count(*) FROM runs)"
    ).fetchall() == [(0,)]


def test_a_tenant_cannot_write_into_another(new_store, connect_app):
    a, b = new_store(), new_store()
    app = connect_app()
    with (
        pytest.raises(psycopg.errors.InsufficientPrivilege),
        app.transaction(),
    ):
        app.execute(
            "SELECT set_config('app.tenant', %s, true)", [str(b.tenant)]
        )
        app.execute(
            "INSERT INTO events (tenant, id, committed_at, source)"
            " VALUES (%s, 1, now(), 'x')",
            [a.tenant],
        )


def test_the_app_cannot_change_what_a_committed_event_reads(
    store, connect_app
):
    commit(store, Set("x", JAN, 1))
    commit(store, Set("x", JAN, 2))
    app = connect_app()
    for statement in (
        # rows for events committed earlier, including the newest
        (
            "INSERT INTO runs (key, valid, added, kind, int_value)"
            " VALUES ('x', now(), 2, 'int', 3)"
        ),
        "UPDATE runs SET withdrawn = 2 WHERE withdrawn IS NULL",
        # a new event with another transaction's rows
        (
            "INSERT INTO events (id, committed_at, source, xact)"
            " VALUES (3, now(), 'x', '1')"
        ),
        "UPDATE runs SET withdrawn = NULL",
        "UPDATE runs SET int_value = 3",
        "DELETE FROM runs",
        "DELETE FROM events",
        f"SELECT erase_key({store.tenant}, 'x')",
        f"SELECT erase_tenant({store.tenant})",
    ):
        with (
            pytest.raises(psycopg.errors.InsufficientPrivilege),
            app.transaction(),
        ):
            app.execute(
                "SELECT set_config('app.tenant', %s, true)",
                [str(store.tenant)],
            )
            app.execute(statement)  # pyright: ignore[reportArgumentType]
    assert [
        (entry.run.value, entry.withdrawn_by) for entry in store.history("x")
    ] == [(1, 2), (2, None)]


@pytest.mark.parametrize(
    "insert",
    [
        (
            "INSERT INTO runs (tenant, key, valid, added, kind, str_value)"
            " VALUES (%s, 'y', now(), 1, 'int', 'not an int')"
        ),
        (
            "INSERT INTO runs (tenant, key, valid, added, withdrawn, kind,"
            " int_value) VALUES (%s, 'y', now(), 1, 1, 'int', 1)"
        ),
    ],
)
def test_the_database_rejects_rows_that_contradict_themselves(
    store, owner, insert
):
    commit(store, Set("x", JAN, 1))
    with pytest.raises(psycopg.errors.CheckViolation):
        owner.execute(insert, [store.tenant])


def test_the_database_holds_one_run_per_key_and_start_at_each_event(
    store, owner
):
    commit(store, Set("x", JAN, 1))
    commit(store, Set("y", JAN, 1))
    with pytest.raises(psycopg.errors.ExclusionViolation):
        owner.execute(
            "INSERT INTO runs (tenant, key, valid, added, kind, int_value)"
            " VALUES (%s, 'x', %s, 2, 'int', 2)",
            [store.tenant, JAN],
        )


def test_concurrent_commits_number_events_in_commit_order(store, open_store):
    writers = [open_store(store.tenant) for _ in range(4)]

    def write(writer: Store) -> None:
        for value in range(10):
            commit(writer, Set("n", JAN, value * 10 + writers.index(writer)))

    with ThreadPoolExecutor(len(writers)) as pool:
        list(pool.map(write, writers))

    assert store.length() == 40
    stamps = [store.event(event_id).committed_at for event_id in range(1, 41)]
    assert stamps == sorted(stamps)


def test_concurrent_retries_record_one_event(store, open_store):
    writers = [open_store(store.tenant) for _ in range(4)]

    def write(writer: Store) -> list[int]:
        return [
            writer.commit(
                [Set("n", JAN, n)], source="test", idempotency_key=f"k{n}"
            )
            for n in range(10)
        ]

    with ThreadPoolExecutor(len(writers)) as pool:
        results = list(pool.map(write, writers))

    assert store.length() == 10
    assert all(result == results[0] for result in results)


def test_commit_times_never_go_backwards(store, owner):
    # an event stamped an hour ahead stands in for a clock that later
    # steps back
    [(ahead,)] = owner.execute(
        "INSERT INTO events (tenant, id, committed_at, source)"
        " VALUES (%s, 1, now() + interval '1 hour', 'test')"
        " RETURNING committed_at",
        [store.tenant],
    ).fetchall()

    commit(store, Set("x", JAN, 1))

    assert store.event(2).committed_at >= ahead
    assert store.latest().get("x") == 1


def test_search_ranks_only_the_facts_held_at_the_snapshot(store):
    oct_ = day("2026-10-01")
    commit(store, Set("city", JAN, "Mumbai"), Set("pet", JAN, "a beagle"))
    commit(store, Set("city", oct_, "Pune"), Set("plan", JAN, "pro"))
    commit(store, Set("pet", MAR, None), Move("city", oct_, day("2026-09-01")))

    now = store.latest()
    assert list(now.search("city Mumbai")) == ["city", "plan"]
    assert now.search("city Mumbai", limit=1) == {"city": "Pune"}
    assert now.with_valid_at(day("2026-06-01")).search("city", limit=1) == {
        "city": "Mumbai"
    }
    assert store.at(1).search("beagle", limit=1) == {"pet": "a beagle"}
    with pytest.raises(InvalidInput):
        now.search("city", limit=0)


def test_facts_committed_with_search_off_are_searchable_once_embedded(
    new_tenant, connect_app, open_store, owner, embed
):
    tenant = new_tenant()
    without = Store(connect_app(), tenant)
    commit(without, Set("city", JAN, "Pune"), Set("pet", JAN, "a beagle"))
    commit(without, Set("pet", MAR, None))

    with pytest.raises(SearchUnavailable, match="search is off"):
        without.latest().search("city")
    store = open_store(tenant)
    commit(store, Set("plan", JAN, "pro"))
    # plan, the closest fact, has an embedding, but city's is missing
    with pytest.raises(SearchUnavailable, match="no embedding"):
        store.latest().search("plan", limit=1)

    embed_missing(owner, embed)

    [(embedded,)] = owner.execute(
        "SELECT count(*) FROM embeddings WHERE tenant = %s", [tenant]
    ).fetchall()
    assert embedded == 3
    assert embed_missing(owner, embed) == 0
    assert store.latest().search("plan", limit=1) == {"plan": "pro"}
    assert store.latest().search("city", limit=1) == {"city": "Pune"}
    assert store.at(1).search("beagle", limit=1) == {"pet": "a beagle"}


def test_the_embedding_model_fits_the_schema(new_tenant, connect_app):
    store = Store(connect_app(), new_tenant(), Embedder())
    commit(
        store,
        Set("city", JAN, "Pune"),
        Set("pet", JAN, "a beagle named Bruno"),
        Set("plan", JAN, "pro"),
        Set("plan", MAR, None),
    )

    assert list(store.latest().search("where does she live")) == [
        "city",
        "pet",
    ]


def test_threads_can_share_a_store(store):
    commit(store, Set("x", JAN, 1))

    def read() -> None:
        for _ in range(20):
            assert store.latest().get("x") == 1

    with ThreadPoolExecutor(4) as pool:
        for future in [pool.submit(read) for _ in range(4)]:
            future.result()
