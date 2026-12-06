from datetime import datetime

import psycopg
import pytest
from fastapi.testclient import TestClient

from py2tdb.api import create_app

JAN, MAR, MAY = (f"2026-{month}-01T00:00:00Z" for month in ("01", "03", "05"))


def auth(key: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {key}"}


def set_(key: str, value, start: str = JAN) -> dict:
    return {"op": "set", "key": key, "from": start, "value": value}


def post(app, key: str, *edits: dict, source: str = "test", **body):
    return app.post(
        "/events",
        json={"source": source, "edits": list(edits), **body},
        headers=auth(key),
    )


def commit(app, key: str, *edits: dict, source: str = "test") -> dict:
    response = post(app, key, *edits, source=source)
    assert response.status_code == 201, response.text
    return response.json()


def runs(timeline: list[dict]) -> list[tuple]:
    """Each run's start, value and source."""
    return [
        (datetime.fromisoformat(run["from"]), run["value"], run["source"])
        for run in timeline
    ]


def at(text: str) -> datetime:
    return datetime.fromisoformat(text)


def test_reads_travel_on_both_time_axes(app, new_key):
    key = new_key()

    def city(**params) -> dict:
        return app.get(
            "/value", params={"key": "city", **params}, headers=auth(key)
        ).json()

    empty = city()
    commit(app, key, set_("city", "Mumbai"))
    commit(app, key, set_("city", "Pune", "2026-10-01T00:00:00+05:30"))

    assert city(**empty["snapshot"]) == empty
    assert empty["snapshot"]["event"] == 0
    latest = city()
    assert latest["value"] == "Pune"
    assert latest["snapshot"]["event"] == 2
    assert city(valid_at="2026-06-01T00:00:00Z")["value"] == "Mumbai"
    assert city(event=1)["value"] == "Mumbai"
    assert city(**latest["snapshot"]) == latest


def test_values_keep_their_json_types(app, new_key):
    key = new_key()
    values = {"b": True, "i": 1, "f": 1.0, "s": "1"}
    commit(app, key, *(set_(k, v) for k, v in values.items()))

    state = app.get("/state", headers=auth(key)).json()["state"]
    assert state == values
    assert [type(state[k]) for k in "bifs"] == [bool, int, float, str]


def test_a_null_value_ends_the_key(app, new_key):
    key = new_key()
    commit(app, key, set_("x", 1))
    commit(app, key, set_("x", None, MAR))

    assert (
        app.get("/value", params={"key": "x"}, headers=auth(key)).json()[
            "value"
        ]
        is None
    )
    missing = post(app, key, {"op": "set", "key": "x", "from": MAY})
    assert missing.status_code == 422


def test_edits_reply_with_each_keys_timeline_after_their_event(app, new_key):
    key = new_key()
    commit(
        app,
        key,
        set_("seats", 5),
        set_("seats", 8, MAY),
        set_("plan", "pro"),
        set_("plan", "free", MAR),
        source="msg-1",
    )

    reply = commit(
        app,
        key,
        {"op": "move", "key": "seats", "from": MAY, "to": MAR},
        {"op": "remove", "key": "plan", "from": MAR},
        source="msg-2",
    )

    assert reply["event"] == 2
    assert list(reply["timelines"]) == ["seats", "plan"]
    assert runs(reply["timelines"]["seats"]) == [
        (at(JAN), 5, "msg-1"),
        (at(MAR), 8, "msg-2"),
    ]
    assert runs(reply["timelines"]["plan"]) == [(at(JAN), "pro", "msg-1")]
    before = app.get(
        "/timeline", params={"key": "seats", "event": 1}, headers=auth(key)
    ).json()
    assert runs(before["runs"]) == [
        (at(JAN), 5, "msg-1"),
        (at(MAY), 8, "msg-1"),
    ]


def test_refused_and_outdated_edits_answer_409(app, new_key):
    key = new_key()
    read = commit(app, key, set_("plan", "pro"), set_("city", "Pune"))["event"]
    commit(app, key, set_("city", "Goa", MAR))

    for edits, body, detail in [
        ([set_("plan", "pro")], {}, 'plan is already "pro" at 2026-01-01'),
        (
            [{"op": "remove", "key": "plan", "from": MAR}],
            {},
            "no plan run starts at 2026-03-01",
        ),
        ([set_("city", "Delhi", MAY)], {"based_on": read}, "city"),
    ]:
        response = post(app, key, *edits, **body)
        assert response.status_code == 409, response.text
        assert detail in response.json()["detail"]
    assert (
        post(app, key, set_("plan", "team", MAY), based_on=read).json()[
            "event"
        ]
        == 3
    )


def test_keys_identify_the_tenant_and_its_rights(app, new_key, new_tenant):
    tenant = new_tenant()
    writer, reader, stranger = (
        new_key(tenant),
        new_key(tenant, writable=False),
        new_key(),
    )
    commit(app, writer, set_("plan", "pro"))

    assert app.get("/keys").status_code == 401
    assert (
        app.get("/keys", headers=auth("2tdb_" + "0" * 64)).status_code == 401
    )
    assert app.get("/keys", headers=auth(reader)).json() == ["plan"]
    assert app.get("/keys", headers=auth(stranger)).json() == []
    assert post(app, reader, set_("plan", "free", MAR)).status_code == 403


@pytest.mark.parametrize(
    "params",
    [
        {"key": "x", "valid_at": "2026-01-01T00:00:00"},
        {"key": "x", "valid_af": "2026-01-01T00:00:00Z"},
        {"key": "x", "event": 1, "known_at": "2026-01-01T00:00:00Z"},
    ],
)
def test_reads_reject_ambiguous_coordinates(app, new_key, params):
    response = app.get("/value", params=params, headers=auth(new_key()))
    assert response.status_code == 422, response.text


@pytest.mark.parametrize(
    "body",
    [
        {"source": "t", "edits": []},
        {"source": "", "edits": [set_("x", 1)]},
        {"source": "t", "edits": [set_("x", 2**63)]},
        {"source": "t", "edits": [set_("x", [1])]},
        {"source": "t", "edits": [set_("x", 1, "2026-01-01T00:00:00")]},
        {
            "source": "t",
            "edits": [{"op": "set", "key": "x", "fromm": JAN, "value": 1}],
        },
        {"source": "t", "edits": [{"op": "rename", "key": "x", "from": JAN}]},
        {"source": "t", "edits": [{"op": "move", "key": "x", "from": JAN}]},
        {"source": "t", "edits": [set_("x", 1)], "based_on": -1},
    ],
)
def test_commits_reject_what_the_store_cannot_hold(app, new_key, body):
    key = new_key()
    response = app.post("/events", json=body, headers=auth(key))
    assert response.status_code == 422, response.text
    assert app.get("/keys", headers=auth(key)).json() == []


def test_a_retried_commit_gets_the_first_response(app, new_key):
    key = new_key()
    headers = {
        **auth(key),
        "Idempotency-Key": "8e03978e-40d5-43e8-bc93-6894a57f9324",
    }
    body = {"source": "msg-1", "edits": [set_("city", "Pune")]}
    first = app.post("/events", json=body, headers=headers)
    commit(app, key, set_("city", "Goa", MAR))
    retry = app.post("/events", json=body, headers=headers)

    assert first.status_code == retry.status_code == 201
    assert first.json() == retry.json()
    assert first.json()["event"] == 1
    body["edits"][0]["value"] = "Goa"
    assert app.post("/events", json=body, headers=headers).status_code == 422


def test_history_blame_and_diff_explain_a_change(app, new_key):
    key = new_key()
    commit(app, key, set_("plan", "free"), set_("seats", 1), source="signup")
    commit(
        app,
        key,
        set_("plan", "pro"),
        {"op": "remove", "key": "seats", "from": JAN},
        source="msg-7",
    )

    blame = app.get(
        "/blame", params={"key": "plan"}, headers=auth(key)
    ).json()["run"]
    assert runs([blame]) == [(at(JAN), "pro", "msg-7")]
    assert blame["event"] == 2
    history = app.get(
        "/history", params={"key": "seats"}, headers=auth(key)
    ).json()
    assert [(entry["source"], entry["edit"]["op"]) for entry in history] == [
        ("signup", "set"),
        ("msg-7", "remove"),
    ]
    diff = app.get("/diff", params={"from_event": 1}, headers=auth(key)).json()
    assert diff["changes"] == {
        "plan": {"change": "changed", "before": "free", "after": "pro"},
        "seats": {"change": "removed", "before": 1, "after": None},
    }
    event = app.get("/events/2", headers=auth(key)).json()
    assert (event["source"], [edit["op"] for edit in event["edits"]]) == (
        "msg-7",
        ["set", "remove"],
    )
    assert app.get("/events/3", headers=auth(key)).status_code == 404


def test_the_app_cannot_read_api_keys(connect_app):
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        connect_app().execute("SELECT * FROM api_keys")


def test_search_returns_facts_closest_first(app, new_key):
    key = new_key()
    commit(app, key, set_("city", "Pune"), set_("pet", "a beagle"))

    found = app.get(
        "/search", params={"q": "beagle", "limit": 1}, headers=auth(key)
    ).json()
    assert found["matches"] == [{"key": "pet", "value": "a beagle"}]
    assert (
        app.get(
            "/search", params={"q": "x", "limit": 0}, headers=auth(key)
        ).status_code
        == 422
    )


def test_search_answers_503_when_off(app_url, new_key):
    with TestClient(create_app(app_url, embed=None)) as client:
        response = client.get(
            "/search", params={"q": "beagle"}, headers=auth(new_key())
        )
    assert response.status_code == 503
    assert response.json() == {"detail": "search is off"}


def test_only_the_configured_origin_may_read_from_a_browser():
    # preflight requests never reach the database, so none is configured
    client = TestClient(
        create_app(
            "", embed=lambda texts: [], cors_origin="https://example.org"
        )
    )
    for origin, allowed in [
        ("https://example.org", "https://example.org"),
        ("https://other.example", None),
    ]:
        response = client.options(
            "/keys",
            headers={
                "Origin": origin,
                "Access-Control-Request-Method": "GET",
                "Access-Control-Request-Headers": "authorization",
            },
        )
        assert response.headers.get("access-control-allow-origin") == allowed
