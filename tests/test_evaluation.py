import json
from pathlib import Path

import anthropic
import httpx2
import pytest

from evaluation.baseline import RETRIEVED, all_messages, rag
from evaluation.corrections import CASES, read, record
from evaluation.export import export
from evaluation.run import (
    correct,
    evaluate,
    evaluate_corrections,
    report,
    report_corrections,
)
from evaluation.scenario import MESSAGES, QUESTIONS
from py2tdb.agent import Reply


@pytest.mark.parametrize(
    "answer, expected",
    [
        ("Pune.", "Pune"),
        ("15%", "15"),
        ("15.0", "15"),
        ("+910555012345", "+91 05550 12345"),
        ("`whatsapp`", "WhatsApp"),
    ],
)
def test_answers_match_despite_formatting(answer, expected):
    assert correct(answer, expected)


@pytest.mark.parametrize(
    "answer, expected",
    [("Pune, Maharashtra", "Pune"), ("unknown", "5"), ("1.5", "15")],
)
def test_other_answers_do_not_match(answer, expected):
    assert not correct(answer, expected)


def test_the_harness_scores_each_system_and_kind(new_client):
    expected = {
        q.message().text: q.expected for q in QUESTIONS if q.kind == "current"
    }
    seen = []

    def memory_agent(client):
        def respond(message):
            seen.append(message.id)
            return Reply(expected.get(message.text, "unknown"), 1000, 100, 2)

        return respond

    def fixed(text):
        return lambda: (
            lambda m: Reply("", 0, 0, 0),
            lambda q: Reply(text, 500, 10, 0),
        )

    baselines = {
        "RAG baseline": fixed("unknown"),
        "All-messages baseline": fixed("Pune"),
    }
    ingests, results = evaluate(2, new_client, memory_agent, baselines)

    assert seen[: len(MESSAGES) + 1] == [m.id for m in MESSAGES] + [
        QUESTIONS[0].id
    ]
    assert len(results) == 2 * 3 * len(QUESTIONS)
    table = report(ingests, results)
    assert "| 2TDB agent | 16/16 | 0/16 | 0/16 | 16/48 |" in table
    assert "| RAG baseline | 0/16 | 0/16 | 0/16 | 0/48 |" in table
    # one question about the past has the answer Pune
    assert "| All-messages baseline | 0/16 | 2/16 | 0/16 | 2/48 |" in table
    # 1,000 input and 100 output tokens per call:
    # (1000 * 0.10 + 100 * 0.50) / 1e6
    assert "| 0.00015 | 0.0039 |" in table


def test_the_baselines_give_the_model_the_closest_or_all_messages(embed):
    prompts = []

    def api(request):
        prompts.append(json.loads(request.content)["messages"][0]["content"])
        return httpx2.Response(
            200,
            json={
                "id": "msg_1",
                "type": "message",
                "role": "assistant",
                "model": "claude-haiku-5-5",
                "content": [{"type": "text", "text": "Pune"}],
                "stop_reason": "end_turn",
                "stop_sequence": None,
                "usage": {"input_tokens": 500, "output_tokens": 10},
            },
        )

    client = anthropic.Anthropic(
        api_key="test",
        http_client=httpx2.Client(transport=httpx2.MockTransport(api)),
    )
    question = QUESTIONS[0].message()
    lines = [f"[{m.sent_at.isoformat()}] {m.text}" for m in MESSAGES]
    given = []
    for ingest, ask in (rag(client, embed), all_messages(client)):
        for message in MESSAGES:
            ingest(message)
        assert ask(question) == Reply("Pune", 500, 10, 0)
        assert question.text in prompts[-1]
        given.append([line for line in lines if line in prompts[-1]])

    closest, everything = given
    assert len(closest) == RETRIEVED
    assert everything == lines
    assert "\n".join(lines) in prompts[-1]


def test_the_demo_page_quotes_the_scenario_messages():
    # the page quotes the message behind each fact from this copy
    page = Path(__file__).parent.parent / "docs" / "messages.json"
    assert json.loads(page.read_text()) == {
        message.id: {
            "sent_at": message.sent_at.isoformat(),
            "text": message.text,
        }
        for message in MESSAGES
    }


def test_saved_timelines_give_each_key_after_every_event(new_client):
    client = new_client()
    january, march, may = (
        f"2026-{m}-01T00:00:00Z" for m in ("01", "03", "05")
    )
    commits = [
        [{"op": "set", "key": "plan", "from": january, "value": "free"}],
        [{"op": "set", "key": "plan", "from": march, "value": "pro"}],
        [{"op": "set", "key": "city", "from": january, "value": "Pune"}],
        [{"op": "move", "key": "plan", "from": march, "to": may}],
        [{"op": "remove", "key": "plan", "from": may}],
        [{"op": "set", "key": "city", "from": march, "value": None}],
    ]
    for n, edits in enumerate(commits, 1):
        client.post(
            "/events", json={"source": f"msg-{n}", "edits": edits}
        ).raise_for_status()

    saved = export(client)

    assert [e["source"] for e in saved["events"]] == [
        f"msg-{n}" for n in range(1, 7)
    ]
    assert saved["keys"].keys() == {"plan", "city"}
    for key, kept in saved["keys"].items():
        runs = []
        for event in range(1, 7):
            runs = kept["timelines"].get(str(event), runs)
            timeline = client.get(
                "/timeline", params={"key": key, "event": event}
            )
            assert runs == timeline.json()["runs"]


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.name)
def test_each_correction_case_needs_its_messages_and_accepts_a_right_write(
    case, new_client
):
    client = new_client()
    record(client, case)
    assert read(client, case) != case.expected
    for message, edits in zip(case.messages, case.correct, strict=True):
        client.post(
            "/events", json={"source": message.id, "edits": edits}
        ).raise_for_status()
    assert read(client, case) == case.expected


def test_a_correction_case_is_right_only_when_every_read_is(new_client):
    right_writes = {
        (case.name, message.id): edits
        for case in CASES
        for message, edits in zip(case.messages, case.correct, strict=True)
    }
    clients = 0

    def memory_agent(client):
        nonlocal clients
        clients += 1
        case = CASES[(clients - 1) % len(CASES)]
        first_repeat = clients <= len(CASES)

        def respond(message):
            if first_repeat:
                client.post(
                    "/events",
                    json={
                        "source": message.id,
                        "edits": right_writes[case.name, message.id],
                    },
                ).raise_for_status()
            return Reply("done", 1000, 100, 1)

        return respond

    results = evaluate_corrections(2, new_client, memory_agent)

    assert [not r.misses for r in results] == [True] * len(CASES) + [
        False
    ] * len(CASES)
    table = report_corrections(results)
    # with no write, "free" on 2026-05-01 is still right
    assert "| change | 1 | 1/2 | 3/4 |" in table
    assert "| a year of messages | 15 | 1/2 |" in table
    # 38 messages of 1,000 input and 100 output tokens:
    # 38 * (1000 * 0.10 + 100 * 0.50) / 1e6
    assert "$0.0057 per repeat" in table
