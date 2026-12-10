from datetime import datetime
from itertools import count

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from pydantic import Field

from py2tdb import agent
from py2tdb.agent import Message

SENT = datetime.fromisoformat("2026-03-05T10:00:00+05:30")
_ids = count()


class Scripted(BaseChatModel):
    """Replies with the given messages in turn and keeps what it was shown."""

    replies: list[AIMessage]
    seen: list[list[BaseMessage]] = Field(default_factory=list)

    @property
    def _llm_type(self) -> str:
        return "scripted"

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(
        self, messages, stop=None, run_manager=None, **kwargs
    ) -> ChatResult:
        self.seen.append(list(messages))
        return ChatResult(
            generations=[ChatGeneration(message=self.replies.pop(0))]
        )


def calls(*calls: tuple[str, dict]) -> AIMessage:
    tool_calls = [
        {"name": name, "args": args, "id": f"call-{next(_ids)}"}
        for name, args in calls
    ]
    return AIMessage(
        "",
        tool_calls=tool_calls,
        usage_metadata={
            "input_tokens": 100,
            "output_tokens": 10,
            "total_tokens": 110,
        },
    )


def say(text: str) -> AIMessage:
    return AIMessage(
        text,
        usage_metadata={
            "input_tokens": 50,
            "output_tokens": 5,
            "total_tokens": 55,
        },
    )


def run(
    client, *replies: AIMessage, text: str = "We moved to Pune last month."
) -> tuple[agent.Reply, Scripted]:
    model = Scripted(replies=list(replies), seen=[])
    reply = agent.respond(
        agent.build(model), client, Message("customer", "msg-1", SENT, text)
    )
    return reply, model


def tool_results(model: Scripted) -> list[str]:
    return [m.text for m in model.seen[-1] if isinstance(m, ToolMessage)]


def set_(key: str, start: str, value) -> dict:
    return {"op": "set", "key": key, "from": start, "value": value}


def runs(client, key: str) -> list[tuple]:
    """Each of key's runs as its start, value and source."""
    timeline = client.get("/timeline", params={"key": key}).json()["runs"]
    return [
        (datetime.fromisoformat(run["from"]), run["value"], run["source"])
        for run in timeline
    ]


def test_edits_commit_through_the_api_with_the_message_as_source(new_client):
    client = new_client()
    reply, model = run(
        client,
        calls(("edit", {"edits": [set_("city", "2026-02-01", "Pune")]})),
        say("Noted, thanks!"),
    )

    assert reply == agent.Reply(
        "Noted, thanks!", input_tokens=150, output_tokens=15, tool_calls=1
    )
    assert tool_results(model) == [
        'recorded as event 1; now:\ncity:\n"Pune" from 2026-02-01 (msg-1)'
    ]
    assert runs(client, "city") == [
        (datetime.fromisoformat("2026-02-01T00:00:00Z"), "Pune", "msg-1")
    ]
    assert (
        "[customer message msg-1, sent 2026-03-05T10:00:00+05:30]"
        in model.seen[0][-1].text
    )


def test_a_date_means_midnight_utc_and_a_timestamp_keeps_its_offset(
    new_client,
):
    client = new_client()
    run(
        client,
        calls(
            (
                "edit",
                {
                    "edits": [
                        set_("city", "2026-02-04", "Pune"),
                        set_("phone", "2026-02-04T00:00:00+05:30", "123"),
                    ]
                },
            )
        ),
        say("Noted."),
    )

    assert runs(client, "city")[0][0] == datetime.fromisoformat(
        "2026-02-04T00:00:00Z"
    )
    assert runs(client, "phone")[0][0] == datetime.fromisoformat(
        "2026-02-03T18:30:00Z"
    )


def test_rejected_edits_go_back_to_the_model(new_client):
    client = new_client()
    reply, model = run(
        client,
        calls(("edit", {"edits": [set_("shoe_size", "2026-03-05", 9)]})),
        calls(("edit", {"edits": [set_("seats", "2026-03-05", "twelve")]})),
        calls(
            (
                "edit",
                {
                    "edits": [
                        {"op": "remove", "key": "city", "from": "2026-03-05"}
                    ]
                },
            )
        ),
        say("Sorry, I couldn't save that."),
    )

    assert tool_results(model) == [
        "error: 'shoe_size' is not a known attribute or note/<topic>",
        "error: seats takes int values, got 'twelve'",
        "refused: edit 1: no city run starts at 2026-03-05",
    ]
    assert client.get("/keys").json() == []
    assert reply.text == "Sorry, I couldn't save that."


def test_a_message_gets_a_bounded_number_of_tool_calls(new_client):
    looping = [
        calls(("facts", {})) for _ in range(agent.TOOL_CALLS_PER_MESSAGE + 2)
    ]
    reply, model = run(new_client(), *looping, say("done"))

    assert reply.tool_calls == agent.TOOL_CALLS_PER_MESSAGE + 1
    assert len(model.seen) == agent.TOOL_CALLS_PER_MESSAGE + 1


def test_reads_default_to_the_sent_date_and_show_corrected_values(
    new_client,
):
    client = new_client()
    for source, edit in [
        ("msg-0", set_("plan", "2026-01-01T00:00:00Z", "free")),
        ("msg-1", set_("plan", "2026-06-01T00:00:00Z", "pro")),
        (
            "msg-2",
            {
                "op": "move",
                "key": "plan",
                "from": "2026-06-01T00:00:00Z",
                "to": "2026-05-01T00:00:00Z",
            },
        ),
    ]:
        response = client.post(
            "/events", json={"source": source, "edits": [edit]}
        )
        assert response.status_code == 201, response.text

    _, model = run(
        client,
        calls(
            ("facts", {}),
            ("facts", {"on": "2026-05-15"}),
            ("timeline", {"key": "plan"}),
            ("history", {"key": "plan"}),
        ),
        say("free, then pro"),
        text="What plan were they on, and when did it change?",
    )

    assert tool_results(model) == [
        'plan: "free"',
        'plan: "pro"',
        'plan:\n"free" from 2026-01-01 (msg-0)\n"pro" from 2026-05-01 (msg-2)',
        (
            'event 1 (msg-0): "free" from 2026-01-01\n'
            'event 2 (msg-1): "pro" from 2026-06-01, withdrawn by event 3\n'
            'event 3 (msg-2): "pro" from 2026-05-01'
        ),
    ]
