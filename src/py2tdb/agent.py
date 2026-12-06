"""A customer-support agent whose only memory is a 2TDB store, read and
edited through the HTTP API.

LangChain stays inside this module. Each message runs the agent afresh: what it
knows from earlier messages is what it wrote to the store.
"""

import json
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from typing import Annotated, Any, Literal

import httpx2
from langchain.agents import create_agent
from langchain.agents.middleware import (
    AgentMiddleware,
    AgentState,
    InputAgentState,
    OutputAgentState,
    ToolCallLimitMiddleware,
    ToolErrorMiddleware,
)
from langchain.tools import ToolRuntime, tool
from langchain_anthropic import ChatAnthropic
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage
from langgraph.graph.state import CompiledStateGraph
from pydantic import (
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    Field,
    WithJsonSchema,
)

from py2tdb.model import Value

MODEL = "claude-haiku-5-5"
TOOL_CALLS_PER_MESSAGE = 8

ATTRIBUTES: dict[str, tuple[type, str]] = {
    "name": (str, "contact person's full name"),
    "email": (str, "email address"),
    "phone": (str, "phone number"),
    "city": (str, "city the customer is based in"),
    "address": (str, "street address"),
    "company": (str, "company name"),
    "role": (str, "job title"),
    "plan": (str, "subscription plan: free, trial, pro or enterprise"),
    "seats": (int, "number of paid seats"),
    "billing_cycle": (str, "monthly or annual"),
    "payment_method": (str, "how the customer pays, such as card or UPI"),
    "renewal_date": (str, "next renewal date as YYYY-MM-DD"),
    "discount_percent": (float, "standing agreed discount in percent"),
    "promo_discount": (
        float,
        "temporary promotional discount in percent; null from when it ends",
    ),
    "contract_signed": (bool, "whether the customer has signed the contract"),
    "contact_channel": (str, "preferred way to reach the customer"),
    "invoice_delivery": (str, "how invoices are sent, such as post or email"),
}

_ATTRIBUTE_LINES = "\n".join(
    f"- {key}: {kind.__name__}, {meaning}"
    for key, (kind, meaning) in ATTRIBUTES.items()
)

SYSTEM_PROMPT = f"""\
You are the memory of a customer-support team for one customer. Each message is
either from the customer or a question from support staff, and starts with a
header giving its sender, its ID and when it was sent. You remember nothing
between messages except what is in the store: read it with your tools and
change it with `edit`. You have at most {TOOL_CALLS_PER_MESSAGE} tool calls per
message.

Dates are YYYY-MM-DD. Resolve phrases like "last month" or "the end of the
month" against the message's sent date, and use the sent date when the message
gives no date.

Each key has a timeline of runs: a run holds its value from its start until
the key's next run starts, and a null value means the key has no value from
that start on. `edit` takes edits, applied in order as one event:
- {{"op": "set", "key", "from", "value"}}: a change from that date, or a new
  value for the run starting on that date. Use it for a change, for a wrong
  value, and with null for something that stopped.
- {{"op": "move", "key", "from", "to"}}: the run starting on "from" really
  starts on "to". Use it for a wrong date or a scheduled change that slipped.
- {{"op": "remove", "key", "from"}}: the run starting on "from" never
  happened.
An edit that changes nothing is refused.

Keys you may record (key: type, meaning):
{_ATTRIBUTE_LINES}
- note/<topic>: str, anything else worth keeping, one fact per topic

On a customer message, record what the customer states without asking for
proof: read the timeline of each key you will edit, then edit. Reply to the
customer in one or two sentences.

On a staff question, find the answer with the tools: `facts` for every key's
value on a date, `timeline` for a key's values over time, `history` for every
edit of a key, including values later corrected, and `search` for keys by
meaning. Follow any answer format the question asks for, and say "unknown"
when the store doesn't have the answer.
"""


@dataclass(frozen=True)
class Message:
    sender: Literal["customer", "staff"]
    id: str
    sent_at: datetime
    text: str


@dataclass(frozen=True)
class Context:
    """What one run of the agent works on: a client of the API, holding the
    customer's API key, and the message being handled.
    """

    client: httpx2.Client
    message: Message


class Rejected(Exception):
    """An edit the model can fix; its message goes back to the model."""


def _midnight_utc(day: date) -> datetime:
    return datetime.combine(day, time(), UTC)


def _parse_start(start: object) -> datetime:
    # parsed here because pydantic would read 20260204 or "20260204" as
    # seconds since 1970
    text = str(start)
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return _midnight_utc(date.fromisoformat(text))
    return datetime.fromisoformat(text)


type Start = Annotated[
    AwareDatetime,
    BeforeValidator(_parse_start),
    WithJsonSchema(
        {
            "type": "string",
            "description": "YYYY-MM-DD, or a timestamp with a UTC offset",
        }
    ),
]


class SetEdit(BaseModel, extra="forbid"):
    op: Literal["set"]
    key: str
    from_: Annotated[Start, Field(alias="from")]
    value: Value | None


class MoveEdit(BaseModel, extra="forbid"):
    op: Literal["move"]
    key: str
    from_: Annotated[Start, Field(alias="from")]
    to: Start


class RemoveEdit(BaseModel, extra="forbid"):
    op: Literal["remove"]
    key: str
    from_: Annotated[Start, Field(alias="from")]


type EditIn = Annotated[
    SetEdit | MoveEdit | RemoveEdit, Field(discriminator="op")
]


def _request_edit(edit: SetEdit | MoveEdit | RemoveEdit) -> dict[str, Any]:
    """Returns the edit as the API takes it; raises Rejected for a key or
    value outside ATTRIBUTES and notes.
    """
    if edit.key.startswith("note/") and len(edit.key) > len("note/"):
        kind = str
    elif edit.key in ATTRIBUTES:
        kind = ATTRIBUTES[edit.key][0]
    else:
        raise Rejected(
            f"error: {edit.key!r} is not a known attribute or note/<topic>"
        )
    body = edit.model_dump(mode="json", by_alias=True)
    if isinstance(edit, SetEdit) and edit.value is not None:
        if kind is float and type(edit.value) is int:
            body["value"] = float(edit.value)
        elif type(edit.value) is not kind:
            raise Rejected(
                f"error: {edit.key} takes {kind.__name__} values, got "
                f"{edit.value!r}"
            )
    return body


def _shown(start: str) -> str:
    """A start from the API as a date if it is midnight UTC, as the API
    gave it otherwise.
    """
    instant = datetime.fromisoformat(start).astimezone(UTC)
    if instant.time() == time():
        return instant.date().isoformat()
    return start


def _value(value: Value | None) -> str:
    return json.dumps(value, ensure_ascii=False)


def _timeline(key: str, runs: list[dict[str, Any]]) -> str:
    lines = [
        f"{_value(run['value'])} from {_shown(run['from'])} ({run['source']})"
        for run in runs
    ]
    return f"{key}:\n" + ("\n".join(lines) or "(nothing recorded)")


def _edit_line(entry: dict[str, Any]) -> str:
    edit = entry["edit"]
    match edit["op"]:
        case "set":
            what = f"set {_value(edit['value'])} from {_shown(edit['from'])}"
        case "move":
            what = f"move {_shown(edit['from'])} to {_shown(edit['to'])}"
        case "remove":
            what = f"remove {_shown(edit['from'])}"
        case op:
            raise ValueError(f"unknown edit op {op!r}")
    return f"{entry['source']}: {what}"


def _get(context: Context, path: str, **params: str) -> Any:
    response = context.client.get(path, params=params)
    response.raise_for_status()
    return response.json()


def _on(context: Context, on: date | None) -> str:
    day = context.message.sent_at.date() if on is None else on
    return _midnight_utc(day).isoformat()


@tool
def edit(edits: list[EditIn], runtime: ToolRuntime[Context]) -> str:
    """Applies edits to timelines, in order, as one event."""
    context = runtime.context
    response = context.client.post(
        "/events",
        json={
            "source": context.message.id,
            "edits": [_request_edit(edit) for edit in edits],
        },
    )
    if response.status_code in (409, 422):
        reason = "refused" if response.status_code == 409 else "error"
        raise Rejected(f"{reason}: {response.json()['detail']}")
    response.raise_for_status()
    committed = response.json()
    timelines = [
        _timeline(key, runs) for key, runs in committed["timelines"].items()
    ]
    return f"recorded as event {committed['event']}; now:\n" + "\n".join(
        timelines
    )


@tool
def facts(runtime: ToolRuntime[Context], on: date | None = None) -> str:
    """Returns every key's value on a date (default: the message's sent
    date).
    """
    state = _get(runtime.context, "/state", valid_at=_on(runtime.context, on))
    lines = [
        f"{key}: {_value(value)}" for key, value in state["state"].items()
    ]
    return "\n".join(lines) or "(nothing recorded)"


@tool
def timeline(key: str, runtime: ToolRuntime[Context]) -> str:
    """Returns key's runs, each with the message that recorded it there."""
    runs = _get(runtime.context, "/timeline", key=key)["runs"]
    return _timeline(key, runs)


@tool
def history(key: str, runtime: ToolRuntime[Context]) -> str:
    """Returns every edit of key in the order applied, each with its
    message, including values later corrected.
    """
    entries = _get(runtime.context, "/history", key=key)
    return "\n".join(map(_edit_line, entries)) or "(nothing recorded)"


@tool
def search(
    query: str, runtime: ToolRuntime[Context], on: date | None = None
) -> str:
    """Returns the facts on a date (default: the message's sent date) most
    similar to query, closest first.
    """
    found = _get(
        runtime.context,
        "/search",
        q=query,
        valid_at=_on(runtime.context, on),
    )
    lines = [
        f"{match['key']}: {_value(match['value'])}"
        for match in found["matches"]
    ]
    return "\n".join(lines) or "(nothing recorded)"


def _rejected(error: Exception, request: object) -> str | None:
    return str(error) if isinstance(error, Rejected) else None


def chat_model() -> ChatAnthropic:
    """Claude Haiku via the Anthropic SDK, which reads ANTHROPIC_API_KEY."""
    # pyright reads the model's pydantic field aliases and positional Field
    # defaults as required parameters
    return ChatAnthropic(model=MODEL, max_tokens=4096)  # pyright: ignore[reportCallIssue]


type Agent = CompiledStateGraph[
    AgentState[Any], Context, InputAgentState, OutputAgentState[Any]
]


def build(model: BaseChatModel) -> Agent:
    """Returns the agent graph, to run with respond."""
    middleware: list[AgentMiddleware[Any, Context]] = [
        ToolErrorMiddleware(on_error=_rejected),
        ToolCallLimitMiddleware(
            run_limit=TOOL_CALLS_PER_MESSAGE, exit_behavior="end"
        ),
    ]
    return create_agent(
        model,
        [edit, facts, timeline, history, search],
        system_prompt=SYSTEM_PROMPT,
        context_schema=Context,
        middleware=middleware,
    )


@dataclass(frozen=True)
class Reply:
    text: str
    input_tokens: int
    output_tokens: int
    tool_calls: int


def respond(agent: Agent, client: httpx2.Client, message: Message) -> Reply:
    """Runs the agent on one message, with client's API key, committing with
    the message's ID as source.

    client must have the API's base URL and send a writable key; HTTP
    errors other than a refused or invalid edit propagate.
    """
    header = (
        f"[{message.sender} message {message.id}, "
        f"sent {message.sent_at.isoformat()}]"
    )
    result = agent.invoke(
        {"messages": [HumanMessage(f"{header}\n{message.text}")]},
        context=Context(client, message),
    )
    replies = [m for m in result["messages"] if isinstance(m, AIMessage)]
    usage = [m.usage_metadata for m in replies if m.usage_metadata]
    return Reply(
        text=replies[-1].text,
        input_tokens=sum(u["input_tokens"] for u in usage),
        output_tokens=sum(u["output_tokens"] for u in usage),
        tool_calls=sum(len(m.tool_calls) for m in replies),
    )
