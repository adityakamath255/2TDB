"""The baselines: the customer's raw messages in the prompt.

Both keep every customer message with its sent time and answer with the same
model as the agent. Plain RAG gives it the messages closest in meaning to the
question, found with the agent's embedder; the other gives it all of them.
"""

import math
from collections.abc import Callable, Sequence

import anthropic

from py2tdb.agent import MODEL, Message, Reply
from py2tdb.store import Embed

RETRIEVED = 5

type Responder = Callable[[Message], Reply]

SYSTEM_PROMPT = """\
You answer support staff's questions about one customer, using only the
customer's messages given with each question. Each message starts with the time
it was sent. Follow any answer format the question asks for, and say "unknown"
when the messages don't contain the answer.
"""


def _cosine(a: Sequence[float], b: Sequence[float]) -> float:
    return sum(x * y for x, y in zip(a, b, strict=True)) / (
        math.hypot(*a) * math.hypot(*b)
    )


class Notes:
    """Every customer message, embedded, searchable by meaning."""

    def __init__(self, embed: Embed) -> None:
        self._embed = embed
        self._messages: list[tuple[Message, Sequence[float]]] = []

    def add(self, message: Message) -> None:
        (vector,) = self._embed([message.text])
        self._messages.append((message, vector))

    def search(self, text: str, limit: int = RETRIEVED) -> list[Message]:
        """Returns the limit messages most similar to text, oldest first."""
        (query,) = self._embed([text])
        ranked = sorted(
            self._messages, key=lambda entry: -_cosine(query, entry[1])
        )
        return sorted(
            (message for message, _ in ranked[:limit]),
            key=lambda message: message.sent_at,
        )


def _answer(
    client: anthropic.Anthropic,
    messages: Sequence[Message],
    question: Message,
) -> Reply:
    given = "\n".join(f"[{m.sent_at.isoformat()}] {m.text}" for m in messages)
    response = client.messages.create(
        model=MODEL,
        max_tokens=4096,
        system=SYSTEM_PROMPT,
        messages=[
            {
                "role": "user",
                "content": f"Customer messages:\n{given}\n\n"
                f"Question, asked {question.sent_at.isoformat()}: "
                f"{question.text}",
            }
        ],
    )
    text = "".join(
        block.text for block in response.content if block.type == "text"
    )
    return Reply(
        text,
        response.usage.input_tokens,
        response.usage.output_tokens,
        tool_calls=0,
    )


def rag(
    client: anthropic.Anthropic, embed: Embed
) -> tuple[Responder, Responder]:
    """Returns functions that take in a message, and answer a question from
    the messages closest to it.
    """
    notes = Notes(embed)

    def ingest(message: Message) -> Reply:
        notes.add(message)
        return Reply("", 0, 0, 0)

    def ask(question: Message) -> Reply:
        return _answer(client, notes.search(question.text), question)

    return ingest, ask


def all_messages(
    client: anthropic.Anthropic,
) -> tuple[Responder, Responder]:
    """Returns functions that take in a message, and answer a question from
    every message taken in so far.
    """
    messages: list[Message] = []

    def ingest(message: Message) -> Reply:
        messages.append(message)
        return Reply("", 0, 0, 0)

    def ask(question: Message) -> Reply:
        return _answer(client, messages, question)

    return ingest, ask
