"""Runs the evaluation and prints a table of results.

    docker compose up -d db
    ANTHROPIC_API_KEY=... uv run python -m evaluation.run

Each repeat feeds the scenario's messages to the 2TDB agent and to each
baseline, then asks them every question. It then runs each correction case
on the agent and reads the store. The agent works on a fresh tenant per run
through the HTTP API, served in-process. Results go to
evaluation/results/<time>.json.
"""

import argparse
import json
import os
import re
import statistics
import time
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from itertools import count
from pathlib import Path

import anthropic
import httpx2
import psycopg
from fastapi.testclient import TestClient
from psycopg import sql

from evaluation.baseline import Responder, all_messages, rag
from evaluation.corrections import CASES, read, record
from evaluation.scenario import MESSAGES, QUESTIONS, Kind
from py2tdb import agent, install
from py2tdb.agent import Message, Reply
from py2tdb.api import create_app
from py2tdb.embedding import Embedder
from py2tdb.model import Value
from py2tdb.store import Embed

SERVER = os.environ.get(
    "PY2TDB_EVAL_SERVER", "postgresql://postgres:postgres@localhost:5432"
)
DATABASE = "pg2tdb_eval"
# the role is shared by every database on the server; compose.yaml uses
# the same default
APP_PASSWORD = os.environ.get("PY2TDB_APP_PASSWORD", "pg2tdb_app")
RESULTS = Path(__file__).parent / "results"

# Claude Haiku 5.5, dollars per million tokens
INPUT_PRICE, OUTPUT_PRICE = 0.10, 0.50


def _dollars(
    usage: Iterable[Result] | Iterable[Ingest] | Iterable[Correction],
) -> float:
    return (
        sum(
            u.input_tokens * INPUT_PRICE + u.output_tokens * OUTPUT_PRICE
            for u in usage
        )
        / 1e6
    )


def _normalize(text: str) -> str:
    return re.sub(r"\s+", "", text).strip("\"'`.").removesuffix("%").lower()


def correct(answer: str, expected: str) -> bool:
    """Exact match after dropping whitespace, case, quotes, a final period
    and a percent sign.
    """
    answer, expected = _normalize(answer), _normalize(expected)
    try:
        return float(answer) == float(expected)
    except ValueError:
        return answer == expected


@dataclass(frozen=True)
class Result:
    system: str
    repeat: int
    question: str
    kind: Kind
    answer: str
    correct: bool
    seconds: float
    input_tokens: int
    output_tokens: int


@dataclass(frozen=True)
class Ingest:
    system: str
    repeat: int
    input_tokens: int
    output_tokens: int


def _timed(respond: Responder, message: Message) -> tuple[Reply, float]:
    start = time.perf_counter()
    reply = respond(message)
    return reply, time.perf_counter() - start


def run_system(
    name: str, repeat: int, ingest: Responder, ask: Responder
) -> tuple[Ingest, list[Result]]:
    """Feeds every scenario message to ingest, then asks every question."""
    ingested = [ingest(message) for message in MESSAGES]
    results = []
    for question in QUESTIONS:
        reply, seconds = _timed(ask, question.message())
        results.append(
            Result(
                name,
                repeat,
                question.id,
                question.kind,
                reply.text,
                correct(reply.text, question.expected),
                seconds,
                reply.input_tokens,
                reply.output_tokens,
            )
        )
    usage = Ingest(
        name,
        repeat,
        sum(r.input_tokens for r in ingested),
        sum(r.output_tokens for r in ingested),
    )
    return usage, results


@contextmanager
def _clients(embed: Embed) -> Iterator[Callable[[], httpx2.Client]]:
    """Recreates the evaluation database, serves the API on it in-process
    and yields a function making a client for a fresh tenant.
    """
    with psycopg.connect(f"{SERVER}/postgres", autocommit=True) as admin:
        admin.execute(
            sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                sql.Identifier(DATABASE)
            )
        )
        admin.execute(
            sql.SQL("CREATE DATABASE {}").format(sql.Identifier(DATABASE))
        )
    with psycopg.connect(f"{SERVER}/{DATABASE}", autocommit=True) as owner:
        install(owner)
        owner.execute(
            sql.SQL("ALTER ROLE pg2tdb_app LOGIN PASSWORD {}").format(
                APP_PASSWORD
            )
        )
        host = SERVER.split("@", 1)[1]
        app_url = f"postgresql://pg2tdb_app:{APP_PASSWORD}@{host}/{DATABASE}"
        tenants = count(1)

        with TestClient(create_app(app_url, embed)) as server:

            def new_client() -> httpx2.Client:
                [(tenant,)] = owner.execute(
                    "INSERT INTO tenants (name) VALUES (%s) RETURNING id",
                    [f"eval-{next(tenants)}"],
                ).fetchall()
                [(key,)] = owner.execute(
                    "SELECT create_api_key(%s, true)", [tenant]
                ).fetchall()
                # outside `with`, this client uses the pool that server's
                # lifespan opened
                return TestClient(
                    server.app, headers={"Authorization": f"Bearer {key}"}
                )

            yield new_client


def evaluate(
    repeats: int,
    new_client: Callable[[], httpx2.Client],
    memory_agent: Callable[[httpx2.Client], Responder],
    baselines: Mapping[str, Callable[[], tuple[Responder, Responder]]],
) -> tuple[list[Ingest], list[Result]]:
    """Runs the agent and each baseline, afresh every repeat. A baseline
    makes its ingest and ask functions, as run_system takes them.
    """
    ingests, results = [], []
    for repeat in range(1, repeats + 1):
        respond = memory_agent(new_client())
        ingest, answers = run_system("2TDB agent", repeat, respond, respond)
        ingests.append(ingest)
        results += answers
        for name, baseline in baselines.items():
            ingest, answers = run_system(name, repeat, *baseline())
            ingests.append(ingest)
            results += answers
    return ingests, results


def report(ingests: list[Ingest], results: list[Result]) -> str:
    """Returns a Markdown table: accuracy per kind, median latency and cost
    per question, ingest cost.
    """
    systems = list(dict.fromkeys(r.system for r in results))
    kinds = list(dict.fromkeys(r.kind for r in results))
    repeats = len({r.repeat for r in results})
    lines = [
        "| System | "
        + " | ".join(kinds)
        + " | All | Median s per question | $ per question | $ to ingest |",
        "|---" * (len(kinds) + 5) + "|",
    ]
    for system in systems:
        mine = [r for r in results if r.system == system]
        cells = []
        for kind in kinds + [None]:
            subset = [r for r in mine if kind is None or r.kind == kind]
            cells.append(f"{sum(r.correct for r in subset)}/{len(subset)}")
        cost = _dollars(mine) / len(mine)
        ingest = [i for i in ingests if i.system == system]
        ingest_cost = _dollars(ingest) / len(ingest)
        seconds = statistics.median(r.seconds for r in mine)
        lines.append(
            f"| {system} | "
            + " | ".join(cells)
            + f" | {seconds:.1f} | {cost:.5f} | {ingest_cost:.4f} |"
        )
    lines.append(
        f"\nCounts are correct answers over {repeats} repeats; ingest "
        "costs are per repeat; prices are "
        f"${INPUT_PRICE}/${OUTPUT_PRICE} per million input/output tokens."
    )
    return "\n".join(lines)


@dataclass(frozen=True)
class Correction:
    """One repeat of a correction case. misses holds each wrong read as
    (key, date, value read, value expected).
    """

    case: str
    repeat: int
    reads: int
    misses: list[tuple[str, str, Value | None, Value | None]]
    input_tokens: int
    output_tokens: int


def evaluate_corrections(
    repeats: int,
    new_client: Callable[[], httpx2.Client],
    memory_agent: Callable[[httpx2.Client], Responder],
) -> list[Correction]:
    """Runs every correction case on a fresh tenant per repeat."""
    results = []
    for repeat in range(1, repeats + 1):
        for case in CASES:
            client = new_client()
            record(client, case)
            respond = memory_agent(client)
            replies = [respond(message) for message in case.messages]
            found = read(client, case)
            results.append(
                Correction(
                    case.name,
                    repeat,
                    len(case.expected),
                    [
                        (key, day, found[key, day], expected)
                        for (key, day), expected in case.expected.items()
                        if found[key, day] != expected
                    ],
                    sum(r.input_tokens for r in replies),
                    sum(r.output_tokens for r in replies),
                )
            )
    return results


def report_corrections(results: list[Correction]) -> str:
    """Returns a Markdown table: per case, the repeats with every read
    right and the reads right.
    """
    lines = [
        "| Case | Messages | Repeats with every read right | Reads right |",
        "|---|---|---|---|",
    ]
    messages = {case.name: len(case.messages) for case in CASES}
    for case in dict.fromkeys(r.case for r in results):
        mine = [r for r in results if r.case == case]
        right = sum(not r.misses for r in mine)
        reads = sum(r.reads for r in mine)
        missed = sum(len(r.misses) for r in mine)
        lines.append(
            f"| {case} | {messages[case]} | {right}/{len(mine)} "
            f"| {reads - missed}/{reads} |"
        )
    repeats = len({r.repeat for r in results})
    lines.append(
        f"\nCounts are over {repeats} repeats; the agent's messages cost "
        f"${_dollars(results) / repeats:.4f} per repeat."
    )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()

    embed = Embedder()
    claude = anthropic.Anthropic()
    graph = agent.build(agent.chat_model())

    def memory_agent(client: httpx2.Client) -> Responder:
        return lambda message: agent.respond(graph, client, message)

    baselines = {
        "RAG baseline": lambda: rag(claude, embed),
        "All-messages baseline": lambda: all_messages(claude),
    }

    with _clients(embed) as new_client:
        ingests, results = evaluate(
            args.repeats, new_client, memory_agent, baselines
        )
        corrections = evaluate_corrections(
            args.repeats, new_client, memory_agent
        )
    table = report(ingests, results)
    corrections_table = report_corrections(corrections)
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / f"{datetime.now(UTC):%Y-%m-%dT%H%M}.json"
    path.write_text(
        json.dumps(
            {
                "ingests": [asdict(i) for i in ingests],
                "results": [asdict(r) for r in results],
                "table": table,
                "corrections": [asdict(c) for c in corrections],
                "corrections_table": corrections_table,
            },
            indent=1,
        )
    )
    print(table)
    print()
    print(corrections_table)
    print(f"\nwrote {path}")


if __name__ == "__main__":
    main()
