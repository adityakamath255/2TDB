"""Fills a tenant with what the agent records from the scenario's messages,
through the HTTP API.

    PY2TDB_API_KEY=... ANTHROPIC_API_KEY=... \\
        uv run python -m evaluation.seed https://2tdb.duckdns.org

PY2TDB_API_KEY must be a writable key for a tenant with no events, so a seed
that stopped partway is never mixed with another.
"""

import argparse
import os

import httpx2

from evaluation.scenario import MESSAGES
from py2tdb import agent


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("url", help="the API's base URL")
    args = parser.parse_args()

    key = os.environ["PY2TDB_API_KEY"]
    with httpx2.Client(
        base_url=args.url, headers={"Authorization": f"Bearer {key}"}
    ) as client:

        def latest_event() -> int | None:
            response = client.get("/state")
            response.raise_for_status()
            return response.json()["snapshot"]["event"]

        if latest_event() is not None:
            raise SystemExit("the key's tenant already has events")
        graph = agent.build(agent.chat_model())
        for message in MESSAGES:
            reply = agent.respond(graph, client, message)
            print(f"{message.id}: {reply.tool_calls} tool calls")
        print(f"{latest_event()} events")


if __name__ == "__main__":
    main()
