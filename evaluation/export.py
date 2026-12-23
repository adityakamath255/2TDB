"""Saves what the demo page shows to docs/saved.json, through the HTTP API.

    PY2TDB_API_KEY=... uv run python -m evaluation.export \\
        https://2tdb.duckdns.org

PY2TDB_API_KEY is the demo tenant's key; a read-only one is enough. With
--check, writes nothing and fails if the file differs from the API.
"""

import argparse
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx2

SAVED = Path(__file__).parent.parent / "docs" / "saved.json"


def export(client: httpx2.Client) -> dict[str, Any]:
    """Returns the tenant's events and, for each key, its history and its
    timeline after each event that changed it, as the API gives them.
    """

    def get(path: str, **params: str | int) -> Any:
        response = client.get(path, params=params)
        response.raise_for_status()
        return response.json()

    keys = {}
    for key in get("/keys"):
        history = get("/history", key=key)
        # an event that only removes a run adds none
        changed_by = {entry["run"]["event"] for entry in history} | {
            entry["withdrawn_by"]
            for entry in history
            if entry["withdrawn_by"] is not None
        }
        keys[key] = {
            "history": history,
            "timelines": {
                str(event): get("/timeline", key=key, event=event)["runs"]
                for event in sorted(changed_by)
            },
        }
    latest = get("/state")["snapshot"]["event"]
    return {
        "events": [get(f"/events/{n}") for n in range(1, latest + 1)],
        "keys": keys,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("url", help="the API's base URL")
    parser.add_argument(
        "--check",
        action="store_true",
        help="compare the saved file with the API instead of writing it",
    )
    args = parser.parse_args()

    key = os.environ["PY2TDB_API_KEY"]
    with httpx2.Client(
        base_url=args.url, headers={"Authorization": f"Bearer {key}"}
    ) as client:
        current = export(client)
    if args.check:
        saved = json.loads(SAVED.read_text())
        del saved["saved_on"]
        if saved != current:
            raise SystemExit(f"{SAVED} differs from {args.url}")
        print(f"{SAVED} matches {args.url}")
        return
    saved_on = datetime.now(UTC).date().isoformat()
    text = json.dumps(
        {"saved_on": saved_on, **current}, indent=2, ensure_ascii=False
    )
    SAVED.write_text(text + "\n")
    print(f"saved {len(current['events'])} events to {SAVED}")


if __name__ == "__main__":
    main()
