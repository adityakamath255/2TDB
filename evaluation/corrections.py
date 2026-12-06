"""Correction cases: each records a customer's history, has the agent handle
new messages from the customer, then reads the store at the dates that
matter.

Most cases are one message on a recorded history: a change, a wrong value, a
wrong date, a schedule that slipped, something that never happened or that
stopped, a temporary discount, a correction of an earlier correction, the
same on a long timeline, two at once, and vague wording. The last case is
one customer's 15 messages, whose corrections build on each other, so
mistakes compound.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any

import httpx2

from py2tdb.agent import Message
from py2tdb.model import Value

type Edit = dict[str, Any]
type Reads = dict[tuple[str, str], Value | None]


def _day(text: str) -> str:
    """A YYYY-MM-DD date as the API takes it: midnight UTC."""
    return f"{text}T00:00:00Z"


def _set(key: str, day: str, value: Value | None) -> Edit:
    return {"op": "set", "key": key, "from": _day(day), "value": value}


def _move(key: str, day: str, to: str) -> Edit:
    return {"op": "move", "key": key, "from": _day(day), "to": _day(to)}


def _remove(key: str, day: str) -> Edit:
    return {"op": "remove", "key": key, "from": _day(day)}


def _messages(*sent: tuple[str, str]) -> list[Message]:
    """Customer messages from (date, text) pairs, sent at noon in India."""
    return [
        Message(
            "customer",
            f"msg-{n:02}",
            datetime.fromisoformat(f"{day}T12:00:00+05:30"),
            text,
        )
        for n, (day, text) in enumerate(sent, 1)
    ]


@dataclass(frozen=True)
class Case:
    """recorded: edits committed before the messages, one event each.
    expected: each (key, YYYY-MM-DD) read after the messages, None for no
    value.
    correct: a right write for each message, which the tests check against
    expected.
    """

    name: str
    recorded: list[Edit]
    messages: list[Message]
    expected: Reads
    correct: list[list[Edit]]


def record(client: httpx2.Client, case: Case) -> None:
    """Commits the case's recorded edits, each as its own event."""
    for edit in case.recorded:
        client.post(
            "/events", json={"source": "earlier", "edits": [edit]}
        ).raise_for_status()


def read(client: httpx2.Client, case: Case) -> Reads:
    """Returns the latest value of each key on each date in expected."""
    found: Reads = {}
    for key, day in case.expected:
        response = client.get(
            "/value", params={"key": key, "valid_at": _day(day)}
        )
        response.raise_for_status()
        found[key, day] = response.json()["value"]
    return found


A, B = "+91 05550 12345", "+91 05550 99999"

_SEATS = [
    ("2025-01-01", 10),
    ("2025-02-01", 9),
    ("2025-03-01", 11),
    ("2025-04-01", 12),
    ("2025-05-01", 14),
    ("2025-06-01", 13),
    ("2025-07-01", 15),
    ("2025-08-01", 16),
    ("2025-09-01", 18),
    ("2025-10-01", 17),
    ("2025-11-01", 19),
    ("2025-12-01", 20),
    ("2026-01-01", 22),
    ("2026-02-01", 21),
    ("2026-03-01", 24),
    ("2026-04-01", 23),
    ("2026-05-01", 25),
    ("2026-06-01", 26),
    ("2026-07-01", 28),
    ("2026-08-01", 27),
    ("2026-09-01", 30),
    ("2026-10-01", 29),
    ("2026-11-01", 31),
    ("2027-01-01", 40),
]
_LONG = [_set("seats", day, seats) for day, seats in _SEATS]
# dates that a correction to one run of the long timeline must leave alone
_UNTOUCHED: Reads = {
    ("seats", "2025-01-15"): 10,
    ("seats", "2025-06-15"): 13,
    ("seats", "2025-12-15"): 20,
    ("seats", "2026-11-15"): 31,
}

_YEAR = _messages(
    (
        "2026-01-10",
        (
            "Hi! We're Halyard & Pike, based in Mumbai, on the free plan for "
            f"now. Our phone number is {A}."
        ),
    ),
    ("2026-02-03", "We upgraded to pro today, with 5 seats."),
    ("2026-02-20", "Your rep agreed a 10% discount for us, starting 1 March."),
    (
        "2026-03-02",
        (
            "Small correction to what I told you last month: the upgrade to "
            "pro was on the 4th, not the 3rd. Seats too."
        ),
    ),
    (
        "2026-03-10",
        (
            "We're moving to Pune at the end of the month, and from then on "
            "we'll have 9 seats."
        ),
    ),
    (
        "2026-03-28",
        (
            "Change of plans: the Pune move slips to 15 April. The seat "
            "increase still happens on schedule, though."
        ),
    ),
    (
        "2026-04-20",
        (
            "About the promo you offered: 20% for all of May, on top of our "
            "usual discount."
        ),
    ),
    (
        "2026-05-05",
        (
            "I got something wrong back in February: the discount was agreed "
            "from 15 February, not 1 March. And it was 12%, not 10%."
        ),
    ),
    ("2026-06-10", f"We have a new phone number: {B}."),
    (
        "2026-06-12",
        (
            "Sorry, ignore that new number; it belongs to our sister "
            "company. Ours hasn't changed."
        ),
    ),
    (
        "2026-07-01",
        (
            "We're on enterprise from today. And the promo was extended: it "
            "now runs through the end of June."
        ),
    ),
    (
        "2026-07-15",
        (
            "Looking back at our records: before the upgrade in February we "
            "were on a trial plan, not free."
        ),
    ),
    ("2026-07-20", "One more fix: we moved into Pune on 14 April, not 15."),
    ("2026-08-01", "We went down to 7 seats on 25 July."),
    (
        "2026-08-05",
        (
            "Wait, the 9-seat increase never actually happened; we stayed on "
            "5 seats until we went to 7."
        ),
    ),
)

CASES = [
    Case(
        "change",
        [_set("plan", "2026-01-10", "free")],
        _messages(("2026-05-02", "We upgraded to the pro plan today.")),
        {("plan", "2026-05-01"): "free", ("plan", "2026-05-03"): "pro"},
        [[_set("plan", "2026-05-02", "pro")]],
    ),
    Case(
        "value fix",
        [_set("seats", "2026-04-15", 12)],
        _messages(
            ("2026-04-17", "Small fix: we have 11 seats in total, not 12.")
        ),
        {("seats", "2026-04-16"): 11},
        [[_set("seats", "2026-04-15", 11)]],
    ),
    Case(
        "slip",
        [
            _set("plan", "2026-01-10", "free"),
            _set("plan", "2026-10-01", "enterprise"),
        ],
        _messages(
            (
                "2026-09-25",
                (
                    "Our move to the enterprise plan got pushed back to 15 "
                    "October."
                ),
            )
        ),
        {
            ("plan", "2026-10-05"): "free",
            ("plan", "2026-10-20"): "enterprise",
        },
        [[_move("plan", "2026-10-01", "2026-10-15")]],
    ),
    Case(
        "slip, new value",
        [
            _set("plan", "2026-01-10", "free"),
            _set("plan", "2026-10-01", "enterprise"),
        ],
        _messages(
            (
                "2026-09-25",
                (
                    "Change of plans: instead of enterprise on 1 October, "
                    "we'll go to pro on 15 October."
                ),
            )
        ),
        {("plan", "2026-10-05"): "free", ("plan", "2026-10-20"): "pro"},
        [
            [
                _remove("plan", "2026-10-01"),
                _set("plan", "2026-10-15", "pro"),
            ]
        ],
    ),
    Case(
        "moved earlier",
        [
            _set("city", "2026-01-10", "Mumbai"),
            _set("city", "2026-04-01", "Pune"),
        ],
        _messages(
            (
                "2026-04-05",
                (
                    "Small correction: we actually moved to Pune on 20 "
                    "March, not 1 April."
                ),
            )
        ),
        {("city", "2026-03-15"): "Mumbai", ("city", "2026-03-25"): "Pune"},
        [[_move("city", "2026-04-01", "2026-03-20")]],
    ),
    Case(
        "moved later",
        [
            _set("plan", "2026-01-10", "free"),
            _set("plan", "2026-03-05", "pro"),
        ],
        _messages(
            (
                "2026-03-20",
                "Correction: our upgrade to pro was on 12 March, not 5 March.",
            )
        ),
        {("plan", "2026-03-08"): "free", ("plan", "2026-03-15"): "pro"},
        [[_move("plan", "2026-03-05", "2026-03-12")]],
    ),
    Case(
        "never true",
        [_set("phone", "2026-01-10", A), _set("phone", "2026-06-01", B)],
        _messages(
            (
                "2026-06-10",
                (
                    "Please ignore the new phone number we sent on 1 June; "
                    f"it was never ours. Our number has always been {A}."
                ),
            )
        ),
        {("phone", "2026-06-05"): A},
        [[_remove("phone", "2026-06-01")]],
    ),
    Case(
        "stopped",
        [_set("phone", "2026-01-10", A)],
        _messages(
            (
                "2026-11-02",
                (
                    "We cancelled our phone line yesterday, so please use "
                    "email from now on."
                ),
            )
        ),
        {("phone", "2026-10-31"): A, ("phone", "2026-11-01"): None},
        [[_set("phone", "2026-11-01", None)]],
    ),
    Case(
        "promo",
        [_set("discount_percent", "2026-01-10", 10.0)],
        _messages(
            (
                "2026-02-25",
                (
                    "Your rep gave us a promotion: 20% off for all of March, "
                    "on top of our usual deal."
                ),
            )
        ),
        {
            ("promo_discount", "2026-03-15"): 20.0,
            ("promo_discount", "2026-04-05"): None,
            ("discount_percent", "2026-03-15"): 10.0,
        },
        [
            [
                _set("promo_discount", "2026-03-01", 20.0),
                _set("promo_discount", "2026-04-01", None),
            ]
        ],
    ),
    Case(
        "stacked",
        [
            _set("plan", "2026-01-10", "free"),
            _set("plan", "2026-10-01", "enterprise"),
            _move("plan", "2026-10-01", "2026-10-15"),
        ],
        _messages(
            (
                "2026-10-20",
                (
                    "Looking back at our records: from 10 January we were on "
                    "a trial plan, not the free plan."
                ),
            )
        ),
        {
            ("plan", "2026-02-01"): "trial",
            ("plan", "2026-10-05"): "trial",
            ("plan", "2026-10-20"): "enterprise",
        },
        [[_set("plan", "2026-01-10", "trial")]],
    ),
    Case(
        "long: moved date",
        _LONG,
        _messages(
            (
                "2026-12-03",
                (
                    "Looking at our history: the jump to 14 seats was on 3 "
                    "May 2025, not 1 May."
                ),
            )
        ),
        {
            ("seats", "2025-05-02"): 12,
            ("seats", "2025-05-03"): 14,
            **_UNTOUCHED,
        },
        [[_move("seats", "2025-05-01", "2025-05-03")]],
    ),
    Case(
        "long: value fix",
        _LONG,
        _messages(
            (
                "2026-12-03",
                (
                    "One fix to our history: in August 2025 we had 17 seats, "
                    "not 16."
                ),
            )
        ),
        {
            ("seats", "2025-07-15"): 15,
            ("seats", "2025-08-15"): 17,
            ("seats", "2025-09-15"): 18,
            **_UNTOUCHED,
        },
        [[_set("seats", "2025-08-01", 17)]],
    ),
    Case(
        "long: never true",
        _LONG,
        _messages(
            (
                "2026-12-03",
                (
                    "We never went down to 9 seats in February 2025; that "
                    "was a mistake on your side, we stayed at 10."
                ),
            )
        ),
        {
            ("seats", "2025-02-15"): 10,
            ("seats", "2025-03-15"): 11,
            **_UNTOUCHED,
        },
        [[_remove("seats", "2025-02-01")]],
    ),
    Case(
        "long: slip, new value",
        _LONG,
        _messages(
            (
                "2026-12-03",
                (
                    "Change to our plans for next year: instead of 40 seats "
                    "on 1 January 2027, we'll go to 35 seats on 1 February "
                    "2027."
                ),
            )
        ),
        {
            ("seats", "2027-01-15"): 31,
            ("seats", "2027-02-15"): 35,
            **_UNTOUCHED,
        },
        [
            [
                _remove("seats", "2027-01-01"),
                _set("seats", "2027-02-01", 35),
            ]
        ],
    ),
    Case(
        "two at once: fix and change",
        [
            _set("plan", "2026-01-10", "free"),
            _set("seats", "2026-02-01", 5),
            _set("plan", "2026-03-05", "pro"),
        ],
        _messages(
            (
                "2026-03-20",
                (
                    "Two things: our upgrade to pro was actually on 12 "
                    "March, not 5 March, and we've just added 3 seats, so we "
                    "have 8 now."
                ),
            )
        ),
        {
            ("plan", "2026-03-08"): "free",
            ("plan", "2026-03-15"): "pro",
            ("seats", "2026-03-19"): 5,
            ("seats", "2026-03-20"): 8,
        },
        [
            [
                _move("plan", "2026-03-05", "2026-03-12"),
                _set("seats", "2026-03-20", 8),
            ]
        ],
    ),
    Case(
        "two at once: promo and base",
        [
            _set("discount_percent", "2026-01-10", 10.0),
            _set("promo_discount", "2026-03-01", 20.0),
            _set("promo_discount", "2026-04-01", None),
        ],
        _messages(
            (
                "2026-03-10",
                (
                    "Our standing discount goes up to 15% from 1 April, and "
                    "good news: the 20% March promo now runs until 15 April."
                ),
            )
        ),
        {
            ("promo_discount", "2026-04-10"): 20.0,
            ("promo_discount", "2026-04-20"): None,
            ("discount_percent", "2026-03-20"): 10.0,
            ("discount_percent", "2026-04-05"): 15.0,
        },
        [
            [
                _set("discount_percent", "2026-04-01", 15.0),
                _move("promo_discount", "2026-04-01", "2026-04-15"),
            ]
        ],
    ),
    Case(
        "vague: week after",
        [
            _set("plan", "2026-01-10", "free"),
            _set("plan", "2026-03-05", "pro"),
        ],
        _messages(
            (
                "2026-03-20",
                (
                    "The date you have for our upgrade is wrong; it happened "
                    "the week after."
                ),
            )
        ),
        {("plan", "2026-03-08"): "free", ("plan", "2026-03-13"): "pro"},
        [[_move("plan", "2026-03-05", "2026-03-12")]],
    ),
    Case(
        "vague: forget a move",
        [
            _set("city", "2026-01-10", "Mumbai"),
            _set("city", "2026-07-01", "Delhi"),
            _set("city", "2026-09-01", "Pune"),
        ],
        _messages(
            (
                "2026-09-10",
                (
                    "Forget what we said about moving to Delhi; that message "
                    "was about a different company."
                ),
            )
        ),
        {("city", "2026-07-15"): "Mumbai", ("city", "2026-09-15"): "Pune"},
        [[_remove("city", "2026-07-01")]],
    ),
    Case(
        "vague: relative change",
        [
            _set("plan", "2026-01-10", "free"),
            _set("plan", "2026-03-05", "pro"),
        ],
        _messages(
            (
                "2026-04-01",
                "We downgraded to free two weeks after our pro upgrade.",
            )
        ),
        {
            ("plan", "2026-03-18"): "pro",
            ("plan", "2026-03-20"): "free",
            ("plan", "2026-04-01"): "free",
        },
        [[_set("plan", "2026-03-19", "free")]],
    ),
    Case(
        "vague: stopped",
        [_set("phone", "2025-01-10", A)],
        _messages(
            (
                "2026-04-02",
                (
                    "We don't have that phone number anymore; we got rid of "
                    "it last month."
                ),
            )
        ),
        {("phone", "2026-02-15"): A, ("phone", "2026-04-01"): None},
        [[_set("phone", "2026-03-01", None)]],
    ),
    Case(
        "vague: never ours",
        [_set("phone", "2025-01-10", A), _set("phone", "2026-06-01", B)],
        _messages(
            (
                "2026-06-20",
                (
                    "That second phone number you have on file isn't ours "
                    "and never was."
                ),
            )
        ),
        {("phone", "2026-06-10"): A, ("phone", "2026-07-01"): A},
        [[_remove("phone", "2026-06-01")]],
    ),
    Case(
        "vague: slip, new value",
        [
            _set("plan", "2026-01-10", "free"),
            _set("plan", "2026-10-01", "pro"),
        ],
        _messages(
            (
                "2026-09-20",
                (
                    "We're now going enterprise on 15 Oct rather than pro on "
                    "1 Oct."
                ),
            )
        ),
        {
            ("plan", "2026-10-05"): "free",
            ("plan", "2026-10-20"): "enterprise",
        },
        [
            [
                _remove("plan", "2026-10-01"),
                _set("plan", "2026-10-15", "enterprise"),
            ]
        ],
    ),
    Case(
        "stacked, longer",
        [
            _set("plan", "2025-01-10", "free"),
            _set("plan", "2025-06-01", "pro"),
            _set("plan", "2025-12-01", "enterprise"),
            _move("plan", "2025-12-01", "2026-01-01"),
        ],
        _messages(
            (
                "2026-02-01",
                (
                    "Correction to our history: from June 2025 until we "
                    "moved to enterprise, we were on the trial plan, not "
                    "pro."
                ),
            )
        ),
        {
            ("plan", "2025-03-01"): "free",
            ("plan", "2025-07-01"): "trial",
            ("plan", "2025-12-15"): "trial",
            ("plan", "2026-01-15"): "enterprise",
        },
        [[_set("plan", "2025-06-01", "trial")]],
    ),
    Case(
        "a year of messages",
        [],
        _YEAR,
        {
            ("plan", "2026-01-20"): "trial",
            ("plan", "2026-02-03"): "trial",
            ("plan", "2026-02-04"): "pro",
            ("plan", "2026-06-30"): "pro",
            ("plan", "2026-07-01"): "enterprise",
            ("seats", "2026-02-03"): None,
            ("seats", "2026-02-04"): 5,
            ("seats", "2026-04-10"): 5,
            ("seats", "2026-07-24"): 5,
            ("seats", "2026-07-25"): 7,
            ("city", "2026-03-20"): "Mumbai",
            ("city", "2026-04-13"): "Mumbai",
            ("city", "2026-04-14"): "Pune",
            ("city", "2026-08-01"): "Pune",
            ("phone", "2026-06-11"): A,
            ("phone", "2026-08-01"): A,
            ("discount_percent", "2026-02-14"): None,
            ("discount_percent", "2026-02-15"): 12.0,
            ("discount_percent", "2026-08-01"): 12.0,
            ("promo_discount", "2026-04-30"): None,
            ("promo_discount", "2026-05-15"): 20.0,
            ("promo_discount", "2026-06-15"): 20.0,
            ("promo_discount", "2026-07-02"): None,
        },
        [
            [
                _set("city", "2026-01-10", "Mumbai"),
                _set("plan", "2026-01-10", "free"),
                _set("phone", "2026-01-10", A),
            ],
            [
                _set("plan", "2026-02-03", "pro"),
                _set("seats", "2026-02-03", 5),
            ],
            [_set("discount_percent", "2026-03-01", 10.0)],
            [
                _move("plan", "2026-02-03", "2026-02-04"),
                _move("seats", "2026-02-03", "2026-02-04"),
            ],
            [
                _set("city", "2026-03-31", "Pune"),
                _set("seats", "2026-03-31", 9),
            ],
            [_move("city", "2026-03-31", "2026-04-15")],
            [
                _set("promo_discount", "2026-05-01", 20.0),
                _set("promo_discount", "2026-06-01", None),
            ],
            [
                _remove("discount_percent", "2026-03-01"),
                _set("discount_percent", "2026-02-15", 12.0),
            ],
            [_set("phone", "2026-06-10", B)],
            [_remove("phone", "2026-06-10")],
            [
                _set("plan", "2026-07-01", "enterprise"),
                _move("promo_discount", "2026-06-01", "2026-07-01"),
            ],
            [_set("plan", "2026-01-10", "trial")],
            [_move("city", "2026-04-15", "2026-04-14")],
            [_set("seats", "2026-07-25", 7)],
            [_remove("seats", "2026-03-31")],
        ],
    ),
]
