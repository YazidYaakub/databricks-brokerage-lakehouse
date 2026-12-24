"""A few Account changes written by hand, for the cases that are easy to get wrong.

Each case is one Account, and all of them share the same two batches.
"""

import json

import pytest

from brokerage.lakehouse import Lakehouse
from brokerage.run import Run

LATE = "older change arrives later"
DELETED = "older change arrives after a delete"
DELETE_FIRST = "delete arrives before its create"
REPEATED = "changes sent again"

# case -> the changes in each batch, as (operation, sequence number, tier)
BATCHES = [
    {
        LATE: [("u", 5, "pro"), ("c", 1, "basic")],
        DELETED: [("c", 1, "basic"), ("d", 9, "basic")],
        DELETE_FIRST: [("d", 9, "basic")],
        REPEATED: [("c", 1, "basic"), ("c", 1, "basic")],
    },
    {
        LATE: [("u", 3, "basic")],
        DELETED: [("u", 4, "pro")],
        DELETE_FIRST: [("c", 1, "basic")],
        REPEATED: [("c", 1, "basic"), ("u", 2, "pro")],
    },
]


def line(account_id, op, sequence, tier):
    row = {"account_id": account_id, "name": "Customer", "country": "MY", "tier": tier}
    before, after = (row, None) if op == "d" else (None, row)
    source = {"sequence": sequence, "ts_us": sequence * 1_000_000}
    return json.dumps({"op": op, "before": before, "after": after, "source": source})


@pytest.fixture(scope="module")
def lake(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("accounts")
    lake = Lakehouse(spark, "spark_catalog", root / "files", prefix="accounts_")
    run = Run(lake, [], root / "brokerage")
    for i, cases in enumerate(BATCHES):
        lines = [line(case, *change) for case, changes in cases.items() for change in changes]
        (lake.landing("account_changes") / f"b{i}.jsonl").write_text("\n".join(lines) + "\n")
        run.process(f"b{i}")
    return lake


@pytest.mark.parametrize(
    "case, sequence, tier, deleted",
    [
        (LATE, 5, "pro", False),
        (DELETED, 9, "basic", True),
        (DELETE_FIRST, 9, "basic", True),
        (REPEATED, 2, "pro", False),
    ],
)
def test_current_state_is_the_highest_sequence_number(lake, case, sequence, tier, deleted):
    (row,) = lake.table("silver.accounts").where(f"account_id = '{case}'").collect()
    assert (row.sequence, row.tier, row.deleted) == (sequence, tier, deleted)


@pytest.mark.parametrize(
    "case, periods",
    [
        (LATE, [(1, 3), (3, 5), (5, None)]),
        (DELETED, [(1, 4), (4, 9), (9, None)]),
        (DELETE_FIRST, [(1, 9), (9, None)]),
        (REPEATED, [(1, 2), (2, None)]),
    ],
)
def test_history_has_no_gaps_or_overlaps(lake, case, periods):
    rows = lake.table("silver.account_history").where(f"account_id = '{case}'").collect()
    found = [(r.valid_from.second, r.valid_to.second if r.valid_to else None) for r in rows]
    assert sorted(found) == periods
