"""The made-up brokerage: its source files, and the Truth file with what must come out.

Everything is simulated in true order first. Only then are the files written, with the problems
real sources have: changes out of order, sent twice, or broken. So the right answer is known.
"""

import itertools
import json
import random
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from brokerage.generator import DAY, midnight

COUNTRIES = ["MY", "SG", "ID", "TH", "JP", "AU"]


@dataclass
class Size:
    accounts: int  # open when the Run starts
    opened: int  # per day
    updated: int  # per day
    closed: int  # per day


FULL = Size(accounts=20_000, opened=200, updated=1_000, closed=100)
TINY = Size(accounts=30, opened=4, updated=10, closed=3)


@dataclass
class Brokerage:
    """Source files by source and batch, and expected rows by table."""

    files: dict[str, dict[str, list[str]]] = field(
        default_factory=lambda: defaultdict(lambda: defaultdict(list))
    )
    truth: dict[str, list[dict]] = field(default_factory=lambda: defaultdict(list))
    quarantined: Counter = field(default_factory=Counter)

    def write(self, root: Path) -> None:
        for source, batches in self.files.items():
            for batch, lines in batches.items():
                _write_lines(root / "sources" / source / f"{batch}.jsonl", lines)
        self.truth["quarantine"] = [
            {"source": s, "reason": r, "records": n} for (s, r), n in self.quarantined.items()
        ]
        for table, rows in self.truth.items():
            _write_lines(root / "truth" / f"{table}.jsonl", map(json.dumps, rows))


def simulate(days: list[date], size: Size, seed: int = 1) -> Brokerage:
    brokerage = Brokerage()
    changes = _account_changes(days, size, random.Random(f"{seed}-accounts"))
    _deliver_account_changes(brokerage, days, changes, random.Random(f"{seed}-delivery"))
    return brokerage


def _account_changes(days: list[date], size: Size, rng: random.Random) -> list[dict]:
    """Every change in the order it happened, with its true sequence number."""
    accounts: dict[str, dict] = {}  # the open ones
    changes = []

    def record(op: str, before: dict | None, after: dict | None, at: int) -> None:
        source = {"sequence": len(changes) + 1, "ts_us": at}
        changes.append({"op": op, "before": before, "after": after, "source": source})

    def open_account(at: int) -> None:
        number = next(numbers)
        account = {
            "account_id": f"A{number:06d}",
            "name": f"Customer {number}",
            "country": rng.choice(COUNTRIES),
            "tier": "basic",
        }
        accounts[account["account_id"]] = account
        record("c", None, account, at)

    numbers = itertools.count(1)
    before_start = midnight(days[0]) - DAY
    for at in sorted(rng.randrange(DAY) for _ in range(size.accounts)):
        open_account(before_start + at)

    for day in days:
        actions = ["open"] * size.opened + ["update"] * size.updated + ["close"] * size.closed
        rng.shuffle(actions)
        times = sorted(rng.randrange(DAY) for _ in actions)
        for action, at in zip(actions, times, strict=True):
            at += midnight(day)
            if action == "open":
                open_account(at)
                continue
            account = accounts[rng.choice(list(accounts))]
            if action == "close":
                del accounts[account["account_id"]]
                record("d", account, None, at)
            else:
                changed = dict(account)
                if rng.random() < 0.5:
                    changed["tier"] = "pro" if account["tier"] == "basic" else "basic"
                else:
                    changed["country"] = rng.choice(
                        [c for c in COUNTRIES if c != account["country"]]
                    )
                accounts[account["account_id"]] = changed
                record("u", account, changed, at)
    return changes


def _deliver_account_changes(
    brokerage: Brokerage, days: list[date], changes: list[dict], rng: random.Random
) -> None:
    files = brokerage.files["account_changes"]
    batches = [str(d) for d in days]
    for change in changes:
        # Changes from before the first day arrive with it.
        day = max(0, (change["source"]["ts_us"] - midnight(days[0])) // DAY)
        last = len(batches) - 1
        if rng.random() < 0.1:
            day = min(last, day + 1)  # a day late, so after newer changes
        line = json.dumps(change)
        files[batches[day]].append(line)
        if rng.random() < 0.05:
            files[batches[min(last, day + rng.randint(0, 1))]].append(line)  # sent twice

    broken = [
        '{"op": "u", "before": null, "aft',
        json.dumps({"op": "x", "after": {"account_id": "A000001"}, "source": {"sequence": 1}}),
        json.dumps({"op": "c", "after": {"account_id": "A000001"}, "source": {}}),
    ]
    for batch in batches:
        files[batch] += broken
        brokerage.quarantined["account_changes", "malformed"] += len(broken)
        rng.shuffle(files[batch])

    by_account = defaultdict(list)
    for change in changes:
        row = change["after"] or change["before"]
        by_account[row["account_id"]].append((change, row))
    for history in by_account.values():
        for i, (change, row) in enumerate(history):
            following = history[i + 1][0]["source"]["ts_us"] if i + 1 < len(history) else None
            state = {
                **row,
                "deleted": change["op"] == "d",
                "sequence": change["source"]["sequence"],
            }
            brokerage.truth["account_history"].append(
                {**state, "valid_from_us": change["source"]["ts_us"], "valid_to_us": following}
            )
        brokerage.truth["accounts"].append(state)


def _write_lines(path: Path, lines: Iterable[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f"{line}\n" for line in lines))
