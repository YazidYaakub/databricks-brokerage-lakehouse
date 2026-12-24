"""The made-up brokerage: its source files, and the Truth file with what must come out.

Everything is simulated in true order first. Only then are the files written, with the problems
real sources have: changes out of order, sent twice, or broken. So the right answer is known.
"""

import itertools
import json
import math
import random
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from pathlib import Path

from brokerage.generator import DAY, MINUTE, START_PRICES, midnight

HOUR = 60 * MINUTE
COUNTRIES = ["MY", "SG", "ID", "TH", "JP", "AU"]


@dataclass
class Size:
    accounts: int  # open when the Run starts
    opened: int  # per day
    updated: int  # per day
    closed: int  # per day
    orders: int  # per day
    movements: int  # deposits and withdrawals per day


FULL = Size(accounts=20_000, opened=200, updated=1_000, closed=100, orders=50_000, movements=2_000)
TINY = Size(accounts=30, opened=4, updated=10, closed=3, orders=60, movements=20)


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


def late_batch(day: date) -> str:
    return f"{day}-late"


def simulate(
    days: list[date], pairs: list[str], size: Size, seed: int = 1, late_day: date | None = None
) -> Brokerage:
    """`late_day` is the day whose bank statement arrives after all the other files."""
    brokerage = Brokerage()
    changes = _account_changes(days, size, random.Random(f"{seed}-accounts"))
    _deliver_account_changes(brokerage, days, changes, random.Random(f"{seed}-delivery"))
    orders = _client_orders(days, pairs, size, changes, random.Random(f"{seed}-orders"))
    _deliver_client_orders(brokerage, days, orders, random.Random(f"{seed}-order-delivery"))
    _cash(brokerage, days, size, changes, late_day, random.Random(f"{seed}-cash"))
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


def _client_orders(
    days: list[date], pairs: list[str], size: Size, changes: list[dict], rng: random.Random
) -> list[dict]:
    """Every valid order, in the order placed. An Account sells only what it has bought, and
    sells everything in the last hour before it closes."""
    opened, closing = {}, {}
    for change in changes:
        if change["op"] == "c":
            opened[change["after"]["account_id"]] = change["source"]["ts_us"]
        elif change["op"] == "d":
            closing[change["before"]["account_id"]] = change["source"]["ts_us"]

    events = [(at - rng.randint(1, HOUR), account, None) for account, at in closing.items()]
    ids = list(opened)
    for day in days:
        for _ in range(size.orders):
            events.append((midnight(day) + rng.randrange(DAY), rng.choice(ids), rng.choice(pairs)))
        # Just before midnight, so some must wait for the next day's Market trades.
        events += [(midnight(day) + DAY - rng.randint(1, 50), rng.choice(ids), p) for p in pairs]
    events.sort(key=lambda e: e[0])

    held: dict[str, dict[str, Decimal]] = defaultdict(dict)
    orders = []

    def place(at: int, account: str, pair: str, side: str, quantity: Decimal) -> None:
        orders.append(
            {
                "order_id": f"O{len(orders) + 1:08d}",
                "account_id": account,
                "pair": pair,
                "side": side,
                "quantity": f"{quantity:f}",
                "placed_at_us": at,
            }
        )

    for at, account, pair in events:
        if pair is None:
            for held_pair, quantity in held.pop(account, {}).items():
                place(max(at, opened[account]), account, held_pair, "SELL", quantity)
            continue
        if at < opened[account] or at >= closing.get(account, math.inf) - HOUR:
            continue
        holding = held[account].get(pair)
        if holding and rng.random() < 0.5:
            quantity = holding if rng.random() < 0.3 else _round(holding * rng.randint(1, 9) / 10)
            side, left = "SELL", holding - quantity
        else:
            quantity = _round(rng.randint(20, 2000) / START_PRICES[pair])
            side, left = "BUY", (holding or 0) + quantity
        place(at, account, pair, side, quantity)
        if left:
            held[account][pair] = left
        else:
            held[account].pop(pair)
    return orders


def _deliver_client_orders(
    brokerage: Brokerage, days: list[date], orders: list[dict], rng: random.Random
) -> None:
    files = brokerage.files["client_orders"]
    batches = [str(d) for d in days]
    last = len(batches) - 1
    for order in orders:
        day = min(last, max(0, (order["placed_at_us"] - midnight(days[0])) // DAY))
        if rng.random() < 0.02:
            day = min(last, day + 1)
        line = json.dumps(order)
        files[batches[day]].append(line)
        if rng.random() < 0.02:
            files[batches[min(last, day + rng.randint(0, 1))]].append(line)
        brokerage.truth["client_orders"].append(order)

    held: dict[tuple, Decimal] = defaultdict(Decimal)
    for order in orders:
        sign = 1 if order["side"] == "BUY" else -1
        held[order["account_id"], order["pair"]] += sign * Decimal(order["quantity"])
    brokerage.truth["holdings"] = [
        {"account_id": a, "pair": p, "quantity": f"{q:f}"} for (a, p), q in held.items() if q
    ]

    closed = [r for r in brokerage.truth["accounts"] if r["deleted"]]
    closed_at = {
        r["account_id"]: r["valid_from_us"]
        for r in brokerage.truth["account_history"]
        if r["deleted"]
    }
    template = {"pair": orders[0]["pair"], "side": "BUY", "quantity": "1"}
    for i, (day, batch) in enumerate(zip(days, batches, strict=True)):
        noon = midnight(day) + DAY // 2
        bad = {
            "malformed": [
                '{"order_id": "X',
                json.dumps({**template, "order_id": f"M{i}", "account_id": "A000001"}),
            ],
            "not_positive": [
                json.dumps(
                    {
                        **template,
                        "order_id": f"N{i}",
                        "account_id": "A000001",
                        "quantity": "0",
                        "placed_at_us": noon,
                    }
                )
            ],
            "unknown_account": [
                json.dumps(
                    {**template, "order_id": f"U{i}", "account_id": "B000001", "placed_at_us": noon}
                )
            ],
            # One moment after closing. The closing itself may arrive only a day later.
            "closed_account": [
                json.dumps(
                    {
                        **template,
                        "order_id": f"C{r['account_id']}",
                        "account_id": r["account_id"],
                        "placed_at_us": closed_at[r["account_id"]] + 1,
                    }
                )
                for r in closed
                if 0 <= closed_at[r["account_id"]] - midnight(day) < DAY - 1
            ],
        }
        for reason, lines in bad.items():
            files[batch] += lines
            if lines:
                brokerage.quarantined["client_orders", reason] += len(lines)
        rng.shuffle(files[batch])


def _cash(
    brokerage: Brokerage,
    days: list[date],
    size: Size,
    changes: list[dict],
    late_day: date | None,
    rng: random.Random,
) -> None:
    """Deposits and withdrawals in the Ledger, and the bank's statement of the same payments."""
    entries, lines = brokerage.files["ledger_entries"], brokerage.files["statement_lines"]
    truth = brokerage.truth
    ids = [c["after"]["account_id"] for c in changes if c["op"] == "c"]
    batches = [str(d) for d in days]
    line_numbers = itertools.count(1)
    # What each batch truly brings, for working out the Breaks.
    booked: dict[str, dict[str, Decimal]] = defaultdict(dict)
    stated: dict[str, list[tuple[str, Decimal]]] = defaultdict(list)

    def book(batch: str, reference: str, account: str, amount: Decimal, at: int) -> None:
        for name, signed in (("bank", amount), ("customers", -amount)):
            entry = {
                "entry_id": f"{reference}-{name}",
                "movement_id": reference,
                "book": name,
                "account_id": account,
            }
            line = json.dumps(
                {
                    **entry,
                    "kind": "deposit" if amount > 0 else "withdrawal",
                    "direction": "DEBIT" if signed > 0 else "CREDIT",
                    "amount": f"{abs(signed):f}",
                    "booked_at_us": at,
                }
            )
            entries[batch].append(line)
            if rng.random() < 0.02:
                entries[batch].append(line)
            truth["cash_entries"].append({**entry, "amount": f"{signed:f}"})
        booked[batch][reference] = amount

    def state(batch: str, reference: str, amount: Decimal) -> None:
        line = {
            "line_id": f"S{next(line_numbers):07d}",
            "reference": reference,
            "amount": f"{amount:f}",
            "statement_date": batch,
        }
        lines[batch].append(json.dumps(line))
        if rng.random() < 0.02:
            lines[batch].append(json.dumps(line))
        stated[batch].append((reference, amount))

    for i, (day, batch) in enumerate(zip(days, batches, strict=True)):
        following = batches[i + 1] if i + 1 < len(batches) else None
        problems = ["bank_late", "bank_never", "ledger_late", "ledger_never", "wrong", "twice"]
        for n in range(size.movements):
            reference = f"P{i:02d}{n:05d}"
            account = rng.choice(ids)
            at = midnight(day) + rng.randrange(DAY)
            amount = Decimal(rng.randint(1_000, 500_000)) / 100
            if rng.random() < 0.3:
                amount = -(amount / 10).quantize(Decimal("0.01"))
            # One of each problem every day, and a few more.
            if n < len(problems):
                problem = problems[n]
            else:
                problem = rng.choice(problems) if rng.random() < 0.02 else None

            if problem == "ledger_late" and following:
                book(following, reference, account, amount, at)
            elif problem not in ("ledger_late", "ledger_never"):
                book(batch, reference, account, amount, at)

            if problem == "bank_late" and following:
                state(following, reference, amount)
            elif problem not in ("bank_late", "bank_never"):
                state(batch, reference, amount + 1 if problem == "wrong" else amount)
            if problem == "twice":
                state(batch, reference, amount)

        uneven = {"movement_id": f"X{i}", "kind": "deposit", "account_id": "A000001"}
        uneven["booked_at_us"] = midnight(day)
        entries[batch] += [
            '{"entry_id": "X',
            json.dumps(
                {
                    **uneven,
                    "entry_id": f"X{i}-bank",
                    "book": "bank",
                    "direction": "DEBIT",
                    "amount": "10.00",
                }
            ),
            json.dumps(
                {
                    **uneven,
                    "entry_id": f"X{i}-customers",
                    "book": "customers",
                    "direction": "CREDIT",
                    "amount": "9.00",
                }
            ),
        ]
        lines[batch].append(json.dumps({"line_id": f"Y{i}", "amount": "ten"}))
        brokerage.quarantined["ledger_entries", "malformed"] += 1
        brokerage.quarantined["ledger_entries", "unbalanced"] += 2
        brokerage.quarantined["statement_lines", "malformed"] += 1
        rng.shuffle(entries[batch])
        rng.shuffle(lines[batch])

    if late_day:
        batches.append(late_batch(late_day))
        for source in (lines, stated):
            source[batches[-1]] = source.pop(str(late_day))
    truth["breaks"] = _breaks([(booked[b], stated[b]) for b in batches])


def _breaks(batches: list[tuple[dict, list]]) -> list[dict]:
    """Every Break found after any batch, and whether it was still there after the last."""
    ledger, bank = {}, defaultdict(list)
    seen: dict[tuple[str, str], Decimal] = {}
    for booked, stated in batches:
        ledger.update(booked)
        for reference, amount in stated:
            bank[reference].append(amount)
        now = {}
        for reference in ledger.keys() | bank.keys():
            entry, lines = ledger.get(reference), bank.get(reference)
            if lines is None:
                now[reference, "missing_from_bank"] = -entry
            elif entry is None:
                now[reference, "missing_from_ledger"] = sum(lines)
            elif len(lines) > 1:
                now[reference, "duplicate_statement_line"] = sum(lines) - entry
            elif lines[0] != entry:
                now[reference, "amount_differs"] = lines[0] - entry
        seen.update(now)
    return [
        {"reference": r, "type": t, "difference": f"{d:f}", "closed": (r, t) not in now}
        for (r, t), d in sorted(seen.items())
    ]


def _round(quantity: Decimal) -> Decimal:
    """To five decimals, and never zero."""
    return max(quantity.quantize(Decimal("0.00001")), Decimal("0.00001"))


def _write_lines(path: Path, lines: Iterable[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f"{line}\n" for line in lines))
