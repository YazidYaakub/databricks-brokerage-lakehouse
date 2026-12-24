"""Decides whether a Run's results file is right. Nothing is published unless this passes."""

import json
import sys
from decimal import Decimal
from pathlib import Path

VERSION = 1
TRUTH_TABLES = (
    "accounts",
    "account_history",
    "client_orders",
    "holdings",
    "cash_entries",
    "breaks",
    "quarantine",
)

FILL_FACTS = {
    "too_early": "Fills are from before their Client order",
    "reference_too_late": "reference prices are from after their Client order",
    "skipped_a_trade": "Fills skipped an earlier Market trade",
    "not_a_market_trade": "Fills do not match a Market trade",
    "unfilled_with_a_later_trade": "Client orders are unfilled although a later trade exists",
}


def check(results: dict) -> list[str]:
    """Every problem found, or an empty list."""
    if results.get("version") != VERSION:
        return [f"results file version {results.get('version')}, expected {VERSION}"]
    if not results["files"]:
        return ["no Market trade files recorded"]
    return [
        *_files(results),
        *_market(results),
        *_fills(results),
        *_positions(results),
        *_ledger(results),
        *_late(results),
        *_truth(results),
    ]


def _files(results: dict) -> list[str]:
    return [
        f"{f['file']}: checksum differs from the published one"
        for f in results["files"]
        if f["published_sha256"] != f["actual_sha256"]
    ]


def _market(results: dict) -> list[str]:
    market = results["market"]
    problems = []
    if not market["pairs"]:
        problems.append("no Market trades in Silver")
    if market["repeated_trade_ids"]:
        problems.append(f"{market['repeated_trade_ids']} Market trades appear more than once")
    bars = market["binance_bars"]
    if not bars["compared"]:
        problems.append("no Minute bars compared with Binance's own")
    if bars["different"]:
        problems.append(
            f"{bars['different']} of {bars['compared']} Minute bars differ from Binance's own"
        )
    for pair, m in market["pairs"].items():
        if m["trades"] != m["bar_trades"]:
            problems.append(
                f"{pair}: Minute bars hold {m['bar_trades']} trades, Silver has {m['trades']}"
            )
        if _number(m["quantity"]) != _number(m["bar_quantity"]):
            problems.append(
                f"{pair}: Minute bar quantity {m['bar_quantity']}, Silver has {m['quantity']}"
            )
    return problems


def _fills(results: dict) -> list[str]:
    f = results["fills"]
    problems = []
    if not f["filled"]:
        problems.append("no Client orders filled")
    if f["filled"] + f["unfilled"] != f["accepted"]:
        problems.append(
            f"{f['accepted']} Client orders accepted, but {f['filled']} filled "
            f"and {f['unfilled']} unfilled"
        )
    for fact, meaning in FILL_FACTS.items():
        if f[fact]:
            problems.append(f"{f[fact]} {meaning}")
    return problems


def _positions(results: dict) -> list[str]:
    p = results["positions"]
    problems = []
    if not p["rows"]:
        return ["no Positions"]
    if p["days"] != len({f["file"][-14:-4] for f in results["files"]}):
        problems.append(f"Positions exist for {p['days']} days, which is not every day")
    if p["negative"]:
        problems.append(f"{p['negative']} Positions are negative")
    if p["without_a_price"]:
        problems.append(f"{p['without_a_price']} Positions have no price")
    expected = Decimal(p["final_value"]) - Decimal(p["net_cost"])
    if Decimal(p["profit"]) != expected:
        problems.append(
            f"daily profits add up to {p['profit']}, but final value less net cost is {expected}"
        )
    return problems


def _ledger(results: dict) -> list[str]:
    ledger = results["ledger"]
    books = {name: Decimal(total) for name, total in ledger["books"].items()}
    problems = []
    if set(books) != {"bank", "customers", "market"}:
        return [f"the Ledger has entries for {sorted(books)} only"]
    if sum(books.values()):
        problems.append(f"the Ledger adds up to {sum(books.values())}, not zero")
    if ledger["unbalanced_movements"]:
        problems.append(f"{ledger['unbalanced_movements']} cash movements do not balance")
    if ledger["misbooked_fill_entries"]:
        problems.append(
            f"{ledger['misbooked_fill_entries']} Ledger entries are missing or extra for Fills"
        )
    cost = Decimal(results["positions"]["net_cost"])
    if books["market"] != -cost:
        problems.append(
            f"the Ledger shows {-books['market']} paid to the market, Positions cost {cost}"
        )
    gap = Decimal(ledger["statement_total"]) - books["bank"]
    if gap != Decimal(ledger["open_break_total"]):
        problems.append(
            f"bank and Ledger differ by {gap}, open Breaks explain {ledger['open_break_total']}"
        )
    return problems


def _late(results: dict) -> list[str]:
    """That the late day ends up right is checked with everything else. This checks that it was
    wrong before, or the Run would show nothing."""
    late = results["late"]
    if late is None:
        return ["no Late batch"]
    return [
        f"the Late batch did not change {fact.replace('_', ' ')} for {late['pair']} {late['day']}"
        for fact, before in late["before"].items()
        if late["after"][fact] == before
    ]


def _truth(results: dict) -> list[str]:
    truth = results["truth"]
    problems = [f"{t}: not compared with the Truth file" for t in TRUTH_TABLES if t not in truth]
    for table, c in truth.items():
        if not c["compared"]:
            problems.append(f"{table}: nothing to compare with the Truth file")
        if c["different"]:
            problems.append(
                f"{table}: {c['different']} of {c['compared']} rows differ from the Truth file"
            )
    return problems


def _number(text: str) -> Decimal | None:
    return None if text == "None" else Decimal(text)


def report(path: Path) -> int:
    problems = check(json.loads(path.read_text()))
    for p in problems:
        print(f"FAIL {path}: {p}")
    if not problems:
        print(f"PASS {path}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(max([report(Path(p)) for p in sys.argv[1:]], default=2))
