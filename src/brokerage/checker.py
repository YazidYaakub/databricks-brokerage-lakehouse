"""Decides whether a Run's results file is right. Nothing is published unless this passes."""

import json
import sys
from decimal import Decimal
from pathlib import Path

VERSION = 1


def check(results: dict) -> list[str]:
    """Every problem found, or an empty list."""
    if results.get("version") != VERSION:
        return [f"results file version {results.get('version')}, expected {VERSION}"]
    return [*_files(results), *_market(results)]


def _files(results: dict) -> list[str]:
    if not results["files"]:
        return ["no Market trade files recorded"]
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
