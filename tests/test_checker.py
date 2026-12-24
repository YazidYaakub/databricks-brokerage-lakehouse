"""Start from a good results file, break one thing, and expect the checker to name it."""

import copy

import pytest

from brokerage import checker

GOOD = {
    "version": 1,
    "files": [{"file": "BTCUSDT-trades-2026-11-01.zip", "bytes": 10,
               "published_sha256": "aa", "actual_sha256": "aa"}],
    "batches": [],
    "rows": {},
    "market": {
        "repeated_trade_ids": 0,
        "binance_bars": {"compared": 4, "different": 0},
        "pairs": {
            "BTCUSDT": {"trades": 5, "bar_trades": 5, "quantity": "1.50", "bar_quantity": "1.5"}
        },
    },
    "fills": {"accepted": 5, "filled": 4, "unfilled": 1, "no_reference": 0,
              **dict.fromkeys(checker.FILL_FACTS, 0)},
    "positions": {"rows": 7, "days": 1, "negative": 0, "without_a_price": 0,
                  "profit": "2.5", "net_cost": "10", "final_value": "12.50"},
    "ledger": {"books": {"bank": "100", "customers": "-90", "market": "-10"},
               "unbalanced_movements": 0, "misbooked_fill_entries": 0,
               "statement_total": "105.0", "open_break_total": "5",
               "open_breaks": 1, "closed_breaks": 1},
    "late": {"pair": "BTCUSDT", "day": "2026-11-01",
             "before": {"minute_bars": 0, "open_breaks": 9},
             "after": {"minute_bars": 2, "open_breaks": 1}},
    "truth": {t: {"compared": 3, "different": 0} for t in checker.TRUTH_TABLES},
}  # fmt: skip


@pytest.fixture
def results():
    return copy.deepcopy(GOOD)


def expect(results, text):
    problems = checker.check(results)
    assert len(problems) == 1 and text in problems[0], problems


def test_good_results_pass(results):
    assert checker.check(results) == []


def test_unknown_version_fails(results):
    results["version"] = 99
    expect(results, "version 99")


def test_no_files_fails(results):
    results["files"] = []
    expect(results, "no Market trade files")


def test_wrong_checksum_fails(results):
    results["files"][0]["actual_sha256"] = "bb"
    expect(results, "checksum differs")


def test_repeated_trade_ids_fail(results):
    results["market"]["repeated_trade_ids"] = 3
    expect(results, "3 Market trades appear more than once")


def test_bars_that_differ_from_binances_fail(results):
    results["market"]["binance_bars"]["different"] = 2
    expect(results, "2 of 4 Minute bars differ from Binance's own")


def test_bars_never_compared_with_binances_fail(results):
    results["market"]["binance_bars"]["compared"] = 0
    expect(results, "no Minute bars compared")


def test_bars_missing_trades_fail(results):
    results["market"]["pairs"]["BTCUSDT"]["bar_trades"] = 4
    expect(results, "Minute bars hold 4 trades")


def test_bar_quantity_that_differs_fails(results):
    results["market"]["pairs"]["BTCUSDT"]["bar_quantity"] = "1.4"
    expect(results, "Minute bar quantity 1.4")


def test_table_that_differs_from_the_truth_file_fails(results):
    results["truth"]["accounts"]["different"] = 1
    expect(results, "accounts: 1 of 3 rows differ")


def test_table_not_compared_with_the_truth_file_fails(results):
    del results["truth"]["accounts"]
    expect(results, "accounts: not compared")


def test_empty_comparison_fails(results):
    results["truth"]["accounts"]["compared"] = 0
    expect(results, "accounts: nothing to compare")


@pytest.mark.parametrize("fact", checker.FILL_FACTS)
def test_wrong_fills_fail(results, fact):
    results["fills"][fact] = 2
    expect(results, f"2 {checker.FILL_FACTS[fact]}")


def test_missing_fill_fails(results):
    results["fills"]["filled"] = 3
    expect(results, "5 Client orders accepted, but 3 filled and 1 unfilled")


@pytest.mark.parametrize(
    "fact, value, text",
    [
        ("rows", 0, "no Positions"),
        ("days", 2, "Positions exist for 2 days"),
        ("negative", 1, "1 Positions are negative"),
        ("without_a_price", 4, "4 Positions have no price"),
        ("profit", "2.6", "daily profits add up to 2.6"),
        ("final_value", "13", "but final value less net cost is 3"),
    ],
)
def test_wrong_positions_fail(results, fact, value, text):
    results["positions"][fact] = value
    expect(results, text)


@pytest.mark.parametrize(
    "fact, value, text",
    [
        ("unbalanced_movements", 1, "1 cash movements do not balance"),
        ("misbooked_fill_entries", 2, "2 Ledger entries are missing or extra"),
        ("open_break_total", "4", "bank and Ledger differ by 5.0, open Breaks explain 4"),
        ("books", {"bank": "100", "customers": "-91", "market": "-10"}, "adds up to -1"),
        ("books", {"bank": "100", "customers": "-89", "market": "-11"}, "Positions cost 10"),
        ("books", {"bank": "100"}, "only"),
    ],
)
def test_wrong_ledger_fails(results, fact, value, text):
    results["ledger"][fact] = value
    expect(results, text)


def test_run_without_a_late_batch_fails(results):
    results["late"] = None
    expect(results, "no Late batch")


def test_late_batch_that_changed_nothing_fails(results):
    results["late"]["after"]["open_breaks"] = 9
    expect(results, "did not change open breaks")
