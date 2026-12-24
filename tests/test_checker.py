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
    "quarantine": {},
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
