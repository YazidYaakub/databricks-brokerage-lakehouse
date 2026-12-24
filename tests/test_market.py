"""Market trade files in, Minute bars and Quarantine out."""

from collections import defaultdict
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from brokerage import binance, checker, generator
from brokerage.lakehouse import Lakehouse
from brokerage.run import Run

PAIRS = ["BTCUSDT", "DOGEUSDT"]
DAYS = generator.days_from(date(2026, 11, 1), 3)
BAD_LINES = (
    "not a trade",
    "1,abc,1.0,1.0,1793491200000000,True,True",
    "2,-5.0,1.0,1.0,1793491200000000,True,True",
    "3,5.0,1.0,1.0,1793404800000000,True,True",  # the day before
)


def minute(micros: int) -> datetime:
    return datetime.fromtimestamp(micros // 60_000_000 * 60, UTC).replace(tzinfo=None)


def bars_by_hand(trades_by_pair: dict) -> dict:
    groups = defaultdict(list)
    for pair, trades in trades_by_pair.items():
        for t in trades:
            groups[pair, minute(t[3])].append(t)
    return {
        key: (
            ts[0][1],
            max(t[1] for t in ts),
            min(t[1] for t in ts),
            ts[-1][1],
            sum(t[2] for t in ts),
        )
        for key, ts in groups.items()
    }


@pytest.fixture(scope="module")
def replayed(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("market")
    trades = defaultdict(list)
    for pair in PAIRS:
        for day in DAYS:
            rows = generator.market_trades(pair, day, 800)
            trades[pair] += rows
            first = pair == "BTCUSDT" and day == DAYS[0]
            repeated = (f"{rows[0][0]},{rows[0][1]},{rows[0][2]},1.0,{rows[0][3]},True,True",)
            extra = BAD_LINES + repeated if first else ()
            generator.write_binance_file(root / "binance", pair, day, rows, extra)
    run = Run(
        Lakehouse(spark, "spark_catalog", root / "files", prefix="market_"),
        PAIRS,
        (root / "binance").as_uri(),
    )
    run.day(DAYS[0])
    run.day(DAYS[1])
    # The first day's file is delivered again along with the third day's.
    run.land_market_trades(str(DAYS[2]), DAYS[0], ["BTCUSDT"])
    run.day(DAYS[2])
    return run, trades


def bars(lake):
    return {
        (r.pair, r.minute): (r.open, r.high, r.low, r.close, r.quantity)
        for r in lake.table("gold.minute_bars").collect()
    }


def test_minute_bars_match_the_market_trades(replayed):
    run, trades = replayed
    # Equal keys also means that a minute without Market trades has no Minute bar.
    assert bars(run.lake) == bars_by_hand(trades)


def test_bad_lines_are_in_quarantine_with_a_reason(replayed):
    run, _ = replayed
    first = run.lake.table("silver.quarantine").where(f"batch_id = '{DAYS[0]}'").collect()
    assert {r.value: r.reason for r in first} == dict(
        zip(BAD_LINES, ["malformed", "malformed", "not_positive", "outside_file_day"], strict=True)
    )


def test_bronze_keeps_every_line_and_reads_each_file_once(replayed):
    run, _ = replayed
    rows = run.lake.table("bronze.market_trades").groupBy("batch_id").count().collect()
    first_file = 800 + len(BAD_LINES) + 1
    assert {r.batch_id: r["count"] for r in rows} == {
        str(DAYS[0]): 800 + first_file,
        str(DAYS[1]): 1600,
        str(DAYS[2]): 1600 + first_file,
    }


def test_processing_a_day_again_changes_nothing(replayed):
    run, _ = replayed
    tables = ["bronze.market_trades", "silver.market_trades", "silver.quarantine"]
    before = bars(run.lake), [run.lake.table(t).count() for t in tables]
    run.process(str(DAYS[1]))
    assert (bars(run.lake), [run.lake.table(t).count() for t in tables]) == before


def test_the_results_file_passes_the_checker(replayed):
    run, _ = replayed
    assert checker.check(run.results()) == []


def test_a_file_that_does_not_match_its_checksum_never_lands(tmp_path):
    day = DAYS[0]
    generator.write_binance_file(
        tmp_path / "binance", "BTCUSDT", day, [(1, Decimal(5), Decimal(1), 1793491200000000)]
    )
    path = tmp_path / "binance" / "BTCUSDT" / f"BTCUSDT-trades-{day}.zip"
    path.write_bytes(path.read_bytes() + b"x")
    with pytest.raises(binance.ChecksumMismatch):
        binance.land((tmp_path / "binance").as_uri(), "BTCUSDT", day, tmp_path / "landing")
    assert not (tmp_path / "landing").exists()
