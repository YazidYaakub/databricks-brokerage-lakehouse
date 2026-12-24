"""The synthetic brokerage's files in, correct tables out."""

from datetime import date

import pytest

from brokerage import checker, generator, synthetic
from brokerage.lakehouse import Lakehouse
from brokerage.run import Run

PAIRS = ["BTCUSDT", "DOGEUSDT"]
DAYS = generator.days_from(date(2026, 11, 1), 3)


@pytest.fixture(scope="module")
def replayed(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("brokerage")
    for pair in PAIRS:
        for day in DAYS:
            generator.write_binance_file(
                root / "binance", pair, day, generator.market_trades(pair, day, 500)
            )
    synthetic.simulate(DAYS, synthetic.TINY).write(root / "brokerage")
    lake = Lakehouse(spark, "spark_catalog", root / "files", prefix="brokerage_")
    run = Run(lake, PAIRS, root / "brokerage", (root / "binance").as_uri())
    for day in DAYS:
        run.day(day)
    return run


def test_a_run_passes_the_checker(replayed):
    assert checker.check(replayed.results()) == []


def test_processing_a_day_again_changes_nothing(replayed):
    before = replayed.results()
    replayed.process(str(DAYS[1]))
    after = replayed.results()
    assert (after["rows"], after["truth"]) == (before["rows"], before["truth"])


def test_the_generator_is_repeatable():
    first, second = (synthetic.simulate(DAYS, synthetic.TINY) for _ in range(2))
    assert first.files == second.files and first.truth == second.truth
