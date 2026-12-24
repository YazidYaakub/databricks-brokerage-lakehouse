"""The synthetic brokerage's files in, correct tables out."""

from bisect import bisect_left
from datetime import UTC, date
from decimal import Decimal

import pytest

from brokerage import checker, generator, synthetic
from brokerage.lakehouse import Lakehouse
from brokerage.run import Run

PAIRS = ["BTCUSDT", "DOGEUSDT"]
DAYS = generator.days_from(date(2026, 11, 1), 3)
# These Market trades, and this day's bank statement, arrive after the last day. So every test
# below also shows that the tables corrected themselves.
LATE = ("DOGEUSDT", DAYS[1])

# Few trades per day, so many minutes have none and orders must look beyond their own minute.
TRADES = {(p, d): generator.market_trades(p, d, 500) for p in PAIRS for d in DAYS}


@pytest.fixture(scope="module")
def replayed(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("brokerage")
    for pair in PAIRS:
        for day in DAYS:
            generator.write_binance_file(root / "binance", pair, day, TRADES[pair, day])
    synthetic.simulate(DAYS, PAIRS, synthetic.TINY, late_day=LATE[1]).write(root / "brokerage")
    lake = Lakehouse(spark, "spark_catalog", root / "files", prefix="brokerage_")
    run = Run(lake, PAIRS, root / "brokerage", (root / "binance").as_uri(), late=LATE)
    for day in DAYS:
        run.day(day)
    untouched = files_before(lake, LATE[1])
    run.late_batch()
    assert untouched and files_before(lake, LATE[1]) == untouched
    return run


def files_before(lake, day):
    """The data files behind Positions of earlier days."""
    rows = lake.table("gold.positions").where(f"day < '{day}'").select("_metadata.file_path")
    return {r.file_path for r in rows.distinct().collect()}


def test_a_run_passes_the_checker(replayed):
    assert checker.check(replayed.results()) == []


def test_fills_and_slippage_match_a_plain_search(replayed):
    lake = replayed.lake
    by_pair = {p: [t for d in DAYS for t in TRADES[p, d]] for p in PAIRS}
    times = {p: [t[3] for t in trades] for p, trades in by_pair.items()}
    expected = {}
    for o in lake.table("silver.client_orders").where("rejected IS NULL").collect():
        placed = round(o.placed_at.replace(tzinfo=UTC).timestamp() * 1e6)
        i = bisect_left(times[o.pair], placed)
        if i == len(times[o.pair]):
            continue  # nothing traded afterwards
        price = by_pair[o.pair][i][1]
        slippage = None
        if i > 0:
            before = by_pair[o.pair][i - 1][1]
            sign = 1 if o.side == "BUY" else -1
            slippage = ((price - before) * sign * 10_000 / before).quantize(Decimal("0.0001"))
        expected[o.order_id] = (price, slippage)
    found = {r.order_id: (r.price, r.slippage_bps) for r in lake.table("gold.slippage").collect()}
    assert len(expected) > 100
    assert found.keys() == expected.keys()
    for order_id, (price, slippage) in expected.items():
        assert found[order_id][0] == price
        if slippage is not None:
            assert abs(found[order_id][1] - slippage) <= Decimal("0.0001")


def test_positions_match_adding_up_the_fills(replayed):
    lake = replayed.lake
    fills = lake.table("silver.fills").collect()
    expected = {}
    for account, pair in {(f.account_id, f.pair) for f in fills}:
        quantity = value = Decimal(0)
        for day in DAYS:
            today = [
                (f.quantity if f.side == "BUY" else -f.quantity, f.price)
                for f in fills
                if (f.account_id, f.pair, f.fill_date) == (account, pair, day)
            ]
            quantity += sum(q for q, _ in today)
            if quantity or today:
                worth = quantity * TRADES[pair, day][-1][1]
                profit = worth - value - sum(q * p for q, p in today)
                expected[account, pair, day] = (quantity, worth, profit)
                value = worth
    rows = lake.table("gold.positions").collect()
    assert {(r.account_id, r.pair, r.day) for r in rows} == expected.keys()
    for r in rows:
        quantity, worth, profit = expected[r.account_id, r.pair, r.day]
        assert r.quantity == quantity
        assert abs(r.value - worth) < Decimal("0.000001")
        assert abs(r.profit - profit) < Decimal("0.000001")


def test_the_late_day_was_wrong_before_its_files_arrived(replayed):
    late = replayed.results()["late"]
    assert late["before"]["minute_bars"] == 0 < late["after"]["minute_bars"]
    assert late["before"]["orders_filled_that_day"] == 0 < late["after"]["orders_filled_that_day"]
    assert late["before"]["open_breaks"] > late["after"]["open_breaks"]


def test_processing_a_day_again_changes_nothing(replayed):
    before = replayed.results()
    replayed.process(str(DAYS[1]))
    after = replayed.results()
    assert {**after, "batches": []} == {**before, "batches": []}


def test_the_generator_is_repeatable():
    first, second = (synthetic.simulate(DAYS, PAIRS, synthetic.TINY) for _ in range(2))
    assert first.files == second.files and first.truth == second.truth
