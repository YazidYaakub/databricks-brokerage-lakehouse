"""A Run: replay the chosen days one at a time, then write the results file."""

import argparse
import json
import shutil
import tempfile
import time
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from brokerage import (
    accounts,
    binance,
    bronze,
    checker,
    fills,
    generator,
    late,
    ledger,
    market,
    orders,
    positions,
    synthetic,
    truth,
)
from brokerage.lakehouse import SOURCES, TABLES, Lakehouse


class Run:
    """Every day can be a separate process: what a batch did is kept in files, not in memory."""

    def __init__(
        self,
        lake: Lakehouse,
        pairs: list[str],
        brokerage: Path,
        market_url: str = binance.PUBLIC_URL,
        late: tuple[str, date] | None = None,
    ):
        """`brokerage` holds the generator's files and the Truth file. `late` is the Trading pair
        and day whose Market trades are held back until every other day is done."""
        self.late = late
        self.lake, self.pairs, self.brokerage, self.market_url = lake, pairs, brokerage, market_url
        lake.create_tables()

    def land_market_trades(self, batch_id: str, day: date, pairs: list[str] | None = None) -> None:
        folder = self.lake.landing("market_trades") / batch_id
        for pair in self.pairs if pairs is None else pairs:
            landed = binance.fetch(self.market_url, binance.trades_file(pair, day), folder)
            self._log("landed", f"{batch_id}-{pair}-{day}", landed)
            # Not a source of the pipeline: results() compares our Minute bars with it.
            reference = self.lake.files / "reference" / "bars"
            binance.fetch(self.market_url, binance.bars_file(pair, day), reference)

    def land_brokerage(self, batch_id: str) -> None:
        for file in (self.brokerage / "sources").glob(f"*/{batch_id}.jsonl"):
            folder = self.lake.landing(file.parent.name)
            shutil.copyfile(file, folder / f"_{file.name}")
            (folder / f"_{file.name}").rename(folder / file.name)

    def process(self, batch_id: str) -> None:
        """Process whatever has landed since the last batch."""

        def load_bronze():
            for source in SOURCES:
                bronze.ingest(self.lake, source, batch_id)

        steps = {
            "bronze": load_bronze,
            "market": lambda: market.process_market_trades(self.lake, batch_id),
            "accounts": lambda: accounts.process_account_changes(self.lake, batch_id),
            "orders": lambda: orders.process_client_orders(self.lake, batch_id),
            "fills": lambda: fills.process_fills(self.lake, batch_id),
            "positions": lambda: positions.process_positions(self.lake, batch_id),
            "ledger": lambda: ledger.process_ledger(self.lake, batch_id),
        }
        seconds = {}
        for name, step in steps.items():
            started = time.monotonic()
            step()
            seconds[name] = round(time.monotonic() - started, 1)
        self._log("batches", batch_id, {"batch": batch_id, "seconds": seconds})

    def day(self, day: date) -> None:
        pairs = [p for p in self.pairs if (p, day) != self.late]
        self.land_market_trades(str(day), day, pairs)
        self.land_brokerage(str(day))
        self.process(str(day))

    def late_batch(self) -> None:
        """Land what was held back, and note what the tables said before and after."""
        pair, day = self.late
        batch_id = synthetic.late_batch(day)
        before = self.lake.files / "log" / "late" / "before.json"
        if not before.exists():  # a retry must not overwrite it with corrected numbers
            self._log("late", "before", late.snapshot(self.lake, pair, day))
        self.land_market_trades(batch_id, day, [pair])
        self.land_brokerage(batch_id)
        self.process(batch_id)
        self._log("late", "after", late.snapshot(self.lake, pair, day))

    def _late_results(self) -> dict | None:
        if self.late is None:
            return None
        after, before = self._logged("late")  # in order of file name
        return {"pair": self.late[0], "day": str(self.late[1]), "before": before, "after": after}

    def _log(self, kind: str, name: str, entry: dict) -> None:
        folder = self.lake.files / "log" / kind
        folder.mkdir(parents=True, exist_ok=True)
        (folder / f"{name}.json").write_text(json.dumps(entry))

    def _logged(self, kind: str) -> list[dict]:
        paths = sorted((self.lake.files / "log" / kind).glob("*.json"))
        return [json.loads(p.read_text()) for p in paths]

    def results(self) -> dict:
        lake = self.lake
        trades = (
            lake.table("silver.market_trades")
            .groupBy("pair")
            .agg(F.count("*").alias("trades"), F.sum("quantity").alias("quantity"))
        )
        bars = (
            lake.table("gold.minute_bars")
            .groupBy("pair")
            .agg(F.sum("trades").alias("bar_trades"), F.sum("quantity").alias("bar_quantity"))
        )
        repeated = (
            lake.table("silver.market_trades")
            .groupBy("pair", "trade_id")
            .count()
            .where("count > 1")
            .count()
        )
        by_batch = lake.table("bronze.market_trades").groupBy("batch_id").count().collect()
        return {
            "version": checker.VERSION,
            "files": self._logged("landed"),
            "batches": self._logged("batches"),
            "rows": {t: lake.table(t).count() for t in TABLES},
            "market": {
                "repeated_trade_ids": repeated,
                "batches": {r.batch_id: r["count"] for r in by_batch},
                "binance_bars": market.compare_with_binance(lake),
                "pairs": {
                    r.pair: {
                        "trades": r.trades,
                        "bar_trades": r.bar_trades,
                        "quantity": str(r.quantity),
                        "bar_quantity": str(r.bar_quantity),
                    }
                    for r in trades.join(bars, "pair", "full").collect()
                },
            },
            "fills": fills.check(lake),
            "positions": positions.check(lake),
            "ledger": ledger.check(lake),
            "late": self._late_results(),
            "truth": truth.compare(lake, self.brokerage / "truth"),
        }


def main() -> None:
    parser = argparse.ArgumentParser(description="A tiny Run on this machine, with made-up data.")
    parser.add_argument("--days", type=int, default=3)
    parser.add_argument("--trades", type=int, default=5000, help="per Trading pair and day")
    parser.add_argument("--out", type=Path, default=Path("out/results.json"))
    args = parser.parse_args()

    from brokerage.local import local_spark

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        spark = local_spark(root / "warehouse")
        pairs = ["BTCUSDT", "DOGEUSDT"]
        days = generator.days_from(date(2026, 11, 1), args.days)
        for pair in pairs:
            for day in days:
                trades = generator.market_trades(pair, day, args.trades)
                generator.write_binance_file(root / "binance", pair, day, trades)
        lake = Lakehouse(spark, "spark_catalog", root / "files")
        synthetic.simulate(days, pairs, synthetic.TINY, late_day=days[1]).write(root / "brokerage")
        run = Run(
            lake, pairs, root / "brokerage", (root / "binance").as_uri(), late=(pairs[1], days[1])
        )
        for day in days:
            print(f"Processing {day}", flush=True)
            run.day(day)
        print("Processing the late files", flush=True)
        run.late_batch()
        results = run.results()
        lake.table("gold.minute_bars").orderBy("pair", "minute").show(5, truncate=False)
        spark.stop()

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(results, indent=2) + "\n")
    print(f"Wrote {args.out}")
    raise SystemExit(checker.report(args.out))


if __name__ == "__main__":
    main()
