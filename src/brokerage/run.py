"""A Run: replay the chosen days one at a time, then write the results file."""

import argparse
import json
import tempfile
import time
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from brokerage import binance, bronze, checker, generator, market
from brokerage.lakehouse import TABLES, Lakehouse


class Run:
    def __init__(self, lake: Lakehouse, pairs: list[str], market_url: str = binance.PUBLIC_URL):
        self.lake, self.pairs, self.market_url = lake, pairs, market_url
        self.files: list[dict] = []
        self.batches: list[dict] = []
        lake.create_tables()

    def land_market_trades(self, batch_id: str, day: date, pairs: list[str] | None = None) -> None:
        folder = self.lake.landing("market_trades") / batch_id
        for pair in self.pairs if pairs is None else pairs:
            self.files.append(binance.land(self.market_url, pair, day, folder))

    def process(self, batch_id: str) -> None:
        """Process whatever has landed since the last batch."""
        steps = {
            "bronze": lambda: bronze.ingest(self.lake, "market_trades", batch_id),
            "market": lambda: market.process_market_trades(self.lake, batch_id),
        }
        seconds = {}
        for name, step in steps.items():
            started = time.monotonic()
            step()
            seconds[name] = round(time.monotonic() - started, 1)
        self.batches.append({"batch": batch_id, "seconds": seconds})

    def day(self, day: date) -> None:
        self.land_market_trades(str(day), day)
        self.process(str(day))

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
        quarantine = lake.table("silver.quarantine").groupBy("source", "reason").count().collect()
        return {
            "version": checker.VERSION,
            "files": self.files,
            "batches": self.batches,
            "rows": {t: lake.table(t).count() for t in TABLES},
            "market": {
                "repeated_trade_ids": repeated,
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
            "quarantine": {f"{r.source}/{r.reason}": r["count"] for r in quarantine},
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
        pairs = list(generator.START_PRICES)
        days = generator.days_from(date(2026, 11, 1), args.days)
        for pair in pairs:
            for day in days:
                trades = generator.market_trades(pair, day, args.trades)
                generator.write_binance_file(root / "binance", pair, day, trades)
        lake = Lakehouse(spark, "spark_catalog", root / "files")
        run = Run(lake, pairs, (root / "binance").as_uri())
        for day in days:
            print(f"Processing {day}", flush=True)
            run.day(day)
        results = run.results()
        lake.table("gold.minute_bars").orderBy("pair", "minute").show(5, truncate=False)
        spark.stop()

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(results, indent=2) + "\n")
    print(f"Wrote {args.out}")
    raise SystemExit(checker.report(args.out))


if __name__ == "__main__":
    main()
