"""What the Databricks Job runs: the synthetic brokerage, one task per day,
then one that writes and checks the results."""

import argparse
import json
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from brokerage import checker, synthetic
from brokerage.lakehouse import Lakehouse
from brokerage.run import Run


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("task", choices=["generate", "day", "late", "results"])
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--files", type=Path, required=True)
    parser.add_argument("--pairs", required=True, help="separated by commas")
    parser.add_argument("--day", type=date.fromisoformat)
    parser.add_argument("--days", type=json.loads, help="all days, as a JSON list")
    parser.add_argument("--late-pair", required=True)
    parser.add_argument("--late-day", type=date.fromisoformat, required=True)
    args = parser.parse_args()

    brokerage = args.files / "brokerage"
    if args.task == "generate":
        days = [date.fromisoformat(d) for d in args.days]
        synthetic.simulate(
            days, args.pairs.split(","), synthetic.FULL, late_day=args.late_day
        ).write(brokerage)
        return

    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    lake = Lakehouse(spark, args.catalog, args.files, auto_loader=True)
    run = Run(lake, args.pairs.split(","), brokerage, late=(args.late_pair, args.late_day))

    if args.task == "day":
        run.day(args.day)
        return
    if args.task == "late":
        run.late_batch()
        return
    out = args.files / "results.json"
    out.write_text(json.dumps(run.results(), indent=2) + "\n")
    # Only exit on failure: a job task that calls sys.exit is marked as failed.
    if checker.report(out):
        sys.exit(1)
