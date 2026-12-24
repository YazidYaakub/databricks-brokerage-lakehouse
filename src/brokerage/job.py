"""What the Databricks Job runs: one task per day, then one that writes and checks the results."""

import argparse
import json
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from brokerage import checker
from brokerage.lakehouse import Lakehouse
from brokerage.run import Run


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("task", choices=["day", "results"])
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--files", type=Path, required=True)
    parser.add_argument("--pairs", required=True, help="separated by commas")
    parser.add_argument("--day", type=date.fromisoformat)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    run = Run(Lakehouse(spark, args.catalog, args.files, auto_loader=True), args.pairs.split(","))

    if args.task == "day":
        run.day(args.day)
        return
    out = args.files / "results.json"
    out.write_text(json.dumps(run.results(), indent=2) + "\n")
    # Only exit on failure: a job task that calls sys.exit is marked as failed.
    if checker.report(out):
        sys.exit(1)
