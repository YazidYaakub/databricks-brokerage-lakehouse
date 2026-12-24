"""Compare the tables with the Truth file, row by row."""

from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from brokerage.lakehouse import Lakehouse


def compare(lake: Lakehouse, truth: Path) -> dict:
    account = "account_id STRING, name STRING, country STRING, tier STRING, deleted BOOLEAN"
    history = lake.table("silver.account_history")
    produced = {
        "accounts": (lake.table("silver.accounts"), f"{account}, sequence BIGINT"),
        "account_history": (
            history.withColumns(
                {
                    "valid_from_us": F.unix_micros("valid_from"),
                    "valid_to_us": F.unix_micros("valid_to"),
                }
            ),
            f"{account}, sequence BIGINT, valid_from_us BIGINT, valid_to_us BIGINT",
        ),
        "quarantine": (
            lake.table("silver.quarantine")
            .groupBy("source", "reason")
            .agg(F.count("*").alias("records")),
            "source STRING, reason STRING, records BIGINT",
        ),
    }
    return {
        table: _compare(ours, lake.spark.read.schema(schema).json(str(truth / f"{table}.jsonl")))
        for table, (ours, schema) in produced.items()
    }


def _compare(ours: DataFrame, expected: DataFrame) -> dict:
    """A row counts as different if it is wrong, missing, extra, or there more than once."""
    ours = ours.select(expected.columns)
    different = expected.exceptAll(ours).count() + ours.exceptAll(expected).count()
    return {"compared": expected.count(), "different": different}
