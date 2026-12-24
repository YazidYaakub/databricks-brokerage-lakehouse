"""Compare the tables with the Truth file, row by row."""

import re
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
        "client_orders": (
            lake.table("silver.client_orders")
            .where("rejected IS NULL")
            .withColumn("placed_at_us", F.unix_micros("placed_at")),
            "order_id STRING, account_id STRING, pair STRING, side STRING, "
            "quantity DECIMAL(18,8), placed_at_us BIGINT",
        ),
        "holdings": (
            _holdings(lake),
            "account_id STRING, pair STRING, quantity DECIMAL(18,8)",
        ),
        "cash_entries": (
            lake.table("silver.ledger").where("kind != 'fill'"),
            "entry_id STRING, movement_id STRING, book STRING, account_id STRING, "
            "amount DECIMAL(28,8)",
        ),
        "breaks": (
            lake.table("gold.breaks").withColumn("closed", F.col("closed_by").isNotNull()),
            "reference STRING, type STRING, difference DECIMAL(28,8), closed BOOLEAN",
        ),
        "quarantine": (
            lake.table("silver.quarantine")
            .groupBy("source", "reason")
            .agg(F.count("*").alias("records")),
            "source STRING, reason STRING, records BIGINT",
        ),
    }
    return {
        table: _compare(ours, _read(lake, truth / f"{table}.jsonl", schema))
        for table, (ours, schema) in produced.items()
    }


def _holdings(lake: Lakehouse) -> DataFrame:
    """What each Account holds after the last day. Orders still unfilled are added, because
    whether the market traded again after them is not for the Truth file to know."""
    positions = lake.table("gold.positions")
    last_day = positions.agg(F.max("day")).first()[0]
    signed = F.when(F.col("side") == "BUY", F.col("quantity")).otherwise(-F.col("quantity"))
    unfilled = (
        lake.table("silver.client_orders")
        .where("rejected IS NULL")
        .join(lake.table("silver.fills"), "order_id", "left_anti")
        .select("account_id", "pair", signed.alias("quantity"))
    )
    return (
        positions.where(F.col("day") == F.lit(last_day))
        .select("account_id", "pair", "quantity")
        .unionByName(unfilled)
        .groupBy("account_id", "pair")
        .agg(F.sum("quantity").cast("decimal(18,8)").alias("quantity"))
        .where("quantity != 0")
    )


def _read(lake: Lakehouse, path: Path, schema: str) -> DataFrame:
    """Numbers with decimals are written as text, so that they are never floating point."""
    as_text = re.sub(r"DECIMAL\(\d+,\d+\)", "STRING", schema)
    rows = lake.spark.read.schema(as_text).json(str(path))
    for column, kind in re.findall(r"(\w+) (DECIMAL\(\d+,\d+\))", schema):
        rows = rows.withColumn(column, F.col(column).cast(kind))
    return rows


def _compare(ours: DataFrame, expected: DataFrame) -> dict:
    """A row counts as different if it is wrong, missing, extra, or there more than once."""
    ours = ours.select(expected.columns)
    different = expected.exceptAll(ours).count() + ours.exceptAll(expected).count()
    return {"compared": expected.count(), "different": different}
