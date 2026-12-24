"""Account changes: Bronze to the current state and history of every Account."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from brokerage.lakehouse import Lakehouse

ACCOUNT = "STRUCT<account_id: STRING, name: STRING, country: STRING, tier: STRING>"
CHANGE = f"""
    op STRING, before {ACCOUNT}, after {ACCOUNT}, source STRUCT<sequence: BIGINT, ts_us: BIGINT>
"""


def process_account_changes(lake: Lakehouse, batch_id: str) -> None:
    parsed = _parse(lake.landed("account_changes", batch_id))
    lake.quarantine("account_changes", batch_id, parsed.where("reason IS NOT NULL"))
    changes = parsed.where("reason IS NULL").dropDuplicates(["account_id", "sequence"])
    _update_current(lake, changes)
    _update_history(lake, changes)


def changed_since(lake: Lakehouse, batch_id: str) -> DataFrame:
    """The Accounts a batch brought changes for, with the time of the earliest one."""
    return (
        _parse(lake.landed("account_changes", batch_id))
        .where("reason IS NULL")
        .groupBy("account_id")
        .agg(F.min("changed_at").alias("changed_since"))
    )


def _parse(landed: DataFrame) -> DataFrame:
    """Change records in Debezium's shape: c(reate), u(pdate) or d(elete), with the row before
    and after. A delete has no row after."""
    c = F.col("change")
    row = F.when(c["op"] == "d", c["before"]).otherwise(c["after"])
    return landed.withColumn("change", F.from_json("value", CHANGE)).select(
        "value",
        "source_file",
        "batch_id",
        row["account_id"].alias("account_id"),
        row["name"].alias("name"),
        row["country"].alias("country"),
        row["tier"].alias("tier"),
        (c["op"] == "d").alias("deleted"),
        F.timestamp_micros(c["source"]["ts_us"]).alias("changed_at"),
        c["source"]["sequence"].alias("sequence"),
        F.when(
            c["op"].isNull()
            | ~c["op"].isin("c", "u", "d")
            | row["account_id"].isNull()
            | c["source"]["sequence"].isNull()
            | c["source"]["ts_us"].isNull(),
            "malformed",
        ).alias("reason"),
    )


def _update_current(lake: Lakehouse, changes: DataFrame) -> None:
    """Keep the change with the highest sequence number, whatever order they arrive in.

    A deleted Account stays as a row marked deleted. If the row were removed, an older change
    arriving later would find nothing to compare with and bring the Account back.
    """
    newest_first = Window.partitionBy("account_id").orderBy(F.desc("sequence"))
    (
        changes.withColumn("n", F.row_number().over(newest_first))
        .where("n = 1")
        .createOrReplaceTempView("latest_changes")
    )
    lake.spark.sql(f"""
        MERGE INTO {lake.name("silver.accounts")} t
        USING latest_changes s
        ON t.account_id = s.account_id
        WHEN MATCHED AND s.sequence > t.sequence THEN UPDATE SET
            name = s.name, country = s.country, tier = s.tier, deleted = s.deleted,
            changed_at = s.changed_at, sequence = s.sequence
        WHEN NOT MATCHED THEN INSERT
            (account_id, name, country, tier, deleted, changed_at, sequence)
            VALUES (s.account_id, s.name, s.country, s.tier, s.deleted, s.changed_at, s.sequence)
    """)


def _update_history(lake: Lakehouse, changes: DataFrame) -> None:
    """One row per change, valid until the next change of the same Account.

    A late change can fall between two known ones, so the end times of every Account in this
    batch are worked out again from its old and new changes together.
    """
    columns = ["account_id", "name", "country", "tier", "deleted", "sequence"]
    new = changes.select(*columns, F.col("changed_at").alias("valid_from"))
    known = (
        lake.table("silver.account_history")
        .join(changes.select("account_id").distinct(), "account_id", "left_semi")
        .select(new.columns)
    )
    in_order = Window.partitionBy("account_id").orderBy("sequence")
    (
        known.unionByName(new)
        .dropDuplicates(["account_id", "sequence"])
        .withColumn("valid_to", F.lead("valid_from").over(in_order))
        .createOrReplaceTempView("rebuilt_history")
    )
    lake.spark.sql(f"""
        MERGE INTO {lake.name("silver.account_history")} t
        USING rebuilt_history s
        ON t.account_id = s.account_id AND t.sequence = s.sequence
        WHEN MATCHED AND NOT (t.valid_to <=> s.valid_to) THEN UPDATE SET valid_to = s.valid_to
        WHEN NOT MATCHED THEN INSERT
            (account_id, name, country, tier, deleted, sequence, valid_from, valid_to)
            VALUES (s.account_id, s.name, s.country, s.tier, s.deleted, s.sequence,
                    s.valid_from, s.valid_to)
    """)
