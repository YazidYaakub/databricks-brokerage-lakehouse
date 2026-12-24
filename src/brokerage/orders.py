"""Client orders: Bronze to Silver, checked against the Account's state when they were placed."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from brokerage import accounts
from brokerage.lakehouse import Lakehouse

ORDER = """
    order_id STRING, account_id STRING, pair STRING, side STRING, quantity STRING,
    placed_at_us BIGINT
"""


def process_client_orders(lake: Lakehouse, batch_id: str) -> None:
    parsed = _parse(lake.landed("client_orders", batch_id))
    lake.quarantine("client_orders", batch_id, parsed.where("reason IS NOT NULL"))
    parsed.where("reason IS NULL").dropDuplicates(["order_id"]).createOrReplaceTempView(
        "new_client_orders"
    )
    columns = (
        "order_id, account_id, pair, side, quantity, placed_at, placed_date, value, source_file, "
        "batch_id"
    )
    lake.spark.sql(f"""
        MERGE INTO {lake.name("silver.client_orders")} t
        USING new_client_orders s ON t.order_id = s.order_id
        WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({columns})
    """)
    _check_accounts(lake, batch_id)


def touched_by(lake: Lakehouse, batch_id: str) -> DataFrame:
    """The Client orders this batch can change: those it brought, and those placed since the
    earliest change it brought to their Account."""
    orders = lake.table("silver.client_orders")
    changed = accounts.changed_since(lake, batch_id)
    return (
        orders.join(F.broadcast(changed), "account_id", "left")
        .where((F.col("batch_id") == batch_id) | (F.col("placed_at") >= F.col("changed_since")))
        .drop("changed_since")
    )


def _parse(landed: DataFrame) -> DataFrame:
    o = F.from_json("value", ORDER)
    placed_at = F.timestamp_micros(F.col("o.placed_at_us"))
    return landed.withColumn("o", o).select(
        "value",
        "source_file",
        "batch_id",
        "o.order_id",
        "o.account_id",
        "o.pair",
        "o.side",
        F.col("o.quantity").try_cast("decimal(18,8)").alias("quantity"),
        placed_at.alias("placed_at"),
        F.to_date(placed_at).alias("placed_date"),
        F.when(
            F.col("o.order_id").isNull()
            | F.col("o.account_id").isNull()
            | F.col("o.pair").isNull()
            | F.col("o.side").isNull()
            | ~F.col("o.side").isin("BUY", "SELL")
            | F.col("o.quantity").try_cast("decimal(18,8)").isNull()
            | F.col("o.placed_at_us").isNull(),
            "malformed",
        )
        .when(F.col("o.quantity").try_cast("decimal(18,8)") <= 0, "not_positive")
        .alias("reason"),
    )


def _check_accounts(lake: Lakehouse, batch_id: str) -> None:
    """Reject Client orders whose Account did not exist, or was closed, when they were placed.

    Account changes can arrive after the orders they affect, so an order's verdict can change
    later, in either direction. Rejected orders stay in Silver and are listed in Quarantine.
    """
    touched = touched_by(lake, batch_id).select("order_id", "account_id", "placed_at")
    state = lake.table("silver.account_history").select(
        F.col("account_id").alias("id"), "deleted", "valid_from", "valid_to"
    )
    then = (
        (F.col("account_id") == F.col("id"))
        & (F.col("placed_at") >= F.col("valid_from"))
        & (F.col("valid_to").isNull() | (F.col("placed_at") < F.col("valid_to")))
    )
    touched.join(state, then, "left").select(
        "order_id",
        F.when(F.col("id").isNull(), "unknown_account")
        .when(F.col("deleted"), "closed_account")
        .alias("rejected"),
    ).createOrReplaceTempView("order_verdicts")
    lake.spark.sql(f"""
        MERGE INTO {lake.name("silver.client_orders")} t
        USING order_verdicts s ON t.order_id = s.order_id
        WHEN MATCHED AND NOT (t.rejected <=> s.rejected) THEN UPDATE SET rejected = s.rejected
    """)
    lake.replace(
        "silver.quarantine",
        lake.table("silver.client_orders")
        .where("rejected IS NOT NULL")
        .withColumns({"source": F.lit("client_orders"), "reason": F.col("rejected")}),
        "source = 'client_orders' AND reason IN ('unknown_account', 'closed_account')",
    )
