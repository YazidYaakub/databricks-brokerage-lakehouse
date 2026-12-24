"""Fill every Client order at the first Market trade at or after it was placed.

This is an as-of join between a small table (orders) and a very large, skewed one (Market
trades: one pair can hold 40% of them). The usual way sorts each pair's trades on one worker,
which makes the largest pair the bottleneck. Here the trades are never shuffled:

1. The orders are sent to every worker and compared with the trades of their own minute.
2. An order with no later trade in its minute takes the first trade of the next minute that has
   one, and the same backwards for the trade before it. Those are already in trade_minutes.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from brokerage import market, orders
from brokerage.lakehouse import Lakehouse, sql_list


def process_fills(lake: Lakehouse, batch_id: str) -> None:
    affected = _affected_orders(lake, batch_id)
    _match(lake, affected).createOrReplaceTempView("matched_orders")
    columns = [c for c in lake.table("silver.fills").columns if c != "order_id"]
    lake.spark.sql(f"""
        MERGE INTO {lake.name("silver.fills")} t
        USING matched_orders s ON t.order_id = s.order_id
        WHEN MATCHED AND s.trade_id IS NULL THEN DELETE
        WHEN MATCHED AND NOT (t.trade_id = s.trade_id
                              AND t.reference_trade_id <=> s.reference_trade_id)
            THEN UPDATE SET {", ".join(f"{c} = s.{c}" for c in columns)}
        WHEN NOT MATCHED AND s.trade_id IS NOT NULL
            THEN INSERT (order_id, {", ".join(columns)})
            VALUES (s.order_id, {", ".join(f"s.{c}" for c in columns)})
    """)


def _affected_orders(lake: Lakehouse, batch_id: str) -> DataFrame:
    """Orders whose Fill this batch can change, rejected ones included (they lose theirs).

    New Market trades for a day matter to an order if that day lies between its reference trade
    and its Fill, or if it has no Fill yet.
    """
    fills = lake.table("silver.fills").select(
        "order_id",
        F.col("fill_date").alias("until"),
        F.to_date("reference_at").alias("since"),
    )
    all_orders = lake.table("silver.client_orders")
    touched = orders.touched_by(lake, batch_id).select(all_orders.columns)
    conditions = [
        f"""(pair IN ({sql_list(pairs)})
             AND (since IS NULL OR since <= '{day}' OR placed_date <= '{day}')
             AND (until IS NULL OR until >= '{day}'))"""
        for day, pairs in market.pairs_by_day(lake, batch_id).items()
    ]
    if not conditions:
        return touched
    near_new_trades = (
        all_orders.join(fills, "order_id", "left")
        .where(" OR ".join(conditions))
        .select(all_orders.columns)
    )
    return touched.unionByName(near_new_trades).dropDuplicates(["order_id"])


def _match(lake: Lakehouse, affected: DataFrame) -> DataFrame:
    accepted = affected.where("rejected IS NULL").select(
        "order_id",
        "pair",
        "placed_at",
        "placed_date",
        F.date_trunc("minute", "placed_at").alias("minute"),
    )
    # The dates are written out so that only their partitions are read.
    days = sql_list(r[0] for r in accepted.select("placed_date").distinct().collect())
    trade = F.struct("traded_at", "trade_id", "price")
    trades = (
        lake.table("silver.market_trades")
        .where(f"trade_date IN ({days})" if days else "false")
        .select(
            "pair",
            F.date_trunc("minute", "traded_at").alias("minute"),
            trade.alias("trade"),
        )
    )
    later = F.col("trade.traded_at") >= F.col("placed_at")
    same_minute = (
        trades.join(F.broadcast(accepted), ["pair", "minute"])
        .groupBy("order_id")
        .agg(
            F.min(F.when(later, F.col("trade"))).alias("next"),
            F.max(F.when(~later, F.col("trade"))).alias("previous"),
        )
    )
    found = accepted.join(same_minute, "order_id", "left")

    minutes = lake.table("silver.trade_minutes").select(
        F.col("pair").alias("p"), F.col("minute").alias("m"), "first_trade", "last_trade"
    )
    same_pair = F.col("p") == F.col("pair")
    next_minute = (
        found.where("next IS NULL")
        .join(minutes, same_pair & (F.col("m") > F.col("minute")))
        .groupBy("order_id")
        .agg(F.min("first_trade").alias("next_minute"))
    )
    previous_minute = (
        found.where("previous IS NULL")
        .join(minutes, same_pair & (F.col("m") < F.col("minute")))
        .groupBy("order_id")
        .agg(F.max("last_trade").alias("previous_minute"))
    )
    matched = (
        found.join(next_minute, "order_id", "left")
        .join(previous_minute, "order_id", "left")
        .select(
            "order_id",
            F.coalesce("next", "next_minute").alias("fill"),
            F.coalesce("previous", "previous_minute").alias("reference"),
        )
    )

    worse = F.when(F.col("side") == "BUY", 1).otherwise(-1)
    difference = (F.col("fill.price") - F.col("reference.price")) * worse
    return affected.join(matched, "order_id", "left").select(
        "order_id",
        "account_id",
        "pair",
        "side",
        "quantity",
        "placed_at",
        F.col("fill.trade_id").alias("trade_id"),
        F.col("fill.price").alias("price"),
        F.col("fill.traded_at").alias("filled_at"),
        F.to_date("fill.traded_at").alias("fill_date"),
        F.col("reference.trade_id").alias("reference_trade_id"),
        F.col("reference.price").alias("reference_price"),
        F.col("reference.traded_at").alias("reference_at"),
        (difference * 10_000 / F.col("reference.price"))
        .cast("decimal(18,4)")
        .alias("slippage_bps"),
    )


def check(lake: Lakehouse) -> dict:
    """Facts for the checker, found in a different way from how the Fills were made.

    Binance numbers a pair's trades without gaps, so if the reference trade is before the order,
    the Fill is not, and their numbers are neighbours, then no earlier trade was missed.
    """
    fills = lake.table("silver.fills")
    accepted = lake.table("silver.client_orders").where("rejected IS NULL")
    last_trade = (
        lake.table("silver.trade_minutes")
        .groupBy("pair")
        .agg(F.max("last_trade.traded_at").alias("last_traded_at"))
    )
    trades = lake.table("silver.market_trades").select(
        "pair", "trade_id", F.col("price").alias("p"), "traded_at"
    )
    real = fills.join(
        trades,
        (trades.pair == fills.pair)
        & (trades.trade_id == fills.trade_id)
        & (trades.p == fills.price)
        & (trades.traded_at == fills.filled_at),
    )
    unfilled = accepted.join(fills, "order_id", "left_anti")
    row = fills.agg(
        F.count("*").alias("filled"),
        F.count_if(F.expr("filled_at < placed_at")).alias("too_early"),
        F.count_if(F.expr("reference_at >= placed_at")).alias("reference_too_late"),
        F.count_if(F.expr("trade_id != reference_trade_id + 1")).alias("skipped_a_trade"),
        F.count_if(F.expr("reference_trade_id IS NULL")).alias("no_reference"),
    ).first()
    return {
        "accepted": accepted.count(),
        **row.asDict(),
        "not_a_market_trade": row.filled - real.count(),
        "unfilled": unfilled.count(),
        "unfilled_with_a_later_trade": unfilled.join(last_trade, "pair")
        .where("placed_at <= last_traded_at")
        .count(),
    }
