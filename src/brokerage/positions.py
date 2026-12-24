"""What every Account holds at the end of each day, what it is worth, and the day's profit."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from brokerage import market, orders
from brokerage.lakehouse import Lakehouse, sql_list

# Wide enough for any total here, with room to subtract without Spark rounding the result.
MONEY = "decimal(28,8)"


def process_positions(lake: Lakehouse, batch_id: str) -> None:
    """Rebuild Positions from the first day this batch can change, for its Trading pairs only.

    Earlier days stay as they are: the day before is the starting point.
    """
    first_days = _first_days(lake, batch_id)
    last_day = lake.table("silver.trade_minutes").agg(F.max("trade_date")).first()[0]
    if not first_days or last_day is None:
        return
    pairs = lake.spark.createDataFrame(list(first_days.items()), "pair STRING, first STRING")
    pairs = F.broadcast(pairs.withColumn("first", F.to_date("first")))

    sign = F.when(F.col("side") == "BUY", 1).otherwise(-1)
    bought = (
        lake.table("silver.fills")
        .join(pairs, "pair")
        .where("fill_date >= first")
        .groupBy("account_id", "pair", F.col("fill_date").alias("day"))
        .agg(
            F.sum(F.col("quantity") * sign).alias("change"),
            F.sum(F.col("quantity") * F.col("price") * sign).cast(MONEY).alias("net_cost"),
        )
    )
    before = (
        lake.table("gold.positions")
        .join(pairs, "pair")
        .where("day = date_sub(first, 1) AND quantity != 0")
        .select(
            "account_id",
            "pair",
            F.col("quantity").alias("start_quantity"),
            F.col("value").alias("start_value"),
        )
    )
    # Every Account and pair, on every day from the first one, whether it traded or not.
    calendar = pairs.select(
        "pair",
        F.explode(F.sequence("first", F.lit(last_day))).alias("day"),
    )
    held = before.select("account_id", "pair").union(bought.select("account_id", "pair")).distinct()
    by_day = Window.partitionBy("account_id", "pair").orderBy("day")
    no_money = F.lit(0).cast(MONEY)
    positions = (
        held.join(F.broadcast(calendar), "pair")
        .join(bought, ["account_id", "pair", "day"], "left")
        .join(before, ["account_id", "pair"], "left")
        .join(F.broadcast(_closing_prices(lake, last_day)), ["pair", "day"], "left")
        .withColumn(
            "quantity",
            (
                F.coalesce("start_quantity", F.lit(0))
                + F.sum(F.coalesce("change", F.lit(0))).over(by_day)
            ).cast("decimal(18,8)"),
        )
        .withColumn("value", (F.col("quantity") * F.col("close")).cast(MONEY))
        .withColumn("net_cost", F.coalesce("net_cost", no_money))
        .withColumn(
            "profit",
            (
                F.col("value")
                - F.coalesce(F.lag("value").over(by_day), "start_value", no_money)
                - F.col("net_cost")
            ).cast(MONEY),
        )
        # An Account that sold everything has a last row on that day, for its profit.
        .where("quantity != 0 OR change IS NOT NULL")
    )
    by_first = {}
    for pair, first in first_days.items():
        by_first.setdefault(first, []).append(pair)
    where = " OR ".join(f"(day >= '{d}' AND pair IN ({sql_list(p)}))" for d, p in by_first.items())
    lake.replace("gold.positions", positions, where)


def _first_days(lake: Lakehouse, batch_id: str) -> dict[str, str]:
    """For each Trading pair, the first day this batch can change."""
    first = {}
    for day, pairs in market.pairs_by_day(lake, batch_id).items():
        for pair in pairs:
            first[pair] = min(day, first.get(pair, day))
    touched = orders.touched_by(lake, batch_id).groupBy("pair").agg(F.min("placed_date"))
    for pair, day in touched.collect():
        first[pair] = min(str(day), first.get(pair, str(day)))
    return first


def _closing_prices(lake: Lakehouse, last_day) -> DataFrame:
    """Each day's last price per pair. A day without trades takes the most recent earlier one."""
    traded = (
        lake.table("silver.trade_minutes")
        .groupBy("pair", F.col("trade_date").alias("day"))
        .agg(F.max("last_trade")["price"].alias("price"))
    )
    days = traded.groupBy("pair").agg(
        F.explode(F.sequence(F.min("day"), F.lit(last_day))).alias("day")
    )
    so_far = Window.partitionBy("pair").orderBy("day")
    return days.join(traded, ["pair", "day"], "left").select(
        "pair", "day", F.last("price", ignorenulls=True).over(so_far).alias("close")
    )


def check(lake: Lakehouse) -> dict:
    """Facts for the checker that hold whatever the market prices were."""
    positions = lake.table("gold.positions")
    last_day = positions.agg(F.max("day")).first()[0]
    totals = positions.agg(
        F.count("*").alias("rows"),
        F.countDistinct("day").alias("days"),
        F.count_if(F.expr("quantity < 0")).alias("negative"),
        F.count_if(F.expr("value IS NULL")).alias("without_a_price"),
        F.sum("profit").alias("profit"),
        F.sum("net_cost").alias("net_cost"),
        F.sum(F.when(F.col("day") == F.lit(last_day), F.col("value"))).alias("final_value"),
    ).first()
    return {
        k: str(v) if k in ("profit", "net_cost", "final_value") else v
        for k, v in totals.asDict().items()
    }
