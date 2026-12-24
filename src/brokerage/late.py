"""What the tables say about the late day, taken before and after its files arrive."""

from datetime import date

from pyspark.sql import functions as F

from brokerage.lakehouse import Lakehouse


def snapshot(lake: Lakehouse, pair: str, day: date) -> dict:
    here = F.col("pair") == pair
    bars = lake.table("gold.minute_bars").where(here & (F.col("trade_date") == F.lit(day)))
    fills = lake.table("silver.fills").where(here & (F.to_date("placed_at") == F.lit(day)))
    positions = lake.table("gold.positions").where(here & (F.col("day") == F.lit(day)))
    breaks = lake.table("gold.breaks").where("closed_by IS NULL").where(F.col("day") == F.lit(day))
    slippage = F.avg(F.abs("slippage_bps")).cast("decimal(18,2)")
    value = positions.agg(F.sum("value").alias("value"), F.max("close").alias("close")).first()
    return {
        "minute_bars": bars.count(),
        "orders_filled_that_day": fills.where(F.col("fill_date") == F.lit(day)).count(),
        "average_slippage_bps": str(fills.agg(slippage).first()[0]),
        "closing_price": str(value.close),
        "positions_value": str(value.value),
        "open_breaks": breaks.count(),
    }
