"""Market trades: Bronze to Silver, then Minute bars."""

import re
from collections import defaultdict

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from brokerage.lakehouse import Lakehouse, sql_list

FILE_NAME = r"([A-Z0-9]+)-trades-(\d{4}-\d{2}-\d{2})"


def process_market_trades(lake: Lakehouse, batch_id: str) -> None:
    landed = lake.landed("market_trades", batch_id)
    by_day = pairs_by_day(lake, batch_id)
    if not by_day:
        return
    days, pairs = sql_list(by_day), sql_list(p for ps in by_day.values() for p in ps)

    parsed = _parse(landed)
    lake.quarantine("market_trades", batch_id, parsed.where("reason IS NOT NULL"))

    parsed.where("reason IS NULL").dropDuplicates(["pair", "trade_id"]).createOrReplaceTempView(
        "new_market_trades"
    )
    # The dates are written out so that only their partitions are read.
    lake.spark.sql(f"""
        MERGE INTO {lake.name("silver.market_trades")} t
        USING new_market_trades s
        ON t.trade_date IN ({days}) AND t.trade_date = s.trade_date
           AND t.pair = s.pair AND t.trade_id = s.trade_id
        WHEN NOT MATCHED THEN INSERT
            (pair, trade_id, price, quantity, traded_at, trade_date, buyer_is_maker, batch_id)
            VALUES (s.pair, s.trade_id, s.price, s.quantity, s.traded_at, s.trade_date,
                    s.buyer_is_maker, s.batch_id)
    """)

    where = f"trade_date IN ({days}) AND pair IN ({pairs})"
    lake.replace(
        "silver.trade_minutes", _minutes(lake.table("silver.market_trades").where(where)), where
    )
    bars = lake.table("silver.trade_minutes").where(where)
    lake.replace(
        "gold.minute_bars",
        bars.withColumns({"open": F.col("first_trade.price"), "close": F.col("last_trade.price")}),
        where,
    )


def pairs_by_day(lake: Lakehouse, batch_id: str) -> dict[str, list[str]]:
    """Which days and Trading pairs a batch brought Market trades for, from its file names."""
    files = lake.landed("market_trades", batch_id).select("source_file").distinct().collect()
    by_day = defaultdict(list)
    for f in files:
        pair, day = re.search(FILE_NAME, f.source_file).groups()
        by_day[day].append(pair)
    return dict(by_day)


def _parse(landed: DataFrame) -> DataFrame:
    """Binance's columns: id, price, quantity, quote quantity, time in microseconds,
    buyer is maker, best match. There is no header."""
    f = F.split("value", ",")
    return (
        landed.withColumns(
            {
                "pair": F.regexp_extract("source_file", FILE_NAME, 1),
                "file_date": F.regexp_extract("source_file", FILE_NAME, 2).cast("date"),
                "trade_id": F.get(f, F.lit(0)).try_cast("bigint"),
                "price": F.get(f, F.lit(1)).try_cast("decimal(18,8)"),
                "quantity": F.get(f, F.lit(2)).try_cast("decimal(18,8)"),
                "traded_at": F.timestamp_micros(F.get(f, F.lit(4)).try_cast("bigint")),
                "buyer_is_maker": F.get(f, F.lit(5)).try_cast("boolean"),
            }
        )
        .withColumn("trade_date", F.to_date("traded_at"))
        .withColumn(
            "reason",
            F.when(
                (F.size(f) != 7)
                | F.col("trade_id").isNull()
                | F.col("price").isNull()
                | F.col("quantity").isNull()
                | F.col("traded_at").isNull()
                | F.col("buyer_is_maker").isNull(),
                "malformed",
            )
            .when((F.col("price") <= 0) | (F.col("quantity") <= 0), "not_positive")
            .when(F.col("trade_date") != F.col("file_date"), "outside_file_day"),
        )
    )


def _minutes(trades: DataFrame) -> DataFrame:
    trade = F.struct("traded_at", "trade_id", "price")
    return trades.groupBy(
        "pair", "trade_date", F.date_trunc("minute", "traded_at").alias("minute")
    ).agg(
        F.min(trade).alias("first_trade"),
        F.max(trade).alias("last_trade"),
        F.max("price").alias("high"),
        F.min("price").alias("low"),
        F.sum("quantity").alias("quantity"),
        F.count("*").alias("trades"),
    )


def compare_with_binance(lake: Lakehouse) -> dict:
    """Compare every Minute bar with the one Binance published for the same minute."""
    prices = ("open", "high", "low", "close")
    f = F.split("value", ",")
    theirs = (
        lake.spark.read.text(str(lake.files / "reference" / "bars"))
        .select(
            F.regexp_extract("_metadata.file_path", r"([A-Z0-9]+)-1m-", 1).alias("pair"),
            F.timestamp_micros(f[0].cast("bigint")).alias("minute"),
            *[f[i].cast("decimal(18,8)").alias(c) for i, c in enumerate(prices, 1)],
            f[5].cast("decimal(28,8)").alias("quantity"),
            f[8].cast("bigint").alias("trades"),
        )
        .where("trades > 0")
        .alias("theirs")
    )
    ours = lake.table("gold.minute_bars").alias("ours")
    same = F.lit(True)
    for c in (*prices, "quantity", "trades"):
        same &= F.col(f"ours.{c}").eqNullSafe(F.col(f"theirs.{c}"))
    row = (
        ours.join(theirs, ["pair", "minute"], "full")
        .agg(F.count("*").alias("compared"), F.count_if(~same).alias("different"))
        .first()
    )
    return {"compared": row.compared, "different": row.different}
