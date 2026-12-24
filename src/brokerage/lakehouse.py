"""Where the tables, the Landing area and the stream checkpoints live."""

from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Wide enough for any total here, with room to subtract without Spark rounding the result.
MONEY = "decimal(28,8)"

BRONZE = """
    value STRING, source_file STRING, batch_id STRING, loaded_at TIMESTAMP
"""

SOURCES = (
    "market_trades",
    "account_changes",
    "client_orders",
    "ledger_entries",
    "statement_lines",
)

# table -> (columns, partition column)
TABLES = {
    "bronze.market_trades": (BRONZE, "batch_id"),
    "bronze.account_changes": (BRONZE, "batch_id"),
    "bronze.client_orders": (BRONZE, "batch_id"),
    "bronze.ledger_entries": (BRONZE, "batch_id"),
    "bronze.statement_lines": (BRONZE, "batch_id"),
    "silver.market_trades": (
        """
        pair STRING, trade_id BIGINT, price DECIMAL(18,8), quantity DECIMAL(18,8),
        traded_at TIMESTAMP, trade_date DATE, buyer_is_maker BOOLEAN, batch_id STRING
        """,
        "trade_date",
    ),
    # One row per Trading pair and minute, with its first and last Market trade.
    "silver.trade_minutes": (
        """
        pair STRING, minute TIMESTAMP, trade_date DATE,
        first_trade STRUCT<traded_at: TIMESTAMP, trade_id: BIGINT, price: DECIMAL(18,8)>,
        last_trade STRUCT<traded_at: TIMESTAMP, trade_id: BIGINT, price: DECIMAL(18,8)>,
        high DECIMAL(18,8), low DECIMAL(18,8), quantity DECIMAL(28,8), trades BIGINT
        """,
        None,
    ),
    # The latest state of every Account, deleted ones included.
    "silver.accounts": (
        """
        account_id STRING, name STRING, country STRING, tier STRING, deleted BOOLEAN,
        changed_at TIMESTAMP, sequence BIGINT
        """,
        None,
    ),
    # One row per change. A deleted row says from when the Account no longer exists.
    "silver.account_history": (
        """
        account_id STRING, name STRING, country STRING, tier STRING, deleted BOOLEAN,
        sequence BIGINT, valid_from TIMESTAMP, valid_to TIMESTAMP
        """,
        None,
    ),
    # `rejected` says why an order was not accepted. It can change when Account changes arrive.
    "silver.client_orders": (
        """
        order_id STRING, account_id STRING, pair STRING, side STRING, quantity DECIMAL(18,8),
        placed_at TIMESTAMP, placed_date DATE, rejected STRING,
        value STRING, source_file STRING, batch_id STRING
        """,
        None,
    ),
    "silver.fills": (
        """
        order_id STRING, account_id STRING, pair STRING, side STRING, quantity DECIMAL(18,8),
        placed_at TIMESTAMP, trade_id BIGINT, price DECIMAL(18,8), filled_at TIMESTAMP,
        fill_date DATE, reference_trade_id BIGINT, reference_price DECIMAL(18,8),
        reference_at TIMESTAMP, slippage_bps DECIMAL(18,4)
        """,
        None,
    ),
    # A debit is positive, a credit negative. `pair` is empty for deposits and withdrawals.
    "silver.ledger": (
        """
        entry_id STRING, movement_id STRING, kind STRING, book STRING, account_id STRING,
        pair STRING, amount DECIMAL(28,8), booked_at TIMESTAMP, booked_date DATE
        """,
        "booked_date",
    ),
    "silver.statement_lines": (
        """
        line_id STRING, reference STRING, amount DECIMAL(28,8), statement_date DATE,
        batch_id STRING
        """,
        None,
    ),
    "silver.quarantine": (
        "source STRING, reason STRING, value STRING, source_file STRING, batch_id STRING",
        None,
    ),
    "gold.minute_bars": (
        """
        pair STRING, minute TIMESTAMP, trade_date DATE, open DECIMAL(18,8), high DECIMAL(18,8),
        low DECIMAL(18,8), close DECIMAL(18,8), quantity DECIMAL(28,8), trades BIGINT
        """,
        None,
    ),
    # `profit` is the change in value since the day before, minus the net cost of the day's
    # buys and sells.
    "gold.positions": (
        """
        account_id STRING, pair STRING, day DATE, quantity DECIMAL(18,8), close DECIMAL(18,8),
        value DECIMAL(28,8), net_cost DECIMAL(28,8), profit DECIMAL(28,8)
        """,
        "day",
    ),
    # `opened_by` and `closed_by` are the batches that found the Break and resolved it.
    "gold.breaks": (
        """
        day DATE, reference STRING, type STRING, ledger_amount DECIMAL(28,8),
        bank_amount DECIMAL(28,8), difference DECIMAL(28,8), opened_by STRING, closed_by STRING
        """,
        None,
    ),
}


# Gold tables that only pick columns from Silver, so there is nothing to keep in step.
VIEWS = {
    "gold.slippage": """
        SELECT order_id, account_id, pair, side, quantity, placed_at, filled_at, fill_date,
               price, reference_price, slippage_bps
        FROM {silver}.fills
    """,
}


@dataclass(frozen=True)
class Lakehouse:
    spark: SparkSession
    catalog: str
    files: Path  # holds landing/ and checkpoints/; a Unity Catalog volume on Databricks
    prefix: str = ""  # goes before the schema names, so tests do not share tables
    auto_loader: bool = False  # only exists on Databricks

    def name(self, table: str) -> str:
        return f"{self.catalog}.{self.prefix}{table}"

    def table(self, table: str) -> DataFrame:
        return self.spark.table(self.name(table))

    def landing(self, source: str) -> Path:
        return self.files / "landing" / source

    def landed(self, source: str, batch_id: str) -> DataFrame:
        """One batch's records in Bronze."""
        return self.table(f"bronze.{source}").where(F.col("batch_id") == batch_id)

    def create_tables(self) -> None:
        for source in SOURCES:
            self.landing(source).mkdir(parents=True, exist_ok=True)
        for layer in ("bronze", "silver", "gold"):
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.catalog}.{self.prefix}{layer}")
        for table, (columns, partition) in TABLES.items():
            partitioned = f"PARTITIONED BY ({partition})" if partition else ""
            self.spark.sql(
                f"CREATE TABLE IF NOT EXISTS {self.name(table)} ({columns}) "
                f"USING DELTA {partitioned}"
            )
        for view, query in VIEWS.items():
            query = query.format(silver=f"{self.catalog}.{self.prefix}silver")
            self.spark.sql(f"CREATE OR REPLACE VIEW {self.name(view)} AS {query}")

    def replace(self, table: str, rows: DataFrame, where: str) -> None:
        """Swap the rows matching `where` for new ones in one step, so a rerun changes nothing."""
        (
            rows.select(self.table(table).columns)
            .write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", where)
            .saveAsTable(self.name(table))
        )

    def quarantine(self, source: str, batch_id: str, rejected: DataFrame) -> None:
        self.replace(
            "silver.quarantine",
            rejected.withColumn("source", F.lit(source)),
            f"source = '{source}' AND batch_id = '{batch_id}'",
        )


def sql_list(values) -> str:
    """Values as a SQL list. They come from file names and dates, never from free text."""
    return ", ".join(f"'{v}'" for v in sorted({str(v) for v in values}))
