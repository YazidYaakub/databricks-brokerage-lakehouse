"""The brokerage's books, and their daily comparison with the bank statement.

Amounts are signed: a debit is positive and a credit negative, so every movement adds up to
zero. A deposit debits `bank` and credits `customers`; a bought Fill debits `customers` and
credits `market`. Withdrawals and sales are the other way round.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from brokerage import scope
from brokerage.lakehouse import MONEY, Lakehouse

ENTRY = """
    entry_id STRING, movement_id STRING, kind STRING, book STRING, account_id STRING,
    direction STRING, amount STRING, booked_at_us BIGINT
"""
LINE = "line_id STRING, reference STRING, amount STRING, statement_date STRING"


def process_ledger(lake: Lakehouse, batch_id: str) -> None:
    _load_cash_entries(lake, batch_id)
    _load_statement_lines(lake, batch_id)
    _book_fills(lake, batch_id)
    _find_breaks(lake, batch_id)


def _load_cash_entries(lake: Lakehouse, batch_id: str) -> None:
    e = F.col("e")
    amount = e["amount"].try_cast(MONEY)
    missing = F.lit(False)
    for column in ("entry_id", "movement_id", "account_id", "booked_at_us"):
        missing |= e[column].isNull()
    parsed = (
        lake.landed("ledger_entries", batch_id)
        .withColumn("e", F.from_json("value", ENTRY))
        .select(
            "value",
            "source_file",
            "batch_id",
            "e.entry_id",
            "e.movement_id",
            "e.kind",
            "e.book",
            "e.account_id",
            F.when(e["direction"] == "DEBIT", amount).otherwise(-amount).alias("amount"),
            F.timestamp_micros(e["booked_at_us"]).alias("booked_at"),
            F.when(
                missing
                | ~F.coalesce(e["kind"].isin("deposit", "withdrawal"), F.lit(False))
                | ~F.coalesce(e["book"].isin("bank", "customers"), F.lit(False))
                | ~F.coalesce(e["direction"].isin("DEBIT", "CREDIT"), F.lit(False))
                | ~F.coalesce(amount > 0, F.lit(False)),
                "malformed",
            ).alias("reason"),
        )
    )
    # Both sides of a movement arrive in the same file. If they do not cancel, neither is booked.
    entries = parsed.where("reason IS NULL").dropDuplicates(["entry_id"])
    movement = Window.partitionBy("movement_id")
    entries = entries.withColumn(
        "reason", F.when(F.sum("amount").over(movement) != 0, "unbalanced")
    )
    lake.quarantine(
        "ledger_entries",
        batch_id,
        parsed.where("reason IS NOT NULL").unionByName(entries.where("reason IS NOT NULL")),
    )
    entries.where("reason IS NULL").withColumns(
        {"booked_date": F.to_date("booked_at"), "pair": F.lit(None).cast("string")}
    ).createOrReplaceTempView("new_ledger_entries")
    columns = ", ".join(lake.table("silver.ledger").columns)
    lake.spark.sql(f"""
        MERGE INTO {lake.name("silver.ledger")} t
        USING new_ledger_entries s ON t.kind != 'fill' AND t.entry_id = s.entry_id
        WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({columns})
    """)


def _load_statement_lines(lake: Lakehouse, batch_id: str) -> None:
    line = F.col("line")
    parsed = (
        lake.landed("statement_lines", batch_id)
        .withColumn("line", F.from_json("value", LINE))
        .select(
            "value",
            "source_file",
            "batch_id",
            "line.line_id",
            "line.reference",
            line["amount"].try_cast(MONEY).alias("amount"),
            line["statement_date"].try_cast("date").alias("statement_date"),
        )
        .withColumn(
            "reason",
            F.when(
                F.col("line_id").isNull()
                | F.col("reference").isNull()
                | F.col("amount").isNull()
                | F.col("statement_date").isNull(),
                "malformed",
            ),
        )
    )
    lake.quarantine("statement_lines", batch_id, parsed.where("reason IS NOT NULL"))
    parsed.where("reason IS NULL").dropDuplicates(["line_id"]).createOrReplaceTempView(
        "new_statement_lines"
    )
    columns = "line_id, reference, amount, statement_date, batch_id"
    lake.spark.sql(f"""
        MERGE INTO {lake.name("silver.statement_lines")} t
        USING new_statement_lines s ON t.line_id = s.line_id
        WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({columns})
    """)


def _book_fills(lake: Lakehouse, batch_id: str) -> None:
    """Write both sides of every Fill this batch can have changed. A corrected Fill replaces
    its entries; real books would add reversing entries instead."""
    first_days = scope.first_days(lake, batch_id)
    if not first_days:
        return
    where = scope.since(first_days, "booked_date")
    cost = (F.col("quantity") * F.col("price")).cast(MONEY)
    paid = F.when(F.col("side") == "BUY", cost).otherwise(-cost)
    sides = F.explode(
        F.array(
            F.struct(F.lit("customers").alias("book"), paid.alias("amount")),
            F.struct(F.lit("market").alias("book"), (-paid).alias("amount")),
        )
    )
    entries = (
        lake.table("silver.fills")
        .withColumn("booked_date", F.col("fill_date"))
        .where(where)
        .select("*", sides.alias("entry"))
        .select(
            F.concat_ws("-", "order_id", "entry.book").alias("entry_id"),
            F.col("order_id").alias("movement_id"),
            F.lit("fill").alias("kind"),
            "entry.book",
            "account_id",
            "pair",
            "entry.amount",
            F.col("filled_at").alias("booked_at"),
            "booked_date",
        )
    )
    lake.replace("silver.ledger", entries, f"kind = 'fill' AND ({where})")


def _find_breaks(lake: Lakehouse, batch_id: str) -> None:
    """Match the bank's lines with the Ledger by payment reference.

    Only references in this batch, and those with an open Break, can have a different answer
    than before. A Break that is no longer found is closed, not deleted.
    """
    ledger = lake.table("silver.ledger").where("book = 'bank'")
    lines = lake.table("silver.statement_lines")
    references = (
        _landed_references(lake, "ledger_entries", ENTRY, "movement_id", batch_id)
        .union(_landed_references(lake, "statement_lines", LINE, "reference", batch_id))
        .union(lake.table("gold.breaks").where("closed_by IS NULL").select("reference"))
        .distinct()
    )
    booked = ledger.groupBy(F.col("movement_id").alias("reference")).agg(
        F.sum("amount").alias("ledger_amount"), F.min("booked_date").alias("booked_date")
    )
    stated = lines.groupBy("reference").agg(
        F.sum("amount").cast(MONEY).alias("bank_amount"),
        F.min("statement_date").alias("statement_date"),
        F.count("*").alias("lines"),
    )
    ledger_amount, bank_amount = F.col("ledger_amount"), F.col("bank_amount")
    (
        references.join(booked, "reference", "left")
        .join(stated, "reference", "left")
        .select(
            "reference",
            F.coalesce("booked_date", "statement_date").alias("day"),
            F.when(ledger_amount.isNull() & bank_amount.isNull(), None)
            .when(bank_amount.isNull(), "missing_from_bank")
            .when(ledger_amount.isNull(), "missing_from_ledger")
            .when(F.col("lines") > 1, "duplicate_statement_line")
            .when(ledger_amount != bank_amount, "amount_differs")
            .alias("type"),
            ledger_amount.cast(MONEY).alias("ledger_amount"),
            "bank_amount",
            (F.coalesce(bank_amount, F.lit(0)) - F.coalesce(ledger_amount, F.lit(0)))
            .cast(MONEY)
            .alias("difference"),
        )
        .where("type IS NOT NULL")
        .createOrReplaceTempView("found_breaks")
    )
    lake.spark.sql(f"""
        MERGE INTO {lake.name("gold.breaks")} t
        USING found_breaks s ON t.reference = s.reference AND t.type = s.type
        WHEN MATCHED THEN UPDATE SET
            day = s.day, ledger_amount = s.ledger_amount, bank_amount = s.bank_amount,
            difference = s.difference, closed_by = NULL
        WHEN NOT MATCHED THEN INSERT
            (day, reference, type, ledger_amount, bank_amount, difference, opened_by, closed_by)
            VALUES (s.day, s.reference, s.type, s.ledger_amount, s.bank_amount, s.difference,
                    '{batch_id}', NULL)
        WHEN NOT MATCHED BY SOURCE AND t.closed_by IS NULL
            THEN UPDATE SET closed_by = '{batch_id}'
    """)


def _landed_references(lake, source: str, schema: str, field: str, batch_id: str) -> DataFrame:
    record = F.from_json("value", schema)
    return (
        lake.landed(source, batch_id)
        .select(record[field].alias("reference"))
        .where("reference IS NOT NULL")
    )


def check(lake: Lakehouse) -> dict:
    """Facts for the checker. The totals must agree exactly, whatever the market prices were."""
    ledger = lake.table("silver.ledger")
    books = ledger.groupBy("book").agg(F.sum("amount").alias("total")).collect()
    unbalanced = ledger.groupBy("movement_id").agg(F.sum("amount").alias("total"))
    fills = lake.table("silver.fills").select(F.col("order_id").alias("movement_id"), "fill_date")
    booked = ledger.where("kind = 'fill'").select(
        "movement_id", F.col("booked_date").alias("fill_date"), "book"
    )
    expected = fills.crossJoin(
        lake.spark.createDataFrame([("customers",), ("market",)], "book STRING")
    )
    misbooked = expected.exceptAll(booked).count() + booked.exceptAll(expected).count()
    breaks = lake.table("gold.breaks")
    open_breaks = breaks.where("closed_by IS NULL")
    return {
        "books": {r.book: str(r.total) for r in books},
        "unbalanced_movements": unbalanced.where("total != 0").count(),
        "misbooked_fill_entries": misbooked,
        "statement_total": str(_total(lake.table("silver.statement_lines"), "amount")),
        "open_break_total": str(_total(open_breaks, "difference")),
        "open_breaks": open_breaks.count(),
        "closed_breaks": breaks.where("closed_by IS NOT NULL").count(),
    }


def _total(rows: DataFrame, column: str):
    return rows.agg(F.coalesce(F.sum(column), F.lit(0))).first()[0]
