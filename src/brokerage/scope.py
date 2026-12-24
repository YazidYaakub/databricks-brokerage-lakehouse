"""Which days a batch can change. Worked out from what the batch brought, not from what the
tables look like, so that a batch that failed halfway can simply be run again."""

from pyspark.sql import functions as F

from brokerage import market, orders
from brokerage.lakehouse import Lakehouse, sql_list


def first_days(lake: Lakehouse, batch_id: str) -> dict[str, str]:
    """For each Trading pair, the first day this batch can change."""
    first = {}
    for day, pairs in market.pairs_by_day(lake, batch_id).items():
        for pair in pairs:
            first[pair] = min(day, first.get(pair, day))
    touched = orders.touched_by(lake, batch_id).groupBy("pair").agg(F.min("placed_date"))
    for pair, day in touched.collect():
        first[pair] = min(str(day), first.get(pair, str(day)))
    return first


def since(first: dict[str, str], day_column: str) -> str:
    """A SQL condition for those Trading pairs from their first day on."""
    pairs = {}
    for pair, day in first.items():
        pairs.setdefault(day, []).append(pair)
    return " OR ".join(
        f"({day_column} >= '{day}' AND pair IN ({sql_list(ps)}))"
        for day, ps in sorted(pairs.items())
    )
