"""Made-up data. The same seed always gives the same files."""

import hashlib
import random
import zipfile
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from brokerage.binance import file_name

START_PRICES = {"BTCUSDT": Decimal("60000"), "DOGEUSDT": Decimal("0.075")}


def market_trades(pair: str, day: date, count: int, seed: int = 1) -> list[tuple]:
    """(id, price, quantity, time in microseconds) in the order Binance would list them."""
    rng = random.Random(f"{seed}-{pair}-{day}")
    midnight = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp()) * 1_000_000
    times = sorted(rng.randrange(86_400_000_000) for _ in range(count))
    first_id = day.toordinal() * 1_000_000
    tick = START_PRICES[pair] / 10_000
    price = START_PRICES[pair]
    trades = []
    for i, t in enumerate(times):
        price = max(tick, price + tick * rng.randint(-5, 5))
        quantity = Decimal(rng.randint(1, 500_000)) / 100
        trades.append((first_id + i, price, quantity, midnight + t))
    return trades


def write_binance_file(
    root: Path, pair: str, day: date, trades: list[tuple], extra_lines: tuple[str, ...] = ()
) -> None:
    """Write trades the way Binance publishes them: a zip with one CSV, and its checksum."""
    name = file_name(pair, day)
    lines = [f"{i},{p:.8f},{q:.8f},{p * q:.8f},{t},True,True" for i, p, q, t in trades]
    folder = root / pair
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{name}.zip"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(f"{name}.csv", "\n".join([*lines, *extra_lines]) + "\n")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    path.with_name(f"{name}.zip.CHECKSUM").write_text(f"{digest}  {name}.zip\n")


def days_from(start: date, count: int) -> list[date]:
    return [start + timedelta(days=i) for i in range(count)]
