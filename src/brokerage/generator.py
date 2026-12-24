"""Made-up data. The same seed always gives the same files."""

import hashlib
import random
import zipfile
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from brokerage.binance import bars_file, trades_file

MINUTE = 60_000_000  # microseconds, like Binance's times
DAY = 24 * 60 * MINUTE

# Roughly what each pair cost at the start of November 2026.
START_PRICES = {
    "BTCUSDT": Decimal("77500"),
    "ETHUSDT": Decimal("2250"),
    "SOLUSDT": Decimal("95"),
    "XRPUSDT": Decimal("1.25"),
    "BNBUSDT": Decimal("700"),
    "DOGEUSDT": Decimal("0.075"),
    "ADAUSDT": Decimal("0.19"),
    "AVAXUSDT": Decimal("8.6"),
    "LINKUSDT": Decimal("11.7"),
    "SUIUSDT": Decimal("0.9"),
}


def market_trades(pair: str, day: date, count: int, seed: int = 1) -> list[tuple]:
    """(id, price, quantity, time in microseconds) in the order Binance would list them."""
    rng = random.Random(f"{seed}-{pair}-{day}")
    start = midnight(day)
    times = sorted(rng.randrange(DAY) for _ in range(count))
    first_id = day.toordinal() * count  # no gaps between days, like Binance
    tick = START_PRICES[pair] / 10_000
    price = START_PRICES[pair]
    trades = []
    for i, t in enumerate(times):
        price = max(tick, price + tick * rng.randint(-5, 5))
        quantity = Decimal(rng.randint(1, 500_000)) / 100
        trades.append((first_id + i, price, quantity, start + t))
    return trades


def write_binance_file(
    root: Path, pair: str, day: date, trades: list[tuple], extra_lines: tuple[str, ...] = ()
) -> None:
    """Write trades the way Binance publishes them, along with its one-minute bars."""
    lines = [f"{i},{p:.8f},{q:.8f},{p * q:.8f},{t},True,True" for i, p, q, t in trades]
    _write_zip(root, trades_file(pair, day), [*lines, *extra_lines])

    first = midnight(day)
    bars = minute_bars(trades)
    last_price = trades[0][1]
    lines = []
    for start in range(first, first + DAY, MINUTE):
        # Binance lists quiet minutes too, with no quantity.
        o, h, lo, c, q, n = bars.get(start, (*[last_price] * 4, Decimal(0), 0))
        last_price = c
        lines.append(
            f"{start},{o:.8f},{h:.8f},{lo:.8f},{c:.8f},{q:.8f},{start + MINUTE - 1},0,{n},0,0,0"
        )
    _write_zip(root, bars_file(pair, day), lines)


def minute_bars(trades: list[tuple]) -> dict[int, tuple]:
    """Minute start -> open, high, low, close, quantity, count. Plain Python, to check Spark."""
    bars = {}
    for _, price, quantity, at in trades:
        start = at // MINUTE * MINUTE
        o, h, lo, _, q, n = bars.get(start, (price, price, price, price, Decimal(0), 0))
        bars[start] = (o, max(h, price), min(lo, price), price, q + quantity, n + 1)
    return bars


def _write_zip(root: Path, file: str, lines: list[str]) -> None:
    path = root / f"{file}.zip"
    name = path.stem
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(f"{name}.csv", "\n".join(lines) + "\n")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    path.with_name(f"{name}.zip.CHECKSUM").write_text(f"{digest}  {name}.zip\n")


def midnight(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp()) * 1_000_000


def days_from(start: date, count: int) -> list[date]:
    return [start + timedelta(days=i) for i in range(count)]
