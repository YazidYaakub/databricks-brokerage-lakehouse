"""Rebuilds the recorded Run's input files, checks them against its results, and packs them.

The "Publish the dataset" workflow runs this and attaches the packs to a GitHub Release.
"""

import argparse
import hashlib
import io
import json
import tarfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

from brokerage import binance, synthetic

# The order matters: the generator picks pairs by position. Same as `pairs` in infra/variables.tf.
PAIRS = [
    *("BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "BNBUSDT"),
    *("DOGEUSDT", "ADAUSDT", "AVAXUSDT", "LINKUSDT", "SUIUSDT"),
]
NOTICE = b"""Market data from Binance's public data: https://github.com/binance/binance-public-data
Licence: CC BY-NC-SA 4.0, https://creativecommons.org/licenses/by-nc-sa/4.0/
The zip files are unchanged; they were only packed together. Not affiliated with Binance.
"""


def add(tar: tarfile.TarFile, name: str, data: bytes) -> None:
    info = tarfile.TarInfo(name)
    info.size = len(data)
    tar.addfile(info, io.BytesIO(data))


def download(file: str) -> tuple[str, bytes]:
    """One daily zip, checked against the checksum Binance publishes."""
    url = f"{binance.PUBLIC_URL}/{file}.zip"
    name = url.rsplit("/", 1)[-1]
    data = binance._read(url)
    if hashlib.sha256(data).hexdigest() != binance._read(f"{url}.CHECKSUM").decode().split()[0]:
        raise binance.ChecksumMismatch(name)
    return name, data


def pack_binance(out: Path, files: list[str], recorded: dict[str, str] | None = None) -> None:
    with tarfile.open(out, "w") as tar, ThreadPoolExecutor(4) as pool:
        add(tar, "LICENCE.txt", NOTICE)
        for name, data in pool.map(download, files):
            if recorded and hashlib.sha256(data).hexdigest() != recorded[name]:
                raise SystemExit(f"{name} is not the file the recorded Run used")
            add(tar, name, data)
    print(f"{out.name}: {len(files)} files, {out.stat().st_size / 1e6:.0f} MB", flush=True)


def pack_brokerage(out: Path, days: list[date], late_day: date, rows: dict[str, int]) -> None:
    folder = out.parent / "brokerage"
    synthetic.simulate(days, PAIRS, synthetic.FULL, late_day=late_day).write(folder)
    lines = Counter()
    for path in folder.glob("sources/*/*.jsonl"):
        with path.open() as f:
            lines[path.parent.name] += sum(1 for _ in f)
    for source, count in lines.items():
        expected = rows[f"bronze.{source}"]
        if count != expected:
            raise SystemExit(f"{source}: {count} records, the recorded Run had {expected}")
    with tarfile.open(out, "w:gz") as tar:
        tar.add(folder, "brokerage")
    print(f"{out.name}: {dict(lines)}, {out.stat().st_size / 1e6:.0f} MB", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("out/dataset"))
    parser.add_argument("--pairs", nargs="*", default=PAIRS, help="which pairs' trades to pack")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    run = json.loads(Path("results/run.json").read_text())
    month = json.loads(Path("infra/full-month.tfvars.json").read_text())
    days = [date.fromisoformat(d) for d in month["days"]]
    recorded = {f["file"]: f["actual_sha256"] for f in run["files"]}

    late_day = date.fromisoformat(month["late"]["day"])
    pack_brokerage(args.out / "brokerage-synthetic.tar.gz", days, late_day, run["rows"])
    bars = [binance.bars_file(p, d) for p in args.pairs for d in days]
    pack_binance(args.out / "binance-minute-bars.tar", bars)
    for pair in args.pairs:
        trades = [binance.trades_file(pair, d) for d in days]
        pack_binance(args.out / f"binance-trades-{pair}.tar", trades, recorded)


if __name__ == "__main__":
    main()
