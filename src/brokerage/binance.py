"""Binance's public daily files: download, verify, unpack."""

import hashlib
import io
import shutil
import urllib.request
import zipfile
from datetime import date
from pathlib import Path

PUBLIC_URL = "https://data.binance.vision/data/spot/daily"


class ChecksumMismatch(Exception):
    pass


def trades_file(pair: str, day: date) -> str:
    return f"trades/{pair}/{pair}-trades-{day}"


def bars_file(pair: str, day: date) -> str:
    """Binance's own one-minute bars, used only to check ours."""
    return f"klines/{pair}/1m/{pair}-1m-{day}"


def fetch(base_url: str, file: str, folder: Path) -> dict:
    """Unpack one daily file into a folder, if it matches its published checksum."""
    name = file.rsplit("/", 1)[-1]
    url = f"{base_url}/{file}.zip"
    data = _read(url)
    published = _read(f"{url}.CHECKSUM").decode().split()[0]
    actual = hashlib.sha256(data).hexdigest()
    if actual != published:
        raise ChecksumMismatch(f"{name}.zip: published {published}, downloaded {actual}")

    folder.mkdir(parents=True, exist_ok=True)
    # Spark ignores names starting with an underscore, so a half-written file is never read.
    part = folder / f"_{name}.part"
    with zipfile.ZipFile(io.BytesIO(data)) as z, z.open(f"{name}.csv") as src:
        with part.open("wb") as dst:
            shutil.copyfileobj(src, dst, 8 * 1024 * 1024)
    part.rename(folder / f"{name}.csv")
    return {
        "file": f"{name}.zip",
        "bytes": len(data),
        "published_sha256": published,
        "actual_sha256": actual,
    }


def _read(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=120) as r:
        return r.read()
