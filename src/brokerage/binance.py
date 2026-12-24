"""Binance's public daily trade files: download, verify, land."""

import hashlib
import io
import shutil
import urllib.request
import zipfile
from datetime import date
from pathlib import Path

PUBLIC_URL = "https://data.binance.vision/data/spot/daily/trades"


class ChecksumMismatch(Exception):
    pass


def file_name(pair: str, day: date) -> str:
    return f"{pair}-trades-{day}"


def land(base_url: str, pair: str, day: date, folder: Path) -> dict:
    """Put one day's Market trades in the Landing area, if the file matches its checksum."""
    name = file_name(pair, day)
    url = f"{base_url}/{pair}/{name}.zip"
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
