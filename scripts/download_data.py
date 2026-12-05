"""Download NYC TLC yellow taxi months listed in config (public dataset).

Source documentation: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
    python scripts/download_data.py
"""
from __future__ import annotations

import urllib.request
from pathlib import Path

from capstone.config import load_config

BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{m}.parquet"


def main() -> None:
    cfg = load_config()
    d = Path(cfg["paths"]["data_dir"])
    d.mkdir(parents=True, exist_ok=True)
    for m in cfg["dataset"]["months"]:
        out = d / f"yellow_tripdata_{m}.parquet"
        if out.exists():
            print(f"exists: {out}")
            continue
        print(f"downloading {m} ...")
        urllib.request.urlretrieve(BASE.format(m=m), out)
        print(f"saved {out} ({out.stat().st_size / 1e6:.1f} MB)")


if __name__ == "__main__":
    main()
