"""Prepare a fixed, timestamp-ordered slice of NYC TLC records for replay."""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

COLUMNS = ["tpep_pickup_datetime", "PULocationID", "DOLocationID", "trip_distance", "fare_amount", "total_amount"]


def prepared_path(data_dir: str | Path, n: int) -> Path:
    return Path(data_dir) / f"prepared_{n}.parquet"


def iter_rows(path: str | Path, n: int, batch_size: int = 50_000):
    """Yield the first n rows as dicts, a chunk at a time (4M rows at once would need ~2 GB)."""
    left = n
    for batch in pq.ParquetFile(path).iter_batches(batch_size=batch_size):
        rows = batch.to_pylist()
        if len(rows) >= left:
            yield from rows[:left]
            return
        yield from rows
        left -= len(rows)
    if left:
        raise ValueError(f"{path} has fewer than {n} rows")


def prepare(data_dir: str | Path, months: list[str], n: int) -> Path:
    out = prepared_path(data_dir, n)
    if out.exists():
        return out
    tables = [pq.read_table(Path(data_dir) / f"yellow_tripdata_{m}.parquet", columns=COLUMNS) for m in months]
    t = pa.concat_tables(tables).drop_null()
    t = t.filter(pc.and_(pc.greater(t["trip_distance"], 0), pc.greater(t["total_amount"], 0)))
    # The monthly files contain trips with wrong meter clocks (e.g. 2002 or 2026 in a 2024 file). Sorting by time
    # would put them first in the replay, so keep only pickups inside the selected months.
    y0, m0 = map(int, sorted(months)[0].split("-"))
    y1, m1 = map(int, sorted(months)[-1].split("-"))
    start, end = datetime(y0, m0, 1), datetime(y1 + (m1 == 12), m1 % 12 + 1, 1)
    ts_type = t.schema.field("tpep_pickup_datetime").type
    ts = t["tpep_pickup_datetime"]
    t = t.filter(pc.and_(pc.greater_equal(ts, pa.scalar(start, ts_type)), pc.less(ts, pa.scalar(end, ts_type))))
    t = t.sort_by("tpep_pickup_datetime").slice(0, n)
    if t.num_rows < n:
        raise ValueError(f"only {t.num_rows} valid records, need {n}; add more months")
    t = t.append_column("event_id", pa.array(range(n), pa.int64()))
    pq.write_table(t, out)
    return out
