"""Load the pinned public TLC parquet and generate reproducible search requests."""

import csv
import hashlib
import random
import tempfile
import urllib.request
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta
from math import isfinite
from pathlib import Path

import pyarrow.parquet as pq

NAME = "yellow_tripdata_2024-01.parquet"
URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/" + NAME
SHA256 = "c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510"
MONTH_START = datetime(2024, 1, 1)
MONTH_END = datetime(2024, 2, 1)

COLUMNS = (
    "tpep_pickup_datetime", "PULocationID", "DOLocationID",
    "trip_distance", "total_amount",
)

DDL = """
CREATE TABLE taxi_trip (
    trip_id bigint NOT NULL,
    pickup_at timestamp NOT NULL,
    pickup_zone smallint NOT NULL,
    dropoff_zone smallint,
    trip_distance double precision,
    total_amount double precision
)
"""
TIME_INDEX = "CREATE INDEX taxi_trip_time_idx ON taxi_trip (pickup_at DESC)"
COMPOSITE_INDEX = """
CREATE INDEX taxi_trip_zone_time_id_idx
ON taxi_trip (pickup_zone, pickup_at DESC, trip_id DESC)
"""
QUERY = """
SELECT trip_id, pickup_at, pickup_zone, dropoff_zone, trip_distance, total_amount
FROM taxi_trip
WHERE pickup_zone = %s AND pickup_at >= %s AND pickup_at < %s
ORDER BY pickup_at DESC, trip_id DESC
LIMIT 50
"""


@dataclass(frozen=True)
class Request:
    zone: int
    start: datetime
    hours: int
    popularity: str

    @property
    def params(self):
        return self.zone, self.start, self.start + timedelta(hours=self.hours)


def file_hash(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def get_data(directory):
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / NAME
    if not path.exists():
        target = tempfile.NamedTemporaryFile(dir=directory, suffix=".download", delete=False)
        temporary = Path(target.name)
        try:
            with target, urllib.request.urlopen(URL, timeout=60) as response:
                while chunk := response.read(1024 * 1024):
                    target.write(chunk)
            if file_hash(temporary) != SHA256:
                raise ValueError("Downloaded parquet does not match the pinned SHA-256")
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)
    if file_hash(path) != SHA256:
        raise ValueError(f"SHA-256 mismatch for {path}")
    return path


def load_data(conn, path):
    parquet = pq.ParquetFile(path)
    excluded = Counter(missing_pickup=0, outside_month=0, invalid_pickup_zone=0)
    replaced = Counter(trip_distance=0, total_amount=0)
    nullable = Counter(dropoff_zone=0, trip_distance=0, total_amount=0)
    zone_counts = Counter()
    trip_id = 0
    conn.execute(DDL)
    with conn.cursor().copy("COPY taxi_trip FROM STDIN") as copy:
        for batch in parquet.iter_batches(columns=COLUMNS, batch_size=65_536):
            for pickup, zone, dropoff, distance, amount in zip(
                *(column.to_pylist() for column in batch.columns)
            ):
                trip_id += 1
                if pickup is None:
                    excluded["missing_pickup"] += 1
                    continue
                if not MONTH_START <= pickup < MONTH_END:
                    excluded["outside_month"] += 1
                    continue
                if zone is None or not 1 <= zone <= 263:
                    excluded["invalid_pickup_zone"] += 1
                    continue
                if distance is not None and not isfinite(distance):
                    replaced["trip_distance"] += 1
                    distance = None
                if amount is not None and not isfinite(amount):
                    replaced["total_amount"] += 1
                    amount = None
                nullable["dropoff_zone"] += dropoff is None
                nullable["trip_distance"] += distance is None
                nullable["total_amount"] += amount is None
                copy.write_row((trip_id, pickup, zone, dropoff, distance, amount))
                zone_counts[zone] += 1

    loaded = sum(zone_counts.values())
    database_rows, distinct_ids = conn.execute(
        "SELECT count(*), count(DISTINCT trip_id) FROM taxi_trip"
    ).fetchone()
    if (loaded + sum(excluded.values()) != parquet.metadata.num_rows
            or database_rows != loaded or distinct_ids != loaded):
        raise ValueError("Parquet and PostgreSQL row accounting disagree")
    conn.execute(TIME_INDEX)
    conn.execute("VACUUM (ANALYZE) taxi_trip")
    metadata = {
        "file": NAME,
        "url": URL,
        "sha256": SHA256,
        "bytes": path.stat().st_size,
        "fields": {name: str(parquet.schema_arrow.field(name).type) for name in COLUMNS},
        "source_rows": parquet.metadata.num_rows,
        "excluded_in_order": dict(excluded),
        "loaded_rows": loaded,
        "distinct_source_row_ids": distinct_ids,
        "nonfinite_values_converted_to_null": dict(replaced),
        "loaded_null_field_counts": dict(nullable),
        "pickup_zone_counts": dict(sorted(zone_counts.items())),
    }
    return metadata, zone_counts


def make_trace(zone_counts, seed, size):
    rng = random.Random(seed)
    ranked = sorted(zone_counts, key=lambda zone: (-zone_counts[zone], zone))
    groups = {"hot": ranked[:20], "regular": ranked[20:120], "cold": ranked[120:]}
    trace = []
    for _ in range(size):
        group = rng.choices(["hot", "regular", "cold"], [60, 30, 10])[0]
        hours = rng.choices([1, 6, 24], [50, 35, 15])[0]
        month_hours = (MONTH_END - MONTH_START) // timedelta(hours=1)
        start_hour = rng.randint(0, month_hours - hours)
        trace.append(Request(rng.choice(groups[group]), MONTH_START + timedelta(hours=start_hour),
                             hours, group))
    return trace


def write_traces(path, traces):
    with path.open("w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["block", "request_id", "pickup_zone", "start", "window_hours", "popularity"])
        for block, trace in enumerate(traces, 1):
            for request_id, request in enumerate(trace):
                writer.writerow([block, request_id, request.zone, request.start.isoformat(),
                                 request.hours, request.popularity])
