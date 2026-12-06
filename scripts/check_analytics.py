"""Recount the four submitted TLC months with pandas and compare to the Spark CSVs."""

import argparse
import csv
import json
from collections import Counter
from datetime import timedelta
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "fare_amount",
    "PULocationID",
    "DOLocationID",
]


def normalize_clock_gap(timestamps):
    # Spark resolves a nonexistent New York time by moving it forward one hour
    # when timestamp_diff converts the local timestamps.
    return timestamps.dt.tz_localize(
        "America/New_York", ambiguous=False, nonexistent=timedelta(hours=1)
    ).dt.tz_localize(None)


def recount(data_dir):
    hourly = Counter()
    routes = Counter()
    raw_count = clean_count = 0

    for month in range(1, 5):
        file = pq.ParquetFile(data_dir / f"yellow_tripdata_2024-{month:02d}.parquet")
        for batch in file.iter_batches(batch_size=200_000, columns=COLUMNS):
            trips = batch.to_pandas()
            raw_count += len(trips)
            pickup = normalize_clock_gap(trips["tpep_pickup_datetime"])
            dropoff = normalize_clock_gap(trips["tpep_dropoff_datetime"])
            duration = dropoff - pickup
            distance, fare = trips["trip_distance"], trips["fare_amount"]
            valid = ((duration > timedelta(0)) & (duration <= timedelta(days=1))
                     & np.isfinite(distance) & (distance >= 0)
                     & np.isfinite(fare) & (fare >= 0))
            clean = trips.loc[valid].copy()
            clean_count += len(clean)
            clean["hour"] = clean["tpep_pickup_datetime"].dt.hour
            # Spark numbers Sunday as 1, while pandas numbers Monday as 0.
            clean["day"] = (clean["tpep_pickup_datetime"].dt.dayofweek + 1) % 7 + 1
            hourly.update(clean.groupby(["day", "hour"]).size().to_dict())
            routes.update(clean.groupby(["hour", "PULocationID", "DOLocationID"]).size().to_dict())

    return raw_count, clean_count, hourly, routes


def read_counts(path, columns):
    with path.open(newline="", encoding="utf-8") as file:
        return [tuple(int(row[column]) for column in columns) for row in csv.DictReader(file)]


def rank_routes(routes):
    by_hour = sorted(
        (hour, -count, pickup, dropoff)
        for (hour, pickup, dropoff), count in routes.items()
    )
    rankings = []
    ranks = Counter()
    for hour, negative_count, pickup, dropoff in by_hour:
        ranks[hour] += 1
        if ranks[hour] <= 5:
            rankings.append((hour, ranks[hour], pickup, dropoff, -negative_count))
    return rankings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=Path("data/raw"))
    parser.add_argument("--analytics", type=Path, default=Path("results/final/analytics"))
    args = parser.parse_args()

    raw_count, clean_count, hourly, routes = recount(args.data)
    quality = json.loads((args.analytics / "quality.json").read_text(encoding="utf-8"))
    if (raw_count, clean_count) != (quality["input_rows"], quality["after_fare"]):
        raise SystemExit("Raw or cleaned trip counts differ from Spark.")

    saved_hourly = read_counts(
        args.analytics / "hourly_pickups.csv", ["day_of_week", "pickup_hour", "trips"]
    )
    if sorted((*key, count) for key, count in hourly.items()) != sorted(saved_hourly):
        raise SystemExit("Hourly pickup counts differ from Spark.")

    saved_routes = read_counts(
        args.analytics / "routes_by_hour.csv",
        ["pickup_hour", "route_rank", "pickup_zone_id", "dropoff_zone_id", "trips"],
    )
    if rank_routes(routes) != saved_routes:
        raise SystemExit("Route rankings differ from Spark.")

    print(f"Matched {raw_count:,} input trips and {clean_count:,} cleaned trips.")
    print(f"Matched all {len(saved_hourly)} hourly pickup counts and {len(saved_routes)} ranked routes.")


if __name__ == "__main__":
    main()
