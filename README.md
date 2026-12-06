# NYC Taxi Analytics

COMPSCI 532 · Systems for Data Science · Fall 2026

Ankita, Atharv, Saurabh, and Manisha

We used PySpark to find the busiest taxi zones and routes in New York City, then measured how long Spark took to answer the same questions under different settings. The project uses January through April 2024 Yellow Taxi trip records. Of 13,069,067 records, 12,870,983 passed the cleaning checks.

## Project files

| File | What you'll find |
| --- | --- |
| [PowerPoint](slides/nyc-taxi-analytics.pptx) | The seven-slide course presentation. |
| [SQL queries](src/queries.py) and [saved CSVs](results/final/analytics/) | Five reports and the four-month cleaning counts. |
| [Benchmark configuration](config/experiments.json) and [run files](results/final/) | Trial timings, stage metrics, physical plans, and run settings. |
| [HTML report](results/final/report.html) and [charts](results/final/plots/) | The performance comparisons. For the HTML report, download the repository and open the file locally. |
| [Milestone review](results/milestone-review.md) | What we built and how the rerun compared with the original. |

## Data and queries

The [download script](scripts/download_data.py) fetches the four monthly files and the zone lookup from NYC TLC. The [data manifest](results/final/tlc-manifest.json) records the source URLs and checksums. Spark casts seven fields to common types before combining months, since fields such as passenger count can have different types across files. Cleaning drops trips with missing or invalid timestamps, durations over 24 hours, and missing, negative, or non-finite distances or fares.

| Query | What it returns |
| --- | --- |
| `hourly_pickups` | Trip counts by day of week and pickup hour in New York time. |
| `top_zones` | The ten busiest pickup zones and the ten busiest drop-off zones. |
| `trip_stats_by_time` | Mean and approximate median trip duration and distance in six-hour pickup windows. |
| `fare_by_pickup_zone` | Mean base fare and mean per-trip fare per mile by pickup zone, for trips of at least 0.1 miles. |
| `routes_by_hour` | The five busiest pickup-to-drop-off zone pairs in each hour. |

For pickups from midnight to 1 a.m., West Village to East Village ranked first with **1,940 trips**. [Saved route rankings](results/final/analytics/routes_by_hour.csv)

## Run locally

From the repository root, use Python 3.12 and JDK 21. The setup and smoke check work before the trip data is downloaded.

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export SPARK_LOCAL_IP=127.0.0.1
python -m src.analytics --smoke
python -m unittest discover -s tests -v
python scripts/download_data.py
```

The analytics CLI supports `--query all` to export the five tables. The benchmark CLI accepts `--config config/experiments.json` and a new `--output` directory. Use `--help` on either module for the full options.

## What the benchmarks showed

| Experiment | Result |
| --- | --- |
| **Input size** | Median hourly pickup time rose from **0.772 s** for January (2.96M trips) to **3.104 s** for all four months (13.07M trips). |
| **Partition count** | The January–February route query took **2.981, 2.944, 3.065, and 3.236 s** at 4, 8, 16, and 32 explicit partitions. The 4- and 8-partition trial ranges overlapped. From 4 to 32 partitions, median shuffle reads rose from 88.1 to 102.7 MiB. |
| **Caching** | The same two-month route query took **1.522 s uncached** and **0.485 s after caching**. Building the cache cost **2.603 s** and used about **240 MiB** of memory. At those medians, the third query recovered the build cost. |

We ran Spark 4.0.1 on one Apple M4 host with two local cores, eight SQL shuffle partitions, and adaptive query execution disabled. Each of the 12 cases had one warm-up and three timed queries. The timer covered query result collection, including scans and shuffles used by the query. We measured cache builds separately.

The input-size sweep added whole files, so the scan layout changed along with the number of trips. Both optimization experiments used the January–February route query. The partition sweep changed the explicit round-robin partition count. The cache experiment used no explicit repartition and ran uncached, cached, cached, then uncached. All cases shared one Spark session and used the operating system’s normal file cache.

## How we checked the results

- Ten automated tests cover schema changes, bad trips, SQL outputs, benchmark failures, and which Spark stages belong to a timed query. [Test suite](tests/test_milestone.py)
- A separate pandas recount from the raw Parquet files matched all 168 day/hour pickup counts and all 120 route rankings by zone ID and count. [Recount script](scripts/check_analytics.py)
- The route result stayed the same across 24 timed cache and partition runs. On a separate full rerun, all five SQL reports matched row for row, and all 36 timed query hashes matched the saved run. [Original trials](results/final/metrics.csv) · [Repeat trials](results/reproduction/metrics.csv)

## AI use

OpenAI Codex helped implement the pipeline and experiments, write tests and documentation, run the benchmarks, and prepare the report, slides, and GitHub repository.
