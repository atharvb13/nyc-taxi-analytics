# NYC Taxi Analytics

COMPSCI 532 · Systems for Data Science · Fall 2026

Ankita, Atharv, Saurabh, and Manisha

We built a PySpark pipeline to analyze January–April 2024 New York City Yellow Taxi trips and measure how data size, partition count, and caching affect query time. The pipeline kept **12,870,983 of 13,069,067 trips**. West Village to East Village was the busiest route from midnight to 1 a.m., with **1,940 trips**. [Saved route rankings](results/final/analytics/routes_by_hour.csv)

## Run the project

Use **Python 3.12** and **JDK 21**. These commands use Bash or Zsh on macOS or Linux. After cloning, run the remaining commands from the repository root.

```sh
git clone https://github.com/atharvb13/nyc-taxi-analytics.git
cd nyc-taxi-analytics
java -version
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt -r requirements-report.txt
export SPARK_LOCAL_IP=127.0.0.1
```

If `java -version` shows a different JDK, set `JAVA_HOME` to your JDK 21 installation and put its `bin` directory first on `PATH`.

### Download the inputs and run the SQL queries

The four monthly Parquet files and taxi zone lookup are downloaded from NYC TLC into the ignored `data/raw/` directory. GitHub contains the source code, input checksums, and aggregate results. [Downloader](scripts/download_data.py) · [Input manifest](results/final/tlc-manifest.json)

```sh
python scripts/download_data.py
RUN_DIR="output/run-$(date +%Y%m%d-%H%M%S)"

python -m src.analytics --query all \
  --zones data/raw/taxi_zone_lookup.csv \
  --output "$RUN_DIR/analytics" \
  data/raw/yellow_tripdata_2024-0[1-4].parquet
```

This writes a CSV for each query and `quality.json` with the row counts after each cleaning step. To print just the route rankings, use `--query routes_by_hour` and omit `--output`. Keep the same shell open for the benchmark commands so `RUN_DIR` stays set. [Saved analytics](results/final/analytics/)

| Query | Output |
| --- | --- |
| `hourly_pickups` | Pickups by day of week and hour in New York time |
| `top_zones` | The ten busiest pickup zones and ten busiest drop-off zones |
| `trip_stats_by_time` | Mean and approximate median duration and distance in six-hour pickup windows |
| `fare_by_pickup_zone` | Mean base fare and mean per-trip fare per mile by pickup zone, for trips of at least 0.1 miles |
| `routes_by_hour` | The five busiest pickup-to-drop-off zone pairs per hour |

### Reproduce the benchmarks and report

```sh
python -m src.benchmark --config config/experiments.json --output "$RUN_DIR/benchmark"
cp data/raw/manifest.json "$RUN_DIR/benchmark/tlc-manifest.json"
cp -R "$RUN_DIR/analytics" "$RUN_DIR/benchmark/analytics"
python -m src.report --run "$RUN_DIR/benchmark"
```

Open `$RUN_DIR/benchmark/report.html` in a browser with its accompanying files in the same directory. The benchmark writes the exact settings, per-trial timings and result hashes, Spark stage metrics, and a physical plan for each case. The report adds five charts and a JSON summary. Use a fresh output directory for each run. [Experiment configuration](config/experiments.json) · [Saved benchmark files](results/final/)

## Experimental results

We ran Spark 4.0.1 on one Apple M4 with two local cores, eight SQL shuffle partitions, and adaptive query execution disabled. Each of the 12 cases had one warm-up and three timed query collections. Timings include the scans and shuffles needed to return the query result. Cache builds were measured separately.

**Input size.** We ran the same hourly pickup query and added one monthly file at a time. The largest input had 4.4 times as many trips and took about 4 times as long. Adding a month also changed the file layout.

| Months | Raw trips | Trips after cleaning | Median query time |
| --- | ---: | ---: | ---: |
| January | 2,964,624 | 2,926,295 | 0.772 s |
| January–February | 5,972,150 | 5,892,352 | 1.267 s |
| January–March | 9,554,778 | 9,415,372 | 2.264 s |
| January–April | 13,069,067 | 12,870,983 | 3.104 s |

**Partition count.** We held the January–February input and the route query fixed. Four and eight explicit partitions had overlapping trial ranges. At 32 partitions, Spark read more shuffle data and took longer on this machine.

| Explicit partitions | Median query time | Median shuffle reads |
| ---: | ---: | ---: |
| 4 | 2.981 s | 88.1 MiB |
| 8 | 2.944 s | 91.5 MiB |
| 16 | 3.065 s | 96.2 MiB |
| 32 | 3.236 s | 102.7 MiB |

**Caching.** The same two-month route query took **1.522 s uncached** and **0.485 s with the cache already built**. Building the cache took **2.603 s** and used **239.8 MiB** of memory. At those medians, the third query recovered the build cost. The cache test used no explicit repartition and ran in the order uncached, cached, cached, uncached. Every timed route query returned the same result across the partition and cache settings.

The runs shared one Spark session and used the operating system’s normal file cache. The timings describe this local setup. [Benchmark summary](results/final/summary.json) · [Trial timings](results/final/metrics.csv) · [Stage metrics](results/final/stages.csv) · [Charts](results/final/plots/)

## Test cases

The smoke test and unit tests use small fixtures and need no TLC downloads.

```sh
python -m src.analytics --smoke
python -m unittest discover -s tests -v
```

The smoke test sums 1,000 integers across four Spark partitions and checks for **499,500**. The automated suite contains **10 tests**. [Test code](tests/test_milestone.py) · [GitHub Actions workflow](.github/workflows/test.yml)

| Test | Expected behavior |
| --- | --- |
| Missing or invalid schema field | The error identifies the file and field. |
| Monthly schema differences | Integer and double passenger counts produce the same normalized value. |
| Cleaning | The 12-row fixture has 9, 7, and 5 rows after the time, distance, and fare checks. An empty input produces zero counts. |
| Hourly pickup counts | Caching and repartitioning preserve the expected counts in each hour bucket. |
| Zone lookup | Duplicate lookup keys produce one result per zone, and trips with unknown IDs are kept. |
| Trip statistics | Counts, means, and approximate medians match the fixture for both time windows. |
| Fare per mile | Trips under 0.1 miles are excluded before averaging the per-trip ratios. |
| Route rankings | Ranks restart each hour, and routes with missing zone names are kept. |
| Benchmark records | Successful and failed trials are logged, cache builds have their own records, and the cache is released. |
| Spark stage metrics | Only stages from the labeled timed action are exported. |

An independent pandas recount matched all **168 hourly pickup counts** and **120 route rankings**. A second Spark run reproduced all five SQL reports row for row and matched the result hashes from all **36 timed queries**. [Independent recount](scripts/check_analytics.py) · [Repeat trials](results/reproduction/metrics.csv) · [Milestone review](results/milestone-review.md)

## Source code and project files

| File | Purpose |
| --- | --- |
| [Ingestion](src/ingest.py) and [cleaning](src/clean.py) | Normalize the monthly schemas and filter invalid trips. |
| [Analytics CLI](src/analytics.py) and [Spark SQL](src/queries.py) | Run the five queries and export their results. |
| [Benchmark runner](src/benchmark.py) and [stage collector](src/task_metrics.py) | Time Spark actions and record the work behind each trial. |
| [Report generator](src/report.py) and [saved HTML report](results/final/report.html) | Produce and display the benchmark tables and charts. |
| [PowerPoint](slides/nyc-taxi-analytics.pptx) | The seven-slide course presentation. |

## AI use

OpenAI Codex assisted in implementing the pipeline and experiments and write tests.
