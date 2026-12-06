# Run the NYC Taxi Analytics project

These commands are for a separate technical walkthrough or for reproducing the results after the presentation. The PowerPoint contains the examples and charts used in the talk.

## 1. Set up Spark

Use Python 3.12, JDK 21, and Git. The commands below use Bash or Zsh on macOS or Linux. Check that `java -version` points to JDK 21. If several Java versions are installed, set `JAVA_HOME` to the JDK 21 directory.

```sh
git clone https://github.com/atharvb13/nyc-taxi-analytics.git
cd nyc-taxi-analytics
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt -r requirements-report.txt
export SPARK_LOCAL_IP=127.0.0.1

python -m src.analytics --smoke
python -m unittest discover -s tests -v
```

The smoke check prints a sum of **499,500** across four Spark tasks. The test suite should end with **10 tests passing**. Neither check needs trip data.

## 2. Download the source files

```sh
python scripts/download_data.py
```

The downloader stores four monthly Parquet files and the taxi zone lookup in `data/raw/`. The original inputs total about 210 MiB. The [saved input manifest](results/final/tlc-manifest.json) records the source URLs and SHA-256 hashes used for the published run.

## 3. Walk through the route example

```sh
python -m src.analytics --query routes_by_hour \
  --zones data/raw/taxi_zone_lookup.csv \
  data/raw/yellow_tripdata_2024-0[1-4].parquet
```

The program reads **13,069,067 trips** and keeps **12,870,983** after cleaning. In the first result row, `pickup_hour=0` means midnight to 1 a.m. West Village to East Village ranks first with **1,940 trips**. The query returns five routes for each of the 24 pickup hours.

To save all five queries and the cleaning counts, use a fresh output directory. Keep the same shell open for the next steps so `RUN_DIR` stays set.

```sh
RUN_DIR="output/reproduction-$(date +%Y%m%d-%H%M%S)"
python -m src.analytics --query all \
  --zones data/raw/taxi_zone_lookup.csv \
  --output "$RUN_DIR/analytics" \
  data/raw/yellow_tripdata_2024-0[1-4].parquet
```

Expect 168 hourly counts, 20 rows in the zone ranking, four rows of trip statistics, 261 fare rows, and 120 ranked routes. The [submitted CSVs and cleaning counts](results/final/analytics/) are on GitHub.

## 4. Reproduce the experiments and chart report

```sh
python -m src.benchmark --config config/experiments.json \
  --output "$RUN_DIR/benchmark"
cp data/raw/manifest.json "$RUN_DIR/benchmark/tlc-manifest.json"
cp -R "$RUN_DIR/analytics" "$RUN_DIR/benchmark/analytics"
python -m src.report --run "$RUN_DIR/benchmark"
```

The runner uses 12 cases and produces 36 timed queries, 12 warm-ups, and two separately timed cache builds. The output includes `metrics.csv` for trial results, `stages.csv` for Spark metrics, `run.json` for settings, and a physical plan per case. The report generator writes `report.html`, `summary.json`, and the five PNG charts. For the technical walkthrough, open the generated `report.html` locally with its files in the same folder. You can also inspect the [saved results](results/final/) in the repository.

Check route hashes and counts against the saved trials. Timings vary with the machine and its workload. The saved cache comparison used two local Spark cores and found break-even at three route queries.

## 5. Repeat the independent count check

Install these extra packages if you want to verify the SQL counts without Spark.

```sh
python -m pip install pandas==2.3.3 pyarrow==23.0.1
python scripts/check_analytics.py --analytics "$RUN_DIR/analytics"
```

The script reads the raw Parquet files in batches and verifies the input and cleaned totals, all 168 day/hour pickup counts, and all 120 route rankings by zone ID and trip count. Use `--analytics results/final/analytics` to check the submitted CSVs directly.
