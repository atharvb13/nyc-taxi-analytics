# Presenter notes

COMPSCI 532 · Fall 2026 · Target finish **7:30**. The two screen demos and speaker handoffs are included. This leaves 1:30 before the nine-minute limit.

Before presenting, open the [offline report](../results/final/report.html). From the repository root, activate the project environment and run the command under slide 3. Leave the completed terminal output on screen for the demo.

## 1. Scalable NYC Taxi Analytics & Distributed Query Performance Evaluation

**Ankita · 0:00–0:25**

How long should it take to answer a question about thirteen million taxi trips? That depends on the question, how Spark divides the work, and whether it has already read the data. We built a small analytics system so we could change one of those things at a time and measure the difference.

## 2. Design Description

**Ankita · 0:25–1:15**

We used Yellow Taxi records from January through April 2024. Each row describes one trip. One question is how many trips began in a given hour. Another is which pairs of zones had the most trips at that hour. Those two questions do different amounts of work. The first produces just 168 counts across a week. The second groups trips into routes, ranks those routes, and looks up both zone names. Atharv will show what goes into those answers.

## 3. Design Description - Part 2

**Atharv · 1:15–2:40**

Screen demo · 35 seconds within this slide. Before presenting, run the command below in the repo and leave the completed output visible. Switch to the terminal, point to the cleaning counts and first drop-off row, then return to the slides. If switching fails, use the same figures on this slide.

```sh
python -m src.analytics --query top_zones --zones data/raw/taxi_zone_lookup.csv data/raw/yellow_tripdata_2024-0[1-4].parquet
```

The files look alike, but a field can arrive with different numeric types in different months. We check each file and cast the seven fields before we combine them. Here’s the output of the zone query. The first count is everything we read. The timestamp check removes 3,967 rows. The distance check removes no additional rows in these four files. The fare check removes another 194,117. Below the counts, Spark lists the busiest zones. Upper East Side North leads the drop-off list with just over 584,000 trips. That count uses exactly the rows that survived cleaning.

## 4. Tests

**Manisha · 2:40–3:45**

We wanted an expected answer we could work out by hand. In our twelve-row fixture, some trips have bad timestamps, others have an invalid distance or fare. We check the count after each filter, so a failure points to the rule that caused it. We also know the five surviving trips belong in three specific hour buckets. Repartitioning and caching must give exactly those same counts. All ten tests passed. On the real data, two independent ways of grouping trips each account for every cleaned row. We also repeated the benchmark and compared the query results across runs.

## 5. Experimental Results

**Saurabh · 3:45–5:05**

Both charts use two local Spark cores. Each bar is the median of three timed runs after one warm-up. On the left, we added a month at a time. The input grew from just under three million trips to just over thirteen million. Counting pickups took about four times as long for 4.4 times as many rows. On the right, we held January and February fixed and ran the route query. Four and eight partitions gave overlapping trial times. At thirty-two, Spark read about 103 mebibytes of shuffle data, up from 88 at four partitions. The larger task count gave our two cores more work to schedule. That’s a plausible reason for the slowdown here.

## 6. Experimental Results

**Saurabh · 5:05–6:30**

Screen demo · 25 seconds within this slide. Have results/final/report.html open locally. Show the cache chart, then the trial and stage logs under Data and run files. Return to the slides before 6:30. The chart on this slide is the fallback.

For this comparison we ran the same two-month route query with and without cached trips. Building the cache cost 2.60 seconds and used about 240 mebibytes. Each later query fell from 1.522 seconds to 0.485, a saving of just over a second. Two repeats still leave us behind once we pay for the build. On the third, caching starts to pay off. Here’s the report we generated from the benchmark logs. It shows the build as its own bar. The trial and stage logs are linked below it, so you can trace a bar back to the Spark jobs we timed. All the cache and partition trials gave the same route ranking.

## 7. Goals

**Manisha · 6:30–6:55**

The pipeline, five analytical queries, benchmark runner, and report are complete. The README includes the commands to reproduce them. We reran the correctness tests and all twelve benchmark cases. The remaining deliverable is the team recording.

## 8. Incomplete Goals and Possible Improvements

**Manisha · 6:55–7:30**

We’ll record the walkthrough with all four teammates. Our results come from a single machine with two Spark cores. The first follow-up we would run is the same route query at one, two, and four cores with the same files. That would tell us whether extra partitions help when more cores are available. On this machine, caching paid for itself on the third route query.
