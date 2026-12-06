# Presenter notes

COMPSCI 532 · Fall 2026 · Target finish **7:30**. Slide 3 includes 30 seconds in the terminal and slide 5 includes 20 seconds in the dashboard. The schedule leaves 1:30 before the nine-minute limit.

Before presenting, open the [offline report](../results/final/report.html). From the repository root, activate the project environment and run the command under slide 3. Leave the cleaning counts and the first route visible in the terminal.

## 1. Scalable NYC Taxi Analytics & Distributed Query Performance Evaluation

**Ankita · 0:00–0:25**

Which New York taxi routes are busiest after midnight? And if we ask Spark that question several times, is it worth holding the trips in memory? We built a pipeline to answer the first question and a benchmark to answer the second. Both run on the same trip records.

## 2. Design Description

**Ankita · 0:25–1:30**

The project has two outputs. The first is a set of five tables you can use to ask questions about taxi travel. The data come from four monthly Yellow Taxi files published by New York City. We checked each trip before including it. If you open the zone report, for instance, the first drop-off row is Upper East Side North, with 584,266 trips. The second output is a performance report for the same pipeline. We wrote a runner that executes the SQL, times the work, and saves Spark’s stage records alongside each trial. That lets us trace a point on a chart back to the job that produced it. Atharv will walk through one route from the source files to the answer.

## 3. Design Description - Part 2

**Atharv · 1:30–3:00**

Screen demo · 30 seconds within this slide. Before presenting, run the four-month command below from the repository root. Leave the cleaning counts and the first route row ready. Switch to that output while describing the midnight result, then return to slide 4.

```sh
python -m src.analytics --query routes_by_hour --zones data/raw/taxi_zone_lookup.csv data/raw/yellow_tripdata_2024-0[1-4].parquet
```

Here’s how the route report works. We read each monthly file separately because a field such as passenger count can arrive as an integer in one file and a floating-point number in another. We cast the seven fields we use before combining the months. The cleaning step checks that drop-off follows pickup by at most 24 hours, and that distance and fare are present, finite, and nonnegative. In these files, the time check removed 3,967 trips and the fare check removed another 194,117. Now look at the first row of the route output. The hour is zero, meaning pickups from midnight up to one. We counted every pickup and drop-off zone pair in that hour across the four months, ranked them by trip count, and attached the zone names. West Village to East Village came first with 1,940 trips. The same query returns the top five for each of the other hours.

## 4. Tests

**Manisha · 3:00–4:45**

We tested failure cases where an answer could look reasonable and still be wrong. Take the zone lookup. If two names share ID 1, an ordinary join can duplicate a ranking row. If an ID has no name, an inner join can drop that zone entirely. We gave Spark both cases at once. Zone 1 appeared once with four pickups, and the unlisted zone 999 kept its one pickup. For fares, we added a twenty-dollar trip that went just two hundredths of a mile. Including it would give that trip a rate of a thousand dollars per mile. Our minimum distance rule excluded it, leaving four trips in zone 1 and a mean of three dollars and seven cents per mile. We also forced a query to fail and checked both attempts in the benchmark log. Finally, we repeated all twelve benchmark cases. Times moved slightly, but every measured result matched its earlier fingerprint and all five four-month reports matched row for row.

## 5. Experimental Results

**Saurabh · 4:45–6:40**

Screen demo · 20 seconds within this slide. Open results/final/report.html before the talk. During the partition discussion, switch to its partition and shuffle charts, then return to slide 6. Both charts use the same Jan–Feb route query.

We used one warm-up and three timed queries per case. For caching, we pooled two cases per condition and timed the two builds separately. On the left we kept the hourly pickup query fixed and added one month at a time. The input grew by a factor of 4.4, and the median time grew by a factor of four, from 0.77 to 3.10 seconds. On the right we kept the January and February trips fixed and asked for the top routes. Reading the cleaned trips from cache cut a repeat from 1.52 seconds to just under half a second. But filling the cache took 2.60 seconds and used 240 mebibytes. Saving about a second per query meant we needed three runs to recover that cost. We also tried four, eight, sixteen, and thirty-two partitions. Here are the stage measurements in the report. At thirty-two partitions Spark read about 103 mebibytes of shuffle data, up from 88 at four partitions. Four and eight had overlapping trial times. On these two local cores, simply adding partitions gave us no reliable speedup.

## 6. Goals

**Manisha · 6:40–7:00**

All four technical milestones are complete. The repository includes the commands, the input file checksums, and both sets of benchmark results. Someone rerunning it can compare their answers with ours. The team recording is the remaining deliverable.

## 7. Incomplete Goals and Possible Improvements

**Manisha · 7:00–7:30**

We have the demo commands and results ready for the recording. For a next experiment, I’d repeat the partition sweep with four cores. That would tell us whether the slowdown at thirty-two partitions persists when Spark can run more tasks at once. On this machine, if you’ll run the same two-month route query three times, building the cache is worth the wait.
