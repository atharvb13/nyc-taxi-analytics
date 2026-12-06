# Presenter notes

COMPSCI 532 · Fall 2026 · Target finish **7:00**. Present from the seven PowerPoint slides, with the GitHub reference spoken on slide 6. The timings include speaker handoffs.

## 1. Scalable NYC Taxi Analytics & Distributed Query Performance Evaluation

**Ankita · 0:00–0:25**

Which New York taxi routes are busiest after midnight? And if we ask Spark that question several times, is it worth holding the trips in memory? We built a pipeline to answer the first question and a benchmark to answer the second. Both run on the same trip records.

## 2. Design Description

**Ankita · 0:25–1:25**

The project has two outputs. The first is a set of five tables you can use to ask questions about taxi travel. The data come from four monthly Yellow Taxi files published by New York City. We checked each trip before including it. Upper East Side North was the busiest drop-off zone, with 584,266 trips. The five tables are in the results folder on GitHub. The second output is a performance report for the same pipeline. We wrote a runner that executes the SQL, times the work, and saves Spark’s stage records alongside each trial. That lets us trace a point on a chart back to the job that produced it. Atharv will walk through one route from the source files to the answer.

## 3. Design Description - Part 2

**Atharv · 1:25–2:40**

Here’s how the route report works. We read each monthly file separately because a field such as passenger count can arrive as an integer in one file and a floating-point number in another. We cast the seven fields we use before combining the months. The cleaning step checks that drop-off follows pickup by at most 24 hours, and that distance and fare are present, finite, and nonnegative. In these files, the time check removed 3,967 trips and the fare check removed another 194,117. The example at the bottom of this slide covers pickups from midnight to one in the morning. We counted every pickup and drop-off zone pair in that hour across the four months, ranked them by trip count, and attached the zone names. West Village to East Village came first with 1,940 trips. The full ranking has five routes for every hour. It’s in the analytics folder alongside the cleaning counts.

## 4. Tests

**Manisha · 2:40–4:05**

The pipeline has to do three things correctly. It has to keep the right trips, count and rank them correctly, and give the same answer after we tune Spark. We started with inputs we could check by hand. In one test we gave the zone lookup two names for zone 1 and no name for zone 999. The report showed one row for each ID, with four pickups for zone 1 and one for zone 999. Then we ran all five SQL reports on the four months of trips. We used pandas to recount the raw files, compare all 168 pickup totals, and check all 120 ranked routes. Both outputs matched Spark. Finally, we compared the route results across 24 timed cache and partition runs. Every ranking matched. On a separate rerun, all five reports matched row for row and all 36 timed queries returned the same results as before.

## 5. Experimental Results

**Saurabh · 4:05–5:55**

We used one warm-up and three timed queries per case. For caching, we pooled two cases per condition and timed the two builds separately. On the left we kept the hourly pickup query fixed and added one month at a time. The input grew by a factor of 4.4, and the median time grew by a factor of four, from 0.77 to 3.10 seconds. On the right we kept the January and February trips fixed and asked for the top routes. Reading the cleaned trips from cache cut a repeat from 1.52 seconds to just under half a second. But filling the cache took 2.60 seconds and used 240 mebibytes. Saving about a second per query meant we needed three runs to recover that cost. We also tried four, eight, sixteen, and thirty-two partitions. We checked the shuffle reads in Spark’s stage logs. At thirty-two partitions Spark read about 103 mebibytes of shuffle data, up from 88 at four partitions. Four and eight had overlapping trial times. On this two-core setup, adding partitions didn’t reliably make the query faster. GitHub has the report and the raw trial and stage logs under results.

## 6. Goals

**Manisha · 5:55–6:25**

We finished the pipeline, the five SQL queries, the benchmarks, and the tests. The project is on GitHub under atharvb13 slash nyc-taxi-analytics. The README links to the code, saved results, and a separate guide to reproduce the work.

## 7. Incomplete Goals and Possible Improvements

**Manisha · 6:25–7:00**

For a next experiment, I’d repeat the partition sweep with four cores. That would tell us whether the slowdown at thirty-two partitions persists when Spark can run more tasks at once. For our two-month route query, the main trade-off is the time and memory needed to build the cache. In our measurements, the third query recovered that time.
