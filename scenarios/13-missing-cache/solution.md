# Solution: `enriched` is a query, not data, and release 2.7 runs it three times

**Root cause.** Release 2.7 kept BI-3150's change (a `campaign` column in the funnel) and "simplified" the
aggregates. Before, they read `events_enriched` back from HDFS after the write. Now they group the `enriched`
DataFrame directly:

```python
enriched = (events.where(~F.col("is_bot"))
            .select(..., F.lower(F.regexp_extract("page_url", "utm_campaign=([^&]+)", 1)).alias("campaign"), "dt")
            .join(F.broadcast(pages.select("page_id", "page_type", "funnel_step")), "page_id")
            .join(customers.where(~F.col("is_deleted")).select(...), "customer_id"))
enriched.write.mode("overwrite").partitionBy("dt").parquet(f"{WH}/analytics.db/events_enriched")

(enriched.groupBy("dt", "page_type", "funnel_step", "device", "country", "campaign")      # release 2.7
         .agg(F.count("*").alias("events"), F.sum("revenue").alias("revenue"))
         .write.mode("overwrite").partitionBy("dt").parquet(f"{WH}/analytics.db/daily_funnel"))
(enriched.groupBy("dt", "customer_id").agg(...)                                          # release 2.7
         .write.mode("overwrite").partitionBy("dt").parquet(f"{WH}/analytics.db/customer_daily_activity"))
```

A DataFrame holds a logical plan, not rows. `enriched = ...` reads nothing. Each action (`write`) hands the plan
to Spark, which optimizes it, plans it and runs it from the sources. So each of the three writes reads the day's
**1.2 TiB of raw event files** again. Each one filters the bots again, runs the URL regex, the broadcast join with
the page catalog, a **shuffle of 65 to 298 GiB**, and the sort-merge join with 210 million customers. "No need to
read back what we just wrote" swapped a cheap read of the table that was just written (12–56 GiB of Parquet
columns) for two more runs of the most expensive part of the job. The night went from 5.6 to **11.2 minutes** and the
task time doubled. The data is correct, just computed three times.

Every number below is what the History Server shows for the two runs, and `tests/test_scenario13_hs.py`
checks each one against its REST API (and the executors' container logs, through their links).
`uv run scripts/evidence.py 13-missing-cache` prints them for a running server.

## Evidence

| ID | Where in the UI | What | Value |
|---|---|---|---|
| E1 | History Server, application list | Duration, last good → incident | `5.6 min → 11 min` |
| E2 | SQL / DataFrame tab, both runs | Queries and their durations | `3 queries: 4.7 min, 13 s, 22 s → 3 queries: 4.7 min, 4.4 min, 1.9 min` |
| E3 | Jobs tab; Stages tab (completed) | Jobs, and tasks run | `8 jobs, 9,485 tasks → 13 jobs, 25,059 tasks` |
| E4 | SQL tab, queries 1 and 2, Details: each `Scan parquet`'s `Location` | Tables each aggregate reads, last good → incident | `query 1: analytics.db/events_enriched → web.db/events, web.db/page_catalog, crm.db/customers_snapshot; query 2: analytics.db/events_enriched → web.db/events, web.db/page_catalog, crm.db/customers_snapshot` |
| E5 | Stages tab, incident: the stages with as many tasks as stage 2 | Stage, tasks, Input, duration | `query 0: stage 2, 5,233 tasks, 520.2 GiB, 3.7 min; query 1: stage 8, 5,233 tasks, 445.6 GiB, 3.1 min; query 2: stage 18, 5,233 tasks, 59.5 GiB, 1.5 min (4,448,500,187 records each)` |
| E6 | SQL tab, incident, queries 0–2: the events `Scan parquet` and the `BroadcastHashJoin` | Rows, files | `Scan parquet (events) 4,448,500,187 rows from 4,300 files, BroadcastHashJoin 4,137,105,229 rows, in queries 0, 1 and 2` |
| E7 | SQL tab, incident, query 1 (`daily_funnel`): its jobs, on the Jobs tab | Durations | `job 4 8 s, job 5 0.5 s, job 6 3.1 min, job 7 48 s, job 8 10 s` |
| E8 | Executors tab, Summary (all executors) | Input, Shuffle Write, Task Time, last good → incident | `input 590.6 GiB → 1 TiB; shuffle write 307.9 GiB → 696.9 GiB; task time 12.5 h → 26.6 h` |
| E9 | Storage tab; SQL tab, every query | Cached RDDs, and plans that read a cache | `0 cached RDDs, 0 InMemoryTableScan nodes (both runs)` |
| E10 | SQL tab, query 1: partial → final `HashAggregate`, and the `Exchange` between them | Rows, shuffle bytes written, last good → incident | `34,560,000 → 57,601 rows, 1444.1 MiB shuffled → 2,344,244,737 → 1,380,011 rows, 117.5 GiB shuffled` |
| E11 | SQL tab, queries 1 and 2: `Execute InsertIntoHadoopFsRelationCommand` | Written files and output, last good → incident | `daily_funnel: 166 files, 1459.1 KiB → 2,400 files, 40.8 MiB; customer_daily_activity: 166 files, 1800.5 MiB → 1,200 files, 1803.6 MiB` |
| E12 | SQL tab, query 2, Details: the Final Plan's `Exchange`s and the `AQEShuffleRead`s above them | Partitioning, and partitions read | `hashpartitioning(dt, customer_id, 2400) read as 166 partitions → hashpartitioning(customer_id, 2400) x2 read as 1,200 partitions` |
| E13 | Environment tab, Spark Properties, last good vs incident | What differs | `same submit options` |
| E14 | Stages tab, stage 2, Input | The day's events, last good (Thursday) → incident (Friday) | `4,456,018,308 records → 4,448,500,187 records` |
| E15 | Every executor's `stderr` (Executors tab, Logs) | `FileScanRDD: Reading File path` lines of the raw events (`web.db/events`) | `7,143 → 21,414` |

## Click path and what each number means

**Where the time went.** 5.6 minutes on Thursday, **11 minutes** on Friday (E1). The SQL tab shows the same
three queries in both runs (E2). Query 0, which writes `events_enriched`, takes 4.7 minutes in both. The two
aggregates took 13 s and 22 s on Thursday, and take **4.4 min and 1.9 min** on Friday. The run has 13 jobs instead
of 8 and runs **25,059 tasks instead of 9,485** (E3).

**What the aggregates read.** On Thursday queries 1 and 2 are small plans: one `Scan parquet` of
`analytics.db/events_enriched`, a partial and a final `HashAggregate`, a write. On Friday each is the whole of
query 0 with an aggregation on top. There are three scans, of `web.db/events`, `web.db/page_catalog` and
`crm.db/customers_snapshot` (E4), and a `BroadcastHashJoin` and a `SortMergeJoin`. Nothing reads
`events_enriched`, the table the job wrote a minute earlier.

**The same work three times.** The Stages tab has three stages with 5,233 tasks, one per query: stages 2, 8 and
18, each reading the same **4,448,500,187 records** (E5). In the SQL tab the events scan reads the same 4,300 files
in each query, and the broadcast join outputs the same 4,137,105,229 rows each time (E6). (The sort-merge join's
counts agree to a few rows out of 4.08 billion. That's a limit of the simulator, which draws each re-run's shuffle
blocks separately. Real Spark would give the same count three times.) The executors' logs say the same: every
`stderr` has a `FileScanRDD: Reading File path` line for each chunk of an events file a task reads. On Thursday
that's 7,143 lines in all, on Friday **21,414**, three times as many (E15).

**Why the input bytes differ.** Stage 8 reads 445.6 GiB and stage 18 59.5 GiB, out of 1.2 TiB of files. Parquet
reads only the columns a query needs, and Spark prunes the plan to the columns the action uses. The funnel needs
`page_url` (for `campaign`, the biggest column by far), so it reads almost as much as the write. The activity
aggregate doesn't, so it reads 59.5 GiB. Each query still runs the full broadcast join, shuffle and sort-merge join.

**Where query 1's 4.4 minutes go.** Its jobs (E7): job 6, the events scan with the broadcast join and a 207.2 GiB
shuffle write, takes **3.1 minutes**. Job 7, the sort-merge join and the partial aggregation, takes 48 s. Job 8,
the final aggregation and the write, takes 10 s. Most of the time is the enrichment, not the funnel.

**What it costs.** The Executors tab's totals (E8): input from 590.6 GiB to **1 TiB**, shuffle write from 307.9
GiB to **696.9 GiB**, task time from 12.5 h to **26.6 h**. That's the FinOps doubling.

**Nothing is cached, and nothing is reused.** The Storage tab is empty in both runs, and no plan has an
`InMemoryTableScan` (E9). The channel says Spark reuses the shuffle because the Jobs tab shows skipped stages.
Open job 7: stages 9 and 10 are skipped, and they are query 1's own map stages, the events scan (job 6) and the
customers scan (job 4). With AQE each query stage runs as its own job, and the job that reads it lists it again as a
skipped parent. Nothing is shared between queries. Each action creates a new `QueryExecution`, which plans
its own exchanges with new shuffle ids. Exchange reuse only works inside one plan. Real Spark 3.5.9 does the same
(`reference/local/cache_reuse.txt`, executions 4–6: the write and both aggregates each scan the 6 million events
again). Only the `CacheManager` swaps part of a new plan for data computed earlier, and only if something
called `cache()` or `persist()`.

**Is it traffic?** No. Thursday had 4.456 billion events and Friday 4.449 billion (E14). The same 4.08 billion rows
are written to `events_enriched`. The Spark properties are the same in both runs (E13).

**Is it the campaign column?** Partly, but less than it looks. Query 1's partial `HashAggregate` turned
4.08 billion rows into 34.6 million on Thursday, and into **2.34 billion** on Friday, with 117.5 GiB of shuffle
instead of 1.4 GiB (E10). There are 1.38 million (dt, page type, funnel step, device, country, campaign) groups
instead of 57,601. A partial aggregation can only collapse the rows of one task, and on Friday it runs in the
join's 2,400 tasks of 1.7 million rows each, where most groups appear once. But the aggregation is job 7's 48 s
and job 8's 10 s. Read back from `events_enriched`, as before the release, the funnel by campaign takes **32 s**
instead of 13 s. Recomputing the enrichment *without* the campaign column still takes **9.2 minutes**. The
campaign column costs about 20 seconds. The recomputation costs about 5 minutes. (Both verified in the simulation,
`tests/test_scenario13.py`.)

**The file counts.** `daily_funnel` now has 2,400 files of about 17 KiB (40.8 MiB) instead of 166. Its final
aggregation reads 117.5 GiB of partial aggregates in 2,400 partitions of about 50 MB, too big for AQE to coalesce
against its 64 MB target. Then it shrinks them to 1.38 million rows, about 575 per file. `customer_daily_activity`
has 1,200 files instead of 166 (E11). On Thursday it read the table and shuffled once, on
`hashpartitioning(dt, customer_id, 2400)`, which AQE read as 166 partitions. On Friday its plan has **no exchange
of its own** (E12). The aggregation groups by (`dt`, `customer_id`) right above a join that is already
hash-partitioned on `customer_id`, which satisfies it. So the join, the aggregation and the write run in one stage.
AQE coalesced the join's 2,400 partitions in pairs (about 28 MB each, plus the customers side), into
**1,200 tasks**, and each one writes a file. Real Spark plans it the same way (`cache_reuse.txt`, execution 6: the
aggregation stage reads the join's two shuffles and writes none).

## The two runs side by side

| | Last good (dt=2026-12-03, release 2.6.1) | Incident (dt=2026-12-04, release 2.7) |
|---|---|---|
| The aggregates read | `events_enriched` (Parquet, written a minute before) | the `enriched` DataFrame: raw events + both joins, again |
| Raw events scans | 1 (stage 2) | 3 (stages 2, 8, 18), 5,233 tasks each |
| `daily_funnel` | 13 s, 166 files | 4.4 min, 2,400 files (with the campaign column) |
| `customer_daily_activity` | 22 s, 166 files | 1.9 min, 1,200 files |
| Task time | 12.5 h | 26.6 h |
| App duration | 5.6 min | 11.2 min |

## Fix

**Read the table back (take back the refactoring, keep BI-3150).** The aggregates read what the write just
produced:

```python
enriched.write.mode("overwrite").partitionBy("dt").parquet(f"{WH}/analytics.db/events_enriched")

e = spark.read.option("basePath", ENRICHED).parquet(f"{ENRICHED}/dt={DT}")
(e.groupBy("dt", "page_type", "funnel_step", "device", "country", "campaign")
  .agg(F.count("*").alias("events"), F.sum("revenue").alias("revenue"))
  .write.mode("overwrite").partitionBy("dt").parquet(f"{WH}/analytics.db/daily_funnel"))
```

The table is already computed, compressed and columnar on HDFS. The funnel reads 15.7 GiB of it (the six columns
it groups and sums) in 600 tasks, and the activity aggregate reads 55.5 GiB. In the simulation the night takes
**5.9 minutes**: the funnel by campaign 32 s, the activity 21 s (`tests/test_scenario13.py`). It also reads exactly
what was published, so the aggregates can't disagree with the table.

**Or cache it, and pay for memory.** `enriched = (...).cache()`, with `enriched.unpersist()` after the last
aggregate, also stops the recomputation. The first action (the write) runs the cached plan, then a job that stores
every partition in its executor's memory as column batches. The other two queries read those through
`TableCacheQueryStage` / `InMemoryTableScan` (the plan real Spark 3.5.9 prints, `cache_reuse.txt`, execution 8).
But it's the worse fix here:

* *It doesn't fit.* The cache holds **214.9 GiB** of batches. The Executors tab shows 9.4 GiB of "storage memory"
  per 16g executor, but that's the unified region, shared with execution. Only half of it, 4.7 GiB, is safe from
  eviction, 188.5 GiB over the 40 executors. The sort-merge join and the aggregations need the rest, so part of the
  cache would be evicted to local disk (`MEMORY_AND_DISK`) and read back from there. The simulator doesn't model
  that eviction and refuses the run. With **24g executors**, where the cache fits, the night takes **8.4 minutes**.
* *Building it is expensive.* Encoding 4.08 billion rows × 16 columns into column batches is CPU work. The build
  job takes 2.4 minutes, where the write stage it replaces took 44 s. The write then reads the cache (31 s). On
  real Spark, building a cache of the job's rows locally added 4,633 ns per row, where reading the same rows from
  Parquet took 636 ns (`cache_reuse.txt`, part D).
* *It's bigger than what it saves.* Each read of the cache gets whole blocks: the stage reports all 214.9 GiB as
  input and decodes the columns it needs from them (35 s for the funnel). A read of the table needs 16–56 GiB of
  Parquet columns.

`cache()` is the right tool when the data is reused and *not* written anyway: an iterative algorithm, or several
actions over a filtered subset that fits in memory. Here the job writes the same rows to HDFS, so the table is the
cache. (`persist(StorageLevel.DISK_ONLY)` or `localCheckpoint()` sit in between. They aren't simulated here.)

**The channel's suggestions.**

* *Revert BI-3150.* Without the campaign column the night still takes 9.2 minutes (verified). Read back, the
  column costs about 20 seconds (32 s against 13 s). Keep it.
* *Friday is bigger.* It was 0.2 % smaller (E14).
* *`.cache()`.* See above. It needs 24g executors and takes 8.4 minutes. Reading the table back takes
  5.9 minutes on the executors the job already has.
* *Skipped stages mean reuse.* They're the query's own map stages, listed again in the job that reads them (E9 and
  the click path). Each DataFrame action plans and runs its whole lineage.

**The file counts after the fix.** The activity aggregate is back to its own exchange and 166 files. The funnel by
campaign writes 800 files: its partial aggregation over 600 file splits leaves 41.1 GiB of shuffle, coalesced to
800 partitions. If 1.38 million rows (about 40 MB) should be a few files, add a `repartition(8)` after the
aggregation (a small extra shuffle of the aggregated rows; not simulated).

**Repair and prevent.**

* *Tonight.* The data is right, only late. Ship the read-back (a two-line revert of the refactoring), keep the
  campaign column.
* *Review.* Any variable that holds a DataFrame and is used by more than one action is computed more than once.
  Ask what each action costs and whether the result is already stored somewhere. "No need to read back what we
  just wrote" sounds like an optimization, but here it removed the cheap step.
* *Test.* `df.explain()` of each aggregate in CI: assert that the plan scans `events_enriched` and has no join.
  On a sample run, count the jobs, or the raw-events scan stages, per run.
* *Watch the job.* Alert on the app duration and on task time per run (the FinOps signal), not only on the SLA.

## 60-second interview answer

*"After a refactoring, a Spark job takes twice as long and costs twice the cluster time. The data is right. How
do you debug it?"*

> I compare the SQL tab of a good run and a slow run. The first query takes the same time. The two aggregates
> after it went from 13 and 22 seconds to 4.4 and 1.9 minutes. Their plans show why: before, they scanned the
> enriched table. Now each one scans the raw events and redoes the broadcast join, the 200 GB shuffle and the
> sort-merge join. In the Stages tab there are three stages reading the same 4.4 billion records. The refactoring
> made the aggregates use the `enriched` DataFrame instead of reading back the table the job had just written.
> A DataFrame is a plan, so each action recomputes it from the sources. Skipped stages don't mean reuse, they're
> the query's own map stages. The fix is to read the written table back: it's already computed and columnar, and
> the aggregates need a few columns of it. `cache()` would also stop the recomputation, but here the cached rows
> are 215 GB of batches. They don't fit in the protected storage memory of 40 16-GB executors, building them
> costs more CPU than writing Parquet, and the table already exists. In review I'd flag any DataFrame used by more
> than one action, and in CI I'd check that the aggregates' plans read the table.
