# Solution: 6.7 million rows through one Python process, while 160 cores wait

**Root cause.** Release 2.9 computes the engagement scores in pandas, on the driver:

```python
pdf = act.where(F.col("spend").isNotNull()).select(*ACTIVITY_COLS).toPandas()
pdf["score"] = pdf.apply(engagement_score, axis=1)
pdf["tier"] = tiers(pdf["score"])
spark.createDataFrame(pdf[SCORE_COLS]).write.mode("overwrite").parquet(f"{WH}/crm.db/engagement_scores/dt={DT}")
```

The Spark part is fast: a one-second job reads the day's `customer_daily_activity` and sends the
**6.7 million** buyers' rows to the driver, then a two-second job writes the scores. Everything between those two
jobs runs in the PySpark script, a single Python process in the driver's YARN container. With Arrow off (the
platform's default) that process:

1. turns every collected row into a Python tuple and builds a pandas DataFrame from them;
2. calls `engagement_score` once per row (`apply(axis=1)` builds a pandas Series per row);
3. converts the DataFrame back to Python rows, pickles them in batches and sends them to the JVM
   (`createDataFrame`), which slices them into the tasks of the write.

That's about **60 µs per row**, 6 min 41 s in all, on one core. Meanwhile no job runs: the 40 executors
(160 cores) sit idle and the night ends 6.8 minutes later than before. The values are right. The work is just done
in the one place that can't be scaled out.

Every number below is what the History Server shows for the two runs, and `tests/test_scenario11_hs.py`
checks each one against its REST API (and the containers' logs, through their links).
`uv run scripts/evidence.py 11-driver-bottleneck` prints them for a running server.

## Evidence

| ID | Where in the UI | What | Value |
|---|---|---|---|
| E1 | History Server, application list | Duration, last good → incident | `9.0 min → 16 min` |
| E2 | SQL / DataFrame tab, both runs | Queries and their durations | `3 queries: 7.9 min, 33 s, 22 s → 5 queries: 7.9 min, 32 s, 22 s, 2 s, 3 s` |
| E3 | Jobs tab, Event Timeline | Jobs, and the time some job was running against the app's duration, last good → incident | `8 jobs, a job running 8.4 min of 9.0 min → 10 jobs, a job running 8.5 min of 16 min` |
| E4 | Jobs tab, incident: the last two jobs | Description, duration, and the time between them | `job 8 (toPandas at …/daily_enrichment.py:112) 1 s, job 9 (parquet at NativeMethodAccessorImpl.java:0) 2 s; 6.7 min between them` |
| E5 | SQL tab, incident: the two new queries | Durations, and the time from one's end to the other's submission | `query 3 2 s, query 4 3 s; query 4 submitted 6.7 min after query 3 ended` |
| E6 | Executors tab, Summary (all executors) | Task Time (GC Time), last good → incident | `task time (GC time) 21.2 h (27 min) → 21.3 h (27 min)` |
| E7 | SQL tab, incident, query 3: `Scan parquet` and `Filter` | Rows read, rows sent to the driver | `scan 60,960,018 rows, Filter 6,705,593 rows` |
| E8 | Stages tab, the toPandas stage; its Summary Metrics | Tasks, Input, duration; Getting Result Time | `stage 12: 166 tasks, 1804.6 MiB, 1 s; Getting Result Time median 10 ms, max 70 ms` |
| E9 | REST API `stages/12/0/taskList`: `resultSize` | The serialized task results | `166 results, 217.8 MiB in all, 165 above 1 MiB, largest 1394.5 KiB` |
| E10 | Every executor's `stderr` (Executors tab, Logs) | `Finished task … bytes result sent via BlockManager)` lines | `165 lines, 217.3 MiB` |
| E11 | The driver's `stderr` (Executors tab, driver row) | The longest stretch without a log line | `6 min 43 s without a line: Job 8 finished: toPandas at …/daily_enrichment.py:112 → Got job 9 (parquet at NativeMethodAccessorImpl.java:0)` |
| E12 | The driver's `stdout` | What it holds | `empty` |
| E13 | SQL tab, incident, query 4: `Scan ExistingRDD` (Details) and `Execute InsertIntoHadoopFsRelationCommand` | Rows, the RDD, the written output | `6,705,593 rows from MapPartitionsRDD[43] at applySchemaToPythonRDD at NativeMethodAccessorImpl.java:0; 160 files, 99.1 MiB` |
| E14 | The driver's `stderr`, at job 9's start | TaskSetManager's warning | `Stage 13 contains a task of very large size (1454 KiB). The maximum recommended task size is 1000 KiB.` |
| E15 | Stages tab, the write's stage; every executor's `stderr` | Tasks, duration; the Python workers' `Times:` lines | `stage 13: 160 tasks, 2 s; 160 PythonRunner Times lines, median total = 872 ms` |
| E16 | Environment tab, Spark Properties, last good vs incident | What differs | `same submit options` |

## Click path and what each number means

**The stages aren't slower, the application is.** 9.0 minutes on Thursday's data, **16 minutes** on Friday's
(E1). The SQL tab shows the three queries of the night before, as fast as before, and two new ones that take 2
and 3 seconds (E2). The executors did the same work: 21.2 hours of task time, then 21.3 (E6). So the 6.8 extra
minutes aren't in any query, any job or any task. On Thursday a job was running for 8.4 of the run's 9.0 minutes
(the rest is the driver's start-up, its planning between queries and the commits). On Friday it's 8.5 of
**16 minutes** (E3).

**The gap.** The Jobs tab's **Event Timeline** shows it at a glance: the bars stop after job 8 and start again
6.7 minutes later with job 9, at the far right (E4). The executors stay registered the whole time (dynamic
allocation is off), so the timeline shows no executor removed: they're there, with nothing to run. The SQL tab
shows the same thing from the queries' side: query 3 ends, and query 4 is submitted **6.7 minutes** later (E5).
Spark's UIs measure jobs, stages, tasks and queries. Time the driver spends between them, in your own code,
belongs to none of them. It only shows up as *empty space*: the app's duration minus the time anything ran.

**What runs in the gap.** Job 8's description is `toPandas at …/daily_enrichment.py:112`: PySpark names the job
after the Python call that started it (`SCCallSiteSync`), while job 9's `parquet at
NativeMethodAccessorImpl.java:0` is the usual Py4J call site of a DataFrame action. Query 3 reads
`customer_daily_activity` for the day (61 million customers), keeps the 6.7 million with a `spend`, and sends
them to the driver (E7). Query 4 writes a DataFrame whose plan starts with `Scan ExistingRDD`, an RDD named
`applySchemaToPythonRDD`: a DataFrame made from local Python data, `spark.createDataFrame(pdf)`, with exactly the
same 6.7 million rows (E13). Between `toPandas()` returning and `createDataFrame()` being called, the script did
pandas work on every row. Real Spark 3.5.9 plans and names both the same way (`reference/local/driver_bottleneck.txt`).

**The driver's logs.** In YARN cluster mode the PySpark script runs inside the driver's container, as a Python
child of the JVM (the ApplicationMaster). The driver's `stderr` (the JVM's log4j output) has no line at all for
**6 min 43 s**, from `Job 8 finished: toPandas at …` to `Got job 9 (parquet at …)` (E11). That's how a busy
driver looks in a log: not errors, silence. The JVM has nothing to do: no job, no task, no heartbeat worth an INFO
line. The script prints nothing, so the driver's `stdout`, where the Python process's output goes, is empty (E12).
Real Spark is just as quiet during the pandas work (`driver_bottleneck.txt`, the driver log of round R0).

**How the rows got to the driver.** The toPandas stage has 166 tasks, one per split of the 1.8 GiB table, and
takes a second (E8). Each task serializes its rows (about 34 bytes each) into its result: **217.8 MiB** in all,
and 165 of the 166 results are above 1 MiB (E9). A result above `spark.task.maxDirectResultSize` (1 MiB) doesn't
travel in the task's status update. The executor stores it in its BlockManager as `taskresult_<TID>` and logs
`… bytes result sent via BlockManager` (E10, one line per indirect result). The driver fetches the block with one
of its four `task-result-getter` threads, logs `Added taskresult_…` and `Removed taskresult_…`, and the task
gets a **Getting Result Time**: 10 ms at the median here (E8). The first fetch from each executor opens a
connection (`TransportClientFactory: Successfully created connection to …`). All of this is fast. The cost
comes later, on the Python side.

**The limit.** Every result counts against `spark.driver.maxResultSize`, 1 GiB by default. Tonight's 217.8 MiB
is 21 % of it. On real Spark, a job that passes it fails with `Total size of serialized results of N tasks (…) is
bigger than spark.driver.maxResultSize (…)`, and the whole application fails with it (`driver_bottleneck.txt`,
variant M, with the limit at 16 MiB). With five times the buyers (Black Friday, the CRM team's plan) the results
would be about 1.06 GiB.

**The write after it.** `createDataFrame` without Arrow pickles the rows in the driver and hands them to the JVM,
which slices them into a `ParallelCollectionRDD` of `spark.default.parallelism` (160) slices. Each task carries
its slice inside the task itself: about 42,000 rows, 1.4 MiB. The driver warns once,
`Stage 13 contains a task of very large size (1454 KiB)` (E14). The 160 tasks then run in 2 seconds, and each one
starts a Python worker on its executor to unpickle its rows (`PythonRunner: Times:`, 160 lines, E15). The driver
serializes every task before it launches it, but that's milliseconds. The large-task warning is a symptom of
`createDataFrame` on large local data, not the cost.

**What one row costs.** 6 min 41 s for 6.7 million rows is **60 µs per row**, on one core. Measured on real
Spark (local, `driver_bottleneck.txt`, variant R): turning the collected rows into the pandas DataFrame costs
25.3 µs per row, the `apply` of `engagement_score` 14.0 µs, `pd.cut` 0.16 µs, and `createDataFrame(pdf)` 19.3 µs.
Decoding the rows in the JVM costs only 0.1 µs. So two thirds of the time is moving the data in and out of pandas,
and a third is the Python function. None of it uses the executors: 160 cores wait, and the job's YARN
containers are held for nothing.

## The two runs side by side

| | Last good (dt=2026-12-10, release 2.8.1) | Incident (dt=2026-12-11, release 2.9) |
|---|---|---|
| Engagement scores | none | toPandas, pandas `apply`, createDataFrame, write |
| Queries | 3 | 5 (+ 2 s, + 3 s) |
| Executors' task time | 21.2 h | 21.3 h |
| Time with no job running | 0.6 min | 7.4 min |
| Rows to the driver | none | 6,705,593 (217.8 MiB of results) |
| App duration | 9.0 min | 16 min |

## Fix

**Compute the score with Spark expressions.** Every branch of `engagement_score` is a comparison, and `pd.cut`
is a chain of them:

```python
hours = (F.lit(DAY_END_EPOCH) - F.col("last_seen").cast("long")) / 3600
score = F.least(F.lit(10),
                F.when(F.col("events") >= 100, 4).when(F.col("events") >= 25, 3).when(F.col("events") >= 5, 2)
                 .otherwise(1)
                + F.when(F.col("spend") >= 250, 4).when(F.col("spend") >= 50, 3).when(F.col("spend") > 0, 2)
                 .otherwise(0)
                + F.when(hours <= 3, 2).when(hours <= 12, 1).otherwise(0)).cast("bigint")
tier = (F.when(score <= 3, "dormant").when(score <= 6, "casual").when(score <= 8, "engaged")
        .otherwise("champion"))

(act.where(F.col("spend").isNotNull())
    .select("customer_id", "events", "spend", score.alias("score"), tier.alias("tier"))
    .write.mode("overwrite").parquet(f"{WH}/crm.db/engagement_scores/dt={DT}"))
```

No row leaves the executors: one job reads, scores and writes, in the task threads, code-generated. On real Spark
it gives exactly the notebook's scores (`driver_bottleneck.txt`: 2,000,000 rows, 0 differ). In the simulation the
night takes **9.1 minutes** on the same cluster, and the scores' write takes about 2 seconds
(`tests/test_scenario11.py`): the step now costs seconds, not minutes, and it ends by 02:20 again. It also removes
the Black Friday risk: nothing is collected, so `spark.driver.maxResultSize` doesn't apply.

If the scoring really has to stay in Python (a model, a library), run it on the executors:
`act.mapInPandas(score_batches, schema)` applies the same pandas code to each partition's Arrow batches, in
parallel. Real Spark measures it at 4.8 µs per row on 4 local cores, against 0.4 µs for the expressions
(`driver_bottleneck.txt`, variants X and N). It isn't simulated here.

**The channel's suggestions.**

* *"Only a 1-second and a 2-second job, it can't be the release."* The jobs are short. The time is between them,
  where the UI shows nothing but a gap (E3, E4, E5). Always compare the app's duration with what ran in it.
* *"YARN was slow to give us executors."* The executors were registered before the first job and stayed (E6: the
  same task time, all of it inside jobs). The first query was submitted 11 seconds after the start, 10 on
  Thursday.
* *"More driver memory."* Nothing ran out of memory: no failure, no GC alert. The driver's work is single-threaded
  Python, CPU-bound. A bigger driver (16g, 4 cores) leaves the gap the same in the simulation. More memory only
  matters when the collected data doesn't fit, and then the answer is still not to collect it.
* *"80 executors."* The executors wait during the gap. In the simulation the gap stays 6.7 minutes with 80
  executors. It only costs twice the vcores while nothing runs.
* *"Arrow."* Here it does help, unlike in `10-python-udf`: `spark.sql.execution.arrow.pyspark.enabled` is exactly
  for `toPandas()` and `createDataFrame(pandas_df)`. On real Spark the two conversions drop from 25.3 and 19.3 µs
  per row to 0.04 and 0.27 µs (`driver_bottleneck.txt`, variant A). The `apply` stays at 14 µs per row, so the
  gap would shrink to about 1.6 minutes, still on one core, and the results would still go to the driver. A good
  quick win, not the fix. (Arrow's toPandas isn't simulated here.)
* *"Black Friday."* Four to five times the buyers means four to five times the gap (27 to 34 minutes) and 0.85 to
  1.06 GiB of results. At five times the job fails at `spark.driver.maxResultSize`, and raising the limit only moves
  the failure to the driver's memory. The native version scales with the executors.

**Repair and prevent.**

* *Tonight.* The data is right, only late. Ship the native version after comparing one day's scores with the
  pandas version's (they should match row for row). If that can't happen today, move the CRM step into its own
  Airflow task after `enrich`, so it doesn't hold the BI extract.
* *Review.* `toPandas()`, `collect()` and `createDataFrame(pandas_df)` in a scheduled job need a reason and a size
  bound. They're for small results (a few thousand rows for a report, a model's input sample), not for a table's
  worth of rows. Notebook code moves into production through a rewrite: same results, distributed.
* *Watch the job.* Alert on the app's duration minus the time in jobs, not only on the SLA. On Thursday that was
  0.6 minutes. A driver-bound step shows up there first.

## 60-second interview answer

*"After a release, a PySpark job is seven minutes slower, but every stage and every job is as fast as before. How
do you debug it?"*

> If the stages aren't slower, the time is between them, so I compare the app's duration with the time any job
> was running. Here a job was running for 8.5 of the 16 minutes. On the Jobs tab's Event Timeline there's a
> 6.7-minute gap between a toPandas job and a write, and the SQL tab shows the same gap between two queries. The
> driver's stderr has no line for 6 minutes 43 seconds: the JVM was idle, and the Python script was working. The
> release collects 6.7 million rows with toPandas, about 218 MB of task results, fetched through the executors'
> BlockManagers because each task's result is over 1 MB. Then it runs a pandas apply per row and creates a
> DataFrame again with createDataFrame. That's 60 microseconds per row on one core, while 160 executor cores wait.
> More executors or a bigger driver don't help. Arrow would cut the conversions but not the apply, and at Black
> Friday volume the results would pass spark.driver.maxResultSize. The fix is to express the score with Spark
> functions, F.when and F.least, so the work runs on the executors: the step drops to seconds and the job is back
> to 9 minutes.
