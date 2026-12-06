# Solution: five Python calls per row, outside the JVM, where CPU time can't see them

**Root cause.** Release 2.8 computes the four new UTM columns and the decoded `campaign` with a row-at-a-time
Python UDF, called five times per row:

```python
@F.udf("string")
def utm_param(url, name):
    if url is None:
        return None
    values = parse_qs(urlsplit(url).query).get(name)
    return values[0].lower() if values else None

events.where(~F.col("is_bot")).select(..., *(utm_param("page_url", F.lit(f"utm_{n}")).alias(UTM_COLUMN[n])
                                                for n in UTM), "dt")
```

Spark can't run Python inside the JVM. The optimizer (`ExtractPythonUDFs`) moves the five calls into a
`BatchEvalPython` node. For every task, the executor starts a Python worker and streams the arguments of every row
to it through a local socket, pickled in batches of 100 rows. The worker unpickles each row, calls `utm_param` five
times (`urlsplit` and `parse_qs` on the same URL each time) and pickles the five results back. The JVM then rebuilds
the row. That's **4.13 billion rows**, 897 GiB sent and 77 GiB returned, about **24 µs per row** on top of the
enrichment's own work. The scan stage's task time went from 9.4 to 36.5 hours. The night went from 5.9 to
**16.3 minutes**. The values are right, they're just computed in the wrong place.

Executor CPU time didn't move because Spark measures only the CPU of the thread that runs the task. The Python
worker is another process, and the part of the plan below the Python node (the Parquet scan and the bot filter)
runs in another thread of the task, the one that feeds the worker. The task thread mostly waits for the worker's
results.

Every number below is what the History Server shows for the two runs, and `tests/test_scenario10_hs.py`
checks each one against its REST API (and the executors' container logs, through their links).
`uv run scripts/evidence.py 10-python-udf` prints them for a running server.

## Evidence

| ID | Where in the UI | What | Value |
|---|---|---|---|
| E1 | History Server, application list | Duration, last good → incident | `5.9 min → 16 min` |
| E2 | SQL / DataFrame tab, both runs | Queries and their durations | `3 queries: 4.8 min, 32 s, 22 s → 3 queries: 15 min, 32 s, 20 s` |
| E3 | Stages tab, stage 2 (the events scan) | Tasks, Input, duration, last good → incident | `5,216 tasks, 518.6 GiB, 3.7 min → 5,205 tasks, 519.8 GiB, 14 min` |
| E4 | Stage 2, Summary Metrics | Task Duration median / max, GC Time median | `duration 7 s / 12 s, GC 0.1 s → duration 27 s / 43 s, GC 0.3 s` |
| E5 | Executors tab, Summary (all executors) | Task Time (GC Time), last good → incident | `task time (GC time) 13.1 h (15 min) → 40.4 h (29 min)` |
| E6 | REST API `/api/v1/applications/<app-id>/stages`: `executorRunTime`, `executorCpuTime` (the dashboard's numbers) | Run and CPU time, every stage and stage 2 | `all stages: run 13.0 h, CPU 9.5 h → run 40.3 h, CPU 9.4 h; stage 2: run 9.4 h, CPU 7.1 h → run 36.5 h, CPU 6.9 h` |
| E7 | SQL tab, incident, query 0: `BatchEvalPython` | Its metrics | `data sent to Python workers 897.4 GiB, data returned 76.5 GiB, 4,133,851,247 rows` |
| E8 | SQL tab, incident, query 0, Details: `BatchEvalPython`'s Arguments | The UDF calls and their results | `[utm_param(page_url, utm_source), utm_param(page_url, utm_medium), utm_param(page_url, utm_campaign), utm_param(page_url, utm_term), utm_param(page_url, utm_content)], [pythonUDF0, pythonUDF1, pythonUDF2, pythonUDF3, pythonUDF4]` |
| E9 | SQL tab, query 0: the `WholeStageCodegen` nodes of stage 2 | Duration (total), last good → incident | `WholeStageCodegen (3) 8.70 h → WholeStageCodegen (3) 68.25 h, WholeStageCodegen (4) 35.49 h` |
| E10 | Every executor's `stderr` (Executors tab, Logs), incident | `PythonUDFRunner: Times:` lines | `5,205 lines, 160 with boot > 0, median total = 26,297 ms` |
| E11 | SQL tab, query 0: the bot `Filter`; `Execute InsertIntoHadoopFsRelationCommand` | Rows into the enrichment, `events_enriched` written, last good → incident | `4,124,684,465 rows, 130.9 GiB → 4,133,851,247 rows, 135.3 GiB` |
| E12 | Environment tab, Spark Properties, last good vs incident | What differs | `same submit options` |
| E13 | Stages tab, stage 2, Input | The day's events, last good (Monday) → incident (Tuesday) | `4,435,144,593 records → 4,445,001,364 records` |
| E14 | SQL tab, query 0: the events `Scan parquet` | `scan time` (total), last good → incident | `3.75 h → 3.89 h` |

## Click path and what each number means

**Where the time went.** 5.9 minutes on Monday's data, **16 minutes** on Tuesday's (E1). The SQL tab shows the
same three queries (E2). The two aggregates take as long as before. Query 0, the one that writes
`events_enriched`, grew from 4.8 to **15 minutes**. In its jobs, stage 2 (the scan of the day's events, the bot
filter and the broadcast join with the page catalog) took 3.7 minutes and now takes **14 minutes**, over the same
number of tasks and the same 519 GiB of input (E3). The median task took 7 seconds and now takes 27 (E4). The
Executors tab adds it up: 13.1 hours of task time, now **40.4 hours** (E5).

**Not more data, not HDFS.** Tuesday has 0.2 % more events than Monday (E13), and the same 4.1 billion rows go
into the enrichment (E11). The Spark properties are the same (E12). The events scan's `scan time`, the time the
tasks spent reading Parquet, barely moved: 3.75 h, then 3.89 h (E14). If HDFS were slow, that's the number that
would grow.

**What's new in the plan.** Query 0 of the incident has a node the last good run doesn't have,
`BatchEvalPython`, between the bot filter and the broadcast join (E7). Its Details list five calls of
`utm_param(page_url, …)`, one per UTM parameter (E8), and its `number of output rows` is the filter's 4.13 billion.
Every row goes to Python and back. Real Spark 3.5.9 plans it the same way: a `Project` below the node keeps the
row's columns, the node appends `pythonUDF0` … `pythonUDF4`, and a `Project` above renames them
(`reference/local/python_udf.txt`, plan B). The stage's DAG visualization shows the node's box too.

**What one row costs.** 897.4 GiB sent for 4.13 billion rows is **233 bytes per row**. `ExtractPythonUDFs` sends
each distinct argument once per row: the page URL (about 150 characters, pickled in 155 bytes) and the five
literals. `utm_source`, `utm_medium`, … are sent as strings with *every row*, 76 bytes, a third of the traffic. The
worker sends back 20 bytes per row, five results that are mostly `None`. Stage 2's task time grew by 27.1 hours.
That's **23.6 µs per row**, or 4.7 µs per call: the pickling both ways, the socket, CPython's loop, and `urlsplit` +
`parse_qs` + `lower` on the same URL five times. On real Spark (local, 4 cores), a Python UDF that returns `None`
without doing anything already costs 1.4 µs per row, plus 8 ns per byte sent. The release's function adds about
3.9 µs per call (`reference/local/python_udf.txt`).

**Why CPU time stayed flat.** A task's Executor CPU Time is the CPU time of the JVM thread that runs it
(`ThreadMXBean.getCurrentThreadCpuTime`). With a Python UDF the task uses three threads of execution:

* a **writer thread** in the executor ("stdout writer for python") runs the plan below the node (the Parquet
  scan, the filter, the projection) and pickles the arguments into the socket;
* the **Python worker**, a separate process forked by `pyspark.daemon`, runs `utm_param`;
* the **task thread** reads the results back, joins each one with its row (kept in a queue in the JVM), and runs
  the rest of the stage: the broadcast join, the shuffle write.

Only the third one is counted. It lost the scan's CPU to the writer thread and gained the row rebuilding, and the
two roughly cancel: 7.1 h of CPU for stage 2 before, 6.9 h now, for 9.4 h and then **36.5 h** of run time (E6).
Real Spark shows the same thing (`python_udf.txt`, median per row: 1,378 ns of CPU with the native regexp,
1,400 ns with three Python UDFs, for 1,709 and 15,212 ns of run time). The CPU is spent all the same: the Python
workers run on the same hosts and cores as the executors, 160 of them at a time. No Spark metric counts it.
So a large gap between run time and CPU time means "the task waits for something": Python, I/O, a lock. It doesn't
mean the cluster was idle.

**The executors' logs.** Every executor's `stderr` has one `PythonUDFRunner: Times:` line per task of stage 2, the
worker's report when it sent its last result: 5,205 lines (E10). The median `total` is 26.3 s, about the task's
duration (27 s, E4): the task lasts as long as its Python worker. 160 lines have a positive `boot` of about 400 ms,
a new worker forked for the first task on each of the 40 × 4 cores. The later tasks reuse an idle worker
(`spark.python.worker.reuse`), and their `boot` is negative: it's measured from when the worker became idle, before
the task started. Real Spark prints the same lines (`python_udf.txt`, the executor log).

**The codegen durations don't add up, and that's expected.** On Monday stage 2 had one whole-stage-codegen
pipeline, WholeStageCodegen (3), 8.70 hours in all. On Tuesday the Python node splits it in two, one on each side
(E9). WholeStageCodegen (4), above the node, reports 35.49 hours, about the stage's task time. WholeStageCodegen
(3), below it, reports **68.25 hours**, almost twice the time all the tasks took. It runs in the writer thread,
which can only get ahead of the worker by what the socket buffers hold (a few MB), so it ends just before the
task does. And its time is counted twice: at the end of the input, the batching iterator above it asks
`hasNext` twice, and the pipeline adds its elapsed time at each `false`. Real Spark shows the same (`python_udf.txt`,
plan B: WholeStageCodegen (3) 109.8 s, (4) 59.0 s, for 61.7 s of tasks). Neither number is the scan's cost.
Don't read a codegen duration under a Python node as time spent scanning.

## The two runs side by side

| | Last good (dt=2026-12-07, release 2.7.1) | Incident (dt=2026-12-08, release 2.8) |
|---|---|---|
| UTM columns | `campaign` (native `regexp_extract`, not decoded) | five, from `utm_param`, a Python UDF |
| Stage 2 plan | one codegen pipeline | `BatchEvalPython` between two pipelines |
| Sent to Python | nothing | 897.4 GiB, 233 bytes per row |
| Stage 2 | 3.7 min, run 9.4 h, CPU 7.1 h | 14 min, run 36.5 h, CPU 6.9 h |
| App duration | 5.9 min | 16.3 min |

## Fix

**Use Spark's built-in functions.** Spark SQL can parse a URL's query string, decode it and lower-case it:

```python
def utm(name):
    return F.lower(F.url_decode(F.parse_url("page_url", F.lit("QUERY"), F.lit(f"utm_{name}"))))

events.where(~F.col("is_bot")).select(..., *(utm(n).alias(UTM_COLUMN[n]) for n in UTM), "dt")
```

`parse_url`, `url_decode` and `lower` run in the JVM, in the task thread, with no Python node and no
serialization. On real Spark they give the same values as `utm_param` (`python_udf.txt`: 20,000 URLs agree). In the
simulation the night takes **9.0 minutes** on the same 40 executors (`tests/test_scenario10.py`), so it ends by
02:19, inside the SLA. Stage 2's run time goes from 36.5 h to 17.4 h. Its CPU time goes **up**, from 6.9 h to
14.7 h, because the work now runs on the task thread, where Spark can see it.

It still costs about 3 minutes more than Monday, and that's the real price of the four new columns. `ParseUrl`
isn't code-generated (it's a `CodegenFallback`, so the `Project` that computes the columns is outside the codegen
pipeline). Each call parses the whole URL into a `java.net.URI`: 1.6 µs per value on the local box, five times per
row. If those 3 minutes matter, there are cheaper options, but none of them is simulated or checked here. One is
the job's old approach, one `regexp_extract` per parameter, which cost about a third of that per column locally,
before decoding. Another is to have the ingestion job store the UTM parameters as columns once.

One difference to check before you ship it: on Spark 3.5, `url_decode` throws on a malformed escape (`%zz`, or a
`%` at the end), where Python's `unquote` leaves it as it is. The task would fail. Count the URLs with a `%` that
isn't followed by two hex digits first. Spark 4.0 adds `try_url_decode`, which returns NULL instead.

**The channel's suggestions.**

* *HDFS was slow, CPU is flat.* The scan time and the input are the same (E14, E3). CPU time is flat because the
  new work isn't on the task thread. The executors weren't idle, they were waiting on their Python workers.
* *Port the job to Scala.* The job was PySpark on Monday too, and took 5.9 minutes. In a DataFrame job, Python
  only builds the plan in the driver. Everything runs in the JVM except Python UDFs. Remove the UDF and the job is
  as fast as Scala. A rewrite would only help because the rewrite wouldn't have a Python UDF.
* *Arrow.* `spark.sql.execution.arrow.pyspark.enabled` affects `toPandas()` and `createDataFrame(pandas_df)`, not
  UDFs. With it the plan and the run are the same (16.3 minutes in the simulation; on real Spark, plan C equals plan
  B, `python_udf.txt`). The setting that does change UDFs is `spark.sql.execution.pythonUDF.arrow.enabled` (Spark 3.4+). It makes
  `@udf` an Arrow-optimized UDF (`ArrowEvalPython`, eval type 101), but only for UDFs created after it's set. It's
  **slower** here: **19.7 minutes**. Arrow batches the transfer, but the function still runs once per value, and each
  batch is converted from Arrow to pandas to Python objects and back (real Spark: 18,828 against 15,212 ns per
  row).
* *A pandas UDF.* `@pandas_udf("string")` with `url.map(utm_param)` inside is still one Python call per value, plus
  the pandas conversion: **19.1 minutes** in the simulation (real Spark: 17,990 ns per row). A pandas UDF is fast
  when its body is a vectorized pandas or NumPy operation, not a loop over a row function.
* *80 executors.* **8.8 minutes** in the simulation: twice the task slots for the same 36.5 hours of task time. That's
  2 × 40 × 4 vcores for 8.8 minutes, about 47 vcore-hours, against 24 for the fix and 16 on Monday. It also takes
  twice the job's share of the `etl` queue. It's a stopgap, and it costs more than the slow night.

**Repair and prevent.**

* *Tonight.* The data is right, only late. Ship the built-in functions after the malformed-escape check, or keep
  release 2.8 one more night if the check finds bad URLs.
* *Review.* A `@udf` in a job over billions of rows needs a reason. Look for a built-in first: Spark SQL has
  hundreds, including `parse_url`, `url_decode`, `regexp_extract`, `split`, `str_to_map`, `from_json`, `date_format`.
  If Python is really needed, prefer a pandas UDF whose body is vectorized, and pass constants as Python closures,
  not as `F.lit` arguments that are sent with every row.
* *Test.* Run `df.explain()` on the job's queries in CI, and fail on `BatchEvalPython` or `ArrowEvalPython` in a job
  that isn't allowed to have them.
* *Watch the job.* Alert on run time against CPU time per stage, not only on the SLA. A scan stage whose run time is
  four times its CPU time is waiting for something.

## 60-second interview answer

*"After a release, a PySpark job takes almost three times as long. The executors' CPU time is the same, so
someone blames HDFS. How do you debug it?"*

> I compare the slow run with the last good one in the SQL tab. One query grew from 5 to 15 minutes, and in it
> the scan stage, with the same input, the same rows and the same scan time. So it's not the data and not HDFS. The
> new plan has a `BatchEvalPython` node between the filter and the join: the release added a Python UDF that's
> called five times per row. Its metrics say 4.1 billion rows and 900 GB sent to Python workers, 233 bytes per
> row, a third of it the parameter names passed as literals. Each row is pickled, sent through a socket to a
> Python process, parsed in CPython five times, and pickled back: about 24 microseconds per row. CPU time didn't
> move because Spark only measures the task thread. The UDF runs in a separate Python process, and the scan runs
> in a writer thread that feeds it. The executor logs show one Python worker `Times` line per task, about as long
> as the task. Arrow settings or a pandas UDF don't help, because the function is still called once per value. The
> fix is built-in functions, `parse_url`, `url_decode` and `lower`, which keep the work in the JVM. The job goes back
> to 9 minutes, and now the CPU time shows the real cost of parsing five parameters out of every URL.
