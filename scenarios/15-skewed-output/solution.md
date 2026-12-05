# Solution: `repartition("dt", "country")` gives the write one task per country, and Germany is 23 % of the day

**Root cause.** Release 2.6 partitions `events_enriched` by `dt` and `country` (BI-3107). To avoid one file per
task per country, the developer hash-partitions the rows on the partition columns first:

```python
(enriched.repartition("dt", "country")
         .write.mode("overwrite").partitionBy("dt", "country")
         .parquet(f"{WH}/analytics.db/events_enriched"))
```

`repartition(cols)` without a number hashes the rows into `spark.sql.shuffle.partitions` (2,400) partitions by
the values of those columns. Every row of the run has the same `dt`, and `country` has **25** values, so there are
25 keys. Each key's rows land in one partition, and the other 2,375 partitions get none. AQE coalesces the empty
ones away, and it can't split a big one: a repartition's partitions are what the code asked for. So the write
stage has **25 tasks**, one per country, each as big as its country's share of the day. The home market, Germany,
is **23.2 %**. One task shuffles in 90.7 GiB, sorts 935 million rows (spilling 102 GiB to disk), and writes a
29 GiB file. That takes **80 minutes**, while 159 cores sit idle. The job went from 5.4 minutes to 1.5 hours.
The output is correct, with one file per country as intended. The code is the textbook advice for `partitionBy`,
applied to a column with few, skewed values.

Every number below is what the History Server shows for the two runs, and `tests/test_scenario15_hs.py`
checks each one against its REST API (and the executors' container logs, through their links).
`uv run scripts/evidence.py 15-skewed-output` prints them for a running server.

## Evidence

| ID | Where in the UI | What | Value |
|---|---|---|---|
| E1 | History Server, application list | Duration, last good → incident | `5.4 min → 1.5 h` |
| E2 | Jobs tab, both runs | The job that writes events_enriched, and the events scan's job | `write: job 3 43 s → job 4 1.3 h; events scan: job 2 3.6 min → job 2 3.7 min` |
| E3 | Stages tab, the stage that writes the output | Tasks, Shuffle Read, Output, Spill | `stage 5: 2,400 tasks, 130.2 GiB written, no spill → stage 9: 25 tasks, 390.9 GiB shuffle read, 127.1 GiB written, 429.3 GiB spilled (disk)` |
| E4 | Stage 9, Summary Metrics, min / median / max | Duration and output records per task | `duration 1.4 min / 6.4 min / 1.3 h; output records 20,146,577 / 80,581,802 / 934,853,566` |
| E5 | Stage 9, Tasks table sorted by duration | The longest task | `task 18 (TID 7894) on executor 20: 1.3 h, 934,853,566 records / 29.0 GiB written, 90.7 GiB shuffle read, 101.9 GiB spilled (disk)` |
| E6 | SQL tab, query 0, Details: the `Exchange` under the write; the `AQEShuffleRead` above it | Partitioning, and the read's partitions | `hashpartitioning(dt, country, 2400), REPARTITION_BY_COL; AQEShuffleRead: 25 partitions` |
| E7 | SQL tab, query 0, `AQEShuffleRead`: partition data size | Total, min, median, max | `total 390.9 GiB, min 2001.3 MiB, median 7.8 GiB, max 90.7 GiB` |
| E8 | SQL tab, query 0, `Execute InsertIntoHadoopFsRelationCommand` | Written files, dynamic partitions, written output, last good → incident | `2,400 files, 1 dynamic part, 130.2 GiB → 25 files, 25 dynamic parts, 127.1 GiB` |
| E9 | SQL tab, query 0, the `Sort` under `WriteFiles` | spill size total, median, max | `spill size 1022.1 GiB (median 19.8 GiB, max 242.6 GiB)` |
| E10 | Executor 20's `stderr` (Executors tab, Logs) | The task's run and its sort's spills | `executor 20: task 18.0 in stage 9.0 (TID 7894) 02:16:00 → 03:36:15; 103 "spilling sort data of … to disk" lines, 2.3 GiB each` |
| E11 | Executors 1–8's `stderr`: the next query's `Reading File path` lines | The file read in the most splits | `country=DE/part-00018-<uuid>.c000.snappy.parquet (52 splits read on executors 1–8)` |
| E12 | Environment tab, Spark Properties, last good vs incident | What differs | `same submit options` |
| E13 | Stages tab, stage 2, Input | The day's events, last good (Cyber Monday) → incident | `4,410,438,262 records → 4,398,701,295 records` |
| E14 | SQL tab, query 2 (`customer_daily_activity`): the partial `HashAggregate`, and the query's duration | Rows out of the partial aggregation | `60,999,994 rows, 21 s → 3,778,094,708 rows, 1.2 min` |

## Click path and what each number means

**Jobs.** 5.4 minutes on Tuesday, **1.5 hours** on Wednesday (E1). The events scan is the same 3.6–3.7 minutes
(E2). The time is in the job that writes `events_enriched`. On Tuesday that was job 3, 43 s, with the sort-merge
join and the write in one stage. On Wednesday it's **job 4: 1.3 hours**, and job 3 now ends with a shuffle
instead of a write. There is a new stage boundary between the join and the write.

**Is it traffic?** No. The last good run processed Cyber Monday, 4.41 billion events, and the incident Tuesday's
4.40 billion (E13). The same 4.03 billion rows are written. What changed is how they are distributed over tasks.

**The write stage.** On Tuesday the write ran in stage 5's 2,400 tasks, about 1.7 million rows each, no spill.
On Wednesday it's **stage 9 with 25 tasks** that read 390.9 GiB from a shuffle, write 127.1 GiB and spill
**429 GiB to disk** (E3). Its Summary Metrics show 25 very unequal tasks (E4): from 20 million rows in 1.4
minutes to **935 million rows in 1.3 hours**, median 81 million. The longest task, index 18 on executor 20, read
90.7 GiB from the shuffle, sorted, spilled 102 GiB to disk and wrote 29 GiB (E5). That's 23.2 % of the day's rows
in one task. The Event Timeline shows it: 24 tasks finish between 02:17 and 02:59, then one bar runs alone until
03:36. The other 159 cores have nothing to do, because there is nothing left to split.

**Why 25.** In query 0's plan, the write's input now comes from an `Exchange` with
`hashpartitioning(dt, country, 2400), REPARTITION_BY_COL` (E6), the `repartition("dt", "country")`. A hash
partitioning sends every row with the same key to the same partition. With one `dt` and 25 countries there are
exactly 25 keys, so 25 partitions with rows and 2,375 empty ones. The `AQEShuffleRead` above it has
**25 partitions**, and its `partition data size` goes from 2.0 GiB to **90.7 GiB**, median 7.8 GiB (E7). AQE
coalesced the empty partitions away. It doesn't print `coalesced` here because each of the 25 is a single reducer,
bigger than the 64 MB target. It can't split the 90.7 GiB one: AQE only splits skewed partitions of joins and of
the `REBALANCE` hint, never a `repartition`'s. Real Spark 3.5.9 shows the same: `REPARTITION_BY_COL`, and all of
the biggest country's rows in one task (19.1 % of them over 200 countries, `reference/local/skewed_output.txt`,
variant C).

**One file per country, as intended.** The write node reports **25 files and 25 dynamic partitions** (E8),
against 2,400 files in one partition on Tuesday. To find out which country task 18 wrote: the next query reads the
day back, and the executors' `stderr` name each file they read. The file read in the most splits is
`country=DE/part-00018-…` (E11). `part-00018` is the write's task 18: Germany. (The files end in `.c000`, as a
partitioned write's do.)

**The spill is the sort before the write.** `partitionBy` needs the rows sorted by the partition columns (the
`Sort [dt ASC NULLS FIRST, country ASC NULLS FIRST]` under `WriteFiles`). Each write task sorts everything it
holds, all of it one country. The Sort's `spill size` is **1022 GiB** in total, with **242.6 GiB in Germany's
task** (E9). A task gets 2.4 GiB of execution memory on a 16 GiB, 4-core executor, so it spills over and over.
Executor 20's `stderr` shows task 18 running from 02:16:00 to 03:36:15, with **103** "spilling sort data of
2.3 GiB to disk" lines (E10).

**Nothing else changed.** The Spark properties are the same in both runs (E12). Release 2.6 changed two lines of
code.

**A side effect in query 2.** `customer_daily_activity` aggregates per customer. On Tuesday its scan's partial
`HashAggregate` turned 4.04 billion rows into **61 million**. The files came from the join's `customer_id`
shuffle, so each file held whole customers, and partial aggregation collapsed them. On Wednesday it outputs
**3.78 billion rows** (E14): each country's file holds all of that country's customers in no particular order,
so a split sees each customer about once. The query's shuffle grows from 1.3 GiB to 83 GiB, and the query takes
1.2 min instead of 21 s. Partitioning a table changes who reads it cheaply.

## The two runs side by side

| | Last good (dt=2026-11-30, release 2.5) | Incident (dt=2026-12-01, release 2.6) |
|---|---|---|
| Write | `partitionBy("dt")` in the join's stage | `repartition("dt", "country")` + `partitionBy("dt", "country")` |
| Write stage | stage 5, 2,400 tasks, ~1.7 M rows each | stage 9, 25 tasks, 20 M – 935 M rows each |
| Longest write task | seconds | 1.3 h (Germany, 23.2 %), 102 GiB spilled to disk |
| Files written | 2,400 (one directory) | 25 (one per country) |
| `customer_daily_activity` partial aggregate | 61 M rows, 21 s | 3.78 B rows, 1.2 min |
| App duration | 5.4 min | 1.5 h |

## Fix

**Spread each country over several tasks.** Add a salt to the repartition, so that every country becomes 32
keys:

```python
salt = F.pmod(F.hash("event_id"), F.lit(32))
(enriched.repartition("dt", "country", salt)
         .write.mode("overwrite").partitionBy("dt", "country")
         .parquet(f"{WH}/analytics.db/events_enriched"))
```

Now there are 25 x 32 = 800 keys. Germany is spread over 32 of them, about 29 million rows each. The plan shows
`hashpartitioning(dt, country, pmod(hash(event_id, 42), 32), 2400), REPARTITION_BY_COL`, the form real
Spark 3.5.9 prints for it (`skewed_output.txt`, variant G). In the simulation the write stage has 679 tasks, the
longest about 3 minutes, and the night takes **10.6 minutes** with **796 files**: 19 MiB to 989 MiB, median 82 MiB
(`tests/test_scenario15.py`).

It's twice Tuesday's 5.4 minutes, and that's the price of the new layout. The `repartition` adds a full shuffle of
the day (stage 5 now writes 391 GiB of shuffle data, 1.9 min instead of 43 s), and query 2 keeps losing its
customer clustering. Choose the salt by size: more salts mean smaller tasks but more, smaller files for the small
countries. A salt in proportion to each country's share is better still.

**Or let AQE size it.** Spark 3.2+ has a hint for exactly this: `REBALANCE`. It shuffles by the columns
(`REBALANCE_PARTITIONS_BY_COL`), and AQE splits the partitions that come out too big into pieces of about
`spark.sql.adaptive.advisoryPartitionSizeInBytes` and coalesces the small ones. On Spark 3.5.9 the same write
came out as `AQEShuffleRead coalesced and skewed`, 11 partitions split into 35, and the biggest task holding
3.2 % of the rows (`skewed_output.txt`, variant F). From PySpark it needs SQL: `DataFrame.hint("rebalance",
"dt", "country")` passes the names as strings, which the hint rejects ("REBALANCE Hint parameter should include
columns"), and PySpark refuses `Column` arguments:

```python
enriched.createOrReplaceTempView("enriched")
spark.sql("SELECT /*+ REBALANCE(dt, country) */ * FROM enriched") \
     .write.mode("overwrite").partitionBy("dt", "country").parquet(...)
```

Raise `advisoryPartitionSizeInBytes` (for example to `512m`) for this write, so the files aren't 64 MB pieces.
The simulator doesn't model AQE's skew splits yet, so this option is checked on real Spark but not simulated.

**Ask whether the layout is worth it.** The dashboards want to read one country. `partitionBy("dt")` with the rows
sorted by country inside each file (`sortWithinPartitions("country")` before the write) lets Parquet's row-group
statistics skip the other countries, without 25 directories, without the extra shuffle, and without changing
query 2's input. That isn't simulated here, but it's often the better design for a column with few, skewed
values.

**The channel's suggestions.**

* *Cyber Monday.* The last good run was the bigger day (E13).
* *More memory.* Germany's task gets the same 935 million rows. With `--executor-memory 24g` the night still
  takes **87 minutes** (verified in the simulation). Memory changes how often the sort spills, not who sorts.
* *More shuffle partitions.* 25 keys hash into 25 partitions, whether there are 2,400 or 4,800 of them. With
  `spark.sql.shuffle.partitions=4800`: **86 minutes** (verified).
* *`maxRecordsPerFile`.* The same task writes the extra files. With `spark.sql.files.maxRecordsPerFile=50000000`
  Germany's task writes 19 files, `part-00018-….c000` to `….c018`, and the night takes **91 minutes** (verified).
  It fixes the file size, not the task.
* *Remove the `repartition`.* The write runs in the join's 2,400 tasks again. Their rows come from the
  `customer_id` shuffle, so each holds every country, and each writes one file per country: **60,000 files** a
  day, with Spark's partitioned-write sort keeping it to one open file at a time. The tasks are fast, but the
  driver commits the files one by one at the end of the job (FileOutputCommitter v1): about 5.5 minutes, and the
  night takes **12.5 minutes** (verified). The NameNode and every reader then pay for 2,400 files of a few MB per
  country and day (Scenario 04). Real Spark wrote 9,590 files from 48 tasks over 200 countries in the same
  situation (`skewed_output.txt`, variant B).

**Repair and prevent.**

* *Tonight.* The data is right, only late. Ship the salted repartition (or roll the release back to
  `partitionBy("dt")` while BI's dashboards fall back to a filter on `country`).
* *Review.* `repartition(col)` before `partitionBy(col)` is right when the column has many values of similar size,
  and wrong when it has a few skewed ones. Ask in review: how many distinct values does the expression have in a
  day, and what share does the biggest one have? `SELECT country, count(*) ... GROUP BY 1` on yesterday's data
  answers it in seconds.
* *Test with production shape.* A CI run on a 1 % sample keeps the shape (25 keys, 23 % in one). A check on the
  write stage's task skew (max / median output records > 10) fails the build before production does.
* *Watch the job.* Alert on the write stage's longest task against its median, and on the app duration. 24 of 25
  tasks done for an hour is a pattern an alert can recognize.

## 60-second interview answer

*"After a release that changed how a table is partitioned, the Spark job runs for an hour and a half, stuck on
the last task of the write stage. How do you debug it?"*

> I open the stage that's stuck. It has only 25 tasks, and the Summary Metrics show one task writing 935 million
> rows, 23 % of the day, while the median task writes 80 million. The others finished in minutes, so 159 cores
> are idle. In the SQL tab the write's input comes from an Exchange with `hashpartitioning(dt, country, 2400),
> REPARTITION_BY_COL`: the release added `repartition("dt", "country")` before `partitionBy`, to get one file per
> country. `dt` is constant and `country` has 25 values, so there are 25 keys: 25 non-empty partitions,
> AQE coalesces the rest away, and it doesn't split a repartition's partitions. Germany is the biggest shop, so one
> task sorts and writes a quarter of the data and spills 100 GiB. More memory, more shuffle partitions or
> maxRecordsPerFile don't change who holds those rows, and dropping the repartition gives 60,000 small files
> and a slow commit. The fix is to add a salt to the repartition, or to use the REBALANCE hint so AQE splits big
> partitions, accepting the extra shuffle. In review I'd check the column's cardinality and skew before
> repartitioning on it.
