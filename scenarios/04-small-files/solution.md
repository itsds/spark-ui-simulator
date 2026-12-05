# Solution: the events now arrive in 864,000 small files, and every reader pays for each one

**Root cause.** On 2026-11-24 at 00:00 UTC the ingestion team replaced the hourly batch that wrote
`web.db/events` with a **Structured Streaming** query (INGEST-812): Kafka → parse →
`withWatermark("ingest_ts", "5 minutes").dropDuplicatesWithinWatermark(["event_id"])` → Parquet file sink,
`partitionBy("dt")`, a 20-second trigger. The dedup is a stateful operator. It shuffles each micro-batch by
`event_id` into `spark.sql.shuffle.partitions` partitions, the default **200**, which the query's checkpoint then
fixes for good. The sink writes one file per partition per micro-batch. 86,400 s / 20 s = 4,320 micro-batches a
day, so **864,000 files a day of ~1.6 MiB** (about 5,100 rows each). The hourly batch wrote the same rows as 4,300
files of ~284 MiB. Same table, same schema, same partitioning, as the announcement said. Only the files are
different.

The enrichment reads the day's directory and pays for every file three times:

1. **The driver lists them.** `spark.read…parquet(".../dt=2026-11-24")` lists the directory on the driver before
   the query exists: **52 seconds**, in no job and no stage.
2. **The scan opens them.** Spark packs files into splits of up to `maxPartitionBytes` (256 MiB here), but each
   file counts 4 MiB more (`openCostInBytes`). So a split holds ~46 files and ~75 MiB of data instead of 256 MiB:
   **18,908 tasks instead of 5,203**. Each task opens ~46 files and reads ~46 footers, and that cost is per file,
   not per byte.
3. **The files are bigger per row.** Each small file has its own dictionaries and footer: 15 % more bytes per row.

The job got 1.5 minutes slower (5.5 → 7.0 min), and its output is correct. The bigger bill goes to HDFS: 864,000
files and 864,000 blocks a day, kept forever in the NameNode's heap.

Every number below is what the History Server shows for the two runs. `tests/test_scenario04_hs.py` checks each
one against its REST API (and the driver's and an executor's container logs, through their links).
`uv run scripts/evidence.py 04-small-files` prints them for a running server.

## Evidence

| ID | Where in the UI | What | Value |
|---|---|---|---|
| E1 | History Server, application list | Duration, last good → incident | `5.5 min → 7.0 min` |
| E2 | Jobs tab, both runs | The events scan's job (stage 2) and all the other jobs together | `job 2: 3.7 min → 4.2 min; the other jobs 1.4 min → 1.4 min` |
| E3 | SQL tab, query 0's Submitted, against the application's start (Jobs tab, Event Timeline) | Application start → query 0 submitted, last good → incident | `11.2 s → 62.9 s` |
| E4 | Stages tab, stage 2 | Tasks, Input | `5,203 tasks, 516.3 GiB / 4,415,440,775 records in → 18,908 tasks, 532.4 GiB / 4,431,208,521 records in` |
| E5 | Stage 2, Summary Metrics, median | Duration, Input Size / Records per task | `7 s, 110.3 MiB / 921,196 records → 2 s, 30.7 MiB / 249,840 records` |
| E6 | SQL tab, query 0, the events `Scan parquet` | number of files read / size of files read, scan time total | `4,300 files / 1192.5 GiB, scan time 3.77 h → 864,000 files / 1372.9 GiB, scan time 5.32 h` |
| E7 | The same node: size of files read / number of output rows | File bytes per row | `290.0 B → 332.7 B per row` |
| E8 | The driver's `stderr` (Executors tab, `driver`, Logs) | The events directory's listing | `"It took 51840 ms to list leaf files for 1 paths." (last good: 258 ms)` |
| E9 | Executor 1's `stderr` | Its stage-2 tasks and the events files they opened (`Reading File path` lines) | `executor 1: 122 stage-2 tasks opened 152 events file ranges → 473 tasks opened 21,649 files (45.8 per task)` |
| E10 | SQL tab, query 0, the events `Exchange` | Blocks read by the 2,400 reduce tasks (remote + local), fetch wait time median | `12,338,400 → 45,379,200 blocks read (5,141 → 18,908 per reduce task); fetch wait time median 345 ms → 447 ms` |
| E11 | SQL tab, query 0, the events `Scan parquet` | metadata time, last good → incident | `3 ms → 375 ms` |
| E12 | Environment tab, Spark Properties, last good vs incident | What differs | `same submit options` |
| E13 | Executor 1's `stderr`, the events files' names | Lines, distinct uuids, name pattern, part numbers | `last good: 152 lines, 1 uuid (part-NNNNN-<uuid>.c000.snappy.parquet), part numbers 00017–04231; incident: 21,649 lines, 21,649 uuids (part-NNNNN-<uuid>.c000.snappy.parquet), part numbers 00000–00199` |

## Click path and what each number means

**Application list and Jobs.** 5.5 min on Tuesday, **7.0 min** on Wednesday (E1). Only one job grew: **job 2**,
the events scan (stage 2), 3.7 → 4.2 min. The other seven jobs take 1.4 min together in both runs (E2). That's
30 seconds of the 88. The rest is **outside every job**. The jobs add up to 305 s of Tuesday's 333 s, but to
only 339 s of Wednesday's 421 s. The **Event Timeline** shows it: the executors were all added by 7 s in both
runs, and then nothing happens until job 0. Query 0 was submitted **62.9 s** after the application started,
against 11.2 s on Tuesday (E3).

**What the driver did in that minute.** The driver's `stderr` says it: `It took 51840 ms to list leaf files for 1
paths.`, against 258 ms on Tuesday (E8). `spark.read.parquet(path)` builds an `InMemoryFileIndex`, which lists
every file under the path right away, on the driver, before the DataFrame is even used. On HDFS that's one
`listLocatedStatus` iterator over the directory, and the NameNode returns 1,000 entries per call
(`dfs.ls.limit`). So it took 864 calls back to back, file statuses and block locations, about 60 ms each on a busy
NameNode. That is the hdfs-ops audit log entry, 02:10:17 to 02:11:09. No job, stage or SQL metric contains it.
The scan's `metadata time` grew from 3 ms to only **375 ms** (E11). That metric is the scan looking up its files in
the index's cache at planning time, not the listing, which was over before the query existed.

**Is it traffic?** No. Stage 2 read **4.43 billion records**, against 4.42 billion on Tuesday, +0.4 % (E4). The
input bytes grew 3 % and the files' bytes 15 % (E6), but that's per row: **332.7 bytes of Parquet per row instead
of 290.0** (E7). A file of 5,000 rows has its own dictionary pages for every column and its own footer, so it
encodes the same values in more bytes than a row group of a million rows. Columns like `user_agent` (3.7x),
`region` (2.2x) and `page_id` (2.0x) grow the most (measured on Spark 3.5.9,
`reference/local/small_files.txt`). The enrichment reads few of those columns: +2 %, plus a ~6 KB footer per file.

**More tasks, smaller ones, same work.** Stage 2 ran **18,908 tasks instead of 5,203** (E4). The median task reads
**30.7 MiB in 2 s** instead of 110.3 MiB in 7 s (E5). A task reads a quarter of the data in a third of the time,
so per byte it's slower. The scan's `scan time` total went from 3.77 h to **5.32 h** for 15 % more bytes (E6).
The extra 1.55 hours of task time, over 860,000 extra files, is about 6.5 ms per file opened: the NameNode's
`getBlockLocations`, a DataNode connection, a footer read and a reader set up, for 1.6 MiB of data. Spread over
160 cores, that's the stage's 30 extra seconds.

**Why ~46 files per task.** `number of files read` is **864,000**, 1372.9 GiB, so 1.6 MiB per file on average
(E6). Executor 1's `stderr` shows its 473 stage-2 tasks opening **21,649 files, 45.8 per task** (E9). On
Tuesday its 122 tasks opened 152 ranges of 4,300 files, about one each. The driver logged how Spark packs them:
`Planning scan with bin packing, max size: 268435456 bytes, open cost is considered as scanning 4194304 bytes.`
Spark sorts the files by size, largest first, and `FilePartition.getFilePartitions` fills splits up to
`maxSplitBytes` = `min(maxPartitionBytes, max(openCostInBytes, (bytes + files × openCost) / cores))`, 256 MiB
here. Each file adds its size **plus 4 MiB**. A 1.6 MiB file "costs" 5.6 MiB, so 256 MiB holds ~46 files:
~75 MiB of data and ~180 MiB of open cost. That's what the open cost is for. It estimates that opening a file
costs as much time as reading 4 MB, so splits of many small files don't pile up too many opens in one task.
Without it, a task would get 160 files.

**The shuffle after it barely notices.** Every stage-2 task writes a map output with a block for each of the 2,400
reduce partitions. So the join stage's tasks now fetch **18,908 blocks each instead of 5,141**: 45 million
blocks in total (E10). The bytes are the same (296.8 GiB against 295.9). The blocks are just smaller, and the
fetch wait median grew from 345 to 447 ms. The join stage takes 45 s against 44 s. Small shuffle blocks become a
problem with tens of thousands of map tasks or slow disks. Here they're a footnote.

**Nothing else changed.** The Spark properties are identical (E12). Even the plan is the same: `Location:
InMemoryFileIndex […/web.db/events/dt=2026-11-24]`, the same columns and filters.

**Who wrote the files.** The executor logs name every file (E13). On Tuesday all 4,300 files share **one uuid**,
`part-00034-de292a93-….c000.snappy.parquet`. That's a batch `DataFrameWriter` job: `FileFormatWriter` puts the
write job's uuid in every name, part numbers 00000–04299, one per write task. On Wednesday **every file has its
own uuid**, `part-00059-f9356d65-….c000.snappy.parquet`, and the part numbers stop at **00199**. (Both end in
`.c000`: a writer that partitions by `dt` names its files like that; an unpartitioned table's are `-c000`.) That's Structured Streaming's file sink (`ManifestFileCommitProtocol`, a random uuid per
file). Its micro-batches each write 200 files, partitions 0–199 of a 200-partition shuffle: the default
`spark.sql.shuffle.partitions`. Real Spark 3.5.9 writes exactly that for a `dropDuplicatesWithinWatermark`
stream into a Parquet sink (`reference/local/small_files.txt`, section 1). It also keeps the sink's
`_spark_metadata` log at the table root, where the enrichment, reading `dt=…` with `basePath`, never looks.

## The two runs side by side

| | Last good (dt=2026-11-23) | Incident (dt=2026-11-24) |
|---|---|---|
| Writer of `web.db/events` | hourly batch job | streaming file sink, 20 s trigger, 200 partitions |
| The day's files | 4,300 × 284 MiB, one write-job uuid | 864,000 × 1.6 MiB, a uuid per file, part-00000…00199 |
| Rows / file bytes per row | 4.415 B / 290.0 B | 4.431 B / 332.7 B |
| Driver listing (before query 0) | 0.3 s | 51.8 s |
| Stage 2 | 5,203 tasks, median 7 s, 110 MiB | 18,908 tasks, median 2 s, 31 MiB, ~46 files each |
| Scan time total | 3.77 h | 5.32 h |
| Join stage (stage 5) | 5,141 blocks per task, 44 s | 18,908 blocks per task, 45 s |
| App duration | 5.5 min | 7.0 min |
| NameNode objects added for the day | ~17,200 (4,300 files of 3 blocks) | ~1,730,000 (864,000 files of 1 block) |

## Fix

**The writer has to change, not the reader.** The enrichment can't make 864,000 files cheap. It can only spread
their cost differently (see the suggestions below). Ask the ingestion team, who own `web.db/events` and the
stream, to write fewer files per micro-batch:

```python
(events.withWatermark("ingest_ts", "5 minutes")
       .dropDuplicatesWithinWatermark(["event_id"])
       .coalesce(8)                                   # 8 files per micro-batch instead of 200
       .writeStream.format("parquet").partitionBy("dt")
       .option("checkpointLocation", ...).trigger(processingTime="20 seconds").start(...))
```

`coalesce` is narrow: no extra shuffle, and the dedup keeps the 200 state partitions its checkpoint fixed. They
are computed by 8 tasks now. On Spark 3.5.9 this stream writes 8 files per micro-batch, with
`Coalesce 8 <- StreamingDeduplicateWithinWatermark <- Exchange` in the plan and 200 state store partitions in
the checkpoint (`reference/local/small_files.txt`, section 5). That's 34,560 files of ~40 MiB a day, still
queryable within a minute. In the simulation the enrichment takes **5.6 min** again (`tests/test_scenario04.py`).
If 8 tasks can't keep up with the stream's peak (about 1.6 million events per micro-batch between 20:00 and 21:00), use
`repartition(8)` instead: an extra shuffle, but the dedup keeps 200 parallel tasks.

What doesn't work for the stream:

* *A longer trigger.* Files per day = micro-batches × files per batch. A 60 s trigger still writes 288,000 files,
  and it misses the "within a minute" goal.
* *A lower `spark.sql.shuffle.partitions` in the stream's config.* A restarted query keeps the partition count
  recorded in its checkpoint, because its state is stored by partition. Changing it means a new checkpoint, and a
  new checkpoint loses the dedup state.

**The days already written.** Every partition since `dt=2026-11-24` has 864,000 files (today's is still
growing). They need rewriting into big files, with the stream fixed first. Be careful with a streaming sink's
output: readers of the table **root** go through the `_spark_metadata` log (`MetadataLogFileIndex`), which lists
the files the sink wrote. Rewrite the files of a day and those readers get `FileNotFoundException`s or miss
data. Readers like the enrichment, who list a `dt=` directory, see whatever is in it. So a compaction has to be
coordinated with the ingestion team. That's a good argument for moving the table to Delta Lake or Iceberg,
where small-file compaction (`OPTIMIZE`, `rewrite_data_files`) is a transaction readers can't see half-done. A
day rewritten as the hourly batch wrote it takes the enrichment back to **5.6 min** in the simulation.

**Watch the directory limit.** HDFS refuses a create in a directory that already holds
`dfs.namenode.fs-limits.max-directory-items` entries, 1,048,576 by default. 864,000 a day is under it. With a
15-second trigger, 200 × 5,760 = 1,152,000 would not fit: the stream would fail every evening at about 21:50
with a `MaxDirectoryItemsExceededException`. Then the `dt` directory would never see the rest of its day.

**The channel's suggestions.**

* *Black Friday traffic.* Rows +0.4 % (E4). The files are 15 % bigger per row because they are small (E7), not
  because there is more data.
* *`maxPartitionBytes=1g`.* A quarter of the tasks (4,743), but each opens ~180 files: the same 864,000 opens,
  in fewer, longer tasks with a longer last wave. The job takes **7.2 min**, slightly worse (verified in the
  simulation). It would also change Tuesday-style days, whose 284 MiB files would no longer split.
* *`openCostInBytes=1m`.* Fewer tasks, ~100 files each, the same work per file: **7.0 min** (verified in the
  simulation). The open cost only decides how the files are spread over tasks. Lowering it below the real cost of
  an open makes Spark believe a file is cheaper than it is.
* *`parallelPartitionDiscovery.threshold`.* Spark lists in parallel across *paths*: above the threshold (32) it
  starts a job with one task per path. One directory is one path, listed by one iterator however many files it
  holds. A lower threshold would run that same listing in a one-task job on an executor, plus the job's
  overhead.
* *hdfs-ops: "stop creating small files".* The analytics team doesn't create them. The executors' logs show who
  does (E13). But the request is right, and the ticket belongs with the ingestion team.

**Catch it next time.**

* *A namespace quota* on `/warehouse/web.db` (`hdfs dfsadmin -setQuota`): it counts files and directories. A
  quota sized for a few years of hourly batches would have failed the stream's first big day, on the producer,
  instead of quietly costing every reader and the NameNode.
* *File size as part of the table's contract.* "Same table, same schema, same partitioning" checked everything
  but the layout. A check on the producer's side (files per partition, mean file size, e.g. alert under 64 MiB)
  belongs in the stream's review, and in any review of a streaming file sink: what are its files per batch?
* *Watch the readers' numbers.* The scan's `number of files read` per run, and the time between the
  application's start and its first job. A 200x jump in files is a page, even when the job is only 1.5 minutes
  slower.

## 60-second interview answer

*"A Spark job got slower overnight with no code change, and the HDFS team says you're hammering the NameNode.
How do you debug it in the UI?"*

> First I compare the runs' Jobs tabs: the scan job grew a bit, but most of the extra time is in no job at all.
> The event timeline has a minute-long gap before job 0, and the driver log says "It took 51840 ms to list leaf
> files". That's `spark.read` listing a directory on the driver before the query starts. The scan stage then has
> 18,900 tasks instead of 5,200, each reading a third of the data. The SQL tab's scan node explains both: the
> same 4.4 billion rows, but in 864,000 files of 1.6 MB instead of 4,300 of 284 MB. Spark packs small files into
> 256 MB splits but counts 4 MB of open cost per file, so each task opens about 46 files. The cost is per file,
> so tuning `maxPartitionBytes` or `openCostInBytes` just moves it between tasks. The file names in the executor
> logs show a streaming sink, a uuid per file and part numbers 0 to 199: 200 shuffle partitions per micro-batch,
> every 20 seconds. The fix belongs to the producer: coalesce before the sink, compact the days already written,
> ideally on a table format that makes compaction safe, and put a namespace quota on the directory so the next
> one fails at the producer.
