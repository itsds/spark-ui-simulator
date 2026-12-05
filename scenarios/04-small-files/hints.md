# Hints (open one at a time)

<details><summary>Hint 1: where the minute and a half went</summary>

Compare the two runs' **Jobs** tabs. Which job grew, and by how much? Now add up all the jobs' durations and
compare the sum with the application's duration: how much of the run is in no job at all? Open the **Event
Timeline**: when were the executors added, and when did job 0 start? The **SQL / DataFrame** tab says when
query 0 was submitted.
</details>

<details><summary>Hint 2: is it traffic?</summary>

Stage 2 is the events scan. Compare its **Input** in both runs: the size and the records. Is there more data?
Then compare its number of tasks.
</details>

<details><summary>Hint 3: more tasks, smaller ones</summary>

Open stage 2 in both runs and read the **Summary Metrics**: the median task's duration and its input size and
records. Each task reads less, so why doesn't the stage get shorter? In the SQL tab, query 0, the events
`Scan parquet` node has a `scan time` total: compare it between the runs, against the bytes read.
</details>

<details><summary>Hint 4: count the files</summary>

The same `Scan parquet` node: `number of files read` and `size of files read`. What is the average file size,
in each run? How many files does a stage-2 task open? An executor's `stderr` (**Executors** tab, **Logs**) has
one `FileScanRDD: Reading File path` line for each file (or file range) a task opens: count them against
its `Running task … in stage 2.0` lines (the executor's four task threads interleave).
</details>

<details><summary>Hint 5: why ~46 files per task</summary>

The driver's `stderr` (**Executors** tab, the `driver` row) has
`FileSourceScanExec: Planning scan with bin packing, max size: 268435456 bytes, open cost is considered as
scanning 4194304 bytes.` Spark packs files into splits of up to `maxPartitionBytes`, and each file counts its
size **plus** `openCostInBytes`. How many 1.6 MiB files fit in a split, and how much data is that? What does a
task have to do for each file it opens, whatever its size? Compare `size of files read` per row too: the rows
are the same, are the bytes?
</details>

<details><summary>Hint 6: the minute before the first job</summary>

The driver's `stderr` around 02:10–02:11: `InMemoryFileIndex: It took … ms to list leaf files for 1 paths.`
When does Spark list a directory: at `spark.read…parquet(path)` or when the query runs? Why does no job, stage or
SQL metric show it (what is the scan's `metadata time`, then)? Spark lists *paths* in parallel above
`parallelPartitionDiscovery.threshold`: how many paths is one directory? HDFS returns a directory listing 1,000
entries per call (`dfs.ls.limit`).
</details>

<details><summary>Hint 7: who wrote these files</summary>

Compare the events files' names in an executor's `stderr`, last good against incident:
`part-00034-de292a93-…-c000.snappy.parquet` and `part-00059-f9356d65-….c000.snappy.parquet`. How many
different uuids, and which part numbers? A batch `DataFrameWriter` job puts its job's uuid in every file name
(`-c000`). Structured Streaming's file sink names each file with a uuid of its own (`.c000`). And why would
the part numbers stop at `00199`?
</details>

<details><summary>Hint 8: what changed upstream, and the fix</summary>

The ingestion team announced INGEST-812, live 2026-11-24 00:00 UTC: "`web.db/events` is now written by the
events-stream job (Structured Streaming, 20 s trigger) instead of the hourly batch. Same table, same schema,
same partitioning; events are queryable within a minute." The stream deduplicates events with
`withWatermark(...).dropDuplicatesWithinWatermark(["event_id"])` before its Parquet sink. How many
micro-batches a day, how many files each? Who has to change what, so that the dashboard still gets its events
within a minute? What about the days already written: can you rewrite files under a streaming sink's output
(look for `_spark_metadata` at the table root)? What would have stopped this before the NameNode noticed?
</details>
