# Hints (open one at a time)

<details><summary>Hint 1: where the 10 minutes went</summary>

Compare the two runs' **SQL / DataFrame** tabs: three queries each, with their durations. Which query grew?
Then the **Stages** tab: which stage of that query takes most of its time, and what changed about it (tasks,
input, duration)? Is there more data than the day before (stage 2's Input records)?
</details>

<details><summary>Hint 2: inside the slow stage</summary>

Open stage 2 in both runs. Compare the **Summary Metrics**: task Duration, GC Time, Input. Same input per task,
four times the duration. Open the **DAG Visualization** at the top of the stage page: which boxes does the
incident's stage 2 have that the last good one doesn't?
</details>

<details><summary>Hint 3: the plan</summary>

Open query 0 in the SQL tab of the incident. Between the events `Scan parquet` and the `BroadcastHashJoin` there
is a node the last good run doesn't have. What is it called, and what do its metrics say? Open **Details** and
read its `Arguments`. Compare its `number of output rows` with the `Filter` below it.
</details>

<details><summary>Hint 4: CPU time</summary>

The dashboard says executor CPU time stayed flat. The REST API has it per stage
(`/api/v1/applications/<app-id>/stages/2`: `executorRunTime` in ms, `executorCpuTime` in ns). Which thread's CPU
does Spark measure for a task? Where does a Python UDF run? Then look at the HDFS theory: does the events scan's
`scan time` (SQL tab) or its input per task change between the runs?
</details>

<details><summary>Hint 5: the executors' logs</summary>

Open the `stderr` of any executor (Executors tab, Logs). Search for `PythonUDFRunner`. What is one line per,
and how does its `total` compare with the durations of stage 2's tasks? Why do the first lines on each executor
have `boot` of about 400 ms, and the later ones a negative `boot`?
</details>

<details><summary>Hint 6: what one row costs</summary>

Divide the `BatchEvalPython`'s `data sent to Python workers` by its rows. The page URL is about 150 characters.
What else is sent with every row? (Look at the Arguments again.) Then divide stage 2's extra run time (incident
minus last good) by the rows that went through the UDFs, and by five calls per row.
</details>

<details><summary>Hint 7: the codegen durations</summary>

Query 0's stage 2 had one `WholeStageCodegen` in the last good run, and has two in the incident, one on each
side of the Python node. Add up their durations and compare with stage 2's total task time. The one below the
Python node reports more time than all the tasks took. Which thread runs the plan below a `BatchEvalPython`, and
when does that thread finish?
</details>

<details><summary>Hint 8: the channel's ideas, and the fix</summary>

For each suggestion, ask what it changes about where the five calls run. Which code does
`spark.sql.execution.arrow.pyspark.enabled` affect? What does a pandas UDF do with a function that parses one
URL at a time? What would 80 executors cost? Is everything else in the job (the joins, the shuffle, the write)
slow, or only the UDF? Then look for built-in Spark SQL functions that parse a URL's query string, decode it and
lower-case it, so the work stays in the JVM.
</details>
