# Hints (open one at a time)

<details><summary>Hint 1: where the 80 minutes went</summary>

Compare the two runs' **Jobs** tabs. Which job takes the time, and is it the same job number as before? Open it:
which of its stages ran, and which are skipped? Then the **Stages** tab: put the incident's write stage next to the
last good run's (tasks, Shuffle Read, Output, Spill).
</details>

<details><summary>Hint 2: is it traffic?</summary>

Stage 2 reads the day's events in both runs. Compare its **Input** records: which day was bigger, Cyber Monday
(the last good run's) or Tuesday? And the rows written: does the incident write more?
</details>

<details><summary>Hint 3: 25 tasks</summary>

Open stage 9 and read the **Summary Metrics**: duration and output records, min to max. Then the **Tasks** table
sorted by duration. How many rows does the longest task write, and what share of the day is that? How long do the
others take? Look at the **Event Timeline**: what are the other 159 cores doing for an hour?
</details>

<details><summary>Hint 4: what decides the partitions</summary>

Open the **SQL / DataFrame** tab, query 0, and read the plan from the write down: `Execute
InsertIntoHadoopFsRelationCommand`, `WriteFiles`, `Sort`, `AQEShuffleRead`, `Exchange`. In the **Details**, what
does the `Exchange` under the write partition on, and how many partitions does it ask for? How many does the
`AQEShuffleRead` keep, and what are its `partition data size` min, median and max? The last good run has no such
exchange: where did its write tasks get their rows from?
</details>

<details><summary>Hint 5: hashing 25 values</summary>

`repartition("dt", "country")` hash-partitions on the two columns into `spark.sql.shuffle.partitions` (2,400)
partitions. `dt` is the same for every row of the run. How many different keys are there, so how many of the
2,400 partitions can hold any rows at all? What does AQE's coalescing do with the empty ones, and what can it do
with a 90 GiB one? Why can't a bigger `spark.sql.shuffle.partitions` help?
</details>

<details><summary>Hint 6: which country, and the files</summary>

The write's SQL metrics: `number of written files`, `number of dynamic part`, `written output`, against the last
good run's. Which task wrote which country? The next query reads the day back: an executor's `stderr` has its
`FileScanRDD: Reading File path` lines, with the directory and the `part-NNNNN` number of each file. The write
stage's longest task has index 18. And the 101 GiB its sort spilled: find the task's `spilling sort data` lines in
its executor's `stderr`.
</details>

<details><summary>Hint 7: the channel's ideas</summary>

For each suggestion, ask what it changes about the task with 23 % of the rows. More memory per executor: does the
task get fewer rows? More shuffle partitions: does Germany land in more than one? `maxRecordsPerFile`: who
writes the extra files? Removing the `repartition`: where do the write tasks' rows come from then, how many
countries does each one hold, how many files is that, and who has to commit them all at the end of the job?
</details>

<details><summary>Hint 8: the fix, and a surprise in query 2</summary>

The write needs more than one task per big country, and few enough files per small one. What could you add to
the partitioning so each country is spread over several tasks? (Spark 3.5 can also do it for you: look up the
`REBALANCE` hint and AQE, and how to give it columns from PySpark.) Then compare query 2,
`customer_daily_activity`, between the runs: its partial `HashAggregate` outputs how many rows, before and after?
Why would writing the files by country change that?
</details>
