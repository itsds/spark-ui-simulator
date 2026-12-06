# Hints (open one at a time)

<details><summary>Hint 1: where the seven minutes went</summary>

Compare the two runs' **SQL / DataFrame** tabs. The incident has two more queries. Add up all the query
durations and compare the total with the application's duration (the application list). The same for the
**Jobs** tab: add up the job durations. What was the application doing the rest of the time?
</details>

<details><summary>Hint 2: the Event Timeline</summary>

Open the **Jobs** tab of the incident and expand **Event Timeline**. Look at the bars of the last jobs. Is there
a stretch where no job runs, and between which two jobs? Do the executors go away meanwhile? Compare with the
last good run's timeline.
</details>

<details><summary>Hint 3: the two new jobs</summary>

Read the two new jobs' **Description** column. One is called after a Python method and a line of the script, the
other `parquet at NativeMethodAccessorImpl.java:0`. Why does only one of them show the script's line? Then open
the SQL tab's two new queries: their plans, `Submitted` times and durations. When did the first one end, and when
was the second one submitted?
</details>

<details><summary>Hint 4: the driver's logs</summary>

Open the **Executors** tab, the **driver** row, `stderr`. Find the line where the toPandas job finishes. What is
the next line, and what is its time? Where does the Python script run in YARN cluster mode, and what does the JVM
log while Python works? Look at the driver's `stdout` too.
</details>

<details><summary>Hint 5: the toPandas stage</summary>

Open the toPandas job's stage. How many rows went to the driver (the SQL tab's `Filter`)? In the stage page,
open **Show Additional Metrics** and turn on **Getting Result Time**. Why do the tasks have one? Search the
executors' `stderr` for `bytes result sent via`, and the driver's for `taskresult_`. What is the 1 MiB
threshold? The REST API has each task's `resultSize` (`/api/v1/applications/<app-id>/1/stages/<id>/0/taskList`).
</details>

<details><summary>Hint 6: the write after it</summary>

The last query writes a DataFrame made from the pandas DataFrame. Read its plan (`Scan ExistingRDD`, and the RDD
in its Details). Then the driver's `stderr` at the job's start: one `WARN` line. Why would a task be 1.4 MiB?
What does each executor log for the stage's tasks (search for `PythonRunner`)?
</details>

<details><summary>Hint 7: what one row costs</summary>

Divide the gap by the rows that went to the driver. That's the cost per row of everything the script did between
the two jobs, on one core of one machine. Which steps are there? Which of them would Arrow change, and which not?
And while the driver works, how many executor cores wait?
</details>

<details><summary>Hint 8: the channel's ideas, and the fix</summary>

For each suggestion, ask whether it changes how much work the single Python process on the driver does. Does
driver memory matter if nothing ran out of memory? What do 80 executors do during the gap? What does
`spark.driver.maxResultSize` (default 1g) do on a day with five times the buyers? Then rewrite the score so Spark
can compute it on the executors: every branch of `engagement_score` is a comparison, and `pd.cut` is a chain of
them. Look at `F.when`, `F.least` and `cast`.
</details>
