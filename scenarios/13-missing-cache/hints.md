# Hints (open one at a time)

<details><summary>Hint 1: where the 5.6 minutes went</summary>

Compare the two runs' **SQL / DataFrame** tabs: three queries each, with their durations. Which query takes about
as long as before, and which ones grew? Then the **Jobs** tab: how many jobs does each run have, and which
incident jobs take minutes?
</details>

<details><summary>Hint 2: what the aggregates read</summary>

Open query 1 (`daily_funnel`) of each run in the SQL tab. What are the leaves of the plan, the `Scan parquet`
nodes, and which tables do they read (**Details**, `Location`)? How many joins does the plan have? Compare with
query 0, the one that writes `events_enriched`. Then do the same for query 2.
</details>

<details><summary>Hint 3: the same work three times</summary>

In the incident's **Stages** tab, look for stages with the same number of tasks as stage 2, the events scan of
query 0. What are their **Input** records, and which queries do they belong to? Their input bytes differ: what
does a Parquet scan read, and which columns does each query need? In the SQL tab, compare the events
`Scan parquet` and the `BroadcastHashJoin` rows across the three queries.
</details>

<details><summary>Hint 4: what a DataFrame is</summary>

In the script, `enriched = events.where(...).select(...).join(...).join(...)`. Does that line read any data? What
happens when you call `enriched.write...`, and then `enriched.groupBy(...).agg(...).write...` twice more? The
channel says Spark reuses the shuffle: open one of the incident's jobs with skipped stages. Which query do those
stages belong to, and did they run earlier in the same query or in another one?
</details>

<details><summary>Hint 5: is it the campaign column?</summary>

Query 1's partial `HashAggregate` and the `Exchange` above it: rows out and shuffle bytes written, in both runs.
The new column makes that aggregation more expensive. But how much of query 1's 4.4 minutes is the aggregation,
and how much is the scan and the joins before it (the jobs of query 1)? The campaign is already a column of
`events_enriched`: what would the funnel by campaign cost if it read the table, as before?
</details>

<details><summary>Hint 6: cache or read back?</summary>

Open the **Storage** tab of both runs. What would `enriched.cache()` put there, how big would it be, and on which
executors? The **Executors** tab shows each executor's storage memory. A cache is built by the first action that
uses it, then the others read it from memory. What does building it cost, compared with writing Parquet? And
reading `events_enriched` back: how many bytes does each aggregate need from it (the last good run's queries 1
and 2)?
</details>

<details><summary>Hint 7: the file counts</summary>

The write nodes of queries 1 and 2: `number of written files` and `written output`, in both runs. Query 2's plan
in the incident has no `Exchange` between the join and its aggregation. Why not, with
`groupBy("dt", "customer_id")` above a join on `customer_id`? So how many tasks write its files, and what did AQE
do with the join's 2,400 partitions? Query 1 keeps its exchange: how big is it, and why doesn't AQE coalesce
its 2,400 partitions this time?
</details>

<details><summary>Hint 8: the channel's ideas, and the fix</summary>

For each suggestion, ask what it changes about the three scans of 1.2 TiB of raw event files. Reverting
BI-3150: what does the funnel by campaign cost when it reads the table? "Friday": compare stage 2's input
records. `cache()`: how much memory would the cached rows need, and how much do 40 executors of 16g have for
storage? Skipped stages: see hint 4. Then propose the code. Which line of release 2.7 do you take back, which do
you keep, and what would a test or a review look for?
</details>
