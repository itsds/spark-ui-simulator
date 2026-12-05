# DATAENG-2431: clickstream-daily-enrichment ran 1 h 28 min after release 2.6, the 03:00 dashboards were stale

| | |
|---|---|
| **Priority** | P1 (the 03:00 dashboards showed Monday's numbers until 03:45; the new country dashboards were empty) |
| **Job** | `clickstream-daily-enrichment` (`daily_enrichment.py`), PySpark 3.5.9 on YARN, cluster mode, queue `etl` |
| **Run** | `application_1791902144377_53419`, started 2026-12-02 02:10 UTC, finished 03:37:42 UTC (succeeded) |
| **Last good run** | `application_1791902144377_53240`, started 2026-12-01 02:10 UTC, finished 02:15:29 UTC |
| **Reported by** | Airflow SLA alert, then BI |
| **Owner** | data-platform on-call (you) |

> **Airflow (03:00):** SLA miss: `clickstream_daily_enrichment.enrich` has not finished (SLA 03:00, started
> 02:10). The Spark UI shows the job at stage 9: **24 of 25 tasks complete**, the last one running since 02:16.

> **bi-analytics (07:40):** The funnel dashboard showed Cyber Monday's numbers until a quarter to four. The
> country dashboards we launched yesterday (BI-3107) were empty until then too. The data that came in looks right.

**Release 2.6 (deployed 2026-12-01 14:20), from its pull request:** "`events_enriched` is now partitioned by
`dt` and `country` (BI-3107), so each country's dashboards scan only their own country. We repartition by the
partition columns before writing, so the job writes one file per country instead of one file per task per
country (2,400 x 25 = 60,000 files a day)."

**From the #data-platform channel (08:15):**

* "Cyber Monday was the biggest day of the year. More events, more time. It'll be fine tonight."
* "Stage 9 spilled 429 GiB to disk. Give the executors more memory, 16g is tight for this table."
* "25 tasks on 160 cores? Raise `spark.sql.shuffle.partitions` so there are more, smaller tasks."
* "One of the files is 29 GB. Set `spark.sql.files.maxRecordsPerFile` so Spark splits it."
* "Just remove the `repartition`. It's the only line that changed besides `partitionBy`."

**What we know:**

* The release changed only the write of `events_enriched` (the two lines above). The Airflow task's `spark-submit`
  options are the same, same cluster, executors and queue. The run didn't fail or retry.
* `country` is the shop an event comes from (de.shop, fr.shop, ...): the company runs 25 country shops.
* `events_enriched` has its usual ~4.03 billion rows for the day; the daily aggregates match finance.
* Only the Tuesday and Wednesday runs are in the History Server.

Both runs are in the History Server: `http://localhost:18080` (`uv run sparksim up` or
`docker compose up` starts it, and the log server behind the executors' and the driver's `stdout`/`stderr`
links).

Your job:

1. Find what the last task of stage 9 is doing, which data it holds, and show where the UI and the logs say so.
2. Explain why stage 9 has 25 tasks and why one of them runs for 80 minutes: what in the plan decides it?
3. Answer the channel's suggestions.
4. Propose a way to write this table by country that doesn't do this, say what it costs, and how a review or a
   test would have caught the problem before it ran in production.
