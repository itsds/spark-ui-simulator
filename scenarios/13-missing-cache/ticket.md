# DATAENG-2449: clickstream-daily-enrichment takes twice as long since release 2.7

| | |
|---|---|
| **Priority** | P2 (the 02:20 BI extract found no `daily_funnel` partition for Friday and published Thursday's funnel until its 02:50 retry) |
| **Job** | `clickstream-daily-enrichment` (`daily_enrichment.py`), PySpark 3.5.9 on YARN, cluster mode, queue `etl` |
| **Run** | `application_1791902144377_53958`, started 2026-12-05 02:10 UTC, finished 02:21:21 UTC (succeeded) |
| **Last good run** | `application_1791902144377_53781`, started 2026-12-04 02:10 UTC, finished 02:15:39 UTC |
| **Reported by** | Airflow SLA alert, then BI and FinOps |
| **Owner** | data-platform on-call (you) |

> **Airflow (02:20):** SLA miss: `clickstream_daily_enrichment.enrich` has not finished (SLA 02:20, started
> 02:10). It usually takes 5 to 6 minutes.

> **bi-analytics (08:05):** The funnel by campaign (BI-3150) is in and the numbers look right, thank you! But
> the 02:20 extract missed it, so the morning dashboards showed Thursday's funnel until the retry.

> **FinOps (09:30):** The job's YARN usage doubled overnight, from about 15 to 30 vcore-hours. Is that the new
> normal?

**Release 2.7 (deployed 2026-12-04 15:05), from its pull request:** "BI-3150: `daily_funnel` gets a `campaign`
column (the `utm_campaign` of the page URL, which `events_enriched` already has). While I was in there, I
simplified how the two daily aggregates are computed. They used to read `events_enriched` back from HDFS right
after writing it. Now they aggregate the enriched data directly, in the same job: no need to read back what we
just wrote. One read fewer, and 8 lines shorter."

**From the #data-platform channel (09:45):**

* "It's the campaign column. The funnel has 1.4 million groups now instead of 58,000. Revert BI-3150."
* "Friday is always our biggest day. More events, more time."
* "Just put `.cache()` on `enriched`. That's what cache is for."
* "Spark already reuses the first query's shuffle: queries 1 and 2 show skipped stages in the Jobs tab. So it's
  not recomputing anything."

**What we know:**

* Release 2.7 changed only `daily_enrichment.py`. The Airflow task's `spark-submit` options are the same: same
  cluster, executors and queue. The run didn't fail or retry.
* `events_enriched` has its usual ~4.07 billion rows for the day, and both aggregates match finance's numbers.
* The HDFS small-files report flags both aggregates for `dt=2026-12-04`: `daily_funnel` has 2,400 files for
  41 MB, `customer_daily_activity` 1,200 files. The day before, each had 166.
* Only the Thursday and Friday runs are in the History Server.

Both runs are in the History Server: `http://localhost:18080` (`uv run sparksim up` or
`docker compose up` starts it, and the log server behind the executors' and the driver's `stdout`/`stderr`
links).

Your job:

1. Find where the extra 5.6 minutes go: which queries, which stages, and what they read.
2. Explain why the two aggregates scan the raw events and join them again, when `events_enriched` was written a
   minute earlier. What does the `enriched` variable hold?
3. Answer the channel's suggestions. In particular, compare `cache()` with reading `events_enriched` back: what
   does each one cost?
4. Explain the new file counts of the two aggregates.
5. Propose the fix, and say how a review or a test would have caught the problem before it ran in production.
