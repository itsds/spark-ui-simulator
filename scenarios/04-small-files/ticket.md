# DATAENG-2396: the NameNode gains 1.7 million objects a day, and the enrichment is 1.5 minutes slower

| | |
|---|---|
| **Priority** | P2 (no SLA breached yet; the HDFS team says the NameNode heap won't last the year) |
| **Job** | `clickstream-daily-enrichment` (`daily_enrichment.py`), PySpark 3.5.9 on YARN, cluster mode, queue `etl` |
| **Run** | `application_1791902144377_52162`, started 2026-11-25 02:10 UTC, finished 02:17:08 UTC (succeeded) |
| **Last good run** | `application_1791902144377_51981`, started 2026-11-24 02:10 UTC, finished 02:15:39 UTC |
| **Reported by** | HDFS operations, then analytics engineering |
| **Owner** | data-platform on-call (you) |

> **hdfs-ops (09:05):** The NameNode's object count (files + blocks) grew by **1.73 million** in the last 24
> hours. The whole cluster usually adds about 50,000 a day. The growth is under `/warehouse/web.db/events`. Every
> object costs NameNode heap: at this rate the heap (96 GB, 78 % used) passes 90 % in about six weeks. Also, the
> audit log shows `svc_analytics` listing `/warehouse/web.db/events/dt=2026-11-24` without a break from
> 02:10:17 to 02:11:09, and the NameNode's RPC queue time went up for every client during that minute. Your
> enrichment is the only job reading that directory at night. Please stop creating small files.

> **analytics-eng (09:20):** Same night, the enrichment took 7 minutes instead of 5.5. We haven't deployed since
> 2026-10-27. The output looks normal: `events_enriched` has its usual ~4.06 billion rows for the day, the daily
> aggregates match finance.

**From the #data-platform channel (09:40):**

* "Traffic is ramping up before Black Friday. More events, more files, more time. Nothing to fix."
* "Stage 2 went from about 5,000 tasks to almost 19,000. Raise `spark.sql.files.maxPartitionBytes` to `1g` so
  each task reads more."
* "Spark counts 4 MB extra for every file it opens (`spark.sql.files.openCostInBytes`). Set it to `1m` and a
  task takes four times as many files."
* "The minute before the first job is Spark listing the directory on the driver, one thread. Lower
  `spark.sql.sources.parallelPartitionDiscovery.threshold` and it lists in parallel on the executors."

**What we know:**

* Nobody touched the job: the last deploy was on 2026-10-27, the Airflow task's `spark-submit` options are the
  same, same cluster, executors and queue. The run didn't fail or retry.
* The job reads one day of `web.db/events`, written by the ingestion team:
  `spark.read.option("basePath", ".../web.db/events").parquet(".../web.db/events/dt=2026-11-24")`. It also
  reads `crm.db/customers_snapshot` and `web.db/page_catalog`. It writes `events_enriched`, `daily_funnel`
  and `customer_daily_activity`, all partitioned by `dt`.
* The analytics team doesn't write to `web.db`.
* Only the Tuesday and Wednesday runs are in the History Server.

Both runs are in the History Server: `http://localhost:18080` (`uv run sparksim up` or
`docker compose up` starts it, and the log server behind the executors' and the driver's `stdout`/`stderr`
links).

Your job:

1. Find where the extra minute and a half goes. Part of it is in no job: find it, and say what the driver is
   doing then.
2. Find what changed in the input. Show from the UI and the container logs alone how many files the job read,
   how Spark packed them into tasks, and what kind of writer wrote them.
3. Answer the channel's suggestions and the HDFS team's request.
4. Propose the fix: who has to change what, what happens to the days already written, and how this would be
   caught next time.
