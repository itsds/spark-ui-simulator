# DATAENG-2317: clickstream-daily-enrichment 3 minutes slower, all executors red

| | |
|---|---|
| **Priority** | P3 (the 02:20 SLA was missed by 32 s; the 02:30 dashboard refresh still got its data) |
| **Job** | `clickstream-daily-enrichment` (`daily_enrichment.py`), PySpark 3.5.9 on YARN, cluster mode, queue `etl` |
| **Run** | `application_1791902144377_51087`, started 2026-11-19 02:10 UTC, finished 02:20:32 UTC |
| **Last good run** | `application_1791902144377_50906`, started 2026-11-18 02:10 UTC, finished 02:17:21 UTC |
| **Reported by** | SLA monitor (`etl-sla`), then the BI team |
| **Owner** | data-platform on-call (you) |

> **etl-sla (02:20:00):** `clickstream-daily-enrichment` has not finished by its SLA (02:20 UTC).
>
> **bi-oncall (08:05):** Not urgent, the refresh got the data, but the job has been finishing at 02:17 every
> night since the geo fix last week. Last night it was 02:20. Is something creeping up on us?

**From the #data-platform channel (08:30):** "Had a look. Nothing failed, no lost executors, no retries. But
the Executors tab is a sea of red, every single executor. GC? Maybe we should finally give the executors
24 GB, or tune G1. Someone also suggested `spark.memory.fraction=0.4` to leave user code more room."

**What we know:**

* No change to `daily_enrichment.py` and none to its `spark-submit` options since DATAENG-2244
  (2026-11-13: the geo UDF's one-reader-per-executor fix, `spark.executor.memoryOverhead=4g`, and
  `-verbose:gc` on the executors, kept since).
* Input volume for `dt=2026-11-18` is in line with the previous days.
* The cron wrapper ships the data platform's current UDF jar (`dp-udfs`) with `--jars`, and the vendor's
  IP database with `--files`.

**Change and incident calendar (last 3 days):**

* 2026-11-17 09:00–11:30: rolling OS patches on `/dc1/rack05` (`wn081`–`wn100`).
* 2026-11-18 10:15: HDFS balancer run on the warehouse datanodes (finished 2026-11-18 21:40).
* 2026-11-18 14:00: Hive metastore upgrade 3.1.3 → 3.1.4 (the job doesn't use the metastore).
* 2026-11-18 16:05: data platform release `dp-udfs 2.4.0` (PLAT-2207): "geoip_city: cache lookups per
  address, up to 40 % faster on repeated addresses". The wrapper's "current" jar from then on.
* 2026-11-27: Black Friday (traffic forecast: 1.5–2x a normal Friday).

Both runs are in the History Server: `http://localhost:18080` (`uv run sparksim up` or
`docker compose up` starts it, and the log server behind the executors' `stdout`/`stderr` links).

Your job:

1. Find out where the extra three minutes went. Point at the stages, the tasks and the numbers, and compare
   them with the last good run.
2. The Executors tab is red. What exactly does that column measure, and what are the JVMs doing?
3. Find out what fills the executors' heaps. Show that it is (or isn't) Spark's cache or execution memory.
4. Find what changed, and explain how it leads to every symptom you found.
5. Propose a fix for tonight and a durable one, ahead of Black Friday. Evaluate the channel's three
   suggestions: 24 GB executors, G1 tuning, `spark.memory.fraction=0.4`.
