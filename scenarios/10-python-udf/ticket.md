# DATAENG-2471: clickstream-daily-enrichment almost three times slower since release 2.8

| | |
|---|---|
| **Priority** | P2 (the 02:20 BI extract found no `events_enriched` partition for Tuesday and ran on Monday's data until its 02:50 retry) |
| **Job** | `clickstream-daily-enrichment` (`daily_enrichment.py`), PySpark 3.5.9 on YARN, cluster mode, queue `etl` |
| **Run** | `application_1791902144377_54671`, started 2026-12-09 02:10 UTC, finished 02:26:24 UTC (succeeded) |
| **Last good run** | `application_1791902144377_54493`, started 2026-12-08 02:10 UTC, finished 02:16:01 UTC |
| **Reported by** | Airflow SLA alert, then BI |
| **Owner** | data-platform on-call (you) |

> **Airflow (02:20):** SLA miss: `clickstream_daily_enrichment.enrich` has not finished (SLA 02:20, started
> 02:10). It usually takes 5 to 6 minutes.

> **bi-analytics (08:10):** The new UTM columns (BI-3188) are in `events_enriched` and they look right: the
> campaigns are decoded now, no more `spring%20sale`. Thank you! But the extract missed the 02:20 slot.

**Release 2.8 (deployed 2026-12-08 16:20), from its pull request:** "BI-3188: `events_enriched` gets
`utm_source`, `utm_medium`, `utm_term` and `utm_content`, and `campaign` is now URL-decoded. The regex we had
for the campaign couldn't decode `%20` or `+`, and I didn't want five more regexes. So there's one small helper
over the standard library (`urllib.parse`), unit-tested on 40 real URLs, applied once per parameter."

```python
@F.udf("string")
def utm_param(url, name):
    if url is None:
        return None
    values = parse_qs(urlsplit(url).query).get(name)
    return values[0].lower() if values else None
```

**From the platform's job-metrics dashboard** (it sums the History Server's REST API after every run):
executor run time 13.0 h → 40.3 h, executor CPU time 9.5 h → 9.4 h.

**From the #data-platform channel (09:20):**

* "CPU time didn't move, so the executors weren't working harder. They were waiting. HDFS was slow last night?"
* "PySpark is slow, that's the real problem. We should port the job to Scala."
* "Turn on Arrow: `spark.sql.execution.arrow.pyspark.enabled=true`. It makes Python on Spark 10x faster."
* "Make it a pandas UDF, those are vectorized."
* "Bump the job to 80 executors until it's sorted out."

**What we know:**

* Release 2.8 changed only `daily_enrichment.py`. The Airflow task's `spark-submit` options are the same: same
  cluster, executors and queue. The run didn't fail or retry.
* `events_enriched` has its usual ~4.1 billion rows for the day, and both aggregates are complete.
* Only the runs for Monday's and Tuesday's data are in the History Server.

Both runs are in the History Server: `http://localhost:18080` (`uv run sparksim up` or
`docker compose up` starts it, and the log server behind the executors' and the driver's `stdout`/`stderr`
links).

Your job:

1. Find where the extra 10 minutes go: which query, which stage, and which part of it.
2. Explain why executor CPU time stayed flat while run time tripled. Where does the time go, if not to the
   executors' CPU?
3. What does each row cost now, and why? Use the SQL tab's metrics and the executors' logs.
4. Answer the channel's suggestions.
5. Propose the fix, and say what it costs compared with the last good run.
