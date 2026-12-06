# DATAENG-2502: clickstream-daily-enrichment seven minutes slower since release 2.9, "every stage is as fast as before"

| | |
|---|---|
| **Priority** | P3 (the 02:20 BI extract waits for the whole Airflow task; it ran at its 02:50 retry) |
| **Job** | `clickstream-daily-enrichment` (`daily_enrichment.py`), PySpark 3.5.9 on YARN, cluster mode, queue `etl` |
| **Run** | `application_1791902144377_55217`, started 2026-12-12 02:10 UTC, finished 02:25:56 UTC (succeeded) |
| **Last good run** | `application_1791902144377_55036`, started 2026-12-11 02:10 UTC, finished 02:19:07 UTC |
| **Reported by** | Airflow SLA alert |
| **Owner** | data-platform on-call (you) |

> **Airflow (02:20):** SLA miss: `clickstream_daily_enrichment.enrich` has not finished (SLA 02:20, started
> 02:10). It usually takes 9 minutes.

> **crm-analytics (09:05):** The engagement scores for yesterday are in `crm.db.engagement_scores` and they match
> my notebook exactly. Thank you! Black Friday is in two weeks, so we'll lean on them a lot.

**Release 2.9 (deployed 2026-12-11 15:40), from its pull request:** "CRM-2290: a daily engagement score (1 to
10) and tier for every customer who bought something that day, written to `crm.db.engagement_scores` for the CRM
team's campaigns. The scoring is the CRM data scientist's notebook code. I kept it as it is so the numbers match
theirs exactly. It's only the day's buyers, about 6.7 million rows, which pandas handles easily. Tested on
yesterday's partition."

```python
def engagement_score(row):
    """1-10: how much the customer did, spent, and how recently."""
    score = 4 if row["events"] >= 100 else 3 if row["events"] >= 25 else 2 if row["events"] >= 5 else 1
    if pd.notna(row["spend"]):
        score += 4 if row["spend"] >= 250 else 3 if row["spend"] >= 50 else 2 if row["spend"] > 0 else 0
    hours = (DAY_END - row["last_seen"]).total_seconds() / 3600
    score += 2 if hours <= 3 else 1 if hours <= 12 else 0
    return min(score, 10)

def tiers(score):
    return pd.cut(score, [0, 3, 6, 8, 10], labels=["dormant", "casual", "engaged", "champion"]).astype(str)

act = spark.read.option("basePath", ACTIVITY).parquet(f"{ACTIVITY}/dt={DT}")
pdf = act.where(F.col("spend").isNotNull()).select(*ACTIVITY_COLS).toPandas()
pdf["score"] = pdf.apply(engagement_score, axis=1)
pdf["tier"] = tiers(pdf["score"])
spark.createDataFrame(pdf[SCORE_COLS]).write.mode("overwrite").parquet(f"{WH}/crm.db/engagement_scores/dt={DT}")
```

**From the platform's job-metrics dashboard** (it sums the History Server's REST API after every run): executor
task time 21.2 h → 21.3 h, no failed tasks, no spill, no GC alert.

**From the #data-platform channel (09:30):**

* "The new step only adds a 1-second job and a 2-second job, I checked the Jobs tab. It can't be the release.
  YARN was probably slow to give us executors."
* "Give the driver more memory, `--driver-memory 16g`. toPandas pulls everything onto the driver."
* "Bump the job to 80 executors until it's sorted out."
* "Turn on Arrow: `spark.sql.execution.arrow.pyspark.enabled=true`."
* "Black Friday has four to five times the buyers. Will this still work then?"

**What we know:**

* Release 2.9 changed only `daily_enrichment.py`. The Airflow task's `spark-submit` options are the same: same
  cluster, executors and queue. The run didn't fail or retry.
* `events_enriched`, both aggregates and `engagement_scores` are complete and correct.
* Only the runs for Thursday's and Friday's data are in the History Server.

Both runs are in the History Server: `http://localhost:18080` (`uv run sparksim up` or
`docker compose up` starts it, and the log server behind the executors' and the driver's `stdout`/`stderr`
links).

Your job:

1. Find where the extra seven minutes go. The stages are as fast as before: so what was the application doing?
2. Show it from three places: the Jobs tab, the SQL tab, and the driver's logs.
3. How much data went to the driver, how did it get there, and how far is it from the limit?
4. Answer the channel, including the Black Friday question.
5. Propose the fix, and say what the night costs with it.
