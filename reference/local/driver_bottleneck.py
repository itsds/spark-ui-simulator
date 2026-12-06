"""A driver-bound step on real Spark 3.5.9 (local mode): what Scenario 11 must reproduce.

    services: none. Run: source scripts/env.sh; unset JAVA_TOOL_OPTIONS
              export PYSPARK_PYTHON=$PWD/.venv/bin/python PYSPARK_DRIVER_PYTHON=$PWD/.venv/bin/python
              .venv/bin/python reference/local/driver_bottleneck.py build/driver_bottleneck \
                  > reference/local/driver_bottleneck.txt
         (`--report-only` after the directory re-reads an earlier run's event logs, driver log and timings)

ref07 (YARN) has a `collect()` of 1 M rows, a `toPandas()` and a loop of small actions with driver work between them,
but its driver logs at WARN after start-up and its driver does nothing but sleep. This script runs the step release
2.9 adds to the enrichment (CRM-2290: a daily engagement score per active customer, written by a data scientist in
pandas) on enough rows to measure what each part costs on the driver, and prints what Spark logs meanwhile:

R. the release: `pdf = activity.select(<5 columns>).toPandas()` (Arrow off, the platform's default),
   `pdf.apply(engagement_score, axis=1)` (one Python call per customer),
   `spark.createDataFrame(pdf[...]).write.parquet(...)`
A. R with spark.sql.execution.arrow.pyspark.enabled=true (the channel's idea): toPandas and createDataFrame
   through Arrow; the apply is the same
X. the fix the script's author can make in one line: the same function over each Arrow batch on the executors,
   `activity.mapInPandas(score_batches, schema).write.parquet(...)`
N. the score as Spark expressions (`F.when` chains), no Python at all
M. R's toPandas with spark.driver.maxResultSize=16m (a separate SparkContext): how the job fails when the
   collected results outgrow the limit (the platform default is 1g)

Each of R, A, X, N runs `ROUNDS` times. The report prints per variant and round the driver's timeline (Python's
clock around each step against the event log's SQL and job times), the result stage's tasks (Result Size,
TaskGettingResult, Getting Result Time), the createDataFrame write's tasks (task sizes, deserialization), the
plans and RDD chains, and the driver's INFO log lines of round 0 of R (local mode: the executor's lines are in the
same log, under their own logger names).

Local scale: 2,000,000 active customers in 16 files (one scan task each), 4 cores, the driver's Python process on
the same box (as a YARN AM's Python process is next to its JVM).
"""

import glob
import json
import os
import re
import shutil
import statistics
import sys
import time
from collections import defaultdict

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

base = os.path.abspath(sys.argv[1])
logs = f"{base}/eventlog"
REPORT_ONLY = "--report-only" in sys.argv[2:]

DT = "2026-12-10"
DAY0 = 1796860800        # 2026-12-10 00:00 UTC
DAY_END = pd.Timestamp("2026-12-11 00:00:00")
N = 2_000_000
FILES = 16
ROUNDS = 2
VARIANTS = ["R", "A", "X", "N"]
OUT_COLS = ["customer_id", "events", "spend", "score", "tier"]


def engagement_score(row):
    """CRM-2290's engagement score of a customer's day, 1-10: how much they did, spent and how recently."""
    score = 0
    if row["events"] >= 100:
        score += 4
    elif row["events"] >= 25:
        score += 3
    elif row["events"] >= 5:
        score += 2
    else:
        score += 1
    spend = row["spend"]
    if pd.notna(spend):
        if spend >= 250:
            score += 4
        elif spend >= 50:
            score += 3
        elif spend > 0:
            score += 2
    hours = (DAY_END - row["last_seen"]).total_seconds() / 3600
    if hours <= 3:
        score += 2
    elif hours <= 12:
        score += 1
    return min(score, 10)


def tiers(score: pd.Series) -> pd.Series:
    return pd.cut(score, [0, 3, 6, 8, 10], labels=["dormant", "casual", "engaged", "champion"]).astype(str)


def score_batches(batches):
    """X: the release's code over each Arrow batch, on the executors."""
    for b in batches:
        b["score"] = b.apply(engagement_score, axis=1)
        b["tier"] = tiers(b["score"])
        yield b[OUT_COLS]


SCHEMA = "customer_id bigint, events bigint, spend double, score bigint, tier string"
T = {}  # (variant, round) -> {step: epoch ms}


def mark(key, step):
    T.setdefault(key, {})[step] = round(time.time() * 1000, 1)


def session(name, extra=None):
    b = (SparkSession.builder.master("local[4]").appName(name)
         .config("spark.driver.extraJavaOptions", f"-Dlog4j2.configurationFile=file:{base}/log4j2.properties")
         .config("spark.driver.memory", "6g")
         .config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", f"file://{logs}")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.shuffle.partitions", "24")
         .config("spark.sql.files.maxPartitionBytes", "8m"))
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    return b.getOrCreate()


def run():
    shutil.rmtree(base, ignore_errors=True)
    os.makedirs(logs)
    with open(f"{base}/log4j2.properties", "w") as f:
        f.write("rootLogger.level = info\nrootLogger.appenderRef.file.ref = file\n"
                "appender.file.type = File\nappender.file.name = file\n"
                f"appender.file.fileName = {base}/driver.log\n"
                "appender.file.layout.type = PatternLayout\n"
                "appender.file.layout.pattern = %d{yy/MM/dd HH:mm:ss.SSS} %p %c{1}: %m%n\n"
                "logger.jetty.name = org.sparkproject.jetty\nlogger.jetty.level = warn\n"
                "logger.codegen.name = org.apache.spark.sql.catalyst.expressions.codegen\n"
                "logger.codegen.level = warn\n")
    spark = session("driver-bottleneck")
    sc = spark.sparkContext

    def h(k):
        return F.abs(F.xxhash64(F.col("id"), F.lit(k)))

    def u(k):
        return (h(k) % 1_000_000) / 1_000_000.0

    # one row per customer active on the day: events (lognormal-ish, median ~20), spend (null for the ~70 % who
    # bought nothing), first and last event of the day
    first = F.lit(DAY0) + F.floor(u(3) * 80_000)
    activity = spark.range(0, N, 1, FILES).select(
        (F.lit(100_000_000) + h(1) % 211_000_000).alias("customer_id"),
        F.greatest(F.lit(1), F.floor(F.exp(F.lit(3.0) + (u(2) - 0.5) * 4.0))).cast("bigint").alias("events"),
        F.when(u(4) < 0.3, F.round(F.exp(F.lit(3.5) + (u(5) - 0.5) * 3.0), 2)).alias("spend"),
        first.cast("timestamp").alias("first_seen"),
        F.least(first + F.floor(u(6) * 30_000), F.lit(DAY0 + 86_399)).cast("timestamp").alias("last_seen"),
        F.lit(DT).cast("date").alias("dt"))
    sc.setJobDescription("inputs")
    activity.write.mode("overwrite").partitionBy("dt").parquet(f"{base}/in/customer_daily_activity")

    def read():
        return spark.read.option("basePath", f"{base}/in/customer_daily_activity").parquet(
            f"{base}/in/customer_daily_activity/dt={DT}")

    for r in range(ROUNDS):
        for v in VARIANTS:
            key = f"{v}{r}"
            spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", str(v == "A").lower())
            out = f"{base}/out/{key}"
            act = read()
            if v in ("R", "A"):
                sc.setJobDescription(f"{key} toPandas")
                mark(key, "t0")
                pdf = act.select("customer_id", "events", "spend", "first_seen", "last_seen").toPandas()
                mark(key, "collected")
                pdf["score"] = pdf.apply(engagement_score, axis=1)
                mark(key, "scored")
                pdf["tier"] = tiers(pdf["score"])
                mark(key, "tiered")
                sdf = spark.createDataFrame(pdf[OUT_COLS])
                mark(key, "created")
                sc.setJobDescription(f"{key} write")
                sdf.write.mode("overwrite").parquet(out)
                mark(key, "written")
                T[key]["rows"] = len(pdf)
                del pdf, sdf
            elif v == "X":
                sc.setJobDescription(f"{key} write")
                mark(key, "t0")
                act.select("customer_id", "events", "spend", "first_seen", "last_seen") \
                    .mapInPandas(score_batches, SCHEMA).write.mode("overwrite").parquet(out)
                mark(key, "written")
            else:
                ev = F.col("events")
                sp = F.col("spend")
                hours = (F.lit(int(DAY_END.timestamp())) - F.col("last_seen").cast("long")) / 3600
                score = F.least(F.lit(10),
                                F.when(ev >= 100, 4).when(ev >= 25, 3).when(ev >= 5, 2).otherwise(1)
                                + F.when(sp >= 250, 4).when(sp >= 50, 3).when(sp > 0, 2).otherwise(0)
                                + F.when(hours <= 3, 2).when(hours <= 12, 1).otherwise(0)).cast("bigint")
                tier = (F.when(score <= 3, "dormant").when(score <= 6, "casual").when(score <= 8, "engaged")
                        .otherwise("champion"))
                sc.setJobDescription(f"{key} write")
                mark(key, "t0")
                act.select("customer_id", "events", "spend", score.alias("score"), tier.alias("tier")) \
                    .write.mode("overwrite").parquet(out)
                mark(key, "written")
    # the scores agree: R0's output against N0's
    a = spark.read.parquet(f"{base}/out/R0").select("customer_id", "score", "tier")
    b = spark.read.parquet(f"{base}/out/N0").select("customer_id", "score", "tier")
    sc.setJobDescription("check")
    diff = a.exceptAll(b).count()
    T["check"] = {"rows": a.count(), "differ": diff}
    spark.stop()

    # M: a SparkContext with a small maxResultSize (TaskSetManager reads it from the context's conf)
    spark = session("driver-bottleneck-maxresult", {"spark.driver.maxResultSize": "16m"})
    spark.sparkContext.setJobDescription("M toPandas")
    act = spark.read.option("basePath", f"{base}/in/customer_daily_activity").parquet(
        f"{base}/in/customer_daily_activity/dt={DT}")
    mark("M", "t0")
    try:
        act.toPandas()
        T["M"]["error"] = None
    except Exception as e:  # noqa: BLE001 -- what PySpark raises is the point
        T["M"]["error"] = f"{type(e).__module__}.{type(e).__name__}: {str(e)[:1200]}"
    mark("M", "failed")
    spark.stop()
    with open(f"{base}/timings.json", "w") as f:
        json.dump(T, f, indent=1)


# --------------------------------------------------------------------------- report


def load(path):
    return [json.loads(line) for line in open(path)]


def report():
    T.update(json.load(open(f"{base}/timings.json")))
    paths = sorted(glob.glob(f"{logs}/*"), key=os.path.getmtime)
    ev = load(paths[0])
    evm = load(paths[1])
    print("A driver-bound step on Spark 3.5.9, local[4] (see the docstring).")
    print(f"{N:,} customers in {FILES} files; Python {sys.version.split()[0]}, pandas {pd.__version__}.\n")

    desc, sql_t, plans, final, jobs, stage_exec, stage_info = {}, {}, {}, {}, {}, {}, {}
    for e in ev:
        t = e["Event"]
        if t.endswith("SQLExecutionStart"):
            desc[e["executionId"]] = e["description"]
            sql_t[e["executionId"]] = [e["time"], None]
            plans[e["executionId"]] = e
        elif t.endswith("SQLExecutionEnd"):
            sql_t[e["executionId"]][1] = e["time"]
        elif t.endswith("SQLAdaptiveExecutionUpdate"):
            final[e["executionId"]] = e
        elif t == "SparkListenerJobStart":
            x = e["Properties"].get("spark.sql.execution.id")
            jobs[e["Job ID"]] = [e["Submission Time"], None, e["Properties"].get("spark.job.description"),
                                 int(x) if x is not None else None, e["Stage IDs"]]
            for s in e["Stage Infos"]:
                stage_exec[s["Stage ID"]] = jobs[e["Job ID"]]
                stage_info[s["Stage ID"]] = s
        elif t == "SparkListenerJobEnd":
            jobs[e["Job ID"]][1] = e["Completion Time"]
    tasks, getting = defaultdict(list), defaultdict(list)
    for e in ev:
        if e["Event"] == "SparkListenerTaskEnd":
            tasks[e["Stage ID"]].append(e)
        elif e["Event"] == "SparkListenerTaskGettingResult":
            getting[e["Task Info"]["Task ID"]].append(e)

    def jobs_of(d):
        return [(j, v) for j, v in sorted(jobs.items()) if v[2] == d]

    # ---- the driver's timeline per variant and round
    print("== Timeline per variant and round (ms after t0, Python's clock and the event log's)")
    per_row = defaultdict(lambda: defaultdict(list))
    for key in sorted(k for k in T if re.match(r"[RAXN]\d$", k)):
        tt = T[key]
        t0 = tt["t0"]
        rows = tt.get("rows", N)
        print(f"\n{key}:")
        evs = []
        for d in (f"{key} toPandas", f"{key} write"):
            for x in sorted(x for x, dd in desc.items() if dd == d):
                evs.append((sql_t[x][0], f"SQL {x} start ({d})"))
                evs.append((sql_t[x][1], f"SQL {x} end"))
            for j, v in jobs_of(d):
                evs.append((v[0], f"job {j} start (stages {v[4]})"))
                evs.append((v[1], f"job {j} end"))
        evs += [(v, f"Python: {k}") for k, v in tt.items() if k not in ("rows",)]
        for t, what in sorted(evs):
            print(f"  {t - t0:10,.0f}  {what}")
        if key[0] in "RA":
            xs = [x for x, dd in desc.items() if dd == f"{key} toPandas"]
            end = max(sql_t[x][1] for x in xs)
            j_end = max(v[1] for _, v in jobs_of(f"{key} toPandas"))
            steps = {"decode (job end -> SQL end)": end - j_end,
                     "toPandas after its SQL end": tt["collected"] - end,
                     "apply": tt["scored"] - tt["collected"],
                     "tiers (vectorized)": tt["tiered"] - tt["scored"],
                     "createDataFrame": tt["created"] - tt["tiered"]}
            wx = [x for x, dd in desc.items() if dd == f"{key} write"]
            w_start = min(sql_t[x][0] for x in wx)
            w_end = max(sql_t[x][1] for x in wx)
            steps["write: Python call -> SQL start"] = w_start - tt["created"]
            steps["write: SQL"] = w_end - w_start
            for k, v in steps.items():
                per_row[key[0]][k].append(v * 1e6 / rows)
                print(f"    {k}: {v:,.0f} ms = {v * 1e6 / rows:,.0f} ns per row")
        else:
            wx = [x for x, dd in desc.items() if dd == f"{key} write"]
            w = max(sql_t[x][1] for x in wx) - min(sql_t[x][0] for x in wx)
            per_row[key[0]]["write: SQL"].append(w * 1e6 / N)
            print(f"    write: SQL {w:,.0f} ms = {w * 1e6 / N:,.0f} ns per row")
    print("\nMedian over the rounds (ns per row):")
    for v, steps in per_row.items():
        print(f"  {v}: " + ", ".join(f"{k} {statistics.median(xs):,.0f}" for k, xs in steps.items()))

    # ---- the result stage of the toPandas and the write's stage
    def stage_table(sid, label):
        ts = sorted(tasks[sid], key=lambda e: e["Task Info"]["Task ID"])
        si = stage_info[sid]
        print(f"\n{label}: stage {sid} '{si['Stage Name']}', {len(ts)} tasks")
        tot_rows = tot_res = 0
        for e in ts:
            ti, tm = e["Task Info"], e["Task Metrics"]
            rec = tm["Input Metrics"]["Records Read"]
            res = tm["Result Size"]
            tot_rows += rec
            tot_res += res
            gr = ti["Getting Result Time"]
            gr_ms = ti["Finish Time"] - gr if gr else 0
            print(f"  task {ti['Task ID']:4}: records read {rec:9,}, result {res:11,} B"
                  f"{f' ({res / rec:.2f} B/row)' if rec else ''}, getting result {gr_ms:4} ms"
                  f" (TaskGettingResult events: {len(getting[ti['Task ID']])}), run {tm['Executor Run Time']:6,} ms,"
                  f" deserialize {tm['Executor Deserialize Time']:5,} ms, result ser {tm['Result Serialization Time']}"
                  f" ms, GC {tm['JVM GC Time']} ms, output {tm['Output Metrics']['Records Written']:,} rows /"
                  f" {tm['Output Metrics']['Bytes Written']:,} B")
        if tot_rows:
            print(f"  total: {tot_rows:,} rows, {tot_res:,} B of results ({tot_res / tot_rows:.2f} B/row)")
        print("  RDDs: " + "; ".join(
            f"[{r['RDD ID']}] {r['Name']} (scope {json.loads(r['Scope'])['name'] if r.get('Scope') else '-'}, "
            f"call site {r['Callsite']}, {r['Number of Partitions']} partitions)"
            for r in sorted(si["RDD Info"], key=lambda r: r["RDD ID"])))

    for key in ("R0", "A0", "X0", "N0"):
        for d in (f"{key} toPandas", f"{key} write"):
            for j, v in jobs_of(d):
                for sid in v[4]:
                    if tasks[sid]:
                        stage_table(sid, f"{d}, job {j}")

    # ---- plans
    print("\n== Plans")
    for key in ("R0", "A0", "X0", "N0"):
        for d in (f"{key} toPandas", f"{key} write"):
            for x in sorted(x for x, dd in desc.items() if dd == d):
                print(f"\n-- {d}: execution {x}, initial plan\n{plans[x]['physicalPlanDescription']}")
                if x in final:
                    print(f"-- {d}: execution {x}, final plan\n{final[x]['physicalPlanDescription']}")

                def walk(n, depth=0):
                    ms = ", ".join(f"{m['name']} ({m['metricType']})" for m in n.get("metrics", []))
                    print("   " + "  " * depth + f"{n['nodeName']}: {ms}")
                    for ch in n["children"]:
                        walk(ch, depth + 1)
                print(f"-- {d}: SparkPlanInfo (final), node: metrics")
                walk((final.get(x) or plans[x])["sparkPlanInfo"])

    # ---- M: the maxResultSize abort
    print("\n== M: toPandas with spark.driver.maxResultSize=16m")
    for e in evm:
        t = e["Event"]
        if t in ("SparkListenerJobStart", "SparkListenerJobEnd", "SparkListenerStageCompleted"):
            print("  " + json.dumps({k: e[k] for k in e if k in ("Event", "Job ID", "Job Result")})[:600])
            if t == "SparkListenerStageCompleted":
                si = e["Stage Info"]
                print(f"    stage {si['Stage ID']} '{si['Stage Name']}': {si.get('Failure Reason', '(no failure)')}")
        elif t == "SparkListenerTaskEnd":
            ti = e["Task Info"]
            print(f"  task {ti['Task ID']}: {e['Task End Reason']['Reason']}, result "
                  f"{e['Task Metrics']['Result Size'] if e.get('Task Metrics') else '-'} B, getting result "
                  f"{ti['Getting Result Time']}, failed {ti['Failed']}, killed {ti['Killed']}")
        elif t.endswith("SQLExecutionEnd"):
            print("  " + json.dumps(e)[:400])
    print(f"  Python: {T['M'].get('error')}")

    print(f"\n== Check: R0's scores against N0's: {T['check']['rows']:,} rows, {T['check']['differ']:,} differ")

    # ---- the driver log
    lines = [ln.rstrip("\n") for ln in open(f"{base}/driver.log")]

    def between(a, b):
        return [ln for ln in lines if a <= ln[:21] <= b]

    def stamp(ms):
        return time.strftime("%y/%m/%d %H:%M:%S", time.gmtime(ms / 1000)) + f".{int(ms % 1000):03d}"

    r0 = T["R0"]
    seg = between(stamp(r0["t0"] - 200), stamp(r0["written"] + 500))
    print(f"\n== Driver log (INFO), round 0 of R: {len(seg)} lines; kinds:")
    kinds = defaultdict(int)
    for ln in seg:
        kinds[re.sub(r"\d+", "N", ln[22:])[:120]] += 1
    for k, n in sorted(kinds.items(), key=lambda kv: -kv[1]):
        print(f"  {n:5} {k}")
    print("\nRound 0 of R, the lines (the per-task Starting / Finished lines after the first 3 of each kind):")
    seen = defaultdict(int)
    for ln in seg:
        k = re.sub(r"\d+", "N", ln[22:])[:60]
        seen[k] += 1
        if seen[k] <= 3 or "WARN" in ln[:30] or "ERROR" in ln[:30]:
            print("  " + ln[:400])
    print("\nM, the lines from the toPandas to the failure:")
    m = T["M"]
    for ln in between(stamp(m["t0"] - 200), stamp(m["failed"] + 200)):
        if not re.search(r"Starting task|Running task|BlockManagerInfo: Added|MemoryStore: Block taskresult", ln):
            print("  " + ln[:600])
    print("\nWARN and ERROR lines of the whole run:")
    for ln in lines:
        if re.match(r"\S+ \S+ (WARN|ERROR) ", ln):
            print("  " + ln[:400])


if __name__ == "__main__":
    if not REPORT_ONLY:
        run()
    report()
