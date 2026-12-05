"""Skewed and small-file output on real Spark 3.5.9 (local mode): what Scenario 15's simulation must reproduce.

    services: none. Run: source scripts/env.sh; unset JAVA_TOOL_OPTIONS
              .venv/bin/python reference/local/skewed_output.py build/skewed_output \
                  > reference/local/skewed_output.txt
         (`--report-only` after the directory re-reads an earlier run's event log and files: the writes take ~6 min)

Scenario 15's cause is a write change: `events_enriched` gets a second partition column, `country`, and the
developer adds `repartition("dt", "country")` before `partitionBy("dt", "country")` to avoid one file per task per
country. Country is a low-cardinality, skewed column. This script writes the same enriched rows (the production
schema; an events x customers sort-merge join, as in the job) in seven ways and prints, for each: the final plan's
exchange / read / sort / write lines, the write stage's tasks and rows per task, the write's SQL metrics (files,
dynamic partitions), the files in the biggest country's directory and their names.

A. partitionBy("dt")                                   the job before the change
B. partitionBy("dt", "country")                        no repartition: files = tasks x countries
C. repartition("dt", "country") + partitionBy(...)     the change
D. C + spark.sql.files.maxRecordsPerFile               smaller files, the same tasks
E. repartition(192, "dt", "country") + partitionBy     an explicit partition number (no AQE coalescing)
F. SELECT /*+ REBALANCE(dt, country) */ + partitionBy AQE splits the skewed partition (rebalance)
G. repartition("dt", "country", salt) + partitionBy    salt = pmod(hash(event_id), 8)

Local scale: 2,000,000 events, 200 countries (the biggest has 19 % of the rows), 48 shuffle partitions,
advisoryPartitionSizeInBytes 4m (so AQE has something to coalesce and split at this size).
"""

import glob
import json
import os
import re
import shutil
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

base = os.path.abspath(sys.argv[1])
logs = f"{base}/eventlog"
REPORT_ONLY = "--report-only" in sys.argv[2:]  # re-read an earlier run's event log and output

DT = "2026-12-01"
DAY0 = 1796083200        # 2026-12-01 00:00 UTC
N = 2_000_000

# 200 countries: a European retailer's traffic (DE 19 %, GB 12 %, FR 9 % ...), the rest a Zipf tail
top = [("DE", .19), ("GB", .12), ("FR", .09), ("NL", .065), ("IT", .06), ("ES", .055), ("PL", .05), ("AT", .035),
       ("BE", .03), ("CH", .03), ("SE", .025), ("US", .025), ("DK", .02), ("CZ", .015), ("IE", .015)]
rest = [c for c in (chr(65 + i // 26) + chr(65 + i % 26) for i in range(26 * 26)) if c not in dict(top)][:185]
w = [1 / (k + 1) ** 1.1 for k in range(len(rest))]
left = 1 - sum(s for _, s in top)
shares = top + [(c, left * x / sum(w)) for c, x in zip(rest, w, strict=True)]
cum, acc = [], 0.0
for c, s in shares:
    acc += s
    cum.append((c, acc))


META = [  # (key, label, partition columns, extra conf)
    ("A", "partitionBy(dt)", ["dt"], {}),
    ("B", "partitionBy(dt, country)", ["dt", "country"], {}),
    ("C", "repartition(dt, country) + partitionBy(dt, country)", ["dt", "country"], {}),
    ("D", "C + maxRecordsPerFile=40000", ["dt", "country"], {"spark.sql.files.maxRecordsPerFile": "40000"}),
    ("E", "repartition(192, dt, country) + partitionBy(dt, country)", ["dt", "country"], {}),
    ("F", "SELECT /*+ REBALANCE(dt, country) */ + partitionBy(dt, country)", ["dt", "country"], {}),
    ("G", "repartition(dt, country, pmod(hash(event_id), 8)) + partitionBy(dt, country)", ["dt", "country"], {}),
]


def write_variants():
    global spark, sc
    shutil.rmtree(base, ignore_errors=True)
    os.makedirs(logs)
    log4j = f"{base}/log4j2.properties"
    with open(log4j, "w") as fh:
        fh.write(f"""rootLogger.level = warn
    rootLogger.appenderRef.f.ref = F
    appender.f.type = File
    appender.f.name = F
    appender.f.append = false
    appender.f.fileName = {base}/driver.log
    appender.f.layout.type = PatternLayout
    appender.f.layout.pattern = %d{{HH:mm:ss.SSS}} [%t] %p %c{{1}}: %m%n
    """)
        for i, name in enumerate([
                "org.apache.spark.sql.execution.datasources.FileFormatWriter",
                "org.apache.spark.sql.execution.adaptive.ShufflePartitionsUtil",
                "org.apache.spark.sql.execution.adaptive.OptimizeSkewInRebalancePartitions",
                "org.apache.spark.sql.execution.datasources.InsertIntoHadoopFsRelationCommand",
                "org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol",
                "org.apache.spark.sql.execution.datasources.InMemoryFileIndex",
                "org.apache.spark.util.HadoopFSUtils"]):
            fh.write(f"logger.l{i}.name = {name}\nlogger.l{i}.level = info\n")

    spark = (SparkSession.builder.master("local[4]").appName("skewed-output")
             .config("spark.driver.extraJavaOptions", f"-Dlog4j.configurationFile=file:{log4j}")
             .config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", f"file://{logs}")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.shuffle.partitions", "48")
             .config("spark.sql.autoBroadcastJoinThreshold", "-1")          # a sort-merge join, as in the job
             .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "4m")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())
    sc = spark.sparkContext

    def h(k):
        return F.abs(F.xxhash64(F.col("id"), F.lit(k)))


    def u(k):
        return (h(k) % 1_000_000) / 1_000_000.0


    country = F.lit(cum[-1][0])
    for c, edge in reversed(cum[:-1]):
        country = F.when(u(7) < edge, F.lit(c)).otherwise(country)

    events = (spark.range(0, N, 1, 8).select(
        (F.lit(9_300_000_000) + F.col("id") * 7).alias("event_id"),
        (F.lit(DAY0) + F.floor(F.col("id") * 86400 / N)).cast("timestamp").alias("event_ts"),
        (F.lit(5_000_000) + h(1) % (N // 25)).alias("session_id"),
        (h(2) % 100_000).alias("customer_id"),
        (h(3) % 46_261).alias("page_id"),
        F.element_at(F.array(*[F.lit(x) for x in ["page_view", "click", "add_to_cart", "search", "purchase"]]),
                     (h(4) % 5 + 1).cast("int")).alias("event_type"),
        F.element_at(F.array(*[F.lit(x) for x in ["mobile", "desktop", "tablet"]]), (h(5) % 3 + 1).cast("int"))
        .alias("device"),
        country.alias("country"),
        F.when(u(8) < 0.03, F.round(u(9) * 180, 2)).alias("revenue"),
        F.when(u(10) < 0.2, F.concat(F.lit("bf26_"), (h(11) % 30).cast("string"))).alias("campaign"),
        F.element_at(F.array(*[F.lit(x) for x in ["home", "category", "product", "cart", "checkout", "search"]]),
                     (h(12) % 6 + 1).cast("int")).alias("page_type"),
        (h(13) % 8).cast("int").alias("funnel_step"),
        F.lit(DT).cast("date").alias("dt")))
    customers = spark.range(0, 100_000, 1, 2).select(
        F.col("id").alias("customer_id"),
        F.element_at(F.array(*[F.lit(x) for x in ["new", "casual", "regular", "vip"]]), (h(20) % 4 + 1).cast("int"))
        .alias("segment"),
        F.element_at(F.array(*[F.lit(x) for x in ["none", "silver", "gold"]]), (h(21) % 3 + 1).cast("int"))
        .alias("loyalty_tier"),
        F.element_at(F.array(*[F.lit(c) for c, _ in top]), (h(22) % len(top) + 1).cast("int")).alias("home_country"))
    sc.setJobDescription("inputs")
    events.write.mode("overwrite").parquet(f"{base}/in/events")
    customers.write.mode("overwrite").parquet(f"{base}/in/customers")


    def enriched():
        e = spark.read.parquet(f"{base}/in/events")
        c = spark.read.parquet(f"{base}/in/customers")
        return e.join(c, "customer_id")


    def rebalanced():
        """PySpark's DataFrame.hint passes only str / list / numbers, and the REBALANCE hint needs columns
        ("REBALANCE Hint parameter should include columns, but dt, country found"; a Column argument is refused by
        PySpark itself): from PySpark the column-wise hint goes through SQL."""
        enriched().createOrReplaceTempView("enriched")
        return spark.sql("SELECT /*+ REBALANCE(dt, country) */ * FROM enriched")


    salt = F.pmod(F.hash("event_id"), F.lit(8))
    build = {
        "A": enriched, "B": enriched, "C": lambda: enriched().repartition("dt", "country"),
        "D": lambda: enriched().repartition("dt", "country"), "E": lambda: enriched().repartition(192, "dt", "country"),
        "F": rebalanced, "G": lambda: enriched().repartition("dt", "country", salt),
    }
    for key, label, parts, conf in META:
        for k, v in conf.items():
            spark.conf.set(k, v)
        sc.setJobDescription(f"{key}: {label}")
        build[key]().write.mode("overwrite").partitionBy(*parts).parquet(f"{base}/out/{key}")
        for k in conf:
            spark.conf.unset(k)
    # H. the day read back as the daily aggregates read it (basePath + the dt directory): 200 country directories
    for key in ("A", "C", "B"):
        sc.setJobDescription(f"H{key}: read back {key}")
        out = f"{base}/out/{key}"
        back = spark.read.option("basePath", out).parquet(f"{out}/dt={DT}")
        back.groupBy("dt", "country").count().collect()
    spark.stop()
    time.sleep(1)


if not REPORT_ONLY:
    write_variants()

# ------------------------------------------------------------------- the event log
names, values, jobs, stage_tasks, plans, descs = {}, {}, {}, {}, {}, {}
stage_names = {}
for line in open(sorted(glob.glob(f"{logs}/*"))[-1]):
    d = json.loads(line)
    ev = d["Event"]
    if ev.endswith(("SQLExecutionStart", "SQLAdaptiveExecutionUpdate")):
        def walk(info, eid):
            for m in info.get("metrics", []):
                names[m["accumulatorId"]] = (eid, info["nodeName"], m["name"])
            for ch in info.get("children", []):
                walk(ch, eid)
        walk(d["sparkPlanInfo"], d["executionId"])
        plans[d["executionId"]] = d["physicalPlanDescription"]
        if "description" in d:
            descs[d["executionId"]] = d["description"]
    elif ev.endswith("DriverAccumUpdates"):
        for aid, v in d["accumUpdates"]:
            values[aid] = values.get(aid, 0) + v
    elif ev == "SparkListenerJobStart":
        jobs[d["Job ID"]] = (d["Properties"].get("spark.job.description", ""),
                             [s["Stage ID"] for s in d["Stage Infos"]])
        for si in d["Stage Infos"]:
            stage_names[si["Stage ID"]] = si["Stage Name"]
    elif ev == "SparkListenerTaskEnd":
        m, ti = d["Task Metrics"], d["Task Info"]
        stage_tasks.setdefault(d["Stage ID"], []).append(
            (m["Output Metrics"]["Records Written"], m["Output Metrics"]["Bytes Written"],
             m["Shuffle Read Metrics"]["Total Records Read"] if "Shuffle Read Metrics" in m else 0,
             m["Memory Bytes Spilled"], m["Executor Run Time"]))
        for a in ti["Accumulables"]:
            if a["ID"] in names:
                try:
                    values[a["ID"]] = values.get(a["ID"], 0) + int(a["Update"])
                except (TypeError, ValueError):
                    pass

print(f"rows {N}, countries {len(shares)}, the biggest: {shares[0][0]} {shares[0][1]:.0%}, shuffle partitions 48, "
      "advisory partition size 4m")
for key, label, parts, conf in META:
    eid = next(e for e, ds in descs.items()
               if ds.startswith(f"{key}: ") and "InsertIntoHadoopFsRelationCommand" in plans[e])
    plan = plans[eid]
    final = plan.split("== Final Plan ==")[1].split("== Initial Plan ==")[0] if "== Final Plan ==" in plan else plan
    tree = [ln.strip() for ln in final.split("\n\n")[0].splitlines() if ln.strip()]
    ids = [m.group(2) for m in (re.search(r"(Exchange|AQEShuffleRead|Sort|WriteFiles|Execute \w+) \((\d+)\)", ln)
                                for ln in tree) if m]
    keep = []
    for i in ids:  # the node's block in the plan's details: its Arguments line
        block = re.search(rf"\n\({i}\) ([^\n]*)\n(?:[^\n]+\n)*?Arguments: ([^\n]*)", plan)
        if block:
            args = re.sub(r"#\d+L?", "", block.group(2))
            keep.append(f"({i}) {block.group(1).strip()}: {args[:220]}")
    out_stages = [s for j, (dd, ss) in jobs.items() if dd.startswith(f"{key}: ") for s in ss
                  if any(t[0] for t in stage_tasks.get(s, []))]
    print(f"\n=== {key}. {label}" + (f"  ({', '.join(f'{k}={v}' for k, v in conf.items())})" if conf else ""))
    for ln in keep:
        print(f"  plan: {ln}")
    for s in out_stages:
        ts = stage_tasks[s]
        recs = sorted(t[0] for t in ts)
        nonempty = [r for r in recs if r]
        print(f"  write stage {s}: {len(ts)} tasks, {len(nonempty)} wrote rows; records per task: median "
              f"{recs[len(recs) // 2]}, max {recs[-1]} ({recs[-1] / sum(recs):.1%} of {sum(recs)}); "
              f"spilled {sum(t[3] for t in ts)} bytes; executor run time {sum(t[4] for t in ts)} ms")
    metrics = {n: values.get(a) for a, (e2, node, n) in names.items() if e2 == eid and node.startswith("Execute")}
    print("  write metrics: " + ", ".join(f"{k} = {v}" for k, v in sorted(metrics.items()) if v is not None))
    reads = {n: values.get(a) for a, (e2, node, n) in names.items() if e2 == eid and node == "AQEShuffleRead"}
    if reads:
        print("  AQEShuffleRead metrics: " + ", ".join(f"{k} = {v}" for k, v in sorted(reads.items())
                                                       if v is not None and k != "partition data size"))
    out = f"{base}/out/{key}"
    files = [f for f in glob.glob(f"{out}/**/*.parquet", recursive=True)]
    dirs = sorted({os.path.dirname(f) for f in files})
    big = [f for f in files if "country=DE" in f] if "country" in parts else files
    print(f"  output: {len(files)} files in {len(dirs)} directories; country=DE: {len(big)} files, "
          f"{sum(os.path.getsize(f) for f in big)} bytes")
    eg = sorted(os.path.relpath(f, out) for f in big)
    print(f"  e.g. {eg[0]}" + (f" … {eg[-1]}" if len(eg) > 1 else ""))
    tasks_in_names = sorted({re.match(r"part-(\d{5})", os.path.basename(f)).group(1) for f in big})
    counters = sorted({re.search(r"[.-](c\d{3})\.", os.path.basename(f)).group(0)[:-1] for f in big})
    print(f"  country=DE file names: tasks {tasks_in_names[:6]}{' …' if len(tasks_in_names) > 6 else ''}, "
          f"counters {counters[:6]}{' …' if len(counters) > 6 else ''}")

print("\n=== H. the day read back (basePath + dt directory): listing jobs and the scan")
for key in ("A", "C", "B"):
    print(f"  {key}:")
    for j, (dd, ss) in jobs.items():
        if dd.startswith("Listing leaf files") and f"/out/{key}/" in dd:
            stages = [(sx, stage_names.get(sx), len(stage_tasks.get(sx, []))) for sx in ss]
            print(f"    listing job {j}: {dd.split('<br/>')[0]!r}, stages {stages}; description continues "
                  f"{dd.split('<br/>', 1)[1][:60].replace(base, '<dir>')!r}…")
    for e in (e for e, ds in descs.items() if ds.startswith(f"H{key}: ")):
        sm = {n: values.get(a) for a, (e2, node, n) in names.items() if e2 == e and node.startswith("Scan")}
        print("    scan: " + ", ".join(f"{k} = {v}" for k, v in sorted(sm.items()) if v is not None))

print("\n=== INFO lines (driver.log): AQE, commit")
seen = {}
for line in open(f"{base}/driver.log"):
    line = line.rstrip()
    k = re.sub(r"[0-9a-f-]{36}|\d+", "N", line.split(": ", 1)[-1])[:70]
    seen[k] = seen.get(k, 0) + 1
    if seen[k] <= 2:
        print(re.sub(r"^\S+ ", "", line.replace(base, "<dir>")))
