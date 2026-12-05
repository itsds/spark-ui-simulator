"""A reused DataFrame with and without cache on real Spark 3.5.9 (local mode): what Scenario 13 must reproduce.

    services: none. Run: source scripts/env.sh; unset JAVA_TOOL_OPTIONS
              .venv/bin/python reference/local/cache_reuse.py build/cache_reuse > reference/local/cache_reuse.txt
         (`--report-only` after the directory re-reads an earlier run's event log)

Scenario 13's cause is a code change: the enrichment's `enriched` DataFrame (events x page catalog (broadcast) x
customers (sort-merge join), as in the job) feeds four actions: a row-count gate, the write and two daily aggregates
that used to read the written table back. ref04 (YARN) has cache/persist over a scan without an exchange; this
script checks what ref04 can't show: a cached plan that contains a broadcast and a sort-merge join under AQE.

A. no cache: enriched.count(), enriched.write, enriched.groupBy(funnel).write, enriched.groupBy(customer).write
B. enriched.cache(), the same four actions, enriched.unpersist()
C. persist(StorageLevel.MEMORY_AND_DISK) (PySpark's constant) and persist() with no argument: the storage levels
   the event log records
D. the cost of a cache, on A's written events_enriched read back (the enriched rows, in the join's order):
   D1 cache() + count() builds it (a scan + the batch builder), D2 a noop write reads every column back from it,
   D3 a noop write over the Parquet files (the baseline scan), D4 the same rows cached in 2 big blocks
   (bytes per row at production block sizes: ~1.7 M rows per block); three rounds each

It prints, per action: its jobs and stages (tasks, ran or skipped, the RDDs a stage lists with their storage
level and call site), the input and shuffle bytes per stage, the formatted plan; then the cached RDD's blocks
(block updates are logged here: off by default in production), cached bytes per row and per batch, and the SQL
metrics of the cached plan in each execution.

Local scale: 6,000,000 events (~20 per customer, as in production), 300,000 customers, 46,261 pages, 24 shuffle
partitions; the events' value mix follows the production schema (revenue on 3 % of events, a campaign on 20 %).
"""

import glob
import json
import os
import shutil
import sys
import time
from collections import defaultdict

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

base = os.path.abspath(sys.argv[1])
logs = f"{base}/eventlog"
REPORT_ONLY = "--report-only" in sys.argv[2:]

DT = "2026-12-08"
DAY0 = 1796688000        # 2026-12-08 00:00 UTC
N = 6_000_000
CUSTOMERS = 300_000
ROUNDS = 3
PAGES = 46_261


def run():
    shutil.rmtree(base, ignore_errors=True)
    os.makedirs(logs)
    spark = (SparkSession.builder.master("local[4]").appName("cache-reuse")
             .config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", f"file://{logs}")
             .config("spark.eventLog.logBlockUpdates.enabled", "true")      # to measure the cached blocks
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.shuffle.partitions", "24")
             .config("spark.sql.autoBroadcastJoinThreshold", "-1")   # the customers: a sort-merge join, as in the job
             .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "4m")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())
    sc = spark.sparkContext

    def h(k):
        return F.abs(F.xxhash64(F.col("id"), F.lit(k)))

    def u(k):
        return (h(k) % 1_000_000) / 1_000_000.0

    def pick(values, k):
        return F.element_at(F.array(*[F.lit(x) for x in values]), (h(k) % len(values) + 1).cast("int"))

    countries = ["DE", "GB", "FR", "NL", "IT", "ES", "PL", "AT", "BE", "CH", "SE", "DK", "CZ", "IE", "NO"]
    events = (spark.range(0, N, 1, 8).select(
        (F.lit(9_300_000_000) + F.col("id") * 7).alias("event_id"),
        (F.lit(DAY0) + F.floor(F.col("id") * 86400 / N)).cast("timestamp").alias("event_ts"),
        (F.lit(5_000_000) + h(1) % (N // 25)).alias("session_id"),
        (h(2) % CUSTOMERS).alias("customer_id"),
        (h(3) % PAGES).alias("page_id"),
        pick(["page_view", "click", "add_to_cart", "search", "purchase"], 4).alias("event_type"),
        F.concat(F.lit("https://www.shop.example/p/"), (h(14) % 99999).cast("string"),
                 F.when(u(10) < 0.2, F.concat(F.lit("?utm_campaign=BF26_"), (h(11) % 30).cast("string")))
                 .otherwise(F.lit(""))).alias("page_url"),
        pick(["mobile", "desktop", "tablet"], 5).alias("device"),
        pick(countries, 7).alias("country"),
        F.when(u(8) < 0.03, F.round(u(9) * 180, 2)).alias("revenue"),
        (u(15) < 0.07).alias("is_bot"),
        F.lit(DT).cast("date").alias("dt")))
    pages = spark.range(0, PAGES, 1, 1).select(
        F.col("id").alias("page_id"), pick(["home", "category", "product", "cart", "checkout", "search"], 12)
        .alias("page_type"), (h(13) % 8).cast("int").alias("funnel_step"))
    customers = spark.range(0, CUSTOMERS, 1, 2).select(
        F.col("id").alias("customer_id"), pick(["new", "casual", "regular", "vip"], 20).alias("segment"),
        pick(["none", "silver", "gold"], 21).alias("loyalty_tier"), pick(countries, 22).alias("home_country"),
        (u(23) < 0.03).alias("is_deleted"))
    sc.setJobDescription("inputs")
    events.write.mode("overwrite").partitionBy("dt").parquet(f"{base}/in/events")
    pages.write.mode("overwrite").parquet(f"{base}/in/pages")
    customers.write.mode("overwrite").parquet(f"{base}/in/customers")

    def enriched():
        e = spark.read.option("basePath", f"{base}/in/events").parquet(f"{base}/in/events/dt={DT}")
        p = spark.read.parquet(f"{base}/in/pages")
        c = spark.read.parquet(f"{base}/in/customers")
        return (e.where(~F.col("is_bot"))
                .select("event_id", "event_ts", "session_id", "customer_id", "page_id", "event_type", "device",
                        "country", "revenue",
                        F.lower(F.regexp_extract("page_url", "utm_campaign=([^&]+)", 1)).alias("campaign"), "dt")
                .join(F.broadcast(p.select("page_id", "page_type", "funnel_step")), "page_id")
                .join(c.where(~F.col("is_deleted")).select("customer_id", "segment", "loyalty_tier", "home_country"),
                      "customer_id"))

    def actions(key, df):
        sc.setJobDescription(f"{key}1: count")
        n = df.count()
        sc.setJobDescription(f"{key}2: write events_enriched")
        df.write.mode("overwrite").partitionBy("dt").parquet(f"{base}/out/{key}/events_enriched")
        sc.setJobDescription(f"{key}3: daily_funnel")
        (df.groupBy("dt", "page_type", "funnel_step", "device", "country")
         .agg(F.count("*").alias("events"), F.sum("revenue").alias("revenue"))
         .write.mode("overwrite").partitionBy("dt").parquet(f"{base}/out/{key}/daily_funnel"))
        sc.setJobDescription(f"{key}4: customer_daily_activity")
        (df.groupBy("dt", "customer_id")
         .agg(F.count("*").alias("events"), F.sum("revenue").alias("spend"),
              F.min("event_ts").alias("first_seen"), F.max("event_ts").alias("last_seen"))
         .write.mode("overwrite").partitionBy("dt").parquet(f"{base}/out/{key}/customer_daily_activity"))
        return n

    actions("A", enriched())
    cached = enriched().cache()
    rows = actions("B", cached)
    cached.unpersist()
    for key, df in (("C1", enriched().persist(StorageLevel.MEMORY_AND_DISK)), ("C2", enriched().persist())):
        sc.setJobDescription(f"{key}: count")
        df.count()
        df.unpersist(blocking=True)
    print("spark.sql.optimizer.canChangeCachedPlanOutputPartitioning =",
          spark.conf.get("spark.sql.optimizer.canChangeCachedPlanOutputPartitioning"), file=sys.stderr)
    with open(f"{base}/conf.txt", "w") as fh:
        for k in ("spark.sql.optimizer.canChangeCachedPlanOutputPartitioning",
                  "spark.sql.inMemoryColumnarStorage.batchSize", "spark.sql.inMemoryColumnarStorage.compressed"):
            fh.write(f"{k} = {spark.conf.get(k)}\n")
        fh.write(f"rows of enriched = {rows}\n")
    out = f"{base}/out/A/events_enriched"
    for r in range(ROUNDS):
        d = spark.read.parquet(out).cache()
        sc.setJobDescription(f"D1 round {r}: cache + count")
        d.count()
        sc.setJobDescription(f"D2 round {r}: noop write from the cache")
        d.write.format("noop").mode("overwrite").save()
        d.unpersist(blocking=True)
        sc.setJobDescription(f"D3 round {r}: noop write from Parquet")
        spark.read.parquet(out).write.format("noop").mode("overwrite").save()
    d = spark.read.parquet(out).coalesce(2).cache()
    sc.setJobDescription("D4: cache in 2 blocks + count")
    d.count()
    d.unpersist(blocking=True)
    spark.stop()
    time.sleep(1)


if not REPORT_ONLY:
    run()

# ------------------------------------------------------------------- the event log
events = [json.loads(line) for line in open(sorted(glob.glob(f"{logs}/*"))[-1])]
metric_names, sql_desc, plans, updates = {}, {}, {}, defaultdict(int)
jobs, stages, tasks = {}, {}, defaultdict(list)
blocks = {}  # block id -> (memory, disk, level)
unpersisted = []
for d in events:
    ev = d["Event"]
    if ev.endswith(("SQLExecutionStart", "SQLAdaptiveExecutionUpdate")):
        def walk(info, eid):
            for m in info.get("metrics", []):
                metric_names.setdefault(m["accumulatorId"], (eid, info["nodeName"], m["name"]))
            for ch in info.get("children", []):
                walk(ch, eid)
        walk(d["sparkPlanInfo"], d["executionId"])
        updates[d["executionId"]] += ev.endswith("Update")
        plans[d["executionId"]] = d["physicalPlanDescription"]
        if ev.endswith("Start"):
            sql_desc[d["executionId"]] = d["description"]
    elif ev == "SparkListenerJobStart":
        jobs[d["Job ID"]] = dict(sql=d["Properties"].get("spark.sql.execution.id"), stages=d["Stage IDs"],
                                 desc=d["Properties"].get("spark.job.description"),
                                 scope=d["Properties"].get("spark.rdd.scope"))
        for si in d["Stage Infos"]:
            stages.setdefault(si["Stage ID"], dict(name=si["Stage Name"], tasks=si["Number of Tasks"],
                                                   parents=si["Parent IDs"], rdds=si["RDD Info"], ran=False))
    elif ev == "SparkListenerStageCompleted":
        stages[d["Stage Info"]["Stage ID"]]["ran"] = True
    elif ev == "SparkListenerTaskEnd":
        tasks[d["Stage ID"]].append(d)
    elif ev == "SparkListenerBlockUpdated":
        b = d["Block Updated Info"]
        if b["Block ID"].startswith("rdd_"):
            lvl = b["Storage Level"]
            blocks[b["Block ID"]] = (b["Memory Size"], b["Disk Size"], (lvl["Use Disk"], lvl["Use Memory"],
                                                                         lvl["Deserialized"]))
    elif ev == "SparkListenerUnpersistRDD":
        unpersisted.append(d["RDD ID"])


def level(sl):
    if not (sl["Use Disk"] or sl["Use Memory"]):
        return "-"
    parts = [p for p, on in (("Disk", sl["Use Disk"]), ("Memory", sl["Use Memory"])) if on]
    return " ".join(parts) + (" Deserialized" if sl["Deserialized"] else " Serialized") + f" {sl['Replication']}x"


def stage_line(sid):
    s = stages[sid]
    ts = tasks.get(sid, [])
    inp = sum(t["Task Metrics"]["Input Metrics"]["Bytes Read"] for t in ts)
    rec = sum(t["Task Metrics"]["Input Metrics"]["Records Read"] for t in ts)
    sw = sum(t["Task Metrics"]["Shuffle Write Metrics"]["Shuffle Bytes Written"] for t in ts)
    sr = sum(t["Task Metrics"]["Shuffle Read Metrics"]["Remote Bytes Read"]
             + t["Task Metrics"]["Shuffle Read Metrics"]["Local Bytes Read"] for t in ts)
    state = f"ran {len(ts)} tasks" if s["ran"] else "skipped"
    return (f"  stage {sid} ({s['tasks']} tasks, parents {s['parents']}) {state}: input {inp:,} B / {rec:,} records,"
            f" shuffle read {sr:,} B, shuffle write {sw:,} B — {s['name'][:40]}")


print(f"events {N:,}, customers {CUSTOMERS:,}, pages {PAGES:,}, shuffle partitions 24, local[4]\n")
for eid in sorted(sql_desc):
    print(f"=== execution {eid}: {sql_desc[eid]}  ({updates[eid]} AQE updates)")
    for jid in sorted(j for j in jobs if jobs[j]["sql"] == str(eid)):
        j = jobs[jid]
        print(f" job {jid} ({j['desc']}), stages {j['stages']}, job scope {j['scope']}")
        for sid in sorted(j["stages"]):
            print(stage_line(sid))
            for r in sorted(stages[sid]["rdds"], key=lambda r: r["RDD ID"]):
                sl = r["Storage Level"]
                if sl["Use Disk"] or sl["Use Memory"] or r["Name"] == "FileScanRDD":
                    name = r["Name"].splitlines()[0][:60]
                    print(f"      rdd {r['RDD ID']} {name!r} scope {r.get('Scope')} level [{level(sl)}] "
                          f"partitions {r['Number of Partitions']} callsite {r['Callsite'][:34]!r}")
    print()

print("=== jobs outside SQL executions")
for jid, j in sorted(jobs.items()):
    if j["sql"] is None:
        print(f" job {jid} ({j['desc']}), stages {j['stages']}")
print()

KEYS = ["B1", "B2", "B4", "A4", "A1"]
for eid, desc in sorted(sql_desc.items()):
    if desc.split(":")[0] in KEYS:
        print(f"=== plan of execution {eid} ({desc})")
        print(plans[eid].split("\n\n\n")[0])
        for chunk in plans[eid].split("\n\n"):
            head = chunk.strip().splitlines()[0] if chunk.strip() else ""
            if head.startswith(("(", "== ")) and any(k in head for k in ("InMemory", "Exchange", "HashAggregate",
                                                                         "TableCache", "Scan parquet")):
                print("   " + chunk.strip().replace("\n", "\n   "))
        print()

print("=== conf and rows")
conf = dict(line.strip().split(" = ") for line in open(f"{base}/conf.txt"))
for k, v in conf.items():
    print(f"  {k} = {v}")
rows = int(conf["rows of enriched"])
print()
print("=== cached RDD blocks (block updates logged; every cached RDD holds the enriched rows)")
by_rdd = defaultdict(list)
for bid, (mem, disk, lvl) in blocks.items():
    by_rdd[bid.split("_")[1]].append((mem, disk, lvl))
for rid, bl in sorted(by_rdd.items(), key=lambda kv: int(kv[0])):
    mem = sum(b[0] for b in bl)
    disk = sum(b[1] for b in bl)
    print(f" rdd {rid}: {len(bl)} blocks, memory {mem:,} B, disk {disk:,} B ({(mem + disk) / rows:.1f} B per row), "
          f"levels (disk, memory, deserialized) {sorted({b[2] for b in bl})}")
print(f" unpersisted rdds: {unpersisted}")
print()
print("=== cache reads: input records (CachedBatches) and bytes per stage reading the cache")
for sid in sorted(tasks):
    ts = tasks[sid]
    rdds = stages[sid]["rdds"]
    names = {r["Name"] for r in rdds}
    if any("InMemoryTableScan" in (r.get("Scope") or "") for r in rdds):
        inp = sum(t["Task Metrics"]["Input Metrics"]["Bytes Read"] for t in ts)
        rec = sum(t["Task Metrics"]["Input Metrics"]["Records Read"] for t in ts)
        print(f"  stage {sid}: {len(ts)} tasks, input {inp:,} B in {rec:,} records")
print()

print("=== SQL metrics of InMemoryTableScan and the cached plan, per execution")
acc = defaultdict(int)
for d in events:
    if d["Event"] == "SparkListenerTaskEnd":
        for a in d["Task Info"]["Accumulables"]:
            if a["ID"] in metric_names and "Update" in a:
                try:
                    acc[a["ID"]] += int(a["Update"])
                except ValueError:
                    pass
    elif d["Event"].endswith("DriverAccumUpdates"):
        for i, v in d["accumUpdates"]:
            if i in metric_names:
                acc[i] += v
for i, (eid, node, name) in sorted(metric_names.items()):
    if node in ("InMemoryTableScan", "TableCacheQueryStage") or sql_desc.get(eid, "").startswith("B"):
        if node in ("InMemoryTableScan",) or name in ("number of output rows", "number of files read"):
            print(f"  #{i} exec {eid} {node} / {name} = {acc.get(i, 0):,}")

print()
print("=== D: the cost of a cache (executor run time summed over a job's tasks that ran, in ms; per row in ns)")
run_by_desc = defaultdict(list)
for jid, j in sorted(jobs.items()):
    if (j["desc"] or "").startswith("D"):
        ran = [sid for sid in j["stages"] if stages[sid]["ran"]]
        ms = sum(t["Task Metrics"]["Executor Run Time"] for sid in ran for t in tasks[sid])
        cpu = sum(t["Task Metrics"]["Executor CPU Time"] for sid in ran for t in tasks[sid]) / 1e6
        inp = sum(t["Task Metrics"]["Input Metrics"]["Bytes Read"] for sid in ran for t in tasks[sid])
        rec = sum(t["Task Metrics"]["Input Metrics"]["Records Read"] for sid in ran for t in tasks[sid])
        ntasks = sum(len(tasks[sid]) for sid in ran)
        run_by_desc[j["desc"]].append(ms)
        print(f"  job {jid} ({j['desc']}): stages {ran}, {ntasks} tasks, run {ms:,} ms, cpu {cpu:,.0f} ms, "
              f"input {inp:,} B / {rec:,} records")
per_round = defaultdict(list)  # D1 / D2 / D3: the run time of each round's jobs, summed
for desc, ms in sorted(run_by_desc.items()):
    per_round[desc.split(" round")[0].split(":")[0]].append(sum(ms))
for k, v in sorted(per_round.items()):
    print(f"  {k}: {v} ms per round -> median {sorted(v)[len(v) // 2] * 1e6 / rows:.0f} ns per row")
b1, b2, b3 = (sorted(per_round[k])[len(per_round[k]) // 2] * 1e6 / rows for k in ("D1", "D2", "D3"))
print(f"  building the cache: D1 - D3 = {b1 - b3:.0f} ns per row; reading every column back: D2 = {b2:.0f} ns per row"
      f" (Parquet scan D3: {b3:.0f} ns per row)")
