"""Python UDFs in the enrichment on real Spark 3.5.9 (local mode): what Scenario 10 must reproduce.

    services: none. Run: source scripts/env.sh; unset JAVA_TOOL_OPTIONS
              export PYSPARK_PYTHON=$PWD/.venv/bin/python PYSPARK_DRIVER_PYTHON=$PWD/.venv/bin/python
              .venv/bin/python reference/local/python_udf.py build/python_udf > reference/local/python_udf.txt
         (`--report-only` after the directory re-reads an earlier run's event log and executor log; `--check`
         runs only the value check of B against G on its input files, then the report)

ref06 (YARN) has the three Python plan nodes (BatchEvalPython, ArrowEvalPython, MapInPandas), their metrics and the
runners' `Times:` lines, but on 571,429 rows that one task read: worker start-up is most of its time. This script
runs the enrichment's query (events x page catalog (broadcast) x customers (sort-merge join), as in the job) with
the campaign column computed in different ways, on enough rows to measure what a Python UDF costs per row:

Z. no campaign column (the baseline the others are measured against)
A. native, the job until release 2.8: lower(regexp_extract(page_url, 'utm_campaign=([^&]+)', 1)) AS campaign
B. release 2.8 (BI-3188): utm_source, utm_medium and campaign from a row-at-a-time Python UDF over urllib,
   `utm_param(page_url, F.lit(name))` three times
C. B with spark.sql.execution.arrow.pyspark.enabled=true (the setting the channel suggests)
D. B with spark.sql.execution.pythonUDF.arrow.enabled=true set at run time (Spark 3.4+: Arrow-optimized Python
   UDFs); PySpark reads it when `F.udf` creates the UDF, so a UDF defined before keeps its evaluation type
D2. the same function as an Arrow-optimized Python UDF, `F.udf(..., useArrow=True)`
E. one row UDF that parses the URL once and returns the three values as a struct
F. three pandas UDFs, each `url.map(...)` over the same Python function (Arrow batches, per-row Python)
G. native, the fix: lower(url_decode(parse_url(page_url, 'QUERY', name))) three times
H. trivial row UDFs that return None: H1 over page_url (~150 characters), H2 over country (2), H3 over page_url
   with two literal arguments: what a Python UDF costs per row before its function does anything

Each variant is a noop write of the enriched rows, `ROUNDS` times. It prints, per variant: the scan stage's tasks,
run time and CPU time per input row, the Python node's metrics (data sent and returned, output rows) and the
whole-stage-codegen durations of that stage, the plan (initial and final), and the executors' `Times:` lines.

Local scale: 4,000,000 events in 16 files, 300,000 customers, 46,261 pages, 24 shuffle partitions, 4 cores (each
task's Python worker shares them with the JVM, as on a busy cluster node), 16 tasks per scan (one per file).
page_url: ~150 characters, utm parameters on 20 % of events (some of them URL-encoded), as in production.
"""

import glob
import json
import os
import re
import shutil
import statistics
import sys
from collections import defaultdict
from urllib.parse import parse_qs, urlsplit

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

base = os.path.abspath(sys.argv[1])
logs = f"{base}/eventlog"
REPORT_ONLY = "--report-only" in sys.argv[2:]

DT = "2026-12-08"
DAY0 = 1796688000        # 2026-12-08 00:00 UTC
N = 4_000_000
CUSTOMERS = 300_000
PAGES = 46_261
ROUNDS = 2
UTM = ("utm_source", "utm_medium", "utm_campaign")
VARIANTS = ["Z", "A", "B", "C", "D", "D2", "E", "F", "G", "H1", "H2", "H3"]


def utm_value(url, name):
    """utm_* query parameter of a landing URL, URL-decoded and lower-cased (the release's function)."""
    if url is None:
        return None
    values = parse_qs(urlsplit(url).query).get(name)
    return values[0].lower() if values else None


def utm_all(url):
    if url is None:
        return None
    q = parse_qs(urlsplit(url).query)
    return tuple(q[n][0].lower() if n in q else None for n in UTM)


def check(spark):
    """The values agree between the Python function and the native fix (G) on the first 20,000 events (the 20 %
    with utm parameters among them); the report prints the result (`check.txt`)."""
    e = spark.read.option("basePath", f"{base}/in/events").parquet(f"{base}/in/events/dt={DT}").limit(20_000)
    native = [F.lower(F.url_decode(F.parse_url("page_url", F.lit("QUERY"), F.lit(n)))) for n in UTM]
    rows = e.select("page_url", *native).collect()
    bad = [r for r in rows if tuple(r[1:]) != tuple(utm_value(r[0], n) for n in UTM)]
    with_utm = sum(1 for r in rows if "utm_source=" in r[0])
    line = f"check: {len(rows):,} URLs ({with_utm:,} with utm parameters), {len(rows) - len(bad):,} agree"
    print(line, file=sys.stderr)
    with open(f"{base}/check.txt", "w") as f:
        f.write(line + "\n")


def run():
    shutil.rmtree(base, ignore_errors=True)
    os.makedirs(logs)
    with open(f"{base}/log4j2.properties", "w") as f:
        f.write("rootLogger.level = warn\nrootLogger.appenderRef.file.ref = file\n"
                "appender.file.type = File\nappender.file.name = file\n"
                f"appender.file.fileName = {base}/executor.log\n"
                "appender.file.layout.type = PatternLayout\n"
                "appender.file.layout.pattern = %d{yy/MM/dd HH:mm:ss} %p %c{1}: %m%n\n"
                "logger.py.name = org.apache.spark.api.python\nlogger.py.level = info\n"
                "logger.sqlpy.name = org.apache.spark.sql.execution.python\nlogger.sqlpy.level = info\n"
                "logger.arrow.name = org.apache.arrow\nlogger.arrow.level = info\n"
                "logger.ex.name = org.apache.spark.executor.Executor\nlogger.ex.level = info\n")
    spark = (SparkSession.builder.master("local[4]").appName("python-udf")
             .config("spark.driver.extraJavaOptions", f"-Dlog4j2.configurationFile=file:{base}/log4j2.properties")
             .config("spark.driver.memory", "6g")
             .config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", f"file://{logs}")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.shuffle.partitions", "24")
             .config("spark.sql.autoBroadcastJoinThreshold", "-1")   # the customers: a sort-merge join, as in the job
             .config("spark.sql.files.maxPartitionBytes", "16m")     # one ~13 MB file per scan task
             .getOrCreate())
    sc = spark.sparkContext

    def h(k):
        return F.abs(F.xxhash64(F.col("id"), F.lit(k)))

    def u(k):
        return (h(k) % 1_000_000) / 1_000_000.0

    def pick(values, k):
        return F.element_at(F.array(*[F.lit(x) for x in values]), (h(k) % len(values) + 1).cast("int"))

    countries = ["DE", "GB", "FR", "NL", "IT", "ES", "PL", "AT", "BE", "CH", "SE", "DK", "CZ", "IE", "NO"]
    # ~150 characters: a locale, a category path and a product slug, a tracking query on most URLs, the utm
    # parameters (source, medium, campaign; the campaign URL-encoded on a third of them) on 20 %
    slug = F.concat_ws("-", pick(["slim", "classic", "relaxed", "cropped", "oversized"], 30),
                       pick(["wool", "cotton", "linen", "denim", "cashmere", "recycled"], 31),
                       pick(["coat", "jacket", "trousers", "dress", "sweater", "shirt", "sneakers"], 32),
                       pick(["black", "navy", "camel", "olive", "ecru", "grey"], 33), (h(34) % 99999).cast("string"))
    campaign = F.when(u(35) < 0.33, F.concat(F.lit("Black%20Friday%2026%20-%20"), pick(countries, 36)))\
        .otherwise(F.concat(F.lit("bf26_"), pick(["outerwear", "knitwear", "denim", "shoes", "sale"], 37),
                            F.lit("_"), (h(38) % 40).cast("string")))
    utm = F.concat(F.lit("&utm_source="), pick(["newsletter", "google", "meta", "tiktok", "awin", "criteo"], 39),
                   F.lit("&utm_medium="), pick(["email", "cpc", "paid_social", "affiliate", "display"], 40),
                   F.lit("&utm_campaign="), campaign)
    url = F.concat(F.lit("https://www.shop.example/"), F.lower(pick(countries, 7)), F.lit("/"),
                   pick(["women", "men", "kids"], 41), F.lit("/"),
                   pick(["clothing", "shoes", "accessories", "sale", "new-in"], 42), F.lit("/p/"), slug,
                   F.lit("?sid="), (h(43) % 1_000_000_000).cast("string"),
                   F.when(u(10) < 0.2, utm).otherwise(F.lit("&ref=nav")))
    events = (spark.range(0, N, 1, 16).select(
        (F.lit(9_300_000_000) + F.col("id") * 7).alias("event_id"),
        (F.lit(DAY0) + F.floor(F.col("id") * 86400 / N)).cast("timestamp").alias("event_ts"),
        (F.lit(5_000_000) + h(1) % (N // 25)).alias("session_id"),
        (h(2) % CUSTOMERS).alias("customer_id"),
        (h(3) % PAGES).alias("page_id"),
        pick(["page_view", "click", "add_to_cart", "search", "purchase"], 4).alias("event_type"),
        url.alias("page_url"),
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

    utm_param = F.udf(utm_value, "string")
    utm_arrow = F.udf(utm_value, "string", useArrow=True)
    utm_struct = F.udf(utm_all, "struct<source:string,medium:string,campaign:string>")

    def vec(name):
        @F.pandas_udf("string")
        def utm_vec(url: pd.Series) -> pd.Series:
            return url.map(lambda x: utm_value(x, name))
        return utm_vec

    utm_vecs = {n: vec(n) for n in UTM}
    nothing = F.udf(lambda *a: None, "string")

    def out(n):
        return "campaign" if n == "utm_campaign" else n

    def columns(v, e):
        if v == "Z":
            return []
        if v == "A":
            return [F.lower(F.regexp_extract("page_url", "utm_campaign=([^&]+)", 1)).alias("campaign")]
        if v in ("B", "C", "D", "D2"):
            f = utm_arrow if v == "D2" else utm_param
            return [f("page_url", F.lit(n)).alias(out(n)) for n in UTM]
        if v == "E":
            return [F.col("utm.source").alias("utm_source"), F.col("utm.medium").alias("utm_medium"),
                    F.col("utm.campaign").alias("campaign")]
        if v == "F":
            return [utm_vecs[n]("page_url").alias(out(n)) for n in UTM]
        if v == "G":
            return [F.lower(F.url_decode(F.parse_url("page_url", F.lit("QUERY"), F.lit(n)))).alias(out(n)) for n in UTM]
        return [{"H1": nothing("page_url"), "H2": nothing("country"),
                 "H3": nothing("page_url", F.lit("utm_source"), F.lit("utm_medium"))}[v].alias("x")]

    def enriched(v):
        e = spark.read.option("basePath", f"{base}/in/events").parquet(f"{base}/in/events/dt={DT}")
        p = spark.read.parquet(f"{base}/in/pages")
        c = spark.read.parquet(f"{base}/in/customers")
        e = e.where(~F.col("is_bot"))
        if v == "E":
            e = e.withColumn("utm", utm_struct("page_url"))
        return (e.select("event_id", "event_ts", "session_id", "customer_id", "page_id", "event_type", "device",
                         "country", "revenue", *columns(v, e), "dt")
                .join(F.broadcast(p.select("page_id", "page_type", "funnel_step")), "page_id")
                .join(c.where(~F.col("is_deleted")).select("customer_id", "segment", "loyalty_tier", "home_country"),
                      "customer_id"))

    sc.setJobDescription("check: B and G agree")
    check(spark)

    for r in range(ROUNDS):
        for v in VARIANTS:
            spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", str(v == "C").lower())
            spark.conf.set("spark.sql.execution.pythonUDF.arrow.enabled", str(v == "D").lower())
            sc.setJobDescription(f"{v} round {r}")
            enriched(v).write.format("noop").mode("overwrite").save()
    spark.stop()


def report():
    path = glob.glob(f"{logs}/*")[0]
    ev = [json.loads(line) for line in open(path)]
    desc, stage_exec, metric = {}, {}, {}
    plans, final = {}, {}
    for e in ev:
        t = e["Event"]
        if t.endswith("SQLExecutionStart"):
            desc[e["executionId"]] = e["description"]
            plans[e["executionId"]] = e["physicalPlanDescription"]
        elif t.endswith("SQLAdaptiveExecutionUpdate"):
            final[e["executionId"]] = e

            def walk(n, x=e["executionId"]):
                for m in n.get("metrics", []):
                    metric[m["accumulatorId"]] = (n["nodeName"], m["name"])
                for ch in n["children"]:
                    walk(ch)
            walk(e["sparkPlanInfo"])
        elif t == "SparkListenerJobStart":
            x = e["Properties"].get("spark.sql.execution.id")
            for s in e["Stage IDs"]:
                stage_exec[s] = int(x) if x is not None else None
    tasks = defaultdict(list)
    for e in ev:
        if e["Event"] == "SparkListenerTaskEnd" and e["Task End Reason"]["Reason"] == "Success":
            tasks[e["Stage ID"]].append(e)
    by_desc = defaultdict(list)
    for x, d in desc.items():
        by_desc[d].append(x)
    print("Python UDFs on Spark 3.5.9, local[4]: the enrichment's scan stage per variant (see the docstring).")
    print(f"{N:,} events, {PAGES:,} pages, {CUSTOMERS:,} customers; times are sums over the stage's tasks.\n")
    summary = {}
    for d in sorted(by_desc):
        if not re.match(r"[A-HZ]\d? round", d):  # D2, H1-H3 too
            continue
        for x in sorted(by_desc[d]):
            scan = [s for s, xx in stage_exec.items() if xx == x and tasks[s] and any(
                t["Task Metrics"]["Input Metrics"]["Records Read"] > 10_000 for t in tasks[s])]
            if not scan:
                continue
            s = max(scan, key=lambda s: sum(t["Task Metrics"]["Input Metrics"]["Records Read"] for t in tasks[s]))
            ts = tasks[s]
            rec = sum(t["Task Metrics"]["Input Metrics"]["Records Read"] for t in ts)
            run = sum(t["Task Metrics"]["Executor Run Time"] for t in ts)
            cpu = sum(t["Task Metrics"]["Executor CPU Time"] for t in ts) / 1e6
            gc = sum(t["Task Metrics"]["JVM GC Time"] for t in ts)
            acc = defaultdict(int)
            for t in ts:
                for a in t["Task Info"]["Accumulables"]:
                    if a["ID"] in metric:
                        acc[metric[a["ID"]]] += int(a["Update"])
            v = d.split()[0]
            summary.setdefault(v, []).append((run * 1e6 / rec, cpu * 1e6 / rec))
            print(f"{d}: execution {x}, stage {s}, {len(ts)} tasks, {rec:,} input rows; run {run:,} ms "
                  f"({run * 1e6 / rec:,.0f} ns/row), CPU {cpu:,.0f} ms ({cpu * 1e6 / rec:,.0f} ns/row), GC {gc:,} ms")
            for (node, name), val in sorted(acc.items()):
                if "Python" in node or "Eval" in node or "Pandas" in node or name == "duration":
                    print(f"    {node}: {name} = {val:,}")
    print("\nMedian over the rounds (run, CPU ns per input row of the scan stage):")
    for v, xs in sorted(summary.items()):
        print(f"  {v}: run {statistics.median(a for a, _ in xs):,.0f}, CPU {statistics.median(b for _, b in xs):,.0f}")
    print("\nPlans (round 0):")
    for v in ["B", "D", "D2", "E", "F", "G", "H3"]:
        x = min(by_desc[f"{v} round 0"])
        print(f"\n== {v} round 0, execution {x}: initial plan\n{plans[x]}")
        if v == "B":
            print(f"== {v} round 0, execution {x}: final plan\n{final[x]['physicalPlanDescription']}")
    # ids, plan ids and the JVM's object hashes (the noop write's lambda and NoopWrite$@...) aside
    same = {v: re.sub(r"#\d+|plan_id=\d+|\$\$Lambda\$\d+/0x[0-9a-f]+@[0-9a-f]+|\$@[0-9a-f]+", "",
                      plans[min(by_desc[f"{v} round 0"])]) for v in "BCD"}
    print("\nPlans of C and D round 0 equal B's (ids aside):", same["B"] == same["C"], same["B"] == same["D"])
    if os.path.exists(f"{base}/check.txt"):
        print("Values of B and G (" + open(f"{base}/check.txt").read().strip() + ")")
    print("\nExecutor log (Python runners, Arrow), first 60 lines:")
    lines = [ln.rstrip() for ln in open(f"{base}/executor.log") if re.search(r"Runner|Arrow|Allocat|Python", ln)]
    for ln in lines[:60]:
        print("  " + ln)
    kinds = defaultdict(int)
    for ln in lines:
        kinds[re.sub(r"\d+", "N", ln.split(" ", 3)[-1])[:110]] += 1
    print("\nExecutor log line kinds:")
    for k, n in sorted(kinds.items(), key=lambda kv: -kv[1]):
        print(f"  {n:5} {k}")


if __name__ == "__main__":
    if "--check" in sys.argv[2:]:  # only the value check, on an earlier run's input files
        s = SparkSession.builder.master("local[4]").config("spark.ui.enabled", "false").getOrCreate()
        check(s)
        s.stop()
    elif not REPORT_ONLY:
        run()
    report()
