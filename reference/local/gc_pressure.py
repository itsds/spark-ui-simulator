"""GC pressure on real Spark 3.5.9 (local-cluster: separate executor JVMs): what Scenario 08 must reproduce.

    services: none. Run: source scripts/env.sh; unset JAVA_TOOL_OPTIONS _JAVA_OPTIONS
              export PYSPARK_PYTHON=$PWD/.venv/bin/python PYSPARK_DRIVER_PYTHON=$PWD/.venv/bin/python
              .venv/bin/python reference/local/gc_pressure.py build/gc_pressure > reference/local/gc_pressure.txt
         (`--report-only` after the directory re-reads an earlier run's event logs and GC logs)

The YARN references (ref02 spill, ref04 cache reuse) show what GC looks like when nothing presses on the heap: 1-4 %
of the run time, executors' Minor GC only, no GC lines (no GC logging), and two tasks that ran side by side on one
executor with the *same* JVM GC Time (ref02 stage 3: tasks 3 and 6, 246 ms each). `Executor.TaskRunner` takes
`computeTotalGcTime()` (the sum of every GarbageCollectorMXBean's collection time) when a task starts and again when
it ends: a task's GC Time is the whole JVM's pause time during the task, whoever allocated. This script puts pressure
on executor heaps the way Scenario 08's incident does and prints what Spark shows of it.

Executors run with the GC flags of Spark's tuning guide, `-verbose:gc -XX:+PrintGCDetails -XX:+PrintGCTimeStamps`
(Java 8 flags: JDK 17 maps PrintGCDetails to -Xlog:gc* and warns; PrintGCTimeStamps is unknown on 17 and ignored
because Spark adds -XX:+IgnoreUnrecognizedVMOptions), so each executor's stdout holds its G1 log.

A. The enrichment with a cached `enriched` (Scenario 13's `cache()` variant: events x page catalog (broadcast) x
   customers (sort-merge join); the write builds the cache, two aggregates read it, then unpersist). `enriched` keeps
   `page_url` (a wide cache, ~770 MiB per executor here), on executors with different heaps and fractions:
   L  3g heap, spark.memory.fraction 0.6 (default)          I  2g heap, fraction 0.9 (about L's unified memory)
   D  2g heap, fraction 0.6 (the cache takes most of it)    R  I's executors without the cache (read back instead)
B. Heap occupancy sweep: one context (2g heap, fraction 0.9, storageFraction 0.9, GC log lines with wall-clock
   time); for each size a DataFrame of incompressible strings is cached (and counted), then the same probe query
   (scan + filter + hash aggregation by customer + a noop write) runs twice; then unpersist. Per size: the cached
   bytes, the probe's tasks (run time, GC Time), the G1 log in the probe's window (eden after GC, young pauses,
   mixed, full, to-space exhausted), and each probe task's GC Time against the pauses inside its window.
C. A UDF that memoizes a geo record per distinct IP address in a static, never-evicted map of its JVM
   (`memo_udf/MemoGeo.java`: `ConcurrentHashMap<String, Geo>`, `computeIfAbsent`), Scenario 08's incident cause.
   One context (2g heap, fraction 0.6); per step a job evaluates the UDF over `n` distinct addresses per executor
   (`memo`), then a `System.gc()` on each executor measures the map's live heap and a full pause, then B's probe
   runs twice next to the map.

What it shows (gc_pressure.txt; the simulator's G1 model, `sparksim.model.g1`, and ADR-065 build on it):
* A task's JVM GC Time is the sum of its executor's young, mixed and full pauses inside the task's window (271 of
  280 probe tasks within 5 ms); G1's Remark and Cleanup pauses are not in it (only 107 match with them). Tasks with
  the same window on one executor have the same GC Time (39 of 40 pairs). The executors' MinorGC* metrics are the
  "G1 Young Generation" bean (young, concurrent-start, prepare-mixed and mixed pauses), MajorGC* the "G1 Old
  Generation" bean (full collections).
* With room on the heap GC stays low whatever the fraction: A spends 2.2 % (L), 3.5 % (I), 2.9 % (D) and 2.7 % (R)
  of the task time in GC, the run times within 7 %. I's smaller eden doubles the young pauses (294 vs 146 on
  executor 0), each 10-13 ms (4 GC threads, survivors of a few MiB: Spark's rows live in execution pages and cached
  byte arrays, not in young objects). Spark's 64 MiB execution pages are humongous objects ("G1 Humongous
  Allocation" concurrent starts, many Concurrent Undo Cycles).
* Executors allocate ~560 MiB per CPU-second of task time (the enrichment and its cache build; 380 without the
  build, 820 in the sweep's string-heavy probe).
* B: GC stays at 1-3 % while the cache grows to 1,100 MiB of the 1,573 MiB unified region, even with eden at its
  5 % minimum (~100 MiB) and young GCs every few hundred ms. At 1,150 MiB the probe's execution memory fills the rest
  of the unified region, the old generation (cached batches, humongous pages, G1's uncollected waste) leaves G1 no
  room for eden: "To-space exhausted", "G1 Preventive Collection", then "Pause Full (G1 Compaction Pause)" every few
  hundred ms (45-57 ms each, the whole live heap compacted by 4 workers): GC 22-29 % of the task time and the probe
  twice as long. A cliff, not a slope; nothing fails at this size, but the next step is OutOfMemoryError.
* C: each map entry keeps 299 bytes of heap (key string and bytes, map node, the record and its four strings: ~10
  objects), and a full GC takes 234 ms per million entries with 4 workers (~94 ms per million objects per thread,
  ~30x what the same bytes cost as byte arrays). Up to 5,000,000 entries (1,462 MiB live of 2,048) the probe runs as
  before (GC < 1 %): Spark's execution and storage pools never knew about the map, but G1 still finds room for eden.
  At 5,500,000 entries (1,597 MiB) the free heap is gone: the probe's tasks spend 25-36 % of their time in GC, in
  full compactions of the whole map (1.5-1.8 s on average, mostly two in a row: the second clears soft references too)
  every 8-10 s, as the young pauses' promotions refill the last ~200 MiB. Nothing fails; the probe takes 1.5x as long.
* The executors' stdout carries the G1 log (`[uptime][level][tags]`, `-Xlog:gc*` = PrintGCDetails' mapping on JDK 17,
  with a deprecation warning); `-verbose:gc` alone (`-Xlog:gc`) keeps the `[gc]` lines: one per pause, the
  concurrent cycles and "To-space exhausted". The Environment tab shows the user's extraJavaOptions after Spark's
  JDK 17 module options.

Part C alone again: `--only-c` after the directory (keeps A and B of an earlier run's report).

Local scale: 20,000,000 events, 600,000 customers, 46,261 pages; 2 executors x 2 cores on a 4-core box; shuffle
partitions 400 (> 200: the UnsafeShuffleWriter, as in production) with AQE coalescing.
"""

import glob
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import time
from collections import Counter, defaultdict

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

base = os.path.abspath(sys.argv[1])
REPORT_ONLY = "--report-only" in sys.argv[2:]
ONLY_C = "--only-c" in sys.argv[2:]
SPARK_HOME = os.environ["SPARK_HOME"]

DT = "2026-12-14"
DAY0 = 1797206400        # 2026-12-14 00:00 UTC
N = 20_000_000
CUSTOMERS = 600_000
PAGES = 46_261
GUIDE_FLAGS = "-verbose:gc -XX:+PrintGCDetails -XX:+PrintGCTimeStamps"
TIMED_FLAGS = "-Xlog:gc*:stdout:time,uptime,level,tags"
VARIANTS = {  # key: (heap, memory.fraction, cache: wide | narrow | None)
    "L": ("3g", "0.6", "wide"),
    "I": ("2g", "0.9", "wide"),
    "D": ("2g", "0.6", "wide"),
    "R": ("2g", "0.9", None),
}
SWEEP_MIB = [0, 600, 850, 950, 1000, 1050, 1100, 1150]   # target cached MiB per executor
MEMO_STEPS = [0, 1_000_000, 2_000_000, 3_000_000, 4_000_000, 4_500_000, 5_000_000, 5_500_000]  # map entries per JVM
STRING_BYTES = 68                             # a 64-char hex string in a cached column: bytes per value (measured)
MiB = 1024 * 1024


def session(name, heap, fraction, flags=GUIDE_FLAGS, extra=None):
    worker_mb = int(heap.rstrip("g")) * 1024 + 512
    b = (SparkSession.builder.master(f"local-cluster[2,2,{worker_mb}]").appName(name)
         .config("spark.driver.memory", "2g").config("spark.executor.memory", heap)
         .config("spark.memory.fraction", fraction)
         .config("spark.executor.extraJavaOptions", flags)
         .config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", f"file://{base}/eventlog")
         .config("spark.eventLog.logBlockUpdates.enabled", "true")       # cached bytes per executor
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.shuffle.partitions", "400")
         .config("spark.sql.autoBroadcastJoinThreshold", "-1")        # customers: a sort-merge join, as in the job
         .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "16m")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic"))
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    return spark


def inputs():
    spark = SparkSession.builder.master("local[4]").appName("gc-inputs").config("spark.ui.enabled", "false") \
        .config("spark.sql.session.timeZone", "UTC").config("spark.ui.showConsoleProgress", "false").getOrCreate()

    def h(k):
        return F.abs(F.xxhash64(F.col("id"), F.lit(k)))

    def u(k):
        return (h(k) % 1_000_000) / 1_000_000.0

    def pick(values, k):
        return F.element_at(F.array(*[F.lit(x) for x in values]), (h(k) % len(values) + 1).cast("int"))

    countries = ["DE", "GB", "FR", "NL", "IT", "ES", "PL", "AT", "BE", "CH", "SE", "DK", "CZ", "IE", "NO"]
    events = spark.range(0, N, 1, 16).select(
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
        F.lit(DT).cast("date").alias("dt"))
    pages = spark.range(0, PAGES, 1, 1).select(
        F.col("id").alias("page_id"), pick(["home", "category", "product", "cart", "checkout", "search"], 12)
        .alias("page_type"), (h(13) % 8).cast("int").alias("funnel_step"))
    customers = spark.range(0, CUSTOMERS, 1, 2).select(
        F.col("id").alias("customer_id"), pick(["new", "casual", "regular", "vip"], 20).alias("segment"),
        pick(["none", "silver", "gold"], 21).alias("loyalty_tier"), pick(countries, 22).alias("home_country"),
        (u(23) < 0.03).alias("is_deleted"))
    events.write.mode("overwrite").partitionBy("dt").parquet(f"{base}/in/events")
    pages.write.mode("overwrite").parquet(f"{base}/in/pages")
    customers.write.mode("overwrite").parquet(f"{base}/in/customers")
    spark.stop()


def enriched(spark):
    e = spark.read.option("basePath", f"{base}/in/events").parquet(f"{base}/in/events/dt={DT}")
    p = spark.read.parquet(f"{base}/in/pages")
    c = spark.read.parquet(f"{base}/in/customers")
    return (e.where(~F.col("is_bot"))
            .select("event_id", "event_ts", "session_id", "customer_id", "page_id", "event_type", "device",
                    "country", "revenue",
                    F.lower(F.regexp_extract("page_url", "utm_campaign=([^&]+)", 1)).alias("campaign"),
                    "page_url", "dt")
            .join(F.broadcast(p.select("page_id", "page_type", "funnel_step")), "page_id")
            .join(c.where(~F.col("is_deleted")).select("customer_id", "segment", "loyalty_tier", "home_country"),
                  "customer_id"))


def stamp(key, step, t=None):
    with open(f"{base}/timings.jsonl", "a") as fh:
        fh.write(json.dumps({"key": key, "step": step, "t": int((t or time.time()) * 1000)}) + "\n")


def keep_logs(app, key):
    """Copy the executors' stdout/stderr out of SPARK_HOME/work once their JVMs have exited."""
    src = f"{SPARK_HOME}/work/{app}"
    for d in sorted(glob.glob(f"{src}/*")):
        dst = f"{base}/execlogs/{key}/{os.path.basename(d)}"
        os.makedirs(dst, exist_ok=True)
        for f in ("stdout", "stderr"):
            if os.path.exists(f"{d}/{f}"):
                shutil.copy(f"{d}/{f}", f"{dst}/{f}")
    shutil.rmtree(src, ignore_errors=True)


def part_a(key):
    heap, fraction, cache = VARIANTS[key]
    spark = session(f"gc-{key}", heap, fraction)
    sc = spark.sparkContext
    app = sc.applicationId
    with open(f"{base}/apps.jsonl", "a") as fh:
        fh.write(json.dumps({"key": key, "app": app}) + "\n")
    stamp(key, "start")
    df = enriched(spark)
    if cache:
        df = df.cache()
    sc.setJobDescription(f"{key}1: write events_enriched")
    df.write.mode("overwrite").partitionBy("dt").parquet(f"{base}/out/{key}/events_enriched")
    stamp(key, "written")
    def source():
        if cache:
            return df
        return spark.read.option("basePath", f"{base}/out/{key}/events_enriched").parquet(
            f"{base}/out/{key}/events_enriched/dt={DT}")

    src = source()
    sc.setJobDescription(f"{key}2: daily_funnel")
    (src.groupBy("dt", "page_type", "funnel_step", "device", "country")
     .agg(F.count("*").alias("events"), F.sum("revenue").alias("revenue"))
     .write.mode("overwrite").partitionBy("dt").parquet(f"{base}/out/{key}/daily_funnel"))
    stamp(key, "funnel")
    src = source()
    sc.setJobDescription(f"{key}3: customer_daily_activity")
    (src.groupBy("dt", "customer_id")
     .agg(F.count("*").alias("events"), F.sum("revenue").alias("spend"),
          F.min("event_ts").alias("first_seen"), F.max("event_ts").alias("last_seen"))
     .write.mode("overwrite").partitionBy("dt").parquet(f"{base}/out/{key}/customer_daily_activity"))
    stamp(key, "activity")
    if cache:
        df.unpersist(blocking=True)
    stamp(key, "end")
    spark.stop()
    time.sleep(3)
    keep_logs(app, key)


def part_b():
    spark = session("gc-sweep", "2g", "0.9", flags=TIMED_FLAGS,
                    extra={"spark.memory.storageFraction": "0.9"})
    sc = spark.sparkContext
    app = sc.applicationId
    with open(f"{base}/apps.jsonl", "a") as fh:
        fh.write(json.dumps({"key": "B", "app": app}) + "\n")
    events = spark.read.option("basePath", f"{base}/in/events").parquet(f"{base}/in/events/dt={DT}")
    for mib in SWEEP_MIB:
        cached = None
        if mib:
            rows = int(mib * MiB * 2 / (4 * STRING_BYTES))     # 2 executors, 4 string columns
            cached = spark.range(0, rows, 1, 8).select(
                *[F.sha2(F.concat(F.col("id").cast("string"), F.lit(f"#{c}")), 256).alias(f"s{c}") for c in range(4)]
            ).cache()
            sc.setJobDescription(f"B cache {mib} MiB per executor")
            stamp("B", f"cache{mib}")
            cached.count()
        for r in range(2):
            sc.setJobDescription(f"B probe {mib} round {r}")
            stamp("B", f"probe{mib}.{r}")
            (events.where(~F.col("is_bot")).groupBy("customer_id")
             .agg(F.count("*").alias("n"), F.sum("revenue").alias("s"), F.max("event_ts").alias("m"))
             .write.format("noop").mode("overwrite").save())
            stamp("B", f"probe{mib}.{r}.end")
        if cached is not None:
            cached.unpersist(blocking=True)
            time.sleep(2)
    spark.stop()
    time.sleep(3)
    keep_logs(app, "B")


# ------------------------------------------------------------------------------------------------- report

GC_LINE = re.compile(r"^\[(?:(?P<wall>[^\]]+)\])?(?:\[)?(?P<up>[\d.]+)s\]\[(?P<lvl>\w+)\s*\]\[(?P<tags>[^\]]+)\] "
                     r"(?P<msg>.*)$")
PAUSE = re.compile(r"GC\((\d+)\) (Pause .+?) (\d+)M->(\d+)M\((\d+)M\) ([\d.]+)ms")
EDEN = re.compile(r"GC\((\d+)\) Eden regions: (\d+)->(\d+)\((\d+)\)")
OLD = re.compile(r"GC\((\d+)\) (Old|Humongous|Survivor) regions: (\d+)->(\d+)")
REGION = re.compile(r"Heap Region Size: (\d+)M")


def parse_gc(path):
    """Pauses, region counts and other events of one executor's G1 log (`-Xlog:gc*`)."""
    pauses, regions, other, init = [], defaultdict(dict), Counter(), []
    region_mb = 1
    t0 = None
    for line in open(path, errors="replace"):
        line = line.rstrip("\n")
        if not line.startswith("["):
            continue
        # [time][uptime][level][tags] or [uptime][level][tags]
        parts = re.findall(r"\[([^\]]*)\]", line)
        msg = line[line.rfind("] ") + 2:] if "] " in line else ""
        wall = None
        up = None
        for p in parts[:2]:
            if p.endswith("s") and re.match(r"^[\d.]+s$", p):
                up = float(p[:-1])
            elif re.match(r"^\d{4}-\d\d-\d\dT", p):
                wall = p
        if wall and t0 is None and up is not None:
            ts = time.mktime(time.strptime(wall[:19], "%Y-%m-%dT%H:%M:%S")) - time.timezone
            frac = float("0." + wall[20:23]) if len(wall) > 23 else 0.0
            t0 = (ts + frac) * 1000 - up * 1000
        if "gc,init" in line:
            init.append(msg)
        m = REGION.search(line)
        if m:
            region_mb = int(m.group(1))
        m = PAUSE.search(line)
        if m:
            pauses.append({"gc": int(m.group(1)), "kind": m.group(2), "before": int(m.group(3)),
                           "after": int(m.group(4)), "heap": int(m.group(5)), "ms": float(m.group(6)),
                           "up": up})
            continue
        m = EDEN.search(line)
        if m:
            regions[int(m.group(1))]["eden"] = (int(m.group(2)), int(m.group(4)))
            continue
        m = OLD.search(line)
        if m:
            regions[int(m.group(1))][m.group(2).lower()] = (int(m.group(3)), int(m.group(4)))
            continue
        for k in ("To-space exhausted", "Evacuation Failure", "Concurrent Mark Cycle", "Concurrent Undo Cycle",
                  "Pause Remark", "Pause Cleanup"):
            if k in msg and "ms" in msg and "Cycle" in k:
                other[k] += 1
            elif k in msg and "Cycle" not in k:
                other[k] += 1
    return pauses, regions, other, init, region_mb, t0


def kind_of(p):
    k = p["kind"]
    if k.startswith("Pause Full"):
        return "full"
    if k.startswith("Pause Remark"):
        return "remark"
    if k.startswith("Pause Cleanup"):
        return "cleanup"
    if "(Mixed)" in k:
        return "mixed"
    if "Concurrent Start" in k:
        return "young-cs"
    if "Prepare Mixed" in k:
        return "young-pm"
    return "young"


def load(path):
    out = []
    for line in open(path):
        e = json.loads(line)
        out.append(e)
    return out


def app_events(app):
    path = f"{base}/eventlog/{app}"
    return load(path)


def memo_jar():
    """Compile reference/local/memo_udf/MemoGeo.java against Spark's jars (javac from JDK 17)."""
    out = f"{base}/memo_udf"
    os.makedirs(f"{out}/classes", exist_ok=True)
    src = os.path.join(os.path.dirname(os.path.abspath(__file__)), "memo_udf", "MemoGeo.java")
    cp = ":".join(glob.glob(f"{SPARK_HOME}/jars/*.jar"))
    subprocess.run(["javac", "-cp", cp, "-d", f"{out}/classes", src], check=True)
    subprocess.run(["jar", "cf", f"{out}/memo-udf.jar", "-C", f"{out}/classes", "."], check=True)
    return f"{out}/memo-udf.jar"


def part_c():
    """A UDF that memoizes a record for every distinct IP address in a static map (2g heap, default memory
    fraction): per step the map grows to MEMO_STEPS entries in each executor JVM (each task sees every value), a
    System.gc() per task reports the live heap, then the probe of part B runs twice."""
    jar = memo_jar()
    spark = session("gc-memo", "2g", "0.6", flags=TIMED_FLAGS, extra={"spark.jars": jar})
    sc = spark.sparkContext
    app = sc.applicationId
    with open(f"{base}/apps.jsonl", "a") as fh:
        fh.write(json.dumps({"key": "C", "app": app}) + "\n")
    spark.udf.registerJavaFunction("memo_city", "ref.MemoGeo", "string")
    spark.udf.registerJavaFunction("gc_now", "ref.MemoGeo$GcNow", "string")
    events = spark.read.option("basePath", f"{base}/in/events").parquet(f"{base}/in/events/dt={DT}")
    for n in MEMO_STEPS:
        try:
            if n:
                sc.setJobDescription(f"C memo {n}")
                stamp("C", f"memo{n}")
                k = F.col("id") % n  # n distinct IPv4 addresses of 8-14 characters (ip_address: 13 on average)
                octets = (((k / d).cast("int") % 256).cast("string") for d in (65536, 256, 1))
                ip = F.concat_ws(".", F.lit("10"), *octets)
                (spark.range(0, 4 * n, 1, 4).select(F.call_udf("memo_city", ip).alias("f")).groupBy("f").count()
                 .write.format("noop").mode("overwrite").save())
            sc.setJobDescription(f"C gc {n}")
            stamp("C", f"gc{n}")
            sizes = [r[0] for r in spark.range(0, 8, 1, 8).select(F.call_udf("gc_now", F.col("id"))).collect()]
            with open(f"{base}/timings.jsonl", "a") as fh:
                fh.write(json.dumps({"key": "C", "step": f"sizes{n}", "t": 0, "sizes": sizes}) + "\n")
            for r in range(2):
                sc.setJobDescription(f"C probe {n} round {r}")
                stamp("C", f"probe{n}.{r}")
                (events.where(~F.col("is_bot")).groupBy("customer_id")
                 .agg(F.count("*").alias("n"), F.sum("revenue").alias("s"), F.max("event_ts").alias("m"))
                 .write.format("noop").mode("overwrite").save())
                stamp("C", f"probe{n}.{r}.end")
        except Exception as e:  # an executor out of heap: record where, keep what was measured
            with open(f"{base}/timings.jsonl", "a") as fh:
                fh.write(json.dumps({"key": "C", "step": f"fail{n}", "t": time.time() * 1000,
                                     "sizes": str(e).splitlines()[0][:300]}) + "\n")
            break
    spark.stop()
    time.sleep(3)
    keep_logs(app, "C")


def report():
    apps = {}
    for line in open(f"{base}/apps.jsonl"):
        e = json.loads(line)
        apps[e["key"]] = e["app"]
    T = defaultdict(dict)
    for line in open(f"{base}/timings.jsonl"):
        e = json.loads(line)
        T[e["key"]][e["step"]] = e.get("sizes", e["t"])

    print("GC pressure on real Spark 3.5.9: local-cluster[2,2,*], 2 executor JVMs x 2 cores, JDK 17, G1 (default)")
    print(f"events {N:,}, customers {CUSTOMERS:,}, pages {PAGES:,}; shuffle partitions 400, AQE coalescing (16m)")
    print()
    for key in VARIANTS:
        if key in apps:
            report_a(key, apps[key], T[key])
    if "B" in apps:
        report_b(apps["B"], T["B"])
    if "C" in apps:
        report_c(apps["C"], T["C"])


def tasks_of(evs):
    tasks, stage_names, jobs, stage_job, execs = [], {}, {}, {}, {}
    for e in evs:
        ev = e["Event"]
        if ev == "SparkListenerTaskEnd" and e.get("Task Metrics"):
            ti, tm = e["Task Info"], e["Task Metrics"]
            tasks.append({"stage": e["Stage ID"], "exec": ti["Executor ID"], "id": ti["Task ID"],
                          "launch": ti["Launch Time"], "finish": ti["Finish Time"],
                          "run": tm["Executor Run Time"], "gc": tm["JVM GC Time"], "cpu": tm["Executor CPU Time"],
                          "deser": tm["Executor Deserialize Time"], "peak": tm["Peak Execution Memory"],
                          "spill": tm["Memory Bytes Spilled"], "em": e.get("Task Executor Metrics") or {}})
        elif ev == "SparkListenerStageSubmitted":
            stage_names[e["Stage Info"]["Stage ID"]] = e["Stage Info"]["Stage Name"]
        elif ev == "SparkListenerJobStart":
            desc = (e.get("Properties") or {}).get("spark.job.description", "")
            jobs[e["Job ID"]] = {"start": e["Submission Time"], "desc": desc, "stages": e["Stage IDs"]}
            for s in e["Stage IDs"]:
                stage_job.setdefault(s, e["Job ID"])
        elif ev == "SparkListenerJobEnd":
            jobs[e["Job ID"]]["end"] = e["Completion Time"]
        elif ev == "SparkListenerExecutorAdded":
            execs[e["Executor ID"]] = e["Executor Info"]
        elif ev == "SparkListenerBlockManagerAdded":
            execs.setdefault("bm:" + e["Block Manager ID"]["Executor ID"], e["Maximum Memory"])
    return tasks, stage_names, jobs, stage_job, execs


def storage_of(evs):
    """Cached bytes per executor over time, from the block updates (rdd_ blocks only)."""
    blocks = {}
    peak = defaultdict(int)
    for e in evs:
        if e["Event"] != "SparkListenerBlockUpdated":
            continue
        u = e["Block Updated Info"]
        bid = u["Block ID"]
        if not bid.startswith("rdd_"):
            continue
        ex = u["Block Manager ID"]["Executor ID"]
        blocks[(ex, bid)] = (u["Memory Size"], u["Disk Size"])
        mem = sum(v[0] for (x, _), v in blocks.items() if x == ex)
        peak[ex] = max(peak[ex], mem)
    disk = defaultdict(int)
    for (x, _), v in blocks.items():
        disk[x] += v[1]
    return peak


def pct(a, b):
    return 100.0 * a / b if b else 0.0


def report_a(key, app, T):
    heap, fraction, cache = VARIANTS[key]
    evs = app_events(app)
    tasks, names, jobs, stage_job, execs = tasks_of(evs)
    peak_storage = storage_of(evs)
    print("=" * 118)
    print(f"A/{key}: executors {heap} heap, spark.memory.fraction {fraction}, "
          f"{(cache + ' cached enriched') if cache else 'no cache (aggregates read events_enriched back)'}   app {app}")
    bm = {k[3:]: v for k, v in execs.items() if k.startswith("bm:")}
    print("  BlockManager Maximum Memory (unified): " + ", ".join(f"exec {k} {v / MiB:,.0f} MiB" for k, v in
                                                                   sorted(bm.items()) if k != "driver"))
    total = (T["end"] - T["start"]) / 1000
    print(f"  wall time (Python's clock): write {(T['written'] - T['start']) / 1000:.1f} s, funnel "
          f"{(T['funnel'] - T['written']) / 1000:.1f} s, activity {(T['activity'] - T['funnel']) / 1000:.1f} s, "
          f"total {total:.1f} s")
    for jid, j in sorted(jobs.items()):
        print(f"  job {jid:3d} {(j['end'] - j['start']) / 1000:6.1f} s  stages {j['stages']}  {j['desc']}")
    print(f"  {'stage':>5} {'tasks':>5} {'run s':>8} {'GC s':>7} {'GC %':>5} {'run med':>8} {'GC med':>7} "
          f"{'GC max':>7} {'peakExec med MiB':>16} {'spill MiB':>9}  name")
    by_stage = defaultdict(list)
    for t in tasks:
        by_stage[t["stage"]].append(t)
    for s, ts in sorted(by_stage.items()):
        run = sum(t["run"] for t in ts)
        gc = sum(t["gc"] for t in ts)
        print(f"  {s:5d} {len(ts):5d} {run / 1000:8.1f} {gc / 1000:7.1f} {pct(gc, run):5.1f} "
              f"{statistics.median(t['run'] for t in ts):8.0f} {statistics.median(t['gc'] for t in ts):7.0f} "
              f"{max(t['gc'] for t in ts):7d} {statistics.median(t['peak'] for t in ts) / MiB:16.0f} "
              f"{sum(t['spill'] for t in ts) / MiB:9.0f}  {names.get(s, '')[:40]}")
    run = sum(t["run"] for t in tasks)
    gc = sum(t["gc"] for t in tasks)
    print(f"  all tasks: run {run / 1000:.1f} s, GC {gc / 1000:.1f} s ({pct(gc, run):.1f} %), CPU "
          f"{sum(t['cpu'] for t in tasks) / 1e9:.1f} s")
    print("  Executors tab (Task Time = sum of task durations, GC Time = sum of task GC; red when GC > 10 % of it):")
    gclogs = {}
    for ex in sorted({t["exec"] for t in tasks}):
        ts = [t for t in tasks if t["exec"] == ex]
        dur = sum(t["finish"] - t["launch"] for t in ts)
        g = sum(t["gc"] for t in ts)
        pk = defaultdict(int)
        for t in ts:
            for k, v in t["em"].items():
                pk[k] = max(pk[k], v)
        print(f"    exec {ex}: {len(ts)} tasks, Task Time {dur / 1000:.1f} s (GC {g / 1000:.1f} s) = "
              f"{pct(g, dur):.1f} % {'RED' if g > 0.1 * dur else ''}; cached peak {peak_storage.get(ex, 0) / MiB:,.0f}"
              f" MiB; peaks at heartbeats: JVMHeapMemory {pk['JVMHeapMemory'] / MiB:,.0f} MiB, "
              f"OnHeapStorage {pk['OnHeapStorageMemory'] / MiB:,.0f} MiB, OnHeapExecution "
              f"{pk['OnHeapExecutionMemory'] / MiB:,.0f} MiB, Minor {pk['MinorGCCount']} / {pk['MinorGCTime']} ms, "
              f"Major {pk['MajorGCCount']} / {pk['MajorGCTime']} ms, Total {pk['TotalGCTime']} ms")
        path = f"{base}/execlogs/{key}/{ex}/stdout"
        if os.path.exists(path):
            gclogs[ex] = parse_gc(path)
    for ex, (pauses, regions, other, _init, region_mb, _) in sorted(gclogs.items()):
        kinds = defaultdict(list)
        for p in pauses:
            kinds[kind_of(p)].append(p)
        counted = sum(p["ms"] for p in pauses if kind_of(p) not in ("remark", "cleanup"))
        print(f"    exec {ex} G1 log: {len(pauses)} pauses, sum {sum(p['ms'] for p in pauses) / 1000:.2f} s "
              f"({counted / 1000:.2f} s without Remark/Cleanup); " + ", ".join(
                  f"{k} {len(v)} x {statistics.mean(q['ms'] for q in v):.1f} ms (max {max(q['ms'] for q in v):.0f})"
                  for k, v in sorted(kinds.items())) + "; " + ", ".join(f"{k} {v}" for k, v in sorted(other.items())))
        # allocation: the heap's growth between one pause's end and the next one's start
        alloc = sum(max(0, q["before"] - p["after"]) for p, q in zip(pauses, pauses[1:], strict=False))
        cpu = sum(t["cpu"] for t in tasks if t["exec"] == ex) / 1e9
        print(f"      allocated {alloc / 1024:.1f} GiB in {cpu:.0f} s of task CPU: "
              f"{alloc / max(cpu, 1e-9):.0f} MiB per CPU-second")
        afters = [p["after"] for p in pauses if kind_of(p).startswith("young")]
        edens = [r["eden"][1] for r in regions.values() if "eden" in r]
        if afters:
            print(f"      heap after young GCs (MiB): median {statistics.median(afters):.0f}, max {max(afters)}; "
                  f"eden target after GC (regions of {region_mb} MiB): median {statistics.median(edens):.0f}, "
                  f"min {min(edens)}; heap committed max {max(p['heap'] for p in pauses)} MiB")
    # one executor's log, verbatim: its start, the first full GC and to-space exhaustion
    if gclogs:
        ex = sorted(gclogs)[0]
        lines = open(f"{base}/execlogs/{key}/{ex}/stdout", errors="replace").read().splitlines()
        print(f"  exec {ex} stdout (verbatim excerpts):")
        for line in lines[:18]:
            print(f"    {line}")
        shown = 0
        for want in ("Pause Young (Concurrent Start)", "Pause Remark", "Pause Young (Mixed)", "To-space exhausted",
                     "Pause Full"):
            idx = next((i for i, x in enumerate(lines) if want in x), None)
            if idx is None:
                continue
            gcn = re.search(r"GC\((\d+)\)", lines[idx])
            tag = f"GC({gcn.group(1)})" if gcn else None
            block = [x for x in lines[max(0, idx - 40):idx + 25] if tag and tag in x]
            print(f"    ... ({want})")
            for x in block[:28]:
                print(f"    {x}")
            shown += 1
        print(f"  ({len(lines):,} lines of stdout)")
    print()


def report_b(app, T):
    evs = app_events(app)
    tasks, names, jobs, stage_job, execs = tasks_of(evs)
    logs = {}
    for d in sorted(glob.glob(f"{base}/execlogs/B/*")):
        logs[os.path.basename(d)] = parse_gc(f"{d}/stdout")
    storage = defaultdict(lambda: defaultdict(int))
    blocks = defaultdict(dict)   # rdd id -> {(executor, block): memory size}
    lost = defaultdict(list)     # probe -> executors removed during it
    current = None
    for e in evs:
        if e["Event"] == "SparkListenerBlockUpdated":
            u = e["Block Updated Info"]
            if u["Block ID"].startswith("rdd_"):
                rid = int(u["Block ID"].split("_")[1])
                blocks[rid][(u["Block Manager ID"]["Executor ID"], u["Block ID"])] = u["Memory Size"]
        if e["Event"] == "SparkListenerJobStart":
            desc = (e.get("Properties") or {}).get("spark.job.description", "")
            m = re.match(r"B probe (\d+) round (\d)", desc)
            if m:
                current = (int(m.group(1)), int(m.group(2)))
                if int(m.group(1)) and blocks and int(m.group(2)) == 0 and int(m.group(1)) not in storage:
                    for (x, _), v in blocks[max(blocks)].items():
                        storage[int(m.group(1))][x] += v
        if e["Event"] == "SparkListenerExecutorRemoved" and current:
            lost[current].append(f"exec {e['Executor ID']}: {e['Removed Reason'][:60]}")
    print("=" * 118)
    print(f"B: occupancy sweep, executors 2g heap, memory.fraction 0.9, storageFraction 0.9, `{TIMED_FLAGS}`   "
          f"app {app}")
    hdr = (f"  {'MiB/exec':>8} {'cached MiB (exec 0/1)':>22} {'probe s':>7} {'tasks':>5} {'run s':>7} {'GC s':>6} "
           f"{'GC %':>5} {'young':>5} {'ms/young':>8} {'mixed':>5} {'full':>4} {'ms/full':>7} {'eden MiB':>8} "
           f"{'old+hum after MiB':>17} {'to-space':>8}  executors lost")
    print(hdr)
    rows = []
    for mib in SWEEP_MIB:
        for r in range(2):
            t0, t1 = T[f"probe{mib}.{r}"], T[f"probe{mib}.{r}.end"]
            ts = [t for t in tasks if t0 <= t["launch"] <= t1]
            run = sum(t["run"] for t in ts)
            gc = sum(t["gc"] for t in ts)
            young, mixed, full, edens, olds, tospace = [], [], [], [], [], 0
            for ex, (pauses, regions, _other, _init, region_mb, j0) in logs.items():
                for p in pauses:
                    at = j0 + p["up"] * 1000
                    if not (t0 <= at <= t1):
                        continue
                    k = kind_of(p)
                    (full if k == "full" else mixed if k == "mixed" else young if k.startswith("young") else []
                     ).append(p["ms"])
                    rg = regions.get(p["gc"], {})
                    if "eden" in rg:
                        edens.append(rg["eden"][1] * region_mb)
                    if "old" in rg:
                        olds.append((rg["old"][1] + rg.get("humongous", (0, 0))[1]) * region_mb)
                lines = open(f"{base}/execlogs/B/{ex}/stdout", errors="replace").read().splitlines()
                for x in lines:
                    if "To-space exhausted" in x or "Evacuation Failure" in x:
                        m = re.match(r"\[([^\]]+)\]\[([\d.]+)s\]", x)
                        if m and t0 <= j0 + float(m.group(2)) * 1000 <= t1:
                            tospace += 1
            st = storage.get(mib, {})
            rows.append((mib, r, pct(gc, run)))
            print(f"  {mib:8d} {st.get('0', 0) / MiB:10,.0f} / {st.get('1', 0) / MiB:9,.0f} {(t1 - t0) / 1000:7.1f} "
                  f"{len(ts):5d} {run / 1000:7.1f} {gc / 1000:6.1f} {pct(gc, run):5.1f} {len(young):5d} "
                  f"{statistics.mean(young) if young else 0:8.1f} {len(mixed):5d} {len(full):4d} "
                  f"{statistics.mean(full) if full else 0:7.0f} {statistics.median(edens) if edens else 0:8.0f} "
                  f"{statistics.median(olds) if olds else 0:17.0f} {tospace:8d}  {'; '.join(lost.get((mib, r), []))}")
    # a task's GC Time against the pauses inside its window
    print("  probe tasks: JVM GC Time vs the executor's pauses inside [launch, finish] (young + mixed + full; and "
          "with Remark/Cleanup)")
    diffs, diffs_rc, same = [], [], 0
    for t in tasks:
        if t["exec"] not in logs:
            continue
        pauses, regions, other, init, region_mb, j0 = logs[t["exec"]]
        inside = [p for p in pauses if t["launch"] <= j0 + p["up"] * 1000 - p["ms"] <= t["finish"]]
        a = sum(p["ms"] for p in inside if kind_of(p) not in ("remark", "cleanup"))
        b = sum(p["ms"] for p in inside)
        diffs.append(t["gc"] - a)
        diffs_rc.append(t["gc"] - b)
    if diffs:
        print(f"    {len(diffs)} tasks: GC Time - pauses: median {statistics.median(diffs):.0f} ms, |diff| <= 5 ms in "
              f"{sum(abs(d) <= 5 for d in diffs)}; with Remark/Cleanup: median {statistics.median(diffs_rc):.0f} ms, "
              f"|diff| <= 5 ms in {sum(abs(d) <= 5 for d in diffs_rc)}")
    pairs = defaultdict(list)
    for t in tasks:
        pairs[(t["exec"], t["launch"] // 50, t["finish"] // 50)].append(t["gc"])
    same = [v for v in pairs.values() if len(v) > 1]
    print(f"    tasks with the same window (±50 ms) on one executor: {len(same)} pairs, equal GC Time in "
          f"{sum(len(set(v)) == 1 for v in same)}")
    for ex, log in sorted(logs.items()):
        pauses = log[0]
        alloc = sum(max(0, q["before"] - p["after"]) for p, q in zip(pauses, pauses[1:], strict=False))
        cpu = sum(t["cpu"] for t in tasks if t["exec"] == ex) / 1e9
        print(f"  exec {ex}: allocated {alloc / 1024:.1f} GiB in {cpu:.0f} s of task CPU: "
              f"{alloc / max(cpu, 1e-9):.0f} MiB per CPU-second")
    for ex, log in sorted(logs.items()):
        print(f"  exec {ex} gc,init: " + " | ".join(log[3][:12]))
        break
    print()


FULL_SYS = re.compile(r"GC\((\d+)\) Pause Full \(System.gc\(\)\) (\d+)M->(\d+)M\((\d+)M\) ([\d.]+)ms")


def report_c(app, T):
    evs = app_events(app)
    tasks, names, jobs, stage_job, execs = tasks_of(evs)
    logs, pids = {}, {}
    for d in sorted(glob.glob(f"{base}/execlogs/C/*")):
        ex = os.path.basename(d)
        logs[ex] = parse_gc(f"{d}/stdout")
        m = re.search(r"process name: (\d+)@", open(f"{d}/stderr", errors="replace").read())
        if m:
            pids[m.group(1)] = ex
    print("=" * 118)
    print(f"C: a UDF memoizing a geo record per distinct IP address in a static map, executors 2g heap, "
          f"memory.fraction 0.6, `{TIMED_FLAGS}`   app {app}")
    print("  per step: the map's entries in each JVM and its live heap (MiB) and pause after a System.gc() (full GC),")
    print("  then the job that filled the map (memo) and the probe twice: their wall time, tasks' run and GC time, the")
    print("  executors' pauses in that window")
    print(f"  {'entries/JVM':>19} {'live MiB':>13} {'full ms':>9} {'job':>7} {'wall s':>6} {'run s':>6} "
          f"{'GC s':>5} {'GC %':>5} {'young':>5} {'ms/young':>8} {'mixed':>5} {'full':>4} {'ms/full':>7} "
          f"{'to-space':>8}")
    points = []
    for n in MEMO_STEPS:
        if f"fail{n}" in T:
            print(f"  {n:>11,}  failed: {T[f'fail{n}']}")
            break
        if f"probe{n}.1.end" not in T:
            break
        sizes = {}
        for x in T.get(f"sizes{n}", []):
            pid, size = x.split(":")
            sizes[pids.get(pid, pid)] = int(size)
        t_gc, t_probe = T[f"gc{n}"], T[f"probe{n}.0"]
        lives, fulls = {}, {}
        for ex, log in logs.items():
            j0 = log[5]
            lines = open(f"{base}/execlogs/C/{ex}/stdout", errors="replace").read().splitlines()
            for x in lines:
                m = FULL_SYS.search(x)
                u = re.match(r"\[([^\]]+)\]\[([\d.]+)s\]", x)
                if m and u and t_gc <= j0 + float(u.group(2)) * 1000 <= t_probe:
                    lives[ex], fulls[ex] = int(m.group(3)), float(m.group(5))
        for ex in sorted(lives):
            points.append((sizes.get(ex, 0), lives[ex], fulls[ex]))
        windows = [("memo", T[f"memo{n}"], t_gc)] if n else []
        windows += [(f"probe {r}", T[f"probe{n}.{r}"], T[f"probe{n}.{r}.end"]) for r in range(2)]
        for i, (what, t0, t1) in enumerate(windows):
            ts = [t for t in tasks if t0 <= t["launch"] <= t1]
            run = sum(t["run"] for t in ts)
            gc = sum(t["gc"] for t in ts)
            young, mixed, full, tospace = [], [], [], 0
            for ex, log in logs.items():
                pauses, j0 = log[0], log[5]
                for p in pauses:
                    if t0 <= j0 + p["up"] * 1000 <= t1:
                        k = kind_of(p)
                        (full if k == "full" else mixed if k == "mixed" else young if k.startswith("young") else []
                         ).append(p["ms"])
                for x in open(f"{base}/execlogs/C/{ex}/stdout", errors="replace").read().splitlines():
                    u = re.match(r"\[([^\]]+)\]\[([\d.]+)s\]", x)
                    if "To-space exhausted" in x and u and t0 <= j0 + float(u.group(2)) * 1000 <= t1:
                        tospace += 1
            live = " / ".join(f"{lives.get(ex, 0):,}" for ex in sorted(logs))
            ent = " / ".join(f"{sizes.get(ex, 0):,}" for ex in sorted(logs))
            fm = " / ".join(f"{fulls.get(ex, 0):.0f}" for ex in sorted(logs))
            print(f"  {ent if i == 0 else '':>19} {live if i == 0 else '':>13} {fm if i == 0 else '':>9} {what:>7} "
                  f"{(t1 - t0) / 1000:6.1f} {run / 1000:6.1f} {gc / 1000:5.1f} {pct(gc, run):5.1f} {len(young):5d} "
                  f"{statistics.mean(young) if young else 0:8.1f} {len(mixed):5d} {len(full):4d} "
                  f"{statistics.mean(full) if full else 0:7.0f} {tospace:8d}")
    if len({n for n, _, _ in points}) >= 3:
        def fit(xs, ys):
            mx, my = statistics.mean(xs), statistics.mean(ys)
            slope = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True)) / sum((x - mx) ** 2 for x in xs)
            return my - slope * mx, slope
        a, b = fit([n for n, _, _ in points], [live for _, live, _ in points])
        print(f"  live heap after System.gc(): {a:,.0f} MiB + {b * MiB:,.0f} bytes per entry (least squares over "
              f"{len(points)} points)")
        a, b = fit([n for n, _, _ in points], [ms for _, _, ms in points])
        print(f"  System.gc() full pause: {a:,.1f} ms + {b * 1e6:,.1f} ms per million entries (4 GC workers)")
    print()


if __name__ == "__main__":
    if ONLY_C:  # part C again on an earlier run's inputs (its old part C dropped)
        apps_path, timings_path = f"{base}/apps.jsonl", f"{base}/timings.jsonl"
        keep = [x for x in open(apps_path) if json.loads(x)["key"] != "C"]
        open(apps_path, "w").writelines(keep)
        keep = [x for x in open(timings_path) if json.loads(x)["key"] != "C"]
        open(timings_path, "w").writelines(keep)
        shutil.rmtree(f"{base}/execlogs/C", ignore_errors=True)
        part_c()
    elif not REPORT_ONLY:
        shutil.rmtree(base, ignore_errors=True)
        os.makedirs(f"{base}/eventlog")
        inputs()
        for k in VARIANTS:
            part_a(k)
        part_b()
        part_c()
    report()
