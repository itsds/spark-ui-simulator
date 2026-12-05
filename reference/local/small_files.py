"""Small files on real Spark 3.5.9 (local mode): what Scenario 04's simulation must reproduce.

    services: none. Run: source scripts/env.sh; unset JAVA_TOOL_OPTIONS
              .venv/bin/python reference/local/small_files.py build/small_files \
                  > reference/local/small_files.txt

Scenario 04's cause is an upstream writer: the web events are ingested by a Structured Streaming query that
deduplicates within a watermark (`dropDuplicatesWithinWatermark`, a stateful operator whose shuffle uses the
default 200 partitions) and appends to the events table partitioned by `dt`, so every micro-batch adds 200 files.
This script checks, with the production schema of `web.db/events` and synthetic values shaped like it:

1. the streaming writer: files per micro-batch, their names, the `_spark_metadata` log at the table root;
2. how the enrichment's read lists them: the day's directory with basePath (`InMemoryFileIndex`) vs the root
   (the sink's metadata log);
3. the same rows written as big files (352,000 rows per file, one row group each, like the hourly batch
   ingestion's row groups) and as small files (5,280 rows each, a micro-batch's file): bytes per column, footer
   sizes;
4. the enrichment's events scan (filter, projection, `regexp_extract`, a noop sink) over both layouts: the bin
   packing line, tasks, files per task, the scan's SQL metrics, input bytes per file, run and CPU time per file;
5. the ingestion team's fix: the same stream with `.coalesce(8)` after the dedup (files per micro-batch, and the
   state store keeps the checkpoint's 200 partitions).

INFO lines of the scan planning, the listing and the reader go to `<dir>/driver.log`; the relevant ones are
printed at the end.
"""

import glob
import json
import os
import re
import shutil
import sys
import time

import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

base = os.path.abspath(sys.argv[1])
os.makedirs(base, exist_ok=True)
logs = f"{base}/eventlog"
for d in (logs, f"{base}/stream", f"{base}/checkpoint", f"{base}/landing"):
    shutil.rmtree(d, ignore_errors=True)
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
            "org.apache.spark.sql.execution.datasources.InMemoryFileIndex",
            "org.apache.spark.sql.execution.FileSourceScanExec",
            "org.apache.spark.sql.execution.datasources.FileScanRDD",
            "org.apache.spark.sql.execution.datasources.FileSourceStrategy",
            "org.apache.spark.util.HadoopFSUtils",
            "org.apache.spark.sql.execution.streaming.FileStreamSink",
            "org.apache.spark.sql.execution.streaming.ManifestFileCommitProtocol",
            "org.apache.spark.sql.execution.streaming.MetadataLogFileIndex",
            "org.apache.spark.sql.execution.datasources.FileFormatWriter"]):
        fh.write(f"logger.l{i}.name = {name}\nlogger.l{i}.level = info\n")

spark = (SparkSession.builder.master("local[2]").appName("small-files")
         .config("spark.driver.extraJavaOptions", f"-Dlog4j.configurationFile=file:{log4j}")
         .config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", f"file://{logs}")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.files.maxPartitionBytes", "256m")  # the enrichment's spark-submit
         .getOrCreate())
sc = spark.sparkContext
DT = "2026-11-24"
N = 1_056_000            # 3 big files of 352,000 rows = 200 small files of 5,280 rows
DAY0 = 1795478400        # 2026-11-24 00:00 UTC


def h(k):
    """A deterministic pseudo-random non-negative long per row."""
    return F.abs(F.xxhash64(F.col("id"), F.lit(k)))


def u(k):
    return (h(k) % 1_000_000) / 1_000_000.0


def pick(values, k, skew=1.0):
    """One of `values`, skewed towards the first ones (u**skew)."""
    arr = F.array(*[F.lit(v) for v in values])
    return F.element_at(arr, (F.floor(F.pow(u(k), F.lit(skew)) * len(values)) + 1).cast("int"))


countries = [chr(65 + i // 26) + chr(65 + i % 26) for i in range(200)]
cats = ["women", "men", "kids", "home", "beauty", "sport", "shoes", "bags", "garden", "toys", "books", "tech"]
uas = [f"Mozilla/5.0 ({os_}) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{v}.0.{b}.{p} Mobile Safari/537.36"
       for os_ in ["Linux; Android 14; SM-S918B", "iPhone; CPU iPhone OS 17_5 like Mac OS X",
                   "Windows NT 10.0; Win64; x64",
                   "Macintosh; Intel Mac OS X 10_15_7", "Linux; Android 13; Pixel 7", "X11; Linux x86_64"]
       for v in range(118, 131) for b in (6099, 6312, 6478, 6533) for p in range(0, 220, 23)]
experiments = [f"exp{i:03d}" for i in range(40)]
events = (spark.range(0, N, 1, 8).select(
    (F.lit(9_300_000_000) + F.col("id") * 7).alias("event_id"),
    (F.lit(DAY0) + F.floor(F.col("id") * 86400 / N)).cast("timestamp").alias("event_ts"),
    (F.lit(5_000_000) + h(1) % (N // 25)).alias("session_id"),
    (h(2) % 208_000_000).alias("customer_id"),
    F.concat_ws("-", F.lpad(F.hex(h(3) % 4294967296), 8, "0"), F.lpad(F.hex(h(4) % 65536), 4, "0"),
                F.lpad(F.hex(h(5) % 65536), 4, "0"), F.lpad(F.hex(h(6) % 65536), 4, "0"),
                F.lpad(F.hex(h(7) % 281474976710656), 12, "0")).alias("anonymous_id"),
    F.floor(F.pow(u(8), F.lit(3.0)) * 44_000).cast("bigint").alias("page_id"),
    pick(["page_view", "click", "scroll", "add_to_cart", "search", "impression", "checkout", "purchase",
          "login", "share", "video_play", "remove_from_cart"], 9, 2.0).alias("event_type"),
    F.concat(F.lit("https://www.shop.example/"), pick(cats, 10), F.lit("/p-"),
             F.substring(F.sha1(F.floor(F.pow(u(8), F.lit(3.0)) * 44_000).cast("string")), 1, 28),
             F.lit("-"), F.floor(F.pow(u(8), F.lit(3.0)) * 44_000).cast("string"),
             F.lit("?utm_source="), pick(["google", "meta", "newsletter", "tiktok", "direct", "affiliate"], 11),
             F.lit("&utm_medium=cpc&utm_campaign=c"), (h(12) % 300).cast("string"),
             F.lit("&gclid="), F.substring(F.sha2(F.col("id").cast("string"), 256), 1, 18)).alias("page_url"),
    F.concat(F.lit("https://"), pick([f"ref{i}.example.com" for i in range(2000)], 13, 3.0), F.lit("/"),
             pick(["search", "news", "p", "blog", "deals"], 14), F.lit("?q="),
             (h(15) % 50_000).cast("string")).alias("referrer_url"),
    pick(uas, 16, 4.0).alias("user_agent"),
    F.concat_ws(".", (h(17) % 223 + 1).cast("string"), (h(18) % 256).cast("string"), (h(19) % 256).cast("string"),
                (h(20) % 256).cast("string")).alias("ip_address"),
    pick(["mobile", "desktop", "tablet", "tv"], 21, 1.6).alias("device"),
    pick(["android", "ios", "windows", "macos", "linux", "other"], 22, 1.6).alias("os"),
    pick(["chrome", "safari", "samsung", "firefox", "edge", "opera", "app", "other"], 23, 1.8).alias("browser"),
    pick(countries, 24, 4.0).alias("country"),
    F.concat(pick(countries, 24, 4.0), F.lit("-"), (h(25) % 40).cast("string")).alias("region"),
    (h(26) % 100 < 7).alias("is_bot"),
    pick([f"c{i:02d}" for i in range(20)], 27, 2.0).alias("consent_flags"),
    F.concat_ws(",", pick(experiments, 28, 1.5), pick(experiments, 29, 1.5), pick(experiments, 30, 1.5),
                pick(experiments, 31, 1.5)).alias("experiment_ids"),
    F.concat(F.lit('{"cart":{"items":'), (h(32) % 9).cast("string"), F.lit(',"value":'),
             (h(33) % 90000 / 100).cast("string"), F.lit('},"screen":{"w":'), pick(["390", "412", "1920", "1440"], 34),
             F.lit(',"h":'), pick(["844", "915", "1080", "900"], 34), F.lit('},"perf":{"ttfb":'),
             (h(35) % 900).cast("string"), F.lit(',"lcp":'), (h(36) % 4000).cast("string"), F.lit(',"cls":0.'),
             (h(37) % 300).cast("string"), F.lit('},"tags":["'), pick(cats, 38), F.lit('","'), pick(cats, 39),
             F.lit('"],"sdk":"web-4.12.'), (h(40) % 4).cast("string"), F.lit('","seq":'), (h(41) % 2000).cast("string"),
             F.lit(',"consent":{"ads":'), pick(["true", "false"], 42), F.lit(',"analytics":true},"ab":"'),
             pick(experiments, 28, 1.5), F.lit('","viewport":"'), pick(["portrait", "landscape"], 43),
             F.lit('","referrer_type":"'), pick(["search", "social", "email", "direct", "paid"], 44),
             F.lit('","geo":{"lat":'), (h(45) % 18000 / 100 - 90).cast("string"), F.lit(',"lon":'),
             (h(46) % 36000 / 100 - 180).cast("string"), F.lit('},"page_load_id":"'),
             F.substring(F.sha1(F.col("id").cast("string")), 1, 32), F.lit('","x":"'),
             F.substring(F.sha2(F.col("id").cast("string"), 512), 1, 60), F.lit('"}')).alias("payload"),
    F.when(h(47) % 100 < 3, F.round(h(48) % 20000 / 100.0, 2)).otherwise(F.lit(0.0)).alias("revenue"),
    pick(["EUR", "USD", "GBP", "PLN", "SEK", "CHF", "DKK", "NOK", "CZK", "HUF"], 49, 2.0).alias("currency"),
    pick([f"{a}.{b}.{c}" for a in (4, 5) for b in range(5) for c in range(5)], 50, 2.0).alias("app_version"),
    (F.lit(DAY0) + F.floor(F.col("id") * 86400 / N) + h(51) % 5).cast("timestamp").alias("ingest_ts"),
    F.lit(DT).cast("date").alias("dt")))
schema = events.schema
COLS = [f.name for f in schema.fields if f.name != "dt"]
READ = ["event_id", "event_ts", "session_id", "customer_id", "page_id", "event_type", "device", "country", "revenue",
        "page_url", "is_bot"]

big, small = f"{base}/big", f"{base}/small"
if not os.path.exists(big):
    sc.setJobDescription("write big layout")
    (events.repartitionByRange(3, "event_id").sortWithinPartitions("event_id").drop("dt")
     .write.mode("overwrite").parquet(big))
    sc.setJobDescription("write small layout")
    (events.repartitionByRange(200, "event_id").sortWithinPartitions("event_id").drop("dt")
     .write.mode("overwrite").parquet(small))


def layout(path):
    files = sorted(glob.glob(f"{path}/*.parquet"))
    cols, footer, size, rows, groups = {}, 0, 0, 0, 0
    for f in files:
        md = pq.ParquetFile(f).metadata
        footer += md.serialized_size
        size += os.path.getsize(f)
        rows += md.num_rows
        groups += md.num_row_groups
        for g in range(md.num_row_groups):
            rg = md.row_group(g)
            for c in range(rg.num_columns):
                cc = rg.column(c)
                cols[cc.path_in_schema] = cols.get(cc.path_in_schema, 0) + cc.total_compressed_size
    return files, cols, footer, size, rows, groups


print("=== 3. the same rows as big and small Parquet files (pyarrow metadata)")
L = {}
for name, path in (("big", big), ("small", small)):
    files, cols, footer, size, rows, groups = layout(path)
    L[name] = (files, cols, footer, size, rows)
    print(f"{name}: {len(files)} files, {groups} row groups, {rows} rows, {size} bytes = {size / rows:.1f} B/row; "
          f"footers {footer} bytes = {footer / len(files):.0f} per file; "
          f"column chunks {sum(cols.values())} bytes")
print(f"{'column':16} {'big B/row':>10} {'small B/row':>12} {'ratio':>6}")
for c in COLS:
    b, s = L["big"][1][c] / N, L["small"][1][c] / N
    print(f"{c:16} {b:10.2f} {s:12.2f} {s / b:6.2f}")
rb = sum(L["big"][1][c] for c in READ)
rs = sum(L["small"][1][c] for c in READ)
print(f"enrichment's columns: big {rb / N:.2f} B/row, small {rs / N:.2f} B/row ({rs / rb:.3f}x); "
      f"whole file: {L['small'][3] / L['big'][3]:.3f}x")

# ------------------------------------------------------------------- 4. the enrichment's events scan
values, names, jobs, tasks = {}, {}, {}, {}


def scan(path, label, rep):
    sc.setJobDescription(f"{label} #{rep}")
    e = spark.read.option("basePath", path).parquet(path)
    (e.where(~F.col("is_bot"))
     .select("event_id", "event_ts", "session_id", "customer_id", "page_id", "event_type", "device", "country",
             "revenue", F.lower(F.regexp_extract("page_url", "utm_campaign=([^&]+)", 1)).alias("campaign"))
     .write.format("noop").mode("overwrite").save())


for rep in range(3):
    for label, path in (("big", big), ("small", small)):
        scan(path, label, rep)

# ------------------------------------------------------------------- 1. + 2. the streaming writer
print()
print("=== 1. Structured Streaming: dropDuplicatesWithinWatermark + file sink partitioned by dt (3 micro-batches)")
land = f"{base}/landing"
for i in range(3):
    sc.setJobDescription(f"landing file {i}")
    (events.where((F.col("id") >= i * 20_000) & (F.col("id") < i * 20_000 + 20_000)).coalesce(1)
     .write.mode("overwrite").json(f"{land}/b{i}"))
    for f in glob.glob(f"{land}/b{i}/part-*.json"):
        os.rename(f, f"{land}/batch{i}.json")
    shutil.rmtree(f"{land}/b{i}")
stream = f"{base}/stream"
q = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(land)
     .withWatermark("ingest_ts", "5 minutes").dropDuplicatesWithinWatermark(["event_id"])
     .writeStream.format("parquet").partitionBy("dt").option("checkpointLocation", f"{base}/checkpoint")
     .trigger(availableNow=True).start(stream))
q.awaitTermination()
print(f"spark.sql.shuffle.partitions = {spark.conf.get('spark.sql.shuffle.partitions')}")
for p in q.recentProgress:
    print(f"batch {p['batchId']}: {p['numInputRows']} input rows")
meta = sorted(m for m in os.listdir(f"{stream}/_spark_metadata") if not m.startswith("."))
print(f"_spark_metadata: {meta}")
per_batch = {}
for m in meta:
    with open(f"{stream}/_spark_metadata/{m}") as fh:
        lines = fh.read().splitlines()
    per_batch[m] = [json.loads(x) for x in lines[1:]]
    eg = per_batch[m][0]["path"].rsplit("/", 2)[-2:] if per_batch[m] else "-"
    print(f"  {m}: header {lines[0]!r}, {len(lines) - 1} files, e.g. {eg}")
day = f"{stream}/dt={DT}"
dfiles = sorted(f for f in os.listdir(day) if f.endswith(".parquet") and not f.startswith("."))
jobs_in_names = {re.sub(r"part-\d{5}-(.*)\.c000.*", r"\1", f) for f in dfiles if f.startswith("part-")}
print(f"dt={DT}: {len(dfiles)} files ({len(jobs_in_names)} write job uuids), "
      f"sizes {min(os.path.getsize(f'{day}/{f}') for f in dfiles)}-{max(os.path.getsize(f'{day}/{f}') for f in dfiles)}"
      f" bytes, e.g. {dfiles[0]}, {dfiles[-1]}")

print()
print("=== 2. reading the stream's output: the day's directory (basePath) vs the table root")
for label, reader in (("dt directory with basePath", lambda: spark.read.option("basePath", stream).parquet(day)),
                      ("table root", lambda: spark.read.parquet(stream))):
    sc.setJobDescription(f"read stream output: {label}")
    df = reader()
    plan = df._jdf.queryExecution().executedPlan().toString()
    loc = re.search(r"Location: (\w+)", plan)
    print(f"{label}: {len(df.inputFiles())} input files, Location: {loc.group(1) if loc else plan[:200]}, "
          f"{df.count()} rows")

# ------------------------------------------------------------------- 5. the upstream fix: fewer files per batch
print()
print("=== 5. the same stream with .coalesce(8) after the dedup: files per micro-batch, state partitions")
stream8, ck8 = f"{base}/stream8", f"{base}/checkpoint8"
q = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(land)
     .withWatermark("ingest_ts", "5 minutes").dropDuplicatesWithinWatermark(["event_id"]).coalesce(8)
     .writeStream.format("parquet").partitionBy("dt").option("checkpointLocation", ck8)
     .trigger(availableNow=True).start(stream8))
q.awaitTermination()
plan = q._jsq.explainInternal(False).split("== Physical Plan ==")[-1]
ops = [re.sub(r"^[\s:+-]*(\*\(\d+\) )?", "", ln).split("(")[0].split(" [")[0].strip() for ln in plan.splitlines()]
print("executed plan (top down): " + " <- ".join(o for o in ops if o))
for p in q.recentProgress:
    st = p["stateOperators"][0] if p["stateOperators"] else {}
    print(f"batch {p['batchId']}: {p['numInputRows']} input rows, state operator {st.get('operatorName')}: "
          f"{st.get('numShufflePartitions')} shuffle partitions, {st.get('numRowsTotal')} rows in state")
for m in sorted(m for m in os.listdir(f"{stream8}/_spark_metadata") if not m.startswith(".")):
    with open(f"{stream8}/_spark_metadata/{m}") as fh:
        print(f"  {m}: {len(fh.read().splitlines()) - 1} files")
day8 = f"{stream8}/dt={DT}"
d8 = sorted(f for f in os.listdir(day8) if f.endswith(".parquet") and not f.startswith("."))
parts = sorted((d for d in os.listdir(f"{ck8}/state/0") if d.isdigit()), key=int)
print(f"dt={DT}: {len(d8)} files, e.g. {d8[0]}, {d8[-1]}; state store partitions in the checkpoint: {len(parts)} "
      f"({parts[0]} … {parts[-1]})")

spark.stop()
time.sleep(1)

# ------------------------------------------------------------------- the event log: scan metrics and tasks
for line in open(sorted(glob.glob(f"{logs}/*"))[-1]):
    d = json.loads(line)
    ev = d["Event"]
    if ev.endswith(("SQLExecutionStart", "SQLAdaptiveExecutionUpdate")):
        def walk(info, eid):
            for m in info.get("metrics", []):
                names[m["accumulatorId"]] = (eid, info["nodeName"], m["name"])
            for c in info.get("children", []):
                walk(c, eid)
        walk(d["sparkPlanInfo"], d["executionId"])
        if "description" in d:
            jobs.setdefault("desc", {})[d["executionId"]] = d["description"]
    elif ev.endswith("DriverAccumUpdates"):
        for aid, v in d["accumUpdates"]:
            values[aid] = values.get(aid, 0) + v
    elif ev == "SparkListenerJobStart":
        jobs[d["Job ID"]] = (d["Properties"].get("spark.job.description", ""),
                             [s["Stage ID"] for s in d["Stage Infos"]])
    elif ev == "SparkListenerTaskEnd":
        m, ti = d["Task Metrics"], d["Task Info"]
        tasks.setdefault(d["Stage ID"], []).append(
            (ti["Task ID"], m["Executor Run Time"], m["Executor CPU Time"] / 1e6, m["Input Metrics"]["Bytes Read"],
             m["Input Metrics"]["Records Read"], m["Executor Deserialize Time"]))
        for a in ti["Accumulables"]:
            if a["ID"] in names:
                values[a["ID"]] = values.get(a["ID"], 0) + int(a["Update"])

print()
print("=== 4. the enrichment's events scan over both layouts (3 repetitions; times are local, page-cached)")
reading = {}
for line in open(f"{base}/driver.log"):
    m = re.search(r"task (\d+)\.\d+ in stage (\d+)\.\d+ \(TID (\d+)\)\] INFO FileScanRDD: Reading File path", line)
    if m:
        reading[int(m.group(3))] = reading.get(int(m.group(3)), 0) + 1
desc = jobs.pop("desc")
for eid in sorted(desc):
    label = desc[eid]
    if not re.match(r"(big|small) #\d", label):
        continue
    stages = [s for j, (dd, ss) in jobs.items() if dd == label for s in ss]
    ts = [t for s in stages for t in tasks.get(s, [])]
    files = sum(reading.get(t[0], 0) for t in ts)
    metrics = {n: values.get(a, 0) for a, (e2, node, n) in names.items()
               if e2 == eid and node.startswith("Scan parquet")}
    run = sum(t[1] for t in ts)
    cpu = sum(t[2] for t in ts)
    print(f"{label}: {len(ts)} tasks, files read per task {[reading.get(t[0], 0) for t in ts]}, "
          f"run {run} ms, CPU {cpu:.0f} ms, deserialize {sum(t[5] for t in ts)} ms, "
          f"input {sum(t[3] for t in ts)} bytes / {sum(t[4] for t in ts)} records")
    print("    scan metrics: " + ", ".join(f"{k} = {v}" for k, v in sorted(metrics.items())))
    lay = L[label.split()[0]]
    sel = sum(lay[1][c] for c in READ)
    extra = sum(t[3] for t in ts) - sel
    print(f"    selected column chunks {sel} bytes; input - chunks = {extra} bytes "
          f"= {extra / max(1, files):.0f} per file; footers {lay[2] / len(lay[0]):.0f} per file")

print()
print("=== INFO lines (driver.log): listing, planning, a few reader lines, streaming sink")
seen = {}
for line in open(f"{base}/driver.log"):
    line = line.rstrip()
    key = re.sub(r"\d+", "N", line.split(": ", 1)[-1])[:60]
    if "Reading File path" in line:
        key = "reading"
    seen[key] = seen.get(key, 0) + 1
    if seen[key] <= (3 if key == "reading" else 2):
        print(line.replace(base, "<dir>"))
print(f"(reader lines: {seen.get('reading', 0)})")
