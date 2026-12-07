"""Scenario 00 (healthy baseline): the nightly clickstream enrichment of a large e-commerce site.

    daily_enrichment.py, PySpark 3.5.9 on YARN (cluster mode), 40 executors x 4 cores, AQE on (default)

    DT = "2026-11-02"
    events = spark.read.option("basePath", f"{WH}/web.db/events").parquet(f"{WH}/web.db/events/dt={DT}")
    customers = spark.read.parquet(f"{WH}/crm.db/customers_snapshot")          # ~60 GB, 210 M rows
    pages = spark.read.parquet(f"{WH}/web.db/page_catalog")                     # 3 MB

    sc.setJobDescription(f"events_enriched dt={DT}: ...")
    enriched = (events.where(~F.col("is_bot"))
                .select("event_id", "event_ts", "session_id", "customer_id", "page_id", "event_type",
                        "device", "country", "revenue",
                        F.lower(F.regexp_extract("page_url", "utm_campaign=([^&]+)", 1)).alias("campaign"), "dt")
                .join(F.broadcast(pages.select("page_id", "page_type", "funnel_step")), "page_id")
                .join(customers.where(~F.col("is_deleted"))
                               .select("customer_id", "segment", "loyalty_tier", "home_country"), "customer_id"))
    enriched.write.mode("overwrite").partitionBy("dt").parquet(f"{WH}/analytics.db/events_enriched")

    e = spark.read.option("basePath", ENRICHED).parquet(f"{ENRICHED}/dt={DT}")
    (e.groupBy("dt", "page_type", "funnel_step", "device", "country")
      .agg(F.count("*").alias("events"), F.sum("revenue").alias("revenue"))
      .write.mode("overwrite").partitionBy("dt").parquet(f"{WH}/analytics.db/daily_funnel"))
    e = spark.read.option("basePath", ENRICHED).parquet(f"{ENRICHED}/dt={DT}")
    (e.groupBy("dt", "customer_id")
      .agg(F.count("*").alias("events"), F.sum("revenue").alias("spend"),
           F.min("event_ts").alias("first_seen"), F.max("event_ts").alias("last_seen"))
      .write.mode("overwrite").partitionBy("dt").parquet(f"{WH}/analytics.db/customer_daily_activity"))

The workload `clickstream_enrichment`: the queries above, the tables' schemas and how big the day's input
usually is. Scenarios run it (`scenarios/00-healthy-baseline` is a normal night; `01-join-skew` a night
whose events carry a hot `customer_id`). `broadcast_hint=False` is the script before 2026-09-24, which joined
the page catalog without `F.broadcast()` and relied on Spark broadcasting it by size
(`05-missed-broadcast-join`). `geo_udf=True` is the script from release 2.4 (2026-11-11) on: a `geo_city`
column from the data platform's shared UDF jar,

    spark.udf.registerJavaFunction("geoip_city", "com.acme.dp.udf.geo.GeoIpCity", StringType())
    ... .select(..., F.expr("geoip_city(ip_address)").alias("geo_city"), "dt")

    spark-submit --jars hdfs:///shared/udf/dp-udfs-2.3.1.jar --files hdfs:///shared/geo/ip-intel-2026q4.mmdb

whose UDF opens its own reader on the IP database in each task (a transient field of the UDF instance) and
memory-maps the whole 2.0 GiB file (`03-memory-overhead-kills`); `geo_reader="per_executor"` is the fixed
UDF (one lazily opened reader per JVM, dp-udfs 2.3.2). `geo_cache="unbounded"` is dp-udfs 2.4.0 over that fix:
the UDF keeps every address's record in a static map of its JVM and never evicts one,

    static final ConcurrentHashMap<String, CityRecord> CACHE = new ConcurrentHashMap<>();
    public String call(String ip) { return CACHE.computeIfAbsent(ip, this::lookup).city; }

heap that Spark's memory manager doesn't know about (`model.memo`, `08-gc-pressure`).

`events_read` is how the script reads the day's events. `"partition_path"` (the default) reads the day's
partition directory with basePath, as above. `"event_date"` is DATA-4398's change (2026-10-20), which
attributes late mobile events to the day they happened:

    events = (spark.read.parquet(f"{WH}/web.db/events")
              .withColumn("dt", F.to_date("event_ts"))      # the event's day, not the day it landed
              .where(F.col("dt") == DT))

The filter is on the derived column that now shadows the partition column, so Spark prunes nothing: the scan
lists and reads every partition of the table (`06-partition-pruning-failure`). `"event_date_pruned"` is the fix,
`events.where(F.col("dt").between(DT, NEXT_DT))` on the partition column before the `withColumn`. The events
table (partitioned by the day an event landed, 7 days kept) is described as a partitioned dataset in those
modes: the run's day, the six before it and the next day's first two hours, with the share of a day's events
that land 0, 1, 2, ... days late (`arrival_lag`).

The customer snapshot has one row per customer (`CUSTOMER_DIM`). When it becomes a history (fault
`duplicate_keys`: several rows per customer, the columns `valid_from`, `valid_to`, `is_current`), the unchanged
join meets every version of a customer (`07-exploding-join`); `customers_current=True` is the fix,

    .join(customers.where(F.col("is_current") & ~F.col("is_deleted"))
                   .select("customer_id", "segment", "loyalty_tier", "home_country"), "customer_id")

`aggregates_from` is where the two aggregates read the enriched rows. `"table"` (the default) reads them back
from events_enriched, as above. `"dataframe"` is release 2.7's refactoring (2026-12-04, together with BI-3150's
campaign column in the funnel, `funnel_by_campaign`): "no need to read back what we just wrote",

    (enriched.groupBy("dt", "page_type", "funnel_step", "device", "country", "campaign")
             .agg(F.count("*").alias("events"), F.sum("revenue").alias("revenue"))
             .write.mode("overwrite").partitionBy("dt").parquet(f"{WH}/analytics.db/daily_funnel"))
    (enriched.groupBy("dt", "customer_id").agg(...)
             .write.mode("overwrite").partitionBy("dt").parquet(f"{WH}/analytics.db/customer_daily_activity"))

`enriched` is a query, not data: each action runs it again from the raw events (`13-missing-cache`).
`"dataframe_cached"` is the same script with `enriched = (...).cache()` and `enriched.unpersist()` after the last
action: the first action (the write) builds the cache, the aggregates read it.

`utm_columns` is how the enrichment gets the landing URL's campaign parameters. `"campaign"` (the default) is the
regexp above, utm_campaign only. `"python"` is release 2.8 (BI-3188, 2026-12-08): all five standard UTM parameters,
URL-decoded, from a row-at-a-time Python UDF,

    @F.udf("string")
    def utm_param(url, name):  # a utm_* parameter of the landing URL, URL-decoded and lower-cased
        if url is None:
            return None
        values = parse_qs(urlsplit(url).query).get(name)
        return values[0].lower() if values else None

    ... "revenue", *(utm_param("page_url", F.lit(f"utm_{n}")).alias(UTM_COLUMN[n]) for n in UTM), "dt")

(`campaign` keeps its name; the others are `utm_source`, `utm_medium`, `utm_term`, `utm_content`). Spark runs it in
Python workers through a BatchEvalPython (`10-python-udf`). `"python_arrow"` is the same function with
`F.udf(..., useArrow=True)` (or `spark.sql.execution.pythonUDF.arrow.enabled=true` at submit), `"pandas"` a pandas
UDF per parameter that maps it over the Series (`url.map(lambda u: utm_param(u, name))`); both an ArrowEvalPython.
`"native"` is the fix, Spark's own functions:

    F.lower(F.url_decode(F.parse_url("page_url", F.lit("QUERY"), F.lit(f"utm_{n}"))))

`crm_scores` is release 2.9's new step (CRM-2290, 2026-12-11): a daily engagement score and tier for every customer
who bought something that day, written to crm.db.engagement_scores for the CRM team's campaigns. `"none"` (the
default) is the script before it. `"pandas"` is the release, a data scientist's notebook code moved into the job
(Arrow off, the platform's default):

    import pandas as pd
    def engagement_score(row): ...      # 1-10 from events, spend and how late in the day the customer was seen
    def tiers(score): return pd.cut(score, [0, 3, 6, 8, 10], labels=[...]).astype(str)
    ...
    sc.setJobDescription(f"engagement_scores dt={DT}: ...")
    act = spark.read.option("basePath", ACTIVITY).parquet(f"{ACTIVITY}/dt={DT}")
    pdf = act.where(F.col("spend").isNotNull()).select(*ACTIVITY_COLS).toPandas()
    pdf["score"] = pdf.apply(engagement_score, axis=1)
    pdf["tier"] = tiers(pdf["score"])
    spark.createDataFrame(pdf[SCORE_COLS]).write.mode("overwrite").parquet(f"{WH}/crm.db/engagement_scores/dt={DT}")

Every buyer's row goes to the driver; the Python driver builds a pandas DataFrame, calls the function once per row,
converts and pickles every row back, and the cluster waits (`11-driver-bottleneck`). `"native"` is the fix, the
same score as Spark expressions (`F.when` chains, `F.least`), one write on the executors:

    act.where(F.col("spend").isNotNull()).select("customer_id", "events", "spend", score.alias("score"),
                                                 tier.alias("tier")).write.mode("overwrite").parquet(...)

The physical plans, the SQL tab and every number come from the queries and the data through the planner, the
cost model and the scheduler.
"""

from __future__ import annotations

import datetime as _dt
from dataclasses import replace

from ..cost import calibration as cal
from ..engine.runtime import InputDataset, TablePartition
from ..model.memo import StaticCache
from ..model.workload import HotKey, KeySpace, WriteSink
from ..sql.dataframe import Column, SparkSession, SqlQuery, Table, agg
from ..sql.expr import (
    SQL_ARROW_BATCHED_UDF,
    SQL_BATCHED_UDF,
    SQL_SCALAR_PANDAS_UDF,
    Func,
    IsNotNull,
    Lit,
    Not,
    PythonUDF,
    Template,
)
from .base import Params, Workload

MiB = 1024 * 1024
NN = "hdfs://nn1.hadoop.prod.internal:8020"
WH = f"{NN}/warehouse"

# The customer ids of a day of events: the snapshot's 208 M customers, rows per customer spread with CV 2.5.
CUSTOMER = KeySpace("customer_id", distinct=208_000_000, freq_cv=2.5)
# The customer snapshot's keys (its rows that aren't deleted): one row per customer. A history of it (fault
# `duplicate_keys`) has several.
CUSTOMER_DIM = KeySpace("customer_id", distinct=211_000_000, freq_cv=0.0)
ACTIVE_CUSTOMER = KeySpace("dt,customer_id", distinct=61_000_000, freq_cv=2.5)
FUNNEL = KeySpace("dt,page_type,funnel_step,device,country", distinct=57_600)
# with BI-3150's campaign (utm_campaign of the landing URL, null on ~80 % of events): ~2,300 campaigns a day, each
# running in a few countries and reaching a few of the funnel's pages
FUNNEL_CAMPAIGN = KeySpace("dt,page_type,funnel_step,device,country,campaign", distinct=1_380_000, freq_cv=3.0)
# The landing URL's UTM parameters (release 2.8): name, column, share of events that carry it, its average length
# once decoded [norm: an e-commerce site's paid traffic; campaign as BI-3150 found it, ~20 % of events].
UTM = (("source", "utm_source", 0.20, 7.0), ("medium", "utm_medium", 0.20, 6.0), ("campaign", "campaign", 0.20, 30.0),
       ("term", "utm_term", 0.05, 14.0), ("content", "utm_content", 0.08, 12.0))
UTM_COLUMNS = ("campaign", "python", "python_arrow", "pandas", "native")
# The page ids of a day of events: ~44 k of the catalog's ~46 k pages are visited, and page popularity
# follows a Zipf law (home, search and cart pages first). It only matters where events are shuffled on it.
PAGE = KeySpace("page_id", distinct=44_000, zipf=0.85)
SHUFFLE_PARTITIONS = 2400
# lower(regexp_extract(page_url, ...)) on a ~150-character URL (java.util.regex): ~2 µs per row.
PARSE_NS = 2_100.0
# geoip_city(ip_address): parse the IP, walk the database's search tree, decode the city record into Java
# objects (names in several locales): ~2.5 µs per row [norm, MaxMind-style readers without a cache].
GEOIP_NS = 2_500.0
# The events table keeps 7 days (a retention job drops older partitions at 01:30; the archive is elsewhere).
EVENTS_RETENTION_DAYS = 7
# Events per day of the week relative to each other (Mon..Sun): weekends sell more.
WEEKDAY_TRAFFIC = (0.97, 0.95, 0.96, 0.98, 1.0, 1.08, 1.06)
# Share of a day's events that land in the table 0, 1, 2, ... days after they happened (event_ts): mobile SDKs
# batch events while the app is offline and upload them later [norm: mobile analytics SDKs, ~1-2 % late].
ARRIVAL_LAG = (0.9862, 0.0121, 0.0013, 0.0002, 0.0001, 0.0001)
# The ingestion lands hourly batches; when the job starts (02:10) the hours 00 and 01 of the next day are in,
# 6.5 % of a day's traffic (night in Europe, evening in the Americas).
NEXT_DAY_LANDED = 0.065
# Share of a day's events per hour (UTC) [norm: a European e-commerce site with American traffic at night]:
# the trough at 04:00, the peak in the European evening; hours 00 and 01 are NEXT_DAY_LANDED.
HOURLY_TRAFFIC = (0.034, 0.031, 0.024, 0.018, 0.015, 0.016, 0.023, 0.032, 0.040, 0.045, 0.047, 0.048,
                  0.049, 0.048, 0.047, 0.047, 0.049, 0.053, 0.059, 0.064, 0.066, 0.060, 0.050, 0.035)
assert abs(sum(HOURLY_TRAFFIC) - 1.0) < 1e-9 and abs(HOURLY_TRAFFIC[0] + HOURLY_TRAFFIC[1] - NEXT_DAY_LANDED) < 1e-9
# The shop an event comes from (`country`: de.shop, fr.shop, ...): 25 country shops [norm: a European fashion
# retailer, the home market a quarter of the traffic]. Their shares of a day's events.
COUNTRIES = (("DE", .232), ("GB", .121), ("FR", .099), ("NL", .069), ("IT", .064), ("ES", .059), ("PL", .054),
             ("AT", .041), ("BE", .035), ("CH", .034), ("SE", .030), ("DK", .025), ("CZ", .020), ("IE", .018),
             ("NO", .016), ("FI", .014), ("PT", .013), ("HU", .011), ("RO", .010), ("SK", .008), ("SI", .006),
             ("HR", .006), ("LT", .005), ("LV", .005), ("EE", .005))
assert abs(sum(s for _, s in COUNTRIES) - 1.0) < 1e-9
UDF_JAR = (f"{NN}/shared/udf/dp-udfs-2.3.1.jar", 18_452_771)
# geo_reader="per_executor": the UDF with one lazily opened reader per JVM; geo_cache="unbounded": the next release,
# which adds a lookup cache to it
UDF_JAR_FIXED_READER = (f"{NN}/shared/udf/dp-udfs-2.3.2.jar", 18_453_604)
UDF_JAR_LOOKUP_CACHE = (f"{NN}/shared/udf/dp-udfs-2.4.0.jar", 18_611_249)
GEO_CACHES = ("none", "unbounded")
# The client IP addresses of a day of events (`ip_address`, the geo UDF's argument) [norm: 112 M distinct addresses
# in the day's 4.4 billion events, ~40 events each: phones change address between sessions (carrier NAT pools,
# rotating IPv6 privacy addresses); events per address spread with CV 1.2 (offices, carriers' gateways and bots on
# one side, a single page view on the other)].
IP_ADDRESS = KeySpace("ip_address", distinct=112_000_000, freq_cv=1.2)
# the vendor's IP intelligence database (city, ISP, proxy flags; IPv4 + IPv6), Q4 release: 2.0 GiB
GEO_DB = (f"{NN}/shared/geo/ip-intel-2026q4.mmdb", 2_143_289_344)


def C(name: str, dtype: str, avg: float = 0.0, pq: float = 8.0) -> Column:  # noqa: N802
    return Column(name, dtype, avg, pq)


# Parquet tables. pq = encoded + compressed bytes per row of the column chunk (sums to the files' bytes per
# row); avg = average string length (UnsafeRow sizes, so shuffle "data size" and memory follow the schema).
EVENTS = Table(f"{WH}/web.db/events", (
    C("event_id", "bigint", pq=6), C("event_ts", "timestamp", pq=6), C("session_id", "bigint", pq=5),
    C("customer_id", "bigint", pq=5), C("anonymous_id", "string", 36, 22), C("page_id", "bigint", pq=2),
    C("event_type", "string", 8, 1), C("page_url", "string", 150, 98), C("referrer_url", "string", 70, 38),
    C("user_agent", "string", 130, 14), C("ip_address", "string", 13, 9), C("device", "string", 7, 0.6),
    C("os", "string", 8, 0.6), C("browser", "string", 8, 0.6), C("country", "string", 2, 0.6),
    C("region", "string", 10, 1.5), C("is_bot", "boolean", pq=0.1), C("consent_flags", "string", 6, 0.8),
    C("experiment_ids", "string", 30, 7), C("payload", "string", 420, 62), C("revenue", "double", pq=1.2),
    C("currency", "string", 3, 0.3), C("app_version", "string", 8, 0.7), C("ingest_ts", "timestamp", pq=8)),
    (C("dt", "date"),))
CUSTOMERS = Table(f"{WH}/crm.db/customers_snapshot", (
    C("customer_id", "bigint", pq=7), C("email", "string", 26, 24), C("first_name", "string", 7, 6),
    C("last_name", "string", 8, 7), C("phone", "string", 13, 11), C("street", "string", 24, 22),
    C("city", "string", 10, 6), C("postcode", "string", 6, 4), C("home_country", "string", 2, 0.3),
    C("birth_date", "date", pq=2), C("signup_ts", "timestamp", pq=6), C("segment", "string", 8, 0.4),
    C("loyalty_tier", "string", 6, 0.3), C("marketing_opt_in", "boolean", pq=0.1),
    C("lifetime_value", "double", pq=5), C("preferences", "string", 180, 166), C("is_deleted", "boolean", pq=0.1),
    C("updated_at", "timestamp", pq=6), C("source_system", "string", 6, 0.2), C("crm_id", "string", 18, 14)))
PAGES = Table(f"{WH}/web.db/page_catalog", (
    C("page_id", "bigint", pq=4), C("path", "string", 40, 22), C("title", "string", 50, 26),
    C("page_type", "string", 9, 1), C("funnel_step", "int", pq=1), C("category", "string", 12, 4),
    C("is_active", "boolean", pq=0.1), C("updated_at", "timestamp", pq=9.9)))
ENRICHED_ROOT = f"{WH}/analytics.db/events_enriched"
_ENRICHED_COLS = (
    C("customer_id", "bigint", pq=5), C("page_id", "bigint", pq=2), C("event_id", "bigint", pq=8),
    C("event_ts", "timestamp", pq=8), C("session_id", "bigint", pq=6), C("event_type", "string", 8, 0.5),
    C("device", "string", 7, 0.4), C("country", "string", 2, 0.4), C("revenue", "double", pq=1.6))
_ENRICHED_TAIL = (
    C("campaign", "string", 6, 0.9), C("page_type", "string", 9, 0.5), C("funnel_step", "int", pq=0.3),
    C("segment", "string", 8, 0.4), C("loyalty_tier", "string", 6, 0.3), C("home_country", "string", 2, 0.3))
ENRICHED = Table(ENRICHED_ROOT, _ENRICHED_COLS + _ENRICHED_TAIL, (C("dt", "date"),))
# from release 2.6: partitionBy("dt", "country"); a partition column is not stored in the files
ENRICHED_BY_COUNTRY = Table(ENRICHED_ROOT, tuple(c for c in _ENRICHED_COLS + _ENRICHED_TAIL if c.name != "country"),
                            (C("dt", "date"), C("country", "string", 2)))
# from release 2.8: the five UTM parameters in the campaign's place (dictionary-encoded, mostly null)
ENRICHED_UTM = Table(ENRICHED_ROOT, _ENRICHED_COLS + (
    C("utm_source", "string", 1.4, 0.25), C("utm_medium", "string", 1.2, 0.2), _ENRICHED_TAIL[0],
    C("utm_term", "string", 0.7, 0.35), C("utm_content", "string", 0.96, 0.3)) + _ENRICHED_TAIL[1:], (C("dt", "date"),))
# from release 2.4: geo_city after campaign (the select's order)
ENRICHED_GEO = Table(ENRICHED_ROOT, _ENRICHED_COLS + _ENRICHED_TAIL[:1] + (C("geo_city", "string", 9, 1.2),)
                     + _ENRICHED_TAIL[1:], (C("dt", "date"),))
# What the third query writes: one row per customer and day (spend null without a revenue event; 31 bytes per row)
ACTIVITY_ROOT = f"{WH}/analytics.db/customer_daily_activity"
ACTIVITY = Table(ACTIVITY_ROOT, (
    C("customer_id", "bigint", pq=9.0), C("events", "bigint", pq=1.6), C("spend", "double", pq=1.4),
    C("first_seen", "timestamp", pq=9.5), C("last_seen", "timestamp", pq=9.5)), (C("dt", "date"),))
ACTIVITY_COLS = ("customer_id", "events", "spend", "first_seen", "last_seen")
# release 2.9's output, written to the day's directory without partitionBy
SCORES_ROOT = f"{WH}/crm.db/engagement_scores"
SCORES = Table(SCORES_ROOT, (
    C("customer_id", "bigint", pq=8.6), C("events", "bigint", pq=1.4), C("spend", "double", pq=4.6),
    C("score", "bigint", pq=0.5), C("tier", "string", 7, 0.4)))
CRM_SCORES = ("none", "pandas", "native")
# [norm] Customers with a revenue event among a day's identified active customers (logged-in visitors of a fashion
# shop buy far more often than its anonymous traffic): spend is not null for 11 % of customer_daily_activity's rows.
BUYER_SHARE = 0.11
# the toPandas tasks' result per row: the five columns as compressed UnsafeRows, spend never null among buyers
COLLECT_ROW_BYTES = cal.COLLECT_REF_ROW_BYTES + cal.COLLECT_REF_NULL_SPEND * cal.COLLECT_DOUBLE_BYTES
PICKLED_ROW_BYTES = cal.PICKLE_REF_ROW_BYTES + cal.COLLECT_REF_NULL_SPEND * cal.PICKLE_DOUBLE_BYTES
# the score's last term: hours from last_seen to the end of the day (the epoch second of DT + 1 day)
_SCORE_FMT = ("((CASE WHEN ({0} >= 100) THEN 4 WHEN ({0} >= 25) THEN 3 WHEN ({0} >= 5) THEN 2 ELSE 1 END + CASE WHEN "
              "({1} >= 250.0) THEN 4 WHEN ({1} >= 50.0) THEN 3 WHEN ({1} > 0.0) THEN 2 ELSE 0 END) + CASE WHEN "
              "((cast(({end} - cast({2} as bigint)) as double) / 3600.0) <= 3.0) THEN 2 WHEN ((cast(({end} - "
              "cast({2} as bigint)) as double) / 3600.0) <= 12.0) THEN 1 ELSE 0 END)")
_TIER_FMT = ("CASE WHEN ({0} <= 3) THEN dormant WHEN ({0} <= 6) THEN casual WHEN ({0} <= 8) THEN engaged "
             "ELSE champion END")


def _day(d: str, days: int) -> str:
    return (_dt.date.fromisoformat(d) + _dt.timedelta(days=days)).isoformat()


def _traffic(d: str) -> float:
    return WEEKDAY_TRAFFIC[_dt.date.fromisoformat(d).weekday()]


def event_day_share(events: InputDataset, day: str) -> dict[str, float]:
    """For each partition of the events table (the day events landed), the share of its rows that happened on
    `day`: that day's events landing there over everything landing there (each landing day mixes the late
    events of the days before it; a partition still being written holds the same mix)."""
    lag = events.arrival_lag
    out = {}
    for part in events.partitions:
        k = (_dt.date.fromisoformat(part.value) - _dt.date.fromisoformat(day)).days
        landed = sum(_traffic(_day(part.value, -j)) * share for j, share in enumerate(lag))
        out[f"{events.partition_column}={part.value}"] = (
            _traffic(day) * lag[k] / landed if 0 <= k < len(lag) else 0.0)
    return out


WRITE_LAYOUTS = ("dt", "dt_country", "dt_country_repartition", "dt_country_salted")
AGGREGATE_SOURCES = ("table", "dataframe", "dataframe_cached")
_W = '.write.mode("overwrite").partitionBy({}).parquet(f"{{WH}}/analytics.db/events_enriched")'
WRITE_SOURCE = {"dt": "enriched" + _W.format('"dt"'), "dt_country": "enriched" + _W.format('"dt", "country"'),
                "dt_country_repartition": 'enriched.repartition("dt", "country")' + _W.format('"dt", "country"'),
                "dt_country_salted": 'enriched.repartition("dt", "country", salt)' + _W.format('"dt", "country"')}


def country_keys(dt: str, salts: int = 0) -> KeySpace:
    """The values the write's `repartition` hashes: (dt, country), or (dt, country, salt) with each country's rows
    spread evenly over `salts` values of `pmod(hash(event_id), salts)`. Every value is placed explicitly (it lands
    in the partition Spark's Murmur3 gives it)."""
    if not salts:
        return KeySpace("dt,country", distinct=len(COUNTRIES), freq_cv=0.0, dtypes=("date", "string"),
                        hot=tuple(HotKey((dt, c), share) for c, share in COUNTRIES))
    return KeySpace("dt,country,salt", distinct=len(COUNTRIES) * salts, freq_cv=0.0, dtypes=("date", "string", "int"),
                    hot=tuple(HotKey((dt, c, i), share / salts) for c, share in COUNTRIES for i in range(salts)))


def utm_columns(spark: SparkSession, url, mode: str) -> tuple[list, float | None]:
    """The five UTM columns of release 2.8 (`utm_columns`) and the per-row work of the Project that computes them.

    A Python UDF gets its result id when the script applies it, its alias the next one (the Column API builds both
    at once). The UDF's own time per call is the release's function measured on CPython 3.11; the transport,
    batching and per-call wrappers of each kind of UDF are in `cost/calibration.py`."""
    out = []
    if mode == "native":
        for name, col, _, _ in UTM:
            parse = Func("parse_url", (url, "QUERY", f"utm_{name}", "false"), codegen_fallback=True)
            decode = Func("staticinvoke", ("class org.apache.spark.sql.catalyst.expressions.UrlCodec$", "StringType",
                                           "decode", parse, "UTF-8", "StringType", "StringType", "true", "true",
                                           "true"))
            out.append(spark.ids.alias(Func("lower", (decode,)), col))
        return out, len(UTM) * cal.PARSE_URL_DECODE_NS
    arrow_conf = str(spark.conf.get("spark.sql.execution.pythonUDF.arrow.enabled", "false")).lower() == "true"
    eval_type = {"python": SQL_ARROW_BATCHED_UDF if arrow_conf else SQL_BATCHED_UDF,
                 "python_arrow": SQL_ARROW_BATCHED_UDF, "pandas": SQL_SCALAR_PANDAS_UDF}[mode]
    fname = "utm_vec" if mode == "pandas" else "utm_param"
    for name, col, share, length in UTM:
        args = (url,) if mode == "pandas" else (url, Lit(f"utm_{name}"))
        udf = PythonUDF(fname, args, "string", spark.ids.next(), eval_type, round(share * length, 2),
                        cal.UTM_PARAM_PY_NS, 1.0 - share)
        out.append(spark.ids.alias(udf, col))
    return out, None


# lines the script grows by before the enrichment's write (the imports, the UDF or helper, the select's columns)
UTM_SHIFT = {"campaign": 0, "python": 13, "python_arrow": 13, "pandas": 18, "native": 6}
# release 2.9's `import pandas as pd`, engagement_score and tiers at the top of the script (the native fix keeps its
# expressions at the step itself)
CRM_SHIFT = {"none": 0, "pandas": 30, "native": 0}


def _udf_jar(p: Params) -> tuple[str, int]:
    """The data platform's UDF jar the script ships with --jars: the release that has the UDF it runs."""
    if p["geo_cache"] != "none":
        return UDF_JAR_LOOKUP_CACHE
    return UDF_JAR_FIXED_READER if p["geo_reader"] == "per_executor" else UDF_JAR


def day_end_epoch(dt: str) -> int:
    """The epoch second of the end of day `dt` (the session time zone is UTC)."""
    return int(_dt.datetime.combine(_dt.date.fromisoformat(dt) + _dt.timedelta(days=1), _dt.time(),
                                    _dt.UTC).timestamp())


def queries(p: Params, data) -> tuple[SqlQuery, ...]:
    dt = p["dt"]
    customer = data["events"].keys["customer_id"]
    page = data["events"].keys["page_id"]
    by_event_date = p["events_read"] != "partition_path"
    shift = 3 if by_event_date else 0  # DATA-4398's read is three lines longer
    shift += UTM_SHIFT.get(p["utm_columns"], 0)
    crm = p["crm_scores"]
    if crm not in CRM_SCORES:
        raise ValueError(f"crm_scores: {crm!r} is not one of {CRM_SCORES}")
    shift += CRM_SHIFT[crm]
    if p["customers_current"] and not any(c[0] == "is_current" for c in data["customers"].added_columns):
        raise ValueError("customers_current: the customer table has no is_current column")

    events_table = data["events"].table or EVENTS  # its files' column sizes (fault small_files)
    layout = p["write_layout"]
    if layout not in WRITE_LAYOUTS:
        raise ValueError(f"write_layout: {layout!r} is not one of {WRITE_LAYOUTS}")
    source = p["aggregates_from"]
    if source not in AGGREGATE_SOURCES:
        raise ValueError(f"aggregates_from: {source!r} is not one of {AGGREGATE_SOURCES}")
    from_df = source != "table"
    if from_df and (layout != "dt" or by_event_date or p["geo_udf"]):
        raise ValueError("aggregates_from: the aggregates over the enriched DataFrame are only modelled with the "
                         "default read, write layout and columns")
    geo_cache = p["geo_cache"]
    if geo_cache not in GEO_CACHES:
        raise ValueError(f"geo_cache: {geo_cache!r} is not one of {GEO_CACHES}")
    if geo_cache != "none" and not (p["geo_udf"] and p["geo_reader"] == "per_executor"):
        raise ValueError("geo_cache: the lookup cache is dp-udfs 2.4.0's, over the per-executor reader (geo_udf, "
                         "geo_reader='per_executor')")
    utm = p["utm_columns"]
    if utm not in UTM_COLUMNS:
        raise ValueError(f"utm_columns: {utm!r} is not one of {UTM_COLUMNS}")
    if utm != "campaign" and (from_df or layout != "dt" or by_event_date or p["geo_udf"]):
        raise ValueError("utm_columns: the UTM columns are only modelled with the default read, write layout, "
                         "columns and aggregates")

    def enriched_rows(spark: SparkSession):
        """The script's `enriched` DataFrame, defined once (every action over it shares its expression ids)."""
        if "enriched" not in spark.memo:
            spark.memo["enriched"] = build_enriched(spark)
        return spark.memo["enriched"]

    def build_enriched(spark: SparkSession):
        if not by_event_date:
            events = spark.read(events_table, f"{EVENTS.root}/dt={dt}")
        else:
            events = spark.read(events_table)
            if p["events_read"] == "event_date_pruned":  # the fix: prune on the partition column first
                events = events.where(events["dt"].ge(Lit(dt, "date")) & events["dt"].le(Lit(_day(dt, 1), "date")))
            events = events.with_column("dt", events["event_ts"].cast("date"))  # F.to_date("event_ts")
            events = events.where(events["dt"].eq(Lit(dt, "date")),
                                  partition_selectivity=event_day_share(data["events"], dt))
        customers = spark.read(CUSTOMERS.with_columns(data["customers"].added_columns))
        pages = spark.read(PAGES)
        e = events
        cols = [e[c] for c in ("event_id", "event_ts", "session_id", "customer_id", "page_id", "event_type",
                               "device", "country", "revenue")]
        campaign = Func("lower", (Func("regexp_extract", (e["page_url"], "utm_campaign=([^&]+)", 1), "string", 6),),
                        "string", 6)
        extra, ns = [], PARSE_NS
        url_cols = [campaign.alias("campaign")]
        if utm != "campaign":
            url_cols, ns = utm_columns(spark, e["page_url"], utm)
        if p["geo_udf"]:  # each task's UDF instance memory-maps the database ("Opened ..." once per task)
            db = GEO_DB[0].rsplit("/", 1)[1]
            opened = f"Opened IP database ./{db} (2.0 GiB) in MEMORY_MAPPED mode"
            cache = None
            if geo_cache == "unbounded":  # dp-udfs 2.4.0: every address's record kept in a static map of the JVM
                cache = StaticCache(IP_ADDRESS.distinct, IP_ADDRESS.freq_cv, cal.GEO_CACHE_ENTRY_BYTES,
                                    cal.GEO_CACHE_ENTRY_OBJECTS, GEOIP_NS, cal.MEMO_HIT_NS, cal.MEMO_INSERT_NS)
                opened += ", lookup cache enabled"
            geo = Func("geoip_city", (e["ip_address"],), "string", 9, native_bytes=GEO_DB[1],
                       native_log=("GeoIpCity", opened),
                       native_scope="executor" if p["geo_reader"] == "per_executor" else "task", cache=cache)
            extra, ns = [geo.alias("geo_city")], PARSE_NS + GEOIP_NS
        dim = data["customers"].keys["customer_id"]
        if p["customers_current"]:  # the current version of each customer (a history's is_current)
            current = customers.where(customers["is_current"] & Not(customers["is_deleted"]),
                                      selectivity=0.97 / dim.rows_per_key)
            current_dim = None
        else:
            current = customers.where(Not(customers["is_deleted"]), selectivity=0.97)
            current_dim = dim
        enriched = (events.where(Not(e["is_bot"]), selectivity=0.93)
                    .select(*cols, *url_cols, *extra, e["dt"], ns=ns)
                    .join(pages.select(pages["page_id"], pages["page_type"], pages["funnel_step"]), "page_id",
                          broadcast=bool(p["broadcast_hint"]), key_space=page)
                    .join(current.select(*(customers[c] for c in ("customer_id", "segment", "loyalty_tier",
                                                                  "home_country"))),
                          "customer_id", match=0.985, key_space=customer, right_key_space=current_dim))
        return enriched.cache() if source == "dataframe_cached" else enriched

    def enrich(spark: SparkSession):
        enriched = enriched_rows(spark)
        if layout == "dt":
            table = ENRICHED_GEO if p["geo_udf"] else ENRICHED_UTM if utm != "campaign" else ENRICHED
            return enriched.write_parquet(ENRICHED_ROOT, ["dt"], WriteSink(f"{ENRICHED_ROOT}/dt={dt}",
                                                                           table.file_bytes_per_row))
        out = enriched
        if layout == "dt_country_repartition":  # release 2.6: one task per country, one file per country
            out = enriched.repartition("dt", "country", key_space=country_keys(dt))
        elif layout == "dt_country_salted":  # the fix: each country spread over `salts` tasks
            k = p["salts"]
            salt = Func("pmod", (Func("hash", (enriched["event_id"], Lit(42, "int")), "int"), Lit(k, "int")), "int")
            out = enriched.repartition("dt", "country", salt, key_space=country_keys(dt, k))
        dirs = tuple((f"country={c}", (dt, c), share) for c, share in COUNTRIES)
        sink = WriteSink(f"{ENRICHED_ROOT}/dt={dt}", ENRICHED_BY_COUNTRY.file_bytes_per_row, partition_dirs=dirs,
                         partition_key=("dt", "country"))
        return out.write_parquet(ENRICHED_ROOT, ["dt", "country"], sink)

    enriched_table = ENRICHED if layout == "dt" else ENRICHED_BY_COUNTRY
    if utm != "campaign":
        enriched_table = ENRICHED_UTM
    if p["geo_udf"]:
        if layout != "dt":
            raise ValueError("write_layout: the geo_city column is only modelled with partitionBy('dt')")
        enriched_table = ENRICHED_GEO

    by_campaign = bool(p["funnel_by_campaign"])

    def funnel(spark: SparkSession):
        e = enriched_rows(spark) if from_df else spark.read(enriched_table, f"{ENRICHED_ROOT}/dt={dt}")
        out = f"{WH}/analytics.db/daily_funnel"
        keys = ("dt", "page_type", "funnel_step", "device", "country") + (("campaign",) if by_campaign else ())
        daily = (e.group_by(*keys)
                 .agg(agg("count", None, "events"), agg("sum", e["revenue"], "revenue"),
                      groups=FUNNEL_CAMPAIGN if by_campaign else FUNNEL))
        return daily.write_parquet(out, ["dt"], WriteSink(f"{out}/dt={dt}", bytes_per_row=31 if by_campaign else 26))

    def activity(spark: SparkSession):
        e = enriched_rows(spark) if from_df else spark.read(enriched_table, f"{ENRICHED_ROOT}/dt={dt}")
        out = f"{WH}/analytics.db/customer_daily_activity"
        per_customer = (e.group_by("dt", "customer_id")
                        .agg(agg("count", None, "events"), agg("sum", e["revenue"], "spend"),
                             agg("min", e["event_ts"], "first_seen"), agg("max", e["event_ts"], "last_seen"),
                             groups=ACTIVE_CUSTOMER))
        return per_customer.write_parquet(out, ["dt"], WriteSink(f"{out}/dt={dt}",
                                                                bytes_per_row=ACTIVITY.file_bytes_per_row))

    def buyers(spark: SparkSession):
        act = spark.read(ACTIVITY, f"{ACTIVITY_ROOT}/dt={dt}")
        return act, act.where(IsNotNull(act["spend"]), selectivity=BUYER_SHARE)

    def crm_collect(spark: SparkSession):
        act, b = buyers(spark)
        return b.select(*(act[c] for c in ACTIVITY_COLS)).to_pandas(
            "crm_buyers", py_ns_per_row=cal.ENGAGEMENT_APPLY_PY_NS + cal.ENGAGEMENT_TIERS_PY_NS,
            result_row_bytes=COLLECT_ROW_BYTES)

    def crm_write(spark: SparkSession):
        scores = spark.create_dataframe("crm_buyers", [(c.name, c.dtype, c.avg_bytes) for c in SCORES.columns],
                                        PICKLED_ROW_BYTES)
        out = f"{SCORES_ROOT}/dt={dt}"
        return scores.write_parquet(out, [], WriteSink(out, SCORES.file_bytes_per_row))

    def crm_native(spark: SparkSession):
        act, b = buyers(spark)
        fmt = _SCORE_FMT.replace("{end}", str(day_end_epoch(dt)))
        points = Template(fmt, (act["events"], act["spend"], act["last_seen"]), "int")
        least = Template("least(10, {0})", (points,), "int")
        score = Template("cast({0} as bigint)", (least,), "bigint")
        tier = Template(_TIER_FMT, (least,), "string", avg_bytes=7.0)
        out = f"{SCORES_ROOT}/dt={dt}"
        return (b.select(act["customer_id"], act["events"], act["spend"], score.alias("score"), tier.alias("tier"),
                         ns=cal.ENGAGEMENT_NATIVE_NS)
                .write_parquet(out, [], WriteSink(out, SCORES.file_bytes_per_row)))

    read_back = 0 if from_df else 1  # release 2.7 drops each aggregate's `e = spark.read...` line
    funnel_what = "page type, funnel step, device, country" + (", campaign" if by_campaign else "")
    activity_line = (78 if p["geo_udf"] else 69 + 2 * read_back) + shift
    crm_what = f"engagement_scores dt={dt}: engagement score and tier per customer with a purchase (CRM-2290)"
    crm: tuple[SqlQuery, ...] = ()
    if p["crm_scores"] == "pandas":
        crm = (SqlQuery(crm_what, crm_collect, action="toPandas", planning_ms=(40, 150), source_line=activity_line + 5,
                        source='pdf = act.where(F.col("spend").isNotNull()).select(*ACTIVITY_COLS).toPandas()'),
               SqlQuery(crm_what, crm_write, think_ms=(3, 25), planning_ms=(12, 30), source_line=activity_line + 9,
                        source='spark.createDataFrame(pdf[SCORE_COLS]).write.mode("overwrite")'
                        '.parquet(f"{WH}/crm.db/engagement_scores/dt={DT}")'))
    elif p["crm_scores"] == "native":
        crm = (SqlQuery(crm_what, crm_native, planning_ms=(60, 200), source_line=activity_line + 18,
                        source='.write.mode("overwrite").parquet(f"{WH}/crm.db/engagement_scores/dt={DT}"))'),)
    return (
        SqlQuery(f"events_enriched dt={dt}: web events + page catalog (broadcast) + customers (sort-merge join)",
                 enrich, think_ms=(2_400, 4_200), source_line=(61 if p["geo_udf"] else 54) + shift,
                 source=WRITE_SOURCE[p["write_layout"]]),
        SqlQuery(f"daily_funnel dt={dt}: events by {funnel_what}", funnel,
                 source_line=(69 if p["geo_udf"] else 61 + read_back) + shift,
                 source='daily.write.mode("overwrite").partitionBy("dt").parquet(f"{WH}/analytics.db/daily_funnel")'),
        SqlQuery(f"customer_daily_activity dt={dt}: events, spend, first and last event per customer", activity,
                 source_line=activity_line,
                 source='per_customer.write.mode("overwrite")'
                 '.partitionBy("dt").parquet(f"{WH}/analytics.db/customer_daily_activity")',
                 unpersist_after=source == "dataframe_cached"),
    ) + crm


def datasets(p: Params) -> dict[str, InputDataset]:
    """One day of events (~1.2 TiB), the customer snapshot (~60 GB, 210 M rows), the page catalog (3 MB).

    The script reads the day's partition directory, so only that directory is described; when it reads the
    table root (`events_read`), the table's partitions: the day first (its files are the same either way),
    the six days before it and what has landed of the next day."""
    dt = p["dt"]
    events = InputDataset(f"{EVENTS.root}/dt={dt}", files=4_300, mean_file_bytes=285 * MiB,
                          file_size_sigma=0.22, bytes_per_row=EVENTS.file_bytes_per_row,
                          keys={"customer_id": CUSTOMER, "page_id": PAGE}, table=EVENTS,
                          hourly_traffic=HOURLY_TRAFFIC)
    if p["events_read"] != "partition_path":
        days = [dt] + [_day(dt, -k) for k in range(EVENTS_RETENTION_DAYS - 1, 0, -1)]
        parts = tuple(TablePartition(d, round(_traffic(d) / _traffic(dt), 3)) for d in days) + (
            TablePartition(_day(dt, 1), round(NEXT_DAY_LANDED * _traffic(_day(dt, 1)) / _traffic(dt), 3)),)
        events = replace(events, path=EVENTS.root, partition_column="dt", partitions=parts, arrival_lag=ARRIVAL_LAG)
    return {
        "events": events,
        "customers": InputDataset(CUSTOMERS.root, files=520, mean_file_bytes=116 * MiB, file_size_sigma=0.12,
                                  bytes_per_row=CUSTOMERS.file_bytes_per_row, keys={"customer_id": CUSTOMER_DIM}),
        "pages": InputDataset(PAGES.root, files=1, mean_file_bytes=3 * MiB, file_size_sigma=0.0,
                              bytes_per_row=PAGES.file_bytes_per_row),
    }


WORKLOAD = Workload(
    name="clickstream_enrichment",
    script="daily_enrichment.py",
    description="Nightly clickstream enrichment: one day of web events joined with the page catalog (broadcast) "
                "and the customer snapshot (sort-merge join), written to events_enriched, then two daily "
                "aggregates of it (daily_funnel, customer_daily_activity).",
    datasets=datasets,
    queries=queries,
    # broadcast_hint: F.broadcast() around the page catalog (in the script since 2026-09-24)
    # geo_udf: the geo_city column from dp-udfs' geoip_city (release 2.4, 2026-11-11); geo_reader: one reader
    # per task (dp-udfs 2.3.1) or one per executor JVM (the fixed UDF, dp-udfs 2.3.2); geo_cache: no lookup cache
    # (default), or dp-udfs 2.4.0's, a static map of every address it looked up ("unbounded")
    # events_read: the day's partition directory (default), or the table root filtered on the event date
    # (DATA-4398, 2026-10-20), optionally pruned on dt first (the fix)
    # customers_current: keep only the current version of each customer (`is_current`, a history's column)
    # write_layout: partitionBy("dt") (default); release 2.6's partitionBy("dt", "country") after
    # repartition("dt", "country") ("dt_country_repartition"), without the repartition ("dt_country"), or with a
    # salt column in the repartition (`salts` values of pmod(hash(event_id), salts): "dt_country_salted")
    # aggregates_from: the aggregates read events_enriched back ("table", default), or run over the `enriched`
    # DataFrame (release 2.7: "dataframe"), cached ("dataframe_cached", the fix)
    # funnel_by_campaign: the funnel also groups by campaign (BI-3150, release 2.7)
    # utm_columns: campaign from a regexp (default), the five UTM parameters from a row Python UDF (release 2.8:
    # "python"), the same as an Arrow-optimized UDF ("python_arrow") or pandas UDFs ("pandas"), or Spark's
    # parse_url / url_decode ("native", the fix)
    # crm_scores: no engagement scores (default), release 2.9's toPandas + pandas apply + createDataFrame
    # ("pandas"), or the score as Spark expressions ("native", the fix)
    params={"dt": "2026-11-02", "broadcast_hint": True, "geo_udf": False, "geo_reader": "per_task",
            "events_read": "partition_path", "customers_current": False, "write_layout": "dt", "salts": 32,
            "aggregates_from": "table", "funnel_by_campaign": False, "utm_columns": "campaign",
            "crm_scores": "none", "geo_cache": "none"},
    dist_resources=lambda p: (_udf_jar(p), GEO_DB) if p["geo_udf"] else (),
)
