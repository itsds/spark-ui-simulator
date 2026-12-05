"""Scenario 15 (skewed output) without the History Server: the cause is the code, release 2.6's
`repartition("dt", "country")` before `partitionBy("dt", "country")` (workload param `write_layout`); the symptoms
(25 write tasks, one per country after AQE's coalescing, the home market's task sorting and writing 23 % of the day
alone, its spill, one file per country, the next query's aggregation losing the files' customer clustering) follow
from it. The plan pieces and the file layout match what real Spark 3.5.9 does (`reference/local/skewed_output.txt`),
the salted repartition is verified as the fix, and more partitions, more memory, maxRecordsPerFile and dropping the
repartition are not fixes. The REST-checked evidence is in `test_scenario15_hs.py`."""

from __future__ import annotations

import collections
import copy
import random
import re
from pathlib import Path

import pytest

from sparksim.apps.daily_enrichment import COUNTRIES, ENRICHED_ROOT, WORKLOAD, country_keys
from sparksim.cost import calibration as cal
from sparksim.engine.runtime import AppRun
from sparksim.model.murmur3 import partition_id
from sparksim.model.workload import WriteSink
from sparksim.scenario import load_raw, load_scenario, scenario_from_dict
from sparksim.sql import nodes as sqln
from sparksim.sql.aqe import AdaptiveExecution
from sparksim.sql.dataframe import PlanContext, PlanIds, SparkSession
from sparksim.sql.explain import explain_formatted
from sparksim.sql.expr import ExprIds
from sparksim.yarnlogs.executor import _partition_values

SCENARIO = "15-skewed-output"
REAL = Path(__file__).resolve().parents[1] / "reference" / "local" / "skewed_output.txt"
DT, DT_GOOD = "2026-12-01", "2026-11-30"
NAME = re.compile(r"part-(\d{5})-([0-9a-f-]{36})\.c(\d{3})\.snappy\.parquet")


@pytest.fixture(scope="module")
def sc():
    return load_scenario(SCENARIO)


@pytest.fixture(scope="module")
def incident(sc):
    return AppRun(sc.spec("incident")).run()


@pytest.fixture(scope="module")
def last_good(sc):
    return AppRun(sc.spec("last_good")).run()


def variant(params: dict | None = None, conf: dict | None = None, faults=None) -> AppRun:
    raw = copy.deepcopy(load_raw(SCENARIO))
    raw["runs"]["incident"]["params"].update(params or {})
    raw["job"]["conf"].update(conf or {})
    if faults is not None:
        raw["runs"]["incident"]["faults"] = faults
    return AppRun(scenario_from_dict(raw).spec("incident")).run()


def minutes(run) -> float:
    return (run.app_end - run.t0) / 60_000


def write_stage(run):
    """The stage that writes events_enriched (query 0's result stage)."""
    st = next(s for _, s in sorted(run.stages.items())
              if s.tasks and isinstance(s.spec.sink, WriteSink) and "events_enriched" in s.spec.sink.path)
    return st


def files_of(run) -> list[tuple[str, int, int, int]]:
    """(directory, counter, bytes, rows) of every file the write wrote (one per task without partition dirs)."""
    out = []
    for t in write_stage(run).tasks:
        if t.result.output_files:
            out.extend(t.result.output_files)
        elif t.result.output_file:
            out.append(("", 0, *t.result.output_file))
    return out


def day_dirs(run, dt: str) -> dict[str, list]:
    root = f"{ENRICHED_ROOT}/dt={dt}"
    return {d[len(root) + 1:]: run.hdfs.listdir(d) for d in run.hdfs.partition_dirs(root)}


def _initial_plan(sc, role: str, params: dict | None = None) -> str:
    inputs = {d.path: d for d in sc.spec(role).inputs}
    p = WORKLOAD.resolve({**sc.model.runs[role].params, **(params or {})})
    data = {k: inputs[v.path] for k, v in WORKLOAD.datasets(p).items()}
    spark = SparkSession(ExprIds(0), {"spark.sql.shuffle.partitions": "2400"})
    logical = WORKLOAD.queries(p, data)[0].build(spark)
    stats = {d.path: 1e12 for d in data.values()} | {data["pages"].path: 3e6}
    ctx = PlanContext(spark, PlanIds(random.Random(0)), dataset_stats=stats)
    return explain_formatted(AdaptiveExecution(logical, ctx, lambda st: None, name_prefix="e0.").root)


# ------------------------------------------------------------------ the cause


def test_the_cause_is_the_code(sc):
    good, bad = sc.spec("last_good"), sc.spec("incident")
    assert good.conf == bad.conf and good.sizing == bad.sizing and good.cluster == bad.cluster
    assert sc.model.runs["incident"].params == {"dt": DT, "write_layout": "dt_country_repartition"}
    assert not sc.model.runs["incident"].faults
    assert not bad.executor_kills and not bad.preemptions and bad.native_memory_per_task == 0
    assert len(COUNTRIES) == 25 and dict(COUNTRIES)["DE"] == 0.232


@pytest.mark.parametrize("params,match", [({"write_layout": "by_country"}, "write_layout"),
                                          ({"write_layout": "dt_country", "geo_udf": True}, "geo_city")])
def test_the_write_layout_is_checked(params, match):
    raw = copy.deepcopy(load_raw(SCENARIO))
    raw["runs"]["incident"]["params"].update(params)
    with pytest.raises(ValueError, match=match):
        AppRun(scenario_from_dict(raw).spec("incident"))


# ------------------------------------------------------------------ plans and layout against real Spark 3.5.9


def test_the_local_reference_shows_this():
    real = REAL.read_text()
    blocks = dict(re.findall(r"\n=== ([A-H])\. [^\n]*\n(.*?)(?=\n=== |\Z)", real, re.S))
    # B: partitionBy without a repartition writes a file per task per country
    assert "number of written files = 9590" in blocks["B"] and "number of dynamic part = 200" in blocks["B"]
    assert "Sort [codegen id : 5]: [dt ASC NULLS FIRST, country ASC NULLS FIRST], false, 0" in blocks["B"]
    # C: the release's code; D: maxRecordsPerFile splits the same task's files
    for k in ("C", "D"):
        assert "Exchange: hashpartitioning(dt, country, 48), REPARTITION_BY_COL" in blocks[k]
        assert "AQEShuffleRead: coalesced" in blocks[k]
        assert "max 381346 (19.1% of 2000000)" in blocks[k]
    assert "number of written files = 200" in blocks["C"] and "country=DE: 1 files" in blocks["C"]
    assert "country=DE: 10 files" in blocks["D"] and "counters ['.c000', '.c001'," in blocks["D"]
    # E: an explicit number is not coalesced
    assert "REPARTITION_BY_NUM" in blocks["E"] and "AQEShuffleRead" not in blocks["E"]
    assert "write stage 48: 192 tasks, 123 wrote rows" in blocks["E"]
    # F: the rebalance hint (SQL); G: the salt
    assert "REBALANCE_PARTITIONS_BY_COL" in blocks["F"] and "AQEShuffleRead: coalesced and skewed" in blocks["F"]
    assert "hashpartitioning(dt, country, pmod(hash(event_id, 42), 8), 48), REPARTITION_BY_COL" in blocks["G"]
    assert "max 99157 (5.0% of 2000000)" in blocks["G"]
    # file names of a partitioned write: `.c000`; the per-file cost the model charges
    assert re.search(r"country=DE/part-00019-[0-9a-f-]{36}\.c000\.snappy\.parquet", blocks["C"])
    a = int(re.search(r"executor run time (\d+) ms", blocks["A"]).group(1))
    b = int(re.search(r"executor run time (\d+) ms", blocks["B"]).group(1))
    assert (b - a) / (9590 - 48) == pytest.approx(cal.PARQUET_WRITER_OPEN_NS / 1e6, rel=0.1)
    # H: 200 directories are listed by a Spark job (> parallelPartitionDiscovery.threshold, 32); 25 are not
    assert "listing job" in blocks["H"] and "'Listing leaf files and directories for 200 paths:'" in blocks["H"]


def test_the_plan(sc):
    plan = _initial_plan(sc, "incident")
    assert re.search(r"Arguments: hashpartitioning\(dt#\d+, country#\d+, 2400\), REPARTITION_BY_COL, \[plan_id=\d+\]",
                     plan)
    assert re.search(r"Arguments: \[dt#\d+ ASC NULLS FIRST, country#\d+ ASC NULLS FIRST\], false, 0", plan)
    assert '[__partition_columns=["dt","country"], path=' in plan
    good = _initial_plan(sc, "last_good")
    assert "REPARTITION_BY_COL" not in good and '[__partition_columns=["dt"], path=' in good
    salted = _initial_plan(sc, "incident", {"write_layout": "dt_country_salted"})
    assert re.search(r"hashpartitioning\(dt#\d+, country#\d+, pmod\(hash\(event_id#\d+L, 42\), 32\), 2400\), "
                     r"REPARTITION_BY_COL", salted)


def test_an_explicit_number_of_partitions_is_not_coalesced():
    """repartition(n, cols): REPARTITION_BY_NUM, which CoalesceShufflePartitions doesn't support."""
    spark = SparkSession(ExprIds(0), {"spark.sql.shuffle.partitions": "2400"})
    from sparksim.apps.daily_enrichment import ENRICHED_BY_COUNTRY
    df = spark.read(ENRICHED_BY_COUNTRY, f"{ENRICHED_ROOT}/dt={DT}")
    w = df.repartition("dt", "country", key_space=country_keys(DT), num_partitions=192).write_parquet(
        f"{ENRICHED_ROOT}2", ["dt"], WriteSink(f"{ENRICHED_ROOT}2/dt={DT}", 30.0))
    ctx = PlanContext(spark, PlanIds(random.Random(0)))
    aqe = AdaptiveExecution(w, ctx, lambda stages: [(0, 96), (96, 192)], name_prefix="e0.")
    (ex,) = [n for n in aqe.root.current.walk() if isinstance(n, sqln.ShuffleExchange)]
    assert ex.num_partitions == 192 and ex.arg_string().startswith("hashpartitioning(dt#")
    assert ", REPARTITION_BY_NUM, [plan_id=" in ex.arg_string()
    (stage,) = aqe.create_stages()
    stage.stats = (1, 1)
    aqe.replan()
    aqe.create_stages()
    final = aqe.finalize()
    assert not [n for n in final.walk() if isinstance(n, sqln.AQEShuffleRead)]


def test_partition_values_in_the_reader_lines():
    """GenericInternalRow.toString: the date as days since the epoch, a string as itself."""
    assert _partition_values(f"{ENRICHED_ROOT}/dt=2026-12-01/country=DE/part-00018-x.c000.snappy.parquet") \
        == "[20788,DE]"
    assert _partition_values("hdfs://nn:8020/warehouse/web.db/events/dt=2026-11-23/part-1.c000.snappy.parquet") \
        == "[20780]"
    assert _partition_values("hdfs://nn:8020/warehouse/crm.db/customers_snapshot/part-1-x-c000.snappy.parquet") \
        == "[empty row]"


# ------------------------------------------------------------------ the symptoms


def test_one_task_per_country(incident):
    """25 values hash into 25 of the 2,400 reducers; AQE's coalescing leaves one (single-reducer) spec each: 25
    tasks, each writing one country's file, the home market's task 23 % of the day."""
    st = write_stage(incident)
    assert st.num_tasks == 25
    n = incident.exchanges[st.plans[0].reads[0][0]].num_partitions
    hashed = sorted(partition_id((DT, c), ("date", "string"), n) for c, _ in COUNTRIES)
    assert len(set(hashed)) == 25
    assert [p.reads[0][1:] for p in st.plans] == [(h, h + 1) for h in hashed]
    total = sum(t.result.sink_rows for t in st.tasks)
    for t in st.tasks:
        (f,) = t.result.output_files
        share = dict(COUNTRIES)[f[0].removeprefix("country=")]
        assert t.result.sink_rows / total == pytest.approx(share, rel=0.01)
    de = max(st.tasks, key=lambda t: t.result.sink_rows)
    assert de.result.output_files[0][0] == "country=DE" and (de.finish - de.launch) / 60_000 > 75
    assert de.result.metrics.disk_bytes_spilled > 90 * 2**30


def test_the_files(incident, last_good):
    dirs = day_dirs(incident, DT)
    assert sorted(dirs) == sorted(f"country={c}" for c, _ in COUNTRIES)
    assert all(len(fs) == 1 and NAME.fullmatch(fs[0].name).group(3) == "000" for fs in dirs.values())
    assert len({NAME.fullmatch(fs[0].name).group(2) for fs in dirs.values()}) == 1  # one write job
    good = last_good.hdfs.listdir(f"{ENRICHED_ROOT}/dt={DT_GOOD}")
    assert len(good) == 2400 and not day_dirs(last_good, DT_GOOD)
    assert all(NAME.fullmatch(f.name) for f in good)


def test_the_runtime(incident, last_good):
    assert 5.2 < minutes(last_good) < 5.7 and 80 < minutes(incident) < 95
    # the events scan is the same; the join stage now shuffles its output instead of writing it
    a, b = incident.stages[2], last_good.stages[2]
    assert 0.95 < (a.completed - a.submitted) / (b.completed - b.submitted) < 1.1


def test_the_next_query_loses_the_customer_clustering(incident, last_good):
    """customer_daily_activity's partial aggregation: files written from a customer_id shuffle hold whole customers;
    files written per country mix every customer of the country, so the partial aggregate hardly reduces."""
    def partial_rows(run) -> int:  # the last scan with a partial aggregate: query 2's
        st = [s for _, s in sorted(run.stages.items()) if s.tasks and any(o.kind == "partial_agg" for o in s.spec.ops)
              and s.stage_id > write_stage(run).stage_id][-1]
        return sum(t.result.metrics.shuffle_write.records_written for t in st.tasks)

    assert partial_rows(last_good) == pytest.approx(61e6, rel=0.01)
    assert partial_rows(incident) / partial_rows(last_good) > 50


# ------------------------------------------------------------------ the fix, and the non-fixes


def test_a_salted_repartition_spreads_every_country(last_good):
    run = variant({"write_layout": "dt_country_salted", "salts": 32})
    files = files_of(run)
    per_dir = collections.Counter(d for d, _, _, _ in files)
    assert len(files) == pytest.approx(796, abs=10) and set(per_dir) == {f"country={c}" for c, _ in COUNTRIES}
    assert max(per_dir.values()) <= 32
    st = write_stage(run)
    assert max(t.finish - t.launch for t in st.tasks) < 4 * 60_000
    assert minutes(run) == pytest.approx(10.6, abs=0.3)


def test_dropping_the_repartition_writes_60000_files():
    """partitionBy alone: every write task holds every country (the rows come from the join's customer_id
    shuffle), so 2,400 x 25 files; the driver commits them one by one for minutes."""
    run = variant({"write_layout": "dt_country"})
    files = files_of(run)
    assert len(files) == 60_000
    assert minutes(run) == pytest.approx(12.5, abs=0.4)
    assert len(files) * cal.JOB_COMMIT_MS_PER_FILE / 60_000 == pytest.approx(5.5)


@pytest.mark.parametrize("kw,lo,hi", [
    ({"conf": {"spark.sql.shuffle.partitions": 4800}}, 80, 95),
    ({"conf": {"spark.sql.files.maxRecordsPerFile": 50_000_000}}, 85, 98),
    ({"faults": [{"type": "config", "set": {"spark.executor.memory": "24g"}}]}, 80, 95),
])
def test_more_partitions_memory_or_smaller_files_are_not_fixes(kw, lo, hi):
    run = variant(**kw)
    de = max(write_stage(run).tasks, key=lambda t: t.result.sink_rows)
    assert de.result.sink_rows / sum(t.result.sink_rows for t in write_stage(run).tasks) == pytest.approx(0.232,
                                                                                                          rel=0.01)
    assert lo < minutes(run) < hi
    if "spark.sql.files.maxRecordsPerFile" in kw.get("conf", {}):
        assert [c for _, c, _, _ in de.result.output_files] == list(range(19))  # .c000 ... .c018, one task
