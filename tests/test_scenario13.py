"""Scenario 13 (missing cache) without the History Server: the cause is the code, release 2.7 computing the two
daily aggregates from the `enriched` DataFrame instead of reading `events_enriched` back (workload param
`aggregates_from`), plus BI-3150's campaign column (`funnel_by_campaign`). The symptoms follow from it: every action
plans the DataFrame's query again, so the raw events are scanned, enriched and joined three times; the activity
aggregate needs no exchange of its own (the join's `hashpartitioning(customer_id)` satisfies it) and writes as
many files as AQE leaves the join's partitions. What real Spark 3.5.9 does without and with `cache()` is in
`reference/local/cache_reuse.txt`; the cached plan the simulator prints matches it line for line. Reading the table
back is verified as the fix, `cache()` as a slower one that needs more executor memory (at 16g the cache doesn't
fit in the storage regions, which the simulator refuses rather than model eviction). The REST-checked evidence is
in `test_scenario13_hs.py`."""

from __future__ import annotations

import copy
import json
import re
from pathlib import Path

import pytest

from sparksim.cost import calibration as cal
from sparksim.engine.emit import build_events
from sparksim.engine.runtime import AppRun
from sparksim.eventlog import write_event_log
from sparksim.model.workload import CacheSink, CacheSource, ScanSource, WriteSink
from sparksim.scenario import load_raw, load_scenario, scenario_from_dict

SCENARIO = "13-missing-cache"
REAL = Path(__file__).resolve().parents[1] / "reference" / "local" / "cache_reuse.txt"
DT, DT_GOOD = "2026-12-04", "2026-12-03"


@pytest.fixture(scope="module")
def sc():
    return load_scenario(SCENARIO)


@pytest.fixture(scope="module")
def incident(sc):
    return AppRun(sc.spec("incident")).run()


@pytest.fixture(scope="module")
def last_good(sc):
    return AppRun(sc.spec("last_good")).run()


def variant(params: dict | None = None, memory: str | None = None) -> AppRun:
    raw = copy.deepcopy(load_raw(SCENARIO))
    raw["runs"]["incident"]["params"].update(params or {})
    if memory:
        raw["job"]["executors"]["memory"] = memory
    return AppRun(scenario_from_dict(raw).spec("incident"))


@pytest.fixture(scope="module")
def read_back():
    """The fix: the aggregates read events_enriched back (release 2.6.1), with BI-3150's campaign column."""
    return variant({"aggregates_from": "table"}).run()


@pytest.fixture(scope="module")
def cached():
    """`enriched.cache()` before the write, `unpersist()` after the last aggregate, on 24g executors."""
    return variant({"aggregates_from": "dataframe_cached"}, memory="24g").run()


def minutes(run) -> float:
    return (run.app_end - run.t0) / 60_000


def query_seconds(run) -> list[float]:
    return [round((q.end - q.start) / 1000, 1) for q in run.queries]


def ran(run, query: int) -> list:
    return [s for _, s in sorted(run.stages.items()) if s.query == query and s.tasks]


def events_scans(run, query: int) -> list:
    """The stages of a query that scan the day's raw events."""
    return [s for s in ran(run, query) if any(isinstance(src, ScanSource) and "/web.db/events/dt=" in
                                              src.dataset.path for src in s.spec.sources)]


def metric_rows(run, query: int, op: str) -> int:
    """Rows out of one operator kind (summed over the query's tasks), from the task traces."""
    return sum(t.rows_out for s in ran(run, query) for task in s.tasks for t in task.result.trace if t.kind == op)


def events_of(run, tmp_path: Path, name: str) -> list[dict]:
    path = tmp_path / name
    write_event_log(path, build_events(run))
    return [json.loads(line) for line in path.read_text().splitlines()]


# ------------------------------------------------------------------ the cause


def test_the_cause_is_the_code(sc):
    good, bad = sc.spec("last_good"), sc.spec("incident")
    assert good.conf == bad.conf and good.sizing == bad.sizing and good.cluster == bad.cluster
    assert sc.model.runs["incident"].params == {"dt": DT, "aggregates_from": "dataframe",
                                                "funnel_by_campaign": True}
    assert sc.model.runs["last_good"].params == {"dt": DT_GOOD}
    assert not sc.model.runs["incident"].faults
    assert not bad.executor_kills and not bad.preemptions and bad.native_memory_per_task == 0


@pytest.mark.parametrize("params,match", [({"aggregates_from": "memory"}, "aggregates_from"),
                                          ({"write_layout": "dt_country"}, "aggregates_from"),
                                          ({"geo_udf": True}, "aggregates_from")])
def test_the_params_are_checked(params, match):
    with pytest.raises(ValueError, match=match):
        variant(params)


# ------------------------------------------------------------------ real Spark 3.5.9 (local)


def test_the_local_reference_shows_this():
    real = REAL.read_text()
    execs = dict(re.findall(r"\n=== execution \d+: ([A-D]\d[^(\n]*?)  \(\d+ AQE updates\)\n(.*?)(?=\n=== )", real,
                            re.S))
    # A: no cache - the write and both aggregates each scan the 6,000,000 raw events again
    for k in ("A2: write events_enriched", "A3: daily_funnel", "A4: customer_daily_activity"):
        assert "input " in execs[k] and re.search(r"ran 4 tasks: input [\d,]+ B / 6,000,000 records", execs[k]), k
    # the activity aggregate runs in the join's stage: it reads the join's two shuffles and writes none
    assert re.search(r"stage 37 \(24 tasks, parents \[35, 36\]\) ran 24 tasks: input 0 B / 0 records, shuffle read "
                     r"[\d,]+ B, shuffle write 0 B", execs["A4: customer_daily_activity"])
    # B: cache - only the first action (B1) scans the events; the others read the cache (no Parquet input)
    assert "6,000,000 records" in execs["B1: count"]
    for k in ("B2: write events_enriched", "B3: daily_funnel", "B4: customer_daily_activity"):
        assert "6,000,000 records" not in execs[k] and "skipped" in execs[k], k
    # what the cache costs and holds: the calibration
    d = re.search(r"building the cache: D1 - D3 = (\d+) ns per row; reading every column back: D2 = (\d+) ns", real)
    assert int(d.group(1)) / 16 == pytest.approx(cal.CACHE_BUILD_NS_PER_VALUE, rel=0.01)
    assert int(d.group(2)) / 16 == pytest.approx(cal.CACHE_READ_NS_PER_VALUE, rel=0.01)
    assert "spark.sql.inMemoryColumnarStorage.batchSize = 10000" in real and cal.CACHE_BATCH_ROWS == 10_000
    assert "StorageLevel(disk, memory, deserialized, 1 replicas)" in real


# ------------------------------------------------------------------ the symptoms


def test_every_action_runs_the_enrichment_again(incident, last_good):
    """The incident's three queries each scan the day's events (all 4,300 files, 5,233 splits) and run the
    broadcast join and the sort-merge join; the last good run scans them once."""
    assert [len(events_scans(last_good, q)) for q in range(3)] == [1, 0, 0]
    assert [len(events_scans(incident, q)) for q in range(3)] == [1, 1, 1]
    scans = [events_scans(incident, q)[0] for q in range(3)]
    assert {s.num_tasks for s in scans} == {5233}
    rows = [sum(t.result.metrics.input.records_read for t in s.tasks) for s in scans]
    assert len(set(rows)) == 1 and rows[0] == 4_448_500_187
    # column pruning: each query reads only the columns it needs (the funnel needs page_url, for the campaign)
    gib = [sum(t.result.metrics.input.bytes_read for t in s.tasks) / 2 ** 30 for s in scans]
    assert gib[0] > gib[1] > 4 * gib[2] and gib[1] == pytest.approx(445.6, abs=0.1)
    # the scans and the broadcast join are data: the same rows in every query
    assert len({metric_rows(incident, q, "bhj") for q in range(3)}) == 1
    # the sort-merge join's rows are within a few rows of each other: the reduce partitions are drawn per map task
    # (ADR-058); real Spark would give the same count three times
    smj = [metric_rows(incident, q, "smj") for q in range(3)]
    assert max(smj) - min(smj) < 100


def test_it_takes_twice_as_long(incident, last_good):
    assert minutes(last_good) == pytest.approx(5.6, abs=0.1)
    assert minutes(incident) == pytest.approx(11.2, abs=0.1)
    good, bad = query_seconds(last_good), query_seconds(incident)
    assert bad[0] == pytest.approx(good[0], rel=0.02)  # the enrichment itself didn't change
    assert good[1] < 15 and good[2] < 25
    assert 250 < bad[1] < 270 and 105 < bad[2] < 120


def test_no_cache_anywhere(incident, last_good):
    for run in (incident, last_good):
        assert not run.caches and not run.storage_used
        assert not any(isinstance(s.spec.sink, CacheSink) or any(isinstance(src, CacheSource)
                                                                 for src in s.spec.sources)
                       for s in run.stages.values() if s.spec is not None)


def test_the_activity_needs_no_exchange_of_its_own(incident, last_good):
    """customer_daily_activity groups by (dt, customer_id) over the join's hashpartitioning(customer_id): the
    aggregation runs in the join's stage, and writes one file per partition AQE leaves (pairs of 2,400: 1,200)."""
    (good_write,) = [s for s in ran(last_good, 2) if isinstance(s.spec.sink, WriteSink)]
    (bad_write,) = [s for s in ran(incident, 2) if isinstance(s.spec.sink, WriteSink)]
    assert good_write.num_tasks == 166 and bad_write.num_tasks == 1200
    kinds = [op.kind for op in bad_write.spec.ops]
    assert kinds[:3] == ["smj", "partial_agg", "final_agg"] or kinds.index("smj") < kinds.index("partial_agg")
    assert len(bad_write.spec.sources) == 2  # the join's two shuffles, no third
    # the funnel's 1.38 M groups: 2,400 reduce partitions of ~50 MB, none coalesced, 2,400 tiny files
    (funnel_write,) = [s for s in ran(incident, 1) if isinstance(s.spec.sink, WriteSink)]
    assert funnel_write.num_tasks == 2400


# ------------------------------------------------------------------ the fixes


def test_reading_the_table_back_is_the_fix(read_back, incident):
    """Release 2.6.1's read-back with the campaign column: the funnel takes ~30 s instead of 4.4 min."""
    assert minutes(read_back) == pytest.approx(5.9, abs=0.1)
    assert [len(events_scans(read_back, q)) for q in range(3)] == [1, 0, 0]
    secs = query_seconds(read_back)
    assert secs[1] == pytest.approx(32, abs=1.5) and secs[2] == pytest.approx(21, abs=1.5)
    assert minutes(read_back) < minutes(incident) * 0.55
    # the columns each aggregate reads from events_enriched, and the files they write
    (funnel_scan,) = [s for s in ran(read_back, 1) if any(isinstance(x, ScanSource) for x in s.spec.sources)]
    (activity_scan,) = [s for s in ran(read_back, 2) if any(isinstance(x, ScanSource) for x in s.spec.sources)]
    assert funnel_scan.num_tasks == 600
    assert sum(t.result.metrics.input.bytes_read for t in funnel_scan.tasks) / 2 ** 30 == pytest.approx(15.7, abs=0.1)
    assert sum(t.result.metrics.input.bytes_read for t in activity_scan.tasks) / 2 ** 30 == pytest.approx(55.5,
                                                                                                         abs=0.1)
    writes = [next(s for s in ran(read_back, q) if isinstance(s.spec.sink, WriteSink)).num_tasks for q in (1, 2)]
    assert writes == [800, 166]


def test_the_campaign_column_alone_is_not_it():
    """Recomputing without the campaign column still takes 9.2 min: the column costs ~20 s when read back."""
    run = variant({"funnel_by_campaign": False}).run()
    assert minutes(run) == pytest.approx(9.2, abs=0.1)
    assert query_seconds(run)[1] == pytest.approx(137, abs=3)
    (scan,) = events_scans(run, 1)  # no page_url without the campaign
    assert sum(t.result.metrics.input.bytes_read for t in scan.tasks) / 2 ** 30 == pytest.approx(39.7, abs=0.1)


def test_cache_works_with_more_memory_and_costs_more_than_reading_back(cached, read_back, incident, tmp_path):
    assert minutes(cached) == pytest.approx(8.4, abs=0.1)
    assert minutes(read_back) < minutes(cached)
    secs = query_seconds(cached)
    assert secs[0] == pytest.approx(416, abs=5) and secs[1] == pytest.approx(58, abs=2)
    assert secs[2] == pytest.approx(19, abs=2)
    (rel,) = cached.caches
    assert rel.built and rel.dropped and rel.num_partitions == 2400
    # the build: one job of 2,400 ResultTasks over the persisted RDD, slower than the write stage it replaces
    (build,) = [s for s in cached.stages.values() if s.tasks and isinstance(s.spec.sink, CacheSink)]
    write_stage = next(s for s in ran(cached, 0) if isinstance(s.spec.sink, WriteSink))
    assert build.num_tasks == 2400 and build.query == 0
    assert (build.completed - build.submitted) / 1000 == pytest.approx(146.9, abs=2)  # 2.4 min
    assert (write_stage.completed - write_stage.submitted) / 1000 == pytest.approx(30.6, abs=1)  # from the cache
    incident_write = next(s for s in ran(incident, 0) if isinstance(s.spec.sink, WriteSink))
    assert (incident_write.completed - incident_write.submitted) / 1000 == pytest.approx(43.9, abs=1)
    # every read of the cache: PROCESS_LOCAL, one input record per CachedBatch, no events scan after query 0
    reads = [s for s in cached.stages.values() if s.tasks and any(isinstance(x, CacheSource) for x in s.spec.sources)]
    assert len(reads) == 3 and {s.query for s in reads} == {0, 1, 2}
    funnel_read = next(s for s in reads if s.query == 1)
    assert (funnel_read.completed - funnel_read.submitted) / 1000 == pytest.approx(34.8, abs=1)
    assert {t.locality for s in reads for t in s.tasks} == {"PROCESS_LOCAL"}
    batches = [sum(t.result.metrics.input.records_read for t in s.tasks) for s in reads]
    assert len(set(batches)) == 1 and batches[0] == sum(b.batches for b in rel.blocks.values())
    assert [len(events_scans(cached, q)) for q in range(3)] == [1, 0, 0]
    # its blocks fit in the storage regions of 24g executors, ~215 GiB in all
    assert sum(b.bytes for b in rel.blocks.values()) / 2 ** 30 == pytest.approx(214.9, abs=0.1)
    # the event log: the plan reads it through TableCacheQueryStage; unpersist after the last action
    ev = events_of(cached, tmp_path, "cached")
    names = [e["Event"] for e in ev]
    assert names.count("SparkListenerUnpersistRDD") == 1
    last_end = max(i for i, n in enumerate(names) if n.endswith("SQLExecutionEnd"))
    assert names.index("SparkListenerUnpersistRDD") > last_end
    plans = [e["physicalPlanDescription"] for e in ev if e["Event"].endswith("SQLAdaptiveExecutionUpdate")]
    assert any("TableCacheQueryStage" in p and "InMemoryRelation" in p for p in plans)


def test_the_cached_plan_matches_real_spark(cached, tmp_path):
    """The write from the cache, its final plan's tree: the same lines as real Spark 3.5.9's (operator ids and
    statistics aside)."""
    ev = events_of(cached, tmp_path, "cached-plan")
    final = [e for e in ev if e["Event"].endswith("SQLAdaptiveExecutionUpdate") and e["executionId"] == 0][-1]
    ours = final["physicalPlanDescription"].split("\n\n")[0]
    real = REAL.read_text().split("=== plan of execution 8 (B2: write events_enriched)\n")[1]
    real = re.split(r"\n\s*\(\d+\) ", real)[0].rstrip("\n")  # the tree, up to the first operator's block

    def norm(t: str) -> list[str]:
        return re.sub(r"Statistics\([^)]*\)", "Statistics(…)", re.sub(r"\(\d+\)", "(n)", t)).splitlines()

    assert norm(ours) == norm(real)


def test_at_16g_the_cache_does_not_fit():
    """214.9 GiB of CachedBatches over 40 executors is more than a 16g executor's storage region (4.7 GiB):
    Spark would push blocks to disk or have execution memory evict them; the simulator refuses to guess."""
    with pytest.raises(NotImplementedError, match=r"more than its storage region \(5,059,588,915\)"):
        variant({"aggregates_from": "dataframe_cached"}).run()
    assert 40 * 5_059_588_915 / 2 ** 30 == pytest.approx(188.5, abs=0.05)
