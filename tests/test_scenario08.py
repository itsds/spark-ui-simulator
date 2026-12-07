"""Scenario 08 (GC pressure) without the History Server: the only cause is dp-udfs 2.4.0, whose geo UDF keeps every
IP address it looked up in a static, never-evicted map of its executor JVM. The symptoms follow from it (the map
grows through the events scan to 13-14 GiB of each 16 GiB heap, G1 runs out of room for eden, evacuation failures
and full compactions, every executor red, the join's sorts spill on page allocations that fail although Spark's
memory manager sees plenty of room), the night before was fine, and the fixes the solution recommends, and the
ones it rejects, are verified here. The REST-checked evidence is in `test_scenario08_hs.py`."""

from __future__ import annotations

import copy
import re
import statistics

import pytest

from sparksim.engine.runtime import run_attempts
from sparksim.scenario import load_raw, load_scenario, scenario_from_dict
from sparksim.yarnlogs import executor_stderr, gclog

SCENARIO = "08-gc-pressure"
GiB = 1024 ** 3


@pytest.fixture(scope="module")
def sc():
    return load_scenario(SCENARIO)


@pytest.fixture(scope="module")
def good(sc):
    (run,) = run_attempts(sc.spec("last_good"))
    return run


@pytest.fixture(scope="module")
def bad(sc):
    (run,) = run_attempts(sc.spec("incident"))
    return run


def variant(params=None, executors=None, conf=None, data=None):
    raw = copy.deepcopy(load_raw(SCENARIO))
    raw["runs"]["incident"]["params"].update(params or {})
    if data:
        raw["runs"]["incident"]["data"] = data
    raw["job"]["executors"].update(executors or {})
    raw["job"]["conf"].update(conf or {})
    (run,) = run_attempts(scenario_from_dict(raw).spec("incident"))
    return run


def minutes(run) -> float:
    return round((run.app_end - run.t0) / 60000, 1)


def tasks(run, sid=None):
    return [t for s, st in run.stages.items() if sid is None or s == sid for t in st.tasks]


def gc_share(run, sid=None) -> float:
    ts = tasks(run, sid)
    return sum(t.result.metrics.jvm_gc_time for t in ts) / sum(t.result.metrics.executor_run_time for t in ts)


def red(run) -> int:
    """Executors the Executors tab shades red: GC Time over 10 % of their Task Time."""
    by: dict[int, list[int]] = {}
    for t in tasks(run):
        d = by.setdefault(t.executor.id, [0, 0])
        d[0] += t.finish - t.launch
        d[1] += t.result.metrics.jvm_gc_time
    return sum(1 for d, g in by.values() if g > 0.1 * d)


def spilled(run, sid: int) -> float:
    return sum(t.result.metrics.memory_bytes_spilled for t in tasks(run, sid)) / GiB


def test_the_cause_is_the_udf_release(sc):
    good, bad = sc.spec("last_good"), sc.spec("incident")
    assert good.sizing == bad.sizing and good.cluster == bad.cluster
    assert good.sizing.overhead_mb == 4096 and good.sizing.memory_mb == 16 * 1024  # Scenario 03's fix
    diff = [(k, dict(good.conf).get(k), v) for k, v in bad.conf if dict(good.conf).get(k) != v]
    assert diff == [("spark.yarn.dist.jars", "hdfs://nn1.hadoop.prod.internal:8020/shared/udf/dp-udfs-2.3.2.jar",
                     "hdfs://nn1.hadoop.prod.internal:8020/shared/udf/dp-udfs-2.4.0.jar")]
    assert dict(bad.conf)["spark.executor.extraJavaOptions"] == "-verbose:gc"
    runs = load_raw(SCENARIO)["runs"]
    lg, inc = runs["last_good"]["params"], runs["incident"]["params"]
    assert {k: v for k, v in inc.items() if lg.get(k) != v} == {"dt": "2026-11-18", "geo_cache": "unbounded"}


def test_last_good_run_is_healthy(good):
    assert good.final_status == "SUCCEEDED" and minutes(good) == 7.2
    assert 0.015 < gc_share(good) < 0.025 and red(good) == 0
    assert not any(t.result.gc_full_ms or t.result.page_failures or t.result.metrics.memory_bytes_spilled
                   for t in tasks(good))
    assert all(good.retained_heap(ex.id, good.app_end) == (0.0, 0.0) for ex in good.executors)


def test_the_map_fills_every_heap(bad):
    """The scan's rows put each executor's distinct addresses into its map: 13-14 GiB of the 16 GiB heap by the
    time the join starts, and it stays until the executor exits."""
    start5 = min(t.launch for t in tasks(bad, 5))
    heap = sorted(bad.retained_heap(ex.id, start5)[0] / GiB for ex in bad.executors)
    assert 13.0 < heap[0] < heap[-1] < 14.5
    assert all(bad.retained_heap(ex.id, bad.app_end)[0] >= bad.retained_heap(ex.id, start5)[0]
               for ex in bad.executors)
    objects = statistics.median(bad.retained_heap(ex.id, start5)[1] for ex in bad.executors)
    assert 4.5e8 < objects < 5.2e8  # ~50 M entries of 10 objects


def test_incident_is_slow_red_and_spills_but_nothing_fails(bad, good):
    assert bad.final_status == "SUCCEEDED" and minutes(bad) == 10.4
    assert not any(t.failure or t.killed for t in tasks(bad))
    assert len(bad.executors) == 40 and all(ex.exit_at is None for ex in bad.executors)
    assert red(bad) == 40 and 0.18 < gc_share(bad) < 0.20
    # the join + write: a third of its time in GC, and it spills although its tasks held less execution memory
    assert gc_share(bad, 5) > 0.35 and gc_share(good, 5) < 0.03
    assert spilled(bad, 5) > 1200 and spilled(good, 5) == 0
    assert sum(t.result.page_failures for t in tasks(bad, 5)) > 2000
    peak = statistics.median(t.result.exec_memory for t in tasks(bad, 5))
    assert peak < statistics.median(t.result.exec_memory for t in tasks(good, 5))
    # the scan itself got faster: the map's hits skip the database lookups
    assert statistics.median(t.finish - t.launch for t in tasks(bad, 2)) < \
        statistics.median(t.finish - t.launch for t in tasks(good, 2))


def test_logs(bad, good):
    """`-verbose:gc` puts each executor's G1 log in its stdout: full compactions that free almost nothing in the
    incident, young pauses only the night before. Its stderr has the UDF's start-up line and the page
    allocations Spark's TaskMemoryManager caught."""
    ex = bad.executors[0]
    log = gclog.executor_gc_log(bad, ex)
    full = re.findall(r"Pause Full \(G1 Compaction Pause\) (\d+)M->(\d+)M\(16384M\)", log)
    assert log.startswith("[0.0") and "Using G1" in log and "To-space exhausted" in log
    assert len(full) >= 10 and all(int(after) > 15_000 for _, after in full)
    quiet = gclog.executor_gc_log(good, good.executors[0])
    assert "Pause Full" not in quiet and "To-space exhausted" not in quiet and "Pause Young" in quiet
    stderr = executor_stderr(bad, ex, [])
    assert "in MEMORY_MAPPED mode, lookup cache enabled" in stderr
    assert "WARN TaskMemoryManager: Failed to allocate a page (67108864 bytes), try again." in stderr


def test_fixes():
    """The numbers solution.md quotes for its fixes."""
    # tonight: pin the release before the cache (dp-udfs 2.3.2): the last good run's job
    r = variant(params={"geo_cache": "none"})
    assert (r.final_status, minutes(r), red(r)) == ("SUCCEEDED", 7.1, 0)
    # stopgaps that get tonight's map under the cliff
    r = variant(executors={"memory": "24g"})  # 28 GiB containers
    assert (minutes(r), red(r), spilled(r, 5)) == (6.6, 0, 0)
    r = variant(executors={"instances": 80})  # half the rows per JVM: a 9.8 GiB map
    assert (minutes(r), red(r)) == (4.0, 0)
    assert max(r.retained_heap(ex.id, r.app_end)[0] for ex in r.executors) / GiB < 10
    r = variant(conf={"spark.sql.shuffle.partitions": "6000"})  # smaller sorts: room for eden, just
    assert (minutes(r), red(r)) == (7.2, 0) and 0.05 < gc_share(r) < 0.06


def test_what_does_not_fix_it():
    # spark.memory.fraction caps what Spark asks for; the sorts already get less than that cap
    r = variant(conf={"spark.memory.fraction": "0.4"})
    assert (minutes(r), red(r)) == (10.4, 40) and spilled(r, 5) > 1200
    # fewer cores per executor: the same map per JVM, room per task doubles, half the slots
    r = variant(executors={"cores": 2})
    assert (minutes(r), red(r)) == (12.4, 0)
    # a 20g heap holds tonight's map, not a day with 1.5x the events (the addresses repeat more)
    r = variant(executors={"memory": "20g"})
    assert (minutes(r), red(r)) == (6.6, 0)
    r = variant(executors={"memory": "20g"}, data={"events": {"files": 6450}})
    assert (minutes(r), red(r)) == (14.7, 40)
    r = variant(params={"geo_cache": "none"}, data={"events": {"files": 6450}})
    assert (minutes(r), red(r)) == (10.0, 0)
    # more partitions on a day with 1.3x the events: the map alone outgrows the 16 GiB heap
    with pytest.raises(NotImplementedError, match=r"OutOfMemoryError \(Java heap space\)"):
        variant(conf={"spark.sql.shuffle.partitions": "6000"}, data={"events": {"files": 5590}})
