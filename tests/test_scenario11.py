"""Scenario 11 (driver bottleneck) without the History Server: the cause is the code, release 2.9 scoring every
paying customer in pandas on the driver (workload param `crm_scores`). The symptoms follow from it: a toPandas job
of a second, whose task results go through the executors' BlockManagers (above spark.task.maxDirectResultSize)
and four TaskResultGetter threads; minutes of the Python driver's work while no job runs (decoding the rows, the
pandas DataFrame, apply, createDataFrame); then a createDataFrame write whose tasks carry their rows (the
driver's large-task warning). What real Spark 3.5.9 does is in `reference/local/driver_bottleneck.txt`; the plans,
RDDs and call sites the simulator prints match it. The native expressions are verified as the fix, more executors
and a bigger driver as changing nothing. The REST-checked evidence is in `test_scenario11_hs.py`."""

from __future__ import annotations

import copy
import json
import re
from pathlib import Path

import pytest

from sparksim.apps.daily_enrichment import BUYER_SHARE, COLLECT_ROW_BYTES, PICKLED_ROW_BYTES, day_end_epoch
from sparksim.cost import calibration as cal
from sparksim.engine.emit import build_events
from sparksim.engine.runtime import AppRun
from sparksim.eventlog import write_event_log
from sparksim.model.workload import LocalRowsSource, ResultSink
from sparksim.scenario import load_raw, load_scenario, scenario_from_dict

SCENARIO = "11-driver-bottleneck"
REAL = Path(__file__).resolve().parents[1] / "reference" / "local" / "driver_bottleneck.txt"
DT, DT_GOOD = "2026-12-11", "2026-12-10"
MiB = 1 << 20


@pytest.fixture(scope="module")
def sc():
    return load_scenario(SCENARIO)


@pytest.fixture(scope="module")
def incident(sc):
    return AppRun(sc.spec("incident")).run()


@pytest.fixture(scope="module")
def last_good(sc):
    return AppRun(sc.spec("last_good")).run()


def variant(params: dict | None = None, conf: dict | None = None, **executors) -> AppRun:
    raw = copy.deepcopy(load_raw(SCENARIO))
    raw["runs"]["incident"]["params"].update(params or {})
    raw["job"]["conf"].update(conf or {})
    raw["job"]["executors"].update(executors)
    return AppRun(scenario_from_dict(raw).spec("incident"))


@pytest.fixture(scope="module")
def native():
    """The fix: the score and the tier as Spark expressions, one write on the executors."""
    return variant({"crm_scores": "native"}).run()


@pytest.fixture(scope="module")
def incident_events(incident, tmp_path_factory):
    path = tmp_path_factory.mktemp("s11") / "incident"
    write_event_log(path, build_events(incident))
    return [json.loads(line) for line in path.read_text().splitlines()]


def minutes(run) -> float:
    return (run.app_end - run.t0) / 60_000


def stage_of(run, kind) -> object:
    """The stage whose spec has a collect ResultSink (`"collect"`) or a LocalRowsSource (`"local"`)."""
    for s in run.stages.values():
        if kind == "collect" and isinstance(s.spec.sink, ResultSink) and s.spec.sink.collect:
            return s
        if kind == "local" and any(isinstance(x, LocalRowsSource) for x in s.spec.sources):
            return s
    raise LookupError(kind)


def driver_ms(run, what: str) -> int:
    return sum(b - a for a, b, w, _ in run.driver_work if w == what)


def plan(events: list[dict], exec_id: int) -> str:
    return next(e for e in events if e["Event"].endswith("SQLExecutionStart")
                and e["executionId"] == exec_id)["physicalPlanDescription"]


def norm(text: str) -> str:
    """A plan without expression ids, operator ids, RDD ids and the paths' roots."""
    text = re.sub(r"#\d+L?", "", text)
    text = re.sub(r"RDD\[\d+\]", "RDD[n]", text)
    return re.sub(r"\(\d+\)", "(n)", text)


def block(desc: str, name: str) -> str:
    return next(b.strip("\n") for b in desc.split("\n\n") if re.match(rf"\(\d+\) {re.escape(name)}\b", b.lstrip("\n")))


def real_plan(title: str) -> str:
    return REAL.read_text().split(f"-- {title}, initial plan\n", 1)[1].split("\n-- ", 1)[0]


# ------------------------------------------------------------------ the cause


def test_the_cause_is_the_code(sc):
    good, bad = sc.spec("last_good"), sc.spec("incident")
    assert good.conf == bad.conf and good.sizing == bad.sizing and good.cluster == bad.cluster
    assert sc.model.runs["incident"].params == {"dt": DT, "funnel_by_campaign": True, "utm_columns": "native",
                                                "crm_scores": "pandas"}
    assert sc.model.runs["last_good"].params == {"dt": DT_GOOD, "funnel_by_campaign": True, "utm_columns": "native"}
    assert not sc.model.runs["incident"].faults
    assert "spark.sql.execution.arrow.pyspark.enabled" not in bad.conf  # Arrow off: the platform's default


def test_the_params_are_checked():
    with pytest.raises(ValueError, match="crm_scores"):
        variant({"crm_scores": "arrow"})


# ------------------------------------------------------------------ real Spark 3.5.9 (local)


def test_the_local_reference_shows_this():
    """The calibration's driver-side costs are the local run's medians (ADR-061's convention: the driver and Python
    measured on the local box are used unscaled), its result and pickle sizes the run's bytes per row."""
    real = REAL.read_text()
    r = re.search(r"\n  R: decode \(job end -> SQL end\) ([\d,]+), toPandas after its SQL end ([\d,]+), apply "
                  r"([\d,]+), tiers \(vectorized\) ([\d,]+), createDataFrame ([\d,]+)", real)
    decode, topandas, apply_, tiers, create = (int(x.replace(",", "")) for x in r.groups())
    assert (decode, topandas, apply_, tiers, create) == (
        cal.COLLECT_DECODE_NS_PER_ROW, cal.TOPANDAS_PY_NS_PER_ROW, cal.ENGAGEMENT_APPLY_PY_NS,
        cal.ENGAGEMENT_TIERS_PY_NS, cal.CREATE_DATAFRAME_PY_NS_PER_ROW)
    # the toPandas tasks' results: 28.41 B per row (spend never null), each one fetched by a TaskResultGetter
    assert "2,000,000 rows, 56,819,832 B of results (28.41 B/row)" in real
    assert round(56_819_832 / 2_000_000, 2) == cal.COLLECT_REF_ROW_BYTES
    assert "(TaskGettingResult events: 1)" in real and "Added taskresult_" in real
    assert re.search(r"Removed taskresult_\d+ on \S+ in memory \(size: [\d.]+ MiB, free: ", real)
    # the createDataFrame stage: the rows go inside the tasks, and the driver warns once
    assert re.search(r"WARN TaskSetManager: Stage \d+ contains a task of very large size \(\d+ KiB\)\. The maximum "
                     r"recommended task size is 1000 KiB\.", real)
    # past spark.driver.maxResultSize the job aborts (not modelled: the simulator refuses, see below)
    assert "is bigger than spark.driver.maxResultSize (16.0 MiB)" in real
    # the native expressions give the same scores
    assert "== Check: R0's scores against N0's: 2,000,000 rows, 0 differ" in real


def test_the_plans_match_real_spark(incident_events, native):
    """toPandas: no AdaptiveSparkPlan (no exchange), the scan and a Project as on real Spark (plus our filter);
    the write: `Scan ExistingRDD` of applySchemaToPythonRDD's RDD; the fix: the real N0 Project."""
    q = [e["executionId"] for e in incident_events if e["Event"].endswith("SQLExecutionStart")]
    collect, write = plan(incident_events, q[-2]), plan(incident_events, q[-1])
    assert "AdaptiveSparkPlan" not in collect and "AdaptiveSparkPlan" not in write
    assert not any(e["Event"].endswith("SQLAdaptiveExecutionUpdate") and e["executionId"] in q[-2:]
                   for e in incident_events)
    real = real_plan("R0 toPandas: execution 1")
    assert norm(block(collect, "Project")) == norm(block(real, "Project"))
    assert collect.split("\n\n")[0].splitlines()[1] == "* Project (4)"
    assert "PushedFilters: [IsNotNull(spend)]" in block(collect, "Scan parquet")
    real_w = real_plan("R0 write: execution 2")
    ours = norm(block(write, "Scan ExistingRDD"))
    assert ours == norm(block(real_w, "Scan ExistingRDD"))
    assert "MapPartitionsRDD[n] at applySchemaToPythonRDD at NativeMethodAccessorImpl.java:0" in ours
    # the fix's Project: the local N0 plan's, with the day's end of this dt
    ev = build_events(native)
    nq = [e.execution_id for e in ev if type(e).__name__ == "SQLExecutionStart"][-1]
    fix = next(e.physical_plan_description for e in ev if type(e).__name__ == "SQLExecutionStart"
               and e.execution_id == nq)
    real_n = real_plan("N0 write: execution 6").replace("1796947200", str(day_end_epoch(DT)))
    assert day_end_epoch("2026-12-10") == 1796947200
    assert norm(block(fix, "Project")).split("\n")[1] == norm(block(real_n, "Project")).split("\n")[1]


def test_the_rdds_and_call_sites(incident_events):
    """The toPandas job: `toPandas at <script>:<line>` from SCCallSiteSync, collect's scope; the write's stage: the
    RDDs createDataFrame built before any action, as real Spark names them."""
    jobs = [e for e in incident_events if e["Event"] == "SparkListenerJobStart"]
    tp = next(j for j in jobs if j["Properties"].get("callSite.short", "").startswith("toPandas at "))
    assert re.fullmatch(r"toPandas at /data/1/yarn/nm/usercache/svc_analytics/appcache/application_\S+/container_e23_"
                        r"\S+_01_000001/daily_enrichment\.py:112", tp["Properties"]["callSite.short"])
    assert json.loads(tp["Properties"]["spark.rdd.scope"])["name"] == "collect"
    stages = {e["Stage Info"]["Stage ID"]: e["Stage Info"] for e in incident_events
              if e["Event"] == "SparkListenerStageSubmitted"}
    (sid,) = tp["Stage IDs"]
    assert stages[sid]["Details"].startswith("org.apache.spark.sql.Dataset.collectToPython(Dataset.scala:4146)")
    write = jobs[jobs.index(tp) + 1]
    (wid,) = write["Stage IDs"]
    rdds = sorted(stages[wid]["RDD Info"], key=lambda r: r["RDD ID"])
    got = [(r["Name"], json.loads(r["Scope"])["name"] if "Scope" in r else "-", r["Callsite"]) for r in rdds[:5]]
    assert got == [("ParallelCollectionRDD", "parallelize", "readRDDFromFile at PythonRDD.scala:289"),
                   ("PythonRDD", "-", "RDD at PythonRDD.scala:53"),
                   ("MapPartitionsRDD", "mapPartitions", "mapPartitions at SerDeUtil.scala:117"),
                   ("MapPartitionsRDD", "map", "map at SerDeUtil.scala:69"),
                   ("MapPartitionsRDD", "mapPartitions", "applySchemaToPythonRDD at NativeMethodAccessorImpl.java:0")]
    real = REAL.read_text()
    for name, scope, site in got:
        assert f"{name} (scope {scope}, call site {site}," in real


# ------------------------------------------------------------------ the symptoms


def test_it_takes_seven_minutes_longer(incident, last_good):
    assert minutes(last_good) == pytest.approx(9.0, abs=0.05)
    assert minutes(incident) == pytest.approx(15.8, abs=0.05)
    good, bad = [q.end - q.start for q in last_good.queries], [q.end - q.start for q in incident.queries]
    assert len(good) == 3 and len(bad) == 5
    assert all(abs(b - g) < 3_000 for g, b in zip(good, bad[:3], strict=True))  # the three queries as before
    assert max(bad[3:]) < 4_000  # the two new ones: seconds
    gap = incident.queries[4].start - incident.queries[3].end
    assert gap == pytest.approx(401_000, abs=2_000)


def test_the_gap_is_the_python_driver(incident):
    """Between the toPandas query and the write: the driver's own work, per row as measured locally."""
    rows = incident.spark.collected["crm_buyers"]
    assert rows == pytest.approx(61e6 * BUYER_SHARE, rel=0.01)
    for what, ns in (("toPandas", cal.TOPANDAS_PY_NS_PER_ROW),
                     ("pandas", cal.ENGAGEMENT_APPLY_PY_NS + cal.ENGAGEMENT_TIERS_PY_NS),
                     ("createDataFrame", cal.CREATE_DATAFRAME_PY_NS_PER_ROW)):
        assert driver_ms(incident, what) == pytest.approx(rows * ns / 1e6, rel=0.05)
    busy = sum(b - a for a, b, _, _ in incident.driver_work)
    gap = incident.queries[4].start - incident.queries[3].end
    assert 0.98 < busy / gap < 1.0
    # no task runs meanwhile: the 160 cores are idle
    end, start = incident.queries[3].end, incident.queries[4].start
    assert not [t for s in incident.stages.values() for t in s.tasks if t.launch < start and t.finish > end]


def test_the_results_go_through_the_blockmanager(incident, incident_events):
    st = stage_of(incident, "collect")
    tasks = st.tasks
    sizes = [t.result.metrics.result_size for t in tasks]
    rows = sum(t.result.sink_rows for t in tasks)
    assert sum(sizes) / rows == pytest.approx(COLLECT_ROW_BYTES, rel=0.01)
    assert sum(sizes) == pytest.approx(217.8 * MiB, rel=0.002) and sum(sizes) < cal.MAX_RESULT_SIZE_BYTES
    indirect = [t for t in tasks if t.result.indirect]
    assert all(t.result.metrics.result_size > cal.MAX_DIRECT_RESULT_BYTES for t in indirect)
    assert all(t.result.metrics.result_size <= cal.MAX_DIRECT_RESULT_BYTES for t in tasks if not t.result.indirect)
    assert len(indirect) == len(tasks) - 1
    assert all(t.launch < t.getting_result < t.finish for t in indirect)
    # four getter threads: never more than four fetches at once
    edges = sorted([(t.getting_result, 1) for t in indirect] + [(t.finish, -1) for t in indirect])
    level = peak = 0
    for _, d in edges:
        level += d
        peak = max(peak, level)
    assert peak <= cal.RESULT_GETTER_THREADS
    got = [e for e in incident_events if e["Event"] == "SparkListenerTaskGettingResult"]
    assert len(got) == len(indirect)


def test_the_tasks_carry_their_rows(incident):
    st = stage_of(incident, "local")
    assert st.num_tasks == incident.default_parallelism == 160
    rows = [p.local_rows for p in st.plans]
    assert sum(rows) == incident.spark.collected["crm_buyers"] and max(rows) - min(rows) <= 1024
    sizes = [t.result.task_bytes for t in st.tasks]
    assert min(sizes) > cal.TASK_SIZE_WARN_BYTES
    assert sum(sizes) == pytest.approx(sum(rows) * PICKLED_ROW_BYTES, rel=0.01)
    assert all(t.result.python is not None and t.result.python.fresh for t in st.tasks)


def test_the_container_logs(incident):
    from sparksim.yarnlogs import am_stderr, am_stdout, executor_stderr

    echo: list = []
    ex_logs = [executor_stderr(incident, ex, echo) for ex in incident.executors]
    driver = am_stderr(incident, echo)
    sent = [int(b) for log in ex_logs for b in re.findall(r"\. (\d+) bytes result sent via BlockManager\)", log)]
    indirect = [t for t in stage_of(incident, "collect").tasks if t.result.indirect]
    assert sorted(sent) == sorted(t.result.metrics.result_size for t in indirect)
    assert len(re.findall(r"INFO BlockManagerInfo: Added taskresult_\d+ in memory on ", driver)) == len(indirect)
    assert len(re.findall(r"INFO BlockManagerInfo: Removed taskresult_\d+ on ", driver)) == len(indirect)
    peers = re.findall(r"INFO TransportClientFactory: Successfully created connection to (\S+)/[\d.]+:\d+ after \d+ ms "
                       r"\(0 ms spent in bootstraps\)", driver)
    assert len(peers) == len(set(peers)) == len(incident.result_peers)
    (warn,) = re.findall(r"WARN TaskSetManager: Stage (\d+) contains a task of very large size \((\d+) KiB\)", driver)
    st = stage_of(incident, "local")
    assert int(warn[0]) == st.stage_id and int(warn[1]) > 1000
    times = [ln for log in ex_logs for ln in re.findall(r"INFO PythonRunner: Times: .*", log)]
    assert len(times) == st.num_tasks
    # the driver says nothing while the Python driver works
    stamps = [ln[:17] for ln in driver.splitlines() if re.match(r"\d\d/\d\d/\d\d \d\d:\d\d:\d\d ", ln)]
    import datetime as dt
    gaps = [(dt.datetime.strptime(b, "%y/%m/%d %H:%M:%S") - dt.datetime.strptime(a, "%y/%m/%d %H:%M:%S"))
            .total_seconds() for a, b in zip(stamps, stamps[1:], strict=False)]
    assert max(gaps) == pytest.approx(403, abs=3)
    assert am_stdout(incident) == ""


# ------------------------------------------------------------------ the fix and the channel's ideas


def test_native_expressions_are_the_fix(native, incident, last_good):
    assert minutes(native) == pytest.approx(9.1, abs=0.05)
    assert not native.driver_work and not native.spark.collected
    assert len(native.queries) == 4
    write = native.queries[3]
    assert write.end - write.start < 5_000
    (st,) = [s for s in native.stages.values() if s.query == 3]
    assert sum(t.result.metrics.output.records_written for t in st.tasks) == incident.spark.collected["crm_buyers"]
    assert minutes(last_good) < minutes(native) < minutes(incident) * 0.6


@pytest.mark.parametrize("how", [{"instances": 80}, {"driver_memory": "16g", "driver_cores": 4}])
def test_more_resources_change_nothing(how, incident):
    """More executors or a bigger driver: the same single-threaded Python on the driver."""
    run = variant(**how).run()
    gap = run.queries[4].start - run.queries[3].end
    assert gap == pytest.approx(incident.queries[4].start - incident.queries[3].end, rel=0.02)


def test_past_max_result_size_is_refused():
    """The job's abort at spark.driver.maxResultSize isn't modelled: a run past it is refused, not faked."""
    with pytest.raises(NotImplementedError, match="spark.driver.maxResultSize"):
        variant(conf={"spark.driver.maxResultSize": "128m"}).run()
