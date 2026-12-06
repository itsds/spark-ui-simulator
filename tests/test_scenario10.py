"""Scenario 10 (Python UDF) without the History Server: the cause is the code, release 2.8 computing five UTM
columns with a row-at-a-time Python UDF (workload param `utm_columns`). The symptoms follow from it: the planner
moves the calls into a BatchEvalPython that every row of the day goes through (pickled to a Python worker per
task and back), the scan stage's run time grows by the worker's time while its Executor CPU Time doesn't (the
worker and the writer thread that runs the plan below the node aren't the task thread), the codegen stage below the
node reports its writer's time twice, and every task's worker prints a `Times:` line. What real Spark 3.5.9 does is
in `reference/local/python_udf.txt`; the plans the simulator prints match it line for line. The native functions
are verified as the fix, Arrow and pandas UDFs as slower, more executors as a costly stopgap. The REST-checked
evidence is in `test_scenario10_hs.py`."""

from __future__ import annotations

import copy
import json
import re
import statistics
from pathlib import Path

import pytest

from sparksim.cost import calibration as cal
from sparksim.engine.emit import build_events
from sparksim.engine.runtime import AppRun
from sparksim.eventlog import write_event_log
from sparksim.scenario import load_raw, load_scenario, scenario_from_dict
from sparksim.sql.expr import SQL_ARROW_BATCHED_UDF, SQL_BATCHED_UDF, SQL_SCALAR_PANDAS_UDF
from sparksim.sql.nodes import EvalPython, QueryStage

SCENARIO = "10-python-udf"
REAL = Path(__file__).resolve().parents[1] / "reference" / "local" / "python_udf.txt"
DT, DT_GOOD = "2026-12-08", "2026-12-07"


@pytest.fixture(scope="module")
def sc():
    return load_scenario(SCENARIO)


@pytest.fixture(scope="module")
def incident(sc):
    return AppRun(sc.spec("incident")).run()


@pytest.fixture(scope="module")
def last_good(sc):
    return AppRun(sc.spec("last_good")).run()


def variant(params: dict | None = None, conf: dict | None = None, instances: int | None = None) -> AppRun:
    raw = copy.deepcopy(load_raw(SCENARIO))
    raw["runs"]["incident"]["params"].update(params or {})
    raw["job"]["conf"].update(conf or {})
    if instances:
        raw["job"]["executors"]["instances"] = instances
    return AppRun(scenario_from_dict(raw).spec("incident"))


@pytest.fixture(scope="module")
def native():
    """The fix: lower(url_decode(parse_url(page_url, 'QUERY', 'utm_…'))) for each column."""
    return variant({"utm_columns": "native"}).run()


def minutes(run) -> float:
    return (run.app_end - run.t0) / 60_000


def query_seconds(run) -> list[float]:
    return [round((q.end - q.start) / 1000, 1) for q in run.queries]


def stage2(run):
    return run.stages[2]


def hours(run, sid: int, metric: str) -> float:
    tasks = run.stages[sid].tasks
    if metric == "cpu":
        return sum(t.result.metrics.executor_cpu_time for t in tasks) / 3.6e12
    return sum(t.result.metrics.executor_run_time for t in tasks) / 3.6e6


def python_nodes(run, query: int = 0) -> list[EvalPython]:
    out = []

    def walk(n):
        if isinstance(n, QueryStage):  # another stage's plan
            return
        if isinstance(n, EvalPython):
            out.append(n)
        for c in n.children:
            walk(c)

    for s in run.stages.values():
        if s.query == query and s.tasks and s.plan_root is not None:
            walk(s.plan_root)
    return list({id(n): n for n in out}.values())


def traces(run, sid: int, kind: str) -> list:
    return [t for task in run.stages[sid].tasks for t in task.result.trace if t.kind == kind]


def events_of(run, tmp_path: Path, name: str) -> list[dict]:
    path = tmp_path / name
    write_event_log(path, build_events(run))
    return [json.loads(line) for line in path.read_text().splitlines()]


def norm(text: str) -> str:
    """A plan without expression ids, plan ids, operator ids and statistics."""
    text = re.sub(r"#\d+L?|plan_id=\d+", "", text)
    text = re.sub(r"Statistics\([^)]*\)", "Statistics(…)", text)
    return re.sub(r"\(\d+\)", "(n)", text)


def block(desc: str, name: str) -> str:
    """The Details block of the first operator called `name` in a plan description."""
    return next(b for b in desc.split("\n\n") if re.match(rf"\(\d+\) {re.escape(name)}\b", b))


def real_section(title: str) -> str:
    real = REAL.read_text()
    return real.split(f"== {title}\n", 1)[1].split("\n== ", 1)[0]


# ------------------------------------------------------------------ the cause


def test_the_cause_is_the_code(sc):
    good, bad = sc.spec("last_good"), sc.spec("incident")
    assert good.conf == bad.conf and good.sizing == bad.sizing and good.cluster == bad.cluster
    assert sc.model.runs["incident"].params == {"dt": DT, "funnel_by_campaign": True, "utm_columns": "python"}
    assert sc.model.runs["last_good"].params == {"dt": DT_GOOD, "funnel_by_campaign": True}
    assert not sc.model.runs["incident"].faults
    assert not bad.executor_kills and not bad.preemptions and bad.native_memory_per_task == 0


@pytest.mark.parametrize("params,match", [({"utm_columns": "scala"}, "utm_columns"),
                                          ({"aggregates_from": "dataframe"}, "utm_columns"),
                                          ({"write_layout": "dt_country"}, "utm_columns")])
def test_the_params_are_checked(params, match):
    with pytest.raises(ValueError, match=match):
        variant(params)


# ------------------------------------------------------------------ real Spark 3.5.9 (local)


def test_the_local_reference_shows_this():
    real = REAL.read_text()
    med = {v: (int(r.replace(",", "")), int(c.replace(",", "")))
           for v, r, c in re.findall(r"\n  ([A-Z]\d?): run ([\d,]+), CPU ([\d,]+)", real)}
    # three Python UDFs (B): run time 9x the native regexp's (A), CPU time the same; Arrow and pandas are slower
    assert med["B"][0] > 8 * med["A"][0] and med["B"][1] == pytest.approx(med["A"][1], rel=0.03)
    assert med["D2"][0] > med["B"][0] and med["F"][0] > med["B"][0]
    assert med["C"][0] == pytest.approx(med["B"][0], rel=0.03) and med["D"][0] == pytest.approx(med["B"][0], rel=0.03)
    # a trivial UDF over a short column costs the task thread no CPU (the writer thread's scan and the row
    # rebuild cancel out); over a long one, 1.6 ns per byte sent
    assert med["H2"][1] == pytest.approx(med["Z"][1], abs=10)
    n, rows = 4_000_000, 3_720_382  # input rows, rows through the node

    def sent(v: str) -> int:
        return int(re.search(rf"{v} round 0: .*\n(?:    .*\n)*?    BatchEvalPython: data sent to Python workers = "
                             r"([\d,]+)", real).group(1).replace(",", ""))

    def cpu(v: str, results: int) -> float:  # the calibration's prediction, ns per input row
        return med["Z"][1] + (cal.PY_TASK_NS_PER_BYTE_SENT * sent(v) + cal.PY_RESULT_CPU_NS * (results - 1) * rows) / n

    assert cpu("H2", 1) == pytest.approx(med["H2"][1], abs=10)
    assert cpu("H1", 1) == pytest.approx(med["H1"][1], abs=10)
    assert cpu("B", 3) == pytest.approx(med["B"][1], abs=50)
    assert cpu("H3", 1) == pytest.approx(med["H3"][1], abs=120)  # the rounds scatter
    # the native fix (G) costs CPU on the task thread: its run time is its CPU time
    assert med["G"][1] > 0.9 * med["G"][0]
    assert (med["G"][0] - med["Z"][0]) * n / rows / 3 == pytest.approx(cal.PARSE_URL_DECODE_NS, rel=0.01)
    assert "Plans of C and D round 0 equal B's (ids aside): True True" in real
    assert re.search(r"check: 20,000 URLs \([\d,]+ with utm parameters\), 20,000 agree", real)
    # the codegen stage below the Python node reports more than the tasks' time, the one above about the tasks'
    b = re.search(r"B round 0: .* run ([\d,]+) ms .*\n(?:    .*\n)*?    WholeStageCodegen \(3\): duration = ([\d,]+)\n"
                  r"    WholeStageCodegen \(4\): duration = ([\d,]+)", real)
    run, below, above = (int(x.replace(",", "")) for x in b.groups())
    assert 1.6 < below / run < 2.0 and 0.9 < above / run < 1.0
    # the worker's Times lines: a new worker boots in ~400 ms, a reused one has a negative boot
    times = [int(x) for x in re.findall(r"PythonUDFRunner: Times: total = \d+, boot = (-?\d+)", real)]
    assert any(350 < x < 450 for x in times) and any(x < 0 for x in times)


# ------------------------------------------------------------------ the plan


@pytest.fixture(scope="module")
def incident_events(incident, tmp_path_factory):
    return events_of(incident, tmp_path_factory.mktemp("s10"), "incident")


def test_the_plan_matches_real_spark(incident_events):
    """Query 0's final plan: the events branch (Project, BatchEvalPython, Project, Filter, ColumnarToRow, Scan) has
    the lines of real Spark 3.5.9's plan B, and the node's and the Projects' Details are the same up to the two more
    UDFs (and the function's name)."""
    final = [e for e in incident_events if e["Event"].endswith("SQLAdaptiveExecutionUpdate")
             and e["executionId"] == 0][-1]["physicalPlanDescription"]
    real = real_section("B round 0, execution 6: final plan")

    def branch(desc: str) -> list[str]:
        tree = norm(desc.split("\n\n")[0]).splitlines()
        i = next(k for k, ln in enumerate(tree) if "BatchEvalPython" in ln) - 1  # the Project above it
        return [re.sub(r"^[\s:|+-]*", "", ln) for ln in tree[i:i + 6]]

    assert branch(final) == branch(real)
    assert branch(final) == ["* Project (n)", "BatchEvalPython (n)", "* Project (n)", "* Filter (n)",
                             "* ColumnarToRow (n)", "Scan parquet  (n)"]
    ours, theirs = norm(block(final, "BatchEvalPython")), norm(block(real, "BatchEvalPython"))
    assert ours.split("\n")[1] == theirs.split("\n")[1]  # Input [11]: the same columns
    want = theirs.split("\n")[2].replace("utm_value", "utm_param").replace(
        "utm_campaign)]", "utm_campaign), utm_param(page_url, utm_term), utm_param(page_url, utm_content)]").replace(
        "pythonUDF2]", "pythonUDF2, pythonUDF3, pythonUDF4]")
    assert ours.split("\n")[2] == want
    above = [b for b in final.split("\n\n") if re.match(r"\(\d+\) Project", b) and "pythonUDF0" in b]
    real_above = [b for b in real.split("\n\n") if re.match(r"\(\d+\) Project", b) and "pythonUDF0" in b]
    want = norm(real_above[0]).replace("[13]", "[15]").replace("[14]", "[16]").replace(
        "pythonUDF2 AS campaign, dt", "pythonUDF2 AS campaign, pythonUDF3 AS utm_term, pythonUDF4 AS utm_content, dt"
    ).replace("dt, pythonUDF0, pythonUDF1, pythonUDF2]", "dt, pythonUDF0, pythonUDF1, pythonUDF2, pythonUDF3, "
                                                        "pythonUDF4]")
    assert norm(above[0]) == want
    # the node's three metrics: allocated when the node is built (a val, at every copy the planner makes),
    # before the lazily created metrics of its stage's other operators
    info = [e for e in incident_events if e["Event"].endswith("SQLAdaptiveExecutionUpdate")
            and e["executionId"] == 0][-1]["sparkPlanInfo"]
    def walk(n, out):  # a stage's nodes: not into another query stage (the broadcast)
        out.append(n)
        for c in n["children"]:
            if not c["nodeName"].endswith("QueryStage"):
                walk(c, out)
        return out

    def find(n):  # the shuffle stage's Exchange whose plan holds the Python node
        if n["nodeName"] == "Exchange" and any(x["nodeName"] == "BatchEvalPython" for x in walk(n, [])):
            return n
        return next((f for c in n["children"] if (f := find(c)) is not None), None)

    stage = walk(find(info), [])
    (py,) = [n for n in stage if n["nodeName"] == "BatchEvalPython"]
    assert [m["name"] for m in py["metrics"]] == ["data sent to Python workers", "data returned from Python workers",
                                                  "number of output rows"]
    ids = [m["accumulatorId"] for m in py["metrics"]]
    assert max(ids) < min(m["accumulatorId"] for n in stage if n is not py for m in n["metrics"])


# ------------------------------------------------------------------ the symptoms


def test_it_takes_almost_three_times_as_long(incident, last_good):
    assert minutes(last_good) == pytest.approx(5.9, abs=0.1)
    assert minutes(incident) == pytest.approx(16.3, abs=0.1)
    good, bad = query_seconds(last_good), query_seconds(incident)
    assert bad[0] == pytest.approx(912, abs=5) and good[0] == pytest.approx(288, abs=5)
    assert bad[1] == pytest.approx(good[1], abs=2) and bad[2] == pytest.approx(good[2], abs=3)


def test_run_time_grows_cpu_time_does_not(incident, last_good):
    """Stage 2 (the events scan): the same input, four times the run time, the same CPU time."""
    assert stage2(incident).num_tasks == 5205 and stage2(last_good).num_tasks == 5216
    assert hours(last_good, 2, "run") == pytest.approx(9.4, abs=0.05)
    assert hours(incident, 2, "run") == pytest.approx(36.5, abs=0.05)
    assert hours(last_good, 2, "cpu") == pytest.approx(7.1, abs=0.05)
    assert hours(incident, 2, "cpu") == pytest.approx(6.9, abs=0.05)
    # what the extra run time is: the worker's wall time per row, for every row the filter lets through
    rows = sum(t.rows_out for t in traces(incident, 2, "python"))
    extra_ns = (hours(incident, 2, "run") - hours(last_good, 2, "run")) * 3.6e12 / rows
    assert extra_ns == pytest.approx(23_600, rel=0.02)


def test_every_row_goes_to_python(incident):
    (node,) = python_nodes(incident)
    assert node.eval_type == SQL_BATCHED_UDF and node.node_name == "BatchEvalPython"
    assert [u.name for u in node.udfs] == ["utm_param"] * 5
    py = traces(incident, 2, "python")
    filt = traces(incident, 2, "filter")
    assert sum(t.rows_out for t in py) == sum(t.rows_out for t in filt) == 4_133_851_247
    cost = py[0].py_cost
    rows = sum(t.rows_out for t in py)
    sent = sum(cost.sent(t.rows_out) for t in py)
    assert sent / rows == pytest.approx(233.1, abs=0.1)  # the URL (155 B pickled) + five literals (76 B) + 2
    assert sum(cost.returned(t.rows_out) for t in py) / rows == pytest.approx(19.9, abs=0.1)
    assert sent / 2 ** 30 == pytest.approx(897.4, abs=0.1)


def test_the_python_workers(incident):
    """One worker per task slot is forked (the first task on each core), the later tasks reuse one."""
    py = [t.result.python for t in stage2(incident).tasks]
    assert all(p is not None for p in py)
    assert sum(p.fresh for p in py) == 160
    assert statistics.median(p.boot_ms for p in py if p.fresh) == pytest.approx(cal.PY_WORKER_BOOT_MS, rel=0.1)
    assert statistics.median(p.init_ms for p in py if not p.fresh) == pytest.approx(cal.PY_WORKER_REUSE_MS,
                                                                                    rel=0.15)


def test_the_codegen_durations(incident_events):
    """WholeStageCodegen (3) runs in the writer thread and reports its time twice; (4) about the task's."""
    acc = {}
    for e in incident_events:
        if e["Event"].endswith("SQLAdaptiveExecutionUpdate") and e["executionId"] == 0:
            def walk(n):
                for m in n["metrics"]:
                    acc[m["accumulatorId"]] = (n["nodeName"], m["name"])
                for c in n["children"]:
                    walk(c)
            walk(e["sparkPlanInfo"])
    run, wscg = 0, {}
    for e in incident_events:
        if e["Event"] == "SparkListenerTaskEnd" and e["Stage ID"] == 2:
            run += e["Task Metrics"]["Executor Run Time"]
            for a in e["Task Info"]["Accumulables"]:
                node, name = acc.get(a["ID"], ("", ""))
                if node.startswith("WholeStageCodegen") and name == "duration":
                    wscg[node] = wscg.get(node, 0) + int(a["Update"])
    assert set(wscg) == {"WholeStageCodegen (3)", "WholeStageCodegen (4)"}
    assert 1.8 < wscg["WholeStageCodegen (3)"] / run < 1.95
    assert 0.95 < wscg["WholeStageCodegen (4)"] / run < 1.0


# ------------------------------------------------------------------ the fix and the channel's ideas


def test_native_functions_are_the_fix(native, incident, last_good, tmp_path):
    assert minutes(native) == pytest.approx(9.0, abs=0.1)
    assert not python_nodes(native)
    # the work moves onto the task thread: CPU time shows it
    assert hours(native, 2, "run") == pytest.approx(17.4, abs=0.05)
    assert hours(native, 2, "cpu") == pytest.approx(14.7, abs=0.05)
    assert minutes(last_good) < minutes(native) < minutes(incident) * 0.6
    # its plan: the Project with parse_url isn't code-generated (ParseUrl is a CodegenFallback), as on real Spark
    ev = events_of(native, tmp_path, "native")
    start = next(e for e in ev if e["Event"].endswith("SQLExecutionStart") and e["executionId"] == 0)
    ours = [b for b in start["physicalPlanDescription"].split("\n\n") if re.match(r"\(\d+\) Project", b)
            and "parse_url" in b][0]
    real = [b for b in real_section("G round 0, execution 12: initial plan").split("\n\n")
            if re.match(r"\(\d+\) Project", b) and "parse_url" in b][0]
    call = re.search(r"lower\(staticinvoke\(.*?, true, true, true\)\) AS utm_source", norm(real)).group(0)
    assert call in norm(ours)
    final = [e for e in ev if e["Event"].endswith("SQLAdaptiveExecutionUpdate")
             and e["executionId"] == 0][-1]["physicalPlanDescription"]
    proj = [b for b in final.split("\n\n") if re.match(r"\(\d+\) Project", b) and "parse_url" in b][0]
    assert "codegen id" not in proj.split("\n")[0]


def test_arrow_conf_changes_nothing(incident):
    """spark.sql.execution.arrow.pyspark.enabled is for toPandas / createDataFrame: the same plan and run."""
    run = variant(conf={"spark.sql.execution.arrow.pyspark.enabled": "true"}).run()
    assert minutes(run) == pytest.approx(minutes(incident), abs=0.01)
    (node,) = python_nodes(run)
    assert node.eval_type == SQL_BATCHED_UDF


@pytest.mark.parametrize("how,eval_type,mins", [
    ({"conf": {"spark.sql.execution.pythonUDF.arrow.enabled": "true"}}, SQL_ARROW_BATCHED_UDF, 19.7),
    ({"params": {"utm_columns": "python_arrow"}}, SQL_ARROW_BATCHED_UDF, 19.7),
    ({"params": {"utm_columns": "pandas"}}, SQL_SCALAR_PANDAS_UDF, 19.1)])
def test_arrow_and_pandas_udfs_are_slower(how, eval_type, mins, incident):
    run = variant(**how).run()
    (node,) = python_nodes(run)
    assert node.node_name == "ArrowEvalPython" and node.eval_type == eval_type
    assert minutes(run) == pytest.approx(mins, abs=0.1) and minutes(run) > minutes(incident)


def test_more_executors_is_a_costly_stopgap(native):
    run = variant(instances=80).run()
    assert minutes(run) == pytest.approx(8.8, abs=0.1)
    assert hours(run, 2, "run") == pytest.approx(36.5, abs=0.1)  # the same work, twice the slots
    vcore_hours = 80 * 4 * minutes(run) / 60
    assert vcore_hours == pytest.approx(47, abs=0.5) and 40 * 4 * minutes(native) / 60 == pytest.approx(24, abs=0.5)
