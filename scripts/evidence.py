#!/usr/bin/env python3
"""Scenario evidence: the numbers each `solution.md` quotes, recomputed from the History Server REST API.

  uv run scripts/evidence.py 01-join-skew [--url http://localhost:18080]

Every solution has an "Evidence" table whose rows start with an id (`E1`, `E2`, …)
and end with the value. This script computes each value from a running History
Server (the same numbers the UI shows; container logs through the executors' log
links, i.e. the NodeManager mock) and prints the table with ✓/✗ against the
solution. The app ids come from the scenario's `scenario.yaml`; an incident's
evidence can use both runs (`c.runs["last_good"]`). `tests/test_scenario*_hs.py`
do the same check in CI.
"""

from __future__ import annotations

import argparse
import collections
import html
import math
import re
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import hs_api  # noqa: E402

# ---------------------------------------------------------------------------- UI formatting (Spark's UIUtils)


def fmt_duration(ms: float) -> str:
    """`UIUtils.formatDuration`: what the Jobs/Stages tables show."""
    if ms < 100:
        return f"{int(ms)} ms"
    s = ms / 1000
    if s < 1:
        return f"{s:.1f} s"
    if s < 60:
        return f"{s:.0f} s"
    m = s / 60
    if m < 10:
        return f"{m:.1f} min"
    if m < 60:
        return f"{m:.0f} min"
    return f"{m / 60:.1f} h"


def fmt_bytes(n: float) -> str:
    """`Utils.bytesToString` (binary units; a unit is used from 2x its size)."""
    for unit, size in (("TiB", 1 << 40), ("GiB", 1 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10)):
        if n >= 2 * size:
            return f"{n / size:.1f} {unit}"
    return f"{int(n)} B"


def fmt_bytes_js(n: float) -> str:
    """`formatBytes` in Spark's utils.js: what the stage page's Summary Metrics and task tables show
    (always the largest unit, one decimal, a trailing ".0" dropped: `1.5 GiB`, `3 GiB`)."""
    if n <= 0:
        return "0.0 B"
    units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"]
    i = min(len(units) - 1, int(math.floor(math.log(n) / math.log(1024))))
    v = round(n / 1024 ** i, 1)
    return f"{v:g} {units[i]}" if v == int(v) else f"{v:.1f} {units[i]}"


def secs(ms: float) -> str:
    return f"{ms / 1000:.1f} s"


# ---------------------------------------------------------------------------- scenario 00


class Ctx:
    """One YARN attempt of a run (`attempt=None`: the latest, the History Server's default view)."""

    def __init__(self, hs: hs_api.HistoryServer, app_id: str, attempt: str | None = None):
        self.hs, self.app_id, self.attempt = hs, app_id, attempt
        self._stages = None
        self.runs: dict[str, Ctx] = {}  # every run of the scenario by role (baseline | last_good | incident)

    def get(self, sub: str, **params):
        return self.hs.app(self.app_id, sub, self.attempt, **params)

    def tasks(self, sid: int, stage_attempt: int = 0) -> list[dict]:
        return self.hs.all_tasks(self.app_id, sid, stage_attempt, app_attempt=self.attempt)

    @property
    def attempts(self) -> dict[str, Ctx]:
        """Every YARN attempt of this run by attempt id ("1", "2")."""
        return {a: Ctx(self.hs, self.app_id, a) for a in self.hs.attempts(self.app_id)}

    @property
    def stages(self) -> list[dict]:
        if self._stages is None:
            self._stages = self.get("stages")
        return self._stages

    def stage(self, sid: int) -> dict:
        return next(s for s in self.stages if s["stageId"] == sid and s["status"] != "SKIPPED")

    def quantiles(self, sid: int, metric: str, qs="0.5,1.0") -> list[float]:
        return self.get(f"stages/{sid}/0/taskSummary", quantiles=qs)[metric]


def _locality(ctx: Ctx, sid: int) -> str:
    """The stage page's "Locality Level Summary", from the task list."""
    counts: dict[str, int] = {}
    for t in ctx.hs.all_tasks(ctx.app_id, sid):
        counts[t["taskLocality"]] = counts.get(t["taskLocality"], 0) + 1
    order = ["PROCESS_LOCAL", "NODE_LOCAL", "RACK_LOCAL", "ANY"]
    return ", ".join(f"{k} {counts[k]:,}" for k in order if counts.get(k))


def _gc_share(ctx: Ctx) -> str:
    execs = [e for e in ctx.get("allexecutors") if e["id"] != "driver"]
    shares = [e["totalGCTime"] / e["totalDuration"] for e in execs if e["totalDuration"]]
    return f"{100 * min(shares):.1f} % – {100 * max(shares):.1f} %"


def _tasks_per_executor(ctx: Ctx) -> str:
    execs = [e for e in ctx.get("allexecutors") if e["id"] != "driver"]
    n = [e["completedTasks"] for e in execs]
    return f"{min(n)} – {max(n)}"


def _spill(ctx: Ctx) -> str:
    total = sum(s["memoryBytesSpilled"] + s["diskBytesSpilled"] for s in ctx.stages if s["status"] == "COMPLETE")
    return fmt_bytes(total)


def _exec_layout(ctx: Ctx) -> str:
    execs = [e for e in ctx.get("allexecutors") if e["id"] != "driver"]
    hosts = {e["hostPort"].rsplit(":", 1)[0] for e in execs}
    cores = {e["totalCores"] for e in execs}
    return f"{len(execs)} x {'/'.join(map(str, sorted(cores)))} cores on {len(hosts)} hosts"


# ---------------------------------------------------------------------------- SQL tab


def _sql(ctx: Ctx, exec_id: int) -> dict:
    return ctx.get(f"sql/{exec_id}", details="true", planDescription="false")


def _metric(node: dict, name: str) -> str:
    """A node's metric as the plan graph shows it; for totals `total (min, med, max …)` → the total."""
    v = next(m["value"] for m in node["metrics"] if m["name"] == name)
    return v.split("\n")[1].split(" (")[0] if "\n" in v else v


def _rows(node: dict) -> int:
    return int(_metric(node, "number of output rows").replace(",", ""))


def _nodes(ctx: Ctx, exec_id: int, name: str) -> list[dict]:
    return [n for n in _sql(ctx, exec_id)["nodes"] if n["nodeName"] == name.strip()]  # the REST API trims names


def _sql_durations(ctx: Ctx) -> str:
    q = sorted(ctx.get("sql", details="false"), key=lambda e: e["id"])
    return f"{len(q)} queries: " + ", ".join(fmt_duration(e["duration"]) for e in q)


def _bot_filter(ctx: Ctx) -> str:
    scan = max(_nodes(ctx, 0, "Scan parquet "), key=_rows)
    filt = max(_nodes(ctx, 0, "Filter"), key=_rows)
    return f"{_rows(scan):,} → {_rows(filt):,}"


def _broadcast(ctx: Ctx) -> str:
    (b,) = _nodes(ctx, 0, "BroadcastExchange")
    return f"{_metric(b, 'data size')}, {_rows(b):,} rows"


def _partial_aggregation(ctx: Ctx) -> str:
    (scan,) = _nodes(ctx, 2, "Scan parquet ")
    partial, final = sorted(_nodes(ctx, 2, "HashAggregate"), key=lambda n: -n["nodeId"])  # leaf side first
    return f"{_rows(scan):,} → {_rows(partial):,} → {_rows(final):,}"


def _dur_median_max(ctx: Ctx, sid: int) -> str:
    med, mx = ctx.quantiles(sid, "duration")
    return f"{secs(med)} / {secs(mx)} ({mx / med:.2f}x)"


S00 = {
    "E1": lambda c: fmt_duration(c.hs.get(f"applications/{c.app_id}")["attempts"][0]["duration"]),
    "E2": lambda c: f"{len(c.get('jobs'))} jobs, "
                    f"{sum(s['status'] == 'COMPLETE' for s in c.stages)} completed + "
                    f"{sum(s['status'] == 'SKIPPED' for s in c.stages)} skipped stages",
    "E3": lambda c: f"{sum(s['numCompleteTasks'] for s in c.stages if s['status'] == 'COMPLETE'):,}",
    "E4": _exec_layout,
    "E5": lambda c: f"{c.stage(2)['numTasks']:,} tasks, {fmt_duration(_stage_ms(c.stage(2)))}",
    "E6": lambda c: _dur_median_max(c, 2),
    "E7": lambda c: f"{fmt_bytes(c.stage(2)['inputBytes'])} in, {fmt_bytes(c.stage(2)['shuffleWriteBytes'])} "
                    "shuffle write",
    "E8": lambda c: _locality(c, 2),
    "E9": lambda c: f"{fmt_bytes(c.stage(5)['shuffleReadBytes'])} read, {fmt_bytes(c.stage(5)['outputBytes'])} "
                    f"written by {c.stage(5)['numTasks']:,} tasks",
    "E10": lambda c: _dur_median_max(c, 5),
    "E11": lambda c: f"{c.stage(8)['numTasks']} tasks",
    "E12": _gc_share,
    "E13": _spill,
    "E14": _tasks_per_executor,
    "E15": _sql_durations,
    "E16": _bot_filter,
    "E17": _broadcast,
    "E18": lambda c: f"{_rows(_nodes(c, 0, 'SortMergeJoin')[0]):,} rows",
    "E19": _partial_aggregation,
}


def _stage_ms(s: dict) -> float:
    from datetime import datetime

    def t(x):
        return datetime.strptime(x.replace("GMT", "+0000"), "%Y-%m-%dT%H:%M:%S.%f%z").timestamp() * 1000

    # The Stages table measures from the first task launch (StageTableBase), not from submission.
    return t(s["completionTime"]) - t(s.get("firstTaskLaunchedTime") or s["submissionTime"])


# ---------------------------------------------------------------------------- scenario 01 (join skew)


def _app_duration(c: Ctx) -> str:
    return fmt_duration(c.hs.get(f"applications/{c.app_id}")["attempts"][0]["duration"])


def _fmt_rec(n: float) -> str:
    return f"{int(n)}"


def _summary(c: Ctx, sid: int, qs: str) -> dict:
    return c.get(f"stages/{sid}/0/taskSummary", quantiles=qs)


def _durations(c: Ctx, sid: int) -> str:
    """Median / 75th / max as the Summary Metrics table rounds them, then the REST API's ms."""
    med, p75, mx = _summary(c, sid, "0.5,0.75,1.0")["duration"]
    return (f"{fmt_duration(med)} / {fmt_duration(p75)} / {fmt_duration(mx)} "
            f"(REST: {secs(med)} / {secs(p75)} / {mx / 1000:,.0f} s, {mx / med:,.0f}x the median)")


def _shuffle_read_med_max(c: Ctx, sid: int) -> str:
    sr = _summary(c, sid, "0.5,1.0")["shuffleReadMetrics"]
    (b_med, b_max), (r_med, r_max) = sr["readBytes"], sr["readRecords"]
    return f"{fmt_bytes_js(b_med)} / {_fmt_rec(r_med)} → {fmt_bytes_js(b_max)} / {_fmt_rec(r_max)}"


def _straggler(c: Ctx, sid: int) -> dict:
    return max(c.hs.all_tasks(c.app_id, sid), key=lambda t: t["duration"])


def _straggler_row(c: Ctx) -> str:
    t = _straggler(c, 5)
    return f"index {t['index']}, TID {t['taskId']}, executor {t['executorId']} ({t['host']}), {t['taskLocality']}"


def _ts(x: str) -> float:
    from datetime import datetime

    return datetime.strptime(x.replace("GMT", "+0000"), "%Y-%m-%dT%H:%M:%S.%f%z").timestamp() * 1000


def _tail_wait(c: Ctx) -> str:
    tasks = c.hs.all_tasks(c.app_id, 5)
    ends = sorted(_ts(t["launchTime"]) + t["duration"] for t in tasks)
    first = _ts(c.stage(5)["firstTaskLaunchedTime"])
    return (f"{len(ends) - 1:,} tasks done {fmt_duration(ends[-2] - first)} after the first launch, "
            f"then {fmt_duration(ends[-1] - ends[-2])} for the last one")


def _spill_stage(c: Ctx) -> str:
    st = c.stage(5)
    mx = _summary(c, 5, "1.0")["memoryBytesSpilled"][0]
    share = "all from one task" if mx == st["memoryBytesSpilled"] else f"max task {fmt_bytes(mx)}"
    return f"{fmt_bytes(st['memoryBytesSpilled'])} / {fmt_bytes(st['diskBytesSpilled'])}, {share}"


def _by_executor(c: Ctx) -> str:
    st = c.get("stages/5/0")
    st = st[0] if isinstance(st, list) else st
    top = sorted(st["executorSummary"].items(), key=lambda kv: -kv[1]["taskTime"])
    (e1, a), (e2, b) = top[0], top[1]
    return f"executor {e1}: {fmt_duration(a['taskTime'])}; next, executor {e2}: {fmt_duration(b['taskTime'])}"


def _sql_metric_text(node: dict, name: str) -> str:
    """The metric as the plan graph prints it, without the 'total (min, med, max …)' header line."""
    v = next(m["value"] for m in node["metrics"] if m["name"] == name)
    return v.split("\n")[1] if "\n" in v else v


def _join_input_sort(c: Ctx) -> dict:
    """The Sort under the SortMergeJoin on the events side (the one that reads the big Exchange)."""
    q = _sql(c, 0)
    by_id = {n["nodeId"]: n for n in q["nodes"]}
    smj = next(n for n in q["nodes"] if n["nodeName"] == "SortMergeJoin")
    kids = [by_id[e["fromId"]] for e in q["edges"] if e["toId"] == smj["nodeId"]]

    def below(n):  # follow WholeStageCodegen / InputAdapter wrappers down to the Sort
        while n["nodeName"] != "Sort":
            n = by_id[next(e["fromId"] for e in q["edges"] if e["toId"] == n["nodeId"])]
        return n

    sorts = [below(k) for k in kids]
    return max(sorts, key=lambda n: _metric_bytes(n, "spill size"))


def _metric_bytes(node: dict, name: str) -> float:
    txt = _metric(node, name)
    num, unit = txt.split()
    return float(num) * {"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "TiB": 1 << 40}[unit]


def _events_exchange(c: Ctx) -> dict:
    return max(_nodes(c, 0, "Exchange"), key=lambda n: _rows_metric(n, "records read"))


def _rows_metric(node: dict, name: str) -> int:
    return int(_metric(node, name).replace(",", ""))


def _input_growth(c: Ctx) -> str:
    good = max(_nodes(c.runs["last_good"], 0, "Scan parquet "), key=_rows)
    bad = max(_nodes(c, 0, "Scan parquet "), key=_rows)
    g, b = _rows(good), _rows(bad)
    return f"{g:,} → {b:,} rows (+{100 * (b - g) / g:.1f} %)"


def _last_good_join(c: Ctx) -> str:
    g = c.runs["last_good"]
    med, mx = g.quantiles(5, "duration")
    sr = _summary(g, 5, "1.0")["shuffleReadMetrics"]["readBytes"][0]
    return f"median {secs(med)}, max {secs(mx)}, max shuffle read {fmt_bytes(sr)}"


def _env(c: Ctx, key: str) -> str:
    vals = set()
    for run in c.runs.values():
        props = dict(run.get("environment")["sparkProperties"])
        vals.add(props.get(key, "(not set)"))
    return " / ".join(sorted(vals))


def _health(c: Ctx) -> str:
    execs = [e for e in c.get("allexecutors") if e["id"] != "driver"]
    failed = sum(e["failedTasks"] for e in execs)
    dead = sum(1 for e in execs if not e["isActive"] and e.get("removeReason") not in (None, ""))
    return f"GC {_gc_share(c)}, {failed} failed tasks, {dead} executors lost"


def _spill_log(c: Ctx) -> str:
    """UnsafeExternalSorter lines of the straggler in its executor's stderr (through the NodeManager log link)."""
    import requests

    t = _straggler(c, 5)
    ex = next(e for e in c.get("allexecutors") if e["id"] == t["executorId"])
    link = ex["executorLogs"]["stderr"].replace("start=-4096", "start=0")
    html = requests.get(link, timeout=60).text
    thread = None
    counts: list[int] = []
    for line in html.splitlines():
        if f"(TID {t['taskId']})" in line and "Running task" in line:
            thread = True
        if thread and "UnsafeExternalSorter" in line and "spilling sort data" in line:
            n = int(re.search(r"\((\d+) +times? so far\)", line).group(1))
            if n == 0:  # a sorter's first spill: "(0  time so far)"
                counts.append(0)
            counts[-1] += 1
        if f"Finished task {t['index']}.0 in stage 5.0 (TID {t['taskId']})" in line:
            break
    return f"{sum(counts)} lines ({' + '.join(map(str, counts))} spills, {len(counts)} sorters)"


def _same_host_tasks(c: Ctx) -> str:
    """The straggler's executor runs its other tasks at normal speed: not a slow node."""
    import statistics

    tasks = c.hs.all_tasks(c.app_id, 5)
    hot = max(tasks, key=lambda t: t["duration"])
    on = [t["duration"] for t in tasks if t["executorId"] == hot["executorId"] and t is not hot]
    off = [t["duration"] for t in tasks if t["executorId"] != hot["executorId"]]
    return (f"executor {hot['executorId']}'s other {len(on)} tasks: median {secs(statistics.median(on))} "
            f"(all other executors: {secs(statistics.median(off))})")


S01 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_app_duration(c)}",
    "E2": _sql_durations,
    "E3": lambda c: f"{c.stage(5)['numTasks']:,} tasks, {fmt_duration(_stage_ms(c.stage(5)))}",
    "E4": lambda c: _durations(c, 5),
    "E5": lambda c: _shuffle_read_med_max(c, 5),
    "E6": _straggler_row,
    "E7": _tail_wait,
    "E8": _spill_stage,
    "E9": _by_executor,
    "E10": lambda c: _sql_metric_text(_join_input_sort(c), "spill size"),
    "E11": lambda c: _sql_metric_text(_events_exchange(c), "remote bytes read"),
    "E12": _input_growth,
    "E13": _last_good_join,
    "E14": lambda c: _env(c, "spark.sql.adaptive.skewJoin.enabled"),
    "E15": _health,
    "E16": _spill_log,
    "E17": _same_host_tasks,
}

# ---------------------------------------------------------------------------- scenario 02 (too few shuffle partitions)


def _job_ms(c: Ctx, job_id: int) -> float:
    j = c.get(f"jobs/{job_id}")
    return _ts(j["completionTime"]) - _ts(j["submissionTime"])


def _stage_row(c: Ctx, sid: int) -> str:
    return f"{c.stage(sid)['numTasks']:,} tasks, {fmt_duration(_stage_ms(c.stage(sid)))}"


def _uniform_durations(c: Ctx, sid: int) -> str:
    """Min / median / max as the Summary Metrics table rounds them, then the REST API's seconds."""
    mn, med, mx = _summary(c, sid, "0.0,0.5,1.0")["duration"]
    return (f"{fmt_duration(mn)} / {fmt_duration(med)} / {fmt_duration(mx)} "
            f"(REST: {secs(mn)} / {secs(med)} / {secs(mx)}, max {mx / med:.2f}x the median)")


def _shuffle_read_median(c: Ctx, sid: int) -> str:
    sr = _summary(c, sid, "0.5")["shuffleReadMetrics"]
    return f"{fmt_bytes_js(sr['readBytes'][0])} / {_fmt_rec(sr['readRecords'][0])}"


def _spill_everywhere(c: Ctx) -> str:
    st = c.stage(5)
    mn, mx = _summary(c, 5, "0.0,1.0")["memoryBytesSpilled"]
    every = "every task spilled" if mn > 0 else "not every task spilled"
    return (f"{fmt_bytes(st['memoryBytesSpilled'])} / {fmt_bytes(st['diskBytesSpilled'])}; {every} "
            f"({fmt_bytes_js(mn)} to {fmt_bytes_js(mx)} in memory per task)")


def _peak_memory(c: Ctx) -> str:
    med, mx = _summary(c, 5, "0.5,1.0")["peakExecutionMemory"]
    good = _summary(c.runs["last_good"], 5, "1.0")["peakExecutionMemory"][0]
    return f"median {fmt_bytes_js(med)}, max {fmt_bytes_js(mx)} (last good: max {fmt_bytes_js(good)})"


def _waves(c: Ctx) -> str:
    """How the 200 tasks used the 160 cores: launch waves, and how long most cores sat idle at the end."""
    tasks = c.hs.all_tasks(c.app_id, 5)
    launch = sorted(_ts(t["launchTime"]) for t in tasks)
    first = [t for t in tasks if _ts(t["launchTime"]) - launch[0] < 1_000]
    rest = [t for t in tasks if _ts(t["launchTime"]) - launch[0] >= 1_000]
    cores = sum(e["totalCores"] for e in c.get("allexecutors") if e["id"] != "driver")
    first_done = max(_ts(t["launchTime"]) + t["duration"] for t in first)
    end = max(_ts(t["launchTime"]) + t["duration"] for t in tasks)
    starts = sorted(_ts(t["launchTime"]) for t in rest)
    return (f"{len(first)} tasks at once, the other {len(rest)} from {fmt_duration(starts[0] - launch[0])} later; "
            f"at most {len(rest)} of {cores} cores busy for the last {fmt_duration(end - first_done)}")


def _same_input(c: Ctx) -> str:
    def row(run: Ctx) -> str:
        s = run.stage(2)
        return f"{fmt_bytes(s['inputBytes'])} in, {fmt_bytes(s['shuffleWriteBytes'])} shuffle write"
    return f"{row(c.runs['last_good'])} → {row(c)}"


def _exchange_partitions(c: Ctx) -> str:
    def n(run: Ctx) -> str:
        return " / ".join(sorted({_metric(x, "number of partitions") for x in _nodes(run, 0, "Exchange")}))
    return f"{n(c.runs['last_good'])} → {n(c)}"


PER_RUN_KEYS = {"spark.app.id", "spark.app.startTime", "spark.app.submitTime", "spark.driver.host",
                "spark.driver.port", "spark.yarn.app.id", "spark.yarn.app.container.log.dir"}


def _conf_diff(c: Ctx) -> str:
    """Spark Properties that differ between the runs, without the ones every run has its own value of."""
    good = dict(c.runs["last_good"].get("environment")["sparkProperties"])
    bad = dict(c.get("environment")["sparkProperties"])
    keys = sorted(k for k in set(good) | set(bad)
                  if good.get(k) != bad.get(k) and k not in PER_RUN_KEYS and "PROXY_URI_BASES" not in k)
    return "; ".join(f"{k}: {good.get(k, 'not set')} → {bad.get(k, 'not set')}" for k in keys)


def _task_time(c: Ctx) -> str:
    def total(run: Ctx) -> float:
        return sum(e["totalDuration"] for e in run.get("allexecutors") if e["id"] != "driver")
    return f"{fmt_duration(total(c.runs['last_good']))} → {fmt_duration(total(c))}"


def _executor_spill_log(c: Ctx) -> str:
    """The UnsafeExternalSorter lines in the stderr of the executor that ran stage 5's task 0 (through the
    NodeManager log link). Only stage 5 spills, so every such line in the log belongs to one of its tasks."""
    import collections

    import requests

    t = next(t for t in c.hs.all_tasks(c.app_id, 5) if t["index"] == 0)
    ex = next(e for e in c.get("allexecutors") if e["id"] == t["executorId"])
    html = requests.get(ex["executorLogs"]["stderr"].replace("start=-4096", "start=0"), timeout=60).text
    tasks = len(re.findall(r"Running task \S+ in stage 5\.0 ", html))
    sizes = collections.Counter(re.findall(r"spilling sort data of (.+?) to disk", html))
    lines = sum(sizes.values())
    by_size = ", ".join(f"{n} x {size}" for size, n in sorted(sizes.items(), key=lambda kv: -kv[1]))
    return f"executor {t['executorId']}: {tasks} tasks of stage 5, {lines} lines ({by_size})"


def _written_files(c: Ctx) -> str:
    def w(run: Ctx) -> str:
        (cmd,) = _nodes(run, 0, "Execute InsertIntoHadoopFsRelationCommand")
        return f"{_metric(cmd, 'number of written files')} files, {_metric(cmd, 'written output')}"
    return f"{w(c.runs['last_good'])} → {w(c)}"


S02 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_app_duration(c)}",
    "E2": lambda c: f"{fmt_duration(_job_ms(c.runs['last_good'], 3))} → {fmt_duration(_job_ms(c, 3))}",
    "E3": lambda c: f"{_stage_row(c.runs['last_good'], 5)} → {_stage_row(c, 5)}",
    "E4": lambda c: _uniform_durations(c, 5),
    "E5": lambda c: f"{_shuffle_read_median(c.runs['last_good'], 5)} → {_shuffle_read_median(c, 5)}",
    "E6": _spill_everywhere,
    "E7": _peak_memory,
    "E8": _waves,
    "E9": _same_input,
    "E10": _exchange_partitions,
    "E11": lambda c: _sql_metric_text(_join_input_sort(c), "spill size"),
    "E12": _conf_diff,
    "E13": _task_time,
    "E14": _executor_spill_log,
    "E15": _written_files,
}

# ---------------------------------------------------------------------------- scenario 09 (bad-node straggler)

BIG_STAGES = (2, 5, 6, 9)  # events scan, join + write, the two aggregations' map stages
TASK_STAGES = (2, 5, 6, 8, 9, 11)  # every stage the slow executor ran tasks in


def _executors(c: Ctx) -> list[dict]:
    return [e for e in c.get("allexecutors") if e["id"] != "driver"]


def _host(e: dict) -> str:
    return e["hostPort"].rsplit(":", 1)[0]


def _slow_executor(c: Ctx) -> dict:
    """The executor whose stage-2 tasks are the slowest (the learner's suspect)."""
    eid = _straggler(c, 2)["executorId"]
    return next(e for e in _executors(c) if e["id"] == eid)


def _stage_durations(c: Ctx) -> str:
    g = c.runs["last_good"]
    return ", ".join(f"stage {sid}: {fmt_duration(_stage_ms(g.stage(sid)))} → {fmt_duration(_stage_ms(c.stage(sid)))}"
                     for sid in BIG_STAGES)


def _straggler_durations(c: Ctx) -> str:
    med, mx = _summary(c, 2, "0.5,1.0")["duration"]
    return (f"median {fmt_duration(med)}, max {fmt_duration(mx)} (REST: {secs(med)} / {secs(mx)}, "
            f"{mx / med:.0f}x the median)")


def _normal_input(c: Ctx) -> str:
    med, mx = _summary(c, 2, "0.5,1.0")["inputMetrics"]["bytesRead"]
    t = _straggler(c, 2)
    mine = t["taskMetrics"]["inputMetrics"]["bytesRead"]
    return (f"median {fmt_bytes_js(med)}, max {fmt_bytes_js(mx)}; the longest task (index {t['index']}) read "
            f"{fmt_bytes_js(mine)}")


def _longest_tasks(c: Ctx) -> str:
    tasks = sorted(c.hs.all_tasks(c.app_id, 2), key=lambda t: -t["duration"])
    ex = _slow_executor(c)
    n = next(i for i, t in enumerate(tasks) if t["executorId"] != ex["id"])
    durs = [t["duration"] for t in tasks[:n]]
    nxt = tasks[n]
    return (f"the {n} longest tasks all ran on executor {ex['id']} ({_host(ex)}), {secs(min(durs))} to "
            f"{secs(max(durs))}; the next one: {secs(nxt['duration'])} (executor {nxt['executorId']})")


def _stage2_by_executor(c: Ctx) -> str:
    st = c.get("stages/2/0")
    st = st[0] if isinstance(st, list) else st
    ex = _slow_executor(c)
    summ = st["executorSummary"]
    mine = summ[ex["id"]]
    others = [v for k, v in summ.items() if k != ex["id"]]
    n = sorted(v["succeededTasks"] for v in others)
    t = sorted(v["taskTime"] for v in others)
    return (f"executor {ex['id']}: {mine['succeededTasks']} tasks, {fmt_duration(mine['taskTime'])}; the other "
            f"{len(others)}: {n[0]}–{n[-1]} tasks, {fmt_duration(t[0])}–{fmt_duration(t[-1])}")


def _every_stage(c: Ctx) -> str:
    """In each stage it ran tasks in, the slow executor's tasks are the longest ones (medians compared)."""
    import statistics

    ex = _slow_executor(c)
    parts = []
    for sid in TASK_STAGES:
        tasks = sorted(c.hs.all_tasks(c.app_id, sid), key=lambda t: -t["duration"])
        mine = [t["duration"] for t in tasks if t["executorId"] == ex["id"]]
        rest = [t["duration"] for t in tasks if t["executorId"] != ex["id"]]
        top = all(t["executorId"] == ex["id"] for t in tasks[:len(mine)])
        parts.append(f"stage {sid}: {len(mine)}{'' if top else ' (not all longest)'}, median "
                     f"{secs(statistics.median(mine))} vs {secs(statistics.median(rest))}")
    return "; ".join(parts)


def _executors_tab(c: Ctx) -> str:
    ex = _slow_executor(c)
    others = [e for e in _executors(c) if e["id"] != ex["id"]]
    n = sorted(e["completedTasks"] for e in others)
    return (f"executor {ex['id']}: {ex['completedTasks']} tasks, {fmt_duration(ex['totalDuration'])} task time, "
            f"{fmt_bytes(ex['totalInputBytes'])} input; the other {len(others)}: {n[0]}–{n[-1]} tasks, "
            f"{fmt_duration(min(e['totalDuration'] for e in others))}–"
            f"{fmt_duration(max(e['totalDuration'] for e in others))}")


def _late_registration(c: Ctx) -> str:
    from datetime import UTC, datetime

    ex = _slow_executor(c)
    adds = sorted(_ts(e["addTime"]) for e in _executors(c) if e["id"] != ex["id"])

    def hms(ms: float) -> str:
        return datetime.fromtimestamp(ms / 1000, UTC).strftime("%H:%M:%S")
    mine = _ts(ex["addTime"])
    return (f"executor {ex['id']} at {hms(mine)} UTC, the other 39 between {hms(adds[0])} and {hms(adds[-1])} "
            f"({(mine - adds[-1]) / 1000:.0f} s later)")


def _gc_slow(c: Ctx) -> str:
    ex = _slow_executor(c)
    others = [e["totalGCTime"] / e["totalDuration"] for e in _executors(c) if e["id"] != ex["id"]]
    return (f"executor {ex['id']}: {100 * ex['totalGCTime'] / ex['totalDuration']:.1f} %; the others "
            f"{100 * min(others):.1f} % – {100 * max(others):.1f} %")


def _rack_neighbours(c: Ctx) -> str:
    """The ticket's switch work was on rack04 = wn061–wn080: the slow executor's neighbours there are fine."""
    ex = _slow_executor(c)
    rack = sorted((e for e in _executors(c) if e["id"] != ex["id"] and 61 <= int(_host(e)[2:5]) <= 80),
                  key=lambda e: int(e["id"]))
    n = sorted(e["completedTasks"] for e in rack)
    return f"{len(rack)} executors on wn061–wn080 besides executor {ex['id']}: {n[0]}–{n[-1]} tasks each"


def _last_good_hosts(c: Ctx) -> str:
    ex = _slow_executor(c)
    host = _host(ex)
    g = _executors(c.runs["last_good"])
    on = [e["id"] for e in g if _host(e) == host]
    return (f"{len(g)} executors on {len({_host(e) for e in g})} hosts, "
            f"{'executor ' + ', '.join(on) if on else 'none'} on {host.split('.')[0]}")


def _same_conf(c: Ctx) -> str:
    diff = _conf_diff(c)
    props = dict(c.get("environment")["sparkProperties"])
    spec = props.get("spark.speculation", "not set")
    return f"{'no property differs' if not diff else diff}; spark.speculation: {spec}"


def _slow_startup_log(c: Ctx) -> str:
    """The slow executor's stderr against a healthy one's (executor 1): JVM start to registration, and the
    CodeGenerator times of its first tasks."""
    import requests

    def stats(e: dict) -> tuple[float, float]:
        html = requests.get(e["executorLogs"]["stderr"].replace("start=-4096", "start=0"), timeout=60).text
        start = re.search(r"(\d\d:\d\d:\d\d) INFO CoarseGrainedExecutorBackend: Started daemon", html).group(1)
        reg = re.search(r"(\d\d:\d\d:\d\d) INFO YarnCoarseGrainedExecutorBackend: Successfully registered", html)
        h1, m1, s1 = map(int, start.split(":"))
        h2, m2, s2 = map(int, reg.group(1).split(":"))
        gen = [float(x) for x in re.findall(r"Code generated in ([0-9.]+) ms", html)]
        return (h2 * 3600 + m2 * 60 + s2) - (h1 * 3600 + m1 * 60 + s1), max(gen)
    ex = _slow_executor(c)
    one = next(e for e in _executors(c) if e["id"] == "1")
    (a, ga), (b, gb) = stats(ex), stats(one)
    return (f"executor {ex['id']}: {a:.0f} s from 'Started daemon' to 'Successfully registered with driver', "
            f"slowest 'Code generated in' {ga:,.0f} ms; executor 1: {b:.0f} s, {gb:,.0f} ms")


S09 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_app_duration(c)}",
    "E2": _stage_durations,
    "E3": _straggler_durations,
    "E4": _normal_input,
    "E5": _longest_tasks,
    "E6": _stage2_by_executor,
    "E7": _every_stage,
    "E8": _executors_tab,
    "E9": _late_registration,
    "E10": _gc_slow,
    "E11": _rack_neighbours,
    "E12": _last_good_hosts,
    "E13": _same_conf,
    "E14": _slow_startup_log,
}

# ---------------------------------------------------------------------------- scenario 05 (missed broadcast join)


def _below(q: dict, node: dict, name: str) -> dict:
    """Follow a node's first input down the plan graph (through codegen wrappers, sorts, reads) to `name`."""
    by_id = {n["nodeId"]: n for n in q["nodes"]}
    while node["nodeName"] != name:
        node = by_id[next(e["fromId"] for e in q["edges"] if e["toId"] == node["nodeId"])]
    return node


def _join_inputs(q: dict, join: dict) -> list[dict]:
    """The nodes feeding a join (its two sides), in the order of the graph's edges."""
    by_id = {n["nodeId"]: n for n in q["nodes"]}
    return [by_id[e["fromId"]] for e in q["edges"] if e["toId"] == join["nodeId"]]


def _page_scan(c: Ctx) -> dict:
    return min(_nodes(c, 0, "Scan parquet "), key=_rows)


def _joins(c: Ctx) -> str:
    def names(run: Ctx) -> str:
        q = _sql(run, 0)
        joins = sorted((n for n in q["nodes"] if n["nodeName"].endswith("Join")), key=lambda n: -n["nodeId"])
        return " + ".join(n["nodeName"] for n in joins)  # leaf side first: the page catalog join
    return f"{names(c.runs['last_good'])} → {names(c)}"


def _page_catalog_scan(c: Ctx) -> str:
    def row(run: Ctx) -> str:
        s = _page_scan(run)
        n = int(_metric(s, "number of files read"))
        return f"{n} file{'s' if n != 1 else ''}, {_metric(s, 'size of files read')}, {_rows(s):,} rows"
    return f"{row(c.runs['last_good'])} → {row(c)}"


def _page_catalog_exchange(c: Ctx) -> str:
    (b,) = _nodes(c.runs["last_good"], 0, "BroadcastExchange")
    pages = _page_scan(c)
    ex = next(x for x in _nodes(c, 0, "Exchange") if _rows_metric(x, "records read") == _rows(pages))
    return (f"BroadcastExchange: {_metric(b, 'data size')}, {_rows(b):,} rows → Exchange: {_metric(ex, 'data size')} "
            f"in {_metric(ex, 'number of partitions')} partitions")


def _page_join_events_exchange(c: Ctx) -> str:
    """The Exchange on the events side of the page catalog's SortMergeJoin (the incident's first join)."""
    q = _sql(c, 0)
    smj = max((n for n in q["nodes"] if n["nodeName"] == "SortMergeJoin"), key=lambda n: n["nodeId"])  # leaf side
    pages = _page_scan(c)
    ex = next(x for x in (_below(q, k, "Exchange") for k in _join_inputs(q, smj))
              if _rows_metric(x, "records read") != _rows(pages))
    return (f"{_rows_metric(ex, 'records read'):,} records, data size {_metric(ex, 'data size')}, "
            f"shuffle bytes written {_metric(ex, 'shuffle bytes written')}")


def _event_stage_writes(c: Ctx) -> str:
    g = c.runs["last_good"]
    big = 50 << 30

    def row(run: Ctx) -> str:
        st = [s for s in run.stages if s["status"] == "COMPLETE" and s["shuffleWriteBytes"] > big]
        return " + ".join(f"stage {s['stageId']} {fmt_bytes(s['shuffleWriteBytes'])}"
                          for s in sorted(st, key=lambda s: s["stageId"]))
    return f"{row(g)} → {row(c)}"


def _longest_page_join_tasks(c: Ctx) -> str:
    tasks = sorted(c.hs.all_tasks(c.app_id, 5), key=lambda t: -t["duration"])[:5]

    def read(t: dict) -> int:
        m = t["taskMetrics"]["shuffleReadMetrics"]
        return m["remoteBytesRead"] + m["localBytesRead"]
    execs = {t["executorId"] for t in tasks}
    return (", ".join(f"{fmt_duration(t['duration'])} ({fmt_bytes_js(read(t))})" for t in tasks)
            + f", on {len(execs)} different executors")


def _page_join_spill(c: Ctx) -> str:
    st = c.stage(5)
    n = sum(1 for t in c.hs.all_tasks(c.app_id, 5) if t["taskMetrics"]["diskBytesSpilled"] > 0)
    return (f"{fmt_bytes(st['memoryBytesSpilled'])} / {fmt_bytes(st['diskBytesSpilled'])}, "
            f"from {n} of {st['numTasks']:,} tasks")


def _same_events(c: Ctx) -> str:
    good = max(_nodes(c.runs["last_good"], 0, "Scan parquet "), key=_rows)
    bad = max(_nodes(c, 0, "Scan parquet "), key=_rows)
    g, b = _rows(good), _rows(bad)
    return f"{g:,} → {b:,} rows ({100 * (b - g) / g:+.1f} %)"


def _straggler_spills(c: Ctx) -> str:
    """The longest task's spill lines in its executor's stderr (through the NodeManager log link). The
    ShuffleExternalSorter lines name the task and its thread; the UnsafeExternalSorter lines of that thread
    between the task's start and end are its join sort's."""
    import requests

    t = _straggler(c, 5)
    ex = next(e for e in c.get("allexecutors") if e["id"] == t["executorId"])
    html = requests.get(ex["executorLogs"]["stderr"].replace("start=-4096", "start=0"), timeout=60).text
    lines = html.splitlines()
    start = next(i for i, ln in enumerate(lines) if f"(TID {t['taskId']})" in ln and "Running task" in ln)
    end = next(i for i, ln in enumerate(lines) if f"(TID {t['taskId']})" in ln and "Finished task" in ln)
    shuffle = [re.search(r"on Thread (\d+) spilling sort data of (.+?) to disk", ln)
               for ln in lines[start:end] if f"ShuffleExternalSorter: Task {t['taskId']} on Thread" in ln]
    thread = shuffle[0].group(1)
    sort = [re.search(r"spilling sort data of (.+?) to disk", ln) for ln in lines[start:end]
            if f"UnsafeExternalSorter: Thread {thread} spilling" in ln]
    return (f"TID {t['taskId']} (Thread {thread}): {len(sort)} x UnsafeExternalSorter ({sort[0].group(1)}), "
            f"then {len(shuffle)} x ShuffleExternalSorter ({shuffle[0].group(2)})")


def _page_join_rows(c: Ctx) -> str:
    """Rows into the page catalog's SortMergeJoin from the events side, and rows out of it."""
    q = _sql(c, 0)
    smj = max((n for n in q["nodes"] if n["nodeName"] == "SortMergeJoin"), key=lambda n: n["nodeId"])
    pages = _page_scan(c)
    ex = next(x for x in (_below(q, k, "Exchange") for k in _join_inputs(q, smj))
              if _rows_metric(x, "records read") != _rows(pages))
    return f"{_rows_metric(ex, 'records read'):,} events in → {_rows(smj):,} rows out"


def _customer_join(c: Ctx) -> str:
    """The customers join + write: stage 5 of the last good run, stage 10 of the incident."""
    return f"{_stage_row(c.runs['last_good'], 5)} → {_stage_row(c, 10)}"


S05 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_app_duration(c)}",
    "E2": lambda c: f"{_sql_durations(c.runs['last_good'])} → {_sql_durations(c)}",
    "E3": lambda c: _stage_row(c, 5),
    "E4": lambda c: _durations(c, 5),
    "E5": lambda c: _shuffle_read_med_max(c, 5),
    "E6": _longest_page_join_tasks,
    "E7": _page_join_spill,
    "E8": _joins,
    "E9": _page_catalog_scan,
    "E10": _page_catalog_exchange,
    "E11": _event_stage_writes,
    "E12": _page_join_events_exchange,
    "E13": _conf_diff,
    "E14": _customer_join,
    "E15": _same_events,
    "E16": _health,
    "E17": _straggler_spills,
    "E18": _page_join_rows,
    "E19": _tail_wait,
}

# ---------------------------------------------------------------------------- scenario 03

PMEM = re.compile(r"Container killed by YARN for exceeding physical memory limits\. ([0-9.]+) GB of ([0-9.]+) GB")


def _attempt_durations(c: Ctx) -> str:
    att = sorted(c.hs.get(f"applications/{c.app_id}")["attempts"], key=lambda a: int(a["attemptId"]))
    return ", ".join(f"attempt {a['attemptId']}: {fmt_duration(a['duration'])}" for a in att)


def _failed_job(a: Ctx) -> dict:
    return next(j for j in a.get("jobs") if j["status"] == "FAILED")


def _failed_jobs(c: Ctx) -> str:
    out = []
    for att, a in c.attempts.items():
        jobs = a.get("jobs")
        j = _failed_job(a)
        out.append(f"attempt {att}: {len(jobs)} jobs, job {j['jobId']} FAILED ({j['numCompletedTasks']:,}/"
                   f"{j['numTasks']:,} tasks succeeded, {j['numFailedTasks']} failed, {j['numKilledTasks']} killed)")
    return "; ".join(out)


def _abort_reason(c: Ctx) -> str:
    """The failed stage's Failure Reason, first line, as the Stages tab shows it."""
    a = c.attempts["1"]
    st = next(s for s in a.stages if s["status"] == "FAILED")
    return st["failureReason"].split("\n")[0]


def _failed_task_reasons(c: Ctx) -> str:
    out = []
    for att, a in c.attempts.items():
        st = next(s for s in a.stages if s["status"] == "FAILED")
        tasks = a.tasks(st["stageId"])
        failed = [t for t in tasks if t["status"] == "FAILED"]
        pmem = sum(1 for t in failed if PMEM.search(t.get("errorMessage", "")))
        killed = [t for t in tasks if t["status"] == "KILLED"]
        stage_cancelled = sum(1 for t in killed if "Stage cancelled" in t.get("errorMessage", ""))
        out.append(f"attempt {att}: {len(failed)} FAILED, {pmem} of them pmem kills; {len(killed)} KILLED by "
                   f"'Stage cancelled' ({stage_cancelled})")
    return "; ".join(out)


def _retries(c: Ctx) -> str:
    a = c.attempts["1"]
    st = next(s for s in a.stages if s["status"] == "FAILED")
    per: dict[int, int] = {}
    for t in a.tasks(st["stageId"]):
        if t["status"] == "FAILED":
            per[t["index"]] = per.get(t["index"], 0) + 1
    counts = collections.Counter(per.values())
    return ", ".join(f"{counts[k]} {'index' if counts[k] == 1 else 'indices'} failed {k}x" for k in sorted(counts))


def _executor_churn(c: Ctx) -> str:
    out = []
    for att, a in c.attempts.items():
        ex = [e for e in a.get("allexecutors") if e["id"] != "driver"]
        top = max(int(e["id"]) for e in ex)
        dead = [e for e in ex if not e["isActive"]]
        out.append(f"attempt {att}: executors 1–{top}, {len(ex) - len(dead)} active at the end, "
                   f"{len(dead)} dead listed")
    return "; ".join(out)


def _dead_reasons(c: Ctx) -> str:
    used = []
    for a in c.attempts.values():
        for e in a.get("allexecutors"):
            m = PMEM.search(e.get("removeReason") or "")
            if m:
                used.append(float(m.group(1)))
                limit = m.group(2)
    return f"every dead executor: pmem kill, {min(used):.1f}–{max(used):.1f} GB of {limit} GB"


def _heap_peaks(c: Ctx) -> str:
    def peak(a: Ctx) -> float:
        return max(e["peakMemoryMetrics"]["JVMHeapMemory"] for e in a.get("allexecutors")
                   if e["id"] != "driver" and e.get("peakMemoryMetrics"))
    return (f"last good {fmt_bytes(peak(c.runs['last_good']))}, incident {fmt_bytes(peak(c.attempts['1']))} "
            f"/ {fmt_bytes(peak(c.attempts['2']))} (heap 16 GiB)")


def _dist_diff(c: Ctx) -> str:
    good = dict(c.runs["last_good"].get("environment")["sparkProperties"])
    bad = dict(c.attempts["1"].get("environment")["sparkProperties"])
    diff = sorted(k for k in set(good) | set(bad) if good.get(k) != bad.get(k)
                  and not k.startswith(("spark.app.", "spark.yarn.app.", "spark.driver.port", "spark.driver.host"))
                  and "PROXY_URI_BASES" not in k and "log.dir" not in k)
    over = bad.get("spark.executor.memoryOverhead", "not set")
    return "; ".join(f"{k}: {bad.get(k, 'not set').rsplit('/', 1)[-1]}" for k in diff) + \
        f"; spark.executor.memoryOverhead: {over}"


def _udf_in_plan(c: Ctx) -> str:
    """The SQL tab, query 0: the events-side Project's description in the plan graph (node details), and the
    events scan's ReadSchema in the plan text (Details)."""
    def page(a: Ctx) -> str:
        base = a.hs.base.removesuffix("/api/v1")
        return html.unescape(requests.get(f"{base}/history/{a.app_id}/{a.attempt or '1'}/SQL/execution/?id=0",
                                          timeout=60).text)

    def read_schema(a: Ctx) -> str:
        text = a.get("sql/0", planDescription="true")["planDescription"]
        return re.search(r"\(1\) Scan parquet.*?ReadSchema: (struct<[^>]*>)", text, re.S).group(1)

    udf = re.findall(r"geoip_city\(ip_address#\d+\) AS geo_city#\d+", page(c.attempts["1"]))
    none = not re.search(r"geoip_city\(", page(c.runs["last_good"]))
    ip = ("ip_address" in read_schema(c.attempts["1"]), "ip_address" in read_schema(c.runs["last_good"]))
    return (f"incident: {udf[0]}; last good: {'none' if none else 'there too'}; ip_address in the events "
            f"scan's ReadSchema: incident {'yes' if ip[0] else 'no'}, last good {'yes' if ip[1] else 'no'}")


def _stderr(e: dict) -> str:
    return requests.get(e["executorLogs"]["stderr"].replace("start=-4096", "start=0"), timeout=60).text


def _killed_executor_log(c: Ctx) -> str:
    """The executor that ran the last straw (the abort's most recent failure)."""
    a = c.attempts["1"]
    eid = re.search(r"executor (\d+)\): ExecutorLostFailure", _abort_reason(c)).group(1)
    e = next(x for x in a.get("allexecutors") if x["id"] == eid)
    log = _stderr(e)
    tasks = len(re.findall(r"INFO Executor: Running task ", log))
    opened = len(re.findall(r"GeoIpCity: Opened IP database \./ip-intel-2026q4\.mmdb \(2\.0 GiB\) in MEMORY_MAPPED",
                            log))
    last = log.strip().splitlines()
    term = next((i for i, x in enumerate(last) if "RECEIVED SIGNAL TERM" in x), None)
    return (f"executor {eid}: {tasks} tasks, {opened} 'Opened IP database ... (2.0 GiB) in MEMORY_MAPPED mode', "
            f"{'ends with RECEIVED SIGNAL TERM' if term is not None else 'no SIGTERM'}")


def _am_logs(c: Ctx) -> str:
    out = []
    for att, a in c.attempts.items():
        d = next(e for e in a.get("allexecutors") if e["id"] == "driver")
        err = _stderr(d)
        final = re.search(r"Final app status: (\w+), exitCode: (\d+)", err)
        unreg = "Unregistering ApplicationMaster with FAILED" in err
        out.append(f"attempt {att}: Final app status: {final.group(1)}, exitCode: {final.group(2)}"
                   + (", Unregistering ApplicationMaster with FAILED" if unreg else ", no unregister"))
    return "; ".join(out)


def _am_stdout(c: Ctx) -> str:
    d = next(e for e in c.attempts["1"].get("allexecutors") if e["id"] == "driver")
    out = html.unescape(requests.get(d["executorLogs"]["stdout"].replace("start=-4096", "start=0"), timeout=60).text)
    line = re.search(r'File ".*/(daily_enrichment\.py)", line (\d+), in <module>', out)
    err = re.search(r"py4j\.protocol\.Py4JJavaError: (An error occurred while calling o\d+\.parquet\.)", out)
    return f"{line.group(1)} line {line.group(2)}: Py4JJavaError: {err.group(1)}"


S03 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_attempt_durations(c)}",
    "E2": _failed_jobs,
    "E3": _abort_reason,
    "E4": _failed_task_reasons,
    "E5": _retries,
    "E6": _executor_churn,
    "E7": _dead_reasons,
    "E8": _heap_peaks,
    "E9": _dist_diff,
    "E10": _udf_in_plan,
    "E11": _killed_executor_log,
    "E12": _am_logs,
    "E13": _am_stdout,
}


# ---------------------------------------------------------------------------- scenario 12 (fetch failures)


def _attempts(c: Ctx) -> list[dict]:
    return sorted((s for s in c.stages if s["status"] != "SKIPPED"), key=lambda s: (s["stageId"], s["attemptId"]))


def _failed_stage(c: Ctx) -> dict:
    return next(s for s in c.stages if s["status"] == "FAILED")


def _errors(c: Ctx, s: dict) -> collections.Counter:
    """The task table's Errors column of one stage attempt, by failure kind."""
    out: collections.Counter = collections.Counter()
    for t in c.tasks(s["stageId"], s["attemptId"]):
        msg = t.get("errorMessage") or ""
        if msg:
            out[msg.split("(", 1)[0].split(" ", 1)[0]] += 1
    return out


def _job_with_failed_stage(c: Ctx) -> str:
    good, bad = c.runs["last_good"], c
    st = _failed_stage(bad)
    job = next(j for j in bad.get("jobs") if st["stageId"] in j["stageIds"])
    ref = next(j for j in good.get("jobs") if j["jobId"] == job["jobId"])

    def dur(j):
        return _ts(j["completionTime"]) - _ts(j["submissionTime"])
    return (f"job {job['jobId']}: {fmt_duration(dur(ref))} → {fmt_duration(dur(job))}, "
            f"{job['numFailedStages']} failed stage, {job['numSkippedStages']} skipped")


def _failed_stage_row(c: Ctx) -> str:
    st = _failed_stage(c)
    err = _errors(c, st)
    return (f"stage {st['stageId']} attempt {st['attemptId']} FAILED: {st['numCompleteTasks']:,} of "
            f"{st['numTasks']:,} tasks succeeded, {err['FetchFailed']} FetchFailed, "
            f"{err['ExecutorLostFailure']} ExecutorLostFailure; "
            f"{st['failureReason'].splitlines()[0]}")


def _retry_attempts(c: Ctx) -> str:
    """Every stage that ran more than once (or ran though its job listed it as skipped), by attempt."""
    by: dict[int, list[dict]] = {}
    for s in _attempts(c):
        by.setdefault(s["stageId"], []).append(s)
    skipped = {s["stageId"] for s in c.stages if s["status"] == "SKIPPED"}
    rows = []
    for sid, atts in sorted(by.items()):
        if len(atts) > 1 or sid in skipped or atts[0]["attemptId"] > 0:
            rows.append(f"{sid}: " + " + ".join(f"{a['attemptId']}:{a['numTasks']:,}" for a in atts))
    return "; ".join(rows)


def _map_stage_losses(c: Ctx) -> str:
    """The events map stage: the History Server counts a Resubmitted TaskEnd as a failed task of the stage but keeps
    the task's row as SUCCESS; the AM log names each one ("Resubmitted ShuffleMapTask(S, P)")."""
    st = max((s for s in _attempts(c) if s["attemptId"] == 0 and s["shuffleWriteBytes"] > 0),
             key=lambda s: s["numTasks"])
    err = _errors(c, st)
    resub = len(re.findall(rf"INFO DAGScheduler: Resubmitted ShuffleMapTask\({st['stageId']}, \d+\), so marking it "
                           r"as still running\.", _driver_stderr(c)))
    return (f"stage {st['stageId']}: {st['numCompleteTasks']:,} succeeded for {st['numTasks']:,} partitions, "
            f"{st['numFailedTasks']} failed: {err['ExecutorLostFailure']} ExecutorLostFailure in the task table, "
            f"{resub} \"Resubmitted ShuffleMapTask({st['stageId']}, …)\" in the AM log")


def _first_fetch_failure(c: Ctx) -> dict:
    st = _failed_stage(c)
    tasks = [t for t in c.tasks(st["stageId"], st["attemptId"])
             if (t.get("errorMessage") or "").startswith("FetchFailed")]
    return min(tasks, key=lambda t: (_ts(t["launchTime"]) + t["duration"], t["taskId"]))


def _fetch_failed_task(c: Ctx) -> str:
    t = _first_fetch_failure(c)
    head = t["errorMessage"].split(", message=", 1)[0]
    return f"task {t['index']}.{t['attempt']} (TID {t['taskId']}) on executor {t['executorId']}: {head}"


def _dead_executor_of(c: Ctx) -> dict:
    eid = re.search(r"BlockManagerId\((\d+),", _first_fetch_failure(c)["errorMessage"]).group(1)
    return next(e for e in c.get("allexecutors") if e["id"] == eid)


def _the_dead_executor(c: Ctx) -> str:
    e = _dead_executor_of(c)
    return f"executor {e['id']} ({_host(e)}), removed {e['removeTime'][11:19]}: {e['removeReason']}"


def _preempted(c: Ctx) -> str:
    execs = [e for e in c.get("allexecutors") if e["id"] != "driver"]
    dead = [e for e in execs if not e["isActive"]]
    pre = [e for e in dead if e["removeReason"].endswith("was preempted.")]
    times = sorted(e["removeTime"][11:19] for e in pre)
    return (f"{len(execs)} executors, {len(dead)} dead, {len(pre)} \"was preempted.\" "
            f"({times[0]}–{times[-1]}), no replacement")


def _shuffle_service(c: Ctx) -> str:
    env = c.get("environment")
    spark = dict(env["sparkProperties"])
    hadoop = dict(env["hadoopProperties"])
    return (f"spark.shuffle.service.enabled={spark.get('spark.shuffle.service.enabled', '(not set)')}; "
            f"yarn.nodemanager.aux-services={hadoop['yarn.nodemanager.aux-services']}; "
            f"yarn.resourcemanager.scheduler.monitor.enable={hadoop['yarn.resourcemanager.scheduler.monitor.enable']}")


def _same_conf_both(c: Ctx) -> str:
    good = dict(c.runs["last_good"].get("environment")["sparkProperties"])
    bad = dict(c.get("environment")["sparkProperties"])
    skip = ("spark.app.", "spark.yarn.app.", "spark.driver.host", "spark.driver.port", "spark.ui.",
            "spark.org.apache.hadoop.yarn.server.webproxy")
    diff = sorted(k for k in set(good) | set(bad) if good.get(k) != bad.get(k) and not k.startswith(skip))
    return f"{len(diff)} differences: " + ", ".join(diff) if diff else "same submit options"


def _last_good_health(c: Ctx) -> str:
    g = c.runs["last_good"]
    execs = [e for e in g.get("allexecutors") if e["id"] != "driver"]
    failed = sum(s["numFailedTasks"] for s in g.stages)
    retries = sum(1 for s in g.stages if s["attemptId"] > 0)
    return (f"{len(execs)} executors, {sum(1 for e in execs if not e['isActive'])} dead, {failed} failed tasks, "
            f"{retries} stage retries")


def _driver_stderr(c: Ctx) -> str:
    d = next(e for e in c.get("allexecutors") if e["id"] == "driver")
    return html.unescape(_stderr(d))


def _am_fetch_lines(c: Ctx) -> str:
    err = _driver_stderr(c)
    eid = _dead_executor_of(c)["id"]
    lost = re.search(rf"INFO DAGScheduler: (Shuffle files lost for executor: {eid} \(epoch \d+\))", err).group(1)
    resub = re.search(r"INFO DAGScheduler: (Resubmitting ShuffleMapStage \d+ \([^)]*\) and ResultStage \d+ "
                      r"\([^)]*\) due to fetch failure)", err).group(1)
    pre = len(re.findall(r"INFO YarnAllocator: Completed container \S+ on host: \S+ \(state: COMPLETE, exit "
                         r"status: -102\)", err))
    return f"{pre} containers with exit status -102; {lost}; {resub}"


def _executor_dead_log(c: Ctx) -> str:
    t = _first_fetch_failure(c)
    e = next(x for x in c.get("allexecutors") if x["id"] == t["executorId"])
    err = html.unescape(_stderr(e))
    dead = _dead_executor_of(c)
    m = re.search(r"ERROR RetryingBlockTransferor: Exception while beginning fetch of (\d+) outstanding blocks.*?\n"
                  r"(org\.apache\.spark\.ExecutorDeadException: [^\n]*)", err)
    n = len(re.findall(rf"ERROR ShuffleBlockFetcherIterator: Failed to get block\(s\) from {re.escape(_host(dead))}",
                       err))
    return f"{m.group(2)} ({m.group(1)} outstanding blocks; {n} \"Failed to get block(s)\" lines in this log)"


S12 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_app_duration(c)}",
    "E2": _job_with_failed_stage,
    "E3": _failed_stage_row,
    "E4": _retry_attempts,
    "E5": _map_stage_losses,
    "E6": _fetch_failed_task,
    "E7": _the_dead_executor,
    "E8": _preempted,
    "E9": _shuffle_service,
    "E10": _same_conf_both,
    "E11": _last_good_health,
    "E12": _am_fetch_lines,
    "E13": _executor_dead_log,
}


# ---------------------------------------------------------------------------- scenario 06 (partition pruning)


def _events_scan(c: Ctx) -> dict:
    """The events scan of the enrichment query: the Scan node with "number of partitions read" that is not
    the customers' or the page catalog's (both unpartitioned)."""
    return next(n for n in _nodes(c, 0, "Scan parquet ") if any(m["name"] == "number of partitions read"
                                                                 for m in n["metrics"]))


def _events_filter(c: Ctx) -> dict:
    """The Filter right above the events scan (the plan graph's edges: child → parent)."""
    q = _sql(c, 0)
    scan = _events_scan(c)
    parent = next(e["toId"] for e in q["edges"] if e["fromId"] == scan["nodeId"])
    while True:
        node = next(n for n in q["nodes"] if n["nodeId"] == parent)
        if node["nodeName"] == "Filter":
            return node
        parent = next(e["toId"] for e in q["edges"] if e["fromId"] == parent)


def _job_of_stage(c: Ctx, sid: int) -> dict:
    return next(j for j in c.get("jobs") if sid in j["stageIds"])


def _scan_job(c: Ctx) -> str:
    g = c.runs["last_good"]
    jg, jb = _job_of_stage(g, 2), _job_of_stage(c, 2)
    return (f"job {jb['jobId']}: {fmt_duration(_job_ms(g, jg['jobId']))} → {fmt_duration(_job_ms(c, jb['jobId']))}; "
            f"the other jobs {fmt_duration(_other_jobs_ms(g, jg['jobId']))} → "
            f"{fmt_duration(_other_jobs_ms(c, jb['jobId']))}")


def _other_jobs_ms(c: Ctx, job_id: int) -> float:
    return sum(_job_ms(c, j["jobId"]) for j in c.get("jobs") if j["jobId"] != job_id)


def _scan_stage(c: Ctx) -> str:
    g = c.runs["last_good"]

    def row(x: Ctx) -> str:
        s = x.stage(2)
        return f"{s['numTasks']:,} tasks, {fmt_bytes(s['inputBytes'])} / {s['inputRecords']:,} records in"

    return f"{row(g)} → {row(c)}"


def _scan_stage_summary(c: Ctx) -> str:
    """Stage 2's Summary Metrics, median: input size and shuffle write records per task."""
    g = c.runs["last_good"]

    def med(x: Ctx) -> tuple[str, int]:
        q = x.get("stages/2/0/taskSummary", quantiles="0.5")
        return fmt_bytes_js(q["inputMetrics"]["bytesRead"][0]), int(q["shuffleWriteMetrics"]["writeRecords"][0])

    (gi, gw), (bi, bw) = med(g), med(c)
    return f"median input {gi} → {bi}, median shuffle write records {gw:,} → {bw:,}"


def _scan_node(c: Ctx) -> str:
    """The events Scan node's driver metrics: partitions read / files read / size of files read."""
    def row(x: Ctx) -> str:
        n = _events_scan(x)
        parts = _metric(n, "number of partitions read")
        return (f"{parts} partition{'' if parts == '1' else 's'} / {_metric(n, 'number of files read')} files / "
                f"{_metric(n, 'size of files read')}")

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _scan_to_filter(x: Ctx) -> str:
    scan, filt = _rows(_events_scan(x)), _rows(_events_filter(x))
    return f"{scan:,} → {filt:,} rows ({filt / scan:.1%} kept)"


def _plan_block(x: Ctx, n: int) -> str:
    desc = x.get("sql/0", details="true", planDescription="true")["planDescription"]
    return desc.split(f"\n({n}) ", 1)[1].split("\n\n", 1)[0]


def _scan_details(c: Ctx) -> str:
    """The events scan's block in the query's Details (formatted explain), incident: what it lists and pushes."""
    block = _plan_block(c, 1)
    loc = re.search(r"Location: (InMemoryFileIndex \[[^\]]*\])", block).group(1)
    pushed = re.search(r"PushedFilters: \[([^\]]*)\]", block).group(1)
    ranges = ", ".join(p for p in pushed.split(", ") if p.startswith(("GreaterThan", "LessThan")))
    part = re.search(r"PartitionFilters: (\[[^\]]*\])", block)
    return f"{loc}; PartitionFilters: {part.group(1) if part else 'none'}; PushedFilters include {ranges}"


def _last_good_scan_details(c: Ctx) -> str:
    block = _plan_block(c.runs["last_good"], 1)
    loc = re.search(r"Location: (InMemoryFileIndex \[[^\]]*\])", block).group(1)
    part = re.search(r"PartitionFilters: (\[[^\]]*\])", block)
    return f"{loc}; PartitionFilters: {part.group(1) if part else 'none'}"


def _derived_dt(c: Ctx) -> str:
    """The Project above the events scan's Filter (formatted explain, final plan): the dt the job writes."""
    block = _plan_block(c, 4)
    return re.search(r"(cast\(event_ts#\d+ as date\) AS dt#\d+)", block).group(1)


def _pruning_log(c: Ctx) -> str:
    """The driver's log: the root listing, FileSourceStrategy's partition filters, and whether anything was
    pruned (`InMemoryFileIndex: Selected N partitions out of M`)."""
    def scan_lines(x: Ctx) -> tuple[str, str, int]:
        err = _driver_stderr(x)
        took = re.search(r"INFO InMemoryFileIndex: (It took \d+ ms to list leaf files for 1 paths\.)", err).group(1)
        prune = re.search(r"INFO DataSourceStrategy: (Pruning directories with: [^\n]*)", err).group(1)
        return took, prune.rstrip(), len(re.findall(r"INFO InMemoryFileIndex: Selected \d+ partitions", err))

    (gt, _, _), (bt, bp, bs) = scan_lines(c.runs["last_good"]), scan_lines(c)
    took_good = re.search(r"\d+ ms", gt).group(0)
    prune = f"\"{bp}\" with nothing after it" if bp.endswith(":") else f"\"{bp}\""
    selected = "no" if bs == 0 else str(bs)
    return f"\"{bt}\" (last good: {took_good}); {prune}; {selected} \"Selected … partitions\" line"


def _days_read(c: Ctx) -> str:
    """One stage-2 executor's stderr: the partition directories its tasks read files of."""
    e = next(x for x in c.get("allexecutors") if x["id"] == "1")
    err = html.unescape(_stderr(e))
    days = sorted(set(re.findall(r"INFO FileScanRDD: Reading File path: \S+/web\.db/events/dt=([\d-]+)/", err)))
    return f"executor 1 read files of {len(days)} dt partitions ({days[0]} … {days[-1]})"


def _written(c: Ctx) -> str:
    def rows(x: Ctx) -> int:
        (w,) = _nodes(x, 0, "Execute InsertIntoHadoopFsRelationCommand")
        return int(_metric(w, "number of output rows").replace(",", ""))

    g, b = rows(c.runs["last_good"]), rows(c)
    return f"{g:,} → {b:,} rows"


S06 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_app_duration(c)}",
    "E2": _scan_job,
    "E3": _scan_stage,
    "E4": _scan_stage_summary,
    "E5": _scan_node,
    "E6": _scan_to_filter,
    "E7": lambda c: _scan_to_filter(c.runs["last_good"]),
    "E8": _scan_details,
    "E9": _last_good_scan_details,
    "E10": _derived_dt,
    "E11": _same_conf_both,
    "E12": _pruning_log,
    "E13": _days_read,
    "E14": _written,
}


# ---------------------------------------------------------------------------- scenario 07 (exploding join)


def _join_job(c: Ctx) -> str:
    """The join + write job (the one with stage 5) and the events scan's job (stage 2), last good → incident."""
    g = c.runs["last_good"]
    out = []
    for sid in (5, 2):
        jg, jb = _job_of_stage(g, sid), _job_of_stage(c, sid)
        out.append(f"job {jb['jobId']}: {fmt_duration(_job_ms(g, jg['jobId']))} → "
                   f"{fmt_duration(_job_ms(c, jb['jobId']))}")
    return "; ".join(out)


def _events_input(c: Ctx) -> str:
    def row(x: Ctx) -> str:
        s = x.stage(2)
        return f"{fmt_bytes(s['inputBytes'])} / {s['inputRecords']:,} records"

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _join_stage_rows(c: Ctx) -> str:
    """Stage 5 (the join and the write): Shuffle Read records → Output records (size)."""
    def row(x: Ctx) -> str:
        s = x.stage(5)
        return (f"{s['shuffleReadRecords']:,} read → {s['outputRecords']:,} written "
                f"({fmt_bytes(s['outputBytes'])})")

    return f"last good {row(c.runs['last_good'])}; incident {row(c)}"


def _join_stage_median(c: Ctx) -> str:
    """Stage 5's Summary Metrics, median task: duration, shuffle read records, output records."""
    def row(x: Ctx) -> str:
        q = x.get("stages/5/0/taskSummary", quantiles="0.5")
        dur = fmt_duration(q["duration"][0])
        return (f"{dur}, {int(q['shuffleReadMetrics']['readRecords'][0]):,} → "
                f"{int(q['outputMetrics']['recordsWritten'][0]):,} records")

    return f"{row(c.runs['last_good'])}; {row(c)}"


def _s07_join_inputs(x: Ctx) -> tuple[int, int, int]:
    """(events rows, customer rows, output rows) of query 0's SortMergeJoin: its two Exchanges' records read."""
    (smj,) = _nodes(x, 0, "SortMergeJoin")
    exs = sorted((int(_metric(n, "records read").replace(",", "")) for n in _nodes(x, 0, "Exchange")), reverse=True)
    return exs[0], exs[1], _rows(smj)


def _smj_rows(c: Ctx) -> str:
    (ge, gc, go), (be, bc, bo) = _s07_join_inputs(c.runs["last_good"]), _s07_join_inputs(c)
    return f"events {be:,} + customers {bc:,} in → {bo:,} out (last good: {ge:,} + {gc:,} → {go:,})"


def _customers_scan(x: Ctx) -> dict:
    return next(n for n in _nodes(x, 0, "Scan parquet ") if "number of partitions read" not in
                {m["name"] for m in n["metrics"]} and _rows(n) > 1_000_000)


def _customers_scan_rows(c: Ctx) -> str:
    def row(x: Ctx) -> str:
        n = _customers_scan(x)
        return f"{_metric(n, 'number of files read')} files / {_metric(n, 'size of files read')} / {_rows(n):,} rows"

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _customers_scan_block(x: Ctx) -> str:
    desc = x.get("sql/0", details="true", planDescription="true")["planDescription"]
    return next(b for b in desc.split("\n\n") if "Scan parquet" in b.split("\n", 1)[0] and "customers" in b)


def _same_customers_read(c: Ctx) -> str:
    """The customers scan in the query's Details, both runs: where it reads and the columns it reads."""
    vals = set()
    for x in (c.runs["last_good"], c):
        b = _customers_scan_block(x)
        loc = re.search(r"Location: InMemoryFileIndex \[\S*/warehouse/([^\]]+)\]", b).group(1)
        vals.add(f"{loc}, ReadSchema {re.search(r'ReadSchema: (struct<[^>]*>)', b).group(1)}")
    return (vals.pop() + " in both runs") if len(vals) == 1 else " / ".join(sorted(vals))


def _aggregate_rows(c: Ctx, exec_id: int) -> str:
    """A daily aggregate (query 1 or 2): its scan's rows → its final HashAggregate's rows, last good; incident."""
    def row(x: Ctx) -> str:
        (scan,) = _nodes(x, exec_id, "Scan parquet ")
        final = min(_nodes(x, exec_id, "HashAggregate"), key=lambda n: n["nodeId"])  # the one after the shuffle
        return f"{_rows(scan):,} → {_rows(final):,}"

    return f"{row(c.runs['last_good'])}; {row(c)}"


def _join_stage_spill(c: Ctx) -> str:
    def row(x: Ctx) -> str:
        s = x.stage(5)
        peak = x.quantiles(5, "peakExecutionMemory", "1.0")[0]
        spill = (f"{fmt_bytes(s['memoryBytesSpilled'])} (memory) / {fmt_bytes(s['diskBytesSpilled'])} (disk)"
                 if s["memoryBytesSpilled"] else "no spill")
        return f"{spill}, max peak execution memory {fmt_bytes_js(peak)}"

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _spill_nodes(c: Ctx) -> str:
    """Query 0's spill size: the Sort above the SortMergeJoin (the write's sort) and the join itself."""
    def total_med(n: dict) -> tuple[str, str]:
        v = next(m["value"] for m in n["metrics"] if m["name"] == "spill size").split("\n")[1]
        total, rest = v.split(" (", 1)
        return total, rest.split(", ")[1]

    (smj,) = _nodes(c, 0, "SortMergeJoin")
    write_sort = min(_nodes(c, 0, "Sort"), key=lambda n: n["nodeId"])  # the root side: above the join
    t, med = total_med(write_sort)
    return f"Sort above the join {t} (median {med} per task); SortMergeJoin {total_med(smj)[0]}"


def _bytes_per_written_row(c: Ctx) -> str:
    def bpr(x: Ctx) -> str:
        s = x.stage(5)
        return f"{s['outputBytes'] / s['outputRecords']:.1f} B"

    return f"{bpr(c.runs['last_good'])} → {bpr(c)} per written row"


def _s07_spill_log(c07: Ctx) -> str:
    """Executor 1's stderr: the write sorter's spill lines (all in stage 5)."""
    e = next(x for x in c07.get("allexecutors") if x["id"] == "1")
    err = html.unescape(_stderr(e))
    sizes = [float(v) for v in re.findall(r"INFO UnsafeExternalSorter: Thread \d+ spilling sort data of "
                                          r"([\d.]+) MiB to disk", err)]
    return (f"executor 1: {len(sizes)} \"spilling sort data of … to disk\" lines, "
            f"{min(sizes):.1f}–{max(sizes):.1f} MiB each")


S07 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_app_duration(c)}",
    "E2": _join_job,
    "E3": _events_input,
    "E4": _join_stage_rows,
    "E5": _join_stage_median,
    "E6": _smj_rows,
    "E7": _customers_scan_rows,
    "E8": _same_customers_read,
    "E9": lambda c: _aggregate_rows(c, 2),
    "E10": lambda c: _aggregate_rows(c, 1),
    "E11": _join_stage_spill,
    "E12": _spill_nodes,
    "E13": _same_conf_both,
    "E14": _bytes_per_written_row,
    "E15": _s07_spill_log,
}

# ---------------------------------------------------------------------------- scenario 04 (small files)


def _query0_offset(c: Ctx) -> str:
    """The application's start → query 0's submission (the SQL tab's Submitted): the driver lists the events
    directory at `spark.read`, before the query exists."""
    def off(x: Ctx) -> float:
        start = x.hs.get(f"applications/{x.app_id}")["attempts"][0]["startTimeEpoch"]
        q0 = next(q for q in x.get("sql", details="false") if q["id"] == 0)
        return _ts(q0["submissionTime"]) - start

    return f"{secs(off(c.runs['last_good']))} → {secs(off(c))}"


def _scan_task_median(c: Ctx) -> str:
    """Stage 2's Summary Metrics, median task: duration, input size / records."""
    def med(x: Ctx) -> str:
        q = x.get("stages/2/0/taskSummary", quantiles="0.5")
        return (f"{fmt_duration(q['duration'][0])}, {fmt_bytes_js(q['inputMetrics']['bytesRead'][0])} / "
                f"{int(q['inputMetrics']['recordsRead'][0]):,} records")

    return f"{med(c.runs['last_good'])} → {med(c)}"


def _events_scan_files(c: Ctx) -> str:
    """The events Scan node: number of files read / size of files read, and the scan time total."""
    def row(x: Ctx) -> str:
        n = _events_scan(x)
        return (f"{_metric(n, 'number of files read')} files / {_metric(n, 'size of files read')}, "
                f"scan time {_metric(n, 'scan time')}")

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _parse_size(v: str) -> float:
    num, unit = v.split()
    return float(num) * {"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "TiB": 1 << 40}[unit]


def _file_bytes_per_row(c: Ctx) -> str:
    """The events Scan node: size of files read / number of output rows (both as the plan graph shows them)."""
    def bpr(x: Ctx) -> str:
        n = _events_scan(x)
        return f"{_parse_size(_metric(n, 'size of files read')) / _rows(n):.1f} B"

    return f"{bpr(c.runs['last_good'])} → {bpr(c)} per row"


def _listing_log(c: Ctx) -> str:
    """The driver's stderr: the longest `InMemoryFileIndex: It took N ms to list leaf files` line (the events
    directory), incident and last good."""
    def longest(x: Ctx) -> tuple[int, str]:
        lines = re.findall(r"INFO InMemoryFileIndex: (It took (\d+) ms to list leaf files for \d+ paths\.)",
                           _driver_stderr(x))
        line, ms = max(lines, key=lambda t: int(t[1]))
        return int(ms), line

    (gms, _), (_, line) = longest(c.runs["last_good"]), longest(c)
    return f"\"{line}\" (last good: {gms} ms)"


def _files_per_task_log(c: Ctx) -> str:
    """Executor 1's stderr: the stage-2 tasks it ran and the events files (file ranges) they opened."""
    def row(x: Ctx) -> tuple[int, int]:
        e = next(y for y in x.get("allexecutors") if y["id"] == "1")
        err = html.unescape(_stderr(e))
        tasks = len(re.findall(r"INFO Executor: Running task \d+\.\d+ in stage 2\.0 ", err))
        files = len(re.findall(r"INFO FileScanRDD: Reading File path: \S+/web\.db/events/", err))
        return tasks, files

    (gt, gf), (bt, bf) = row(c.runs["last_good"]), row(c)
    return (f"executor 1: {gt} stage-2 tasks opened {gf} events file ranges → {bt} tasks opened {bf:,} files "
            f"({bf / bt:.1f} per task)")


def _events_exchange_blocks(c: Ctx) -> str:
    """Query 0's events Exchange (the one with the most records): blocks the reduce side (stage 5, 2,400 tasks)
    read, and the fetch wait time median."""
    def row(x: Ctx) -> tuple[int, int, str]:
        ex = max(_nodes(x, 0, "Exchange"), key=lambda n: int(_metric(n, "records read").replace(",", "")))
        blocks = sum(int(_metric(ex, k).replace(",", "")) for k in ("remote blocks read", "local blocks read"))
        parts = int(_metric(ex, "number of partitions").replace(",", ""))
        wait = next(m["value"] for m in ex["metrics"] if m["name"] == "fetch wait time").split("\n")[1]
        return blocks, parts, wait.split(" (", 1)[1].split(", ")[1]

    (gb, gp, gw), (bb, bp, bw) = row(c.runs["last_good"]), row(c)
    return (f"{gb:,} → {bb:,} blocks read ({gb // gp:,} → {bb // bp:,} per reduce task); fetch wait time median "
            f"{gw} → {bw}")


def _metadata_time(c: Ctx) -> str:
    return " → ".join(_metric(_events_scan(x), "metadata time") for x in (c.runs["last_good"], c))


def _file_names_log(c: Ctx) -> str:
    """Executor 1's stderr: the events files' names (the write job's uuid in each name)."""
    def row(x: Ctx) -> tuple[int, int, str, list[str]]:
        e = next(y for y in x.get("allexecutors") if y["id"] == "1")
        err = html.unescape(_stderr(e))
        names = re.findall(r"INFO FileScanRDD: Reading File path: \S+/web\.db/events/dt=[\d-]+/"
                           r"part-(\d{5})-([0-9a-f-]{36})([.-])c000\.snappy\.parquet", err)
        seps = {s for _, _, s in names}
        assert len(seps) == 1, seps
        return len(names), len({u for _, u, _ in names}), seps.pop(), sorted({p for p, _, _ in names})

    def fmt(x: Ctx) -> str:
        n, uuids, sep, parts = row(x)
        name = f"part-NNNNN-<uuid>{sep}c000.snappy.parquet"
        return f"{n:,} lines, {uuids:,} uuid{'' if uuids == 1 else 's'} ({name}), part numbers {parts[0]}–{parts[-1]}"

    return f"last good: {fmt(c.runs['last_good'])}; incident: {fmt(c)}"


S04 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_app_duration(c)}",
    "E2": _scan_job,
    "E3": _query0_offset,
    "E4": _scan_stage,
    "E5": _scan_task_median,
    "E6": _events_scan_files,
    "E7": _file_bytes_per_row,
    "E8": _listing_log,
    "E9": _files_per_task_log,
    "E10": _events_exchange_blocks,
    "E11": _metadata_time,
    "E12": _same_conf_both,
    "E13": _file_names_log,
}

# ---------------------------------------------------------------------------- scenario 15 (skewed output)


def _s15_write_stage(x: Ctx) -> dict:
    """The stage that writes events_enriched: the first stage with output records."""
    return next(s for s in sorted(x.stages, key=lambda s: s["stageId"])
                if s["status"] == "COMPLETE" and s["outputRecords"])


def _s15_jobs(c: Ctx) -> str:
    """The write's job and the events scan's job (stage 2), last good → incident."""
    g = c.runs["last_good"]
    out = []
    for label, sid_of in (("write", lambda x: _s15_write_stage(x)["stageId"]), ("events scan", lambda x: 2)):
        jg, jb = _job_of_stage(g, sid_of(g)), _job_of_stage(c, sid_of(c))
        out.append(f"{label}: job {jg['jobId']} {fmt_duration(_job_ms(g, jg['jobId']))} → job {jb['jobId']} "
                   f"{fmt_duration(_job_ms(c, jb['jobId']))}")
    return "; ".join(out)


def _s15_stage_row(c: Ctx) -> str:
    def row(x: Ctx) -> str:
        s = _s15_write_stage(x)
        rd = f", {fmt_bytes(s['shuffleReadBytes'])} shuffle read" if s["shuffleReadBytes"] and x is c else ""
        spill = f", {fmt_bytes(s['diskBytesSpilled'])} spilled (disk)" if s["diskBytesSpilled"] else ", no spill"
        return f"stage {s['stageId']}: {s['numTasks']:,} tasks{rd}, {fmt_bytes(s['outputBytes'])} written{spill}"

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _s15_summary(c: Ctx) -> str:
    """The write stage's Summary Metrics, incident: duration and output records, min / median / max."""
    sid = _s15_write_stage(c)["stageId"]
    q = c.get(f"stages/{sid}/0/taskSummary", quantiles="0,0.5,1.0")
    d = " / ".join(fmt_duration(v) for v in q["duration"])
    r = " / ".join(f"{int(v):,}" for v in q["outputMetrics"]["recordsWritten"])
    return f"duration {d}; output records {r}"


def _s15_longest(c: Ctx) -> dict:
    sid = _s15_write_stage(c)["stageId"]
    return c.get(f"stages/{sid}/0/taskList", length="1", sortBy="-runtime")[0]


def _s15_longest_task(c: Ctx) -> str:
    t = _s15_longest(c)
    m = t["taskMetrics"]
    rd = m["shuffleReadMetrics"]["remoteBytesRead"] + m["shuffleReadMetrics"]["localBytesRead"]
    return (f"task {t['index']} (TID {t['taskId']}) on executor {t['executorId']}: {fmt_duration(t['duration'])}, "
            f"{m['outputMetrics']['recordsWritten']:,} records / {fmt_bytes(m['outputMetrics']['bytesWritten'])} "
            f"written, {fmt_bytes(rd)} shuffle read, {fmt_bytes(m['diskBytesSpilled'])} spilled (disk)")


def _s15_exchange(c: Ctx) -> str:
    """Query 0's Details: the Exchange under the write's AQEShuffleRead, and the read's partitions."""
    desc = c.get("sql/0", details="true", planDescription="true")["planDescription"]
    ex = re.search(r"Arguments: (hashpartitioning\([^)]*\), REPARTITION_BY_\w+)", desc).group(1)
    (read,) = _nodes(c, 0, "AQEShuffleRead")
    return f"{re.sub(r'#[0-9]+L?', '', ex)}; AQEShuffleRead: {_metric(read, 'number of partitions')} partitions"


def _s15_read_sizes(c: Ctx) -> str:
    (read,) = _nodes(c, 0, "AQEShuffleRead")
    v = next(m["value"] for m in read["metrics"] if m["name"] == "partition data size").split("\n")[1]
    total, rest = v.split(" (", 1)
    mn, med, mx = rest.split(", ")[:3]
    return f"total {total}, min {mn}, median {med}, max {mx.split(' (')[0]}"


def _s15_write_metrics(c: Ctx) -> str:
    def row(x: Ctx) -> str:
        (w,) = _nodes(x, 0, "Execute InsertIntoHadoopFsRelationCommand")
        return (f"{_metric(w, 'number of written files')} files, {_metric(w, 'number of dynamic part')} dynamic "
                f"part{'s' if _metric(w, 'number of dynamic part') != '1' else ''}, {_metric(w, 'written output')}")

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _s15_sort_spill(c: Ctx) -> str:
    """Query 0: the Sort under WriteFiles (the write's sort) - spill size total, median, max."""
    q = _sql(c, 0)
    write_sort = min(_nodes(c, 0, "Sort"), key=lambda n: n["nodeId"])  # the root side
    assert any(e["toId"] for e in q["edges"])
    v = next(m["value"] for m in write_sort["metrics"] if m["name"] == "spill size").split("\n")[1]
    total, rest = v.split(" (", 1)
    parts = rest.split(", ")
    return f"spill size {total} (median {parts[1]}, max {parts[2].split(' (')[0]})"


def _s15_spill_log(c: Ctx) -> str:
    """The longest task's executor stderr: its run and the write sorter's spill lines."""
    t = _s15_longest(c)
    e = next(x for x in c.get("allexecutors") if x["id"] == t["executorId"])
    err = html.unescape(_stderr(e))
    name = f"task {t['index']}.0 in stage {_s15_write_stage(c)['stageId']}.0 (TID {t['taskId']})"
    start = re.search(rf"\d\d/\d\d/\d\d (\d\d:\d\d:\d\d) INFO Executor: Running {re.escape(name)}", err).group(1)
    end = re.search(rf"\d\d/\d\d/\d\d (\d\d:\d\d:\d\d) INFO Executor: Finished {re.escape(name)}", err).group(1)
    lines = re.findall(r"\d\d/\d\d/\d\d (\d\d:\d\d:\d\d) INFO UnsafeExternalSorter: Thread \d+ spilling sort data of "
                       r"([\d.]+ [KMG]iB) to disk", err)
    sizes = sorted({v for ts, v in lines if start <= ts <= end}, key=_parse_size)
    n = sum(1 for ts, _ in lines if start <= ts <= end)
    each = f"{sizes[0]}–{sizes[-1]}" if len(sizes) > 1 else sizes[0]
    return (f"executor {t['executorId']}: {name} {start} → {end}; {n} \"spilling sort data of … to disk\" lines, "
            f"{each} each")


def _s15_biggest_file(c: Ctx) -> str:
    """The executors' stderr (the next query's scan): the file of the country directory read the most."""
    counts: collections.Counter = collections.Counter()
    for e in sorted((x for x in c.get("allexecutors") if x["id"] != "driver"), key=lambda x: int(x["id"]))[:8]:
        err = html.unescape(_stderr(e))
        counts.update(re.findall(r"INFO FileScanRDD: Reading File path: \S+/events_enriched/dt=[\d-]+/"
                                 r"(country=\w+/part-\d{5})-[0-9a-f-]{36}\.c000\.snappy\.parquet", err))
    (top, n), = counts.most_common(1)
    return f"{top}-<uuid>.c000.snappy.parquet ({n} splits read on executors 1–8)"


def _s15_events_input(c: Ctx) -> str:
    return " → ".join(f"{x.stage(2)['inputRecords']:,} records" for x in (c.runs["last_good"], c))


def _s15_activity(c: Ctx) -> str:
    """customer_daily_activity (query 2): the partial HashAggregate's output rows (the scan stage), and the query's
    duration, last good → incident."""
    def row(x: Ctx) -> str:
        partial = max(_nodes(x, 2, "HashAggregate"), key=lambda n: n["nodeId"])  # the leaf side: the partial one
        dur = next(q for q in x.get("sql", details="false") if q["id"] == 2)["duration"]
        return f"{_rows(partial):,} rows, {fmt_duration(dur)}"

    return f"{row(c.runs['last_good'])} → {row(c)}"


S15 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_app_duration(c)}",
    "E2": _s15_jobs,
    "E3": _s15_stage_row,
    "E4": _s15_summary,
    "E5": _s15_longest_task,
    "E6": _s15_exchange,
    "E7": _s15_read_sizes,
    "E8": _s15_write_metrics,
    "E9": _s15_sort_spill,
    "E10": _s15_spill_log,
    "E11": _s15_biggest_file,
    "E12": _same_conf_both,
    "E13": _s15_events_input,
    "E14": _s15_activity,
}

# ---------------------------------------------------------------------------- scenario 13 (missing cache)


def _s13_desc(x: Ctx, exec_id: int) -> str:
    return x.get(f"sql/{exec_id}", details="true", planDescription="true")["planDescription"]


def _s13_final_blocks(x: Ctx, exec_id: int, name: str) -> list[str]:
    """The Details blocks of the operators called `name` in a query's Final Plan (not the Initial Plan's)."""
    desc = _s13_desc(x, exec_id)
    tree, _, blocks = desc.partition("\n\n\n")
    final = tree.split("+- == Initial Plan ==")[0]
    ids = re.findall(rf"(?<!\w){re.escape(name)} \((\d+)\)", final)
    by_id = {m.group(1): b for b in blocks.split("\n\n") if (m := re.match(r"\((\d+)\) ", b))}
    return [by_id[i] for i in ids]


def _s13_tables(x: Ctx, exec_id: int) -> str:
    """The tables a query scans: each Final Plan `Scan parquet`'s Location, without the warehouse root and the
    partition directory."""
    out = []
    for b in _s13_final_blocks(x, exec_id, "Scan parquet "):
        loc = re.search(r"Location: InMemoryFileIndex \[\S*/warehouse/([^\]]+)\]", b).group(1)
        out.append(re.sub(r"/dt=[^/]*$", "", loc))
    return ", ".join(out)


def _s13_scanned_tables(c: Ctx) -> str:
    g = c.runs["last_good"]
    return "; ".join(f"query {q}: {_s13_tables(g, q)} → {_s13_tables(c, q)}" for q in (1, 2))


def _s13_counts(c: Ctx) -> str:
    def row(x: Ctx) -> str:
        tasks = sum(s["numCompleteTasks"] for s in x.stages if s["status"] == "COMPLETE")
        return f"{len(x.get('jobs'))} jobs, {tasks:,} tasks"

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _s13_query_stages(x: Ctx, exec_id: int) -> list[dict]:
    q = next(e for e in x.get("sql", details="false") if e["id"] == exec_id)
    jobs = [j for j in x.get("jobs") if j["jobId"] in q["successJobIds"]]
    sids = {sid for j in jobs for sid in j["stageIds"]}
    return [s for s in x.stages if s["stageId"] in sids and s["status"] == "COMPLETE"]


def _s13_event_scans(c: Ctx) -> str:
    """Per query of the incident, the stage that reads the day's events (stage 2's input records)."""
    events = c.stage(2)["inputRecords"]
    out = []
    for q in range(3):
        (s,) = [s for s in _s13_query_stages(c, q) if s["inputRecords"] == events]
        out.append(f"query {q}: stage {s['stageId']}, {s['numTasks']:,} tasks, {fmt_bytes(s['inputBytes'])}, "
                   f"{fmt_duration(_stage_ms(s))}")
    return "; ".join(out) + f" ({events:,} records each)"


def _s13_same_work(c: Ctx) -> str:
    """The events scan and the broadcast join in each query of the incident: the same rows every time."""
    vals = []
    for q in range(3):
        scan = max(_nodes(c, q, "Scan parquet "), key=_rows)
        (bhj,) = _nodes(c, q, "BroadcastHashJoin")
        vals.append(f"Scan parquet (events) {_rows(scan):,} rows from {_metric(scan, 'number of files read')} files, "
                    f"BroadcastHashJoin {_rows(bhj):,} rows")
    return f"{vals[0]}, in queries 0, 1 and 2" if len(set(vals)) == 1 else " / ".join(vals)


def _s13_funnel_jobs(c: Ctx) -> str:
    """The jobs of query 1 (daily_funnel) in the incident and how long each took."""
    q = next(e for e in c.get("sql", details="false") if e["id"] == 1)
    return ", ".join(f"job {j} {fmt_duration(_job_ms(c, j))}" for j in sorted(q["successJobIds"]))


def _s13_executor_totals(c: Ctx) -> str:
    """The Executors tab's totals (utils.js formatBytes): Input, Shuffle Write, Task Time, last good → incident."""
    def tot(x: Ctx, key: str) -> float:
        return sum(e[key] for e in x.get("allexecutors") if e["id"] != "driver")

    g = c.runs["last_good"]
    return "; ".join(f"{label} {f(tot(g, key))} → {f(tot(c, key))}" for label, key, f in (
        ("input", "totalInputBytes", fmt_bytes_js), ("shuffle write", "totalShuffleWrite", fmt_bytes_js),
        ("task time", "totalDuration", fmt_duration)))


def _s13_funnel_agg(c: Ctx) -> str:
    """Query 1 (daily_funnel): partial → final HashAggregate rows, and the shuffle between them."""
    def row(x: Ctx) -> str:
        aggs = sorted(_nodes(x, 1, "HashAggregate"), key=lambda n: n["nodeId"])  # final (root side) first
        (ex,) = [n for n in _nodes(x, 1, "Exchange") if aggs[0]["nodeId"] < n["nodeId"] < aggs[1]["nodeId"]]
        return (f"{_rows(aggs[1]):,} → {_rows(aggs[0]):,} rows, {_metric(ex, 'shuffle bytes written')} "
                f"shuffled")

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _s13_written(c: Ctx) -> str:
    def w(x: Ctx, q: int) -> str:
        (cmd,) = _nodes(x, q, "Execute InsertIntoHadoopFsRelationCommand")
        return f"{_metric(cmd, 'number of written files')} files, {_metric(cmd, 'written output')}"

    g = c.runs["last_good"]
    return "; ".join(f"{name}: {w(g, q)} → {w(c, q)}" for q, name in ((1, "daily_funnel"),
                                                                       (2, "customer_daily_activity")))


def _s13_no_cache(c: Ctx) -> str:
    """Storage tab (cached RDDs) and the SQL tab (InMemoryTableScan / TableCacheQueryStage), both runs."""
    cached = [r for x in c.runs.values() for r in x.get("storage/rdd")]
    scans = [n for x in c.runs.values() for q in x.get("sql", details="false")
             for n in _sql(x, q["id"])["nodes"] if n["nodeName"] in ("InMemoryTableScan", "TableCacheQueryStage")]
    return f"{len(cached)} cached RDDs, {len(scans)} InMemoryTableScan nodes (both runs)"


def _s13_activity_input(c: Ctx) -> str:
    """Query 2 (customer_daily_activity): the Final Plan's Exchanges and the partitions AQE reads them as."""
    def row(x: Ctx) -> str:
        out = []
        for b in _s13_final_blocks(x, 2, "Exchange"):
            out.append(re.sub(r"#[0-9]+L?", "", re.search(r"Arguments: (hashpartitioning\([^)]*\))", b).group(1)))
        reads = sorted({_metric(n, "number of partitions") for n in _nodes(x, 2, "AQEShuffleRead")})
        ex = f"{out[0]} x{len(out)}" if len(set(out)) == 1 and len(out) > 1 else ", ".join(out)
        return f"{ex} read as {'/'.join(reads)} partitions"

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _s13_file_reads(c: Ctx) -> str:
    """Every executor's stderr: the `FileScanRDD: Reading File path` lines of the day's raw events files."""
    def n(x: Ctx) -> int:
        total = 0
        for e in x.get("allexecutors"):
            if e["id"] == "driver":
                continue
            total += len(re.findall(r"INFO FileScanRDD: Reading File path: \S+/web\.db/events/dt=", _stderr(e)))
        return total

    return f"{n(c.runs['last_good']):,} → {n(c):,}"


S13 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_app_duration(c)}",
    "E2": lambda c: f"{_sql_durations(c.runs['last_good'])} → {_sql_durations(c)}",
    "E3": _s13_counts,
    "E4": _s13_scanned_tables,
    "E5": _s13_event_scans,
    "E6": _s13_same_work,
    "E7": _s13_funnel_jobs,
    "E8": _s13_executor_totals,
    "E9": _s13_no_cache,
    "E10": _s13_funnel_agg,
    "E11": _s13_written,
    "E12": _s13_activity_input,
    "E13": _same_conf_both,
    "E14": _s15_events_input,  # stage 2's input records, last good → incident
    "E15": _s13_file_reads,
}

# ---------------------------------------------------------------------------- scenario 10 (Python UDF)


def _s10_scan_stage(c: Ctx) -> str:
    """Stage 2 (the events scan): tasks, input and duration as the Stages table shows them, last good → incident."""
    def row(x: Ctx) -> str:
        s = x.stage(2)
        return f"{s['numTasks']:,} tasks, {fmt_bytes(s['inputBytes'])}, {fmt_duration(_stage_ms(s))}"

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _s10_task_summary(c: Ctx) -> str:
    """Stage 2's Summary Metrics (stagepage.js formatDuration): Duration median / max, GC Time median."""
    def row(x: Ctx) -> str:
        q = _summary(x, 2, "0.5,1.0")
        (med, mx), gc = q["executorRunTime"], q["jvmGcTime"][0]
        return f"duration {fmt_duration(med)} / {fmt_duration(mx)}, GC {fmt_duration(gc)}"

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _s10_cpu(c: Ctx) -> str:
    """REST `stages`: executorRunTime (ms) and executorCpuTime (ns) summed over every completed stage (what the
    job-metrics dashboard adds up), then stage 2's, in hours, last good → incident."""
    def row(stages: list[dict]) -> str:
        return (f"run {sum(s['executorRunTime'] for s in stages) / 3.6e6:.1f} h, "
                f"CPU {sum(s['executorCpuTime'] for s in stages) / 3.6e12:.1f} h")

    def done(x: Ctx) -> list[dict]:
        return [s for s in x.stages if s["status"] == "COMPLETE"]

    g = c.runs["last_good"]
    return (f"all stages: {row(done(g))} → {row(done(c))}; "
            f"stage 2: {row([g.stage(2)])} → {row([c.stage(2)])}")


def _s10_python_node(c: Ctx) -> str:
    """Query 0's BatchEvalPython: its three metrics, as the plan graph shows them (totals)."""
    (n,) = _nodes(c, 0, "BatchEvalPython")
    return (f"data sent to Python workers {_metric(n, 'data sent to Python workers')}, data returned "
            f"{_metric(n, 'data returned from Python workers')}, {_rows(n):,} rows")


def _s10_udfs(c: Ctx) -> str:
    """Query 0's Details: the BatchEvalPython's Arguments (the UDF calls, then their result attributes)."""
    (b,) = _s13_final_blocks(c, 0, "BatchEvalPython")
    args = re.search(r"Arguments: (.*)", b).group(1)
    return re.sub(r"#[0-9]+L?", "", args)


def _s10_codegen(c: Ctx) -> str:
    """Query 0: the WholeStageCodegen nodes of stage 2 (the ones whose max task is in stage 2) and their total
    duration, last good → incident."""
    def row(x: Ctx) -> str:
        out = []
        for n in sorted(_nodes_like(x, 0, "WholeStageCodegen ("), key=lambda n: n["nodeName"]):
            v = next(m["value"] for m in n["metrics"] if m["name"] == "duration")
            if "(stage 2.0:" in v:
                out.append(f"{n['nodeName']} {_metric(n, 'duration')}")
        return ", ".join(out)

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _nodes_like(ctx: Ctx, exec_id: int, prefix: str) -> list[dict]:
    return [n for n in _sql(ctx, exec_id)["nodes"] if n["nodeName"].startswith(prefix)]


def _s10_times(c: Ctx) -> str:
    """Every executor's stderr: the Python worker's `PythonUDFRunner: Times:` lines (one per task that ran the
    UDFs), how many show a new worker (boot > 0), and the median total."""
    lines = []
    for e in c.get("allexecutors"):
        if e["id"] == "driver":
            continue
        lines += re.findall(r"INFO PythonUDFRunner: Times: total = (\d+), boot = (-?\d+), init = (\d+), finish = "
                            r"(\d+)", _stderr(e))
    totals = sorted(int(t) for t, *_ in lines)
    fresh = sum(int(b) > 0 for _, b, _, _ in lines)
    return (f"{len(lines):,} lines, {fresh} with boot > 0, median total = "
            f"{totals[len(totals) // 2]:,} ms")


def _s10_executor_totals(c: Ctx) -> str:
    """The Executors tab's Summary (all executors): Task Time and GC Time, last good → incident."""
    def row(x: Ctx) -> str:
        ex = [e for e in x.get("allexecutors") if e["id"] != "driver"]
        return (f"{fmt_duration(sum(e['totalDuration'] for e in ex))} "
                f"({fmt_duration(sum(e['totalGCTime'] for e in ex))})")

    return f"task time (GC time) {row(c.runs['last_good'])} → {row(c)}"


def _s10_rows(c: Ctx) -> str:
    """Query 0: the bot Filter's output rows (what reaches the UDFs) and events_enriched's written output."""
    def row(x: Ctx) -> str:
        filt = max(_nodes(x, 0, "Filter"), key=_rows)
        (w,) = _nodes(x, 0, "Execute InsertIntoHadoopFsRelationCommand")
        return f"{_rows(filt):,} rows, {_metric(w, 'written output')}"

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _s10_scan_time(c: Ctx) -> str:
    """Query 0: the events `Scan parquet`'s scan time (total), last good → incident."""
    def row(x: Ctx) -> str:
        return _metric(max(_nodes(x, 0, "Scan parquet "), key=_rows), "scan time")

    return f"{row(c.runs['last_good'])} → {row(c)}"


S10 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_app_duration(c)}",
    "E2": lambda c: f"{_sql_durations(c.runs['last_good'])} → {_sql_durations(c)}",
    "E3": _s10_scan_stage,
    "E4": _s10_task_summary,
    "E5": _s10_executor_totals,
    "E6": _s10_cpu,
    "E7": _s10_python_node,
    "E8": _s10_udfs,
    "E9": _s10_codegen,
    "E10": _s10_times,
    "E11": _s10_rows,
    "E12": _same_conf_both,
    "E13": _s15_events_input,  # stage 2's input records, last good → incident
    "E14": _s10_scan_time,
}

# ---------------------------------------------------------------------------- scenario 11 (driver bottleneck)


def _s11_jobs(x: Ctx) -> list[dict]:
    return sorted(x.get("jobs"), key=lambda j: j["jobId"])


def _s11_topandas(x: Ctx) -> tuple[dict, dict]:
    """The toPandas job and the job after it (the createDataFrame write)."""
    jobs = _s11_jobs(x)
    i = next(i for i, j in enumerate(jobs) if j["name"].startswith("toPandas at "))
    return jobs[i], jobs[i + 1]


def _s11_short_site(name: str) -> str:
    """A job's name as the Jobs table shows it, the script's container directory cut to `…/`."""
    return re.sub(r"at /\S+/(\w+\.py:\d+)", r"at …/\1", name)


def _s11_job_cell(j: dict) -> str:
    return (f"job {j['jobId']} ({_s11_short_site(j['name'])}) "
            f"{fmt_duration(_ts(j['completionTime']) - _ts(j['submissionTime']))}")


def _s11_gap(c: Ctx) -> str:
    """Jobs tab: the toPandas job, the job after it, and the time from the one's completion to the other's
    submission (the Event Timeline's empty stretch)."""
    tp, nxt = _s11_topandas(c)
    gap = _ts(nxt["submissionTime"]) - _ts(tp["completionTime"])
    return f"{_s11_job_cell(tp)}, {_s11_job_cell(nxt)}; {fmt_duration(gap)} between them"


def _s11_busy(c: Ctx) -> str:
    """Jobs tab: the time some job was running (the union of the jobs' bars on the Event Timeline) against the
    application's duration, last good → incident."""
    def row(x: Ctx) -> str:
        spans = sorted((_ts(j["submissionTime"]), _ts(j["completionTime"])) for j in _s11_jobs(x))
        busy, end = 0.0, -math.inf
        for a, b in spans:
            if b > end:
                busy += b - max(a, end)
                end = b
        app = c.hs.get(f"applications/{x.app_id}")["attempts"][0]["duration"]
        return f"{len(spans)} jobs, a job running {fmt_duration(busy)} of {fmt_duration(app)}"

    return f"{row(c.runs['last_good'])} → {row(c)}"


def _s11_queries(c: Ctx) -> str:
    """SQL tab, incident: the two queries after customer_daily_activity, their durations, and the time from the
    first one's end to the second one's submission."""
    q = sorted(c.get("sql", details="false"), key=lambda e: e["id"])
    a, b = q[-2], q[-1]
    gap = _ts(b["submissionTime"]) - (_ts(a["submissionTime"]) + a["duration"])
    return (f"query {a['id']} {fmt_duration(a['duration'])}, query {b['id']} {fmt_duration(b['duration'])}; "
            f"query {b['id']} submitted {fmt_duration(gap)} after query {a['id']} ended")


def _s11_collect_rows(c: Ctx) -> str:
    """SQL tab, incident, the toPandas query: the activity scan's rows and the `isnotnull(spend)` Filter's (what
    goes to the driver)."""
    q = sorted(c.get("sql", details="false"), key=lambda e: e["id"])[-2]["id"]
    (scan,) = _nodes(c, q, "Scan parquet ")
    (filt,) = _nodes(c, q, "Filter")
    return f"scan {_rows(scan):,} rows, Filter {_rows(filt):,} rows"


def _s11_collect_stage(c: Ctx) -> str:
    """Stages tab, the toPandas stage: tasks, input, duration; its Summary Metrics: Getting Result Time median
    and max."""
    tp, _ = _s11_topandas(c)
    (sid,) = tp["stageIds"]
    s = c.stage(sid)
    q = _summary(c, sid, "0.5,1.0")["gettingResultTime"]
    return (f"stage {sid}: {s['numTasks']:,} tasks, {fmt_bytes(s['inputBytes'])}, {fmt_duration(_stage_ms(s))}; "
            f"Getting Result Time median {fmt_duration(q[0])}, max {fmt_duration(q[1])}")


def _s11_result_sizes(c: Ctx) -> str:
    """REST taskList of the toPandas stage: the tasks' serialized results (`resultSize`), their sum and how many
    are above spark.task.maxDirectResultSize (1 MiB)."""
    tp, _ = _s11_topandas(c)
    (sid,) = tp["stageIds"]
    sizes = [t["taskMetrics"]["resultSize"] for t in c.tasks(sid)]
    return (f"{len(sizes)} results, {fmt_bytes(sum(sizes))} in all, {sum(s > 1 << 20 for s in sizes)} above 1 MiB, "
            f"largest {fmt_bytes(max(sizes))}")


def _s11_blockmanager_results(c: Ctx) -> str:
    """Every executor's stderr: `Finished task … bytes result sent via BlockManager)` lines and their bytes."""
    n, total = 0, 0
    for e in c.get("allexecutors"):
        if e["id"] == "driver":
            continue
        for b in re.findall(r"INFO Executor: Finished task \S+ in stage \S+ \(TID \d+\)\. (\d+) bytes result sent "
                            r"via BlockManager\)", _stderr(e)):
            n, total = n + 1, total + int(b)
    return f"{n} lines, {fmt_bytes(total)}"


_LOG_TS = re.compile(r"^(\d\d)/(\d\d)/(\d\d) (\d\d):(\d\d):(\d\d) ", re.M)


def _s11_silence(c: Ctx) -> str:
    """The driver's stderr: the longest stretch without a line, the line before it and the line after it."""
    import datetime as dt

    lines = [ln for ln in _driver_stderr(c).splitlines() if _LOG_TS.match(ln)]

    def at(ln: str) -> dt.datetime:
        return dt.datetime.strptime(ln[:17], "%y/%m/%d %H:%M:%S")

    i = max(range(1, len(lines)), key=lambda k: at(lines[k]) - at(lines[k - 1]))
    gap = (at(lines[i]) - at(lines[i - 1])).total_seconds()
    before = re.sub(r", took [0-9.]+ s$", "", lines[i - 1].split(": ", 1)[1])
    after = lines[i].split(": ", 1)[1].split(" with ")[0]
    return f"{int(gap // 60)} min {int(gap % 60)} s without a line: {_s11_short_site(before)} → {after}"


def _s11_large_task(c: Ctx) -> str:
    """The driver's stderr: TaskSetManager's large-task warning."""
    m = re.search(r"WARN TaskSetManager: (Stage \d+ contains a task of very large size \(\d+ KiB\)\. The maximum "
                  r"recommended task size is \d+ KiB\.)", _driver_stderr(c))
    return m.group(1)


def _s11_driver_stdout(c: Ctx) -> str:
    """The driver's stdout (its container's, through the Executors tab's driver row)."""
    d = next(e for e in c.get("allexecutors") if e["id"] == "driver")
    text = requests.get(d["executorLogs"]["stdout"].replace("start=-4096", "start=0"), timeout=60).text
    body = re.sub(r"(?s).*<pre[^>]*>(.*)</pre>.*", r"\1", text).strip()
    return "empty" if not body else f"{len(body.splitlines())} lines"


def _s11_rdd_scan(c: Ctx) -> str:
    """SQL tab, incident, the write after toPandas: its `Scan ExistingRDD`'s rows and RDD (Details), and the
    written output."""
    q = sorted(c.get("sql", details="false"), key=lambda e: e["id"])[-1]["id"]
    (scan,) = _nodes(c, q, "Scan ExistingRDD")
    (w,) = _nodes(c, q, "Execute InsertIntoHadoopFsRelationCommand")
    (b,) = _s13_final_blocks(c, q, "Scan ExistingRDD")
    rdd = re.search(r"(MapPartitionsRDD\[\d+\] at \w+ at [\w.]+:\d+)", b).group(1)
    return (f"{_rows(scan):,} rows from {rdd}; {_metric(w, 'number of written files')} files, "
            f"{_metric(w, 'written output')}")


def _s11_write_stage(c: Ctx) -> str:
    """The createDataFrame write's stage (tasks, duration) and every executor's `PythonRunner: Times:` lines (a
    Python worker per task unpickles the task's rows), with their median total."""
    _, nxt = _s11_topandas(c)
    (sid,) = nxt["stageIds"]
    s = c.stage(sid)
    totals = []
    for e in c.get("allexecutors"):
        if e["id"] != "driver":
            totals += [int(t) for t in re.findall(r"INFO PythonRunner: Times: total = (\d+), ", _stderr(e))]
    totals.sort()
    return (f"stage {sid}: {s['numTasks']:,} tasks, {fmt_duration(_stage_ms(s))}; {len(totals)} PythonRunner Times "
            f"lines, median total = {totals[len(totals) // 2]:,} ms")


S11 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_app_duration(c)}",
    "E2": lambda c: f"{_sql_durations(c.runs['last_good'])} → {_sql_durations(c)}",
    "E3": _s11_busy,
    "E4": _s11_gap,
    "E5": _s11_queries,
    "E6": _s10_executor_totals,
    "E7": _s11_collect_rows,
    "E8": _s11_collect_stage,
    "E9": _s11_result_sizes,
    "E10": _s11_blockmanager_results,
    "E11": _s11_silence,
    "E12": _s11_driver_stdout,
    "E13": _s11_rdd_scan,
    "E14": _s11_large_task,
    "E15": _s11_write_stage,
    "E16": _same_conf_both,
}

# ---------------------------------------------------------------------------- scenario 08 (GC pressure)

GC_STAGES = (2, 5, 6, 9)  # the events scan (the geo UDF), the join + write, the two aggregations' map stages
FULL_GC = re.compile(r"\[([0-9.]+)s\]\[info\]\[gc\] GC\(\d+\) Pause Full \(G1 Compaction Pause\) "
                     r"(\d+)M->(\d+)M\((\d+)M\) ([0-9.]+)ms")
YOUNG_GC = re.compile(r"\[([0-9.]+)s\]\[info\]\[gc\] GC\(\d+\) Pause Young \([^)]*\) \([^)]*\) "
                      r"(\d+)M->(\d+)M\((\d+)M\) ([0-9.]+)ms")


def _ms(ms: float) -> str:
    return f"{ms:.0f} ms" if ms < 1000 else secs(ms)


def _log(e: dict, name: str) -> str:
    """An executor's whole stdout or stderr through its log link (the NodeManager page, HTML-escaped)."""
    page = requests.get(e["executorLogs"][name].replace("start=-4096", "start=0"), timeout=60).text
    return html.unescape(page)


def _gc_shares(c: Ctx) -> list[tuple[float, dict]]:
    return sorted((e["totalGCTime"] / e["totalDuration"], e) for e in _executors(c))


def _s08_stages(c: Ctx) -> str:
    g = c.runs["last_good"]
    return ", ".join(f"stage {sid}: {fmt_duration(_stage_ms(g.stage(sid)))} → {fmt_duration(_stage_ms(c.stage(sid)))}"
                     for sid in GC_STAGES)


def _s08_red(c: Ctx) -> str:
    def one(run: Ctx) -> str:
        s = _gc_shares(run)
        red = sum(1 for f, _ in s if f > 0.1)
        return f"{red} of {len(s)} red, GC {100 * s[0][0]:.1f} %–{100 * s[-1][0]:.1f} % of task time"
    return f"last good: {one(c.runs['last_good'])}; incident: {one(c)}"


def _s08_totals(c: Ctx) -> str:
    """The Executors tab's Summary, Total row: every executor's Task Time (GC Time), the driver's included (the
    History Server gives the driver the application's duration as its task time, as in the real ref02)."""
    def one(run: Ctx) -> str:
        ex = run.get("allexecutors")
        task, gc = sum(e["totalDuration"] for e in ex), sum(e["totalGCTime"] for e in ex)
        return f"{fmt_duration(task)} ({fmt_duration(gc)})"
    return f"{one(c.runs['last_good'])} → {one(c)}"


def _s08_join_tasks(c: Ctx) -> str:
    def one(run: Ctx) -> str:
        s = _summary(run, 5, "0.5,1.0")
        (d_med, d_max), (g_med, g_max) = s["duration"], s["jvmGcTime"]
        return f"{secs(d_med)} / {secs(d_max)}, GC Time {_ms(g_med)} / {_ms(g_max)}"
    return f"{one(c.runs['last_good'])} → {one(c)}"


def _s08_join_memory(c: Ctx) -> str:
    def one(run: Ctx) -> str:
        st = run.stage(5)
        med, mx = _summary(run, 5, "0.5,1.0")["peakExecutionMemory"]
        spill = (f"spill {fmt_bytes(st['memoryBytesSpilled'])} / {fmt_bytes(st['diskBytesSpilled'])}"
                 if st["memoryBytesSpilled"] else "no spill")
        return f"{spill}, peak execution memory {fmt_bytes_js(med)} / {fmt_bytes_js(mx)}"
    return f"last good: {one(c.runs['last_good'])}; incident: {one(c)}"


def _s08_join_executors(c: Ctx) -> str:
    """Stage 5's Aggregated Metrics by Executor: the executor that ran the most tasks against the others; and in
    stage 2, the rows each of them had read (their geo UDF's map holds the addresses of those rows)."""
    def summ(sid: int) -> dict:
        st = c.get(f"stages/{sid}/0")
        return (st[0] if isinstance(st, list) else st)["executorSummary"]
    s5, s2 = summ(5), summ(2)
    best = max(s5, key=lambda k: s5[k]["succeededTasks"])
    rest = [k for k in s5 if k != best]
    n = sorted(s5[k]["succeededTasks"] for k in rest)
    sp = sorted(s5[k]["memoryBytesSpilled"] for k in rest)
    rows = sorted(s2[k]["inputRecords"] for k in rest)
    return (f"executor {best}: {s5[best]['succeededTasks']} tasks, {fmt_bytes_js(s5[best]['memoryBytesSpilled'])} "
            f"spilled, {s2[best]['inputRecords']:,} rows read in stage 2; the other {len(rest)}: {n[0]}–{n[-1]} "
            f"tasks, {fmt_bytes_js(sp[0])}–{fmt_bytes_js(sp[-1])} spilled, {rows[0]:,}–{rows[-1]:,} rows")


def _s08_peak_heap(c: Ctx) -> str:
    def one(run: Ctx) -> str:
        ex = _executors(run)
        heap = sorted(e["peakMemoryMetrics"]["JVMHeapMemory"] for e in ex)
        used = {fmt_bytes_js(e["memoryUsed"]) + " / " + fmt_bytes_js(e["maxMemory"]) for e in ex}
        peak = (f"{fmt_bytes_js(heap[0])} on all {len(ex)}" if heap[0] == heap[-1]
                else f"{fmt_bytes_js(heap[0])} – {fmt_bytes_js(heap[-1])}")
        return f"Peak JVM Memory OnHeap {peak}, Storage Memory {' | '.join(sorted(used))}"
    return f"last good: {one(c.runs['last_good'])}; incident: {one(c)}"


def _s08_full_gcs(c: Ctx) -> str:
    """The G1 log in the stdout of the executor with the highest GC share, both runs."""
    _, e = _gc_shares(c)[-1]
    log = _log(e, "stdout")
    full = [(float(m[1]), int(m[2]), int(m[3]), int(m[4]), float(m[5])) for m in FULL_GC.finditer(log)]
    ms = [f[4] for f in full]
    after = [f[2] for f in full]
    g = next(x for x in _executors(c.runs["last_good"]) if x["id"] == e["id"])
    good = _log(g, "stdout")
    young = [int(m[3]) for m in YOUNG_GC.finditer(good)]
    return (f"executor {e['id']}: {log.count('To-space exhausted')} 'To-space exhausted', {len(full)} "
            f"'Pause Full (G1 Compaction Pause)' of {secs(min(ms))} – {secs(max(ms))}, the heap after each "
            f"{min(after):,}M – {max(after):,}M of {full[0][3]:,}M; last good: {len(FULL_GC.findall(good))} full, "
            f"{len(young)} young pauses, at most {max(young):,}M after one")


def _s08_heap_growth(c: Ctx) -> str:
    """The same executor's young pauses before its first evacuation failure: what stays after each one."""
    _, e = _gc_shares(c)[-1]
    log = _log(e, "stdout")
    first_fail = log.index("To-space exhausted")
    young = [(float(m[1]), int(m[3])) for m in YOUNG_GC.finditer(log[:first_fail])]
    (t0, a0), (t1, a1) = young[0], young[-1]
    return f"executor {e['id']}: {a0:,}M after GC at {t0:.0f} s of JVM uptime, {a1:,}M at {t1:.0f} s"


def _s08_stderr(c: Ctx) -> str:
    _, e = _gc_shares(c)[-1]
    g = next(x for x in _executors(c.runs["last_good"]) if x["id"] == e["id"])
    bad, good = _log(e, "stderr"), _log(g, "stderr")
    opened = re.search(r"(\d\d:\d\d:\d\d) INFO GeoIpCity: (Opened IP database .*)", bad)
    warn = "Failed to allocate a page (67108864 bytes), try again."
    old = re.search(r"INFO GeoIpCity: (Opened IP database .*)", good).group(1)
    return (f"executor {e['id']}: '{opened.group(2)}' at {opened.group(1)}; {bad.count(warn)} '{warn}' warnings, "
            f"{bad.count('spilling sort data')} spill lines; last good: '{old}', {good.count(warn)} warnings")


def _s08_input(c: Ctx) -> str:
    def one(run: Ctx) -> str:
        st = run.stage(2)
        return f"{fmt_bytes(st['inputBytes'])} / {st['inputRecords']:,} records"
    return f"{one(c.runs['last_good'])} → {one(c)}"


def _s08_scan(c: Ctx) -> str:
    def one(run: Ctx) -> str:
        s = _summary(run, 2, "0.5,1.0")
        return f"median {secs(s['duration'][0])}, GC Time max {_ms(s['jvmGcTime'][1])}"
    return f"{one(c.runs['last_good'])} → {one(c)}"


S08 = {
    "E1": lambda c: f"{_app_duration(c.runs['last_good'])} → {_app_duration(c)}",
    "E2": _s08_stages,
    "E3": _s08_red,
    "E4": _s08_totals,
    "E5": _s08_join_tasks,
    "E6": _s08_join_memory,
    "E7": _s08_join_executors,
    "E8": _s08_peak_heap,
    "E9": _s08_full_gcs,
    "E10": _s08_heap_growth,
    "E11": _s08_stderr,
    "E12": _conf_diff,
    "E13": _s08_input,
    "E14": _s08_scan,
}


EVIDENCE = {"00-healthy-baseline": S00, "01-join-skew": S01, "02-shuffle-partitions-spill": S02,
            "03-memory-overhead-kills": S03, "04-small-files": S04, "05-missed-broadcast-join": S05,
            "06-partition-pruning-failure": S06, "07-exploding-join": S07, "08-gc-pressure": S08,
            "09-bad-node-straggler": S09, "10-python-udf": S10, "11-driver-bottleneck": S11,
            "12-fetch-failure-stage-retry": S12, "13-missing-cache": S13, "15-skewed-output": S15}


# ---------------------------------------------------------------------------- solution.md


ROW = re.compile(r"^\|\s*(E\d+)\s*\|.*\|\s*`?([^|`]+?)`?\s*\|\s*$")


def solution_values(scenario: str) -> dict[str, str]:
    """Evidence rows of scenarios/<id>/solution.md: `| E1 | where | what | value |` (value in backticks)."""
    path = ROOT / "scenarios" / scenario / "solution.md"
    if not path.is_file():  # a scenario being written: print the values to put in it
        return {}
    text = path.read_text()
    out = {}
    for line in text.splitlines():
        m = ROW.match(line.strip())
        if m:
            out[m.group(1)] = m.group(2).strip()
    return out


def compute(hs: hs_api.HistoryServer, scenario: str) -> dict[str, str]:
    """Every evidence value of a scenario. The functions get the incident run's (or the baseline's) context;
    `ctx.runs` has all of the scenario's runs."""
    from sparksim.scenario import load_scenario

    sc = load_scenario(scenario)
    runs = {role: Ctx(hs, sc.app_id(role)) for role in sc.roles}
    ctx = runs.get("incident") or runs["baseline"]
    for r in runs.values():
        r.runs = runs
    return {k: f(ctx) for k, f in EVIDENCE[scenario].items()}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("scenario", choices=sorted(EVIDENCE))
    ap.add_argument("--url", default=hs_api.DEFAULT_URL)
    a = ap.parse_args(argv)
    got = compute(hs_api.HistoryServer(a.url), a.scenario)
    want = solution_values(a.scenario)
    bad = 0
    for k, v in got.items():
        ok = want.get(k) == v
        bad += not ok
        print(f"{'✓' if ok else '✗'} {k:<4} {v}" + ("" if ok else f"    (solution.md: {want.get(k)!r})"))
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
