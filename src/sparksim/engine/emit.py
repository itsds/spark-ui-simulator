"""Turn a finished `AppRun` into Spark 3.5 listener events.

* Executor metrics: executors poll their memory/GC metrics at every heartbeat
  (`spark.executor.metrics.pollingInterval = 0`); a task's "Task Executor
  Metrics" are the per-metric peaks over the heartbeats that happened while it
  ran, and all zero if none did (as in the reference logs).
* Accumulables, stage accumulables and task-metric ids come from
  `DriverLedger`, built in log order by `Timeline`; SQL metric definitions are
  registered with it when their plan event is emitted, so TaskEnds list SQL
  updates with names and running values like the driver does.
* SQL events: SQLExecutionStart, SQLAdaptiveExecutionUpdate, DriverAccumUpdates
  and SQLExecutionEnd at the simulated times the driver posts them.
* Properties are written in `java.util.Properties` order, environment maps
  in Scala `Map` order (`eventlog.ordering`).
"""

from __future__ import annotations

import bisect
import math

from ..cost import calibration as cal
from ..environment import environment_update
from ..eventlog import (
    AccumulatorDef,
    ApplicationEnd,
    ApplicationStart,
    BlockManagerAdded,
    BlockManagerId,
    BlockManagerRemoved,
    DriverAccumUpdates,
    DriverLedger,
    ExceptionInfo,
    ExecutorAdded,
    ExecutorInfo,
    ExecutorMetrics,
    ExecutorRemoved,
    ExecutorResourceRequest,
    JobEnd,
    JobFailed,
    JobStart,
    JobSucceeded,
    LogStart,
    ResourceProfileAdded,
    SQLAdaptiveExecutionUpdate,
    SQLAdaptiveSQLMetricUpdates,
    SQLExecutionEnd,
    SQLExecutionStart,
    StackTraceElement,
    StageCompleted,
    StageInfo,
    StageSubmitted,
    Success,
    TaskEnd,
    TaskInfo,
    TaskKilled,
    TaskResourceRequest,
    TaskStart,
    UnpersistRDD,
)
from ..eventlog.events import Event, TaskGettingResult
from ..eventlog.ordering import java_properties, java_properties_order
from ..eventlog.reasons import Resubmitted
from ..eventlog.timeline import Timeline
from ..rng import substream
from ..yarn import container_attributes, container_log_urls, unified_memory_max
from .callsites import ABORT_STAGE_STACK, CANCEL_JOB_STACK
from .runtime import AppRun, JobRecord, StageRecord, TaskRecord

MiB = 1024 * 1024


# --------------------------------------------------------------------------- executor metrics at heartbeats


def sample_executor_metrics(run: AppRun) -> None:
    by_exec: dict[str, list[TaskRecord]] = {}
    for st in run.all_stage_records():
        for t in st.tasks:
            by_exec.setdefault(t.executor.id, []).append(t)
    interval = cal.HEARTBEAT_INTERVAL_MS
    for ex in run.executors:
        tasks = sorted(by_exec.get(ex.id, []), key=lambda t: (t.launch, t.task_id))
        rng = substream(run.spec.seed, f"heartbeats/{ex.id}")
        pause = cal.YOUNG_GC_PAUSE_MS * math.exp(rng.gauss(0, 0.15))
        t = ex.registered_at + interval + rng.randrange(interval)  # Heartbeater initial delay
        i = 0
        active: list[TaskRecord] = []
        gc_finished = full_finished = full_pause = 0.0
        stages_seen: set[int] = set()
        end = run.app_end if ex.exit_at is None else ex.exit_at
        cached = run.storage_log.get(ex.id, [])  # (time, cached bytes in its MemoryStore from then on)
        cached_t = [c[0] for c in cached]
        while t < end:
            while i < len(tasks) and tasks[i].launch <= t:
                active.append(tasks[i])
                stages_seen.add(tasks[i].stage_id)
                i += 1
            still = []
            for tk in active:
                if tk.finish <= t:
                    gc_finished += tk.result.metrics.jvm_gc_time
                    full_finished += tk.result.gc_full_ms
                    full_pause = max(full_pause, tk.result.gc_full_pause_ms)
                else:
                    still.append(tk)
            active = still
            if active:
                k = bisect.bisect_right(cached_t, t)
                snap = _snapshot(ex, active, t, gc_finished, pause, len(stages_seen), rng,
                                 cached[k - 1][1] if k else 0, full_finished, full_pause,
                                 run.retained_heap(ex.id, t)[0])
                for tk in active:
                    tk.exec_metrics = _peak(tk.exec_metrics, snap)
            t += interval


def _snapshot(ex, active: list[TaskRecord], t: int, gc_finished: float, pause: float, stages: int,
              rng, cached: int = 0, full_finished: float = 0.0, full_pause: float = 0.0,
              retained: float = 0.0) -> ExecutorMetrics:
    exec_mem = 0
    gc_running = full_running = 0.0
    fetching = 0
    for tk in active:
        frac = (t - tk.launch) / max(1, tk.duration)
        exec_mem += int(tk.result.exec_memory * min(1.0, frac / 0.7))
        gc_running += tk.result.metrics.jvm_gc_time * frac
        full_running += tk.result.gc_full_ms * frac
        full_pause = max(full_pause, tk.result.gc_full_pause_ms)
        fetching += tk.result.fetching
    # broadcast blocks, plus the cached DataFrame blocks its MemoryStore holds
    storage = 1_100_000 + min(stages, 40) * 38_000 + rng.randrange(60_000) + cached
    # (plus what user code keeps alive outside Spark's pools: a UDF's static map, model.memo)
    heap = (cal.JVM_BASE_HEAP + len(active) * cal.JVM_HEAP_PER_RUNNING_TASK * rng.uniform(0.5, 1.5)
            + exec_mem + storage + rng.uniform(0.0, 0.16) * ex.heap_bytes + retained)
    gc_time = int(gc_finished + gc_running)
    # the "G1 Old Generation" bean: full GCs, each one pause of the whole JVM that every running task counted
    full = full_finished + full_running
    major = int(full / ex.cores)
    minor = int(gc_finished - full_finished + gc_running - full_running) if full else gc_time
    return ExecutorMetrics(
        jvm_heap_memory=int(min(heap, ex.heap_bytes - 1)),
        jvm_off_heap_memory=int(cal.JVM_OFF_HEAP_BASE + stages * cal.JVM_OFF_HEAP_PER_STAGE
                                + rng.randrange(4 * MiB)),
        on_heap_execution_memory=exec_mem,
        on_heap_storage_memory=storage,
        on_heap_unified_memory=exec_mem + storage,
        direct_pool_memory=int(cal.DIRECT_POOL_BASE + fetching * cal.DIRECT_POOL_PER_FETCH + rng.randrange(3 * MiB)),
        minor_gc_count=int(minor / pause),
        minor_gc_time=minor,
        major_gc_count=max(1, int(major / full_pause)) if major and full_pause else 0,
        major_gc_time=major,
        total_gc_time=minor + major,
    )


def _peak(a: ExecutorMetrics, b: ExecutorMetrics) -> ExecutorMetrics:
    return ExecutorMetrics(**{k: max(getattr(a, k), getattr(b, k)) for k in a.__dataclass_fields__})


# --------------------------------------------------------------------------- events


def stage_info(st: StageRecord, submitted: int | None = None, completed: int | None = None,
               accums=None, failure: str | None = None) -> StageInfo:
    return StageInfo(st.stage_id, st.attempt, st.name, st.num_tasks, st.rdds, st.parent_ids, st.details,
                     submitted, completed, failure, accums or [])


def job_result(job: JobRecord):
    """JobSucceeded, or JobFailed with the SparkException the DAGScheduler failed the job with (ref10)."""
    if job.failure is None:
        return JobSucceeded()
    stack = CANCEL_JOB_STACK if job.cancelled else ABORT_STAGE_STACK
    return JobFailed(ExceptionInfo(job.failure, [StackTraceElement(*f) for f in stack]))


def build_events(run: AppRun) -> list[Event]:
    sample_executor_metrics(run)
    spec = run.spec
    yapp = run.yapp
    am = run.am_host
    rng = substream(spec.seed, "emit")
    t0 = run.t0
    sizing = spec.sizing

    driver_bm = BlockManagerId("driver", am.name, run.driver_bm_port)  # spark.driver.host: canonical FQDN
    driver_mem = unified_memory_max(sizing.driver_heap_bytes, run.memory_fraction)
    t_bm = t0 + rng.randint(*cal.DRIVER_BLOCK_MANAGER_MS)
    preamble: list[Event] = [
        LogStart(),
        ResourceProfileAdded(
            resource_profile_id=0,
            executor_resources=_executor_resources(run),
            task_resources={"cpus": TaskResourceRequest("cpus", 1.0)},
        ),
        BlockManagerAdded(driver_bm, driver_mem, t_bm, driver_mem, 0),
        environment_update(run.env_app, cluster=spec.cluster),
        ApplicationStart(
            app_name=spec.app_name, app_id=yapp.app_id, timestamp=t0, user=spec.user,
            app_attempt_id=str(yapp.attempt),
            driver_logs=container_log_urls(am.nm, yapp.am_container_id, spec.user),
            driver_attributes=container_attributes(am.nm, yapp.am_container_id, spec.user, spec.cluster.rm_cluster_id),
        ),
    ]

    ledger = DriverLedger()
    tl = Timeline()
    active_jobs: dict[int, set[int]] = {}  # job id -> its stages (DAGScheduler.jobIdToStageIds)
    for t, kind, obj in run.log:
        if kind == "executor_added":
            ex = obj
            info = ExecutorInfo(host=ex.host.name, total_cores=ex.cores,
                                log_urls=container_log_urls(ex.host.nm, ex.container_id, spec.user),
                                attributes=container_attributes(ex.host.nm, ex.container_id, spec.user,
                                                                spec.cluster.rm_cluster_id),
                                resources={}, resource_profile_id=0, registration_time=ex.registered_at)
            tl.add(t, ExecutorAdded(ex.registered_at, ex.id, info))
        elif kind == "block_manager_added":
            ex = obj
            if t > run.app_end:  # registered while the SparkContext stopped: its listener bus is gone
                continue
            bm = BlockManagerId(ex.id, ex.host.name, ex.block_manager_port)
            tl.add(t, BlockManagerAdded(bm, ex.max_memory, ex.block_manager_at, ex.max_memory, 0))
        elif kind == "block_manager_removed":
            ex = obj
            tl.add(t, BlockManagerRemoved(BlockManagerId(ex.id, ex.host.name, ex.block_manager_port), t))
        elif kind == "executor_removed":
            ex, reason = obj
            tl.add(t, ExecutorRemoved(t, ex.id, reason))
        elif kind == "job_start":
            job = obj
            infos = [stage_info(run.stages[s]) for s in job.stage_ids]
            tl.add(t, JobStart(job.job_id, job.submitted, infos, list(job.stage_ids), java_properties(job.props)))
            active_jobs[job.job_id] = set(job.stage_ids)
        elif kind == "stage_submitted":
            tl.add(t, _submitted(ledger, obj))
        elif kind == "task_start":
            tk = obj
            tl.add(t, TaskStart(tk.stage_id, tk.attempt, _task_info(tk)))
        elif kind == "task_getting_result":  # a TaskResultGetter thread starts fetching an indirect result
            tk = obj
            tl.add(t, TaskGettingResult(_task_info(tk)))
        elif kind == "task_end":
            tl.add(t, _task_end(ledger, obj))
        elif kind == "task_resubmitted":  # the same TaskInfo as its success, no metrics (ref10, ref12)
            tk = obj
            tl.add(t, lambda tk=tk: TaskEnd(tk.stage_id, tk.attempt, tk.task_type, Resubmitted(),
                                            _task_info(tk, tk.finish, tk.success_accums),
                                            ExecutorMetrics(jvm_heap_memory=-1), None))
        elif kind == "stage_completed":
            tl.add(t, _completed(ledger, obj))
        elif kind == "job_end":
            tl.add(t, JobEnd(obj.job_id, obj.completed, job_result(obj)))
            done = active_jobs.pop(obj.job_id, set())
            gone = done - set().union(*active_jobs.values())  # cleanupStateForJobAndIndependentStages
            tl.add(t, _stages_removed(ledger, gone))
        elif kind in ("sql_start", "sql_update"):
            tl.add(t, _plan_event(ledger, kind, t, *obj))
        elif kind == "sql_metric_update":
            tl.add(t, _metric_update(ledger, *obj))
        elif kind == "unpersist_rdd":
            tl.add(t, UnpersistRDD(obj))
        elif kind == "driver_accum":
            exec_id, updates = obj
            tl.add(t, DriverAccumUpdates(exec_id, [[i, v] for i, v in updates]))
        elif kind == "sql_end":
            tl.add(t, SQLExecutionEnd(obj.execution_id, obj.end, obj.error or ""))
        else:
            raise ValueError(kind)
    tl.add(run.app_end, ApplicationEnd(run.app_end))
    return tl.events(preamble)


def _executor_resources(run: AppRun) -> dict[str, ExecutorResourceRequest]:
    """The default ResourceProfile's executor requests; an explicit spark.executor.memoryOverhead is one of
    them. ExecutorResourceRequests keeps them in a ConcurrentHashMap: JsonProtocol writes them in its order."""
    sz = run.spec.sizing
    req = {"cores": sz.cores, "memory": sz.memory_mb, "offHeap": 0}
    if "spark.executor.memoryOverhead" in run.conf:
        req["memoryOverhead"] = sz.executor_overhead_mb
    return {k: ExecutorResourceRequest(k, req[k]) for k in java_properties_order(list(req))}


def _task_info(tk: TaskRecord, finish: int = 0, accums=None) -> TaskInfo:
    ended = bool(finish)
    return TaskInfo(tk.task_id, tk.index, tk.task_attempt, tk.partition, tk.launch, tk.executor.id,
                    tk.executor.host.name, tk.locality, speculative=tk.speculative,
                    getting_result_time=tk.getting_result, finish_time=finish,
                    failed=ended and tk.failure is not None, killed=ended and tk.killed is not None,
                    accumulables=accums or [])


def _stages_removed(ledger: DriverLedger, stage_ids: set[int]):
    """Not an event: the ledger learns, in log order, which stages left the DAGScheduler with their job."""
    def make():
        for sid in stage_ids:
            ledger.stage_removed(sid)
        return None
    return make


def _submitted(ledger: DriverLedger, st: StageRecord):
    def make():
        ledger.register_stage_attempt(st.stage_id, st.attempt, st.accum_base)
        return StageSubmitted(stage_info(st, st.submitted), java_properties(st.props))
    return make


def _plan_event(ledger: DriverLedger, kind: str, t: int, qrec, text: str, info, details: str):
    def make():
        ledger.define_plan_metrics(info)
        if kind == "sql_start":
            return SQLExecutionStart(qrec.execution_id, qrec.execution_id, qrec.description, details, text, info, t)
        return SQLAdaptiveExecutionUpdate(qrec.execution_id, text, info)
    return make


def _metric_update(ledger: DriverLedger, exec_id: int, metrics: list):
    def make():
        for m in metrics:
            if m.accumulator_id not in ledger.defs:
                ledger.define(AccumulatorDef(m.accumulator_id, m.name))
        return SQLAdaptiveSQLMetricUpdates(exec_id, metrics)
    return make


def _task_end(ledger: DriverLedger, tk: TaskRecord):
    if tk.killed is not None:  # TaskKilled: the metrics so far, merged unless the stage is gone (ref09)
        def make_killed():
            m = tk.killed_metrics
            if m is None:  # it had finished; its copy won: no metrics, no updates
                reason = TaskKilled(tk.killed, [])
                ledger.task_end(tk.stage_id, tk.attempt, reason, None)
                return TaskEnd(tk.stage_id, tk.attempt, tk.task_type, reason, _task_info(tk, tk.finish),
                               ExecutorMetrics(), None)
            reason = TaskKilled(tk.killed, ledger.failure_updates(tk.stage_id, tk.attempt, m, touched=tk.touched))
            accums = ledger.task_end(tk.stage_id, tk.attempt, reason, m, touched=tk.touched)
            return TaskEnd(tk.stage_id, tk.attempt, tk.task_type, reason, _task_info(tk, tk.finish, accums),
                           tk.exec_metrics, m)
        return make_killed

    if not tk.ok:  # ExecutorLostFailure: no metrics, no accumulables, unset executor metric peaks
        def make_failed():
            ledger.task_end(tk.stage_id, tk.attempt, tk.failure, None)
            return TaskEnd(tk.stage_id, tk.attempt, tk.task_type, tk.failure, _task_info(tk, tk.finish),
                           ExecutorMetrics(jvm_heap_memory=-1), None)
        return make_failed

    def make():
        m = tk.result.metrics
        accums = ledger.task_end(tk.stage_id, tk.attempt, Success(), m, touched=tk.touched, external=tk.sql)
        tk.success_accums = accums
        return TaskEnd(tk.stage_id, tk.attempt, tk.task_type, Success(), _task_info(tk, tk.finish, accums),
                       tk.exec_metrics, m)
    return make


def _completed(ledger: DriverLedger, st: StageRecord):
    def make():
        return StageCompleted(stage_info(st, st.submitted, st.completed,
                                         ledger.stage_accumulables(st.stage_id, st.attempt), st.failure))
    return make
