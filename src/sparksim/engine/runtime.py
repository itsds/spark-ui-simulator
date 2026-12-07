"""Run a PySpark DataFrame application on the simulated YARN cluster.

`AppRun` wires the pieces together and plays the driver:

* YARN places the AM; Spark's YarnAllocator asks the ResourceManager for executor
  containers (`engine.yarn_am`), executors register over a few seconds and
  scheduling starts once 80 % of the initial target have (minRegisteredResourcesRatio).
  NodeManagers watch each container's physical memory and kill it when it exceeds
  the container size; the driver then fails the executor's running tasks
  (ExecutorLostFailure), re-runs them elsewhere and YARN starts a replacement.
  With `spark.dynamicAllocation.enabled` the executor count follows the task
  backlog and idle executors are released (`engine.dynalloc`).
* Each query is a DataFrame action planned by `sql.dataframe` and run by
  `sql.aqe.AdaptiveExecution` the way Spark 3.5 runs it with AQE on (the
  default): every shuffle exchange is materialized by its own map-stage job;
  independent ones are submitted together, a broadcast job follows a few ms
  later on its own thread, a stage that probes a broadcast waits for it; after
  each query stage AQE re-plans, coalesces the next shuffle read from the real
  partition sizes, and the last job re-creates the finished map stages as
  **skipped** stages. The SQL tab's events (plans, AQE updates, driver-side
  metrics) are recorded as they happen, and every task reports its SQL metrics.
* DAGScheduler bookkeeping: job, stage, task, RDD, scope and accumulator ids in
  allocation order; `Stage IDs` in Scala HashSet order; properties as the
  driver posts them.
* Write jobs create real files on the simulated HDFS (replica 1 on the writing
  executor's host), so later scans of them are planned from what was written.
* Stage attempts: a stage runs again over its missing partitions. Without the external
  shuffle service an executor's map output dies with it (YARN preemption, a kill): a
  running map stage re-queues its finished tasks (Resubmitted), reduce tasks that still
  had to fetch from it fail (FetchFailed), the stage attempt fails and the DAGScheduler
  re-runs the lost map partitions, then the stage (ref12, ADR-044).

Everything that happens is recorded with its simulated time; `engine.emit`
turns the records into the event log.
"""

from __future__ import annotations

import math
import random
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime

import numpy as np

from ..cost import calibration as cal
from ..cost.model import StageContext, TaskEnv, TaskPlan, TaskResult, killed_metrics, simulate_task
from ..environment import CLUSTER_SPARK_DEFAULTS, PySparkYarnApp, hadoop_defaults, spark_properties
from ..eventlog import (
    SHUFFLE_READ_ACCUMS,
    BlockManagerId,
    ExecutorLostFailure,
    ExecutorMetrics,
    IdAllocator,
    RDDInfo,
    SQLPlanMetric,
    TaskMetrics,
)
from ..eventlog.ordering import scala_int_hashset_order
from ..eventlog.reasons import FetchFailed
from ..model.cluster import (
    Cluster,
    ClusterSpec,
    Executor,
    ExecutorSizing,
    Host,
    build_cluster,
)
from ..model.files import max_split_bytes, plan_scan
from ..model.hdfs import Hdfs
from ..model.murmur3 import partition_id
from ..model.shuffle import (
    ShuffleExchange,
    coalesce_partitions,
    dimension_row_shares,
    fanout_weights,
    key_shares,
    row_shares_split,
)
from ..model.workload import (
    CacheSink,
    CacheSource,
    LocalRowsSource,
    ResultSink,
    ScanSource,
    ShuffleSink,
    ShuffleSource,
    StageSpec,
    WriteSink,
)
from ..rng import lognormal, numpy_rng, substream
from ..sched.scheduler import LOCALITY_NAMES, Launch, SpeculationConf, TaskScheduler, TaskSet
from ..sched.sim import Signal, Sim, any_of
from ..sql import metrics as sqlm
from ..sql import nodes as sqln
from ..sql.aqe import AdaptiveExecution, StaticExecution
from ..sql.dataframe import LCollect, LLocalRows, PlanContext, PlanIds, SparkSession, SqlQuery, is_static
from ..sql.explain import explain_formatted, tree_string
from ..sql.expr import ExprIds
from ..sql.planinfo import allocate_metrics, plan_info
from ..sql.scopes import ScopeSimulator
from ..yarn import YarnApp, container_work_dir
from . import callsites
from .dynalloc import DynAllocConf, ExecutorAllocationManager
from .yarn_am import ResourceManager, YarnAllocator, container_memory, pmem_diagnostics

MiB = 1024 * 1024


def iso_ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso).astimezone(UTC).timestamp() * 1000)


# --------------------------------------------------------------------------- spec


@dataclass(frozen=True)
class TablePartition:
    """One `column=value` directory of a partitioned table, with `volume` x the dataset's `files` files
    (a day's traffic relative to the dataset's day; a partition still being written holds what has landed)."""

    value: str
    volume: float = 1.0


@dataclass(frozen=True)
class StreamingLayout:
    """How a Structured Streaming file sink wrote a day of a dataset (fault `small_files`): `rows` in `batches`
    micro-batches of `files_per_batch` files, each file one row group with a footer of ~`footer_bytes`."""

    rows: int
    batches: int
    files_per_batch: int
    footer_bytes: int


@dataclass(frozen=True)
class InputDataset:
    """A table directory that exists before the app runs (written by upstream jobs).

    `keys`: how the values of the columns the queries join or group on are distributed in this data
    (distinct values, rows per key, hot keys). The engine doesn't read them; the app's queries take
    their `KeySpace`s from here, which is where key-skew faults change the data (`sparksim.scenario`).

    `partitions`: `path` is the root of a table partitioned by `partition_column`, one directory per
    partition. Only the directories a job lists need to be described: the first partition's files are drawn
    exactly as an unpartitioned dataset of `path/column=value` would be (the same day's files whether a job
    reads the table root or that one directory), the others from random streams of their own.
    `arrival_lag`: for a table partitioned by the day its rows landed, the share of a day's rows that land
    k = 0, 1, 2, ... days later (late events); the queries derive the pass rate of an event-date predicate
    in each partition from it.

    `added_columns`: columns appended to the table's schema since the workload described it (fault
    `duplicate_keys`: an SCD2 history's validity columns); the queries scan the table with them.

    `table`: the table's schema with each column's Parquet bytes per row, where the queries take it from this
    dataset (an upstream writer whose files encode columns differently changes it: fault `small_files`).
    `hourly_traffic`: the share of a day's rows that arrive in each hour (UTC), for writers that append as rows
    arrive. `stream`: the files were written by a streaming sink, micro-batch by micro-batch (fault
    `small_files`), instead of by a batch job (`files` x `mean_file_bytes`).
    """

    path: str
    files: int
    mean_file_bytes: int
    file_size_sigma: float
    bytes_per_row: float  # Parquet bytes per row (all columns)
    row_group_bytes: int = 96 * MiB  # compressed Parquet row-group size of the upstream writer
    keys: dict = field(default_factory=dict, compare=False)  # column -> KeySpace
    partition_column: str = ""
    partitions: tuple[TablePartition, ...] = ()
    arrival_lag: tuple[float, ...] = ()
    # columns an upstream change appended to the table's schema: (name, type, avg string length, Parquet bytes)
    added_columns: tuple[tuple[str, str, float, float], ...] = ()
    table: object = field(default=None, compare=False)  # sql.dataframe.Table
    hourly_traffic: tuple[float, ...] = ()
    stream: StreamingLayout | None = None

    def partition_dir(self, p: TablePartition) -> str:
        return f"{self.path}/{self.partition_column}={p.value}"


@dataclass(frozen=True)
class AppSpec:
    seed: int
    app_name: str
    user: str
    script: str
    started_at: str  # ISO-8601 SparkContext start
    app_seq: int
    cluster: ClusterSpec
    sizing: ExecutorSizing
    inputs: tuple[InputDataset, ...]
    queries: tuple[SqlQuery, ...]
    conf: tuple[tuple[str, str], ...] = ()  # spark-submit --conf (in submission order)
    queue: str = "default"
    aqe: bool = True
    submit_to_start_ms: tuple[int, int] = (5_200, 8_400)  # spark-submit → AM container → SparkContext start
    stop_ms: tuple[int, int] = (600, 1_800)  # last action → SparkContext.stop()
    # Fault injection (sparksim.scenario.faults): inputs of the simulation, never its outputs.
    native_memory_per_task: int = 0  # bytes of native memory each running task holds in its container
    executor_kills: tuple[ExecutorKill, ...] = ()
    preemptions: tuple[Preemption, ...] = ()
    # YARN application attempt (`run_attempts`): a failed attempt that isn't the last is followed by the next
    # one, with the same submission, cluster and data (`data_seed`) and its own randomness (`seed`).
    attempt: int = 1
    submitted_at_ms: int | None = None  # spark-submit time of attempt 1 (spark.app.submitTime)
    data_seed: int | None = None  # the cluster and the input data (default: seed)
    # spark-submit --jars / --files on HDFS (spark.yarn.dist.*): (hdfs path, bytes). Every NodeManager
    # localizes them before the app's first container on it starts; hosts in `localized_hosts` have them.
    dist_resources: tuple[tuple[str, int], ...] = ()
    localized_hosts: frozenset[str] = frozenset()


@dataclass(frozen=True)
class ExecutorKill:
    """SIGKILL to executor `executor`'s JVM `at_ms` after the application started (exit code 137)."""

    executor: str
    at_ms: int


@dataclass(frozen=True)
class Preemption:
    """Another queue's app needs its guaranteed share back: from `at_ms` after the application started, the
    CapacityScheduler's preemption policy takes `containers` of this app's executor containers (the youngest
    first, never the AM), and the queue has no room for replacements until `until_ms`."""

    at_ms: int
    containers: int
    until_ms: int


# --------------------------------------------------------------------------- records


@dataclass
class Broadcast:
    """A TorrentBroadcast the driver created: task binaries, the Parquet reader's Hadoop conf, relations."""

    id: int
    kind: str  # task_binary | hadoop_conf | relation
    created: int
    piece_bytes: int  # serialized (compressed) size, split in spark.broadcast.blockSize (4 MiB) pieces
    value_bytes: int  # deserialized size in the MemoryStore
    callsite: str

    @property
    def pieces(self) -> int:
        return max(1, -(-self.piece_bytes // (4 * MiB)))


@dataclass
class TaskRecord:
    stage_id: int
    attempt: int
    index: int
    task_id: int
    executor: Executor
    locality: str
    launch: int
    finish: int
    task_type: str
    result: TaskResult
    touched: frozenset
    exec_metrics: ExecutorMetrics = field(default_factory=ExecutorMetrics)
    sql: list[tuple[int, int]] = field(default_factory=list)  # SQL metric (accumulator id, update)
    task_attempt: int = 0  # TaskInfo.Attempt (retries of the same index)
    failure: ExecutorLostFailure | FetchFailed | None = None  # its executor was lost, or a shuffle fetch failed
    speculative: bool = False  # TaskInfo.Speculative: a copy launched by speculation
    killed: str | None = None  # TaskKilled reason when the attempt was killed
    kill_reqs: list[tuple[int, str]] = field(default_factory=list)  # (driver asked at, reason)
    killed_metrics: TaskMetrics | None = None  # what the killed attempt reported (None: it had finished)
    interrupted: bool = False  # the kill interrupted its I/O ("Executor interrupted and killed")
    partition: int = -1  # TaskInfo.Partition ID (the index in a retry attempt's task set differs)
    resubmitted: bool = False  # a finished map task whose output died with its executor (no shuffle service)
    fetch_retry: bool = False  # its failed fetch was retried once (the request was in flight at the death)
    extra_fetch: tuple | None = None  # FetchFailed: (exchange, join side, dead executor, at, variant, blocks)
    success_accums: list | None = None  # the Accumulables its Success TaskEnd listed (a Resubmitted repeats them)
    getting_result: int = 0  # TaskInfo.Getting Result Time: a TaskResultGetter thread started fetching its result

    def __post_init__(self):
        if self.partition < 0:
            self.partition = self.index

    @property
    def duration(self) -> int:
        return self.finish - self.launch

    @property
    def ok(self) -> bool:
        return self.failure is None and self.killed is None


@dataclass
class StageRecord:
    stage_id: int
    attempt: int
    name: str
    details: str
    num_tasks: int
    rdds: list[RDDInfo]
    parent_ids: list[int]
    task_type: str
    query: int
    spec: StageSpec | None = None
    skipped: bool = False
    submitted: int | None = None
    completed: int | None = None
    props: dict[str, str] | None = None
    accum_base: int | None = None
    tasks: list[TaskRecord] = field(default_factory=list)
    by_index: dict[int, TaskRecord] = field(default_factory=dict)
    plans: list[TaskPlan] = field(default_factory=list)
    ctx: StageContext | None = None
    exchange: str | None = None  # shuffle this map stage writes
    top_scope: tuple[int, str] | None = None
    done: Signal | None = None
    plan_root: object = None  # the stage's physical plan (SQL metrics)
    taskset: TaskSet | None = None
    task_binary_bc: int | None = None
    scan_bcs: list[int] = field(default_factory=list)  # Hadoop conf broadcasts of its scans
    epoch: int = 0  # MapOutputTracker epoch its tasks carry
    failure: str | None = None  # StageInfo.failureReason: the stage was aborted or cancelled
    abort_tid: int | None = None  # the lost attempt whose failure aborted it (spark.task.maxFailures)
    native_funcs: list = field(default_factory=list)  # functions it evaluates that hold memory outside the heap
    # functions with a static result cache it evaluates (model.memo): [(the operator's plan node, its caches)]
    memo_nodes: list = field(default_factory=list)
    # Stage attempts (DAGScheduler). `run.stages[id]` is the stage's first record: attempt 0, or the skipped
    # stage a job re-created; every submitted attempt has its own record (`run.attempts_of`).
    partitions: list[int] | None = None  # task index -> partition (None: all, in order)
    base: StageRecord | None = None  # the stage's first record (None: this is it)
    orig: StageRecord | None = None  # a re-created stage: the map stage that first wrote its shuffle
    next_attempt: int = 0  # on the base: Stage.nextAttemptId
    finished: set[int] = field(default_factory=set)  # on the base of a result stage: partitions its job finished
    running: bool = False  # on the base: in runningStages
    job: JobRecord | None = None  # on the base: the job it runs for
    fetch_failed: bool = False  # this attempt failed with a FetchFailed
    full_tasks: int = 0  # on the base: the stage's partitions

    def part(self, index: int) -> int:
        return index if self.partitions is None else self.partitions[index]

    @property
    def root(self) -> StageRecord:
        return self.base or self


@dataclass
class JobRecord:
    job_id: int
    query: int
    submitted: int
    stage_ids: list[int]
    final_stage: int
    props: dict[str, str]
    completed: int | None = None
    done: Signal | None = None
    failure: str | None = None  # JobFailed's exception message
    cancelled: bool = False  # failed by cancellation (handleJobCancellation), not by its own stage
    waiting: list = field(default_factory=list)  # stages waiting for their parents (waitingStages)
    missing_parents: list[int] = field(default_factory=list)  # parents the final stage waited for at submission
    on_done: object = None  # the job's success handler (map output stats, broadcast, AQE)
    qrec: object = None  # the SQL execution it belongs to


@dataclass
class QueryRecord:
    execution_id: int
    description: str
    start: int
    end: int | None = None
    job_ids: list[int] = field(default_factory=list)
    error: str | None = None  # SQLExecutionEnd.errorMessage
    failed: Signal | None = None  # fires when one of its jobs fails
    planned_at: int = 0  # the driver starts listing the files read and planning the query
    scans: list = field(default_factory=list)  # [(FileSourceScan of the initial plan, files listed)]


class QueryFailed(Exception):
    """The action's job failed: Py4JJavaError in the PySpark driver (nothing catches it)."""


# --------------------------------------------------------------------------- run


class AppRun:
    def __init__(self, spec: AppSpec):
        self.spec = spec
        seed = spec.seed
        self.world_seed = world = spec.seed if spec.data_seed is None else spec.data_seed
        self.rng = substream(seed, "driver")
        self.cluster: Cluster = build_cluster(spec.cluster, world)
        self.yapp = YarnApp(spec.cluster.cluster_timestamp, spec.app_seq, attempt=spec.attempt,
                            epoch=spec.cluster.rm_epoch)
        self.t0 = iso_ms(spec.started_at)
        self.submit_time = self.t0 - self.rng.randint(*spec.submit_to_start_ms)
        if spec.submitted_at_ms is not None:
            self.submit_time = spec.submitted_at_ms

        # YARN: the AM container (driver), then Spark's YarnAllocator asks the RM for executor containers.
        conf = {**CLUSTER_SPARK_DEFAULTS, **dict(spec.conf)}  # the cluster's spark-defaults.conf, then --conf
        yarn_rng = substream(seed, "yarn-allocation")
        min_mb = spec.cluster.min_allocation_mb
        exec_mb = spec.sizing.container_mb(min_mb)
        if exec_mb > spec.cluster.max_allocation_mb:
            raise ValueError(f"executor container {exec_mb} MB exceeds yarn.scheduler.maximum-allocation-mb")
        am_mb = spec.sizing.am_container_mb(min_mb)
        self.am_host: Host = yarn_rng.choice([h for h in self.cluster.hosts if self.cluster.free_mb[h.name] >= am_mb])
        self.am_request_time = self.t0 + yarn_rng.randint(*cal.AM_REQUEST_DELAY_MS)
        excluded = conf.get("spark.yarn.exclude.nodes", "")
        self.excluded_nodes = sorted(h.strip() for h in excluded.split(",") if h.strip())
        self.rm = ResourceManager(self.cluster, yarn_rng, exec_mb, frozenset(self.excluded_nodes))
        self.rm.free[self.am_host.name] -= am_mb
        self.dynalloc_conf = (DynAllocConf.from_conf(conf)
                              if conf.get("spark.dynamicAllocation.enabled", "false") == "true" else None)
        self.ess_enabled = conf.get("spark.shuffle.service.enabled", "false") == "true"
        initial = self.dynalloc_conf.initial_executors if self.dynalloc_conf else spec.sizing.instances
        self.allocator = YarnAllocator(self, self.rm, self.yapp, spec.sizing, yarn_rng, target=initial)
        self.min_registered = math.ceil(initial * cal.MIN_REGISTERED_RATIO)
        self.executors: list[Executor] = []  # every executor that registered, in registration order
        self.executor_by_id: dict[str, Executor] = {}
        self.yarn_log: list[tuple[int, str, object]] = []  # YARN/AM/driver happenings for the container logs
        self.conf = conf
        # UnifiedMemoryManager: (heap - 300 MiB) * spark.memory.fraction, storageFraction of it safe from execution
        self.memory_fraction = float(conf.get("spark.memory.fraction", cal.MEMORY_FRACTION))
        self.storage_fraction = float(conf.get("spark.memory.storageFraction", cal.STORAGE_FRACTION))
        self.java_home = "/usr/lib/jvm/java-17-openjdk-amd64"
        self.nm_log_dir = "/data/1/yarn/container-logs"
        self.nm_local_dirs = "/data/1/yarn/nm,/data/2/yarn/nm,/data/3/yarn/nm"
        self.driver_bm_port = substream(seed, "driver-ports").randint(33000, 46000)
        self.rm_ip = "10.31.0.5"
        self.executor_java_opts = ""
        self.stopping = False
        self.scheduling_started: int | None = None
        self.hdfs = Hdfs(self.cluster, substream(world, "hdfs"))
        for d in spec.inputs:
            dirs = [(d.path, d.files, None)] if not d.partitions else [
                (d.partition_dir(p), max(1, round(d.files * p.volume)),
                 None if i == 0 else f"hdfs/{d.partition_dir(p)}") for i, p in enumerate(d.partitions)]
            for path, files, stream in dirs:
                if d.stream is not None:  # fault small_files: a streaming sink appended the day batch by batch
                    s = d.stream
                    self.hdfs.create_streaming_dataset(path, s.rows, d.bytes_per_row, s.batches, s.files_per_batch,
                                                       d.hourly_traffic, s.footer_bytes,
                                                       substream(world, f"names/{path}"))
                    continue
                self.hdfs.create_dataset(path, files, d.mean_file_bytes, d.file_size_sigma, d.bytes_per_row,
                                         _upstream_file_namer(substream(world, f"names/{path}"), path),
                                         row_group_bytes=d.row_group_bytes,
                                         rng=substream(world, stream) if stream else None)
        am = self.am_host
        self.env_app = PySparkYarnApp(
            app=self.yapp, app_name=spec.app_name, user=spec.user, script=spec.script, am_node=am.nm,
            rm_host=spec.cluster.rm_host, submit_time=self.submit_time, start_time=self.t0,
            driver_port=self.rng.randint(33000, 46000),
            executor_memory=f"{spec.sizing.memory_mb // 1024}g",
            driver_memory=f"{spec.sizing.driver_memory_mb // 1024}g",
            executor_cores=spec.sizing.cores, executor_instances=spec.sizing.instances or None,
            extra_conf=dict(spec.conf), rm_standby_hosts=spec.cluster.rm_standby_hosts,
        )
        # SQL jobs carry the whole Spark conf in their properties (SQLExecution.withSQLConfPropagated).
        self.base_props = spark_properties(self.env_app)
        self.sim = Sim(self.t0)
        self.ready = self.sim.signal()  # enough executors registered to start scheduling
        if self.min_registered == 0:
            self.ready.fire()
        self.speculation = SpeculationConf.from_conf(conf)
        self.kill_rng = substream(seed, "task-kills")
        self.sched = TaskScheduler(self.sim, substream(seed, "scheduler"), self.cluster.rack_of,
                                   speculation=self.speculation, kill_latency=self._kill_latency)
        self.dynalloc = (ExecutorAllocationManager(self, self.dynalloc_conf, spec.sizing.cores)
                         if self.dynalloc_conf else None)

        # DAGScheduler / SparkContext counters
        self.job_ids = IdAllocator(0)
        self.stage_ids = IdAllocator(0)
        self.rdd_ids = IdAllocator(0)
        self.scope_ids = IdAllocator(0)
        self.shuffle_ids = IdAllocator(0)
        self.accum_ids = IdAllocator(0)
        self.accum_ids.skip(1)  # PySpark's PythonAccumulatorV2 (ID 0) at SparkContext start

        # SQL: expression ids, plan ids, the session the apps' DataFrames are built with
        self.expr_ids = ExprIds(0)
        self.plan_ids = PlanIds(substream(seed, "plan-ids"))
        self.spark = SparkSession(self.expr_ids, {**self.base_props, **dict(spec.conf)})
        self.scope_sim = ScopeSimulator(self.scope_ids, self.rdd_ids, substream(seed, "scopes"))
        self.spark.local_rdds = self._local_rdds
        self.stage_stats: dict[str, tuple[int, int]] = {}  # query stage -> (sizeInBytes, rowCount)
        self.scan_parts: dict[tuple, list] = {}  # (path, selected partition directories) -> file partitions

        self.jobs: list[JobRecord] = []
        self.stages: dict[int, StageRecord] = {}
        self.queries: list[QueryRecord] = []
        self.exchanges: dict[str, ShuffleExchange] = {}
        self.map_stage_of: dict[str, StageRecord] = {}  # exchange -> the stage that wrote it
        self.log: list[tuple[int, str, object]] = []  # (time, kind, payload) in simulation order
        self.exec_launched: dict[str, int] = {}
        self.py_workers: dict[str, int] = {}  # Python UDF tasks launched per executor (its first `cores` fork workers)
        self.exec_stages: dict[str, set[int]] = {}  # stages that ran tasks on each executor
        self.task_records: dict[int, TaskRecord] = {}
        self.compile_end: dict[tuple[int, int, str], int] = {}
        self.stage_rng: dict[int, random.Random] = {}
        self.stage_nprng: dict[int, object] = {}
        self.fetch_batch_prop = False  # __fetch_continuous_blocks_in_batch_enabled sticks once set
        self.bc_ids = IdAllocator(0)
        self.broadcasts: dict[int, Broadcast] = {}
        self.scan_bc: dict[int, int] = {}  # id(FileSourceScan) -> its Hadoop conf broadcast
        self.relation_bc: dict[str, int] = {}  # broadcast exchange name -> relation broadcast
        self.bc_rng = substream(seed, "broadcasts")
        self.epoch = 0  # MapOutputTrackerMaster epoch: +1 per finished map stage and per lost executor
        self.scan_split_bytes: dict[str, tuple[int, int]] = {}  # path -> (maxSplitBytes, openCost)
        self.app_end: int | None = None
        # YARN retries a failed AM up to spark.yarn.maxAppAttempts, capped by the RM's am.max-attempts (2).
        rm_max = int(hadoop_defaults()["yarn.resourcemanager.am.max-attempts"])
        self.max_app_attempts = min(int(conf.get("spark.yarn.maxAppAttempts", rm_max)), rm_max)
        # How the driver program ended (the AM's "Final app status"); a failed query ends it with status 1.
        self.final_status = "SUCCEEDED"
        self.exit_code = 0
        self.failed_query: QueryRecord | None = None
        # The DAGScheduler's event loop handles an abort in one go (kill the stage's attempts, StageCompleted,
        # clean-up, JobEnd): task completions that arrive meanwhile are processed, and their TaskEnds posted,
        # after it (ref10: the executor's other lost tasks and the killed attempts follow the JobEnd).
        self._dag_busy_until: int | None = None
        # NodeManager localization of the dist resources: hosts that have them, hosts downloading them (until)
        self.localized: set[str] = set(spec.localized_hosts) | {self.am_host.name}
        self._localizing: dict[str, int] = {}
        # Without the external shuffle service an executor's shuffle files die with it (ref12): the stage
        # attempts the DAGScheduler submitted, outputs it unregistered (where a stale map-status cache still
        # points), the fetch failures it was told about, and the stages waiting for ResubmitFailedStages.
        self.stage_attempts: dict[tuple[int, int], StageRecord] = {}
        self.lost_outputs: dict[tuple[str, int], tuple[Executor, int | None, int]] = {}  # -> (executor, tid, at)
        self._fetch_reasons: dict[int, FetchFailed] = {}
        self._failed_stages: list[StageRecord] = []
        self._resubmit_at: int | None = None
        self.fetch_rng = substream(seed, "fetch-failures")
        # Cached DataFrames (CacheManager): their relations, the cached bytes each executor's MemoryStore holds
        # (with when it changed, for the executor metrics) and the DefaultCachedBatchSerializer's identity hash
        self.caches: list[sqln.CachedRelation] = []
        self.storage_used: dict[str, int] = {}
        self.storage_log: dict[str, list[tuple[int, int]]] = {}
        self.exec_held: dict[str, list[tuple[int, int]]] = {}  # executor -> (finish, execution memory) of its tasks
        # UDFs' static result caches (model.memo): executor -> (launch, finish, rows, cache) of each task that passed
        # rows to one; the JVM's map holds the distinct arguments of all of them
        self.memo_log: dict[str, list[tuple[int, int, int, object]]] = {}
        self.cache_serializer = format(substream(seed, "cache-serializer").randrange(1 << 31), "x")
        # Task results to the driver: the TaskResultGetter pool (when each thread is free again), the executors whose
        # BlockManager the driver has a connection to (-> (opened at, ms it took)), the results' total per stage
        # (spark.driver.maxResultSize) and the driver's own work after a collect
        self.result_getters = [0] * cal.RESULT_GETTER_THREADS
        self.result_peers: dict[str, tuple[int, int]] = {}
        self.result_totals: dict[int, int] = {}
        self.result_rng = substream(seed, "task-results")
        self.driver_work: list[tuple[int, int, str, int]] = []  # (start, end, what, rows): the Python driver busy

    def localization_done(self, host: Host, t: int) -> int:
        """When a container launched on `host` at `t` can start: after its NodeManager has localized the app's
        dist resources (one download per host and user; containers launched meanwhile wait for it)."""
        size = sum(b for _, b in self.spec.dist_resources)
        if not size or host.name in self.localized:
            return t
        done = self._localizing.get(host.name)
        if done is None:
            done = self._localizing[host.name] = t + int(size / (cal.LOCALIZE_MBPS * MiB) * 1000)
        return max(t, done)

    @property
    def last_attempt(self) -> bool:
        """The AM unregisters (and deletes the staging dir) only on its last attempt."""
        return self.spec.attempt >= self.max_app_attempts

    # ------------------------------------------------------------------ helpers

    def _record(self, kind: str, payload, t: int | None = None) -> None:
        if self.stopping and kind == "task_end":  # the DAGScheduler stopped with the SparkContext: never posted
            return
        t = self.sim.now if t is None else t
        if kind == "task_end" and self._dag_busy_until is not None and t <= self._dag_busy_until:
            t = self._dag_busy_until + 1
        self.log.append((t, kind, payload))

    def _jitter(self, lo_hi: tuple[int, int]) -> int:
        return self.rng.randint(*lo_hi)

    def _new_broadcast(self, kind: str, piece: int, values: int, callsite: str) -> int:
        b = Broadcast(self.bc_ids.next(), kind, self.sim.now, piece, values, callsite)
        self.broadcasts[b.id] = b
        return b.id

    def conf_bytes(self, key: str, default: int) -> int:
        """A size property as Spark parses it (`10m`, `256MB`, `10485760`, `-1`)."""
        v = self.conf.get(key)
        if v is None:
            return default
        v = v.strip().lower().removesuffix("b")
        units = {"k": 1024, "m": MiB, "g": 1024 * MiB, "t": 1024 ** 4}
        return int(float(v[:-1]) * units[v[-1]]) if v and v[-1] in units else int(v)

    def conf_bool(self, key: str, default: bool) -> bool:
        v = self.conf.get(key)
        return default if v is None else v.strip().lower() == "true"

    @property
    def default_parallelism(self) -> int:
        return max(2, sum(e.cores for e in self.sched.executors.values()))

    # ------------------------------------------------------------------ main

    def run(self) -> AppRun:
        self.allocator.start(self.am_request_time)
        if self.dynalloc is not None:
            self.dynalloc.start()
        for k in self.spec.executor_kills:
            self.sim.at(self.t0 + k.at_ms, self._sigkill, k)
        for p in self.spec.preemptions:
            self.sim.at(self.t0 + p.at_ms, self._preempt_round, p, p.containers)
        self.sim.spawn(self._driver())
        self.sim.run()
        assert self.app_end is not None, "driver program did not finish"
        return self

    def _driver(self):
        if not self.conf_bool("spark.sql.adaptive.enabled", True):
            raise NotImplementedError("spark.sql.adaptive.enabled=false: only AQE plans are modelled so far")
        self.sched.start_speculation_thread()  # TaskSchedulerImpl.start, while the SparkContext starts
        driver_ready = self.t0 + 1_500
        yield max(0, driver_ready - self.sim.now)
        if not self.ready.fired:  # YarnClusterSchedulerBackend: 80 % registered, or 30 s
            timeout = self.sim.signal()
            self.sim.at(driver_ready + cal.MAX_REGISTERED_WAIT_MS, timeout.fire)
            yield any_of(self.sim, [self.ready, timeout])
        self.scheduling_started = self.sim.now
        self.sched.start()
        try:
            for qi, q in enumerate(self.spec.queries):
                yield from self._run_query(qi, q)
        except QueryFailed:
            yield from self._driver_failed()
            return
        yield self._jitter(self.spec.stop_ms)
        self.stopping = True
        self.allocator.stop()
        self.app_end = self.sim.now

    def _driver_failed(self):
        """The action raised: AQE cleans up, SQLExecutionEnd carries the error, the Py4JJavaError ends the
        Python driver with status 1, the AM finishes the attempt as FAILED and its shutdown hook stops the
        SparkContext (ref10). The remaining queries never run."""
        qrec = self.failed_query
        yield self._jitter(cal.QUERY_FAIL_TO_SQL_END_MS)
        qrec.end = self.sim.now
        self._record("sql_end", qrec)
        self.final_status, self.exit_code = "FAILED", 1
        yield self._jitter(cal.FAILED_DRIVER_EXIT_MS)
        self.yarn_log.append((self.sim.now, "user_app_exited", 1))
        yield self.rng.randint(2, 9)  # the AM's finish(), then its shutdown hook stops the SparkContext
        self.stopping = True
        self.allocator.stop()
        self.app_end = self.sim.now

    # ------------------------------------------------------------------ executors (YARN containers)

    def _container_launched(self, ex: Executor) -> None:
        """YarnAllocator launched `ex`: it registers after JVM start-up; its NodeManager watches its memory."""
        self.sim.at(ex.registered_at, self._executor_added, ex)
        rng = substream(self.spec.seed, f"nm-monitor/{ex.container_id}")
        phase = rng.randrange(cal.NM_MONITOR_INTERVAL_MS)
        mem = container_memory(ex, self.spec.sizing, rng, native_per_task=self.spec.native_memory_per_task)
        self.sim.at(ex.launched_at + phase, self._nm_check, ex, mem)

    def _executor_added(self, ex: Executor) -> None:
        if ex.exit_at is not None or self.stopping:
            return
        self.executors.append(ex)
        self.executor_by_id[ex.id] = ex
        self.exec_launched.setdefault(ex.id, 0)
        self.exec_stages.setdefault(ex.id, set())
        self._record("executor_added", ex)
        self._record("block_manager_added", ex, t=ex.block_manager_at)
        self.sched.add_executor(ex)
        if self.dynalloc is not None:
            self.dynalloc.executor_added(ex)
        if len(self.executors) >= self.min_registered and not self.ready.fired:
            self.ready.fire()

    def _nm_check(self, ex: Executor, mem) -> None:
        """ContainersMonitorImpl: the container's process-tree RSS against its size, every 3 s."""
        if self.stopping or ex.nm_kill_at is not None:
            return
        now = self.sim.now
        exec_mem, fetching, running, native = 0.0, 0, 0, 0.0
        for a in self.sched.running.get(ex.id, {}).values():
            rec = self.task_records[a.task_id]
            frac = (now - rec.launch) / max(1, rec.finish - rec.launch)
            exec_mem += rec.result.exec_memory * min(1.0, frac / 0.7)
            fetching += rec.result.fetching
            running += 1
            for f in self.stage_rec(rec.stage_id, rec.attempt).native_funcs:  # mapped pages its lookups touched
                if f.native_scope == "task":
                    native += f.native_bytes * min(1.0, frac / cal.UDF_NATIVE_RAMP)
        for f, since in ex.extra.get("native_opened", {}).items():  # one per JVM, open from its first task on
            native += f.native_bytes * min(1.0, max(0, now - since[0]) / max(1, since[1]))
        rss = mem.check(now, running, exec_mem, fetching, len(self.exec_stages.get(ex.id, ())), native)
        ex.extra["peak_rss"] = max(ex.extra.get("peak_rss", 0), rss)
        if rss > mem.limit:
            t_exit = now + self.rng.randint(*cal.JVM_SIGTERM_EXIT_MS)
            ex.nm_kill_at, ex.exit_status = now, -104
            ex.diagnostics = pmem_diagnostics(ex, rss, mem.limit, now, t_exit, self.java_home,
                                              self.executor_command(ex))
            self.yarn_log.append((now, "nm_kill_pmem", (ex, rss, mem.limit)))
            self.sim.at(t_exit, self._jvm_exit, ex)
            return
        self.sim.after(cal.NM_MONITOR_INTERVAL_MS, self._nm_check, ex, mem)

    def _sigkill(self, k) -> None:
        """SIGKILL from outside YARN (the kernel's OOM killer, an operator): the JVM dies at once, without
        shutdown hooks; the NodeManager reports exit code 137 (diagnostics as in ref05)."""
        if self.stopping:
            return
        ex = self.executor_by_id.get(k.executor)
        if ex is None or ex.exit_at is not None or ex.nm_kill_at is not None:
            raise ValueError(f"executor_killed: executor {k.executor} is not running "
                             f"{k.at_ms / 1000:.0f} s after the application started")
        now = self.sim.now
        d = _nm(now)
        ex.exit_status = 137
        ex.diagnostics = (f"[{d}]Container killed on request. Exit code is 137\n"
                          f"[{d}]Container exited with a non-zero exit code 137. \n"
                          f"[{d}]Killed by external signal\n")
        self.yarn_log.append((now, "sigkill", ex))
        self._jvm_exit(ex)

    def _nm_stop_container(self, ex: Executor) -> None:
        """The RM told the NodeManager to stop a container the AM released (SIGTERM)."""
        if self.stopping or ex.nm_kill_at is not None:
            return
        now = self.sim.now
        t_exit = now + self.rng.randint(*cal.JVM_SIGTERM_EXIT_MS)
        ex.nm_kill_at, ex.exit_status = now, 143
        ex.diagnostics = (f"[{_nm(now)}]Container killed by the ApplicationMaster.\n"
                          f"[{_nm(t_exit)}]Container killed on request. Exit code is 143\n"
                          f"[{_nm(t_exit)}]Container exited with a non-zero exit code 143. \n")
        self.yarn_log.append((now, "nm_stop", ex))
        self.sim.at(t_exit, self._jvm_exit, ex)

    def _jvm_exit(self, ex: Executor) -> None:
        if self.stopping:
            return
        ex.exit_at = self.sim.now
        if not ex.extra.get("preempted"):  # a preempted container: the RM completed it itself
            self.rm.container_exited(ex, ex.exit_at)
        if ex.id in self.sched.executors:  # the driver notices the dropped RPC connection
            gap = self.rng.randint(2, 15)
            ex.extra["dag_lost_at"] = self.sim.now + gap
            self.sim.after(gap, self._driver_disconnected, ex)
        if not self.ess_enabled:  # its shuffle files are gone with it: fetches that hadn't reached it fail
            self._doom_fetches(ex)

    def _driver_disconnected(self, ex: Executor) -> None:
        """DriverEndpoint.onDisconnected → disableExecutor → executorLost(LossReasonPending): the block
        manager is removed now; the tasks wait for the loss reason the AM will give."""
        if self.stopping:
            return
        self.sched.disable_executor(ex.id)
        self.allocator.pending_loss.add(ex.id)
        self.yarn_log.append((self.sim.now, "driver_disconnected", ex))
        self._record("block_manager_removed", ex)
        if not self.ess_enabled:  # DAGScheduler.handleExecutorLost(fileLost = true) right away (ref12)
            self._lose_map_outputs(ex)

    def _executor_loss_reason(self, ex: Executor, reason: str, by_app: bool, released: bool) -> None:
        """RemoveExecutor(reason) reaches the driver: fail the running tasks, post ExecutorRemoved."""
        if self.stopping or ex.id not in self.sched.executors:
            return
        if self.cached_on(ex.id):
            raise NotImplementedError(f"executor {ex.id} lost while it holds cached blocks: their recomputation "
                                      "(a cache read that misses, BlockManagerMasterEndpoint.removeExecutor) is not "
                                      "modelled")
        if self.ess_enabled:
            self.epoch += 1  # (kept for the scenarios generated with it; Spark moves the epoch only for lost files)
        elif ex.id not in self.sched.disabled:  # the reason came before the dropped connection (a preemption)
            self.yarn_log.append((self.sim.now, "dag_executor_lost", ex))
            self._record("block_manager_removed", ex)
            self._lose_map_outputs(ex)
        ex.removed_reason = "Executor killed by driver." if released else reason
        ex.exit_caused_by_app = by_app
        self._loss_reason = (ex, reason, by_app)
        lost = self.sched.remove_executor(ex.id, counts_as_failure=by_app and not released,
                                          resubmit_maps=not self.ess_enabled)
        self.yarn_log.append((self.sim.now, "executor_lost", (ex, reason, by_app, released, lost)))
        ex.removed_at = self.sim.now + self.rng.randint(1, 4)
        self._record("executor_removed", (ex, ex.removed_reason), t=ex.removed_at)
        if not released:  # the AM also sent RemoveExecutor itself: the second one finds no executor
            self._record("executor_removed", (ex, ex.removed_reason), t=ex.removed_at + 1)
        if self.dynalloc is not None:
            self.dynalloc.executor_removed(ex)

    # ------------------------------------------------------------------ YARN preemption (CapacityScheduler)

    def _preempt_round(self, p: Preemption, remaining: int) -> None:
        """ProportionalCapacityPreemptionPolicy, every 3 s: it marks this app's youngest executor containers
        (never the AM), a natural_termination_factor (0.2) share of what is still to reclaim and at least one,
        and kills each 15 s after marking it (max_wait_before_kill). Spark ignores the PreemptionMessage."""
        if self.stopping or remaining <= 0:
            return
        self.rm.blocked_until = max(self.rm.blocked_until, self.t0 + p.until_ms)
        alive = sorted((e for e in self.allocator.running.values()
                        if e.exit_at is None and e.nm_kill_at is None and "preempt_marked" not in e.extra),
                       key=lambda e: -e.container_n)
        k = min(len(alive), max(1, math.ceil(cal.PREEMPTION_NATURAL_TERMINATION * remaining)))
        for ex in alive[:k]:
            ex.extra["preempt_marked"] = self.sim.now
            self.sim.after(cal.PREEMPTION_MAX_WAIT_MS, self._preempt_kill, ex, p)
        if remaining - k > 0 and len(alive) > k:
            self.sim.after(cal.PREEMPTION_INTERVAL_MS, self._preempt_round, p, remaining - k)

    def _preempt_kill(self, ex: Executor, p: Preemption) -> None:
        """The RM kills the container (exit status -102, PREEMPTED) and hands its memory to the other queue; the
        AM hears of it at its next allocate call, the NodeManager stops it at its next heartbeat (SIGTERM)."""
        if self.stopping or ex.exit_at is not None or ex.nm_kill_at is not None:
            return
        now = self.sim.now
        ex.extra["preempted"] = now
        ex.exit_status = -102
        ex.diagnostics = "Container preempted by scheduler"
        self.yarn_log.append((now, "rm_preempted", ex))
        self.rm.preempted(ex, now)
        self.sim.at(self.t0 + p.until_ms, self.rm.release, ex.host.name)  # the other app is done by then
        self.sim.at(self.rm.next_heartbeat(ex.host.name, now), self._nm_stop_preempted, ex)

    def _nm_stop_preempted(self, ex: Executor) -> None:
        if self.stopping or ex.nm_kill_at is not None or ex.exit_at is not None:
            return
        now = self.sim.now
        ex.nm_kill_at = now
        self.yarn_log.append((now, "nm_stop", ex))
        self.sim.at(now + self.rng.randint(*cal.JVM_SIGTERM_EXIT_MS), self._jvm_exit, ex)

    # ------------------------------------------------------------------ lost shuffle files (no ESS)

    def _lose_map_outputs(self, ex: Executor) -> None:
        """`removeExecutorAndUnregisterOutputs(fileLost = true)`: "Executor lost: N (epoch E)", the map outputs it
        served are unregistered ("Shuffle files lost for executor"), the MapOutputTracker epoch moves."""
        if ex.extra.get("outputs_lost"):
            return
        ex.extra["outputs_lost"] = True
        ex.extra["loss_epoch"] = self.epoch
        now = self.sim.now
        n = 0
        for name, xch in self.exchanges.items():
            tids = {m: xch.map_tid[m] for m, e in enumerate(xch.map_executor) if e == ex.id}
            for m in xch.remove_outputs_on_executor(ex.id):
                self.lost_outputs[(name, m)] = (ex, tids[m], now)
                n += 1
        self.yarn_log.append((now, "shuffle_files_lost", (ex, self.epoch, n)))
        self.epoch += 1

    def _source_windows(self, st: StageRecord, rec: TaskRecord) -> list[tuple[str, int, int, int, int]]:
        """(exchange, first reducer, end reducer, window start, window end) per shuffle source: when the task
        reads it. A sort or aggregation below the output consumes its whole input first; the sources fill one
        after the other (the join's streamed side first), each for its share of the bytes (ShuffleBlockFetcher-
        Iterator sends its requests in random order within that time)."""
        res = rec.result
        start = rec.launch + max(1, int(res.scheduler_delay_ms * 0.3)) + res.deserialize_ms
        scale = res.wall_per_cpu_ms
        read_ms = sum(s.cpu_ns / 1e6 * scale + s.io_ms + s.fetch_wait_ms for s in res.sources)
        fill = 0.0
        for op in res.trace:
            fill += (op.cpu_ns + op.spill_cpu_ns) / 1e6 * scale + op.spill_ms
            if op.kind in ("smj", "final_agg", "agg"):
                break
        span = max(1.0, min(float(res.run_ms), read_ms + fill))
        reads = st.plans[rec.partition].reads
        sizes = [max(1, s.stats.bytes) if s.stats is not None else 1 for s in res.sources if s.stats is not None]
        sizes = sizes if len(sizes) == len(reads) else [1] * len(reads)
        total = float(sum(sizes))
        out, at = [], float(start)
        for (name, a, b), sz in zip(reads, sizes, strict=True):
            w = span * sz / total
            out.append((name, a, b, int(at), int(at + w)))
            at += w
        return out

    def _blocks_from(self, name: str, a: int, b: int, eid: str, stale_before: int | None = None) -> list[int]:
        """Map indices of exchange `name` with records for reducers [a, b) whose output `eid` served: still
        registered there, or (a stale map-status cache fetched before `stale_before`) unregistered from it."""
        xch = self.exchanges[name]
        rows = xch.records[:, a:b].sum(axis=1)
        out = []
        for m in range(xch.num_maps):
            if rows[m] <= 0:
                continue
            if xch.map_executor[m] == eid:
                out.append(m)
            elif xch.map_executor[m] is None:
                lost = self.lost_outputs.get((name, m))
                if lost is not None and lost[0].id == eid and (stale_before is None or stale_before < lost[2]):
                    out.append(m)
        return out

    def _doom_fetches(self, dead: Executor) -> None:
        """`dead`'s JVM exited: a running reduce task that still had to fetch blocks it served fails. A request
        sent after the death meets a closed port and the driver confirms the executor is dead; one in flight
        dies with a connection reset and is retried after spark.shuffle.io.retryWait (ref05, ref12)."""
        now = self.sim.now
        for eid, running in list(self.sched.running.items()):
            if eid == dead.id:
                continue
            for a in list(running.values()):
                rec = self.task_records[a.task_id]
                st = self.stage_rec(rec.stage_id, rec.attempt)
                if st.spec is None or not st.spec.shuffle_inputs or a.task_id in self._fetch_reasons:
                    continue
                cached = a.executor.extra.get("statuses", {})
                for name, lo, hi, w0, w1 in self._source_windows(st, rec):
                    blocks = self._blocks_from(name, lo, hi, dead.id, cached.get(name))
                    if not blocks:
                        continue
                    t_req = int(w0 + self.fetch_rng.random() * max(1, w1 - w0))
                    req = self._request(name, lo, hi, blocks)
                    if t_req + req[1] < now:
                        continue  # it had its blocks before the executor died
                    variant = "retry" if t_req <= now else self._variant(rec, name, t_req, w0, w1)
                    self._schedule_fetch_failure(st, a, rec, name, lo, blocks[0], dead, t_req, variant, req[0])
                    break

    def _request(self, name: str, lo: int, hi: int, blocks: list[int]) -> tuple[int, int]:
        """(blocks, ms in flight) of the first FetchRequest to an executor: blocks up to
        spark.reducer.maxSizeInFlight / 5 (ShuffleBlockFetcherIterator.createFetchRequests)."""
        xch = self.exchanges[name]
        sizes = xch.bytes[blocks, lo:hi].sum(axis=1)
        n, total = 0, 0
        for b in sizes.tolist():
            if n and total + b > cal.FETCH_REQUEST_BYTES:
                break
            n, total = n + 1, total + b
        return n, max(2, int(total / (cal.FETCH_STREAM_MBPS * MiB) * 1000))

    def _variant(self, rec: TaskRecord, name: str, t_req: int, w0: int, w1: int) -> str:
        """`init`: the request was in the iterator's first batch (spark.reducer.maxSizeInFlight of the task's
        remote bytes); `next`: one sent while the task consumed its blocks."""
        src = next((s for s in rec.result.sources if s.stats is not None
                    and getattr(s.node, "name", None) == name), None)
        remote = src.stats.remote_bytes if src is not None else 0
        first = 1.0 if remote <= 0 else min(1.0, cal.MAX_BYTES_IN_FLIGHT / remote)
        return "init" if t_req - w0 <= first * max(1, w1 - w0) else "next"

    def _check_fetches(self, st: StageRecord, a: Launch, rec: TaskRecord) -> None:
        """A reduce task launched after an executor's shuffle files died. MapOutputTrackerWorker: a task of a
        newer epoch clears the executor's map-status cache; a cached shuffle still points at the dead executor
        (FetchFailed: ExecutorDeadException), a fresh fetch finds the output missing (MetadataFetchFailed)."""
        ex = a.executor
        cache = ex.extra.setdefault("statuses", {})
        if st.epoch > ex.extra.get("status_epoch", -1):
            cache.clear()
            ex.extra["status_epoch"] = st.epoch
        for name in st.spec.shuffle_inputs:
            cache.setdefault(name, a.launch_time)
        for name, lo, hi, w0, w1 in self._source_windows(st, rec):
            xch = self.exchanges[name]
            rows = xch.records[:, lo:hi].sum(axis=1)
            dead: dict[str, list[int]] = {}
            for m in range(xch.num_maps):
                if rows[m] <= 0:
                    continue
                e = xch.map_executor[m]
                if e is None:
                    lost = self.lost_outputs.get((name, m))
                    if lost is None or cache[name] >= lost[2]:
                        raise NotImplementedError(
                            f"task {a.task_id} of stage {st.stage_id}.{st.attempt} fetched fresh map statuses of "
                            f"{name} with output {m} missing: MetadataFetchFailedException is not modelled yet")
                    if lost[0].exit_at is not None:
                        dead.setdefault(lost[0].id, []).append(m)
                elif self.executor_by_id[e].exit_at is not None:  # died, the driver doesn't know yet
                    dead.setdefault(e, []).append(m)
            if dead:
                eid, blocks = min(dead.items(), key=lambda kv: kv[1][0])
                t_req = int(w0 + self.fetch_rng.random() * max(1, w1 - w0))
                variant = self._variant(rec, name, t_req, w0, w1)
                self._schedule_fetch_failure(st, a, rec, name, lo, blocks[0], self.executor_by_id[eid], t_req,
                                             variant, self._request(name, lo, hi, blocks)[0])
                return

    def _schedule_fetch_failure(self, st: StageRecord, a: Launch, rec: TaskRecord, name: str, reduce_id: int,
                                map_index: int, dead: Executor, t_req: int, variant: str, n_blocks: int) -> None:
        """The task's request to `dead` fails: at once (`createAndStart` asks the driver, the executor is dead:
        ExecutorDeadException), or for a request in flight at the death, after the retry wait. The task thread
        reaches the failure in its results queue a little later and throws FetchFailedException."""
        from .fetchfail import fetch_failed_message, join_side

        if variant == "retry":
            t_fail = self.sim.now + cal.SHUFFLE_RETRY_WAIT_MS + self.fetch_rng.randint(*cal.FETCH_FAILURE_MS)
        else:
            t_fail = max(t_req, self.sim.now) + self.fetch_rng.randint(*cal.FETCH_FAILURE_MS)
        if t_fail >= a.finish_time:
            return
        xch = self.exchanges[name]
        lost = self.lost_outputs.get((name, map_index))
        map_tid = xch.map_tid[map_index] if xch.map_executor[map_index] == dead.id else (lost[1] if lost else -1)
        bm = BlockManagerId(dead.id, dead.host.name, dead.block_manager_port)
        side = join_side(st.plan_root, name)
        msg = fetch_failed_message(st, side, dead.id, variant)
        self._fetch_reasons[a.task_id] = FetchFailed(bm, xch.shuffle_id, map_tid, map_index, reduce_id, msg)
        rec.fetch_retry = variant == "retry"
        rec.extra_fetch = (name, side, dead, max(t_req, self.sim.now) if variant != "retry" else self.sim.now,
                           variant, n_blocks)
        self.sched.fail_fetch(a, t_fail)

    def _on_resubmitted(self, st: StageRecord, a: Launch) -> None:
        """`TaskSetManager.executorLost`: a finished map task's output died with its executor; its second
        TaskEnd (Resubmitted) re-queues it ("Resubmitted ShuffleMapTask(S, P), so marking it as still running")."""
        rec = self.task_records[a.task_id]
        rec.resubmitted = True
        self._record("task_resubmitted", rec)
        self.yarn_log.append((self.sim.now, "resubmitted", rec))

    def _on_fetch_failed(self, st: StageRecord, a: Launch) -> None:
        """`DAGScheduler.handleTaskCompletion(FetchFailed)`: the first one of the latest attempt fails the stage
        attempt (StageCompleted with the message), the stage and the map stage go to failedStages and
        ResubmitFailedStages comes 200 ms later; later ones of that attempt are handled the same way minus the
        resubmission, each moving the MapOutputTracker epoch (ref12: 4 -> 7 after three)."""
        rec = self.task_records[a.task_id]
        reason = self._fetch_reasons.pop(a.task_id)
        rec.finish = self.sim.now
        rec.failure = reason
        rec.sql = []
        self._record("task_end", rec)
        base = st.root
        name = rec.extra_fetch[0]
        map_base = next(self.stages[p] for p in base.parent_ids if self.stages[p].exchange == name)
        latest = st.attempt == base.next_attempt - 1
        first = latest and not st.fetch_failed
        if latest:
            self.epoch += 1
        if first:
            st.fetch_failed = True
            st.failure = reason.message
            base.running = False
            st.completed = self.sim.now + self.rng.randint(*cal.FETCH_FAIL_STAGE_MS)
            self._record("stage_completed", st, t=st.completed)
            if len([r for r in self.attempts_of(base) if r.fetch_failed]) >= cal.MAX_CONSECUTIVE_STAGE_ATTEMPTS:
                raise NotImplementedError(f"stage {base.stage_id} failed {cal.MAX_CONSECUTIVE_STAGE_ATTEMPTS} times "
                                          "on fetch failures: the job abort is not modelled for this path")
            for s in (base, map_base):
                if s not in self._failed_stages:
                    self._failed_stages.append(s)
            if self._resubmit_at is None:
                self._resubmit_at = self.sim.now + cal.RESUBMIT_TIMEOUT_MS
                self.sim.at(self._resubmit_at, self._resubmit_failed_stages)
        self.yarn_log.append((self.sim.now, "fetch_failed", (rec, reason, first, latest, st, map_base)))

    def _resubmit_failed_stages(self) -> None:
        """ResubmitFailedStages: every failed stage again (their missing parents first), by first job."""
        self._resubmit_at = None
        failed, self._failed_stages = self._failed_stages, []
        if self.stopping:
            return
        self.yarn_log.append((self.sim.now, "resubmit_failed_stages", list(failed)))
        for s in sorted(failed, key=lambda s: (s.job.job_id, s.stage_id)):
            self._submit_stage(s, s.job)

    def _dynalloc_target(self, target: int, old: int, backlogged: bool, delta: int = 0) -> None:
        self.yarn_log.append((self.sim.now, "da_target", (target, old, backlogged, delta)))
        self.allocator.set_target(target)

    def _dynalloc_kill(self, ids: list[str]) -> None:
        """client.killExecutors(ids, countFailures = false): no more tasks, the AM releases the containers."""
        self.yarn_log.append((self.sim.now, "da_kill", ids))
        for eid in ids:
            ex = self.sched.executors[eid]
            ex.killed_by_driver = True
            self.sched.disable_executor(eid)
            self.allocator.kill_executor(ex)

    @property
    def event_log_path(self) -> str:
        """Where SingleEventLogFileWriter writes (Hadoop Path prints hdfs:///x as hdfs:/x)."""
        d = self.base_props.get("spark.eventLog.dir", "hdfs:///spark-history").replace(":///", ":/")
        return f"{d.rstrip('/')}/{self.yapp.event_log_name}"

    def job_tracker_id(self, stage: StageRecord) -> str:
        """FileFormatWriter's jobTrackerID: yyyyMMddHHmmss of the write job + abs(Random.nextLong)."""
        job = next(j for j in self.jobs if j.final_stage == stage.stage_id)
        stamp = datetime.fromtimestamp(job.submitted / 1000, UTC).strftime("%Y%m%d%H%M%S")
        return f"{stamp}{substream(self.spec.seed, f'jobtracker/{stage.stage_id}').getrandbits(63)}"

    def executor_command(self, ex: Executor) -> str:
        """The container launch command (ExecutorRunnable.prepareCommand), as the NM process tree shows it."""
        sz = self.spec.sizing
        log_dir = f"{self.nm_log_dir}/{self.yapp.app_id}/{ex.container_id}"
        return (f"{self.java_home}/bin/java -server -Xmx{sz.memory_mb}m "
                f"{self.executor_java_opts}-Djava.io.tmpdir={{{{PWD}}}}/tmp "
                f"-Dspark.driver.port={self.env_app.driver_port} -Dspark.yarn.app.container.log.dir={log_dir} "
                "-XX:OnOutOfMemoryError=kill %p org.apache.spark.executor.YarnCoarseGrainedExecutorBackend "
                f"--driver-url spark://CoarseGrainedScheduler@{self.am_host.name}:{self.env_app.driver_port} "
                f"--executor-id {ex.id} --hostname {ex.host.name} --cores {ex.cores} --app-id {self.yapp.app_id} "
                f"--resourceProfileId 0 1>{log_dir}/stdout 2>{log_dir}/stderr")

    # ------------------------------------------------------------------ queries (AQE)

    def _run_query(self, qi: int, q: SqlQuery):
        """One DataFrame action = one SQL execution, run by AdaptiveSparkPlanExec (AQE on, the default)."""
        yield self._jitter(q.think_ms)
        qrec = QueryRecord(qi, q.description, self.sim.now)
        qrec.failed = self.sim.signal()
        self.queries.append(qrec)
        logical = q.build(self.spark)
        if is_static(logical):
            yield from self._run_static(qi, q, qrec, logical)
            return
        known = len(self.caches)
        aqe = AdaptiveExecution(logical, self._plan_context(), self._coalescer, name_prefix=f"e{qi}.")
        # InMemoryFileIndex lists every leaf file under the paths read (a table root: all its partitions); a
        # DataFrame cached on the way is planned (and its files listed) with the first query over it
        scans = [s for c in self.caches[known:] for s in _scans(c.aqe.root.initial)] + _scans(aqe.root.initial)
        qrec.scans = [(s, len(self.hdfs.list_tree(s.relation.root_paths[0]))) for s in scans]
        qrec.planned_at = self.sim.now
        listed = sum(n for _, n in qrec.scans)
        yield self._jitter(q.planning_ms) + int(listed * cal.FILE_LISTING_MS_PER_FILE)
        qrec.start = self.sim.now
        self.scope_sim.skip(cal.FIRST_EXECUTION_SCOPES if qi == 0 else self.rng.randint(*cal.EXECUTION_SCOPES))
        self._plan_event("sql_start", qrec, aqe)
        yield self._jitter(cal.SQL_START_TO_STAGES_MS)

        materialized: dict[int, Signal] = {}
        stages: dict[int, object] = {}
        cache_seen: set[int] = set()  # cache stages whose materialization the loop has handled
        while True:
            new = aqe.create_stages()
            if new and any(s.cache for s in new):
                self._plan_event("sql_update", qrec, aqe)
                if len(new) > 1:
                    raise NotImplementedError(f"query {q.description!r}: a cached DataFrame's query stage next to "
                                              "other new query stages (their order on the driver) is not modelled")
                st = new[0]
                stages[id(st)] = st
                if not st.plan.relation.built:  # TableCacheQueryStageExec.materialize -> buildBuffers
                    yield from self._build_cache(qi, q, qrec, st.plan.relation)
                materialized[id(st)] = done = self.sim.signal()
                done.fire()
            elif new:
                self._plan_event("sql_update", qrec, aqe)
                lineages = self.scope_sim.materialize(new)
                for st in new:  # broadcast stages first: their RDDs are built first (SPARK-33933)
                    self._stage_driver_metrics(qrec, st.plan)
                for st in new:
                    stages[id(st)] = st
                for st in [s for s in new if not s.broadcast]:
                    materialized[id(st)] = self._submit_job(qi, q, aqe, st, lineages[id(st)], qrec)
                bcasts = [s for s in new if s.broadcast]
                if bcasts:
                    yield self._jitter(cal.BROADCAST_JOB_LAG_MS)
                    for b in bcasts:
                        materialized[id(b)] = self._submit_job(qi, q, aqe, b, lineages[id(b)], qrec)
            if aqe.all_materialized:
                break
            waiting = [sig for sid, sig in materialized.items() if not sig.fired]
            fresh = [sid for sid in materialized if stages[sid].cache and sid not in cache_seen]
            if not waiting and not fresh:
                raise RuntimeError(f"query {q.description!r}: AQE has no running stage to wait for")
            if not fresh:  # a materialized cache stage's StageSuccess is already in the loop's queue
                yield any_of(self.sim, [*waiting, qrec.failed])
            cache_seen.update(fresh)
            if qrec.failed.fired:  # a query stage failed: AdaptiveSparkPlanExec rethrows (cleanUpAndThrowException)
                raise QueryFailed(qrec.error)
            yield self._jitter(cal.AQE_REPLAN_MS)
            if qrec.failed.fired:
                raise QueryFailed(qrec.error)
            for sid, sig in materialized.items():
                st = stages[sid]
                if sig.fired and not st.materialized:
                    st.stats = self.stage_stats[st.name]
                    if st.broadcast:
                        self.scope_sim.skip(cal.SCOPES_AFTER_BROADCAST)
            aqe.replan()
        aqe.finalize()
        self._plan_event("sql_update", qrec, aqe)
        lineage = self.scope_sim.materialize_write(aqe.root.current)
        self._stage_driver_metrics(qrec, aqe.root.current)
        final = self._submit_job(qi, q, aqe, None, lineage, qrec)
        yield any_of(self.sim, [final, qrec.failed])
        if qrec.failed.fired:
            raise NotImplementedError(
                f"query {q.description!r}: its write job failed. FileFormatWriter's 'Aborting job' path (the "
                "committer's abortJob, the error log) has no real reference yet (ref10 fails in a map stage)")
        stage = self.stages[self.jobs[-1].final_stage]
        done = [t for a in self.attempts_of(stage) for t in a.tasks if t.ok]
        files = [t.result.output_file for t in done if t.result.output_file]
        dirs = {f[0] for t in done for f in t.result.output_files}
        files += [(f[2], f[3]) for t in done for f in t.result.output_files]
        commit = int(cal.JOB_COMMIT_FIXED_MS + len(files) * cal.JOB_COMMIT_MS_PER_FILE * self.rng.uniform(0.85, 1.2))
        yield commit
        cmd = aqe.root.current
        parts = len(dirs) if dirs else (1 if files else 0)
        self._record("driver_accum", (qi, sqlm.write_driver_updates(
            cmd, len(files), sum(f[0] for f in files), sum(f[1] for f in files), parts, commit)))
        qrec.end = self.sim.now + self.rng.randint(3, 40)
        yield qrec.end - self.sim.now
        self._record("sql_end", qrec)
        if q.unpersist_after:
            yield self._jitter(cal.UNPERSIST_AFTER_ACTION_MS)
            self._unpersist_all()

    def _run_static(self, qi: int, q: SqlQuery, qrec: QueryRecord, logical):
        """A query AQE leaves alone (no exchange, no aggregate or join: `dataframe.is_static`): planned once, no
        AdaptiveSparkPlan, one job. A toPandas (`LCollect`): the job's tasks send their rows to the driver, which
        decodes them before the execution ends; then the Python driver builds the pandas DataFrame and runs the
        script's own code over it, and no job runs meanwhile. A write over `createDataFrame` rows (`LLocalRows`):
        the Python driver first converts and pickles every row (checked on 3.5.9, reference/local/
        driver_bottleneck.txt)."""
        local = _local_rows(logical)
        if local is not None:
            start = self.sim.now
            yield self._python_ms(local.rows * cal.CREATE_DATAFRAME_PY_NS_PER_ROW)
            self.driver_work.append((start, self.sim.now, "createDataFrame", local.rows))
        exe = StaticExecution(logical, self._plan_context())
        qrec.scans = [(s, len(self.hdfs.list_tree(s.relation.root_paths[0]))) for s in _scans(exe.root)]
        qrec.planned_at = self.sim.now
        listed = sum(n for _, n in qrec.scans)
        yield self._jitter(q.planning_ms) + int(listed * cal.FILE_LISTING_MS_PER_FILE)
        qrec.start = self.sim.now
        self.scope_sim.skip(cal.STATIC_EXECUTION_SCOPES)
        self._plan_event("sql_start", qrec, exe)
        yield self._jitter(cal.STATIC_SQL_START_TO_JOB_MS)
        collect = isinstance(logical, LCollect)
        lineage = (self.scope_sim.materialize_collect(exe.root) if collect
                   else self.scope_sim.materialize_write(exe.root))
        self._stage_driver_metrics(qrec, exe.root)
        final = self._submit_job(qi, q, exe, None, lineage, qrec)
        yield any_of(self.sim, [final, qrec.failed])
        if qrec.failed.fired:
            raise NotImplementedError(f"query {q.description!r}: a failed job of a query AQE leaves alone is not "
                                      "modelled")
        stage = self.stages[self.jobs[-1].final_stage]
        done = [t for a in self.attempts_of(stage) for t in a.tasks if t.ok]
        if collect:
            rows = sum(t.result.sink_rows for t in done)
            # SparkPlan.executeCollect decodes every row into the result array before the execution ends
            yield self._python_ms(rows * cal.COLLECT_DECODE_NS_PER_ROW)
            qrec.end = self.sim.now
            self._record("sql_end", qrec)
            self.spark.collected[logical.name] = rows
            start = self.sim.now
            yield self._python_ms(rows * cal.TOPANDAS_PY_NS_PER_ROW)
            self.driver_work.append((start, self.sim.now, "toPandas", rows))
            if logical.py_ns_per_row:
                start = self.sim.now
                yield self._python_ms(rows * logical.py_ns_per_row)
                self.driver_work.append((start, self.sim.now, "pandas", rows))
            return
        files = [t.result.output_file for t in done if t.result.output_file]
        commit = int(cal.JOB_COMMIT_FIXED_MS + len(files) * cal.JOB_COMMIT_MS_PER_FILE * self.rng.uniform(0.85, 1.2))
        yield commit
        cmd = exe.root
        self._record("driver_accum", (qi, sqlm.write_driver_updates(
            cmd, len(files), sum(f[0] for f in files), sum(f[1] for f in files), 0, commit)))
        qrec.end = self.sim.now + self.rng.randint(3, 40)
        yield qrec.end - self.sim.now
        self._record("sql_end", qrec)

    def _python_ms(self, ns: float) -> int:
        """The driver's own work (JVM or Python), measured per row on the local box and used unscaled (ADR-061)."""
        return max(1, int(ns / 1e6 * self.rng.uniform(0.96, 1.04)))

    def _local_rdds(self):
        """`SparkSession.local_rdds`: the RDDs `createDataFrame` builds from the driver's rows (no Arrow), and the
        string the plan's Scan ExistingRDD shows for the last one."""
        self.scope_sim.skip(cal.CREATE_DATAFRAME_SCOPES)
        rdd = self.scope_sim.materialize_local_rows()
        return rdd, f"MapPartitionsRDD[{rdd.rdd_id}] at applySchemaToPythonRDD at NativeMethodAccessorImpl.java:0"

    def callsite(self, q: SqlQuery) -> tuple[str, str]:
        """(short form, long form) of the call site of a query's action."""
        if q.action in callsites.PYTHON_CALLSITE_ACTIONS:
            work = container_work_dir(self.nm_local_dirs.split(",")[0], self.spec.user, self.yapp,
                                      self.yapp.am_container_id)
            return callsites.python_callsite(q.action, f"{work}/{self.spec.script}", q.source_line)
        return callsites.py4j_callsite(q.action)

    def _plan_context(self) -> PlanContext:
        stats = {}
        for d in self.spec.inputs:
            stats[d.path] = sum(f.size for f in self.hdfs.list_tree(d.path))
        threshold = self.conf_bytes("spark.sql.autoBroadcastJoinThreshold", 10 * MiB)
        return PlanContext(self.spark, self.plan_ids, dataset_stats=stats,
                           broadcast_threshold=threshold if threshold >= 0 else -1, cache=self._new_cache,
                           accum_ids=self.accum_ids)

    # ------------------------------------------------------------------ cached DataFrames

    def _new_cache(self, lc) -> sqln.CachedRelation:
        """`CacheManager.cacheQuery`: the DataFrame's query is optimized and planned on its own, with its own
        AdaptiveSparkPlanExec (the cachedPlan). Its final stage keeps the shuffle's partitioning (no coalesced
        read): the cache has one partition per shuffle partition."""
        k = len(self.caches)
        inner = AdaptiveExecution(lc.child, self._plan_context(), self._coalescer, name_prefix=f"c{k}.",
                                  final_stage_shuffle_opt=False)
        rel = sqln.CachedRelation(inner, inner.root.output(), k, self.cache_serializer,
                                  sqln.abbreviate(tree_string(inner.root), 1024))
        self.caches.append(rel)
        return rel

    def _build_cache(self, qi: int, q: SqlQuery, qrec: QueryRecord, rel: sqln.CachedRelation):
        """`CachedRDDBuilder.buildBuffers`, from TableCacheQueryStageExec.materialize: the cached plan's
        AdaptiveSparkPlanExec runs on the query's thread (the outer loop waits): its stages' jobs belong to the
        query's execution, and the nodes each round creates are posted as SQLAdaptiveSQLMetricUpdates (it posts
        no plans). Then one job (`submitJob` over the persisted RDD, no `spark.rdd.scope`) computes the cached
        plan's final stage and stores every partition in its executor's MemoryStore (checked on a local run,
        reference/local/cache_reuse.py)."""
        inner = rel.aqe
        self.scope_sim.skip(1)  # the cached plan's execute
        materialized: dict[int, Signal] = {}
        stages: dict[int, object] = {}
        while True:
            new = inner.create_stages()
            if new:
                self._metric_update(qrec, [st.plan for st in inner.last_new])
                lineages = self.scope_sim.materialize(new)
                for st in new:
                    self._stage_driver_metrics(qrec, st.plan)
                for st in new:
                    stages[id(st)] = st
                for st in [s for s in new if not s.broadcast]:
                    materialized[id(st)] = self._submit_job(qi, q, inner, st, lineages[id(st)], qrec)
                bcasts = [s for s in new if s.broadcast]
                if bcasts:
                    yield self._jitter(cal.BROADCAST_JOB_LAG_MS)
                    for b in bcasts:
                        materialized[id(b)] = self._submit_job(qi, q, inner, b, lineages[id(b)], qrec)
            if inner.all_materialized:
                break
            waiting = [sig for sig in materialized.values() if not sig.fired]
            if not waiting:
                raise RuntimeError(f"cached plan of {q.description!r}: AQE has no running stage to wait for")
            yield any_of(self.sim, [*waiting, qrec.failed])
            if qrec.failed.fired:
                raise QueryFailed(qrec.error)
            yield self._jitter(cal.AQE_REPLAN_MS)
            if qrec.failed.fired:
                raise QueryFailed(qrec.error)
            for sid, sig in materialized.items():
                st = stages[sid]
                if sig.fired and not st.materialized:
                    st.stats = self.stage_stats[st.name]
                    if st.broadcast:
                        self.scope_sim.skip(cal.SCOPES_AFTER_BROADCAST)
            inner.replan()
        inner.finalize()
        self._metric_update(qrec, [inner.root.current])
        lineage = self.scope_sim.materialize_cache(inner.root.current, rel)
        self._stage_driver_metrics(qrec, inner.root.current)
        yield self._jitter(cal.CACHE_BUILD_JOB_LAG_MS)
        built = self._submit_job(qi, q, inner, None, lineage, qrec, build=rel)
        yield any_of(self.sim, [built, qrec.failed])
        if qrec.failed.fired:
            raise QueryFailed(qrec.error)
        spec = self.stages[self.jobs[-1].final_stage].spec
        rel.built = True
        rel.num_partitions = len(rel.blocks)
        rel.parents = list(spec.parent_exchanges)
        sink = spec.sink
        rel.stats = (sum(round(b.rows * sink.stats_row_bytes) for b in rel.blocks.values()),
                     sum(b.rows for b in rel.blocks.values()))

    def _metric_update(self, qrec: QueryRecord, plans: list) -> None:
        """`AdaptiveSparkPlanExec.onUpdatePlan` of a cached plan: SQLAdaptiveSQLMetricUpdates with the metrics of
        every node of the new plans (pre-order, down to the query stages they contain; reused nodes keep their
        ids, new ones get theirs now)."""
        out: list[SQLPlanMetric] = []

        def visit(n) -> None:
            ids = allocate_metrics(n, self.accum_ids)
            out.extend(SQLPlanMetric(d.name, ids[d.key], d.type) for d in sqln.metric_json_order(n.metric_defs()))
            for c in n.children:
                visit(c)

        for p in plans:
            visit(p)
        self._record("sql_metric_update", (qrec.execution_id, out))

    def cached_on(self, eid: str) -> bool:
        """The executor's MemoryStore holds blocks of a cached DataFrame."""
        return any(b.executor == eid for r in self.caches if not r.dropped for b in r.blocks.values())

    def _store_block(self, rel: sqln.CachedRelation, part: int, ex: Executor, block: tuple[int, int, int],
                     t: int) -> None:
        """`MemoryStore.putIteratorAsValues`: the partition's CachedBatches stay on the executor that built them."""
        if part in rel.blocks:
            raise NotImplementedError(f"cached partition {part} built twice (a retried build task)")
        size, rows, batches = block
        rel.blocks[part] = sqln.CachedBlock(ex.id, ex.host.name, size, rows, batches)
        used = self.storage_used.get(ex.id, 0) + size
        unified = (ex.heap_bytes - cal.RESERVED_MEMORY) * ex.memory_fraction
        if used > unified * ex.storage_fraction:
            raise NotImplementedError(
                f"executor {ex.id} would cache {used:,} bytes, more than its storage region "
                f"({int(unified * ex.storage_fraction):,}): blocks dropped to disk or evicted by execution memory "
                "are not modelled")
        self.storage_used[ex.id] = used
        self.storage_log.setdefault(ex.id, []).append((t, used))

    def _unpersist_all(self) -> None:
        """`df.unpersist()` (non-blocking): SparkListenerUnpersistRDD, then every executor removes its blocks."""
        for rel in self.caches:
            if rel.dropped or not rel.built:
                continue
            rel.dropped = True
            self._record("unpersist_rdd", rel.rdd_id)
            t = self.sim.now
            for blk in rel.blocks.values():
                self.storage_used[blk.executor] -= blk.bytes
            for eid in sorted({b.executor for b in rel.blocks.values()}):
                self.storage_log[eid].append((t + self.rng.randint(1, 6), self.storage_used[eid]))
                self.yarn_log.append((t, "rdd_removed", (eid, rel.rdd_id)))

    def _plan_event(self, kind: str, qrec: QueryRecord, aqe: AdaptiveExecution) -> None:
        """SQLExecutionStart / SQLAdaptiveExecutionUpdate: the metric ids of new nodes are allocated now."""
        info = plan_info(aqe.root, self.accum_ids)
        details = self.callsite(self.spec.queries[qrec.execution_id])[1]
        self._record(kind, (qrec, explain_formatted(aqe.root), info, details))

    def _coalescer(self, stages) -> list[tuple[int, int]] | None:
        """CoalesceShufflePartitions over the map output sizes of the shuffles a stage reads."""
        exs = [self.exchanges[s.name] for s in stages]
        if len(exs) == 2:
            self._check_skew_join(exs)
        if len({e.num_partitions for e in exs}) != 1:
            return None
        if not self.conf_bool("spark.sql.adaptive.coalescePartitions.enabled", True):
            return None
        sizes = sum(e.bytes_by_partition() for e in exs)
        advisory = self.conf_bytes("spark.sql.adaptive.advisoryPartitionSizeInBytes", 64 * MiB)
        min_size = self.conf_bytes("spark.sql.adaptive.coalescePartitions.minPartitionSize", 1 * MiB)
        parallelism = (self.default_parallelism
                       if self.conf_bool("spark.sql.adaptive.coalescePartitions.parallelismFirst", True) else 1)
        ranges = coalesce_partitions(sizes, parallelism, advisory=advisory, min_partition_size=min_size)
        return ranges if len(ranges) < exs[0].num_partitions else None

    def _check_skew_join(self, exs: list[ShuffleExchange]) -> None:
        """AQE's OptimizeSkewedJoin (on by default) splits a join partition larger than
        max(skewedPartitionThresholdInBytes, skewedPartitionFactor x median). We don't model the split yet,
        so refuse to simulate a run where Spark would have done it rather than show a skew Spark wouldn't."""
        if not self.conf_bool("spark.sql.adaptive.skewJoin.enabled", True):
            return
        threshold = self.conf_bytes("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", 256 * MiB)
        factor = float(self.conf.get("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5.0"))
        for ex in exs:
            sizes = ex.bytes_by_partition()
            limit = max(threshold, float(np.median(sizes)) * factor)
            if (sizes > limit).any():
                raise NotImplementedError(
                    f"AQE OptimizeSkewedJoin would split {int((sizes > limit).sum())} partition(s) of shuffle "
                    f"{ex.name} (largest {int(sizes.max()):,} bytes > {int(limit):,}); skew-join splits are not "
                    "modelled yet: set spark.sql.adaptive.skewJoin.enabled=false for this run")

    def _stage_driver_metrics(self, qrec: QueryRecord, plan) -> None:
        """What the driver posts while it builds a stage's RDDs: scan files, AQEShuffleRead specs, partitions."""
        root = plan.children[0] if isinstance(plan, (sqln.ShuffleExchange, sqln.BroadcastExchange)) else plan
        site = (callsites.BROADCAST_SHORT if isinstance(plan, sqln.BroadcastExchange)
                else self.callsite(self.spec.queries[qrec.execution_id])[0])
        for scan in sqlm.scans_in(root):
            if id(scan) not in self.scan_bc:  # ParquetFileFormat.buildReaderWithPartitionValues
                r = self.bc_rng
                self.scan_bc[id(scan)] = self._new_broadcast("hadoop_conf", 40_300 + r.randint(0, 900),
                                                             474_000 + r.randint(0, 4_000), site)
            dirs = self.selected_partitions(scan)
            files = [f for d in dirs for f in self.hdfs.listdir(d)]
            # "metadata time": the index's listFiles over the statuses spark.read listed and cached (the listing
            # itself is in the planning gap, before the execution starts)
            metadata = int((cal.FILE_INDEX_LIST_FILES_MS + len(files) * cal.FILE_INDEX_LIST_FILES_MS_PER_FILE)
                           * self.rng.uniform(0.7, 1.3))
            self._record("driver_accum", (qrec.execution_id, sqlm.scan_driver_updates(
                scan, len(files), sum(f.size for f in files), metadata, len(dirs) if scan.partitioned else 0)))
        for read in sqlm.reads_in(root):
            sizes = self.exchanges[read.children[0].name].bytes_by_partition().tolist()
            self._record("driver_accum", (qrec.execution_id, sqlm.read_driver_updates(read, sizes)))
        if isinstance(plan, sqln.ShuffleExchange):
            self._record("driver_accum", (qrec.execution_id, sqlm.exchange_driver_updates(plan)))

    # ------------------------------------------------------------------ jobs and stages

    def _submit_job(self, qi: int, q: SqlQuery, aqe: AdaptiveExecution, qstage, lineage, qrec,
                    build: sqln.CachedRelation | None = None) -> Signal:
        """DAGScheduler.submitMapStage (a query stage) or submitJob (the result stage, or the job that builds a
        cache: `build`, with `aqe` its cached plan's); returns 'materialized'."""
        now = self.sim.now
        job_id = self.job_ids.next()
        qrec.job_ids.append(job_id)
        if build is not None:
            spec = aqe.cache_spec(build)
        else:
            spec = aqe.stage_spec(qstage) if qstage is not None else aqe.final_spec()
        plan_root = qstage.plan if qstage is not None else (
            aqe.root if isinstance(aqe, StaticExecution) else aqe.root.current)

        # Re-create the stages of every shuffle this stage depends on (they were cleaned up when their own
        # map-stage jobs finished): new ids, ancestors first; skipped when their outputs are available.
        recreated: list[StageRecord] = []

        def recreate(exchange: str) -> int:
            orig = self.map_stage_of[exchange]
            parents = [recreate(x) for x in orig.spec.parent_exchanges]
            sid = self.stage_ids.next()
            rec = StageRecord(sid, 0, orig.name, orig.details, orig.num_tasks, orig.rdds, parents,
                              "ShuffleMapTask", qi, orig.spec, skipped=True, exchange=exchange, orig=orig,
                              full_tasks=orig.num_tasks)
            self.stages[sid] = rec
            recreated.append(rec)
            return sid

        parent_ids = [recreate(x) for x in spec.parent_exchanges]
        stage = self._new_stage(qi, q, spec, lineage, parent_ids, plan_root)
        insertion = [stage.stage_id] + [r.stage_id for r in reversed(recreated)]
        stage_ids = scala_int_hashset_order(insertion)

        props = self._job_properties(q, qi, stage, spec)
        job = JobRecord(job_id, qi, now, stage_ids, stage.stage_id, props, done=self.sim.signal())
        for r in [stage, *recreated]:
            r.job = job
        if not self.ess_enabled:  # outputs lost since their map stage finished: those stages run first
            job.missing_parents = [r.stage_id for r in recreated
                                   if r.parent_ids == [] and self.exchanges[r.exchange].missing()]
        self.jobs.append(job)
        self._record("job_start", job)

        materialized = self.sim.signal()
        stage.props = {**props, "resource.executor.cores": str(self.spec.sizing.cores)}

        def job_succeeded():
            if spec.is_broadcast:
                self._broadcast_built(qrec, stage, job, spec, materialized)
            else:
                if qstage is not None:
                    ex = self.exchanges[spec.sink.exchange]
                    done = [t for a in self.attempts_of(stage) for t in a.tasks if t.ok and not t.resubmitted]
                    size = sum(t.result.sink_rows * t.result.sink_row_bytes for t in done)
                    self.stage_stats[spec.sink.exchange] = (size, int(ex.records.sum()))
                    self.epoch += 1  # DAGScheduler: mapOutputTracker.incrementEpoch() after a map stage
                materialized.fire()

        job.on_done = job_succeeded
        job.qrec = qrec
        self.sim.after(self._jitter(cal.JOB_TO_STAGE_MS), self._submit_stage, stage, job)
        return materialized

    # ------------------------------------------------------------------ stages (DAGScheduler)

    def attempts_of(self, stage: StageRecord) -> list[StageRecord]:
        """Every submitted attempt of `stage`'s stage, in submission order."""
        base = stage.root
        return [r for (sid, _a), r in sorted(self.stage_attempts.items()) if sid == base.stage_id]

    def memo_rows(self, ex_id: str, cache, t: float) -> float:
        """Rows the executor's tasks had passed to a cached function by `t` (a running task's in proportion)."""
        n = 0.0
        for launch, finish, rows, c in self.memo_log.get(ex_id, ()):
            if c is cache and launch < t:
                n += rows if finish <= t else rows * (t - launch) / max(1, finish - launch)
        return n

    def retained_heap(self, ex_id: str, t: float) -> tuple[float, float]:
        """(bytes, objects) the executor JVM's static result caches hold at `t` (model.memo): none without them."""
        log = self.memo_log.get(ex_id)
        if not log:
            return 0.0, 0.0
        size = objects = 0.0
        for c in dict.fromkeys(e[3] for e in log):
            b, o = c.heap(self.memo_rows(ex_id, c, t))
            size += b
            objects += o
        return size, objects

    def stage_rec(self, stage_id: int, attempt: int) -> StageRecord:
        """The record of one stage attempt (attempt 0 of a never re-run stage: `run.stages[id]`)."""
        return self.stage_attempts.get((stage_id, attempt)) or self.stages[stage_id]

    def all_stage_records(self) -> list[StageRecord]:
        """Every record that ran tasks or was listed (skipped stages included), attempts in order."""
        out = list(self.stages.values())
        out += [r for r in self.stage_attempts.values() if r.base is not None]
        return out

    def _available(self, st: StageRecord) -> bool:
        """ShuffleMapStage.isAvailable: every map partition has a registered output."""
        return st.exchange is not None and not self.exchanges[st.exchange].missing()

    def _submit_stage(self, base: StageRecord, job: JobRecord) -> None:
        """`DAGScheduler.submitStage`: its missing parents first (it waits), else its missing tasks. Every
        available parent is skipped, which bumps its next attempt to 1 (`increaseAttemptIdOnFirstSkip`)."""
        if base.running or base in job.waiting or self.stopping or job.completed is not None:
            return
        parents = [self.stages[p] for p in base.parent_ids]
        missing = [] if self.ess_enabled else sorted((p for p in parents if not self._available(p)),
                                                     key=lambda p: p.stage_id)
        for p in parents:
            if p not in missing and p.next_attempt == 0:
                p.next_attempt = 1
        if missing:
            job.waiting.append(base)
            for p in missing:
                self._submit_stage(p, job)
            return
        self._submit_missing_tasks(base, job)

    def _submit_missing_tasks(self, base: StageRecord, job: JobRecord) -> None:
        """`DAGScheduler.submitMissingTasks`: a new stage attempt over the partitions still to compute."""
        if base.task_type == "ShuffleMapTask" and base.base is None and base.orig is None and base.next_attempt == 0:
            parts = None  # the stage's first attempt (its own record): every partition
        elif base.task_type == "ShuffleMapTask":
            parts = self.exchanges[base.exchange].missing()
        else:
            parts = None if base.next_attempt == 0 else [p for p in range(base.full_tasks or base.num_tasks)
                                                          if p not in base.finished]
        attempt = base.next_attempt
        base.next_attempt += 1
        if attempt == 0 and base.orig is None:
            stage = base  # the record the job created
            base.full_tasks = base.full_tasks or base.num_tasks
        else:
            src = base.orig or base
            stage = StageRecord(base.stage_id, attempt, base.name, base.details,
                                len(parts) if parts is not None else src.num_tasks, src.rdds, base.parent_ids,
                                base.task_type, base.query, src.spec, plans=src.plans, ctx=src.ctx,
                                exchange=base.exchange, top_scope=src.top_scope, plan_root=src.plan_root,
                                scan_bcs=list(src.scan_bcs), native_funcs=list(src.native_funcs),
                                memo_nodes=list(src.memo_nodes), partitions=parts, base=base)
            stage.props = {**job.props, "resource.executor.cores": str(self.spec.sizing.cores)}
            self.stage_rng.setdefault(base.stage_id, substream(self.spec.seed, f"tasks/{base.stage_id}"))
            self.stage_nprng.setdefault(base.stage_id, numpy_rng(self.world_seed, f"blocks/{base.stage_id}"))
        base.running = True
        self.stage_attempts[(base.stage_id, attempt)] = stage
        stage.submitted = self.sim.now
        stage.accum_base = self.accum_ids.take(35).start
        stage.epoch = self.epoch
        plan_root = stage.plan_root
        spec = stage.spec
        nodes = sum(1 for _ in plan_root.walk()) if plan_root is not None else 4
        piece = 3_600 + nodes * 2_900 + (90_000 if isinstance(spec.sink, WriteSink) else 0)
        piece = int(piece * self.bc_rng.uniform(0.93, 1.07))
        stage.task_binary_bc = self._new_broadcast("task_binary", piece, int(piece * self.bc_rng.uniform(2.3, 3.4)),
                                                   "broadcast at DAGScheduler.scala:1611")
        self._record("stage_submitted", stage)
        qrec = job.qrec
        preferred = [stage.plans[stage.part(i)].preferred for i in range(stage.num_tasks)]
        execs = [stage.plans[stage.part(i)].executor for i in range(stage.num_tasks)]
        ts = TaskSet(stage.stage_id, attempt, job.job_id, preferred,
                     on_launch=lambda a, st=stage: self._on_launch(st, a),
                     on_finish=lambda a, st=stage: self._on_finish(st, a),
                     on_fail=lambda a, st=stage: self._on_fail(st, a),
                     on_kill=lambda a, st=stage: self._on_kill(st, a),
                     records_of=self._records_read,
                     on_abort=lambda i, a, st=stage: self._task_set_aborted(st, job, qrec, i, a),
                     on_removed=lambda st=stage: self.yarn_log.append((self.sim.now, "taskset_removed", st)),
                     on_resubmitted=lambda a, st=stage: self._on_resubmitted(st, a),
                     on_fetch_failed=lambda a, st=stage: self._on_fetch_failed(st, a),
                     shuffle_map=stage.task_type == "ShuffleMapTask",
                     pref_executors=execs if any(e is not None for e in execs) else [])
        if isinstance(spec.sink, ResultSink) and spec.sink.collect:
            ts.on_result = lambda a, st=stage: self._on_result(st, a)
        local = next((s for s in spec.sources if isinstance(s, LocalRowsSource)), None)
        if local is not None:  # TaskSetManager serializes each task, its slice included, before it launches the next
            ts.serialize_ms = lambda i, st=stage, src=local: (
                st.plans[st.part(i)].local_rows * src.pickled_row_bytes * cal.TASK_SERIALIZE_NS_PER_BYTE / 1e6)
        stage.taskset = ts
        ts.done = self.sim.signal()
        ts.done.wait(lambda: self.sim.after(self._jitter(cal.STAGE_COMPLETE_DELAY_MS), self._stage_completed,
                                            stage, job))
        self.sched.submit(ts)
        if self.dynalloc is not None:
            self.dynalloc.stage_submitted()

    def _stage_completed(self, stage: StageRecord, job: JobRecord) -> None:
        """Every task of the attempt succeeded: markStageAsFinished; a map stage whose outputs were lost
        meanwhile resubmits itself, an available one releases its waiting children or ends its job."""
        base = stage.root
        stage.completed = self.sim.now
        base.running = False
        self._record("stage_completed", stage)
        if stage.task_type == "ShuffleMapTask" and not self._available(base):
            self.epoch += 1  # processShuffleMapStageCompletion
            missing = self.exchanges[base.exchange].missing()
            self.yarn_log.append((self.sim.now, "map_stage_missing", (base, missing)))
            self._submit_stage(base, job)
            return
        if base.stage_id != job.final_stage:
            if stage.task_type == "ShuffleMapTask":
                self.epoch += 1
            # submitWaitingChildStages: every waiting child of this stage is submitted again, which waits once
            # more (and resubmits them) if other parents lost outputs meanwhile
            for w in sorted((w for w in job.waiting if base.stage_id in w.parent_ids), key=lambda w: w.stage_id):
                job.waiting.remove(w)
                self._submit_stage(w, job)
            return
        if stage.task_type == "ResultTask" and len(base.finished) < base.full_tasks:
            return  # some partitions still to come (a retry attempt)
        self.sim.after(self._jitter(cal.JOB_END_DELAY_MS), self._job_ended, stage, job)

    def _job_ended(self, stage: StageRecord, job: JobRecord) -> None:
        job.completed = self.sim.now
        if stage.task_type == "ResultTask":  # "Cancelling potential speculative or zombie tasks for this job"
            self.sched.kill_all(stage.taskset, "Stage finished")
        self._record("job_end", job)
        job.done.fire()
        job.on_done()

    # ------------------------------------------------------------------ failed jobs (DAGScheduler)

    def _task_set_aborted(self, stage: StageRecord, job: JobRecord, qrec: QueryRecord, index: int,
                          a: Launch) -> None:
        """`TaskSetManager.abort` after a task index's `spark.task.maxFailures`-th failure (an executor loss
        caused by the app): taskSetFailed → abortStage → failJobAndIndependentStages, then AQE cancels the
        query's other running jobs (ref10). The executor's other lost tasks are handled after the abort and
        post their TaskEnds after the JobEnd."""
        if job.failure is not None:
            return
        rec = self.task_records[a.task_id]
        ex, reason, _ = self._loss_reason
        err = f"ExecutorLostFailure (executor {ex.id} exited caused by one of the running tasks) Reason: {reason}"
        msg = (f"Job aborted due to stage failure: Task {index} in stage {stage.stage_id}.{stage.attempt} failed "
               f"{self.sched.max_failures} times, most recent failure: Lost task {index}.{rec.task_attempt} in "
               f"stage {stage.stage_id}.{stage.attempt} (TID {a.task_id}) ({ex.host.name} executor {ex.id}): "
               f"{err}\nDriver stacktrace:")
        stage.abort_tid = a.task_id
        job.failure = msg
        if qrec.error is None:
            qrec.error = msg
            self.failed_query = qrec
        t_stage = self.sim.now + self._jitter(cal.ABORT_STAGE_DELAY_MS)
        t_job = t_stage + self._jitter(cal.ABORT_JOB_END_MS)
        self._dag_busy_until = max(self._dag_busy_until or 0, t_job)
        self.sim.at(t_stage, self._fail_job, job, stage, msg, t_job, qrec)

    def _fail_job(self, job: JobRecord, stage: StageRecord, msg: str, t_job: int, qrec: QueryRecord) -> None:
        """failJobAndIndependentStages: cancelTasks on the job's running stage (kill its running attempts with
        "Stage cancelled: <msg>", the TaskSetManager turns zombie), markStageAsFinished with the failure, then
        the JobEnd (JobFailed)."""
        interrupt = job.props.get("spark.job.interruptOnCancel") == "true"
        self.yarn_log.append((self.sim.now, "stage_cancelled", (stage, msg)))
        self.sched.cancel(stage.taskset, "Stage cancelled: " + msg, interrupt)
        stage.failure = msg
        stage.completed = self.sim.now
        self._record("stage_completed", stage)
        self.sim.at(t_job, self._job_failed_end, job, qrec)

    def _job_failed_end(self, job: JobRecord, qrec: QueryRecord) -> None:
        job.completed = self.sim.now
        self._record("job_end", job)
        if job.cancelled:
            return
        qrec.failed.fire()
        # AdaptiveSparkPlanExec.cleanUpAndThrowException cancels the query's other running query stages
        others = [j for j in self.jobs if j.query == job.query and j.completed is None and j.failure is None]
        if others:
            self.sim.after(self._jitter(cal.AQE_CANCEL_MS), self._cancel_jobs, others, qrec)

    def _cancel_jobs(self, jobs: list[JobRecord], qrec: QueryRecord) -> None:
        """`DAGScheduler.handleJobCancellation`: "Job N cancelled " (no reason given), its stage cancelled."""
        for job in jobs:
            if job.completed is not None:
                continue
            stage = self.stages[job.final_stage]
            if job.props.get("spark.job.tags", "").startswith("broadcast exchange"):
                raise NotImplementedError("a running broadcast job cancelled by a failed query: its job-tag "
                                          "cancellation has no real reference yet")
            self.yarn_log.append((self.sim.now, "job_cancel_asked", job))
            job.failure = f"Job {job.job_id} cancelled "
            job.cancelled = True
            if stage.submitted is None:
                raise NotImplementedError(f"job {job.job_id} cancelled before its stage was submitted")
            t_job = self.sim.now + self._jitter(cal.JOB_END_DELAY_MS)
            self._dag_busy_until = max(self._dag_busy_until or 0, t_job)
            self._fail_job(job, stage, job.failure, t_job, qrec)

    def _broadcast_built(self, qrec, stage: StageRecord, job: JobRecord, spec: StageSpec, materialized: Signal):
        """BroadcastExchangeExec.relationFuture after the collect job: build the HashedRelation, broadcast it."""
        done = [t for t in stage.tasks if t.ok]
        rows = sum(t.result.result_rows for t in done)
        row_bytes = done[0].result.sink_row_bytes if done else 16
        build = int(cal.BROADCAST_BUILD_FIXED_MS + rows * cal.BROADCAST_BUILD_NS_PER_ROW / 1e6)
        page_need = rows * (row_bytes + 8)  # UnsafeRow + its 8-byte length/next-pointer word
        page = cal.HASHED_RELATION_MIN_BYTES
        while page < page_need:
            page *= 2
        data_size = page + rows * cal.HASHED_RELATION_BYTES_PER_ROW
        bcast = int(cal.BROADCAST_FIXED_MS + data_size / (cal.BROADCAST_MBPS * MiB) * 1e3)
        collect = job.completed - job.submitted
        self.stage_stats[spec.sink.name] = (data_size, rows)

        def done():
            self._record("driver_accum", (qrec.execution_id, sqlm.broadcast_driver_updates(
                spec.sink.node, data_size, rows, collect, build, bcast)))
            self.relation_bc[spec.sink.name] = self._new_broadcast(
                "relation", int(data_size * 0.38), data_size + 512, callsites.BROADCAST_SHORT)
            materialized.fire()

        self.sim.after(build + bcast, done)

    def _new_stage(self, qi: int, q: SqlQuery, spec: StageSpec, lineage, parent_ids: list[int],
                   plan_root) -> StageRecord:
        sid = self.stage_ids.next()
        if spec.is_broadcast:
            short, details = callsites.BROADCAST_SHORT, callsites.BROADCAST_LONG
        else:
            short, details = self.callsite(q)

        # ---- partitions
        plans: list[TaskPlan] = []
        scan = next((s for s in spec.sources if isinstance(s, ScanSource)), None)
        cached = next((s for s in spec.sources if isinstance(s, CacheSource)), None)
        local = next((s for s in spec.sources if isinstance(s, LocalRowsSource)), None)
        shuffle_srcs = [s for s in spec.sources if isinstance(s, ShuffleSource)]
        coalesced = False
        if scan is not None:
            for p in self._scan_partitions(scan):
                plans.append(TaskPlan(p.index, scan=p, preferred=tuple(p.preferred_locations())))
        elif cached is not None:  # one task per cached partition, preferably where its block is (PROCESS_LOCAL)
            if len(spec.sources) > 1:
                raise NotImplementedError("a stage that reads a cache and another input is not modelled")
            rel = cached.relation
            hashed = rel.parents[0] if rel.parents else None  # the shuffle the cached partitions come from
            for i in range(rel.num_partitions):
                blk = rel.blocks[i]
                plans.append(TaskPlan(i, cached=blk, preferred=(blk.host,), executor=blk.executor,
                                      cluster=(hashed, i, i + 1) if hashed else None))
        elif local is not None:  # ParallelCollectionRDD: a slice of the pickled batches per partition, no preference
            for i, n in enumerate(local.slices(self.default_parallelism)):
                plans.append(TaskPlan(i, local_rows=n))
        else:
            exs = [self.exchanges[s.exchange] for s in shuffle_srcs]
            read = next((s.read for s in shuffle_srcs if s.read is not None), None)
            ranges = read.ranges if read is not None else [(i, i + 1) for i in range(exs[0].num_partitions)]
            coalesced = read is not None
            for i, (a, b) in enumerate(ranges):
                plans.append(TaskPlan(i, reads=tuple((s.exchange, a, b) for s in shuffle_srcs),
                                      preferred=self._reduce_preferred(exs, a, b)))

        rdds = lineage.rdd_infos(short, len(plans), substream(self.spec.seed, f"lineage/{sid}"))
        task_type = "ShuffleMapTask" if isinstance(spec.sink, ShuffleSink) else "ResultTask"
        rec = StageRecord(sid, 0, short, details, len(plans), rdds, parent_ids, task_type, qi, spec,
                          plans=plans, top_scope=lineage.top_scope)
        rec.scan_bcs = [self.scan_bc[id(s.node)] for s in spec.sources
                        if isinstance(s, ScanSource) and id(s.node) in self.scan_bc]
        rec.plan_root = plan_root
        rec.native_funcs = _native_funcs(plan_root)
        rec.memo_nodes = _memo_nodes(spec)
        out_ex = None
        if isinstance(spec.sink, ShuffleSink):
            sink = spec.sink
            distinct_rows = sink.unique_keys or (spec.ops and spec.ops[-1].kind == "partial_agg")
            if distinct_rows:  # where the data's keys land: the same in every attempt
                shares = cluster = key_shares(sink.key, sink.num_partitions, self.world_seed)
            elif not sink.key.unique:  # a dimension with several rows per key (ADR-049)
                shares = cluster = dimension_row_shares(sink.key, sink.num_partitions, self.world_seed)
            else:
                shares, cluster = row_shares_split(sink.key, sink.num_partitions, self.world_seed)
            out_ex = ShuffleExchange(sink.exchange, self.shuffle_ids.next(), len(plans), sink.num_partitions, shares,
                                     cluster_shares=cluster)
            self.exchanges[sink.exchange] = out_ex
            self.map_stage_of[sink.exchange] = rec
            rec.exchange = sink.exchange
        rec.ctx = StageContext(spec, self.exchanges, batch_fetch=coalesced, out_exchange=out_ex,
                               output_partitions=out_ex.num_partitions if out_ex else 0)
        if isinstance(spec.sink, WriteSink) and spec.sink.partition_dirs:
            rec.ctx.write_files = self._write_files(spec.sink)
        fan = next((op for op in spec.ops if op.kind == "smj" and op.fanout != 1.0), None)
        if fan is not None:  # the streamed side is the join's first shuffle source
            streamed = self.map_stage_of[shuffle_srcs[0].exchange].spec.sink
            rec.ctx.fanout_weights = fanout_weights(streamed.key, fan.fanout_keys, streamed.num_partitions,
                                                    self.world_seed)
        if shuffle_srcs:
            self.fetch_batch_prop = True  # ShuffledRowRDD sets this thread-local property once created
        self.stages[sid] = rec
        self.stage_rng[sid] = substream(self.spec.seed, f"tasks/{sid}")
        self.stage_nprng[sid] = numpy_rng(self.world_seed, f"blocks/{sid}")
        return rec

    def selected_partitions(self, scan: sqln.FileSourceScan) -> list[str]:
        """`FileSourceScanExec.selectedPartitions`: the directories whose files the scan reads. A table root's
        partition directories are pruned with the scan's PartitionFilters, evaluated on each directory's
        partition values (`PartitioningAwareFileIndex.prunePartitions`); a leaf directory (a table, or one
        partition read with basePath) is read whole."""
        root = scan.relation.root_paths[0]
        parts = self.hdfs.partition_dirs(root)
        if not parts:
            return [root]
        schema = scan.relation.partition_schema
        return [d for d in parts if partition_matches(scan.partition_filters, schema, d[len(root) + 1:])]

    def _scan_partitions(self, scan: ScanSource):
        if scan.node is not None:
            _refuse_row_group_skipping(scan.node)
        dirs = tuple(self.selected_partitions(scan.node)) if scan.node is not None else (scan.dataset.path,)
        key = (scan.dataset.path, dirs)
        if key not in self.scan_parts:
            mpb = self.conf_bytes("spark.sql.files.maxPartitionBytes", 128 * MiB)
            oc = self.conf_bytes("spark.sql.files.openCostInBytes", 4 * MiB)
            files = [f for d in dirs for f in self.hdfs.listdir(d)]
            self.scan_parts[key] = plan_scan(files, self.default_parallelism, max_partition_bytes=mpb, open_cost=oc)
            self.scan_split_bytes[scan.dataset.path] = (max_split_bytes(files, mpb, oc, self.default_parallelism), oc)
        return self.scan_parts[key]

    def _reduce_preferred(self, exs: list[ShuffleExchange], a: int, b: int) -> tuple[str, ...]:
        """MapOutputTracker.getPreferredLocationsForShuffle: hosts holding ≥ 20 % of the partition's input,
        only for shuffles with < 1000 map and < 1000 reduce partitions (spark.shuffle.reduceLocality.enabled)."""
        out: list[str] = []
        for ex in exs:
            if ex.num_maps >= 1000 or ex.num_partitions >= 1000:
                continue
            seg = ex.bytes[:, a:b].sum(axis=1)
            total = float(seg.sum())
            if total <= 0:
                continue
            by_exec: dict[str, float] = {}
            for m, v in enumerate(seg.tolist()):
                if ex.map_executor[m] is None:  # lost with its executor (no shuffle service)
                    continue
                by_exec[ex.map_executor[m]] = by_exec.get(ex.map_executor[m], 0.0) + v
            for eid, v in by_exec.items():
                if v / total >= 0.2:
                    h = self.executor_by_id[eid].host.name
                    if h not in out:
                        out.append(h)
        return tuple(out)

    def _job_properties(self, q: SqlQuery, qi: int, stage: StageRecord, spec: StageSpec) -> dict[str, str]:
        p = dict(self.base_props)
        if stage.top_scope is not None and not isinstance(spec.sink, (WriteSink, CacheSink)):
            top_id, top_name = stage.top_scope
            p["spark.rdd.scope"] = f'{{"id":"{top_id}","name":"{top_name}"}}'
            p["spark.rdd.scope.noOverride"] = "true"
        if q.action in callsites.PYTHON_CALLSITE_ACTIONS:  # SCCallSiteSync sets it around the Py4J call
            p["callSite.short"] = self.callsite(q)[0]
        p["spark.job.description"] = q.description
        p["spark.sql.execution.root.id"] = str(qi)
        p["spark.sql.execution.id"] = str(qi)
        if spec.is_broadcast:
            p["spark.job.interruptOnCancel"] = "true"
            run_id = uuid.UUID(int=self.rng.getrandbits(128), version=4)
            p["spark.job.tags"] = f"broadcast exchange (runId {run_id})"
        if self.fetch_batch_prop:
            p["__fetch_continuous_blocks_in_batch_enabled"] = "true"
        return p

    # ------------------------------------------------------------------ tasks

    def _on_launch(self, st: StageRecord, a: Launch) -> int:
        plan = st.plans[st.part(a.index)]
        ex = a.executor
        if plan.scan is not None:
            prefs = plan.preferred
            if ex.host.name in prefs:
                data_loc = "NODE_LOCAL"
            elif any(self.cluster.rack_of(h) == ex.host.rack for h in prefs):
                data_loc = "RACK_LOCAL"
            else:
                data_loc = "ANY"
        else:
            data_loc = "NODE_LOCAL"
        cold = self.exec_launched[ex.id] < ex.cores
        self.exec_launched[ex.id] += 1
        key = (st.stage_id, st.attempt, ex.id)
        first = key not in self.compile_end
        wait = 0.0 if first else max(0.0, self.compile_end[key] - a.launch_time - 5)
        unified = (ex.heap_bytes - cal.RESERVED_MEMORY) * ex.memory_fraction
        # UnifiedMemoryManager: execution memory can't evict cached blocks inside the storage region
        cached = self.storage_used.get(ex.id, 0)
        storage = min(cached, unified * ex.storage_fraction)
        held = [h for h in self.exec_held.get(ex.id, ()) if h[0] > a.launch_time]  # the tasks still running
        py_worker = ""
        if st.spec.python:  # PythonWorkerFactory: a worker per concurrent task, reused by the next task (FIFO)
            n = self.py_workers.get(ex.id, 0)
            py_worker = "fresh" if n < ex.cores else "reused"
            self.py_workers[ex.id] = n + 1
        retained, objects = self.retained_heap(ex.id, a.launch_time)
        memo = {id(node): [(c, self.memo_rows(ex.id, c, a.launch_time)) for c in caches]
                for node, caches in st.memo_nodes} if st.memo_nodes else None
        env = TaskEnv(ex, data_loc, cold, first, wait, int((unified - storage) / ex.cores),
                      cache_local=plan.executor is None or plan.executor == ex.id, py_worker=py_worker,
                      cached_bytes=cached, others_exec=float(sum(h[1] for h in held)), retained_bytes=retained,
                      retained_objects=objects, memo=memo)
        res = simulate_task(st.ctx, plan, env, self.stage_rng[st.stage_id], self.stage_nprng[st.stage_id])
        held.append((a.launch_time + res.duration_ms, res.exec_memory))
        self.exec_held[ex.id] = held
        for node, caches in st.memo_nodes:  # the rows this task passes to the functions, for the JVM's maps
            rows = next((t.rows_in for t in res.trace if t.node is node), 0)
            for c in caches:
                self.memo_log.setdefault(ex.id, []).append((a.launch_time, a.launch_time + res.duration_ms, rows, c))
        if first:
            self.compile_end[key] = (a.launch_time + res.deserialize_ms
                                     + int(cal.CODEGEN_COMPILE_MS / ex.host.cpu_factor))
        touched = SHUFFLE_READ_ACCUMS if st.spec.shuffle_inputs else frozenset()
        rec = TaskRecord(st.stage_id, st.attempt, a.index, a.task_id, ex, LOCALITY_NAMES[a.locality],
                         a.launch_time, a.launch_time + res.duration_ms, st.task_type, res, touched,
                         task_attempt=a.attempt, speculative=a.speculative, partition=st.part(a.index))
        rec.sql = sqlm.task_updates(st.plan_root, res)
        for f in st.native_funcs:  # an executor-wide resource: opened by the first task that needs it
            if f.native_scope == "executor":
                ex.extra.setdefault("native_opened", {}).setdefault(
                    f, (a.launch_time, int(res.duration_ms * cal.UDF_NATIVE_RAMP)))
        st.tasks.append(rec)
        self.task_records[a.task_id] = rec
        self.exec_stages[ex.id].add(st.stage_id)
        self._record("task_start", rec, t=a.launch_time)
        if self.dynalloc is not None:
            self.dynalloc.task_started(ex.id)
        if not self.ess_enabled and st.spec.shuffle_inputs:
            self._check_fetches(st, a, rec)
        return res.duration_ms

    def _on_result(self, st: StageRecord, a: Launch) -> int | None:
        """The StatusUpdate of a collect's task (`TaskResultGetter.enqueueSuccessfulTask`): every result counts
        against spark.driver.maxResultSize; an indirect one waits for a free getter thread, which posts
        TaskGettingResult and fetches the block from the executor's BlockManager (opening a connection to it the
        first time). Returns when the fetch ends (the task's Finish Time), or None for a direct result."""
        rec = self.task_records[a.task_id]
        res = rec.result
        size = res.metrics.result_size
        total = self.result_totals.get(st.stage_id, 0) + size
        self.result_totals[st.stage_id] = total
        limit = self.conf_bytes("spark.driver.maxResultSize", cal.MAX_RESULT_SIZE_BYTES)  # 0: no limit
        if 0 < limit < total:
            raise NotImplementedError(
                f"stage {st.stage_id}: the results' total ({total:,} bytes) passes spark.driver.maxResultSize; the "
                "job's abort is not modelled")
        if not res.indirect:
            return None
        r = self.result_rng
        now = self.sim.now
        k = min(range(len(self.result_getters)), key=lambda i: (self.result_getters[i], i))
        start = max(now, self.result_getters[k])
        ms = r.uniform(*cal.RESULT_FETCH_FIXED_MS) + size / (cal.RESULT_FETCH_MBPS * MiB) * 1e3
        eid = a.executor.id
        if eid not in self.result_peers:
            connect = r.randint(*cal.RESULT_FETCH_CONNECT_MS)
            self.result_peers[eid] = (start, connect)
            ms += connect
        end = start + max(1, int(ms))
        self.result_getters[k] = end
        rec.getting_result = start
        rec.finish = end
        self._record("task_getting_result", rec, t=start)
        return end

    def _on_fail(self, st: StageRecord, a: Launch) -> None:
        """The task's executor was lost (TaskSetManager.executorLost → handleFailedTask)."""
        rec = self.task_records[a.task_id]
        ex, reason, by_app = self._loss_reason
        rec.finish = self.sim.now
        rec.failure = ExecutorLostFailure(ex.id, by_app, reason)
        rec.sql = []
        self._record("task_end", rec)

    def _kill_latency(self, a: Launch, interrupt: bool) -> int:
        """KillTask RPC to the executor, then the task thread notices the kill, cleans up and reports KILLED
        (CPU work on that host)."""
        r = self.kill_rng
        handling = lognormal(r, cal.KILL_HANDLING_SIGMA, cal.KILL_HANDLING_MEDIAN_MS) / a.executor.host.cpu_factor
        return r.randint(*cal.KILL_RPC_MS) + int(handling) + r.randint(1, 4)

    def _records_read(self, a: Launch) -> tuple[int, int]:
        """(records read, executor run time) of a successful attempt, for TaskProcessRateCalculator."""
        m = self.task_records[a.task_id].result.metrics
        return m.input.records_read + m.shuffle_read.records_read, m.executor_run_time

    def _on_kill(self, st: StageRecord, a: Launch) -> None:
        """A killed attempt reported KILLED: TaskKilled with the metrics it had so far (none if it had
        finished: "Finish but did not commit due to another attempt succeeded")."""
        rec = self.task_records[a.task_id]
        res = rec.result
        natural_end = rec.finish
        rec.finish = self.sim.now
        rec.killed = a.kill_reason
        rec.kill_reqs = list(a.kill_reqs)
        rec.sql = []  # SQL metrics don't count failed values
        if a.kill_reason.startswith("Finish but did not commit"):
            rec.killed_metrics = None
            return self._record("task_end", rec)
        run_start = rec.launch + max(1, int(res.scheduler_delay_ms * 0.3)) + res.deserialize_ms
        elapsed = max(0, min(res.run_ms, self.sim.now - 2 - run_start))
        rec.killed_metrics = killed_metrics(res, elapsed)
        # An interrupt (speculation's kill) lands in the task's I/O if that is what it was doing; a kill without
        # interrupt ("Stage finished") is noticed at the next record. The share of I/O in its run decides.
        m = res.metrics
        io = res.run_ms - (m.executor_cpu_time / 1e6) if res.run_ms else 0
        interrupt = any(r == "another attempt succeeded" for _, r in a.kill_reqs)
        rec.interrupted = interrupt and self.kill_rng.random() < max(0.0, io) / max(1, res.run_ms)
        assert self.sim.now <= natural_end or a.killed_by_other
        self._record("task_end", rec)

    def _on_finish(self, st: StageRecord, a: Launch) -> None:
        rec = self.task_records[a.task_id]
        assert rec.finish == a.finish_time
        st.by_index[a.index] = rec
        if self.dynalloc is not None:
            self.dynalloc.task_ended(a.executor.id)
        ex = a.executor
        part = rec.partition
        base = st.root
        if st.exchange is not None:
            self.exchanges[st.exchange].commit(part, ex.id, ex.host.name, a.task_id)
        elif st.task_type == "ResultTask":  # the job's finished partitions (a zombie attempt's count too)
            if part in base.finished:
                raise NotImplementedError(
                    f"partition {part} of stage {st.stage_id} finished twice (attempt {st.attempt}): the "
                    "OutputCommitCoordinator's TaskCommitDenied is not modelled")
            base.finished.add(part)
            newer = [r for r in self.attempts_of(base) if r.attempt > st.attempt and r.partitions is not None
                     and part in r.partitions]
            if newer:
                raise NotImplementedError(
                    f"a zombie task of stage {st.stage_id}.{st.attempt} finished partition {part} after attempt "
                    f"{newer[0].attempt} took it over (TaskCommitDenied / markPartitionCompleted not modelled)")
        sink = st.spec.sink
        if isinstance(sink, CacheSink) and rec.result.cached_block is not None:
            self._store_block(sink.relation, part, ex, rec.result.cached_block, a.finish_time)
        if isinstance(sink, WriteSink) and rec.result.output_file:
            size, rows = rec.result.output_file
            self.hdfs.write(f"{sink.path}/{self._part_name(st, part)}", size, rows, writer=ex.host.name,
                            row_group_bytes=sink.row_group_bytes, clustered=self._clustering(st, part))
        for d, counter, size, rows in rec.result.output_files:
            self.hdfs.write(f"{sink.path}/{d}/{self._part_name(st, part, counter)}", size, rows, writer=ex.host.name,
                            row_group_bytes=sink.row_group_bytes, clustered=self._clustering(st, part))
        self._record("task_end", rec)

    def _write_files(self, sink: WriteSink):
        """A dynamic partition write task's files: the partition directories its rows fall in, with their rows,
        split at `spark.sql.files.maxRecordsPerFile`. A task that reads a shuffle hash-partitioned on (a superset
        of) the partition columns, whose every value is placed (`KeySpace.hot`), holds the directories whose values
        hash into its reducers; any other task holds a sample of the day's rows (every directory, by its share)."""
        dir_of = {key: d for d, key, _ in sink.partition_dirs}
        day = sorted((d, share) for d, _, share in sink.partition_dirs)
        day_dirs, day_w = [d for d, _ in day], np.array([w for _, w in day])
        max_records = int(self.conf.get("spark.sql.files.maxRecordsPerFile", "0"))
        placed: dict[str, list[tuple[int, str, float]]] = {}

        def composition(plan: TaskPlan) -> tuple[list[str], np.ndarray]:
            if plan.reads:
                name, a, b = plan.reads[0]
                key = self.map_stage_of[name].spec.sink.key
                cols = key.name.split(",")
                if key.hot and abs(key.hot_share - 1.0) < 1e-6 and set(sink.partition_key) <= set(cols):
                    if name not in placed:
                        n = self.exchanges[name].num_partitions
                        idx = [cols.index(c) for c in sink.partition_key]
                        placed[name] = [(partition_id(hk.value, key.dtypes, n), dir_of[tuple(hk.value[i] for i in idx)],
                                         hk.share) for hk in key.hot]
                    w: dict[str, float] = {}
                    for part, d, share in placed[name]:
                        if a <= part < b:
                            w[d] = w.get(d, 0.0) + share
                    if w:
                        dirs = sorted(w)  # the write's sort orders the rows by the partition columns
                        return dirs, np.array([w[d] for d in dirs])
            return day_dirs, day_w

        def files(plan: TaskPlan, rows: int, nprng) -> list[tuple[str, int, int]]:
            dirs, w = composition(plan)
            out = []
            for d, r in zip(dirs, nprng.multinomial(rows, w / w.sum()), strict=True):
                r = int(r)
                counter = 0
                while r > 0:
                    take = min(r, max_records) if max_records > 0 else r
                    out.append((d, counter, take))
                    r -= take
                    counter += 1
            return out

        return files

    def _clustering(self, st: StageRecord, index: int) -> tuple[str, float] | None:
        """A write task that read reducers [a, b) of a hash shuffle holds all rows of those keys."""
        plan = st.plans[index]
        if not plan.reads:
            return None
        name, a, b = plan.reads[0]
        key = self.map_stage_of[name].spec.sink.key
        return key.name, self.exchanges[name].key_fraction(a, b)

    def _part_name(self, st: StageRecord, index: int, counter: int = 0) -> str:
        st = st.root  # every attempt of the write writes under the same job UUID
        if not hasattr(st, "_job_uuid"):
            st._job_uuid = uuid.UUID(int=substream(self.spec.seed, f"jobuuid/{st.stage_id}").getrandbits(128),
                                     version=4)
        node = st.spec.sink.node  # the DataWritingCommand
        partitioned = node is not None and bool(node.cmd.partition_columns)
        return f"part-{index:05d}-{st._job_uuid}{file_counter(counter, partitioned)}.snappy.parquet"


def run_attempts(spec: AppSpec) -> list[AppRun]:
    """One YARN application: its first attempt and, while an attempt fails and is not the last, the next one.
    A new attempt is a new AM container (`container_<…>_02_000001`), a new SparkContext and new executors on
    the same cluster and data, `AM_RETRY_TO_START_MS` after the failed attempt's SparkContext stopped."""
    from dataclasses import replace

    runs = [AppRun(spec).run()]
    while runs[-1].final_status != "SUCCEEDED" and not runs[-1].last_attempt:
        prev = runs[-1]
        n = prev.spec.attempt + 1
        r = substream(spec.seed, f"yarn-attempt/{n}")
        start = prev.app_end + r.randint(*cal.AM_RETRY_TO_START_MS)
        hosts = prev.localized | {e.host.name for e in prev.executors} | set(prev._localizing)
        nxt = replace(spec, attempt=n, seed=r.getrandbits(48), data_seed=prev.world_seed,
                      started_at=datetime.fromtimestamp(start / 1000, UTC).isoformat(timespec="milliseconds"),
                      submitted_at_ms=prev.submit_time, localized_hosts=frozenset(hosts))
        runs.append(AppRun(nxt).run())
    return runs


def _native_funcs(plan) -> list:
    """The functions a stage's operators evaluate that hold memory outside the heap (not into query stages)."""
    from ..sql.expr import Expr, Func

    out: list = []

    def expr(e) -> None:
        if isinstance(e, Func) and e.native_bytes and e not in out:
            out.append(e)
        if isinstance(e, Expr):
            for c in e.children():
                expr(c)

    def visit(n) -> None:
        if n is None or isinstance(n, sqln.QueryStage):
            return
        for v in vars(n).values():
            for e in v if isinstance(v, (list, tuple)) else (v,):
                expr(e)
        for c in n.children:
            visit(c)

    visit(plan)
    return out


def _memo_nodes(spec) -> list:
    """The stage's operators that evaluate a function with a static result cache (`Func.cache`), with those
    caches: [(plan node, [StaticCache, ...])], in the order the operators run."""
    from ..sql.expr import Expr, Func

    def expr(e, caches: list) -> None:
        if isinstance(e, Func) and e.cache is not None and e.cache not in caches:
            caches.append(e.cache)
        if isinstance(e, Expr):
            for c in e.children():
                expr(c, caches)

    out: list = []
    for op in [*(o for side in spec.side_ops for o in side), *spec.ops]:
        node = getattr(op, "node", None)
        if node is None:
            continue
        caches: list = []
        for v in vars(node).values():
            for e in v if isinstance(v, (list, tuple)) else (v,):
                expr(e, caches)
        if caches:
            out.append((node, caches))
    return out


def _refuse_row_group_skipping(scan: sqln.FileSourceScan) -> None:
    """Parquet drops the row groups whose min/max statistics exclude a pushed comparison (and, for equality,
    those whose dictionary lacks the value). Column statistics aren't modelled: every row group of a split is
    read. That is exact for the pushed comparisons our tables meet: on booleans (both values in every row
    group) and on INT96 timestamps (no usable statistics); anything else is refused rather than overcounted."""
    from ..sql.expr import BinaryOp, source_filter

    table = scan.logical.table if getattr(scan, "logical", None) is not None else None
    for p in scan.data_filters:
        if not (isinstance(p, BinaryOp) and p.op in ("=", ">", ">=", "<", "<=") and source_filter(p)):
            continue
        dtype = p.left.dtype
        if dtype == "boolean" or (dtype == "timestamp" and table is not None and table.timestamp_type == "INT96"):
            continue
        raise NotImplementedError(
            f"scan of {scan.relation.root_paths[0]}: the pushed filter {source_filter(p)} could skip Parquet row "
            "groups by their statistics, which the simulator does not model")


def partition_matches(filters: list, schema: list, rel_dir: str) -> bool:
    """Do a partition directory's values (`dt=2026-10-21` below the root) pass the scan's PartitionFilters?"""
    from ..sql.expr import eval_predicate

    values = dict(seg.split("=", 1) for seg in rel_dir.split("/"))
    bound = {a.expr_id: values.get(a.name) for a in schema}
    return all(eval_predicate(f, bound) for f in filters)


def _local_rows(root) -> LLocalRows | None:
    """The createDataFrame rows a query reads, if any."""
    stack = [root]
    while stack:
        n = stack.pop()
        if isinstance(n, LLocalRows):
            return n
        stack.extend(n.children)
    return None


def _scans(plan) -> list:
    return [n for n in plan.walk() if isinstance(n, sqln.FileSourceScan)]


def _nm(ms: int) -> str:
    from .yarn_am import nm_date

    return nm_date(ms)


def file_counter(n: int, partitioned: bool) -> str:
    """The file counter in a written file's name: `.c000` from a dynamic partition writer (its bucket-style
    extension, BaseDynamicPartitionDataWriter), `-c000` from a write without partition columns
    (SingleDirectoryDataWriter). Real logs: `orders/dt=…/part-…-<uuid>.c000`, `customers/part-…-<uuid>-c000`."""
    return f"{'.' if partitioned else '-'}c{n:03d}"


def _upstream_file_namer(rng: random.Random, directory: str):
    """An upstream batch job's names: its job's uuid in every file; a `col=value` directory was written by a
    dynamic partition writer."""
    job = uuid.UUID(int=rng.getrandbits(128), version=4)
    ext = file_counter(0, "=" in directory.rsplit("/", 1)[-1])
    return lambda i: f"part-{i:05d}-{job}{ext}.snappy.parquet"


def quantile(xs: list[float], q: float) -> float:
    s = sorted(xs)
    if not s:
        return math.nan
    k = (len(s) - 1) * q
    lo, hi = math.floor(k), math.ceil(k)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)
