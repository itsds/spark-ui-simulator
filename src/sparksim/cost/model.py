"""Cost model v1: one task's work → its phases → `TaskMetrics`.

Given what a task reads (a file partition, or reducer ranges of shuffle
exchanges), where it runs (executor, host speed, data locality) and whether
the executor is warm, it pushes rows through the stage's operators and adds
up the phases Spark measures:

    deserialize │ run = HDFS read + decode + operators + shuffle fetch wait + local shuffle read
                │       + spill + shuffle/Parquet write + codegen compile (first task per executor) + GC
                │ result serialization │ scheduler delay (RPC + driver handling)

Only task-level facts come out of here; the driver's bookkeeping (accumulator
values, stage totals) is derived later by `eventlog.DriverLedger`.

Durations are fixed at launch: no dynamic contention between concurrent tasks
(v1 limitation, see ADR-014).
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass, field

from ..eventlog import InputMetrics, OutputMetrics, ShuffleReadMetrics, ShuffleWriteMetrics, TaskMetrics
from ..model import g1
from ..model.cluster import Executor
from ..model.files import FilePartition
from ..model.hdfs import HdfsFile
from ..model.shuffle import ShuffleExchange
from ..model.workload import (
    BroadcastSink,
    CacheSink,
    CacheSource,
    LocalRowsSource,
    Op,
    ResultSink,
    ScanSource,
    ShuffleSink,
    ShuffleSource,
    StageSpec,
    WriteSink,
    expected_distinct,
)
from ..rng import lognormal
from . import calibration as cal

MiB = 1024 * 1024


@dataclass(frozen=True)
class TaskPlan:
    """The static description of one task: its partition and its preferred hosts."""

    index: int
    scan: FilePartition | None = None
    reads: tuple[tuple[str, int, int], ...] = ()  # (exchange, first reducer, end reducer) per shuffle source
    preferred: tuple[str, ...] = ()
    cached: object = None  # sql.nodes.CachedBlock: the cached partition a cache read task reads
    executor: str | None = None  # the executor holding it (a PROCESS_LOCAL preference)
    # the reducers [start, end) of the hash shuffle its rows were partitioned by (an aggregation over a cache)
    cluster: tuple[str, int, int] | None = None
    local_rows: int = 0  # a slice of the rows a Python driver handed to createDataFrame (LocalRowsSource)


@dataclass
class StageContext:
    spec: StageSpec
    exchanges: dict[str, ShuffleExchange]
    batch_fetch: bool = False  # AQE coalesced reads fetch contiguous blocks of one map as one batch
    out_exchange: ShuffleExchange | None = None
    output_partitions: int = 0  # for MapStatus size
    # a join whose build side isn't unique on the key: its output per matched row, per reduce partition, relative
    # to the mean (`model.shuffle.fanout_weights`)
    fanout_weights: object = None
    # a dynamic partition write: (plan, rows, nprng) -> the task's files [(directory, file counter, rows)]
    write_files: object = None

    def exchange_for(self, name: str) -> ShuffleExchange:
        return self.exchanges[name]


@dataclass(frozen=True)
class TaskEnv:
    executor: Executor
    data_locality: str  # NODE_LOCAL | RACK_LOCAL | ANY, physical distance to the HDFS replica
    cold_core: bool  # first task on this core of a fresh JVM
    first_on_executor: bool  # first task of this stage on this executor
    compile_wait_ms: float  # waiting for another thread's codegen compile of this stage
    memory_per_task: int  # execution memory a task can get on this executor
    cache_local: bool = True  # a cache read on the executor that holds the block
    py_worker: str = ""  # a stage with Python UDFs: "fresh" (a new worker for this core) or "reused"
    # the executor's heap at launch (model.g1): bytes its MemoryStore holds, execution memory of the other tasks,
    # what user code keeps alive outside Spark's memory manager (bytes, objects: UDFs' static maps, model.memo)
    cached_bytes: int = 0
    others_exec: float = 0.0
    retained_bytes: float = 0.0
    retained_objects: float = 0.0
    # functions with a static result cache, by the plan node that evaluates them: [(cache, rows its JVM evaluated
    # before this task)]
    memo: dict | None = None


@dataclass
class OpTrace:
    kind: str
    rows_in: int
    rows_out: int
    node: object = None  # the physical plan node (SQL metrics)
    cpu_ns: float = 0.0  # this operator's CPU work, before host speed / noise / GC
    mem: float = 0.0  # execution memory it holds (sort pages, hash map)
    spill: float = 0.0  # bytes of that memory it spilled to disk (Spill (Memory) share)
    spill_ms: float = 0.0  # writing and reading back its spill files
    spill_cpu_ns: float = 0.0  # serializing + compressing what it spilled (CPU, before host speed / noise / GC)
    py_ns: float = 0.0  # a Python node: the worker's time and the transport (wall, before host speed / noise)
    py_ms: float = 0.0  # the same on the task's clock
    py_cost: object = None  # a Python node: its model.workload.PythonCost (the bytes it sends and gets back)


@dataclass
class PythonTimes:
    """A task of a stage with a Python UDF node: its worker and the shape of its pipeline (SQL metrics, logs)."""

    fresh: bool  # a new worker (boot + init), else a reused one (init only)
    boot_ms: float  # creating the worker, before the Python node's iterator exists
    init_ms: float  # the worker reading the task's command, while the task thread waits for the first results
    upstream_ms: float  # the plan below the node (the writer thread's work), wall
    pipeline_ms: float  # every row's work through the stage, wall: upstream + Python + the operators above it
    rows: int  # rows into the node
    buffered_rows: float  # rows the socket buffers hold: how far the writer runs ahead of the worker


@dataclass
class ShuffleSorterTrace:
    """The ShuffleExternalSorter of an UnsafeShuffleWriter: the map output it buffered and what it spilled."""

    records: int
    held: float  # bytes it held at its peak (pages + pointer array), at most the task's execution memory
    spill: float = 0.0  # serialized record bytes it spilled (Spill (Memory))
    spill_ms: float = 0.0  # writing its spill files and reading them back into the output file


@dataclass
class SourceRead:
    """One source of a task, kept for the SQL metrics of its plan node."""

    node: object  # FileSourceScan or the upstream ShuffleExchange
    rows: int
    cpu_ns: float  # decode / deserialize
    io_ms: float  # disk + network read time (before fetch wait)
    batches: int = 0  # columnar batches (scans)
    stats: object = None  # model.shuffle.ReadStats (shuffle sources)
    remote_reqs_ms: int = 0
    fetch_wait_ms: int = 0


@dataclass
class TaskResult:
    metrics: TaskMetrics
    deserialize_ms: int
    run_ms: int
    serialize_ms: int
    scheduler_delay_ms: int
    exec_memory: int  # peak execution memory held (for executor heartbeat snapshots)
    fetching: bool
    output_file: tuple[int, int] | None = None  # (bytes, rows) of the Parquet file a write task produced
    result_rows: int = 0
    trace: list[OpTrace] = field(default_factory=list)
    sources: list[SourceRead] = field(default_factory=list)
    wall_per_cpu_ms: float = 1.0  # wall ms per ms of nominal CPU work (host speed, noise, GC)
    sink_rows: int = 0  # rows the sink consumed
    sink_row_bytes: int = 0  # their UnsafeRow size
    sink_cpu_ns: float = 0.0  # per-row work of the sink while the pipeline runs (serialization, encoding)
    commit_ms: float = 0.0  # task commit of a write task
    spill_op: int | None = None  # index in trace of the operator that spilled
    spill_ms: float = 0.0
    shuffle_sorter: ShuffleSorterTrace | None = None  # an UnsafeShuffleWriter's buffer (> 200 reduce partitions)
    # a dynamic partition write's files: (directory, file counter, bytes, rows), in the order it wrote them
    output_files: tuple = ()
    cached_block: tuple[int, int, int] | None = None  # a cache build task's block: (bytes, rows, batches)
    python: PythonTimes | None = None
    task_bytes: int = 0  # data the serialized task carries (a createDataFrame slice), on top of its usual size
    # its result is above spark.task.maxDirectResultSize: stored in the executor's BlockManager, the driver fetches
    # it (scheduler_delay_ms then ends with the StatusUpdate: the MemoryStore put included, the fetch not)
    indirect: bool = False
    result_put_ms: int = 0  # an indirect result: the MemoryStore put and its block update, part of scheduler_delay_ms
    gc_full_ms: float = 0.0  # the part of jvm_gc_time in full GCs (a heap with no room left: model.g1)
    gc_full_pause_ms: float = 0.0  # one of those full GCs
    page_failures: int = 0  # pages the heap couldn't hold (TaskMemoryManager: "Failed to allocate a page")

    @property
    def duration_ms(self) -> int:
        return self.deserialize_ms + self.run_ms + self.serialize_ms + self.scheduler_delay_ms


def footer_read(f: HdfsFile) -> int:
    """Footer bytes a split of `f` reads: its 8-byte tail (length + magic) and the footer, for files whose
    footer is described; PARQUET_FOOTER_READ for the rest (files of hundreds of MB)."""
    return min(cal.PARQUET_FOOTER_READ, f.footer + 8) if f.footer else cal.PARQUET_FOOTER_READ


def page_size(heap_bytes: int, cores: int, memory_fraction: float = cal.MEMORY_FRACTION) -> int:
    """`spark.buffer.pageSize` default (MemoryManager.defaultPageSizeBytes)."""
    max_exec = (heap_bytes - cal.RESERVED_MEMORY) * memory_fraction
    size = max_exec / cores / 16
    p = 1 << max(0, math.ceil(math.log2(max(1.0, size))))
    return int(min(cal.PAGE_SIZE_MAX, max(cal.PAGE_SIZE_MIN, p)))


def _pages(nbytes: float, page: int) -> int:
    return 0 if nbytes <= 0 else int(math.ceil(nbytes / page) * page)


def _op_memory(op: Op, rows_in: int, rows_out: int, row_bytes: int, page: int) -> float:
    if op.kind == "sort":
        return _pages(rows_in * row_bytes, page) + rows_in * cal.SORT_POINTER_BYTES
    if op.kind in ("partial_agg", "final_agg"):
        groups = rows_out
        cap = 1 << max(6, math.ceil(math.log2(max(1, groups) * 2)))  # BytesToBytesMap capacity, load 0.5
        return _pages(groups * (op.buffer_bytes + cal.HASH_MAP_BYTES_PER_GROUP), page) + cap * 16
    return 0.0


def simulate_task(ctx: StageContext, plan: TaskPlan, env: TaskEnv, rng: random.Random, nprng) -> TaskResult:
    spec = ctx.spec
    ex = env.executor
    host = ex.host
    noise = lognormal(rng, cal.TASK_NOISE_SIGMA)
    io_speed = host.disk_speed  # local disks
    net = host.net_factor  # its NIC (1.0 unless the node is degraded)
    page = page_size(ex.heap_bytes, ex.cores, ex.memory_fraction)
    trace: list[OpTrace] = []

    cpu_ns = 0.0
    io_ms = 0.0
    fetch_wait_ms = 0.0
    task_bytes = 0
    local_cpu = local_py_ns = 0.0
    local_read = None
    m = TaskMetrics()
    fetching = False
    sides: list[tuple[int, int]] = []  # (rows, row_bytes) per source
    sources: list[SourceRead] = []

    # ---------------------------------------------------------------- sources
    read_iter = iter(plan.reads)
    rd = ShuffleReadMetrics()
    for src in spec.sources:
        if isinstance(src, ScanSource):
            part = plan.scan
            assert part is not None
            # Selected column chunks of the row groups this split owns, plus each file's footer.
            nbytes = round(part.data_bytes * src.dataset.read_fraction) + sum(footer_read(pf.file) for pf in part.files)
            rows = part.rows
            m.input = InputMetrics(nbytes, rows)
            remote = env.data_locality != "NODE_LOCAL"  # through a DataNode over the network
            mbps = cal.HDFS_READ_MBPS[env.data_locality] * io_speed * (net if remote else 1.0)
            src_io = nbytes / (mbps * MiB) * 1e3 + len(part.files) * cal.HDFS_READ_OPEN_MS
            src_cpu = nbytes * cal.PARQUET_DECODE_NS_PER_BYTE + rows * cal.SCAN_NS_PER_ROW
            io_ms += src_io
            cpu_ns += src_cpu
            sources.append(SourceRead(src.node, rows, src_cpu, src_io, part.batches()))
            sides.append((rows, src.dataset.row_bytes))
        elif isinstance(src, ShuffleSource):
            name, start, end = next(read_iter)
            st = ctx.exchange_for(name).read(start, end, host.name, ctx.batch_fetch)
            fetching = fetching or st.remote_bytes > 0
            rd.records_read += st.records
            rd.local_bytes_read += st.local_bytes
            rd.remote_bytes_read += st.remote_bytes
            rd.local_blocks_fetched += st.local_blocks
            rd.remote_blocks_fetched += st.remote_blocks
            src_cpu = st.bytes * cal.SHUFFLE_DESERIALIZE_NS_PER_BYTE
            src_io = st.local_bytes / (cal.SHUFFLE_LOCAL_READ_MBPS * io_speed * MiB) * 1e3
            cpu_ns += src_cpu
            io_ms += src_io
            sr = SourceRead(src.node, st.records, src_cpu, src_io, stats=st)
            if st.remote_blocks:
                requests = max(st.remote_hosts, math.ceil(st.remote_blocks / cal.SHUFFLE_BLOCKS_PER_REQUEST))
                transfer = st.remote_bytes / (cal.SHUFFLE_REMOTE_MBPS * net * MiB) * 1e3
                latency = requests * cal.SHUFFLE_REQUEST_LATENCY_MS / 5  # up to 5 requests in flight
                fetch_wait_ms += transfer * (1 - cal.SHUFFLE_FETCH_OVERLAP) + latency
                reqs = round((transfer * 3 + requests * cal.SHUFFLE_REQUEST_LATENCY_MS) * lognormal(rng, 0.2))
                rd.remote_reqs_duration += reqs
                sr.remote_reqs_ms = reqs
            sources.append(sr)
            sides.append((st.records, src.row_bytes))
        elif isinstance(src, CacheSource):
            blk = plan.cached
            # InputMetrics of a cache read: the block's bytes, one record per CachedBatch
            m.input = InputMetrics(blk.bytes, blk.batches)
            src_cpu = blk.rows * src.columns * cal.CACHE_READ_NS_PER_VALUE
            src_io = 0.0
            if not env.cache_local:  # BlockManager.getRemoteValues: fetched from the executor that holds it
                src_cpu += blk.bytes * cal.SHUFFLE_DESERIALIZE_NS_PER_BYTE
                src_io = blk.bytes / (cal.SHUFFLE_REMOTE_MBPS * net * MiB) * 1e3 + cal.CACHE_REMOTE_FETCH_MS
            io_ms += src_io
            cpu_ns += src_cpu
            sources.append(SourceRead(src.node, blk.rows, src_cpu, src_io, blk.batches))
            sides.append((blk.rows, src.row_bytes))
        elif isinstance(src, LocalRowsSource):
            # the slice travels in the task itself (no input metrics); a Python worker re-pickles its rows (the
            # PythonRDD), the task thread unpickles them and converts them to rows while the worker runs ahead
            rows = plan.local_rows
            task_bytes = round(rows * src.pickled_row_bytes)
            local_cpu = rows * cal.LOCAL_ROWS_JVM_NS_PER_ROW
            local_py_ns = rows * cal.PY_RDD_NS_PER_ROW
            cpu_ns += local_cpu
            local_read = SourceRead(src.node, rows, local_cpu, 0.0)
            sources.append(local_read)
            sides.append((rows, src.row_bytes))
    if any(isinstance(s, ShuffleSource) for s in spec.sources):
        m.shuffle_read = rd

    # ---------------------------------------------------------------- operators
    mem_side = 0.0
    side_ix: list[int] = []  # trace entries of the operators below the join (they hold memory together)
    for i, (rows, rb) in enumerate(sides):
        for op in (spec.side_ops[i] if i < len(spec.side_ops) else ()):
            if op.kind == "python":
                raise NotImplementedError("a Python UDF node below a sort-merge join is not modelled")
            out = _apply(op, rows, None, ctx, plan)
            ns = _op_ns(op, rows, env)
            cpu_ns += rows * ns
            mem = _op_memory(op, rows, out, rb, page)
            mem_side += mem
            side_ix.append(len(trace))
            trace.append(OpTrace(op.kind, rows, out, op.node, rows * ns, mem))
            rows, rb = out, op.out_row_bytes or rb
        sides[i] = (rows, rb)
    rows, rb = sides[0]
    mem_after = 0.0
    after_ix: list[int] = []
    py_ops: list[OpTrace] = []
    py_upstream_ns = py_upstream_io = py_gc_ns = py_task_ns = py_buffered = 0.0
    py_rows = 0
    for op in spec.ops:
        if op.kind == "python":
            # the plan below the first Python node runs in its writer thread, ahead of the worker
            if not py_ops:
                py_upstream_ns, py_upstream_io, py_rows = cpu_ns, io_ms, rows
                py_buffered = cal.PY_PIPE_BUFFER_BYTES / max(1.0, op.python.sent_row)
            work = rows * op.ns_per_row
            cpu_ns += work
            py_gc_ns += rows * op.python.gc_ns
            py_task_ns += rows * op.python.task_ns
            t = OpTrace(op.kind, rows, rows, op.node, work, py_ns=rows * op.python.wall_ns, py_cost=op.python)
            trace.append(t)
            py_ops.append(t)
            rb = op.out_row_bytes or rb
            continue
        if op.kind == "smj":
            right_rows = sum(r for r, _ in sides[1:])
            work = (rows + right_rows) * op.ns_per_row
            out = round(rows * op.selectivity)
            if op.fanout != 1.0:
                # every matched streamed row meets `fanout` buffered rows of its key: the rows past the first
                # are iterated and joined once more each (ADR-049)
                matched = out
                out = round(matched * op.fanout * _fanout_weight(ctx, plan))
                work += max(0, out - matched) * cal.SMJ_EXTRA_OUTPUT_NS_PER_ROW
            cpu_ns += work
            trace.append(OpTrace(op.kind, rows + right_rows, out, op.node, work))
            rows, rb = out, op.out_row_bytes or rb
            continue
        out = _apply(op, rows, rb, ctx, plan)
        ns = _op_ns(op, rows, env)
        cpu_ns += rows * ns
        mem = _op_memory(op, rows, out, rb, page)
        mem_after = max(mem_after, mem)
        after_ix.append(len(trace))
        trace.append(OpTrace(op.kind, rows, out, op.node, rows * ns, mem))
        rows, rb = out, op.out_row_bytes or rb
    mem_need = max(mem_side, mem_after)

    # ---------------------------------------------------------------- spill (sort / aggregation over the task's share)
    # Spark's memory manager grants the task its share of the execution pool; the heap may not hold that many
    # pages when user code keeps objects outside the pool (model.memo). Then allocating a page throws
    # OutOfMemoryError after G1's full GCs, TaskMemoryManager.allocatePage catches it ("Failed to allocate a page
    # (... bytes), try again."), keeps the grant as acquired-but-unused and the task spills to make room. The
    # executor's running tasks share what the heap holds alike (each a 1/cores share, whole humongous pages).
    limit, page_failures = env.memory_per_task, 0
    hum = g1.humongous_bytes(page, g1.region_size(ex.heap_bytes))
    room = (ex.heap_bytes - cal.JVM_BASE_HEAP - env.cached_bytes - env.retained_bytes - hum) / ex.cores
    if room < limit:
        if room < hum:
            raise NotImplementedError(
                f"executor {ex.id}: its heap has no room for a {page:,}-byte page per task next to what user code "
                "keeps: SparkOutOfMemoryError (Unable to acquire memory) and the tasks' failures are not modelled")
        limit = int(room // hum) * page
        if mem_need > limit:
            page_failures = max(1, math.ceil(mem_need / limit) - 1)
    exec_mem = mem_need
    spill_op = None
    spill_ms = 0.0
    if mem_need > limit:
        # The sorts below a join fill up together; each operator after the join on its own.
        _spill_group(trace, side_ix, limit)
        for i in after_ix:
            _spill_group(trace, [i], limit)
        spilled = sum(t.spill for t in trace)
        m.memory_bytes_spilled = round(spilled)
        m.disk_bytes_spilled = round(spilled * cal.LZ4_SHUFFLE_RATIO)
        rate = cal.SHUFFLE_DISK_WRITE_MBPS * io_speed * MiB
        for t in trace:  # write the spill files, read them back for the merge
            t.spill_ms = t.spill * cal.LZ4_SHUFFLE_RATIO / rate * 1e3 * 2
            t.spill_cpu_ns = t.spill * cal.SHUFFLE_SERIALIZE_NS_PER_BYTE * 0.6
        spill_ms = sum(t.spill_ms for t in trace)
        spill_op = max(range(len(trace)), key=lambda i: trace[i].spill)
        cpu_ns += sum(t.spill_cpu_ns for t in trace)
        exec_mem = limit
    m.peak_execution_memory = round(exec_mem)

    # ---------------------------------------------------------------- sink
    write_ms = 0.0
    sorter = None
    output_file = None
    output_files: tuple = ()
    cached_block = None
    result_bytes = cal.RESULT_BASE_BYTES + rng.randint(0, cal.RESULT_JITTER_BYTES)
    sink = spec.sink
    sink_rows, sink_rb, sink_cpu, commit_ms = rows, rb, 0.0, 0.0
    if isinstance(sink, ShuffleSink):
        uncompressed = rows * rb
        sink_cpu = uncompressed * cal.SHUFFLE_SERIALIZE_NS_PER_BYTE
        cpu_ns += sink_cpu
        bpr = rb * cal.LZ4_SHUFFLE_RATIO * lognormal(rng, 0.03)
        written, recs = ctx.out_exchange.write(plan.index, rows, bpr, nprng)
        disk_ms = written / (cal.SHUFFLE_DISK_WRITE_MBPS * io_speed * MiB) * 1e3 + cal.SHUFFLE_WRITE_FIXED_MS
        disk_ms *= lognormal(rng, 0.15)
        if not rows:  # [ref] an empty map task commits empty partitions without timing a write (ref01 stage 5)
            disk_ms = 0.0
        write_ms += disk_ms
        m.shuffle_write = ShuffleWriteMetrics(written, round(disk_ms * 1e6), recs)
        r = ctx.output_partitions
        if r > cal.SHUFFLE_BYPASS_MERGE_THRESHOLD and rows:
            sorter = _shuffle_sorter(rows, rb, page, limit, io_speed)
            if sorter.spill and limit < env.memory_per_task:
                page_failures += 1
            if sorter.spill:
                m.memory_bytes_spilled = (m.memory_bytes_spilled or 0) + round(sorter.spill)
                m.disk_bytes_spilled = (m.disk_bytes_spilled or 0) + round(sorter.spill * cal.LZ4_SHUFFLE_RATIO)
                write_ms += sorter.spill_ms
            m.peak_execution_memory += round(sorter.held)  # incPeakExecutionMemory adds every consumer's peak
            exec_mem = max(exec_mem, sorter.held)  # it fills after the operators below it have let go
        result_bytes += r + 48 if r <= 2000 else 160 + r // 64  # Compressed / HighlyCompressedMapStatus
    elif isinstance(sink, WriteSink) and sink.partition_dirs:
        # a dynamic partition writer: one file per partition directory its rows fall in (written one after the
        # other: the rows are sorted by the partition columns), split further at maxRecordsPerFile
        files = ctx.write_files(plan, rows, nprng) if rows else []
        sizes = [round(r * sink.bytes_per_row * lognormal(rng, 0.02)) + (cal.PARQUET_FILE_OVERHEAD_BYTES if i else 0)
                 for i, (_, _, r) in enumerate(files)]
        nbytes = sum(sizes)
        extra = max(0, len(files) - 1)
        sink_cpu = rows * cal.PARQUET_ENCODE_NS_PER_ROW + nbytes * cal.PARQUET_ENCODE_NS_PER_BYTE
        cpu_ns += sink_cpu + extra * cal.PARQUET_WRITER_OPEN_NS
        commit_ms = cal.TASK_COMMIT_MS * lognormal(rng, 0.3)
        write_ms += (nbytes / (cal.HDFS_WRITE_MBPS * io_speed * net * MiB) * 1e3 + extra * cal.HDFS_CREATE_MS
                     + commit_ms)
        m.output = OutputMetrics(nbytes, rows)
        output_files = tuple((d, c, b, r) for (d, c, r), b in zip(files, sizes, strict=True))
        # WriteTaskResult: the commit message (a path per file) + the stats (the partitions it wrote)
        result_bytes += 3_900 + rng.randint(0, 600) + 150 * extra
    elif isinstance(sink, WriteSink):
        nbytes = round(rows * sink.bytes_per_row * lognormal(rng, 0.02)) if rows else 0
        sink_cpu = rows * cal.PARQUET_ENCODE_NS_PER_ROW + nbytes * cal.PARQUET_ENCODE_NS_PER_BYTE
        cpu_ns += sink_cpu
        commit_ms = cal.TASK_COMMIT_MS * lognormal(rng, 0.3)
        write_ms += nbytes / (cal.HDFS_WRITE_MBPS * io_speed * net * MiB) * 1e3 + commit_ms  # 3-replica pipeline
        m.output = OutputMetrics(nbytes, rows)
        output_file = (nbytes, rows) if rows else None
        result_bytes += 3_900 + rng.randint(0, 600)  # WriteTaskResult: commit message + written file stats
    elif isinstance(sink, CacheSink):
        # convertInternalRowToCachedBatch: every value into its column builder, the batches into the MemoryStore
        sink_cpu = rows * sink.columns * cal.CACHE_BUILD_NS_PER_VALUE
        cpu_ns += sink_cpu
        size = round(rows * sink.stats_row_bytes * cal.CACHE_COMPRESSED_SHARE * lognormal(rng, 0.02)) if rows else 0
        cached_block = (size, rows, math.ceil(rows / cal.CACHE_BATCH_ROWS))
    elif isinstance(sink, BroadcastSink):
        result_bytes += rows * rb // 2  # rows collected to the driver (UnsafeRow, compressed)
    elif isinstance(sink, ResultSink) and sink.collect:
        # executeCollect: the rows copied as UnsafeRows into an LZ4 stream; the compressed bytes are the result
        sink_cpu = rows * rb * cal.COLLECT_ENCODE_NS_PER_BYTE
        cpu_ns += sink_cpu
        result_bytes += round(rows * sink.bytes_per_row)
    elif isinstance(sink, ResultSink):
        result_bytes += round(rows * sink.bytes_per_row)

    # ---------------------------------------------------------------- time
    cpu_ms = cpu_ns / 1e6 / host.cpu_speed * noise
    slow_cpu = host.cpu_factor  # a degraded host's CPU also stretches the fixed CPU costs below
    compile_ms = 0.0
    if env.first_on_executor:
        compile_ms = cal.CODEGEN_COMPILE_MS * lognormal(rng, 0.3) / slow_cpu
    elif env.compile_wait_ms > 0:
        compile_ms = env.compile_wait_ms
    alloc_intensity = 1.25 if (fetching or mem_need > 0) else 1.0
    gc_ms = cpu_ms * cal.GC_SHARE_MEDIAN * alloc_intensity * lognormal(rng, cal.GC_SHARE_SIGMA)
    if env.cold_core:
        gc_ms += rng.uniform(*cal.GC_COLD_EXTRA_MS)
    # the heap's occupancy (model.g1): a smaller eden, then full GCs, for every task on the executor alike
    busy_ms = cpu_ms + io_ms + fetch_wait_ms + write_ms + spill_ms
    alloc = ex.cores * cal.GC_ALLOC_BYTES_PER_CPU_MS * host.cpu_speed * (cpu_ms / busy_ms if busy_ms > 0 else 1.0)
    heap = g1.pressure(ex.heap_bytes, env.cached_bytes, env.others_exec + exec_mem, page, host.vcores, alloc,
                       env.retained_bytes, env.retained_objects)
    gc_full_ms = 0.0
    if heap.young_factor != 1.0 or heap.full_share:
        if ex.heap_bytes - heap.live < page:
            raise NotImplementedError(
                f"executor {ex.id}: {heap.live:,.0f} bytes of cached blocks, execution pages and objects user code "
                f"keeps leave its {ex.heap_bytes:,}-byte heap no room for another page: OutOfMemoryError (Java heap "
                "space) and the executor's loss are not modelled")
        gc_ms *= heap.young_factor
        gc_full_ms = (cpu_ms + gc_ms) * heap.full_share / (1.0 - heap.full_share)
        gc_ms += gc_full_ms
    py_ms = boot_ms = init_ms = 0.0
    if py_ops:
        for t in py_ops:
            t.py_ms = t.py_ns / 1e6 / host.cpu_speed * noise
        py_ms = sum(t.py_ms for t in py_ops)
        gc_ms += py_gc_ns / 1e6 * lognormal(rng, 0.3)
        if env.py_worker == "fresh":
            boot_ms = cal.PY_WORKER_BOOT_MS * lognormal(rng, 0.15) / slow_cpu
            init_ms = cal.PY_WORKER_INIT_MS * lognormal(rng, 0.25) / slow_cpu
        else:
            init_ms = cal.PY_WORKER_REUSE_MS * lognormal(rng, 0.3) / slow_cpu
    local_wait_ms = 0.0
    if local_read is not None:
        if env.py_worker == "fresh":
            boot_ms = cal.PY_WORKER_BOOT_MS * lognormal(rng, 0.15) / slow_cpu
            init_ms = cal.PY_WORKER_INIT_MS * lognormal(rng, 0.25) / slow_cpu
        else:
            init_ms = cal.PY_WORKER_REUSE_MS * lognormal(rng, 0.3) / slow_cpu
        # the task thread waits for the worker's batches wherever the worker is slower than its own work
        py_ms = local_py_ns / 1e6 / host.cpu_speed * noise
        local_wait_ms = max(0.0, py_ms - local_cpu / 1e6 / host.cpu_speed * noise)
        local_read.io_ms = local_wait_ms + init_ms  # the codegen stage's pipeline starts once the worker is up
    compute_ms = cpu_ms + compile_ms + gc_ms
    # Remote fetches overlap computation; whatever doesn't fit behind it is exposed as fetch wait.
    if fetch_wait_ms:
        transfer_left = (rd.remote_bytes_read / (cal.SHUFFLE_REMOTE_MBPS * net * MiB) * 1e3) - compute_ms
        fetch_wait_ms = max(fetch_wait_ms, transfer_left) * lognormal(rng, 0.25)
        rd.fetch_wait_time = round(fetch_wait_ms)
    run_ms = compute_ms + io_ms + fetch_wait_ms + write_ms + spill_ms
    if py_ops:
        run_ms += py_ms + boot_ms + init_ms
    if local_read is not None:
        run_ms += local_wait_ms + boot_ms + init_ms

    if env.cold_core:
        deser, share = cal.DESERIALIZE_COLD_JVM_MS, cal.DESERIALIZE_CPU_SHARE["cold"]
    elif env.first_on_executor:
        deser, share = cal.DESERIALIZE_NEW_STAGE_MS, cal.DESERIALIZE_CPU_SHARE["stage"]
    else:
        deser, share = cal.DESERIALIZE_WARM_MS, cal.DESERIALIZE_CPU_SHARE["warm"]
    deser_ms = max(1, round(deser * lognormal(rng, cal.DESERIALIZE_SIGMA) / slow_cpu))
    ser_ms = round(rng.randint(*cal.RESULT_SERIALIZATION_MS) / slow_cpu)
    put_ms = 0
    # (only a collect's results are modelled as indirect so far: a broadcast job's rows above the limit too, a gap)
    indirect = isinstance(sink, ResultSink) and sink.collect and result_bytes > cal.MAX_DIRECT_RESULT_BYTES
    if not indirect and not task_bytes:
        sched_ms = max(2, round(lognormal(rng, cal.SCHEDULER_DELAY_SIGMA, cal.SCHEDULER_DELAY_MEDIAN_MS)
                                + result_bytes / (40 * MiB) * 1e3))
    else:
        if isinstance(sink, ResultSink) and sink.collect:  # serializing the rows' bytes into the result
            ser_ms = round((ser_ms + result_bytes * cal.RESULT_SER_NS_PER_BYTE / 1e6) / slow_cpu)
        if task_bytes:  # the slice: deserialized on the executor, sent with the LaunchTask message
            deser_ms += round(task_bytes * cal.TASK_DESER_NS_PER_BYTE / 1e6 / slow_cpu)
        sched = lognormal(rng, cal.SCHEDULER_DELAY_SIGMA, cal.SCHEDULER_DELAY_MEDIAN_MS)
        sched += task_bytes / (cal.TASK_LAUNCH_MBPS * MiB) * 1e3
        put_ms = 0
        if indirect:  # the MemoryStore put and its block status update come before the StatusUpdate
            put_ms = round(rng.randint(*cal.RESULT_PUT_MS) + result_bytes * cal.RESULT_PUT_NS_PER_BYTE / 1e6)
        else:
            sched += result_bytes / (40 * MiB) * 1e3
        sched_ms = max(2, round(sched)) + put_ms

    run = max(1, round(run_ms))
    m.executor_deserialize_time = deser_ms
    m.executor_deserialize_cpu_time = round(deser_ms * 1e6 * share * lognormal(rng, 0.15))
    m.executor_run_time = run
    if py_ops:  # the writer thread's CPU isn't counted, the task thread's rebuilding of rows is (ADR-060)
        task_cpu_ms = cpu_ms + py_task_ns / 1e6 / host.cpu_speed * noise
        cpu_time_ms = (task_cpu_ms + compile_ms * 0.92 + 0.12 * (io_ms + write_ms)) * lognormal(rng, 0.02)
    else:
        cpu_time_ms = (cpu_ms + compile_ms * 0.92 + 0.12 * (io_ms + write_ms)) * lognormal(rng, 0.02)
    m.executor_cpu_time = round(min(cpu_time_ms, run) * 1e6)
    m.jvm_gc_time = round(gc_ms)
    m.result_serialization_time = ser_ms
    m.result_size = round(result_bytes)
    # wall time per nominal CPU ms (host speed, noise and the GC that CPU work causes)
    nominal_ms = cpu_ns / 1e6
    wall_per_cpu = (cpu_ms + gc_ms) / nominal_ms if nominal_ms > 0 else 1.0
    python = None
    if py_ops:
        python = PythonTimes(env.py_worker == "fresh", boot_ms, init_ms,
                             py_upstream_ns / 1e6 * wall_per_cpu + py_upstream_io,
                             cpu_ms + gc_ms + io_ms + py_ms, py_rows, py_buffered)
    elif local_read is not None:
        python = PythonTimes(env.py_worker == "fresh", boot_ms, init_ms, 0.0, py_ms, local_read.rows, 0.0)
    if fetch_wait_ms and rd.remote_bytes_read:
        for sr in sources:
            if sr.stats is not None and sr.stats.remote_bytes:
                sr.fetch_wait_ms = round(rd.fetch_wait_time * sr.stats.remote_bytes / rd.remote_bytes_read)
    return TaskResult(m, deser_ms, run, ser_ms, sched_ms, round(exec_mem), fetching, output_file,
                      rows, trace, sources, wall_per_cpu, sink_rows, sink_rb, sink_cpu, commit_ms, spill_op, spill_ms,
                      sorter, output_files=output_files, cached_block=cached_block, python=python,
                      task_bytes=task_bytes, indirect=indirect, result_put_ms=put_ms if indirect else 0,
                      gc_full_ms=gc_full_ms, gc_full_pause_ms=heap.full_ms, page_failures=page_failures)


def _op_ns(op, rows: int, env: TaskEnv) -> float:
    """An operator's work per row; a function with a static result cache does its own work only for the arguments
    its JVM's map doesn't hold yet (`model.memo`)."""
    caches = env.memo.get(id(op.node)) if env.memo else None
    if not caches:
        return op.ns_per_row
    return op.ns_per_row + sum(c.ns_per_row(before, rows) - c.lookup_ns for c, before in caches)


def killed_metrics(res: TaskResult, run_elapsed_ms: int) -> TaskMetrics:
    """What a task attempt killed after `run_elapsed_ms` of its run reports (`TaskKilled`'s accumulators).

    `collectAccumulatorsAndResetStatusOnFailure` sets the run time and the GC time; deserialization time, CPU
    time, result size and serialization time are only set on success and stay 0 (ref09). Records read so
    far, the shuffle blocks fetched so far (a fetch runs ahead of the records it delivers), the memory held
    and the spills so far are the finished task's, scaled to how far it got; nothing is written: an
    UnsafeShuffleWriter counts records when it writes its sorted file, a Parquet writer's output metrics
    only when it commits.
    """
    m = res.metrics
    f = min(1.0, max(0.0, run_elapsed_ms / max(1, res.run_ms)))
    g = min(1.0, f + 0.15) if f > 0 else 0.0
    out = TaskMetrics()
    out.executor_run_time = int(run_elapsed_ms)
    out.jvm_gc_time = round(m.jvm_gc_time * f)
    out.peak_execution_memory = round(res.exec_memory * min(1.0, f / 0.7))
    out.memory_bytes_spilled = round(m.memory_bytes_spilled * f)
    out.disk_bytes_spilled = round(m.disk_bytes_spilled * f)
    if m.input is not None:
        out.input = InputMetrics(round(m.input.bytes_read * f), round(m.input.records_read * f))
    if m.shuffle_read is not None:
        r = m.shuffle_read
        out.shuffle_read = ShuffleReadMetrics(
            remote_blocks_fetched=round(r.remote_blocks_fetched * g),
            local_blocks_fetched=round(r.local_blocks_fetched * g),
            fetch_wait_time=round(r.fetch_wait_time * f), remote_bytes_read=round(r.remote_bytes_read * g),
            local_bytes_read=round(r.local_bytes_read * g), records_read=round(r.records_read * f),
            remote_reqs_duration=round(r.remote_reqs_duration * g))
    if m.shuffle_write is not None:
        out.shuffle_write = ShuffleWriteMetrics()
    if m.output is not None:
        out.output = OutputMetrics()
    return out


def _shuffle_sorter(rows: int, row_bytes: int, page: int, available: float, io_speed: float) -> ShuffleSorterTrace:
    """UnsafeShuffleWriter's ShuffleExternalSorter for one map task's output.

    It needs a page for every `page` bytes of serialized records and a pointer array; past the task's execution
    memory it spills, like a sorter alone in its group (ADR-028): it keeps on average half of that memory for
    its last run, which goes into the output file itself, not into a spill. Spill files are LZ4-compressed when
    written and copied into the output file at the end (the fast merge), so a spill costs disk time, not CPU.
    """
    data = rows * (row_bytes + cal.SHUFFLE_RECORD_LENGTH_BYTES)
    need = _pages(data, page) + rows * cal.SHUFFLE_POINTER_BYTES
    if need <= available:
        return ShuffleSorterTrace(rows, need)
    spill = data * (1.0 - 0.5 * available / need)
    rate = cal.SHUFFLE_DISK_WRITE_MBPS * io_speed * MiB
    return ShuffleSorterTrace(rows, available, spill, spill * cal.LZ4_SHUFFLE_RATIO / rate * 1e3 * 2)


def _spill_group(trace: list[OpTrace], ix: list[int], available: float) -> None:
    """Memory consumers that hold memory at the same time, with `available` bytes for the task.

    UnsafeExternalSorter / the aggregation map spill when they can't get another page; TaskMemoryManager
    spills the biggest consumer first. A consumer that spills keeps on average half the task's memory
    for its last, in-memory run, so a single consumer of M > A spills M - A/2.
    """
    remaining = sum(trace[i].mem for i in ix)
    for i in sorted(ix, key=lambda i: -trace[i].mem):
        if remaining <= available:
            break
        x = min(trace[i].mem, remaining - 0.5 * available)
        trace[i].spill = x
        remaining -= x


def _fanout_weight(ctx: StageContext, plan: TaskPlan) -> float:
    """The join output's weight of the reducers [start, end) this task reads, by their share of the rows."""
    w = ctx.fanout_weights
    if w is None:
        return 1.0
    name, start, end = plan.reads[0]
    shares = ctx.exchange_for(name).shares[start:end]
    return float((shares * w[start:end]).sum() / shares.sum()) if shares.sum() > 0 else 1.0


def _apply(op: Op, rows: int, row_bytes, ctx: StageContext, plan: TaskPlan) -> int:
    """Output rows of one operator for this task."""
    if op.kind == "filter" and op.by_partition:
        return _partition_filtered(op, rows, plan)
    if op.kind == "bhj" and op.fanout != 1.0:
        raise NotImplementedError("a broadcast hash join whose build side has several rows per key is not "
                                  "modelled (its probe cost per extra match is unmeasured)")
    if op.kind in ("filter", "bhj"):
        return round(rows * op.selectivity)
    if op.clustered:  # every row of the keys hashed to this task's partitions: each group once, partial or final
        return min(round(op.groups.distinct * _cluster_fraction(ctx, plan)), rows)
    if op.kind == "partial_agg":
        return expected_distinct(_groups_in_task(op, plan), rows)
    if op.kind == "final_agg":
        # The groups hashed to this task's reducers: every one of them shows up in its input.
        name, start, end = plan.reads[0]
        shares = ctx.exchange_for(name).shares
        groups = round(op.groups.distinct * float(shares[start:end].sum()))
        return min(groups, rows)
    return rows


def _cluster_fraction(ctx: StageContext, plan: TaskPlan) -> float:
    """The share of the grouping keys' values in this task's input when it is hash partitioned on them: the share of
    the keys in the reducers it reads (or that its cached partition was built from)."""
    name, start, end = plan.cluster or plan.reads[0]
    return ctx.exchange_for(name).key_fraction(start, end)


def _partition_filtered(op: Op, rows: int, plan: TaskPlan) -> int:
    """A filter directly over the scan whose pass rate depends on the partition each file is stored in: the
    rows of each file of the split times its partition's share, times the uniform selectivity."""
    assert plan.scan is not None and rows == plan.scan.rows, "a per-partition filter must sit on the scan"
    share = dict(op.by_partition)
    kept = 0.0
    for pf in plan.scan.files:
        part = pf.file.path.rsplit("/", 2)[-2]
        if part not in share:
            raise ValueError(f"filter: no partition selectivity for {part} ({pf.file.path})")
        kept += pf.rows * share[part]
    return round(kept * op.selectivity)


def _groups_in_task(op: Op, plan: TaskPlan) -> float:
    """Groups a partial aggregation can meet in this task's input.

    Rows are drawn from all of the key's values, unless the scanned files were written clustered on one of
    the grouping columns (a write after a hash shuffle on it): then the task only holds the keys of the
    files it reads, and all of their rows (`HdfsFile.key_fraction`).
    """
    g = op.groups.distinct
    if plan.scan is None:
        return g
    cols = set(op.groups.name.split(","))
    frac = 0.0
    for pf in plan.scan.files:
        f = pf.file
        if f.clustered_on is None or f.clustered_on not in cols or not f.rows:
            return g
        frac += f.key_fraction * pf.rows / f.rows
    return g * frac
