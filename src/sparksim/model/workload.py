"""What a stage computes: its input, the operators it runs, and where its output goes.

A stage is a pipeline of physical operators between two shuffle boundaries,
as Spark's DAGScheduler cuts it. Apps no longer write these by hand: `sql.aqe`
derives one `StageSpec` per AQE query stage from the physical plan, and each
operator, source and sink carries its plan node (`node`) so tasks can report
the node's SQL metrics.

    source(s) ──► [side operators] ──► [join] ──► operators ──► sink

* sources: a Parquet scan of a table's files, or the read side of one or more
  shuffle exchanges (two for a sort-merge join);
* operators: per-row CPU cost, selectivity, row width, and the memory they hold
  (sort buffers, hash-aggregation maps);
* sink: a shuffle write (hash partitioning on a key), a Parquet write, a
  broadcast, or a result sent to the driver.

Rows and bytes flow through the operators task by task (`cost.model`), so the
numbers in the UI follow from the data: a partial aggregation's output is the
number of distinct groups the task saw, a join's output is its matched rows,
a shuffle's partition sizes come from the key distribution.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

from ..cost import calibration as cal

# --------------------------------------------------------------------------- keys


@dataclass(frozen=True)
class HotKey:
    """One key value that holds a fixed share of the rows (a sentinel like `customer_id = -1`, a bot)."""

    value: tuple  # one value per key column, e.g. (-1,) or ("2026-11-03", -1)
    share: float  # share of the shuffled rows that carry this key


@dataclass(frozen=True)
class KeySpace:
    """The values of a key column that data is hash-partitioned or grouped on.

    `distinct`: distinct key values in the data being shuffled.
    `freq_cv`: coefficient of variation of rows per key (0 = every key has the
    same number of rows). It widens the spread of hash-partition sizes:
    relative std ≈ sqrt(R / distinct * (1 + cv²)).

    Skewed keys (fault injection, `sparksim.scenario.faults`):

    * `hot`: explicit heavy hitters. Each lands in the partition Spark's
      `pmod(Murmur3Hash(key, 42), n)` gives its value (`dtypes` are the key
      columns' SQL types), with its share of the rows.
    * `zipf`: rows per key follow a Zipf law with this exponent over the other
      keys (replaces `freq_cv`): the top ranks are placed one by one, the tail's
      spread follows from the law's second moment.

    The build side of a join (a dimension table) is normally unique on the key
    (`rows_per_key` 1: partition sizes follow the key counts). A dimension that
    keeps several rows per key (versions of a customer, fault `duplicate_keys`)
    has `rows_per_key` > 1 on average over its keys, `freq_cv` their spread, and
    `rows_per_match`: the rows per key the other side's rows meet, weighted by
    how often that side carries each key (customers active every day have more
    versions than the average customer). An inner join's output is then
    `rows_per_match` rows per matched row of the other side.
    """

    name: str
    distinct: int
    freq_cv: float = 1.0
    dtypes: tuple[str, ...] = ("bigint",)
    hot: tuple[HotKey, ...] = ()
    zipf: float = 0.0
    rows_per_key: float = 1.0
    rows_per_match: float = 1.0

    @property
    def unique(self) -> bool:
        return self.rows_per_key == 1.0 and self.rows_per_match == 1.0

    @property
    def skewed(self) -> bool:
        return bool(self.hot) or self.zipf > 0

    @property
    def hot_share(self) -> float:
        return sum(h.share for h in self.hot)


def expected_distinct(groups: int, rows: int) -> int:
    """Distinct groups among `rows` rows drawn uniformly from `groups` groups: G (1 - e^(-n/G))."""
    if groups <= 0 or rows <= 0:
        return 0
    return min(rows, round(groups * -math.expm1(-rows / groups)))


# --------------------------------------------------------------------------- operators


@dataclass(frozen=True)
class Op:
    """One physical operator inside a stage.

    kind: filter | project | bhj (broadcast hash join probe) | partial_agg | final_agg | sort | smj | python
    """

    kind: str
    ns_per_row: float
    selectivity: float = 1.0  # filter / bhj: output rows per input row; joins: share of streamed rows that match
    # joins: output rows per matched streamed row (rows per key of a build side that isn't unique on the key),
    # and the build side's key distribution they come from (the spread between reduce partitions)
    fanout: float = 1.0
    fanout_keys: KeySpace | None = None
    # filter over a scan: the share of each partition's rows it keeps on top of `selectivity`
    # (partition directory `dt=2026-10-21` -> share), when that depends on where a row is stored
    by_partition: tuple[tuple[str, float], ...] = ()
    out_row_bytes: int | None = None  # UnsafeRow bytes per output row (None: unchanged)
    groups: KeySpace | None = None  # aggregations: the grouping keys
    buffer_bytes: int = 0  # aggregation buffer bytes per group
    # aggregations without an exchange below (the input is hash partitioned on some of the keys): a task holds
    # every row of the keys hashed to its partitions
    clustered: bool = False
    node: object = field(default=None, compare=False)  # the physical plan node (SQL metrics)
    python: PythonCost | None = None  # kind "python": the Python UDF node's work


@dataclass(frozen=True)
class PythonCost:
    """What a BatchEvalPython / ArrowEvalPython node does per input row besides the task thread's CPU
    (`Op.ns_per_row`): the Python worker's time and the transport (wall time, not Executor CPU Time), the GC it
    causes, and the bytes it sends to and gets back from the worker, framed in batches (`cost/calibration.py`,
    ADR-060)."""

    wall_ns: float
    gc_ns: float
    sent_row: float
    returned_row: float
    batch_rows: int
    sent_batch: float
    returned_batch: float
    sent_stream: int  # once per task (row UDFs: END_OF_DATA_SECTION, which an empty task sends too)
    returned_stream: int
    arrow: bool
    task_ns: float = 0.0  # of wall_ns: the task thread's CPU (rebuilding rows from the results)

    def sent(self, rows: int) -> int:
        if not rows:
            return 0 if self.arrow else self.sent_stream
        return round(self.sent_stream + math.ceil(rows / self.batch_rows) * self.sent_batch + rows * self.sent_row)

    def returned(self, rows: int) -> int:
        if not rows:
            return 0
        return round(self.returned_stream + math.ceil(rows / self.batch_rows) * self.returned_batch
                     + rows * self.returned_row)


def Filter(selectivity: float, ns: float = cal.FILTER_PROJECT_NS_PER_ROW,  # noqa: N802
           by_partition: dict[str, float] | None = None) -> Op:
    return Op("filter", ns, selectivity=selectivity, by_partition=tuple(sorted((by_partition or {}).items())))


def Project(out_row_bytes: int, ns: float = cal.FILTER_PROJECT_NS_PER_ROW) -> Op:  # noqa: N802
    return Op("project", ns, out_row_bytes=out_row_bytes)


def PythonEval(cost: PythonCost, out_row_bytes: int) -> Op:  # noqa: N802
    """Its time is all in `cost.wall_ns` (the task thread's share of it is `cost.task_ns`), none in ns_per_row."""
    return Op("python", 0.0, out_row_bytes=out_row_bytes, python=cost)


def BroadcastHashJoin(out_row_bytes: int, match: float = 1.0, ns: float = cal.BROADCAST_PROBE_NS_PER_ROW) -> Op:  # noqa: N802
    return Op("bhj", ns, selectivity=match, out_row_bytes=out_row_bytes)


def PartialAggregate(groups: KeySpace, out_row_bytes: int, buffer_bytes: int,  # noqa: N802
                     ns: float = cal.HASH_AGG_NS_PER_ROW) -> Op:
    return Op("partial_agg", ns, out_row_bytes=out_row_bytes, groups=groups, buffer_bytes=buffer_bytes)


def FinalAggregate(groups: KeySpace, out_row_bytes: int, buffer_bytes: int,  # noqa: N802
                   ns: float = cal.HASH_AGG_NS_PER_ROW) -> Op:
    return Op("final_agg", ns, out_row_bytes=out_row_bytes, groups=groups, buffer_bytes=buffer_bytes)


def Sort(ns: float = cal.SORT_NS_PER_ROW) -> Op:  # noqa: N802
    return Op("sort", ns)


def SortMergeJoin(out_row_bytes: int, match: float = 1.0, ns: float = cal.SMJ_NS_PER_ROW,  # noqa: N802
                  fanout: float = 1.0, fanout_keys: KeySpace | None = None) -> Op:
    """Inner join of a fact side (first source, streamed) with a dimension side (buffered per key): `match` of
    the streamed rows find their key, each meets `fanout` rows of it (1: the dimension is unique on the key)."""
    return Op("smj", ns, selectivity=match, out_row_bytes=out_row_bytes, fanout=fanout, fanout_keys=fanout_keys)


# --------------------------------------------------------------------------- sources and sinks


@dataclass(frozen=True)
class Dataset:
    """A directory of Parquet files on HDFS (one table partition, or a whole unpartitioned table)."""

    path: str  # hdfs://nn/warehouse/web.db/events/dt=2026-11-02
    read_fraction: float  # share of file bytes the scan's selected columns occupy (column pruning)
    row_bytes: int  # UnsafeRow bytes of the selected columns, per row


@dataclass(frozen=True)
class ScanSource:
    dataset: Dataset
    node: object = field(default=None, compare=False)  # FileSourceScan


@dataclass(frozen=True)
class ShuffleSource:
    exchange: str  # name of the Exchange whose output this stage reads
    row_bytes: int  # UnsafeRow bytes per shuffled row
    node: object = field(default=None, compare=False)  # the upstream ShuffleExchange (read metrics)
    read: object = field(default=None, compare=False)  # AQEShuffleRead over it, if any


@dataclass(frozen=True)
class CacheSource:
    """`InMemoryTableScan` over a built cache: one task per cached partition, preferably on the executor whose
    MemoryStore holds it (PROCESS_LOCAL)."""

    relation: object  # sql.nodes.CachedRelation
    row_bytes: int  # UnsafeRow bytes of the columns it reads
    columns: int  # the columns it reads (decoded from each batch)
    node: object = field(default=None, compare=False)  # InMemoryTableScan


@dataclass(frozen=True)
class LocalRowsSource:
    """Rows the driver program handed to `spark.createDataFrame` without Arrow (`_createFromLocal`): pickled on the
    driver in batches of 1,024 rows (`BatchedSerializer`), read into a ParallelCollectionRDD whose partitions are
    slices of those batches (`defaultParallelism` of them). Each task carries its slice in its serialized form,
    and a Python worker re-pickles its rows (the PythonRDD of `_to_java_object_rdd`) before the JVM unpickles
    them (Pyrolite) and converts them to rows (`applySchemaToPythonRDD`)."""

    name: str  # the DataFrame it was created from (`SparkSession.collected`)
    rows: int
    pickled_row_bytes: float  # bytes per row in the pickled batches
    row_bytes: int  # UnsafeRow bytes per row once converted
    node: object = field(default=None, compare=False)  # sql.nodes.RDDScan

    def slices(self, num_slices: int) -> list[int]:
        """Rows per slice: `ParallelCollectionRDD.slice` of the list of batches (the last batch may be short)."""
        batch = cal.PICKLE_BATCH_ROWS
        batches = -(-self.rows // batch)
        out = []
        for i in range(num_slices):
            a, b = i * batches // num_slices, (i + 1) * batches // num_slices
            out.append(max(0, min(b * batch, self.rows) - a * batch))
        return out


Source = ScanSource | ShuffleSource | CacheSource | LocalRowsSource


@dataclass(frozen=True)
class ShuffleSink:
    """`Exchange hashpartitioning(key, num_partitions)`.

    `unique_keys`: the shuffled rows have one row per key (a dimension table), so
    partition sizes follow the key counts, not the row counts per key. Partial
    aggregation output is detected automatically.
    """

    exchange: str
    key: KeySpace
    num_partitions: int
    unique_keys: bool = False
    node: object = field(default=None, compare=False)  # ShuffleExchange


@dataclass(frozen=True)
class WriteSink:
    """`df.write.partitionBy(...).parquet(path)`: one file per task per partition value.

    `path` is the directory of the first partition column's value (the run's `dt=` directory). A second partition
    column (`partitionBy("dt", "country")`) adds `partition_dirs`: its directories under `path`, the key of each
    (the values of `partition_key`, the partition columns) and its share of the rows. A write task then writes one
    file per directory its rows fall in (`FileFormatDataWriter`'s dynamic partition writer)."""

    path: str  # target table directory (the partition directory the job writes)
    bytes_per_row: float  # Parquet (snappy) bytes per output row
    file_prefix: str = "part"
    # Compressed row-group size: parquet.block.size (128 MiB of buffered rows) after encoding + snappy.
    row_group_bytes: int = 48 * 1024 * 1024
    node: object = field(default=None, compare=False)  # DataWritingCommand
    partition_dirs: tuple[tuple[str, tuple, float], ...] = ()  # (directory, partition values, share of the rows)
    partition_key: tuple[str, ...] = ()


@dataclass(frozen=True)
class BroadcastSink:
    name: str
    node: object = field(default=None, compare=False)  # BroadcastExchange


@dataclass(frozen=True)
class ResultSink:
    """Rows returned to the driver. `collect`: a Dataset action's `executeCollect` (each task's rows, encoded as
    UnsafeRows and compressed, are its result: above `spark.task.maxDirectResultSize` the driver fetches it from
    the executor's BlockManager)."""

    bytes_per_row: float = 0.0
    collect: bool = False
    node: object = field(default=None, compare=False)  # the plan's root


@dataclass(frozen=True)
class CacheSink:
    """The job that builds a cache (`submitJob` over the cached RDD): each task stores its partition's rows as
    CachedBatches in its executor's MemoryStore."""

    name: str
    stats_row_bytes: float  # sizeInBytes estimate per row (ColumnStats of every cached column)
    columns: int
    relation: object = field(default=None, compare=False)  # sql.nodes.CachedRelation


Sink = ShuffleSink | WriteSink | BroadcastSink | ResultSink | CacheSink


@dataclass(frozen=True)
class StageSpec:
    """One stage of a query plan. `side_ops[i]` run on source i before the join."""

    name: str  # identifier inside the query (e.g. "events_exchange")
    sources: tuple[Source, ...]
    ops: tuple[Op, ...] = ()
    sink: Sink = field(default_factory=ResultSink)
    side_ops: tuple[tuple[Op, ...], ...] = ()
    depends_on: tuple[str, ...] = ()  # broadcast stages this stage's operators need first

    @property
    def is_result(self) -> bool:
        return isinstance(self.sink, (WriteSink, ResultSink, CacheSink))

    @property
    def is_broadcast(self) -> bool:
        return isinstance(self.sink, BroadcastSink)

    @property
    def shuffle_inputs(self) -> list[str]:
        return [s.exchange for s in self.sources if isinstance(s, ShuffleSource)]

    @property
    def python(self) -> bool:
        """Its operators include a Python UDF node, or it reads rows a Python driver handed over (its tasks run
        Python workers)."""
        return any(op.kind == "python" for op in self.ops) or any(isinstance(s, LocalRowsSource)
                                                                    for s in self.sources)

    @property
    def parent_exchanges(self) -> list[str]:
        """The shuffles of its RDD lineage (the DAGScheduler's parent stages): the ones it reads, and below a
        cache it reads, the ones the cache was built from (skipped: the blocks are cached)."""
        out = []
        for s in self.sources:
            if isinstance(s, ShuffleSource):
                out.append(s.exchange)
            elif isinstance(s, CacheSource):
                out.extend(s.relation.parents)
        return out

