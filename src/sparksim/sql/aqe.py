"""`AdaptiveSparkPlanExec` (Spark 3.5.9): how one SQL execution's plan evolves while it runs.

    initial plan ──createQueryStages──► stages whose children are all materialized become query stages
         ▲                              (SQLAdaptiveExecutionUpdate, then their jobs start)
         │ a stage completes
         └── re-plan the query around the finished stages ──► createQueryStages ...
    no exchange left ──► final plan (coalesced reads + codegen for the result stage, isFinalPlan=true)

Ported pieces, each with the node-identity behaviour the event log exposes:

* `createQueryStages`: depth first, left to right; an exchange becomes a stage only when every query
  stage below it is materialized; nodes whose children change are copied (`withNewChildren`).
* `newQueryStage`: `CoalesceShufflePartitions` on the stage's child (an `AQEShuffleRead` over the
  shuffle stages it reads, if coalescing reduces the partition count), then
  `ApplyColumnarRulesAndInsertTransitions` (ColumnarToRow) and `CollapseCodegenStages`
  (WholeStageCodegen + InputAdapter; ids from one counter per query, children first).
* re-planning after each completed stage: the query is planned again around the existing stages,
  so every node outside a stage is new (fresh metric ids, new operator ids in the explain). In
  `ref01-daily-etl-aqe` every re-plan was adopted (the write command's metrics change each time),
  so we always adopt.

`stage_spec()` turns a query stage (or the final plan) into the engine's `StageSpec`: sources, the
operators in pipeline order (each carrying its plan node, for SQL metrics) and the sink.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field, replace

from ..cost import calibration as cal
from ..model.workload import (
    BroadcastHashJoin as BHJOp,
)
from ..model.workload import (
    BroadcastSink,
    CacheSink,
    CacheSource,
    FinalAggregate,
    Op,
    PartialAggregate,
    PythonCost,
    PythonEval,
    ResultSink,
    ScanSource,
    ShuffleSink,
    ShuffleSource,
    StageSpec,
)
from ..model.workload import (
    Filter as FilterOp,
)
from ..model.workload import (
    Project as ProjectOp,
)
from ..model.workload import (
    Sort as SortOp,
)
from ..model.workload import (
    SortMergeJoin as SMJOp,
)
from .dataframe import LCollect, LNode, PlanContext, infer_filters, plan_physical
from .expr import SQL_ARROW_BATCHED_UDF, Attr, Lit, PythonUDF, cache_stats_bytes, unsafe_row_bytes
from .nodes import (
    AdaptiveSparkPlan,
    AQEShuffleRead,
    BroadcastExchange,
    BroadcastHashJoin,
    CachedRelation,
    ColumnarToRow,
    DataWritingCommand,
    EvalPython,
    FileSourceScan,
    Filter,
    HashAggregate,
    InMemoryTableScan,
    InputAdapter,
    Project,
    QueryStage,
    RDDScan,
    ShuffleExchange,
    Sort,
    SortMergeJoin,
    SparkPlan,
    TableCacheQueryStage,
    WholeStageCodegen,
    WriteFiles,
)

# coalesce(shuffle stages read together) -> coalesced (start, end) reducer ranges, or None to keep them
Coalescer = Callable[[list[QueryStage]], list[tuple[int, int]] | None]


def stage_name(stage: QueryStage) -> str:
    return getattr(stage, "name", None) or f"qs{stage.stage_id}"


class _Codegen:
    """`CollapseCodegenStages`: WholeStageCodegen + InputAdapter, ids from one counter per query, children first."""

    ctx: PlanContext
    codegen_counter: int

    def _collapse(self, plan: SparkPlan) -> SparkPlan:
        return self._insert_wsc(plan)

    def _insert_wsc(self, p: SparkPlan) -> SparkPlan:
        if p.codegen:
            inner = self._insert_input_adapter(p)
            self.codegen_counter += 1
            return WholeStageCodegen(inner, self.codegen_counter)
        return p.with_new_children([self._insert_wsc(c) for c in p.children], self.ctx.plan_ids)

    def _insert_input_adapter(self, p: SparkPlan) -> SparkPlan:
        if not p.codegen:
            return InputAdapter([self._insert_wsc(p)])
        if isinstance(p, SortMergeJoin):
            return p.with_new_children([InputAdapter([self._insert_wsc(c)]) for c in p.children], self.ctx.plan_ids)
        return p.with_new_children([self._insert_input_adapter(c) for c in p.children], self.ctx.plan_ids)


class StaticExecution(_Codegen):
    """A query AQE leaves alone (`dataframe.is_static`): the planner's plan with its columnar transitions and
    codegen stages is the executed plan, posted once with the SQLExecutionStart (no AdaptiveSparkPlan, no
    update). One job: the write's, or the collect's."""

    def __init__(self, query: LNode, ctx: PlanContext):
        infer_filters(query)
        self.logical = query
        self.ctx = ctx
        self.codegen_counter = 0
        self.stages: list[QueryStage] = []
        self.root = self._collapse(apply_columnar(plan_physical(query, ctx), ctx))

    def final_spec(self) -> StageSpec:
        return self.collect_spec() if isinstance(self.logical, LCollect) else _write_spec(self.root)

    def collect_spec(self) -> StageSpec:
        """`executeCollect`: the plan's rows, encoded and compressed per task, are the tasks' results."""
        q = self.logical
        assert isinstance(q, LCollect)
        b = _chain(self.root)
        return b.spec("result", ResultSink(q.result_row_bytes, collect=True, node=self.root))


class AdaptiveExecution(_Codegen):
    def __init__(self, query: LNode, ctx: PlanContext, coalescer: Coalescer, name_prefix: str = "",
                 final_stage_shuffle_opt: bool = True):
        self.name_prefix = name_prefix  # makes stage names unique across the app's executions
        infer_filters(query)
        self.logical = query
        self.ctx = ctx
        self.coalescer = coalescer
        # spark.sql.adaptive.applyFinalStageShuffleOptimizations: the CacheManager turns it off for a cached plan
        # (spark.sql.optimizer.canChangeCachedPlanOutputPartitioning=false), so the cached partitions keep the
        # shuffle's partitioning: no coalesced read in its final stage
        self.final_stage_shuffle_opt = final_stage_shuffle_opt
        initial = plan_physical(query, ctx)
        self.root = AdaptiveSparkPlan(initial, initial.output())
        self.stage_counter = 0
        self.codegen_counter = 0
        self.all_materialized = False
        self.stages: list[QueryStage] = []
        self.last_new: list[QueryStage] = []  # the last round's new stages, in plan order (createQueryStages)

    # ------------------------------------------------------------------ the loop's steps

    def create_stages(self) -> list[QueryStage]:
        plan, mat, new = self._create(self.root.current)
        self.root.current = plan
        self.all_materialized = mat
        self.stages.extend(new)
        self.last_new = list(new)
        # SPARK-33933: broadcast stages are materialized first
        return sorted(new, key=lambda s: not s.broadcast)

    def replan(self) -> None:
        """reOptimize: plan the query again; finished and running stages are reused as they are."""
        self.ctx.plan_ids.skip(20, 60)  # optimizer and planner create many intermediate nodes
        self.root.current = plan_physical(self.logical, self.ctx)

    def finalize(self) -> SparkPlan:
        """The result stage: optimizeQueryStage(isFinalStage = true) + postStageCreationRules."""
        plan = self.root.current
        if self.final_stage_shuffle_opt:
            plan = self._optimize_stage(plan)
        plan = apply_columnar(plan, self.ctx)
        plan = self._collapse(plan)
        self.root.current = plan
        self.root.final = True
        return plan

    # ------------------------------------------------------------------ createQueryStages

    def _create(self, p: SparkPlan) -> tuple[SparkPlan, bool, list[QueryStage]]:
        if isinstance(p, InMemoryTableScan):  # always a new stage, never reported as materialized (3.5)
            st = TableCacheQueryStage(self.stage_counter, p)
            st.name = f"{self.name_prefix}qs{st.stage_id}"
            self.stage_counter += 1
            self.ctx.stages[p.key] = st
            return st, False, [st]
        if isinstance(p, (ShuffleExchange, BroadcastExchange)):
            child, mat, new = self._create(p.children[0])
            np_ = p.with_new_children([child], self.ctx.plan_ids)
            if mat:
                st = self._new_stage(np_)
                return st, False, [st]
            return np_, False, new
        if isinstance(p, QueryStage):
            return p, p.materialized, []
        if not p.children:
            return p, True, []
        rs = [self._create(c) for c in p.children]
        return (p.with_new_children([r[0] for r in rs], self.ctx.plan_ids), all(r[1] for r in rs),
                [s for r in rs for s in r[2]])

    def _new_stage(self, e: SparkPlan) -> QueryStage:
        child = self._optimize_stage(e.children[0])
        e2 = e.with_new_children([child], self.ctx.plan_ids)
        e2 = apply_columnar(e2, self.ctx)
        e2 = self._collapse(e2)
        st = QueryStage(self.stage_counter, e2, broadcast=isinstance(e, BroadcastExchange))
        st.name = f"{self.name_prefix}qs{st.stage_id}"
        self.stage_counter += 1
        self.ctx.stages[e.key] = st
        return st

    # ------------------------------------------------------------------ queryStageOptimizerRules

    def _optimize_stage(self, plan: SparkPlan) -> SparkPlan:
        """CoalesceShufflePartitions: one coalesce group (no Union in our plans)."""
        leaves = [n for n in plan.walk() if isinstance(n, QueryStage) and n.shuffle]
        if not leaves:
            return plan
        if any(getattr(s.plan, "origin", "ENSURE_REQUIREMENTS") not in ShuffleExchange.COALESCIBLE for s in leaves):
            return plan  # e.g. repartition(n, cols): the user's number of partitions stays
        ranges = self.coalescer(leaves)
        if ranges is None:
            return plan

        def rewrite(n: SparkPlan) -> SparkPlan:
            if isinstance(n, QueryStage) and n.shuffle:
                return AQEShuffleRead(n, ranges)
            return n.with_new_children([rewrite(c) for c in n.children], self.ctx.plan_ids)

        return rewrite(plan)

    # ------------------------------------------------------------------ engine stage specs

    def stage_spec(self, stage: QueryStage) -> StageSpec:
        ex = stage.plan
        b = _chain(ex.children[0])
        if isinstance(ex, BroadcastExchange):
            sink = BroadcastSink(stage_name(stage), node=ex)
        else:
            sink = ShuffleSink(stage_name(stage), ex.key_space, ex.num_partitions, ex.unique_keys, node=ex)
        stage.engine_stage = stage_name(stage)
        return b.spec(stage_name(stage), sink)

    def cache_spec(self, relation: CachedRelation) -> StageSpec:
        """The job that builds a cache: the cached plan's final stage, its rows stored as CachedBatches."""
        root = self.root.current
        b = _chain(root)
        attrs = relation.attrs
        sink = CacheSink(f"{self.name_prefix}build", round(cache_stats_bytes(attrs), 2), len(attrs), relation)
        return b.spec(f"{self.name_prefix}build", sink)

    def final_spec(self) -> StageSpec:
        return _write_spec(self.root.current)


def _write_spec(root: SparkPlan) -> StageSpec:
    assert isinstance(root, DataWritingCommand), "only write queries are modelled with AQE"
    writes = root.children[0]
    assert isinstance(writes, WriteFiles)
    b = _chain(writes.children[0])
    sink = replace(root.cmd.sink, node=root)
    return b.spec("result", sink)


# --------------------------------------------------------------------------- columnar transitions


def apply_columnar(plan: SparkPlan, ctx: PlanContext) -> SparkPlan:
    """ApplyColumnarRulesAndInsertTransitions: ColumnarToRow under row-based parents of columnar nodes."""

    def visit(n: SparkPlan) -> SparkPlan:
        kids = [visit(c) for c in n.children]
        if not n.columnar:
            kids = [ColumnarToRow([k]) if k.columnar else k for k in kids]
        return n.with_new_children(kids, ctx.plan_ids)

    return visit(plan)


# --------------------------------------------------------------------------- plan -> StageSpec


@dataclass
class _Branch:
    sources: list = field(default_factory=list)
    side_ops: list[list[Op]] = field(default_factory=list)
    ops: list[Op] = field(default_factory=list)
    deps: list[str] = field(default_factory=list)
    joined: bool = False

    def spec(self, name: str, sink) -> StageSpec:
        side = tuple(tuple(s) for s in self.side_ops) if self.joined else ()
        return StageSpec(name, tuple(self.sources), tuple(self.ops), sink, side, tuple(self.deps))


def _pickled(e) -> float:
    """Bytes Pyrolite pickles an argument value into (protocol 2): BINUNICODE 5 + UTF-8 for a string (None: 1),
    BININT 5 for an int or a long in int range, BINFLOAT 9 for a double."""
    if isinstance(e, Lit):
        if e.value is None:
            return 1.0
        return 5.0 + len(str(e.value).encode()) if e.dtype == "string" else {"int": 5.0, "double": 9.0}[e.dtype]
    if e.dtype == "string":
        return 5.0 + e.avg_bytes  # (a column's average length counts a null as 0: close to None's 1 byte)
    return {"int": 5.0, "bigint": 5.0, "double": 9.0, "boolean": 1.0}[e.dtype]


def _arrow_bytes(e) -> float:
    """Bytes per value in an Arrow record batch: a 4-byte offset and the UTF-8 data for a string, the value's width
    otherwise, plus its validity bit."""
    width = 4.0 + (len(str(e.value).encode()) if isinstance(e, Lit) else e.avg_bytes) if e.dtype == "string" \
        else {"int": 4.0, "bigint": 8.0, "double": 8.0, "boolean": 0.125}[e.dtype]
    return width + 0.125


def _result_pickled(u: PythonUDF) -> float:
    """Bytes Python pickles a result into (protocol 5): None 1, a string SHORT_BINUNICODE + its length + MEMOIZE."""
    if u.dtype != "string":
        raise NotImplementedError("Python UDF results other than strings are not modelled")
    if u.null_share >= 1.0:
        return 1.0
    length = u.avg_bytes / (1.0 - u.null_share)
    return u.null_share + (1.0 - u.null_share) * (3.0 + length)


def python_cost(n: EvalPython) -> PythonCost:
    """A Python node's work per row from its UDFs (`cost/calibration.py`): the arguments are the UDFs' distinct
    inputs (`ExtractPythonUDFs`' allInputs: a column several UDFs read is sent once, every literal per row)."""
    inputs: list = []
    for u in n.udfs:
        for a in u.args:
            if not any((a is b) or (isinstance(a, Attr) and a == b)
                       or (isinstance(a, Lit) and isinstance(b, Lit) and (a.value, a.dtype) == (b.value, b.dtype))
                       for b in inputs):
                inputs.append(a)
    calls = sum(u.py_ns for u in n.udfs)
    if not n.arrow:
        sent = (1 if len(inputs) <= 3 else 2) + sum(_pickled(a) for a in inputs)
        results = [_result_pickled(u) for u in n.udfs]
        ret = results[0] if len(results) == 1 else (1 if len(results) <= 3 else 2) + 1 + sum(results)
        wall = cal.PY_ROW_NS + cal.PY_NS_PER_BYTE_SENT * sent + cal.PY_NS_PER_EXTRA_RESULT * (len(n.udfs) - 1) + calls
        return PythonCost(wall, cal.PY_GC_NS_PER_ROW + cal.PY_GC_NS_PER_BYTE * sent, sent, ret, cal.PY_BATCH_ROWS,
                          cal.PY_SENT_BATCH_BYTES, cal.PY_RETURNED_BATCH_BYTES, cal.PY_SENT_END_BYTES, 0, False,
                          _task_ns(sent, len(n.udfs)))
    sent = sum(_arrow_bytes(a) for a in inputs)
    ret = sum(_arrow_bytes(Attr(r.name, r.dtype, r.expr_id, True, r.avg_bytes)) for r in n.results)
    per_call = cal.ARROW_BATCHED_CALL_NS if n.eval_type == SQL_ARROW_BATCHED_UDF else cal.PANDAS_MAP_CALL_NS
    wall = cal.ARROW_ROW_NS + calls + per_call * len(n.udfs)
    return PythonCost(wall, cal.PY_GC_NS_PER_ROW + cal.PY_GC_NS_PER_BYTE * sent, sent, ret, cal.ARROW_BATCH_ROWS,
                      cal.ARROW_BATCH_META_BYTES, cal.ARROW_BATCH_META_BYTES, cal.ARROW_STREAM_BYTES,
                      cal.ARROW_STREAM_BYTES, True, _task_ns(sent, len(n.udfs)))


def _task_ns(sent: float, results: int) -> float:
    return cal.PY_TASK_NS_PER_BYTE_SENT * sent + cal.PY_RESULT_CPU_NS * (results - 1)


def _op(n: SparkPlan) -> Op:
    out_bytes = unsafe_row_bytes(n.output())
    if isinstance(n, EvalPython):
        return replace(PythonEval(python_cost(n), out_bytes), node=n)
    ns = getattr(n, "ns_per_row", None)
    kw = {"ns": ns} if ns is not None else {}
    if isinstance(n, Filter):
        op = FilterOp(n.selectivity, by_partition=n.partition_selectivity, **kw)
    elif isinstance(n, Project):
        op = ProjectOp(out_bytes, **kw)
    elif isinstance(n, BroadcastHashJoin):
        op = BHJOp(out_bytes, n.match, **kw)
    elif isinstance(n, SortMergeJoin):
        op = SMJOp(out_bytes, n.match, fanout=n.fanout, fanout_keys=n.fanout_keys, **kw)
    elif isinstance(n, Sort):
        op = SortOp(**kw)
    elif isinstance(n, HashAggregate):
        mk = FinalAggregate if n.final else PartialAggregate
        op = mk(n.groups, out_row_bytes=out_bytes, buffer_bytes=n.buffer_bytes, **kw)
        if n.clustered:
            op = replace(op, clustered=True)
    else:
        raise TypeError(f"no cost model for {n.node_name}")
    return replace(op, node=n)


def _chain(n: SparkPlan) -> _Branch:
    if isinstance(n, (WholeStageCodegen, InputAdapter, ColumnarToRow)):
        return _chain(n.children[0])
    if isinstance(n, FileSourceScan):
        return _Branch([ScanSource(n.dataset, node=n)], [[]])
    if isinstance(n, RDDScan):
        return _Branch([n.source], [[]])
    if isinstance(n, AQEShuffleRead):
        st = n.children[0]
        return _Branch([ShuffleSource(stage_name(st), unsafe_row_bytes(st.output()), node=st.plan, read=n)], [[]])
    if isinstance(n, TableCacheQueryStage):
        scan = n.plan
        return _Branch([CacheSource(scan.relation, unsafe_row_bytes(scan.output()), len(scan.output()), node=scan)],
                       [[]])
    if isinstance(n, QueryStage):
        assert not n.broadcast
        return _Branch([ShuffleSource(stage_name(n), unsafe_row_bytes(n.output()), node=n.plan)], [[]])
    if isinstance(n, SortMergeJoin):
        left, right = _chain(n.children[0]), _chain(n.children[1])
        return _Branch(left.sources + right.sources, [left.ops, right.ops], [_op(n)], left.deps + right.deps, True)
    if isinstance(n, BroadcastHashJoin):
        b = _chain(n.children[0])
        build = n.children[1]
        while isinstance(build, InputAdapter):
            build = build.children[0]
        assert isinstance(build, QueryStage) and build.broadcast
        b.deps.append(stage_name(build))
        b.ops.append(_op(n))
        return b
    if isinstance(n, (Filter, Project, HashAggregate, Sort, EvalPython)):
        b = _chain(n.children[0])
        b.ops.append(_op(n))
        return b
    raise TypeError(f"unexpected node in a query stage: {n.node_name}")
