"""Attributes and expressions, printed exactly as Catalyst's `toString` prints them in plans.

Only what the physical plans of our apps need: column references with expression
ids (`customer_id#1L`), literals, null checks, comparisons, boolean and
arithmetic operators, casts, function calls, aliases and aggregate functions.
Each class's `__str__` follows the Catalyst class of the same name:

    AttributeReference   name#id + "L" for bigint             customer_id#1L
    BinaryOperator       (left op right)                      (dt#7 >= 2026-10-03)
    Not                  NOT child                            NOT (status#5 = RETURNED)
    IsNotNull            isnotnull(child)
    Cast                 cast(child as type)                  cast(quantity#3 as double)
    Alias                child AS name#id
    AggregateExpression  partial_ / merge_ / "" + func        partial_sum(amount#4)

Literals print raw (no quotes): Literal.toString of a UTF8String or a date is
the value itself.

UnsafeRow sizes (for shuffle `data size` and memory) follow
`UnsafeRow.calculateBitSetWidthInBytes` + 8 bytes per field + variable-length
data rounded up to 8 bytes.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass, field

FIXED_TYPES = {"bigint", "int", "double", "float", "smallint", "tinyint", "boolean", "date", "timestamp"}


class Expr:
    dtype: str = "string"
    nullable: bool = True

    def children(self) -> tuple[Expr, ...]:
        return ()

    def refs(self) -> list[Attr]:
        out: list[Attr] = []
        for c in self.children():
            for a in c.refs():
                if a not in out:
                    out.append(a)
        return out

    @property
    def foldable(self) -> bool:
        return bool(self.children()) and all(c.foldable for c in self.children())

    # PySpark-like builders (methods, not ==/!= overloads, so lists and sets of expressions stay sane)
    def eq(self, other) -> BinaryOp:
        return EqualTo(self, lit(other))

    def ne(self, other) -> Not:
        return Not(EqualTo(self, lit(other)))

    def ge(self, other) -> BinaryOp:
        return BinaryOp(self, ">=", lit(other), "boolean", "GreaterThanOrEqual")

    def gt(self, other) -> BinaryOp:
        return BinaryOp(self, ">", lit(other), "boolean", "GreaterThan")

    def le(self, other) -> BinaryOp:
        return BinaryOp(self, "<=", lit(other), "boolean", "LessThanOrEqual")

    def lt(self, other) -> BinaryOp:
        return BinaryOp(self, "<", lit(other), "boolean", "LessThan")

    def __and__(self, other):
        return And(self, other)

    def __mul__(self, other):
        o = lit(other)
        return BinaryOp(self, "*", o, _numeric(self.dtype, o.dtype), "")

    def __add__(self, other):
        o = lit(other)
        return BinaryOp(self, "+", o, _numeric(self.dtype, o.dtype), "")

    def cast(self, dtype: str) -> Cast:
        return Cast(self, dtype)

    def alias(self, name: str) -> Alias:
        return Alias(self, name)


def _numeric(a: str, b: str) -> str:
    order = ["tinyint", "smallint", "int", "bigint", "float", "double"]
    return max(a, b, key=lambda t: order.index(t) if t in order else len(order))


@dataclass(eq=False)
class Attr(Expr):
    """`AttributeReference`. Equality is by expression id, as in Catalyst."""

    name: str
    dtype: str
    expr_id: int = -1
    nullable: bool = True
    avg_bytes: float = 0.0  # strings / binary: average UTF-8 length of a value

    def __str__(self) -> str:
        return f"{self.name}#{self.expr_id}{'L' if self.dtype == 'bigint' else ''}"

    def refs(self) -> list[Attr]:
        return [self]

    def __eq__(self, other) -> bool:
        return isinstance(other, Attr) and other.expr_id == self.expr_id

    def __hash__(self):
        return hash(("attr", self.expr_id))

    def with_nullable(self, nullable: bool) -> Attr:
        return Attr(self.name, self.dtype, self.expr_id, nullable, self.avg_bytes)

    @property
    def foldable(self) -> bool:
        return False


@dataclass(eq=False)
class Lit(Expr):
    value: object
    dtype: str = "string"
    nullable: bool = False

    def __str__(self) -> str:
        if self.value is None:
            return "null"
        if isinstance(self.value, bool):
            return "true" if self.value else "false"
        return str(self.value)

    @property
    def foldable(self) -> bool:
        return True


def lit(v) -> Expr:
    if isinstance(v, Expr):
        return v
    if isinstance(v, bool):
        return Lit(v, "boolean")
    if isinstance(v, int):
        return Lit(v, "int")
    if isinstance(v, float):
        return Lit(v, "double")
    return Lit(v, "string")


@dataclass(eq=False)
class IsNotNull(Expr):
    child: Expr
    dtype: str = "boolean"
    nullable: bool = False

    def children(self):
        return (self.child,)

    def __str__(self) -> str:
        return f"isnotnull({self.child})"


@dataclass(eq=False)
class Not(Expr):
    child: Expr
    dtype: str = "boolean"

    def children(self):
        return (self.child,)

    def __str__(self) -> str:
        return f"NOT {self.child}"


@dataclass(eq=False)
class BinaryOp(Expr):
    left: Expr
    op: str
    right: Expr
    dtype: str = "boolean"
    source_filter: str = ""  # data source Filter class name when the predicate can be pushed down

    def children(self):
        return (self.left, self.right)

    def __str__(self) -> str:
        return f"({self.left} {self.op} {self.right})"


def EqualTo(a: Expr, b: Expr) -> BinaryOp:  # noqa: N802
    return BinaryOp(a, "=", b, "boolean", "EqualTo")


def And(a: Expr, b: Expr) -> BinaryOp:  # noqa: N802
    return BinaryOp(a, "AND", b, "boolean")


@dataclass(eq=False)
class Cast(Expr):
    child: Expr
    dtype: str = "double"

    def children(self):
        return (self.child,)

    def __str__(self) -> str:
        return f"cast({self.child} as {self.dtype})"


@dataclass(eq=False)
class Func(Expr):
    """A scalar function call printed as `name(arg, arg, ...)` (Expression.toString with flatArguments; a Java
    UDF registered by name, a `ScalaUDF` with `udfName`, prints the same way)."""

    name: str
    args: tuple = ()
    dtype: str = "string"
    avg_bytes: float = 0.0  # average size of a string result
    # What the function's implementation holds outside the JVM heap in each task that evaluates it, e.g. a
    # UDF's memory-mapped lookup file (the NodeManager's procfs RSS counts each mapping's touched pages), and
    # the line its library logs on the executor when a task opens it: (logger, message).
    native_bytes: int = 0
    native_log: tuple[str, str] | None = None
    native_scope: str = "task"  # "task": every task holds its own; "executor": one per JVM, kept once opened
    # A `CodegenFallback` expression (e.g. ParseUrl): the Project that evaluates it isn't code-generated, so the
    # whole-stage-codegen pipeline is split around it (CollapseCodegenStages checks `supportCodegen`).
    codegen_fallback: bool = False
    # A UDF that keeps its result for every distinct argument in a static map of the executor JVM
    # (`model.memo.StaticCache`): heap Spark's memory manager doesn't count, held until the executor exits.
    cache: object = None

    def children(self):
        return tuple(a for a in self.args if isinstance(a, Expr))

    def __str__(self) -> str:
        return f"{self.name}({', '.join(str(a) for a in self.args)})"


@dataclass(eq=False)
class Template(Expr):
    """An expression this module has no class for (`CASE WHEN`, `least`, ...), printed from a format string over
    its children (`{0}`, `{1}`, ...) exactly as Catalyst prints it: `CASE WHEN {0} THEN 4 ELSE 1 END`."""

    fmt: str
    args: tuple = ()
    dtype: str = "string"
    avg_bytes: float = 0.0
    nullable: bool = True

    def children(self):
        return tuple(self.args)

    def __str__(self) -> str:
        return self.fmt.format(*self.args)


# PythonEvalType
SQL_BATCHED_UDF, SQL_ARROW_BATCHED_UDF, SQL_SCALAR_PANDAS_UDF = 100, 101, 200


@dataclass(eq=False)
class PythonUDF(Expr):
    """`PythonUDF`: a function of the PySpark script, evaluated by Python workers. Printed with its result id,
    `utm_param(page_url#7, utm_source)#20` (the Python function's `__name__`; a literal argument prints raw).

    `ExtractPythonUDFs` moves it out of the Project into a BatchEvalPython (row UDFs, eval type 100) or an
    ArrowEvalPython (101: `useArrow=True`; 200: pandas UDFs) below it. The rest is for the cost model: the
    function's own time per call in the worker, the share of rows it returns None for, and the average UTF-8
    length of its result over all rows (`avg_bytes`, as for columns)."""

    name: str
    args: tuple = ()
    dtype: str = "string"
    result_id: int = -1
    eval_type: int = SQL_BATCHED_UDF
    avg_bytes: float = 0.0
    py_ns: float = 0.0
    null_share: float = 0.0

    def children(self):
        return tuple(self.args)

    def __str__(self) -> str:
        return f"{self.name}({', '.join(str(a) for a in self.args)})#{self.result_id}"

    @property
    def foldable(self) -> bool:
        return False


@dataclass(eq=False)
class Alias(Expr):
    child: Expr
    name: str
    expr_id: int = -1

    def children(self):
        return (self.child,)

    @property
    def dtype(self) -> str:  # type: ignore[override]
        return self.child.dtype

    def __str__(self) -> str:
        return f"{self.child} AS {self.name}#{self.expr_id}{'L' if self.dtype == 'bigint' else ''}"

    def to_attr(self) -> Attr:
        avg = getattr(self.child, "avg_bytes", 0.0)
        return Attr(self.name, self.dtype, self.expr_id, self.child.nullable, avg)


# --------------------------------------------------------------------------- predicates


def conjuncts(e: Expr | None) -> list[Expr]:
    if e is None:
        return []
    if isinstance(e, BinaryOp) and e.op == "AND":
        return conjuncts(e.left) + conjuncts(e.right)
    return [e]


def and_all(es: list[Expr]) -> Expr | None:
    out = None
    for e in es:
        out = e if out is None else And(out, e)
    return out


def source_filter(e: Expr) -> str | None:
    """`DataSourceStrategy.translateFilter`: the data source Filter pushed to Parquet, or None."""
    if isinstance(e, IsNotNull) and isinstance(e.child, Attr):
        return f"IsNotNull({e.child.name})"
    if isinstance(e, Attr) and e.dtype == "boolean":  # a boolean column used as a predicate
        return f"EqualTo({e.name},true)"
    if isinstance(e, Not):
        inner = source_filter(e.child)
        return f"Not({inner})" if inner else None
    if isinstance(e, BinaryOp) and e.source_filter:
        if isinstance(e.left, Attr) and isinstance(e.right, Lit):
            value = str(e.right)
            if e.right.dtype == "timestamp" and "." not in value:  # java.sql.Timestamp.toString
                value += ".0"
            return f"{e.source_filter}({e.left.name},{value})"
    return None


# --------------------------------------------------------------------------- rewrites


def with_children(e: Expr, children: list[Expr]) -> Expr:
    """A copy of `e` over new children (in `children()` order)."""
    import dataclasses

    if not e.children():
        return e
    if isinstance(e, BinaryOp):
        return dataclasses.replace(e, left=children[0], right=children[1])
    if isinstance(e, (IsNotNull, Not, Cast, Alias)):
        return dataclasses.replace(e, child=children[0])
    if isinstance(e, Func):
        it = iter(children)
        return dataclasses.replace(e, args=tuple(next(it) if isinstance(a, Expr) else a for a in e.args))
    if isinstance(e, (PythonUDF, Template)):
        return dataclasses.replace(e, args=tuple(children))
    raise TypeError(f"no rewrite for {type(e).__name__}")


def substitute(e: Expr, aliases: dict[int, Expr]) -> Expr:
    """Replace attributes by the expressions a Project computes them with (`PushPredicateThroughNonJoin`'s
    `replaceAlias` when a filter moves below a Project; `CollapseProject` when two Projects merge)."""
    if isinstance(e, Attr):
        return aliases.get(e.expr_id, e)
    kids = e.children()
    if not kids:
        return e
    return with_children(e, [substitute(c, aliases) for c in kids])


def _next_day(d: str) -> str:
    import datetime as _dt

    return (_dt.date.fromisoformat(d) + _dt.timedelta(days=1)).isoformat()


def unwrap_date_cast(e: Expr) -> list[Expr]:
    """`UnwrapCastInBinaryComparison.unwrapDateToTimestamp` (Spark 3.5): a comparison of a timestamp column cast
    to date with a date literal becomes a range on the timestamp itself (the casts of the bounds folded to
    literals in the session time zone, UTC here), e.g. `cast(ts as date) = 2026-10-21` →
    `ts >= 2026-10-21 00:00:00`, `ts < 2026-10-22 00:00:00` (checked on 3.5.9: reference/local/)."""
    if not (isinstance(e, BinaryOp) and isinstance(e.left, Cast) and e.left.dtype == "date"
            and e.left.child.dtype == "timestamp" and isinstance(e.right, Lit) and e.right.dtype == "date"
            and e.right.value is not None and e.op in ("=", ">", ">=", "<", "<=")):
        return [e]
    ts, day = e.left.child, str(e.right.value)
    start, end = Lit(f"{day} 00:00:00", "timestamp"), Lit(f"{_next_day(day)} 00:00:00", "timestamp")
    return {"=": [ts.ge(start), ts.lt(end)], ">": [ts.ge(end)], ">=": [ts.ge(start)],
            "<": [ts.lt(start)], "<=": [ts.lt(end)]}[e.op]


def null_intolerant_refs(e: Expr) -> list[Attr]:
    """Attributes a predicate rejects nulls of (InferFiltersFromConstraints adds isnotnull for them)."""
    if isinstance(e, Not):
        return null_intolerant_refs(e.child)
    if isinstance(e, Attr) and e.dtype == "boolean":
        return [e]
    if isinstance(e, BinaryOp) and e.source_filter:  # a comparison; a Cast of a column is null-intolerant too
        out = []
        for side in (e.left, e.right):
            while isinstance(side, Cast):
                side = side.child
            if isinstance(side, Attr):
                out.append(side)
        return out
    return []


_INTEGRAL = {"tinyint", "smallint", "int", "bigint"}


def eval_predicate(e: Expr, bound: dict[int, str | None]) -> bool:
    """Evaluate a partition predicate on one partition's values (`InterpretedPredicate` over the partition
    row in `PartitioningAwareFileIndex.prunePartitions`): attribute id -> the directory's value as written
    (`None`: `__HIVE_DEFAULT_PARTITION__`). SQL's three-valued logic: a null result does not select."""
    return _eval(e, bound) is True


def _eval(e: Expr, b: dict[int, str | None]):
    if isinstance(e, Attr):
        if e.expr_id not in b:
            raise ValueError(f"{e} is not a partition column")
        v = b[e.expr_id]
        return None if v in (None, "__HIVE_DEFAULT_PARTITION__") else _typed(v, e.dtype)
    if isinstance(e, Lit):
        return None if e.value is None else _typed(e.value, e.dtype)
    if isinstance(e, IsNotNull):
        return _eval(e.child, b) is not None
    if isinstance(e, Not):
        v = _eval(e.child, b)
        return None if v is None else not v
    if isinstance(e, Cast):
        v = _eval(e.child, b)
        return None if v is None else _typed(str(v), e.dtype)
    if isinstance(e, BinaryOp):
        left, right = _eval(e.left, b), _eval(e.right, b)
        if e.op == "AND":
            if left is False or right is False:
                return False
            return None if left is None or right is None else True
        if left is None or right is None:
            return None
        ops = {"=": left == right, ">=": left >= right, "<=": left <= right, ">": left > right, "<": left < right}
        if e.op in ops:
            return ops[e.op]
    raise NotImplementedError(f"partition pruning: cannot evaluate {e}")


def _typed(v, dtype: str):
    """Partition values compare as their column type: integers numerically, dates (ISO) and strings as text."""
    return int(v) if dtype in _INTEGRAL else str(v)


# --------------------------------------------------------------------------- aggregates


@dataclass(eq=False)
class AggFunc:
    """An aggregate function: sum / count / max / min / avg, optionally distinct."""

    name: str  # sum | count | max | min | avg
    child: Expr | None  # None: count(1)
    distinct: bool = False

    @property
    def dtype(self) -> str:
        if self.name == "count":
            return "bigint"
        if self.name == "avg":
            return "double"
        if self.name == "sum":
            return "bigint" if self.child is not None and self.child.dtype in ("int", "bigint", "smallint",
                                                                                 "tinyint") else "double"
        return self.child.dtype if self.child is not None else "bigint"

    def arg_str(self) -> str:
        return "1" if self.child is None else str(self.child)

    def __str__(self) -> str:  # AggregateFunction.toString (no distinct, used for result attribute names)
        return f"{self.name}({self.arg_str()})"

    def agg_string(self, mode: str) -> str:
        prefix = {"partial": "partial_", "merge": "merge_", "final": ""}[mode]
        return f"{prefix}{self.name}({'distinct ' if self.distinct else ''}{self.arg_str()})"

    def buffer_names(self) -> list[tuple[str, str]]:
        """aggBufferAttributes (name, type)."""
        if self.name == "avg":
            return [("sum", "double"), ("count", "bigint")]
        if self.name == "count":
            return [("count", "bigint")]
        return [(self.name, self.dtype)]


@dataclass(eq=False)
class AggExpr:
    """`AggregateExpression` with its result attribute (`sum(x)#85`) and its buffer attributes."""

    func: AggFunc
    result_id: int
    buffer: list[Attr] = field(default_factory=list)

    @property
    def result_attr(self) -> Attr:
        return Attr(str(self.func), self.func.dtype, self.result_id, self.func.name != "count")


# --------------------------------------------------------------------------- types and sizes


def catalog_string(attrs: Iterable[Attr]) -> str:
    """`StructType.catalogString` of the read schema."""
    return "struct<" + ",".join(f"{a.name}:{a.dtype}" for a in attrs) + ">"


def unsafe_row_bytes(attrs: Iterable[Attr]) -> int:
    """Average `UnsafeRow.getSizeInBytes` of rows with these columns."""
    attrs = list(attrs)
    n = len(attrs)
    size = 8 * ((n + 63) // 64) + 8 * n
    for a in attrs:
        if a.dtype not in FIXED_TYPES:
            size += math.ceil((a.avg_bytes + 3.5) / 8) * 8 if a.avg_bytes else 8
    return size


_STATS_BYTES = {"bigint": 8, "double": 8, "timestamp": 8, "int": 4, "date": 4, "float": 4, "smallint": 2,
                "tinyint": 1, "boolean": 1}


def cache_stats_bytes(attrs: Iterable[Attr]) -> float:
    """The sizeInBytes a cached row adds to `InMemoryRelation`'s statistics: the `ColumnStats` of each column
    (`LongColumnStats` 8 bytes, `IntColumnStats` 4, `StringColumnStats` 4 + the value's UTF-8 length, ...)."""
    return float(sum(_STATS_BYTES[a.dtype] if a.dtype in _STATS_BYTES else 4 + a.avg_bytes for a in attrs))


def sort_order(a: Attr) -> str:
    return f"{a} ASC NULLS FIRST"


def bracket(items: Iterable) -> str:
    return "[" + ", ".join(str(i) for i in items) + "]"


def field_string(name: str, values: list) -> str:
    """`ExplainUtils.generateFieldString`."""
    if not values:
        return f"{name}: []"
    return f"{name} [{len(values)}]: {bracket(values)}"


class ExprIds:
    """`NamedExpression.newExprId`: one counter per JVM, so ids grow over the whole application."""

    def __init__(self, start: int = 0):
        self._next = start

    def next(self) -> int:
        n = self._next
        self._next += 1
        return n

    def skip(self, n: int) -> None:
        self._next += n

    def attr(self, name: str, dtype: str, avg_bytes: float = 0.0, nullable: bool = True) -> Attr:
        return Attr(name, dtype, self.next(), nullable, avg_bytes)

    def alias(self, child: Expr, name: str) -> Alias:
        return Alias(child, name, self.next())
