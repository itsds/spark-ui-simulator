"""A UDF that keeps its results in a static map of its executor JVM: heap that Spark's memory manager doesn't count.

    static final ConcurrentHashMap<String, CityRecord> CACHE = new ConcurrentHashMap<>();   // no size limit
    public String call(String ip) { return CACHE.computeIfAbsent(ip, this::lookup).city; }

The map belongs to the class, so the executor's task threads share it, and nothing ever removes an entry: it holds
every distinct argument the JVM's tasks have passed to the function so far, until the executor exits. Spark's
unified memory manager knows nothing of it. Execution and storage keep their full pools (`spark.memory.fraction` of
the heap), so the map takes the room that G1 needs for its young generation (`model.g1`). Each entry is a handful
of small objects (the key string and its bytes, the map's node, the record and its strings). They are promoted to
the old generation and stay there, and a full GC has to mark and move every one of them
(`reference/local/gc_pressure.txt`, part C).

How many entries a JVM holds after its tasks have evaluated `n` rows: the argument takes `distinct` values over the
day's rows, with rows per value spread with `freq_cv` (gamma). A value with `c` of the day's `N` rows is among `n`
rows drawn at random with probability `1 - (1 - n/N)^c ≈ 1 - exp(-c n / N)`; over the gamma's values that is
`distinct * (1 - (1 + n cv^2 / distinct)^(-1 / cv^2))` (`N` cancels; `cv = 0`: `distinct * (1 - exp(-n / distinct))`).
The frequent values are in the map after a few tasks; the rare ones keep arriving as long as the JVM reads rows.
"""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True, eq=False)
class StaticCache:
    """A function's result cache, one per executor JVM, never evicted (`max_entries` 0) or bounded."""

    distinct: int  # distinct arguments over the rows the function evaluates in a run
    freq_cv: float  # spread of rows per argument (coefficient of variation of a gamma)
    entry_bytes: int  # heap one entry keeps (key string, map node, value object graph)
    entry_objects: int  # objects one entry keeps (a full GC marks and moves each)
    lookup_ns: float  # the function's work for an argument it hasn't seen (part of its Project's ns_per_row)
    hit_ns: float  # a map lookup of an argument it has seen (hash of the key, get)
    insert_ns: float  # putting a new entry into the map (allocation, node, resize share)
    max_entries: int = 0  # 0: unbounded

    def entries(self, rows: float) -> float:
        """Expected entries after the JVM's tasks evaluated `rows` rows."""
        if rows <= 0:
            return 0.0
        d = float(self.distinct)
        cv2 = self.freq_cv ** 2
        seen = d * (1.0 - math.exp(-rows / d)) if cv2 == 0 else d * (1.0 - (1.0 + rows * cv2 / d) ** (-1.0 / cv2))
        return min(seen, float(self.max_entries)) if self.max_entries else seen

    def heap(self, rows: float) -> tuple[float, float]:
        """(bytes, objects) the map holds after `rows` rows."""
        n = self.entries(rows)
        return n * self.entry_bytes, n * self.entry_objects

    def ns_per_row(self, before: float, rows: float) -> float:
        """The function's average work per row over `rows` rows that follow `before` rows on the same JVM: a lookup
        per row, plus the function's own work and an insert for each argument that is new to the map."""
        if rows <= 0:
            return self.hit_ns + self.lookup_ns + self.insert_ns
        new = (self.entries(before + rows) - self.entries(before)) / rows
        if self.max_entries and self.entries(before + rows) >= self.max_entries:
            raise NotImplementedError("a bounded cache's misses once it is full (LRU over the arguments) are not "
                                      "modelled")
        return self.hit_ns + new * (self.lookup_ns + self.insert_ns)
