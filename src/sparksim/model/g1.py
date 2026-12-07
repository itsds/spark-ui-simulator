"""G1 on an executor heap: the share of the time its JVM spends in stop-the-world pauses, from what the old
generation holds (JDK 17's default collector; Spark 3.5 sets no GC flags of its own).

Spark keeps its big data off the young generation: execution memory is pages of `long[]` (64 MiB at most,
`spark.buffer.pageSize`) that G1 allocates as humongous objects straight into old regions, and a cached
DataFrame is CachedBatches of byte arrays in the MemoryStore. What the tasks allocate per row (UnsafeRows,
strings, Parquet column batches) dies young, so young pauses copy a few MiB of survivors and cost about the
same whatever the heap holds. That is why GC stays at a few per cent while the cache and the pages grow, and
then falls off a cliff (`reference/local/gc_pressure.txt`, sweep B):

    free = heap - old generation (JVM base + cached blocks + execution pages, whole regions)
                - G1's uncollected waste (G1HeapWastePercent: 5 % of the heap)

* while `free` leaves room for the young generation G1 would like (`EDEN_USUAL_FRACTION` of the heap; it sizes
  eden adaptively, 12-24 % measured), nothing changes;
* below that eden shrinks toward its floor (G1NewSizePercent: 5 %) after keeping G1ReservePercent (10 %) free:
  more young pauses, each cheaper (shorter evacuation): the young GC time grows with sqrt(usual / eden);
* once `free` is under that floor, young collections find no to-space ("To-space exhausted", "G1 Preventive
  Collection") and an allocation fails now and then: G1 compacts the whole heap ("Pause Full (G1 Compaction
  Pause)", usually twice in a row). Young collections with a tiny eden still free most of what the tasks allocate;
  what refills the free heap is what they promote early and the pages tasks allocate (`G1_CLIFF_FILL_FRACTION` of
  their allocation), so a failure comes every `(heap - live) / fill`. A full GC costs the live heap's compaction:
  Spark's own data is few large arrays, a heap of small objects (user code's maps, `model.memo`) also costs its
  marking and moving per object (`G1_FULL_GC_MS_PER_M_OBJECTS_THREAD`, ~30 times more per GiB). Part C measured
  this regime (small objects compact well); sweep B's cached CachedBatch buffers, humongous on its 1 MiB regions,
  pinned the regions and made almost every page allocation fail (short full GCs every ~0.3 s). That regime is not
  modelled: on a 16g executor (8 MiB regions) a column buffer would need 4 MiB to be humongous.

The JVM-wide pause share applies to every task running on the executor: a task's JVM GC Time is the sum of the
executor's young, mixed and full pauses inside its window (Remark and Cleanup pauses are not counted: neither
GarbageCollectorMXBean counts them), so tasks side by side see the same share.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from ..cost import calibration as cal

MiB = 1024 * 1024
GiB = 1024 * MiB


def region_size(heap: int) -> int:
    """`HeapRegion::setup_heap_region_size` (JDK 17): heap / 2048, within [1 MiB, 32 MiB], rounded up to a power
    of 2 (2g: 1 MiB, 3g: 2 MiB, 16g: 8 MiB, 24g: 16 MiB, as the executors' `gc,init` lines print)."""
    r = min(32 * MiB, max(MiB, heap // 2048))
    return 1 << math.ceil(math.log2(r))


def parallel_gc_threads(cpus: int) -> int:
    """`ParallelGCThreads` ergonomics: every CPU up to 8, then 5/8 of the rest (the JVM sees the host's CPUs,
    not the container's vcores)."""
    return cpus if cpus <= 8 else 8 + (cpus - 8) * 5 // 8


def humongous_bytes(size: int, region: int) -> int:
    """Heap an array of `size` bytes takes: from half a region on, a humongous object in whole regions (the
    array's 16-byte header included: a 64 MiB page takes nine 8 MiB regions)."""
    if size < region // 2:
        return size
    return -(-(size + 16) // region) * region


@dataclass(frozen=True)
class Pressure:
    """What the heap's occupancy does to the JVM's pauses."""

    free: float  # bytes of heap left after the old generation and G1's waste
    eden: float  # the young generation G1 can use
    young_factor: float  # young GC time against the usual (1.0: nothing changes)
    full_share: float  # share of the wall time in full GCs (0.0 outside the cliff)
    full_ms: float  # one full GC
    interval_ms: float  # between allocation failures (each `G1_FULL_GCS_PER_FAILURE` full GCs), outside them
    live: float  # the old generation's live bytes (base + cache + pages)


def pressure(heap: int, cached: float, exec_bytes: float, page: int, cpus: int,
             alloc_bytes_per_ms: float, retained: float = 0.0, retained_objects: float = 0.0) -> Pressure:
    """The executor JVM's state with `cached` bytes in its MemoryStore and `exec_bytes` of execution memory held
    in pages of `page` bytes, while its running tasks allocate `alloc_bytes_per_ms` (wall). `retained` bytes in
    `retained_objects` small objects are what user code keeps alive outside Spark's memory manager (a UDF's static
    map, `model.memo`): a full GC also marks and moves each of those objects."""
    region = region_size(heap)
    pages = exec_bytes / page if page else 0.0
    live = cal.JVM_BASE_HEAP + cached + pages * humongous_bytes(page, region) + retained
    free = heap - live - heap * cal.G1_HEAP_WASTE_FRACTION
    usual = heap * cal.G1_EDEN_USUAL_FRACTION
    floor = heap * cal.G1_EDEN_MIN_FRACTION
    eden = max(floor, min(usual, free - heap * cal.G1_RESERVE_FRACTION))
    young = 1.0 if eden >= usual else math.sqrt(usual / eden)
    full_share = full_ms = interval_ms = 0.0
    if free < floor:
        threads = min(parallel_gc_threads(cpus), cal.G1_FULL_GC_EFFECTIVE_THREADS)
        full_ms = (live / GiB * cal.G1_FULL_GC_MS_PER_GIB_THREAD
                   + retained_objects / 1e6 * cal.G1_FULL_GC_MS_PER_M_OBJECTS_THREAD) / threads
        interval_ms = max(heap - live, page) / max(alloc_bytes_per_ms * cal.G1_CLIFF_FILL_FRACTION, 1.0)
        pauses = full_ms * cal.G1_FULL_GCS_PER_FAILURE
        full_share = pauses / (pauses + interval_ms)
    return Pressure(free=free, eden=eden, young_factor=young, full_share=full_share, full_ms=full_ms,
                    interval_ms=interval_ms, live=live)
