"""An executor JVM's G1 log in its container's stdout, when its java options ask for one (`-verbose:gc`).

JDK 17's `-verbose:gc` is `-Xlog:gc`: the `gc` tag at info level, to stdout, decorated with the JVM's uptime,
level and tags. One line per young, mixed or full pause (heap before -> after (committed), the pause), the
concurrent mark cycles with their Remark and Cleanup pauses, and "To-space exhausted" before an evacuation that
found no room (`reference/local/gc_pressure.txt`, the `[gc]` lines of the executors' `-Xlog:gc*` logs):

    [0.006s][info][gc] Using G1
    [41.177s][info][gc] GC(12) Pause Young (Normal) (G1 Evacuation Pause) 3911M->1404M(5120M) 21.307ms
    [52.811s][info][gc] GC(18) Pause Young (Concurrent Start) (G1 Humongous Allocation) 9113M->8391M(16384M) 24.002ms
    [52.811s][info][gc] GC(19) Concurrent Mark Cycle
    [53.120s][info][gc] GC(19) Pause Remark 9050M->9050M(16384M) 17.556ms
    [53.169s][info][gc] GC(19) Pause Cleanup 9071M->9071M(16384M) 0.451ms
    [53.170s][info][gc] GC(19) Concurrent Mark Cycle 358.906ms
    [301.512s][info][gc] GC(803) To-space exhausted
    [301.512s][info][gc] GC(803) Pause Young (Normal) (G1 Preventive Collection) 16301M->16322M(16384M) 41.020ms
    [301.733s][info][gc] GC(804) Pause Full (G1 Compaction Pause) 16354M->15015M(16384M) 207.440ms

The pauses follow the executor's state over the run, the same model the tasks' GC Time comes from
(`sparksim.model.g1`): the tasks running on it allocate (`GC_ALLOC_BYTES_PER_CPU_MS` per CPU-second), a young
pause comes each time they fill eden, a concurrent cycle starts when the old generation passes G1's initiating
occupancy, and once the cached blocks, execution pages and what user code keeps leave no room for eden, an
allocation fails each time early promotions have refilled the free heap: an evacuation failure, then two full
compactions. It is a log of the run, not the source of its numbers: a task's GC Time comes from the
cost model, so it is not the exact sum of these lines in its window (ADR-066).
"""

from __future__ import annotations

import bisect
import math
from typing import TYPE_CHECKING

from ..cost import calibration as cal
from ..cost.model import page_size
from ..model import g1
from ..rng import substream

if TYPE_CHECKING:
    from ..engine.runtime import AppRun
    from ..model.cluster import Executor

MiB = 1024 * 1024
IHOP = 0.45  # InitiatingHeapOccupancyPercent: the first marking cycle's threshold (adaptive later)
GC_LOG_FLAGS = ("-verbose:gc", "-Xlog:gc")


def gc_logging(java_opts: str) -> bool:
    """`-verbose:gc` or `-Xlog:gc` (the `gc` tag only) among the executors' java options. `-XX:+PrintGCDetails`
    (`-Xlog:gc*` on JDK 17) prints a dozen detail lines per pause: not modelled."""
    opts = java_opts.split()
    if any(o.startswith("-Xlog:gc*") or o == "-XX:+PrintGCDetails" for o in opts):
        raise NotImplementedError("-XX:+PrintGCDetails / -Xlog:gc* detail lines are not modelled: use -verbose:gc")
    return any(o == "-verbose:gc" or o == "-Xlog:gc" or o.startswith("-Xlog:gc:") for o in opts)


class _Log:
    def __init__(self, t0: int):
        self.t0 = t0
        self.lines: list[tuple[float, int, str]] = []  # (time, order written, message): printed in time order
        self.n = 0

    def line(self, t: float, msg: str) -> None:
        self.lines.append((t, len(self.lines), msg))

    def text(self) -> str:
        return "".join(f"[{max(0.0, (t - self.t0) / 1000):.3f}s][info][gc] {msg}\n" for t, _, msg in sorted(self.lines))

    def pause(self, t: float, kind: str, before: float, after: float, committed: float, ms: float) -> int:
        n = self.n
        self.n += 1
        self.line(t + ms, f"GC({n}) {kind} {int(before // MiB)}M->{int(after // MiB)}M({int(committed // MiB)}M) "
                          f"{ms:.3f}ms")
        return n


def executor_gc_log(run: AppRun, ex: Executor) -> str:
    """The executor's stdout with `-verbose:gc`: its G1 log from JVM start to exit."""
    rng = substream(run.spec.seed, f"gclog/{ex.id}")
    span = max(800, ex.registered_at - ex.launched_at)
    log = _Log(ex.launched_at + int(span * 0.3))  # the JVM's start (uptime 0)
    log.line(log.t0 + rng.randint(4, 9), "Using G1")
    end = run.app_end if ex.exit_at is None else ex.exit_at
    tasks = sorted((t for st in run.all_stage_records() for t in st.tasks if t.executor.id == ex.id),
                   key=lambda t: (t.launch, t.task_id))
    cached = run.storage_log.get(ex.id, [])
    cached_t = [c[0] for c in cached]
    times = sorted({ex.registered_at, end, *cached_t, *(t.launch for t in tasks),
                    *(min(t.finish, end) for t in tasks)})
    heap = ex.heap_bytes
    page = page_size(heap, ex.cores, ex.memory_fraction)
    committed = min(heap, ex.host.memory_mb * MiB * cal.JVM_INITIAL_HEAP_FRACTION_OF_RAM)
    waste = 0.2  # G1's uncollected garbage in old regions, as a share of G1HeapWastePercent
    filled = 0.0  # bytes allocated since the last pause
    promoted = 0.0  # what has filled the free heap since the last full GC (below the eden floor)
    mark_until = None  # a concurrent mark cycle's end: (time, its GC id, started at)
    mixed_left = 0
    for a, b in zip(times, times[1:], strict=False):
        running = [t for t in tasks if t.launch <= a < t.finish]
        if not running:
            continue
        k = bisect.bisect_right(cached_t, a)
        store = cached[k - 1][1] if k else 0
        exec_bytes = sum(t.result.exec_memory for t in running)
        alloc = sum(cal.GC_ALLOC_BYTES_PER_CPU_MS * ex.host.cpu_speed
                    * min(1.0, t.result.metrics.executor_cpu_time / 1e6 / max(1, t.result.metrics.executor_run_time))
                    for t in running)
        if alloc <= 0:
            continue
        retained, objects = run.retained_heap(ex.id, a)
        p = g1.pressure(heap, store, exec_bytes, page, ex.host.vcores, alloc, retained, objects)
        usual = heap * cal.G1_EDEN_USUAL_FRACTION
        fill = alloc * cal.G1_CLIFF_FILL_FRACTION if p.full_share else 0.0
        t = float(a)
        while True:
            to_young = (p.eden - filled) / alloc
            to_fail = (max(heap - p.live, page) - promoted) / fill if fill else math.inf
            step = min(to_young, to_fail)
            if t + step > b:
                filled += (b - t) * alloc
                promoted += (b - t) * fill
                break
            t += step
            filled += step * alloc
            promoted += step * fill
            old = p.live + waste * heap * cal.G1_HEAP_WASTE_FRACTION
            survivors = p.eden * rng.uniform(0.002, 0.01)
            committed = min(heap, max(committed, (old + p.eden + survivors) * 1.1))
            if mark_until is not None and t >= mark_until[0]:
                _end_mark(log, mark_until, old, committed, heap, rng)
                mark_until, mixed_left = None, rng.randint(2, 5)
            if to_fail <= to_young:  # an allocation found no room: an evacuation failure, then full compactions
                young_ms = cal.YOUNG_GC_PAUSE_MS * rng.uniform(1.2, 2.2)
                log.line(t, f"GC({log.n}) To-space exhausted")
                log.pause(t, "Pause Young (Normal) (G1 Preventive Collection)", heap - rng.uniform(0.5, 3) * page,
                          heap - rng.uniform(0.1, 0.4) * page, committed, young_ms)
                t += young_ms + rng.uniform(5, 40)
                before = heap - rng.uniform(0.0, 0.3) * page
                for i in range(cal.G1_FULL_GCS_PER_FAILURE):  # the second one clears soft references too
                    full_ms = p.full_ms * math.exp(rng.gauss(0, 0.15)) * (1.0 if i == 0 else rng.uniform(1.1, 1.5))
                    after = p.live + survivors if i == cal.G1_FULL_GCS_PER_FAILURE - 1 else \
                        p.live + survivors + rng.uniform(0.3, 1.0) * (before - p.live - survivors)
                    log.pause(t, "Pause Full (G1 Compaction Pause)", before, after, committed, full_ms)
                    t += full_ms + rng.uniform(1, 8)
                    before = after
                filled = promoted = waste = 0.0
                continue
            filled = 0.0
            ms = cal.YOUNG_GC_PAUSE_MS * math.sqrt(p.eden / usual) * math.exp(rng.gauss(0, 0.3))
            cause = "G1 Preventive Collection" if p.eden < usual else "G1 Evacuation Pause"
            before, after = old + p.eden + survivors, old + survivors
            if mixed_left:
                kind = "Prepare Mixed" if mixed_left > 1 and rng.random() < 0.5 else "Mixed"
                mixed_left = 0 if kind == "Mixed" and rng.random() < 0.35 else max(0, mixed_left - 1)
                after -= waste * heap * cal.G1_HEAP_WASTE_FRACTION * 0.4
                waste *= 0.6
                log.pause(t, f"Pause Young ({kind}) ({cause})", before, after, committed, ms * 1.15)
            elif mark_until is None and old > IHOP * heap:
                humongous = exec_bytes >= page
                log.pause(t, f"Pause Young (Concurrent Start) ({'G1 Humongous Allocation' if humongous else cause})",
                          before, after, committed, ms)
                mark = 60 + p.live / (1024 * MiB) * rng.uniform(18, 30) + objects / 1e6 * rng.uniform(15, 25)
                log.line(t + ms, f"GC({log.n}) Concurrent Mark Cycle")
                mark_until = (t + ms + mark, log.n, t + ms)
                log.n += 1
            else:
                log.pause(t, f"Pause Young (Normal) ({cause})", before, after, committed, ms)
            waste = min(1.0, waste + rng.uniform(0.01, 0.04))
            t += ms
    if mark_until is not None and mark_until[0] < end:
        _end_mark(log, mark_until, heap * IHOP, committed, heap, rng)
    return log.text()


def _end_mark(log: _Log, mark: tuple[float, int, float], old: float, committed: float, heap: int, rng) -> None:
    """A concurrent mark cycle's end: its Remark and Cleanup pauses (not counted in any GC Time), then its length."""
    t_end, gid, started = mark
    occupied = f"{int(old // MiB)}M->{int(old // MiB)}M({int(committed // MiB)}M)"
    remark = rng.uniform(8.0, 30.0) * math.sqrt(heap / (4096 * MiB))
    log.line(t_end - 60, f"GC({gid}) Pause Remark {occupied} {remark:.3f}ms")
    log.line(t_end - 12, f"GC({gid}) Pause Cleanup {occupied} {rng.uniform(0.15, 1.2):.3f}ms")
    log.line(t_end, f"GC({gid}) Concurrent Mark Cycle {t_end - started:.3f}ms")
