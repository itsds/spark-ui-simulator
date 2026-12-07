# Solution: a UDF cache that never forgets, and a heap with no room left for G1

**Root cause.** The data platform's `dp-udfs 2.4.0` (PLAT-2207, released 2026-11-18 16:05 UTC) added a lookup
cache to `geoip_city`, the UDF behind the job's `geo_city` column:

```java
static final ConcurrentHashMap<String, CityRecord> CACHE = new ConcurrentHashMap<>();   // no size limit
public String call(String ip) { return CACHE.computeIfAbsent(ip, this::lookup).city; }
```

The cron wrapper shipped it with `--jars` the same night: the job's only change (E12). The map is `static`: one per
executor JVM, shared by its task threads, and nothing ever removes an entry. A day's 4.4 billion events come from
~112 million distinct client addresses, and each executor's tasks read ~110 million of those events during the scan,
so every map ends up with ~50 million entries. At ~300 bytes and 10 small objects per entry (measured on real Spark,
`reference/local/gc_pressure.txt` part C), that is **13–14 GiB of a 16 GiB heap**, half a billion objects that Spark's
memory manager never sees: it still offers execution memory as if the heap were empty. G1 is left with no room for
its young generation. Young pauses come every second, allocations fail, and each failure brings **two full
compactions of the whole map, 5–12 s each**, during which every task on the executor stands still. The join's sorts
ask for 64 MiB pages that don't fit, Spark catches the `OutOfMemoryError` and spills instead. Nothing fails. The job
just spends a fifth of its task time in GC, and the Executors tab turns red from top to bottom.

The cache did what PLAT-2207 promised for the scan (stage 2 got faster: repeated addresses skip the database
lookup). It cost the rest of the job far more than it saved.

Every number below is what the History Server shows for the two runs, and `tests/test_scenario08_hs.py` checks
each one against its REST API (and the executors' container logs through their log links).
`uv run scripts/evidence.py 08-gc-pressure` prints them for a running server.

## Evidence

| ID | Where in the UI | What | Value |
|---|---|---|---|
| E1 | History Server, application list | Duration, last good → incident | `7.2 min → 10 min` |
| E2 | Stages tab, the big stages, last good → incident | Duration | `stage 2: 5.1 min → 4.7 min, stage 5: 45 s → 4.5 min, stage 6: 10 s → 11 s, stage 9: 19 s → 17 s` |
| E3 | Executors tab, Task Time (GC Time), both runs | Executors shaded red (GC > 10 % of task time), GC share | `last good: 0 of 40 red, GC 1.9 %–2.2 % of task time; incident: 40 of 40 red, GC 12.9 %–29.3 % of task time` |
| E4 | Executors tab, Summary, Total row | Task Time (GC Time), last good → incident | `16.3 h (20 min) → 24.6 h (4.6 h)` |
| E5 | Stage 5 (join + write), Summary Metrics, both runs | Duration median / max, GC Time median / max | `2.9 s / 3.8 s, GC Time 47 ms / 270 ms → 16.5 s / 31.4 s, GC Time 5.0 s / 19.0 s` |
| E6 | Stage 5, Spill (Memory) / (Disk) and Summary Metrics, Peak Execution Memory (median / max) | What the sorts spilled and held | `last good: no spill, peak execution memory 503 MiB / 565.3 MiB; incident: spill 1282.4 GiB / 538.6 GiB, peak execution memory 384 MiB / 512 MiB` |
| E7 | Stage 5 and stage 2, Aggregated Metrics by Executor | The executor that ran the most join tasks against the others | `executor 19: 215 tasks, 308.8 MiB spilled, 103,644,778 rows read in stage 2; the other 39: 39–68 tasks, 21.9 GiB–40.7 GiB spilled, 106,265,223–115,342,689 rows` |
| E8 | Executors tab, Show Additional Metrics, Peak JVM Memory OnHeap; Storage Memory | Heap used at the peak against Spark's storage | `last good: Peak JVM Memory OnHeap 3.2 GiB – 4.8 GiB, Storage Memory 0.0 B / 9.4 GiB; incident: Peak JVM Memory OnHeap 16 GiB on all 40, Storage Memory 0.0 B / 9.4 GiB` |
| E9 | `stdout` of the reddest executor (Executors tab, Logs), both runs | The G1 log (`-verbose:gc`) | `executor 5: 12 'To-space exhausted', 24 'Pause Full (G1 Compaction Pause)' of 4.6 s – 11.5 s, the heap after each 15,870M – 16,373M of 16,384M; last good: 0 full, 250 young pauses, at most 3,265M after one` |
| E10 | The same `stdout`, the young pauses before the first evacuation failure | What survives each young GC during the scan | `executor 5: 831M after GC at 9 s of JVM uptime, 15,125M at 264 s` |
| E11 | `stderr` of the same executor, both runs | The UDF's start-up line, Spark's failed page allocations | `executor 5: 'Opened IP database ./ip-intel-2026q4.mmdb (2.0 GiB) in MEMORY_MAPPED mode, lookup cache enabled' at 02:10:34; 40 'Failed to allocate a page (67108864 bytes), try again.' warnings, 80 spill lines; last good: 'Opened IP database ./ip-intel-2026q4.mmdb (2.0 GiB) in MEMORY_MAPPED mode', 0 warnings` |
| E12 | Environment tab, Spark Properties, both runs | What differs | `spark.yarn.dist.jars: hdfs://nn1.hadoop.prod.internal:8020/shared/udf/dp-udfs-2.3.2.jar → hdfs://nn1.hadoop.prod.internal:8020/shared/udf/dp-udfs-2.4.0.jar` |
| E13 | Stage 2 (events scan), Input Size / Records, both runs | The day's input | `553.5 GiB / 4,417,396,262 records → 556.7 GiB / 4,442,474,485 records` |
| E14 | Stage 2, Summary Metrics, both runs | Duration median, GC Time max | `median 9.6 s, GC Time max 1.0 s → median 8.8 s, GC Time max 2.3 s` |

## Click path and what each number means

**Application list and Stages.** 7.2 min the night before, **10 min** last night (E1). Line the Stages tabs up and
one stage stands out: the join and write (stage 5) went from 45 s to **4.5 min**. The events scan (stage 2) got
*faster*, 5.1 → 4.7 min, and the two aggregations barely moved (E2). Same input to within half a per cent (E13):
not the data.

**The red Executors tab.** The **Task Time (GC Time)** column is shaded red when an executor's GC time is over
10 % of its task time. Last night all **40 of 40** were red, between 12.9 % and 29.3 %. The night before none was,
at 1.9–2.2 % (E3). In total the job spent **4.6 h of its 24.6 h** of task time in GC, against 20 min of 16.3 h
(E4; the Total row also counts the driver's row, whose Task Time is the application's duration): about half of the
8 extra hours of task time is GC, most of the rest is spilling. What the column adds up is each task's *JVM GC
Time*: the executor's stop-the-world pauses during the task, whoever caused them (`Executor.TaskRunner` reads the
JVM's total collection time when a task starts and when it ends). So four tasks running side by side through a 10 s
full GC each report 10 s, and an executor in trouble is red as a whole.

**Stage 5: GC and spill, with *less* memory.** The join's median task took **16.5 s** instead of 2.9 s, and a
median **5.0 s** of it was GC, up to 19 s (E5). It also spilled: **Spill (Memory) 1282.4 GiB, Spill (Disk) 538.6 GiB**,
where the night before spilled nothing. Yet the tasks' **Peak Execution Memory** went *down*, from a median of
503 MiB to 384 MiB (E6). Spark's unified memory manager would have let each task use up to 2.4 GiB (9.4 GiB of
unified memory over 4 cores). The tasks spilled because the sorter couldn't get memory, not because Spark said
no: something else had the heap.

**Whose heap?** Turn on **Peak JVM Memory OnHeap** (Show Additional Metrics): every executor peaked at the
**full 16 GiB heap**, against 3.2–4.8 GiB the night before, while **Storage Memory** shows **0.0 B** cached in
both runs (E8). Nothing is cached, execution peaked at a few hundred MiB per task, and the heap is full. What fills
it is outside Spark's accounting: objects that user code keeps alive.

**The G1 log says the same.** The executors run with `-verbose:gc`, so each one's `stdout` is its G1 log. On
executor 5, the reddest one: 12 `To-space exhausted` (a young collection that found no free region to copy into),
then **24 `Pause Full (G1 Compaction Pause)`, 4.6 to 11.5 s each**, in pairs. Each full GC leaves **15,870M–16,373M
of the 16,384M heap** occupied: it freed almost nothing, so almost everything on the heap is *live* (E9). The night
before, the same executor logged 250 young pauses, no full GC, and never kept more than 3,265M after a pause. Scroll
to the top of last night's log and watch what survives each young pause during the scan: **831M at 9 s of JVM
uptime, 15,125M at 264 s**, a steady climb while the events scan ran (E10). Spark's own data doesn't do that: rows
die young, shuffle data goes to disk. Something grows with every row the scan reads and never lets go.

**What changed.** The Environment tabs differ in exactly one property: `spark.yarn.dist.jars`,
**`dp-udfs-2.3.2.jar` → `dp-udfs-2.4.0.jar`** (E12), the release in the ticket's change calendar. Executor 5's
`stderr` confirms the UDF's new behaviour: `Opened IP database ... in MEMORY_MAPPED mode, **lookup cache enabled**`,
then 40 `WARN TaskMemoryManager: Failed to allocate a page (67108864 bytes), try again.` each followed by a sort
spill (E11). That is Spark catching the `OutOfMemoryError` of a 64 MiB page allocation in
`TaskMemoryManager.allocatePage` and asking the sorter to spill instead: no task fails, the spill grows.

**Why it is the cache.** The scan evaluates `geoip_city(ip_address)` for every event, and each new address adds an
entry that stays until the executor exits. One executor ran far more of the join's tasks than the others:
**executor 19, 215 tasks with 308.8 MiB spilled**, while the other 39 ran 39–68 tasks and spilled 22–41 GiB each
(E7). In stage 2 it had read the fewest rows, 103.6 M against 106–115 M: its host is a little slower, so it ran
fewer scan tasks. Fewer rows, fewer addresses, a smaller map (13.4 GiB instead of 13.8–14.1), and that small
difference left its sorts just enough room for their pages. That is how GC pressure behaves: nothing changes until
the live heap leaves G1 no room, then everything changes at once. The scan itself got faster because a cached
address skips the database lookup (E14, median 9.6 → 8.8 s); its GC time only started to climb at the end of the
stage, when the maps were nearly full (max 1.0 → 2.3 s).

**Ruling out the usual suspects.** *Data*: the same rows (E13). *Cache*: nothing cached (E8). *Too few shuffle
partitions*: the same 2,400 as every night, and the night before the same partitions didn't spill (E6).
*The machines*: every executor got worse, not a host or a rack. *YARN*: no container was killed or lost, no task
failed.

## The two runs side by side

| | Last good (dt=2026-11-17) | Incident (dt=2026-11-18) |
|---|---|---|
| UDF jar | dp-udfs 2.3.2 | dp-udfs 2.4.0 (lookup cache) |
| App duration | 7.2 min | 10 min |
| Stage 2 (events scan) | 5.1 min | 4.7 min |
| Stage 5 (join + write) | 45 s | 4.5 min, 1282.4 GiB spilled |
| GC share of task time | 2 %, no executor red | 19 %, all 40 red |
| Peak JVM heap | 3.2–4.8 GiB | 16 GiB (all) |
| Full GCs (executor 5's log) | 0 | 24, 4.6–11.5 s each |
| Failures, lost executors | none | none |

## Fix

**Tonight.** Pin the release before the cache in the job's submit options:

```
--jars hdfs:///shared/udf/dp-udfs-2.3.2.jar
```

The UDF is the same function without the map. In the simulation the incident run with 2.3.2 takes **7.1 min**,
no executor red: the last good job on last night's data.

**Durable.** The cache is not the bug; *unbounded* is. Ask the data platform team (PLAT-2207) to bound it, e.g. a
Caffeine cache with `maximumSize(2_000_000)` (~600 MiB per executor at ~300 bytes an entry). The addresses that repeat
(carriers' gateways, offices, bots) stay cached and keep most of the scan's gain, and the heap cost is fixed,
whatever the day's traffic. Until then, keep the job on a pinned UDF version instead of the platform's "current" jar,
and run new platform releases on a production-size day before they go "current". Watch the GC share: an alert on
GC time over 10 % of task time (the same number the Executors tab shades) would have flagged this run, and the
History Server REST API has it per executor (`/allexecutors`, `totalGCTime` / `totalDuration`).

**Stopgaps that work tonight** (verified in the simulation), and why they are not the fix:

* **24 GB executors** (the channel's suggestion): 6.6 min, no spill, nothing red. It pays for the leak with
  8 GiB more heap per container (28 GiB instead of 20 GiB, 320 GiB more of the queue), and the map still takes
  14 GiB of each heap, growing with the number of distinct addresses. A **20 GB** heap holds tonight's map too
  (6.6 min) but not a day with 1.5x the events: 14.7 min, all 40 red again, where the job without the cache takes
  10.0 min on that day. Black Friday brings more events *and* more distinct visitors.
* **80 executors**: 4.0 min. Each JVM reads half the rows, so its map holds fewer addresses (9.8 GiB). Twice the
  containers to carry a cache.
* **6,000 shuffle partitions**: 7.2 min, GC still 5 %. Smaller sorts leave G1 just enough room tonight. On a day with
  1.3x the events the map alone leaves the 16 GiB heap no room for a single sort page: `OutOfMemoryError: Java
  heap space`.

**Not fixes:**

* **`spark.memory.fraction=0.4`**: 10.4 min, all 40 red, the same spill. The fraction caps what Spark's memory
  manager may hand out (execution and storage); it reserves nothing for user code, and the join's tasks already got
  far less than the cap (E6). Shrinking a limit nobody reaches changes nothing.
* **G1 tuning** (`-XX:InitiatingHeapOccupancyPercent`, `-XX:G1ReservePercent`, a bigger `-XX:G1NewSizePercent`):
  the full GCs free almost nothing because the objects are live (E9). Starting the concurrent cycle earlier or
  reserving more free regions can't free a map that the UDF still references. Tuning a collector doesn't fix a heap
  full of live data.
* **2 cores per executor**: the same map per JVM, twice the room per task, half the task slots: 12.4 min.

## 60-second interview answer

*"A Spark job got 40 % slower overnight and every executor shows high GC time. How do you debug it?"*

> First I check what changed between a good run and the slow one: same data volume, same submit options, but the
> Environment tab shows a new version of a shared UDF jar. In the Stages tab the extra time is all in the join
> stage: tasks spend a third of their time in GC and spill over a terabyte, although their peak execution memory
> went *down*. So Spark's memory manager isn't the one holding the heap. The Executors tab confirms it: peak JVM
> heap at the full 16 GB on every executor with nothing cached. The executors' GC logs show full GCs of 5 to 12
> seconds that free almost nothing, so the heap is full of live objects, and the heap left after each young GC
> grows steadily through the scan. That's user code retaining objects: the new UDF release caches the lookup
> result per IP address in a static map with no bound, and over a day of 4.4 billion events each executor holds
> 50 million entries. Tonight I pin the previous UDF version. The durable fix is a bounded cache in the UDF, pinned
> jar versions per job, and an alert on GC share. More heap would work for a while, but lowering
> `spark.memory.fraction` or tuning G1 can't help: the fraction only caps what Spark asks for, and no collector can
> free live data.
