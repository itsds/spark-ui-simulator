"""Every throughput, overhead and noise constant the simulation uses, with where it came from.

Provenance tags:

* **[ref]** measured on our real Spark 3.5.9 / YARN reference runs
  (`reference/event-logs`, single node). We take overheads and shapes from
  them (deserialization, scheduler delay, GC share, result sizes, timing gaps),
  not throughputs: the reference box is one oversubscribed VM.
* **[norm]** a production order of magnitude for Spark 3.5 on JDK 17,
  x86 servers at 2–3 GHz, 10 GbE, HDFS on JBOD disks. These are the usual
  figures from Spark tuning guides and vendor sizing docs, rounded. Phase 6+
  scenarios may override a few of them per cluster (e.g. a degraded disk).
* **[spark]** a Spark/YARN/HDFS default or source-code constant.

Rates are per task thread (one core) unless noted. Times are ms, sizes bytes.
"""

from __future__ import annotations

MiB = 1024 * 1024
GiB = 1024 * MiB

# ============================================================================ scheduling / driver

# [ref] Launch time → finish time minus (deserialize + run + result serialization): median 11 ms,
# p10 6 ms, p90 45 ms over 1,100 reference tasks. Production drivers with ~150 concurrent tasks sit
# at the low end; we model the RPC + result handling as lognormal around this median.
SCHEDULER_DELAY_MEDIAN_MS = 9.0
SCHEDULER_DELAY_SIGMA = 0.55
# [ref] TaskEnd → next TaskStart on the same core: 0 ms in most cases (same status-update round), ≤ 40 ms.
RELAUNCH_GAP_MS = (0, 4)
# [spark] spark.scheduler.revive.interval
REVIVE_INTERVAL_MS = 1_000
# [spark] spark.locality.wait (process/node/rack all default to it)
LOCALITY_WAIT_MS = 3_000
# [ref] Killing a task attempt (speculation's "another attempt succeeded", a result stage's "Stage finished"):
# the driver's KillTask RPC reaches the executor in 1–6 ms; the task thread notices it at its next record
# (or its I/O is interrupted), closes its resources and reports KILLED. ref09: 7–136 ms on its healthy-ish
# executors (median ~50 ms), seconds on the CPU-throttled host. The notice-and-report part is CPU work, so
# it scales with the host's degradation (`Host.cpu_factor`).
KILL_RPC_MS = (1, 6)
KILL_HANDLING_MEDIAN_MS = 45.0
KILL_HANDLING_SIGMA = 0.8
# [ref] StageSubmitted → first TaskStart for a newly submitted stage: 2–25 ms (task binary broadcast).
STAGE_LAUNCH_DELAY_MS = (3, 22)
# Per task launched in one offer round: TaskSetManager serializes each task (~0.2 ms each).
LAUNCH_SPACING_MS = 0.25
# [ref] last TaskEnd → StageCompleted 1–3 ms; StageCompleted → JobEnd 1–5 ms.
STAGE_COMPLETE_DELAY_MS = (1, 3)
JOB_END_DELAY_MS = (1, 5)
# [ref] JobStart → StageSubmitted 2–25 ms.
JOB_TO_STAGE_MS = (2, 25)
# [ref] A job aborted by spark.task.maxFailures (ref10/ref11, both attempts each): the TaskEnd of the loss that
# was the last straw → the failed stage's StageCompleted 10–18 ms (the DAGScheduler's taskSetFailed); → its
# JobEnd 4–19 ms later; AQE then cancels the query's other running jobs: their StageCompleted ("Job N
# cancelled ") 13–17 ms after the failed job's end, their JobEnd 2–5 ms after that.
ABORT_STAGE_DELAY_MS = (10, 18)
ABORT_JOB_END_MS = (4, 19)
AQE_CANCEL_MS = (13, 17)
# [ref] The failed job's end → the query's SQLExecutionEnd (errorMessage) 116–240 ms (AQE cleans up, the
# Py4JJavaError reaches Python); → the AM's "User application exited with status 1", the shutdown hook's
# SparkContext.stop() and ApplicationEnd 154–244 ms after that.
QUERY_FAIL_TO_SQL_END_MS = (115, 240)
FAILED_DRIVER_EXIT_MS = (150, 245)
# [ref] A failed AM attempt's ApplicationEnd → the next attempt's SparkContext start: 2.6–3.7 s (ref10, ref11:
# the AM exits, the RM allocates and launches a new AM container, the Python driver starts again). A
# production RM with busy NodeManagers is a little slower.
AM_RETRY_TO_START_MS = (2_600, 5_200)
# [ref] AQE: query-stage job end → next query-stage job start 80–500 ms (re-optimization, new stages).
AQE_REPLAN_MS = (90, 420)
# [ref] Broadcast job starts ~50 ms after the shuffle jobs submitted with it.
BROADCAST_JOB_LAG_MS = (20, 80)

# ============================================================================ SQL driver [ref]/[spark]

# [norm] InMemoryFileIndex listing on the driver (NameNode listLocatedStatus, 1,000 entries per RPC with their
# block locations), per file. spark.read lists (`It took N ms to list leaf files`): the planning gap before an
# execution starts.
FILE_LISTING_MS_PER_FILE = 0.06
# [ref] The scan's "metadata time": FileSourceScanExec.selectedPartitions, i.e. the index's listFiles over the
# statuses already listed and cached, not the listing: 0-15 ms in every reference log (3 ms for ref07's 600 files),
# 0-3 ms in the local runs (`reference/local/small_files.txt`).
FILE_INDEX_LIST_FILES_MS = 1.5
FILE_INDEX_LIST_FILES_MS_PER_FILE = 0.0004
# [ref] SQLExecutionStart → first query-stage job: 300–500 ms in ref01 (createQueryStages, AQE update,
# RDD building, task binary broadcast).
SQL_START_TO_STAGES_MS = (180, 480)
# [ref] RDDOperationScope ids the driver opens outside stage materialization (ref01/ref04/ref07): 2 before
# the app's first SQL execution, 4-7 before every later one, 4 after a broadcast query stage completes.
FIRST_EXECUTION_SCOPES = 2
EXECUTION_SCOPES = (4, 7)
SCOPES_AFTER_BROADCAST = 4
# [ref] The same for an execution AQE leaves alone (local, both rounds): 2 before it; 4 between a toPandas'
# collect and the createDataFrame after it (its RDDs take the next ones); the job starts 20-90 ms after the
# SQLExecutionStart (RDDs built, scan planned, task binary broadcast).
STATIC_EXECUTION_SCOPES = 2
CREATE_DATAFRAME_SCOPES = 4
STATIC_SQL_START_TO_JOB_MS = (20, 90)
# BroadcastExchangeExec after its collect job: build the HashedRelation, then TorrentBroadcast it.
# [ref] ref01: 5,000 rows, "time to build" 71 ms (cold JIT), "time to broadcast" 7 ms.
BROADCAST_BUILD_FIXED_MS = 12.0
BROADCAST_BUILD_NS_PER_ROW = 400.0
BROADCAST_FIXED_MS = 4.0
BROADCAST_MBPS = 400.0
# [spark] LongToUnsafeRowMap.estimatedSize = key array (8 B per key, dense ids) + row page (1 MiB, doubling):
# ref01's 5,000-row relation is exactly 1,048,576 + 40,000 = 1,088,576 bytes ("data size").
HASHED_RELATION_BYTES_PER_ROW = 8
HASHED_RELATION_MIN_BYTES = 1024 * 1024

# [spark] spark.executor.heartbeatInterval: executor metrics are polled at heartbeats
# (spark.executor.metrics.pollingInterval=0), so a task's "Task Executor Metrics" are the peaks seen
# by the heartbeats that happened while it ran: all zero for tasks shorter than one heartbeat gap.
HEARTBEAT_INTERVAL_MS = 10_000

# ============================================================================ YARN / executor start-up

# [ref] ApplicationStart → driver BlockManagerAdded ≈ 1.0 s.
DRIVER_BLOCK_MANAGER_MS = (900, 1_100)
# [ref]/[norm] driver start → YarnAllocator's first container request (SparkContext + AM registration).
AM_REQUEST_DELAY_MS = (1_300, 2_100)
# [spark] yarn.resourcemanager.nodemanagers.heartbeat-interval-ms; one OFF_SWITCH container per node
# heartbeat (yarn.scheduler.capacity.per-node-heartbeat.maximum-offswitch-assignments = 1).
NM_HEARTBEAT_MS = 1_000
# [spark] spark.yarn.scheduler.initial-allocation.interval (AM allocate() polling while requests are pending)
AM_ALLOCATE_INTERVAL_MS = 200
# [ref]/[norm] container launch → executor registered with the driver: NM startContainer, localization
# of the (cached) spark.yarn.archive, JVM start, CoarseGrainedExecutorBackend registration.
# Reference: first executor 6–7 s after app start on a cold single node; production nodes ~3–5 s.
EXECUTOR_START_MS = (2_900, 4_800)
# [norm] NodeManager resource localization (--files / --jars on HDFS): one FSDownload per resource, a single
# HDFS read stream into the NM's usercache, ~150 MB/s on a busy production DataNode.
LOCALIZE_MBPS = 150
# [ref] ExecutorAdded → executor BlockManagerAdded 60–200 ms.
EXECUTOR_BLOCK_MANAGER_MS = (60, 200)
# [spark] spark.scheduler.minRegisteredResourcesRatio on YARN (0.8) and maxRegisteredResourcesWaitingTime.
MIN_REGISTERED_RATIO = 0.8
MAX_REGISTERED_WAIT_MS = 30_000

# [norm] Host-to-host CPU/disk speed spread inside one hardware generation (lognormal sigma).
HOST_SPEED_SIGMA = 0.035
# [norm] Per-task multiplicative noise on CPU work (JIT state, cache misses, co-tenant load).
TASK_NOISE_SIGMA = 0.07

# ============================================================================ task overheads

# [ref] Executor Deserialize Time. First task on each core of a fresh JVM: median 690 ms (class loading,
# first Kryo/closure deserialization). First task of a stage on an executor: task-binary broadcast fetch.
# Later tasks: a few ms on a warm production JVM (reference: 37 ms median on the overloaded box).
DESERIALIZE_COLD_JVM_MS = 520.0
DESERIALIZE_NEW_STAGE_MS = 70.0
DESERIALIZE_WARM_MS = 4.0
DESERIALIZE_SIGMA = 0.35
# Share of deserialize wall time that is CPU on the task thread.
DESERIALIZE_CPU_SHARE = {"cold": 0.25, "stage": 0.55, "warm": 0.7}
# [norm] Janino compilation of a stage's whole-stage-codegen classes, paid by the first task of the stage on
# each executor (the CodeGenerator cache is per JVM). Shows up in run time of first-wave tasks.
CODEGEN_COMPILE_MS = 260.0
# [ref] Result Serialization Time: 0–4 ms.
RESULT_SERIALIZATION_MS = (0, 3)
# [ref] DirectTaskResult size: accumulator updates + value. ShuffleMapTask ≈ 1.7 KB + MapStatus.
RESULT_BASE_BYTES = 1_640
RESULT_JITTER_BYTES = 120

# ============================================================================ CPU work [norm]

# Vectorized Parquet read: decompression (snappy) + decoding of the selected column chunks
# (string-heavy schemas: ~80 MB/s of compressed column data per core).
PARQUET_DECODE_NS_PER_BYTE = 12.0
# [spark] Parquet footer read per file opened by a scan task (FileMetaData; input bytes include it).
PARQUET_FOOTER_READ = 48 * 1024
# ColumnarToRow + UnsafeRow assembly for ~25 selected columns.
SCAN_NS_PER_ROW = 120.0
# Whole-stage-codegen operators (per input row of the operator).
FILTER_PROJECT_NS_PER_ROW = 25.0
BROADCAST_PROBE_NS_PER_ROW = 60.0
HASH_AGG_NS_PER_ROW = 85.0
SORT_NS_PER_ROW = 150.0  # UnsafeExternalSorter: prefix radix sort + record copy
SMJ_NS_PER_ROW = 60.0
# [ref] A sort-merge join's output rows past the first per streamed row (a build side with several rows per key):
# iterating the buffered matches and joining each with the streamed row. Local Spark 3.5.9
# (`reference/local/exploding_join.txt`, 8 M streamed rows, 1/4/16 buffered rows per key): 42-47 ns per extra
# output row for the join + the Project above it + a noop sink, 56 ns with one key of 200,000 buffered rows; the
# Project is charged by its own operator (FILTER_PROJECT_NS_PER_ROW), which leaves ~20 ns.
SMJ_EXTRA_OUTPUT_NS_PER_ROW = 20.0
# Shuffle write (UnsafeShuffleWriter): row copy, partition id, in-memory sort, LZ4 compression.
SHUFFLE_SERIALIZE_NS_PER_BYTE = 11.0  # per uncompressed UnsafeRow byte ≈ 90 MB/s
# Shuffle read: LZ4 decompression + UnsafeRow deserialization.
SHUFFLE_DESERIALIZE_NS_PER_BYTE = 3.0  # per compressed byte read
# Parquet write: dictionary/RLE encoding + snappy.
PARQUET_ENCODE_NS_PER_ROW = 120.0
PARQUET_ENCODE_NS_PER_BYTE = 4.0  # per output (compressed) byte

# ============================================================================ I/O [norm]

# Per task stream, on a *shared* production node: 12 JBOD disks (~1.5 GB/s) and one 10 GbE NIC serve
# ~40 concurrent tasks of every tenant, so one stream gets far less than a disk can do alone.
# HDFS reads: NODE_LOCAL uses short-circuit local reads; remote reads go through a DataNode; cross-rack
# traffic also crosses the oversubscribed spine.
HDFS_READ_MBPS = {"NODE_LOCAL": 95.0, "RACK_LOCAL": 72.0, "ANY": 55.0}
HDFS_READ_OPEN_MS = 6.0  # per file opened (NameNode getBlockLocations + DataNode connect)
# Shuffle write: disk throughput while flushing / merging spill files into the map output (Shuffle Write Time).
SHUFFLE_DISK_WRITE_MBPS = 120.0
SHUFFLE_WRITE_FIXED_MS = 5.0  # data + index file create, rename, fsync
# Shuffle read: local blocks come from local disk/page cache; remote blocks over the network.
SHUFFLE_LOCAL_READ_MBPS = 250.0
SHUFFLE_REMOTE_MBPS = 90.0  # one reduce task's fetch rate (NIC shared by every task on the node)
SHUFFLE_FETCH_OVERLAP = 0.78  # share of remote transfer hidden behind compute (spark.reducer.maxSizeInFlight)
SHUFFLE_REQUEST_LATENCY_MS = 1.5  # per remote request round trip
SHUFFLE_BLOCKS_PER_REQUEST = 40  # blocks batched per fetch request (≈ maxSizeInFlight / 5 / block size)
# Parquet write to HDFS: 3-replica pipeline.
HDFS_WRITE_MBPS = 70.0
TASK_COMMIT_MS = 22.0  # [ref] "task commit time" ≈ 20 ms (FileOutputCommitter v1 rename)
# A write task that writes several files (one per dynamic partition value it holds, maxRecordsPerFile splits):
# each file after the first costs a new Parquet writer and its close. [ref] 13-15 ms per extra file locally
# (reference/local/skewed_output.txt: the same rows as 9,590 files instead of 48, and as 1,454 instead of 200):
# column writers, dictionary and page buffers, the footer. [norm] plus HDFS's create, addBlock and complete RPCs
# and a new DataNode pipeline per file.
PARQUET_WRITER_OPEN_NS = 14.5e6
HDFS_CREATE_MS = 10.0
# [ref] Bytes each extra file adds to the output: its footer, and dictionary and page headers per column chunk
# (the same 2 M rows: 98.9 MB as 9,590 files, 50.4 MB as 48: ~5.1 KB per extra file).
PARQUET_FILE_OVERHEAD_BYTES = 5_100
# [norm] Driver-side v1 job commit: one rename per task attempt directory, done serially by the driver.
JOB_COMMIT_MS_PER_FILE = 5.5
JOB_COMMIT_FIXED_MS = 350.0  # _SUCCESS marker + metastore partition update

# ============================================================================ JVM [ref]/[norm]

# [ref] JVM GC Time / Executor Run Time: median 2.8 % (p25 1.7 %, p75 4.7 %) on reference tasks > 1 s.
GC_SHARE_MEDIAN = 0.024
GC_SHARE_SIGMA = 0.45
GC_COLD_EXTRA_MS = (40, 140)  # heap warm-up on a fresh JVM's first tasks
YOUNG_GC_PAUSE_MS = 22.0  # average G1 young pause, for executor GC counts
# [spark] Memory: reserved 300 MiB, spark.memory.fraction 0.6, spark.memory.storageFraction 0.5.
RESERVED_MEMORY = 300 * MiB
MEMORY_FRACTION = 0.6
STORAGE_FRACTION = 0.5
# [spark] spark.buffer.pageSize default: nextPowerOf2(maxExecutionMemory / cores / 16), clamped to [1 MiB, 64 MiB].
PAGE_SIZE_MIN = 1 * MiB
PAGE_SIZE_MAX = 64 * MiB
# Bytes of sort-pointer array per record in UnsafeInMemorySorter (pointer + key prefix, x2 for radix).
SORT_POINTER_BYTES = 32
# [spark] UnsafeShuffleWriter (SortShuffleManager picks it over BypassMergeSortShuffleWriter above
# spark.shuffle.sort.bypassMergeThreshold reduce partitions when nothing is combined map-side, i.e. every SQL
# shuffle): ShuffleExternalSorter keeps each record serialized in execution-memory pages, behind a 4-byte
# length (UnsafeRowSerializer), and one 8-byte pointer per record in a LongArray that radix sort uses only
# half of (ShuffleInMemorySorter.getUsableCapacity). It spills when it can't get another page, and
# UnsafeShuffleWriter.stop() adds its peak to the task's Peak Execution Memory (verified on 3.5.9).
SHUFFLE_BYPASS_MERGE_THRESHOLD = 200
SHUFFLE_RECORD_LENGTH_BYTES = 4
SHUFFLE_POINTER_BYTES = 16
# Hash map overhead per group in BytesToBytesMap / UnsafeFixedWidthAggregationMap.
HASH_MAP_BYTES_PER_GROUP = 48
# [ref]/[norm] Executor heap shape for heartbeat snapshots.
JVM_BASE_HEAP = 160 * MiB
JVM_HEAP_PER_RUNNING_TASK = 55 * MiB  # transient young-gen allocation of a running task
JVM_OFF_HEAP_BASE = 105 * MiB  # metaspace + code cache + threads (reference: 72–131 MiB)
JVM_OFF_HEAP_PER_STAGE = 1_500_000  # metaspace growth per distinct stage run (generated classes)
DIRECT_POOL_BASE = 21 * MiB  # [ref] 12–34 MiB
DIRECT_POOL_PER_FETCH = 9 * MiB  # netty buffers per reduce task fetching

# ============================================================================ G1 under heap pressure (model.g1)
# `reference/local/gc_pressure.txt` (local-cluster, 2-3 GiB executor heaps, JDK 17 G1 defaults).

# [spark] JDK 17 G1 defaults: G1HeapWastePercent (garbage G1 leaves in old regions), G1NewSizePercent (the young
# generation's floor), G1ReservePercent (free regions kept for evacuation).
G1_HEAP_WASTE_FRACTION = 0.05
G1_EDEN_MIN_FRACTION = 0.05
G1_RESERVE_FRACTION = 0.10
# [ref] The eden G1 sizes for Spark executors when the heap has room ("eden target after GC" median 236-712 MiB on
# 2-3 GiB heaps: 12-24 %); below it young pauses come more often.
G1_EDEN_USUAL_FRACTION = 0.15
# [ref] Pause Full (G1 Compaction Pause): 45-57 ms for ~1.9 GiB of live heap with 4 workers (sweep B, 1,150 MiB
# cached): ~111 ms per GiB for one GC thread. [norm] Compaction is memory-bound: beyond ~8 threads more workers
# don't shorten it (a 16g executor's full GC takes ~0.2 s, not 2 s: mostly byte arrays, marked without tracing).
G1_FULL_GC_MS_PER_GIB_THREAD = 111.0
G1_FULL_GC_EFFECTIVE_THREADS = 8
# [ref] ...and per small object it marks and moves: Pause Full (System.gc()) takes 4.6 ms + 234 ms per million
# entries of a UDF's static map with 4 workers, 10 objects per entry (part C): ~94 ms per million objects for
# one GC thread. A GiB of such entries (3.6 M) costs a full GC ~30 times what a GiB of byte arrays does.
G1_FULL_GC_MS_PER_M_OBJECTS_THREAD = 94.0
# [ref] Below the eden floor (part C, 5.5 M entries: 1,840 MiB live after a full GC on a 2 GiB heap), young
# collections still free the tasks' garbage; what fills the free heap until an allocation fails is what they
# promote early with a tiny young generation and the humongous pages tasks allocate: one failure every 8-10 s
# with ~200 MiB free while the tasks allocate ~1.6 GiB/s, ~1.5 % of what they allocate.
G1_CLIFF_FILL_FRACTION = 0.015
# [ref] An allocation failure costs two full GCs (G1 Compaction Pause) back to back in most cases: the second
# (clearing soft references) when the first left no room for the allocation (part C: 2 of 3 failures).
G1_FULL_GCS_PER_FAILURE = 2
# [ref] A UDF's static map of IP address -> decoded geo record (reference/local/memo_udf/MemoGeo.java): the live
# heap after a System.gc() grows by 299 bytes per entry (part C, least squares over 16 points, 8-14 character
# addresses): the key String and its bytes, the map's node and its table slot, the record and its three strings.
# 10 objects per entry (that layout).
GEO_CACHE_ENTRY_BYTES = 299
GEO_CACHE_ENTRY_OBJECTS = 10
# [norm] A lookup in such a map (the argument's hash over ~13 characters, ConcurrentHashMap.get) and an insert
# (the node, the record's put, the table's occasional resize).
MEMO_HIT_NS = 90.0
MEMO_INSERT_NS = 300.0
# [ref] What the task threads allocate (the heap's growth between pauses): 537-612 MiB per CPU-second of task time
# for the enrichment with its cache build, 370-393 without the build, 820 in the sweep's probe.
GC_ALLOC_BYTES_PER_CPU_MS = 560 * MiB / 1000

# ============================================================================ container physical memory [norm]/[spark]
# What the NodeManager's ContainersMonitor measures (process-tree RSS) against the container size
# (spark.executor.memory + memoryOverhead, rounded up to yarn.scheduler.minimum-allocation-mb).

# [spark] yarn.nodemanager.container-monitor.interval-ms
NM_MONITOR_INTERVAL_MS = 3_000
# [spark] JVM ergonomics: without -Xms (Spark sets only -Xmx) the initial heap is 1/64 of the host's RAM.
JVM_INITIAL_HEAP_FRACTION_OF_RAM = 1 / 64
# [norm] G1 grows the committed heap under allocation pressure (GCTimeRatio) and almost never gives it
# back while tasks run: committed = Xms + (Xmx - Xms) * (1 - exp(-busy core-seconds / tau)), and never
# below 1.25x the live heap. A busy executor commits its whole -Xmx within a few minutes.
G1_HEAP_GROWTH_CORE_S = 240.0
G1_HEAP_GROWTH_SIGMA = 0.35  # lognormal spread of tau between executor JVMs (allocation patterns differ)
G1_COMMIT_HEADROOM = 1.25
# [norm] Native memory outside the heap: G1 remembered sets, card table and mark bitmaps (~4-5 % of the
# committed heap), thread stacks actually touched, glibc malloc arenas used by task threads (compression
# codecs, JNI) per core. Metaspace + code cache and netty direct buffers are the JVM_OFF_HEAP_* and
# DIRECT_POOL_* figures above. Together ≈ 6-8 % of the heap: why Spark's default overhead is 10 %.
G1_NATIVE_FRACTION = 0.045
NATIVE_FOOTPRINT_SIGMA = 0.06
THREAD_STACKS_RSS = 48 * MiB
# [norm] A task's lookups into a memory-mapped file (an IP-geolocation database read by a UDF) touch most of its
# pages within the first third of the task's rows; touched pages stay resident (RSS) while the mapping lives.
UDF_NATIVE_RAMP = 0.3
MALLOC_ARENA_RSS_PER_CORE = 40 * MiB
# [spark] yarn.nodemanager.sleep-delay-before-sigkill.ms (SIGTERM → SIGKILL); a JVM running shutdown hooks
# exits after ~100-250 ms, so the container exits with 143 (SIGTERM).
NM_SIGKILL_DELAY_MS = 250
JVM_SIGTERM_EXIT_MS = (90, 240)

# ============================================================================ data formats [norm]

LZ4_SHUFFLE_RATIO = 0.42  # compressed / UnsafeRow bytes for typical mixed-type rows
SHUFFLE_BYTES_PER_EMPTY_BLOCK = 0

# ============================================================================ cached DataFrames [ref]/[spark]

# [spark] spark.sql.inMemoryColumnarStorage.batchSize: rows per CachedBatch (DefaultCachedBatchSerializer). A read
# of the cache counts one input record per batch.
CACHE_BATCH_ROWS = 10_000
# [ref] Building a cache (df.cache(), then the first action): DefaultCachedBatchSerializer feeds every value into
# its column's builder (ColumnStats, then the compression scheme picked per batch) and the MemoryStore keeps the
# batches as deserialized values. Local Spark 3.5.9 (`reference/local/cache_reuse.txt`, the enrichment's 5.4 M
# rows x 16 columns, 4 cores): cache + count 5,268 ns per row, the same plan written to `noop` 636 ns per row, so
# 4,633 ns per row for the cache, ~290 ns per column value. CPU-bound (no I/O in it).
CACHE_BUILD_NS_PER_VALUE = 290.0
# [ref] Reading it back (InMemoryTableScan, row-based for a schema with strings: each batch's columns are decoded
# into UnsafeRows): all 16 columns to a `noop` write, 198 ns per row, ~12.4 ns per value read.
CACHE_READ_NS_PER_VALUE = 12.4
# [ref] Bytes the MemoryStore holds for a cached partition / its sizeInBytes estimate (the ColumnStats sizes: 8 per
# long, double and timestamp, 4 per int and date, 4 + length per string, 1 per boolean): 268,395,544 B for
# 5,414,000 rows locally, 49.6 B per row against 119.2. The schemes (dictionary and run-length encoding of the
# low-cardinality strings, LongDelta, IntDelta) depend on the data; the local customer ids were close together
# after the join's sort, so this ratio is on the optimistic side for production keys (ADR-057).
CACHE_COMPRESSED_SHARE = 0.416
# [norm] A cached partition read from another executor (BlockManager.getRemoteValues): one request per block to the
# block transfer service, then the bytes at the shuffle fetch rate and their deserialization.
CACHE_REMOTE_FETCH_MS = 3.0
# [ref] The cached plan's last map-stage job end → the build job's start: its final AQE update and the persisted
# RDD's lineage, 35 ms locally (the outer replan after a query stage is AQE_REPLAN_MS).
CACHE_BUILD_JOB_LAG_MS = (25, 70)
# [ref] The action's SQLExecutionEnd → SparkListenerUnpersistRDD of `df.unpersist()` on the script's next line:
# a few ms locally; the PySpark call through Py4J.
UNPERSIST_AFTER_ACTION_MS = (4, 30)

# ============================================================================ Python UDFs in SQL [ref]/[spark]
# BatchEvalPython / ArrowEvalPython (`reference/local/python_udf.txt`: Spark 3.5.9, local[4] on 4 cores, the
# enrichment's scan stage over 4 M events, each variant twice; wall ns per row the Python node evaluates, over the
# same plan without the column). Python runs in a worker process per task, fed by a writer thread that runs the
# plan below the node; on the reference box (as many cores as task slots, like a packed YARN node) the worker's
# time adds to the task's: run time grows with it, the task thread's CPU time does not (ADR-060).
#
# [spark] Row UDFs (eval type 100) pickle their arguments in batches of 100 rows (BatchEvalPythonExec, Pyrolite,
# protocol 2): a 4-byte length per batch, 5 bytes of pickle framing, then per row MARK + TUPLE (TUPLE1-3 for up to
# three arguments: one byte) and per string argument BINUNICODE (5 bytes + UTF-8); the end of the stream is a
# 4-byte END_OF_DATA_SECTION (an empty task sends 4 bytes). Python pickles the results back (protocol 5): 16 bytes
# per batch, per row a tuple of the UDFs' results (2 bytes + MEMOIZE for more than three, TUPLE1-3 + MEMOIZE
# otherwise; a single UDF returns its value alone), None 1 byte, a string SHORT_BINUNICODE + MEMOIZE (3 + UTF-8).
# Every byte checked against the local run's metrics (data sent 607,973,297 and returned 45,174,619 for
# 3,720,382 rows of three UDFs over a 109-character URL and three literals).
PY_BATCH_ROWS = 100
PY_SENT_BATCH_BYTES = 9
PY_SENT_END_BYTES = 4
PY_RETURNED_BATCH_BYTES = 16
# [spark] Arrow UDFs (101 = useArrow row UDFs, 200 = pandas UDFs) send Arrow record batches of
# spark.sql.execution.arrow.maxRecordsPerBatch rows: per string column a 4-byte offset and the UTF-8 data, a
# validity bit per value, ~560 bytes of message metadata and padding per batch, the schema and end-of-stream once
# per task (587,334,112 bytes for the 3,720,382 rows of four string columns); an empty task sends nothing.
ARROW_BATCH_ROWS = 10_000
ARROW_BATCH_META_BYTES = 560
ARROW_STREAM_BYTES = 240
# [ref] Per row through a BatchEvalPython: the writer's projection and pickling, the batches through the socket,
# unpickling, the worker's loop and one result back (a trivial UDF over a 2-character column: 1,498 ns), plus
# per byte of arguments sent (8.1 ns: the same UDF over a 109-character URL, 2,396 ns; with two literals more,
# 2,609 ns), plus per UDF result beyond the first (its wrapper call, result pickling, the JVM's conversion).
PY_ROW_NS = 1_430
PY_NS_PER_BYTE_SENT = 8.1
PY_NS_PER_EXTRA_RESULT = 300
# [ref] The same through an ArrowEvalPython (ref06's pandas UDF over two doubles): ~260 ns per row; the per-call
# cost of the function inside it depends on the UDF's type (below).
ARROW_ROW_NS = 260
# [ref] Extra per call when a row function runs inside an Arrow UDF: `F.udf(..., useArrow=True)` converts each
# batch from pandas to Python objects and back row by row (local D2 vs B: 2,340 ns per call); a pandas UDF that
# maps the row function over its Series (`s.map(f)`, local F vs B: 2,040 ns per call).
ARROW_BATCHED_CALL_NS = 2_340
PANDAS_MAP_CALL_NS = 2_040
# [ref] Executor CPU Time of a stage with a Python node. The plan below the node runs in the node's writer thread
# ("stdout writer for python"), whose CPU the task's CPU time doesn't count; the task thread instead rebuilds
# every row from the worker's results and the queued input row (HybridRowQueue, JoinedRow, an UnsafeProjection).
# Locally the two cancel out for a small row (a trivial UDF over `country`: 886 ns of CPU per input row against
# 880 without it), so the stage keeps its JVM work's CPU time, plus, per row through the node, 1.6 ns per byte of
# arguments the rows carry and 170 ns per UDF result beyond the first: the same UDF over the URL, 115 bytes per
# row, 1,059 ns per input row (predicted 1,052); three UDFs over the URL and its literals, 163 bytes, 1,400
# (predicted 1,439); over the URL and two literals, 145 bytes, 986 (predicted 1,096: the rounds scatter by about
# 100 ns per row). Its run time grows by the whole Python wall time (15,212 against 1,163 ns per row).
PY_TASK_NS_PER_BYTE_SENT = 1.6
PY_RESULT_CPU_NS = 170
# [ref] GC the Python node's buffers and conversions cause (Java strings and byte arrays of every pickled batch):
# 50 ns per row + 0.7 ns per byte sent (local: 58-212 ns per row against the plan without it).
PY_GC_NS_PER_ROW = 50
PY_GC_NS_PER_BYTE = 0.7
# [ref] Python worker set-up a task waits for (`PythonUDFRunner: Times: ... boot, init`): a new worker (the first
# task on each core; the executor forks pyspark.daemon for the first) boots in ~400 ms and reads its command in
# ~230 ms; a reused worker (spark.python.worker.reuse) needs ~110 ms (local: 70-150 ms, boot = - the idle gap).
PY_WORKER_BOOT_MS = 400
PY_WORKER_INIT_MS = 230
PY_WORKER_REUSE_MS = 110
# [spark]/[ref] The writer thread runs ahead of the worker by what the socket buffers hold (BufferedOutputStream +
# the kernel's localhost TCP buffers): the codegen stage below the node ends that long before the task's Python
# work does (local: 4.6-9.2 MB at 163 bytes per row). It reports its duration twice (the batching iterator asks
# its input `hasNext` twice at the end; WholeStageCodegenExec adds the pipeline's time at each `false`).
PY_PIPE_BUFFER_BYTES = 7 * MiB
# [ref] The URL functions of the native fix, per value: lower(url_decode(parse_url(page_url, 'QUERY', name))) on
# a ~150-character URL, in a Project that isn't code-generated (ParseUrl is a CodegenFallback): local G vs Z,
# 1,474 ns per input row and column, 1,585 per row through the Project (3,720,382 of the 4,000,000). ParseUrl
# parses the whole URL (java.net.URI) for each call.
PARSE_URL_DECODE_NS = 1_585
# [ref] The release's row function (utm_param: urlsplit + parse_qs + lower, CPython 3.11): 3,900 ns per call.
UTM_PARAM_PY_NS = 3_900

# ============================================================================ results to the driver, driver-side work

# [spark] spark.task.maxDirectResultSize: a larger task result is stored in the executor's BlockManager
# (taskresult_<tid>) and fetched by one of the driver's TaskResultGetter threads (spark.resultGetter.threads);
# spark.driver.maxResultSize aborts the job once the results' total passes it.
MAX_DIRECT_RESULT_BYTES = 1 * MiB
RESULT_GETTER_THREADS = 4
MAX_RESULT_SIZE_BYTES = 1 * GiB
# [ref] executeCollect's task result per row: the rows as UnsafeRows (8-byte null bitset + 8 bytes per field +
# a 4-byte length), compressed with LZ4: 28.41 bytes per row for the five customer_daily_activity columns
# (customer_id, events, spend, first_seen, last_seen), spend null in 70 % of the rows (local R: 16 tasks of
# 125,000 rows, 3.55 MB each). A non-null double, which LZ4 can't shrink, in place of a zero word: +8 bytes.
COLLECT_REF_ROW_BYTES = 28.41
COLLECT_REF_NULL_SPEND = 0.70
COLLECT_DOUBLE_BYTES = 8.0
# [norm] Encoding the rows (UnsafeRow copy + LZ4 at ~500 MB/s per core), per uncompressed byte.
COLLECT_ENCODE_NS_PER_BYTE = 2.0
# [ref] Serializing a large DirectTaskResult on the executor: 3-6 ms per 3.55 MB (local R).
RESULT_SER_NS_PER_BYTE = 1.4
# [ref] An indirect result, from the end of the task's run to the driver's TaskGettingResult: the MemoryStore
# put, its block status reported to the driver, the StatusUpdate (local: 6-15 ms per 3.55 MB when a getter
# thread was free; ref07: 35-114 ms per 9.3 MB). The executor's core is free from the StatusUpdate on.
RESULT_PUT_MS = (3, 12)
RESULT_PUT_NS_PER_BYTE = 3.0
# [ref] The fetch: the first one from an executor opens a connection to its BlockManager (local: "Successfully
# created connection ... after 46 ms"; ref07's first fetches 57-136 ms per 9.3 MB), then 12-27 ms per 3.55 MB
# (local), deserialization on the driver included.
RESULT_FETCH_CONNECT_MS = (20, 60)
RESULT_FETCH_FIXED_MS = (2, 6)
RESULT_FETCH_MBPS = 200
# [ref] The driver after a non-Arrow toPandas job (collectToPython): decoding every row into the result array
# before the SQL execution ends (local R: 135 ns per row, job end -> SQLExecutionEnd), then, in Python, reading
# the pickled rows from the JVM's socket into Rows and pandas.DataFrame.from_records (25,261 ns per row, SQL end
# -> DataFrame). Driver-side costs measured on the local box are used unscaled (as the Python costs, ADR-061).
COLLECT_DECODE_NS_PER_ROW = 135
TOPANDAS_PY_NS_PER_ROW = 25_261
# [ref] createDataFrame of a pandas DataFrame without Arrow, in the Python driver: records, schema inference over
# every row, toInternal, pickling the batches to the JVM (local R: 19,287 ns per row, median of two rounds).
CREATE_DATAFRAME_PY_NS_PER_ROW = 19_287
# [ref] The engagement score of CRM-2290 (pandas `apply(engagement_score, axis=1)`: 14,009 ns per row, local R)
# and its tiers (`pd.cut`, vectorized: 156 ns per row).
ENGAGEMENT_APPLY_PY_NS = 14_009
ENGAGEMENT_TIERS_PY_NS = 156
# [norm] The same score in Spark (four CASE WHENs, least, code-generated), per row.
ENGAGEMENT_NATIVE_NS = 60.0
# [spark] parallelize's batches (`min(len // numSlices, 1024)` rows, pickled per batch).
PICKLE_BATCH_ROWS = 1_024
# [ref] Pickled bytes per row of the score table (customer_id, events, spend, score, tier) in those batches:
# 30.54 (a 14,902 KiB task for 499,712 rows, local R; spend null in 70 % of the rows); a float (BINFLOAT, 9 bytes)
# instead of None: +8.
PICKLE_REF_ROW_BYTES = 30.54
PICKLE_DOUBLE_BYTES = 8.0
# [ref] What else a task's serialized form holds (the toPandas tasks: 9,741 bytes, local).
TASK_BASE_BYTES = 9_700
# [spark] TaskSetManager.TASK_SIZE_TO_WARN_KIB: "Stage N contains a task of very large size", once per stage.
TASK_SIZE_WARN_BYTES = 1000 * 1024
# [ref] Deserializing a task that carries its data (44-55 ms for the 14.9 MB tasks against 2-18 ms, local).
TASK_DESER_NS_PER_BYTE = 2.7
# [norm] A LaunchTask message from the driver's endpoint to the executor (10 GbE, one stream).
TASK_LAUNCH_MBPS = 110
# [ref] The driver serializing such a task before it launches the next (TaskSetManager.resourceOffer: the launch
# times of the 14.9 MB tasks 9-27 ms apart, local).
TASK_SERIALIZE_NS_PER_BYTE = 1.4
# [ref] Per row of a createDataFrame slice: the Python worker re-pickling the rows (PythonRDD of
# _to_java_object_rdd: `PythonRunner: Times` finish 986-1,077 ms per ~500,000 rows, local) and, on the task
# thread, Pyrolite unpickling + makeFromJava (Executor CPU Time 693-749 ms per ~500,000 rows with the Parquet
# writer); the two overlap (the worker runs ahead of the task thread).
PY_RDD_NS_PER_ROW = 2_000
LOCAL_ROWS_JVM_NS_PER_ROW = 1_400

# ============================================================================ PySpark RDD API (Phase 2 tiny app)

# Order of magnitude from ref08 job 0 (same API on the same Spark).
PY_NS_PER_RECORD_MAP = 2_700  # Python lambda + PairwiseRDD batching, per input record
PY_NS_PER_RECORD_REDUCE = 9_000  # Python merge of (key, count) pairs, per shuffled record
PY_JVM_CPU_SHARE = 0.11  # JVM task-thread CPU / run time: the work runs in the Python worker process
PY_WORKER_MS = {"cold": 260, "warm": 140}  # per-task Python worker hand-off (fork on first use, then reuse)
PY_DESERIALIZE_MS = {"cold_jvm": 480, "cold_stage": 210, "warm": 9}  # first task per core / new stage / later
PY_SCHEDULER_OVERHEAD_MS = (18, 45)  # launch RPC + status update, uniform range
PY_SHUFFLE_WRITE_FIXED_MS = 32  # open, fsync, index file commit
PY_SHUFFLE_WRITE_BPS = 150e6
PY_NETWORK_BPS = 90e6  # one remote fetch stream
PY_REMOTE_FETCH_LATENCY_MS = 4
PY_HOST_SPEED_SIGMA = 0.05
PY_TASK_NOISE_SIGMA = 0.08

# --------------------------------------------------------------------------- YARN preemption, lost shuffle files
# [hadoop] ProportionalCapacityPreemptionPolicy defaults (yarn.resourcemanager.monitor.capacity.preemption.*):
# monitoring_interval 3 s, max_wait_before_kill 15 s, natural_termination_factor 0.2 (ref12 on the reference
# cluster: the youngest container killed 17 s after the other queue asked)
PREEMPTION_INTERVAL_MS = 3_000
PREEMPTION_MAX_WAIT_MS = 15_000
PREEMPTION_NATURAL_TERMINATION = 0.2
# [spark] DAGScheduler.RESUBMIT_TIMEOUT, spark.stage.maxConsecutiveAttempts, spark.shuffle.io.retryWait,
# spark.reducer.maxSizeInFlight (and a FetchRequest's target size: a fifth of it)
RESUBMIT_TIMEOUT_MS = 200
MAX_CONSECUTIVE_STAGE_ATTEMPTS = 4
SHUFFLE_RETRY_WAIT_MS = 5_000
MAX_BYTES_IN_FLIGHT = 48 * MiB
FETCH_REQUEST_BYTES = 48 * MiB // 5
# [ref] ref12: a request to a dead executor (closed port, IsExecutorAlive to the driver) until the task thread
# throws FetchFailedException: tens to ~150 ms; the failed stage's StageCompleted 4-6 ms after its first one
FETCH_FAILURE_MS = (8, 150)
FETCH_FAIL_STAGE_MS = (3, 8)
# [norm] one fetch connection's throughput (a request in flight when its executor dies)
FETCH_STREAM_MBPS = 110
