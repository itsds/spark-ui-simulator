# Architecture

## Pipeline

```
scenarios/<id>/scenario.yaml + apps/<workload>.py
   cluster (YARN nodes, executors, cores, memory), Spark configs,
   tables (schemas, file layout, key distributions), the DataFrame queries,
   per run: date, data changes, fault injections, seed
        │
        ▼
 planner     DataFrame code → physical plan (Spark 3.5 operators, AQE query stages,
             codegen stages) → stage pipelines per query stage
             → RDD lineage, operation scopes, call sites, SQL plan events
        │
        ▼
 cost model  per-task work from data: input bytes/rows, shuffle bytes/records,
             CPU time, spill (partition size vs execution memory), GC (heap
             pressure), (de)serialization, fetch wait, scheduler delay
        │
        ▼
 scheduler   discrete-event simulation of executors and cores on YARN:
             task launch/finish times, locality waits, failures and retries,
             executor loss, speculation, dynamic allocation
        │
        ▼
 eventlog    Spark 3.5 JsonProtocol events, one JSON object per line
             (+ yarnlogs: per-container stdout/stderr that match the run)
        │
        ▼
 event-logs/application_<clusterTs>_<seq>_1[.zstd]
        │
        ├──► Spark History Server 3.5.9      http://localhost:18080   ← the UI you debug in
        ├──► mock YARN NodeManager logs      http://localhost:8042    ← executor stdout/stderr links (yarn-logs/)
        └──► scenario portal                 http://localhost:8000    ← tickets, hints, solutions
```

## The eventlog layer (built in Phase 2)

```
generator (apps/, later sched/)          sparksim.eventlog
  task-level facts only:                   Timeline       sorts by simulated time, builds events at emission
  TaskMetrics, outcome, touched zeros,  →  DriverLedger   adds the driver's bookkeeping: running accumulator Value,
  SQL metric updates, IDs (IdAllocator)                   task-metric IDs, StageCompleted accumulables
                                           events/common  one dataclass per JsonProtocol type, key order = field order
                                           jsonfmt + io   Jackson-identical bytes → application_<ts>_<seq>_<attempt>
```

Proof: every reference line round-trips byte for byte (ADR-010), and the
ledger re-derives every real accumulable (ADR-011, EVENT_LOG_FORMAT.md §5.1).

## The simulation engine (built in Phase 3)

```
apps/<app>.py  AppSpec: cluster, executor sizing, input datasets, queries = PySpark-like DataFrame code (sql/)
      │
      ▼
model/   cluster.py   racks, NodeManagers (+ other tenants' load), container sizing, YARN placement, registration
         hdfs.py      files, 128 MiB blocks, rack-aware replicas, Parquet row groups, a streaming sink's day
                      (micro-batches of small files, footers); the NameNode's directory limit
         files.py     Spark's scan planning: maxSplitBytes, splitFiles, Next Fit Decreasing, preferred locations
         workload.py  StageSpec = sources → operators (rows, bytes, CPU, memory) → sink; KeySpace
         shuffle.py   block matrices records[map, reducer], local/remote reads, AQE coalescing
cost/    calibration.py ([ref]/[norm] constants), model.py: one task's phases → TaskMetrics
sched/   sim.py (event heap, signals, generator processes), scheduler.py (TaskSchedulerImpl + TaskSetManager:
         delay scheduling, executor loss, abort at spark.task.maxFailures, speculative execution with kills that
         take effect when the executor acts)
engine/  runtime.py   the driver: executors register, one AdaptiveExecution per query, its query stages → jobs,
                      skipped stages, SQL events and driver metrics, write → new HDFS files; executor loss
                      (disconnect → loss reason → ExecutorLostFailure, re-run), broadcasts, MapOutputTracker epoch;
                      a failed job (DAGScheduler abort, AQE cancels its siblings) fails the query, the PySpark
                      driver and the YARN attempt; run_attempts() runs the next attempt (ADR-041)
         yarn_am.py   YARN in the simulation (Phase 5): RM grants at NodeManager heartbeats (absolute asks,
                      over-allocation), Spark's YarnAllocator loop (200 ms doubling to 3 s), container launch,
                      NodeManager memory monitor (pmem kill, Hadoop diagnostics), completed containers → reasons
         dynalloc.py  ExecutorAllocationManager + ExecutorMonitor (backlog ramp-up 1,2,4,8…, idle timeout)
         fetchfail.py FetchFailed messages and fetch-error log lines from a stage's plan and RDD lineage
         emit.py      heartbeat-sampled executor metrics; events via Timeline + DriverLedger
model/   memory.py    container RSS: committed heap (G1 growth) + native footprint vs the container size
         g1.py        G1 under heap pressure: eden, young factor, evacuation failures, full-GC share and pause
                      from what the old generation holds (ADR-066)
         memo.py      a UDF's static result cache per executor JVM: entries after n rows, heap, work per row
```

## The YARN container logs (built in Phase 5)

```
AppRun records (log, yarn_log, task_records, broadcasts)
      │
      ▼
yarnlogs/  executor.py  one executor's stderr: start-up, per task Got assigned / Running / broadcast fetch /
                        codegen / Reading File path / ShuffleBlockFetcherIterator / Parquet writer + commit /
                        spill / Finished, then "Driver commanded a shutdown" or "RECEIVED SIGNAL TERM"
           gclog.py     one executor's stdout with -verbose:gc: its G1 log from the same heap state (ADR-066)
           driver.py    the AM container's stderr = the driver log: AM + SparkContext start-up, YarnAllocator,
                        executor registrations, DAGScheduler / TaskSetManager lines, executor loss, dynamic
                        allocation, shutdown (+ what the driver logs in reaction to executors: block updates,
                        map-status requests)
      │
      ▼
yarn-logs/<appId>/<containerId>/{stdout,stderr}  ──►  services/nm-logs (mock NodeManager, :8042)
                                                       ◄── History Server executor links
                                                           (spark.history.custom.executor.log.url)
```

Lines are placed on the simulated clock: a task's lines sit between its launch and finish, tasks of a
stage that wait for the first one's broadcast fetch and code generation log after it, and a killed
container writes nothing after its SIGTERM. Inside a task the order follows the code path and its cost
breakdown: shuffle fetch, committer set-up, each sorter's spills while it fills, the shuffle writer's spills
while the map output streams in (`ShuffleExternalSorter: Task … on Thread …`), then the Parquet writer once
the sort before the write has consumed its input. Each task runs on a thread of the executor's cached task
launch pool (`task_threads`), so concurrent tasks log different thread ids and idle threads are reused (ADR-034).

## The SQL layer (built in Phase 4)

```
sql/  dataframe.py  read / where / select / join / group_by().agg() / write_parquet → logical plan;
                    planner: filter pushdown + isnotnull inference, column pruning, BHJ vs SMJ, exchanges, sorts,
                    partial/final aggregation, planned-write sort. Re-entrant: AQE re-plans around finished stages
      aqe.py        AdaptiveSparkPlanExec: createQueryStages, CoalesceShufflePartitions (AQEShuffleRead),
                    ColumnarToRow, CollapseCodegenStages, re-planning, final plan; query stage → engine StageSpec
      nodes.py      operators: node names, simple strings, explain fields, SQL metric maps (definition order)
      explain.py    explain("formatted") = physicalPlanDescription
      planinfo.py   SparkPlanInfo, metric accumulator ids allocated lazily in pre-order
      scopes.py     RDD scopes + lineage from execute()/produce() call order (stage DAG boxes)
      metrics.py    per-task SQL metric updates from the cost model's per-operator work; driver-side updates
```

Node identity is modelled on purpose: a node keeps its metric ids and its explain operator id for as long as
the same object stays in the plan, and rules that change a child copy the node, as Catalyst's `makeCopy` does.
That is what makes the AQE updates match real logs (ADR-018).

Data flows forward only: a write stage creates files on the simulated HDFS
(first replica on the writer's host), and later queries plan their scans from
those files, so task counts, input sizes and locality downstream follow from
what upstream wrote.

## The realism rules ("numbers must make sense")

1. **Conservation.** Rows and bytes flow through operators. The shuffle write
   of a map stage equals the total shuffle read of its reduce stage. The
   output rows of one operator are the input rows of the next. Tests enforce
   this.
2. **Time is simulated, not invented.** A task's launch time is when a core
   became free. Its duration is the sum of its modeled phases. A stage ends
   when its last task ends, and a job ends when its last stage ends.
3. **One source per metric.** We write only what Spark itself writes (task
   metrics, accumulator updates, executor metric peaks, plan info). Every
   total is derived by the History Server.
4. **Seeded, physically plausible variance.** Per-task lognormal noise (small
   sigma), per-host speed factors, GC jitter. No uniform random numbers on
   output fields.
5. **Calibrated constants in one place.** Throughput and overhead constants
   (scan MB/s per core, shuffle write/read rates, serialization cost, GC
   behavior) live in `src/sparksim/cost/calibration.py`. Each constant carries
   a note on where it came from: a reference run or a cited production norm.
6. **Causes, not symptoms.** Faults change inputs to the simulation
   (distribution, config, node health, memory), and the UI symptoms follow.

## YARN specifics we model

- App IDs `application_<clusterTimestamp>_<seq>`, attempt ID `1`; cluster
  deploy mode (the driver runs in the ApplicationMaster container).
- Container IDs `container_e<epoch>_<clusterTs>_<seq>_<attempt>_<n>` (the RM
  epoch after work-preserving restarts; HA cluster id as `CLUSTER_ID`),
  NodeManager hosts and ports in the executor attributes and log URLs. Container
  numbers follow the RM's grants, including the extra containers YARN's
  absolute asks over-allocate and Spark releases unused.
- Executor log links open generated container logs through a mock NodeManager
  log server (`services/nm-logs`), via the History Server's
  `spark.history.custom.executor.log.url` (verified on HS 3.5.9, driver row included).
- Executor loss in YARN's wording: physical-memory kills from the container
  memory model (`spark.executor.memoryOverhead` vs the JVM's native footprint;
  exit status -104, SIGTERM 143, Hadoop's diagnostics), "Container from a bad
  node" for other exits, ExecutorLostFailure for the running tasks, a
  replacement container; dynamic allocation with the external shuffle service
  (idle executors: "Executor killed by driver.").
- A job whose task index fails `spark.task.maxFailures` times is aborted: the stage and the job fail, running
  attempts are killed ("Stage cancelled: …"), AQE cancels the query's other jobs, the PySpark driver exits with
  status 1, the AM reports FAILED and YARN runs attempt 2 (`<app>_2`, `container_…_02_…`); the History Server
  lists both attempts (ref10/ref11, ADR-040/041).
- Native memory a UDF holds outside the heap (`Func.native_bytes`, per task or per JVM) counts in the container's
  RSS; `--jars` / `--files` are localized by each NodeManager before the app's first container there.
- `spark.yarn.exclude.nodes`: the AM's excluded node list, so the RM grants no container on those hosts.
- Speculative execution (`spark.speculation`): copies of slow tasks on other hosts, the losers killed
  ("another attempt succeeded", "Stage finished"), as in the real two-NodeManager capture `ref09`.
- Environment tab: the full Hadoop 3.3.6 configuration (~1,000 keys) with the
  production site files, the cluster's spark-defaults, JDK 17 system properties
  and the real Spark 3.5.9 classpath.
- Without the external shuffle service (`spark.shuffle.service.enabled=false`) an executor's map output dies with
  it: Resubmitted map tasks, FetchFailed (ExecutorDeadException), the failed stage attempt, the DAGScheduler's stage
  attempts over the missing partitions (a skipped stage's first run is attempt 1), as in ref12 (ADR-043/044).
- YARN preemption (`yarn_preemption` fault): the CapacityScheduler's policy takes the app's youngest containers in
  rounds (exit status -102, "was preempted.", not the app's fault), and the queue has no room for replacements.
- Not yet: node-local container requests, queue limits and the RM's queue view, push-based shuffle.

## Scenario packaging (built in Phase 6)

Each incident scenario generates **two applications**: the last good run of
the job and the bad run. On-call reality is "it took 6 min yesterday and
1.6 h today", and comparing the two is part of the skill (ADR-006).

```
scenarios/01-join-skew/
  scenario.yaml   job (workload, cluster, executors, --conf) + runs (last_good, incident: params, data, faults)
  ticket.md       what the on-call engineer is told (symptom only)
  hints.md        progressive hints (where to look, not the answer)
  solution.md     root cause, click path, evidence numbers, fix, 60-second interview answer
```

```
scenario.yaml ──► sparksim.scenario.schema   pydantic models: units (16g, 6m30s), run roles, fault types
      │
      ▼
apps/<workload>.py   WORKLOAD: params (dt), datasets(params) = the usual input data (files, sizes,
      │              key distributions per column, partitions of a partitioned table), queries(params,
      │              datasets) = DataFrame code (the planner prunes partitions with the scan's PartitionFilters)
      ▼
sparksim.scenario    the run's data overrides, then its faults (faults.py) → engine.runtime.AppSpec
      │              key_skew → KeySpace.hot / .zipf of a dataset column   (shuffle partition sizes)
      │              duplicate_keys → a dimension's rows per key, files,   (a join's output per matched row,
      │                schema (KeySpace.rows_per_key / rows_per_match)      everything downstream of it)
      │              small_files → a day written by a streaming sink:      (the driver's listing, splits of
      │                files per micro-batch, sizes, names, footers,        ~46 files, file opens, footer
      │                per-column encoding (InputDataset.stream)            reads, shuffle blocks downstream)
      │              config → --conf / executor sizing                     (whatever Spark reads)
      │              slow_node → Host.cpu/disk/net factors                 (every task on that host, its JVM
      │                                                                     start-up, codegen, deserialization)
      │              memory_pressure → native memory per running task      (container RSS → pmem kills)
      │              executor_killed → SIGKILL at a time                   (exit 137 → ExecutorLostFailure)
      │              yarn_preemption → the RM takes containers back        (exit -102, lost shuffle files)
      ▼
engine → event log (+ container logs) per run: `sparksim generate <id>` writes all of them
```

Hot keys go to the partition Spark's hash partitioning picks
(`model/murmur3.py`: `pmod(Murmur3Hash(key, 42), n)`, checked against PySpark), Zipf
heads rank by rank, the tail by its second moment. A partition's size decides its
task's work and, against the task's execution memory, its spill (each sorter or
aggregation map spills its own share, `cost.model._spill_group`). A map task that writes more than 200
reduce partitions does so through Spark's UnsafeShuffleWriter, whose ShuffleExternalSorter buffers the
serialized output in execution memory: its peak counts in the task's Peak Execution Memory, and a map task
whose output outgrows the task's memory spills in the writer too (`cost.model._shuffle_sorter`, ADR-039).

A join's build side is unique on its key unless the data says otherwise (`KeySpace.rows_per_key`): then its
shuffle partitions hold its rows per key (`model.shuffle.dimension_row_shares`), and a sort-merge join outputs
`rows_per_match` rows per matched streamed row, spread a little between reduce partitions
(`fanout_weights`), each extra row costing the join `SMJ_EXTRA_OUTPUT_NS_PER_ROW` (ADR-049). The SMJ buffers
a key's matches on the heap (no spill, as on Spark 3.5.9); whatever follows it (the write's sort, the write,
later reads of the output) sees the multiplied rows.

Small files cost per file, as on Spark 3.5.9 (ADR-051): `spark.read` lists the directory on the driver before the
query starts (`FILE_LISTING_MS_PER_FILE`, the planning gap and the `It took N ms to list leaf files` line; the
scan's `metadata time` is only the index's lookup); the scan packs files into splits by size + `openCostInBytes`
(`model/files.py`), and each file a task opens costs an open, its footer (`HdfsFile.footer`) and a reader's
set-up; every map task writes a block per reduce partition. The per-file cost is a lower bound (ADR-053).

A write partitioned by a second column (`WriteSink.partition_dirs`, Scenario 15) writes one file per directory each
task holds (ADR-054): a task reading a shuffle hash-partitioned on the partition columns holds the values Murmur3
puts in its reducers (`repartition(cols)`, shuffle origin `REPARTITION_BY_COL`; AQE coalesces it, never
`REPARTITION_BY_NUM`), any other task a sample of the day. Every file after a task's first costs a Parquet writer
and an HDFS create; `maxRecordsPerFile` splits a directory's rows into `.c000`, `.c001`, ...; the driver's job
commit costs per file.

A DataFrame is a plan: every action plans and runs its whole lineage again, as Spark does (Scenario 13).
`DataFrame.cache()` registers a `sql.nodes.CachedRelation` with its own `AdaptiveExecution` (ADR-056, ADR-057).
The first query that contains it runs that cached plan inside its own SQL execution (inner jobs,
`SQLAdaptiveSQLMetricUpdates`), then a build job whose tasks (`CacheSink`) store their partition in their
executor's MemoryStore (`CachedBlock`: bytes from the columns' stats sizes, batches of 10,000 rows). Later queries
read it through `TableCacheQueryStage` / `InMemoryTableScan` (`CacheSource`: one task per block, `PROCESS_LOCAL`
on the executor that holds it, through the TaskScheduler's executor-level locality). Cached bytes reduce the
tasks' execution memory and show as storage memory in the executor metrics. A cache that would outgrow an
executor's storage region is refused (eviction and disk blocks are not modelled); `unpersist` posts
`UnpersistRDD` and frees the blocks.

Python UDFs (`sql.expr.PythonUDF`, Scenario 10, ADR-059, ADR-060) are planned as `ExtractPythonUDFs` does: a
Project with UDFs becomes `Project(pythonUDF<i> AS …) → EvalPython → Project(pruned row)`. `EvalPython` prints as
`BatchEvalPython` / `ArrowEvalPython`, isn't code-generated (the codegen stage splits around it), and takes its three
metric ids eagerly. Its cost is a `python` op (`model.workload.PythonCost`): bytes pickled or Arrow-encoded each
way, the worker's wall time per row, GC, and the task thread's own CPU for rebuilding rows. The worker's time adds to
the task's run time, not to its Executor CPU Time. The first Python task on each executor core forks a worker
(boot + init), later ones reuse one; the executor log gets a runner's `Times:` line per task. A Project with a
`CodegenFallback` expression (`parse_url`) is not code-generated either.

GC follows the heap's occupancy (Scenario 08, ADR-065, ADR-066). `model.g1.pressure` takes what an executor's old
generation holds (the JVM's base, the MemoryStore's blocks, the running tasks' execution pages as whole humongous
regions, and what user code retains) and gives G1's eden, the young GC factor and, once eden has no room, the share
of time in full GCs (an allocation failure every `(heap − live) / fill`, two full compactions each, priced per GiB
and per small object). A task's GC Time gets its executor's share at launch, the same for every task in the JVM: a
task's GC Time is the JVM's pauses in its window. A UDF with `Func(cache=StaticCache(...))` keeps every distinct
argument in a static map of its JVM: the runtime logs the rows each task passes to it (`AppRun.memo_log`), and
`AppRun.retained_heap(executor, t)` is the map's bytes and objects then, which Spark's memory manager doesn't see.
When the heap can't hold a task's grant next to them, the task gets what fits in whole pages, logs
`TaskMemoryManager: Failed to allocate a page` and spills (`cost.model`, `TaskResult.page_failures`).

Driver-side work (Scenario 11, ADR-062, ADR-063): `df.to_pandas(...)` (an `LCollect`) and a write over
`spark.create_dataframe(...)` (an `LLocalRows`) run as `sql.aqe.StaticExecution`s, since a plan with no exchange
isn't adaptive (one plan, no update). A collect's tasks end in a `ResultSink(collect=True)` whose result bytes grow
with their rows; a result above 1 MiB is indirect: the TaskScheduler frees the core at the StatusUpdate and one of
four getter threads (`AppRun._on_result`) fetches it, posting TaskGettingResult. Every result counts against
`spark.driver.maxResultSize`. Between queries the Python driver's work (`AppRun.driver_work`: toPandas'
conversion, the script's own per-row work, `createDataFrame`) takes simulated time with no job running, so it shows
only as a gap. `createDataFrame`'s tasks carry their pickled rows (`TaskResult.task_bytes`: launch serialization,
deserialization, the driver's large-task WARN) and each one runs a Python worker.

## The portal and the one-command stack (built in Phase 7)

```
                        ┌─ sparksim prepare ─ plan_apps: every run of every scenario → one app id (shared runs
                        │                     once); fingerprint = sha256(job + run in scenario.yaml, simulator
                        │                     source); generate what is missing/stale → event-logs/ + yarn-logs/
                        │                     + event-logs/.sparksim-manifest.json (hidden: HS skips it)
sparksim up  ───────────┼─ services/nm-logs/server.py       :8042   (subprocess, build/logs/nm-logs.log)
(no Docker)             ├─ services/history-server/run.sh    :18080  (subprocess, build/logs/history-server.log)
                        └─ sparksim.portal (thread)          :8000
docker compose up       the same four as services: generate (runs once, exits), history-server
                        (apache/spark:3.5.9-java17), nm-logs and portal (the simulator image, Dockerfile);
                        named volumes event-logs + yarn-logs
```

The portal (`sparksim/portal/`, standard-library HTTP server) renders each scenario's `ticket.md`,
`hints.md` (one hint per `<details>` block) and `solution.md` with markdown-it-py on every request, so
edits show without a restart. It links every run into the History Server (`/history/<app>/1/jobs/`, stages,
SQL, executors, environment) and polls its own `/api/status`, which combines the manifest (generated?
being generated?), the History Server's application list (listed yet?) and whether the log server answers.
Hints revealed, the learner's notes and the solution reveal live in the browser's localStorage. The portal
never shows a metric: every number is read in the History Server (ADR-031). `scripts/stack_check.py`
checks a running stack the way a learner uses it.

## Testing strategy

- **Unit:** conservation invariants, scheduler correctness (no core runs two
  tasks at once, no task before its parent stage completes), determinism
  (same hash every run).
- **Format:** synthetic events checked field-by-field against real events in
  `reference/` for the same event types.
- **Integration:** start History Server 3.5.9, load the generated log, assert
  there are no replay errors, and query `/api/v1/applications/...` to check
  the values match the model and each scenario's `solution.md` evidence.
- **Visual smoke:** Playwright opens key pages (Jobs, Stage detail, Executors,
  SQL) and saves screenshots for review.
