# Decision log (ADRs)

Append new decisions at the bottom. Don't rewrite old ones; supersede them.

---

## ADR-001 — Render with the real Spark History Server from synthetic event logs

- **Date:** 2026-11-03
- **Status:** accepted
- **Context:** The first idea was a static HTML replica of the Spark UI. The
  owner then made the requirement explicit: "production-level Spark UI at any
  cost without any compromise in my learning". A running local server is fine.
- **Decision:** Generate Spark event logs and render them with the real
  History Server. Build no UI of our own except a small scenario portal.
- **Consequences:** Every page, sort, tooltip, DAG, timeline and REST endpoint
  is the real thing. The hard part moves to producing event logs that are
  valid and internally consistent. That needs reference logs and round-trip
  tests (Phases 1–2).

## ADR-002 — Target Apache Spark 3.5.9, YARN cluster mode

- **Date:** 2026-11-03
- **Status:** accepted
- **Context:** The owner targets Spark on YARN. The 3.5 line is still the most
  common in YARN production estates (EMR, CDP, on-prem Hadoop). 3.5.9 is the
  latest 3.5 patch on PyPI as of this date.
- **Decision:** Event logs follow the Spark 3.5 JsonProtocol and are rendered
  by History Server 3.5.9. YARN cluster deploy mode.
- **Revisit:** History Server 4.x can usually read 3.5 logs. Rendering the same
  logs on 4.x is an optional later phase.

## ADR-003 — Simulation-first metrics

- **Date:** 2026-11-03
- **Status:** accepted
- **Decision:** All metrics come from workload model → cost model → scheduler
  simulation, seeded. Faults are injected as causes. See `ARCHITECTURE.md`
  ("realism rules").
- **Consequences:** Adding a scenario means describing a workload and a fault,
  not writing numbers. The cost model needs calibration.

## ADR-004 — Project memory lives in the repo

- **Date:** 2026-11-03
- **Status:** accepted
- **Context:** The owner works across several Claude sessions. A
  session-specific memory tool (agent-memory plugin) failed to connect in the
  founding session.
- **Decision:** `CLAUDE.md` + `docs/ROADMAP.md` + `docs/SESSION_LOG.md` +
  this file are the memory. They travel with every clone and Claude Code loads
  `CLAUDE.md` automatically.

## ADR-005 — Structured Streaming deferred

- **Date:** 2026-11-03
- **Status:** accepted
- **Decision:** Batch only (Spark Core + SQL/DataFrame). The Streaming tab and
  scenarios are in the backlog.

## ADR-006 — Each incident scenario ships a "last good run"

- **Date:** 2026-11-03
- **Status:** accepted
- **Decision:** Each scenario generates a healthy previous run of the same job
  alongside the bad run, so the investigation can compare the two the way
  real on-call does.

## ADR-007 — Toolchain

- **Date:** 2026-11-03
- **Status:** accepted (finalized in Phase 1)
- **Decision:** Python 3.11 managed by `uv`. Generator package `sparksim`.
  Real PySpark 3.5.9 only for capturing reference logs and for running the
  History Server locally (its bundled Spark distribution has
  `start-history-server.sh`, `spark-class` and the `spark-yarn` jar).
  **JDK 17** everywhere (`scripts/env.sh` picks it). History Server via
  `services/history-server/run.sh`, or Docker Compose (`apache/spark:3.5.9-java17`).
- **Evidence:** JDK 21 runs plain Spark 3.5.9 jobs but **breaks Arrow**:
  pandas UDFs, `mapInPandas` and Arrow `toPandas` fail with
  `UnsupportedOperationException: sun.misc.Unsafe or java.nio.DirectByteBuffer.<init>(long, int) not available`.
  Spark 3.5 officially supports Java 8/11/17 only.
- **Not verified:** the Docker Compose path (the cloud dev container has no
  Docker daemon). The image tag exists on Docker Hub.

## ADR-008 — Reference logs come from real YARN in cluster mode

- **Date:** 2026-11-03
- **Status:** accepted
- **Context:** `local-cluster[...]` mode was tried first. Its teardown in
  3.5.9 races and logs dozens of bogus `ExecutorRemoved` events ("Shutdown
  hooks cannot be modified during shutdown") for executors that never
  existed. It also lacks every YARN-specific field (container IDs,
  NodeManager log URLs, executor attributes, YARN exit codes).
- **Decision:** Capture reference logs with `spark-submit --master yarn
  --deploy-mode cluster` on a single-node Hadoop 3.3.6 cluster (HDFS + YARN,
  `reference/yarn/`). Spark jars come via `spark.yarn.archive`, the
  physical-memory check is on, and container logs are retained and copied to
  `reference/yarn-logs/`. `local-cluster` stays available
  (`REF_MODE=local-cluster`) as a fallback for machines without Hadoop.
- **Consequences:** Reference logs are exactly what a YARN production
  cluster writes, except for single-node artifacts (one host, all shuffle
  reads local), listed in `EVENT_LOG_FORMAT.md` §8.

## ADR-009 — Reference artifacts are committed uncompressed

- **Date:** 2026-11-03
- **Status:** accepted
- **Decision:** Commit `reference/event-logs/*` (plain JSON lines, about 10 MB
  total) and `reference/yarn-logs/**` (container stdout/stderr) uncompressed,
  so sessions can grep them directly. Git compresses them in its object store.
  Generated scenario logs (`event-logs/`) are never committed.

## ADR-010 — Typed event model, strict parser, byte-identical round trip

- **Date:** 2026-11-03
- **Status:** accepted
- **Context:** The History Server only shows what is in the event log, and it
  silently ignores or mis-renders fields that are slightly wrong (string vs
  number, a missing optional key). We need proof that our writer emits exactly
  what Spark 3.5 emits.
- **Decision:** One dataclass per Spark type and event (`sparksim/eventlog/`).
  The JSON key and field order are declared on the field (`jf("Stage ID")`), and
  a generic codec maps dataclasses to JSON and back. The parser is strict: an
  unknown key, a missing key or a wrong scalar type raises `DecodeError`.
  `jsonfmt.dumps` reproduces Jackson's bytes (compact, raw UTF-8, upper-case
  `\uXXXX`). The test: parse each of the 3,327 lines in the reference logs, then
  re-serialize it. The result must be **byte-identical**.
- **Consequences:** A field Spark writes but we don't model fails the round trip,
  so nothing can be dropped silently. Events no reference log contains yet
  (`StageExecutorMetrics`, `SQLAdaptiveSQLMetricUpdates`) are marked unverified
  until a capture includes them.

## ADR-011 — The driver's bookkeeping is derived, never supplied

- **Date:** 2026-11-03
- **Status:** accepted
- **Context:** Some event fields are pure driver bookkeeping: accumulator
  `Value` (a running total), which zero-valued accumulables are listed,
  task-metric accumulator IDs, and the stage accumulables in `StageCompleted`.
  If generators wrote them by hand they would drift from the task data
  (non-negotiable 2).
- **Decision:** `DriverLedger` derives them the way `DAGScheduler` does.
  Generators supply only task-level facts: `TaskMetrics`, the set of "touched"
  zero metrics, SQL metric updates, and IDs from `IdAllocator`. `Timeline`
  builds each event at emission time, so running totals follow log order. The
  golden test re-derives all 26,719 accumulables in the reference logs and
  matches every one (EVENT_LOG_FORMAT.md §5.1).
- **Consequences:** Phases 3–4 (scheduler, SQL metrics) emit events through the
  ledger and never compute `Value` or stage totals themselves.

## ADR-012 — The Phase 2 tiny app is a stand-in micro model

- **Date:** 2026-11-03
- **Status:** accepted; partly superseded by ADR-013 (its rates now live in `cost/calibration.py`)
- **Context:** Phase 2 needs a synthetic app before the cost model and the
  scheduler exist. Non-negotiable 2 forbids hand-typed metrics.
- **Decision:** `sparksim/apps/tiny.py` copies the structure of the real ref08
  job 0 (same PySpark RDD API, so RDD lineage, call sites, properties and
  accumulable sets are grounded). Its numbers come from an explicit workload
  (records, keys, bytes per record), a few rates of ref08's order of magnitude,
  seeded lognormal noise and a greedy slot scheduler. Tests enforce
  conservation, no oversubscribed core, time consistency and determinism.
- **Consequences:** The rates are named module constants. Phase 3 moves them
  into `cost/calibration.py` and replaces the greedy scheduler with the
  discrete-event one. The tiny app has no HDFS input: no reference capture uses
  `sc.textFile`, and we don't guess its lineage.

## ADR-013 — Production-scale apps run on a layered engine: model → cost → scheduler → emit

- **Date:** 2026-11-03
- **Status:** accepted
- **Context:** Phase 3 needs apps with tens of executors and ~15k tasks whose
  numbers all come from causes (non-negotiables 2 and 3). The Phase 2 tiny app
  hard-wires one RDD job and a greedy slot loop, which doesn't scale to several
  jobs, AQE, locality or concurrent stages.
- **Decision:** Four layers, each testable on its own:
  `model/` (YARN cluster and container placement, HDFS blocks and Parquet row
  groups, Spark's file-split algorithm, operator pipelines per stage, shuffle
  block matrices, AQE coalescing), `cost/` (`calibration.py` + a per-task phase
  model), `sched/` (a discrete-event kernel and a port of `TaskSchedulerImpl` /
  `TaskSetManager` delay scheduling, including the Spark 3.1+ timer-reset rule
  and noPref tasks reported as PROCESS_LOCAL), and `engine/` (the driver: AQE
  query stages as map-stage jobs, re-created skipped stages, RDD lineage and
  scopes, heartbeat-sampled executor metrics, emission through `Timeline` +
  `DriverLedger`). Where Spark has an algorithm we port it (maxSplitBytes,
  Next Fit Decreasing packing, block hosts, preferred locations, coalescing,
  delay scheduling) instead of approximating its output.
- **Consequences:** Scenario 00 (15,243 tasks) simulates and writes in ~10 s.
  numpy becomes a runtime dependency (block matrices). The tiny app stays on its
  own loop: it is a PySpark RDD app with Python-worker costs the engine doesn't
  model yet.

## ADR-014 — Cost model v1: per-stream rates on shared nodes, durations fixed at launch

- **Date:** 2026-11-03
- **Status:** accepted
- **Context:** The reference runs give overheads and shapes (deserialization,
  scheduler delay, GC share, result sizes) but not production throughputs: they
  ran on one oversubscribed VM.
- **Decision:** Throughputs are per task stream on a *shared* production node
  (other tenants use most of the cluster), tagged `[norm]` in
  `calibration.py`; overheads are tagged `[ref]` with the reference medians.
  A task's duration is computed once at launch from its data, host speed,
  locality and JVM warmth. There is no dynamic contention between concurrent
  tasks yet.
- **Consequences:** Healthy stages come out at max/median 1.25–1.45 with ~2 %
  GC. Faults that work through contention (a saturated disk, a noisy neighbour)
  must be modelled as host properties (`Host.speed`, per-host I/O rates) until a
  contention model exists.

## ADR-015 — `spark.sql.execution.id` is emitted together with the SQL events (Phase 4)

- **Date:** 2026-11-03
- **Status:** accepted
- **Context:** Real DataFrame jobs carry `spark.sql.execution.id` and
  `spark.sql.execution.root.id` in their properties. Tested on History Server
  3.5.9: when jobs reference an execution id with no `SQLExecutionStart`, the
  `/api/v1/.../sql` endpoint answers 404 ("no such app").
- **Decision:** Phase 3 jobs carry everything else a SQL job carries (the whole
  Spark conf, `spark.rdd.scope`, `spark.job.description`, the broadcast job's
  tags, `__fetch_continuous_blocks_in_batch_enabled`) but not the execution ids.
  Phase 4 adds the ids and the SQL events in one step.

## ADR-016 — JVM collection iteration orders are reproduced, not guessed

- **Date:** 2026-11-03
- **Status:** accepted
- **Context:** Several event-log fields come from iterating hash collections, so
  their order looks random: `JobStart."Stage IDs"` (Scala 2.12
  `mutable.HashSet[Int]`), `Properties` (JDK 17 `java.util.Properties`, backed
  by a `ConcurrentHashMap`), and the `EnvironmentUpdate` maps (Scala immutable
  `HashMap`, a hash trie).
- **Decision:** `eventlog/ordering.py` implements the three orders from the
  hash functions. `tests/test_ordering.py` checks them against every reference
  log: 34 multi-stage jobs, 178 property sets, 36 environment maps. Within a
  `ConcurrentHashMap` bin the order is insertion order, which we take from the
  caller. `RDD Info` order after the first entry depends on identity hash codes,
  which are random per JVM; we use a seeded shuffle there.

## ADR-017 — Scenario evidence lives in `solution.md` and is checked against the REST API

- **Date:** 2026-11-03
- **Status:** accepted
- **Decision:** Each `solution.md` has an Evidence table with rows
  `| E<n> | where | what | `value` |`. `scripts/evidence.py` recomputes every
  value from a running History Server, formatted like the UI (`UIUtils`,
  `Utils.bytesToString`). The integration test fails when a number in the
  solution no longer matches what the server shows. The numbers are written in
  one place only, the solution. `uv run scripts/evidence.py <scenario>` shows
  the new values after a model change.

## ADR-018 — The SQL layer ports Spark's planner pieces and is golden-tested against a real execution

- **Date:** 2026-11-03
- **Status:** accepted; supersedes the hand-written stage pipelines of ADR-013 (`StageSpec`s are now derived)
- **Context:** The SQL tab shows a plan graph, an explain text and per-operator metrics, and AQE rewrites the plan
  several times during one execution. Real logs expose details that only come out right if the mechanism is the same:
  metric accumulator ids change exactly for the nodes AQE copies, explain operator ids are per node *object*,
  scope ids follow the order of `execute()`/`produce()` calls.
- **Decision:** `sparksim/sql/` models Spark's physical operators (node names, simple strings, explain fields, metric
  maps in definition order) and ports the algorithms around them: a small DataFrame API with the optimizer rules
  that shape plans (filter pushdown, `isnotnull` inference, column pruning, CollapseProject, join strategy,
  EnsureRequirements, partial/final aggregation, V1Writes sort), `createQueryStages` / `newQueryStage` /
  CoalesceShufflePartitions / ApplyColumnarRulesAndInsertTransitions / CollapseCodegenStages, re-planning after
  every completed stage (always adopted: every re-plan in ref01 was), `ExplainUtils.processPlan`,
  `SparkPlanInfo.fromSparkPlan` with lazily allocated metric ids (pre-order), and an RDD-scope simulator. The engine
  drives one `AdaptiveExecution` per query and runs the query stages it creates.
- **Proof:** `tests/test_sql_golden.py` writes `ref01-daily-etl-aqe` execution 0 with our DSL (only the analyzer's
  aggregate expression ids are pinned) and reproduces all 5 plan events byte for byte, explain text and SparkPlanInfo
  with every accumulator id, except `[plan_id=N]` (a JVM-wide counter of every SparkPlan Catalyst instantiates; we
  emit plausible increasing values). Scope and RDD ids of the single-threaded AQE rounds match exactly; the round
  where the broadcast runs on its own thread matches in shape and id set (the interleaving is seeded). Metric
  definitions are checked against all 300+ plan nodes in the 9 reference logs.
- **Not modelled yet:** exchange reuse, subqueries / dynamic partition pruning, skew-join splits and local shuffle
  reads in AQEShuffleRead, AQE's runtime SMJ→BHJ switch, collect/limit actions (TakeOrderedAndProject,
  CollectLimit), Python UDF nodes. The 4 scope ids the driver opens after a broadcast stage completes, and the 2 / 4-7
  before each execution, are taken from the reference logs, not from a mechanism.

## ADR-019 — SQL metric values: Spark's reporting rules, timings nested like Spark measures them

- **Date:** 2026-11-03
- **Status:** accepted
- **Decision:** `sql/metrics.py` derives each task's SQL accumulator updates from the cost model's per-task
  result, which now keeps per-operator CPU work and memory, per-source reads and the sink's per-row work.
  Reporting follows `SQLMetric`: sum metrics when non-zero; size/timing/nsTiming whenever the code path touched them
  (they start at -1, so a 0 is reported); average metrics only when positive. Which operator touches what was read
  off the reference logs (EVENT_LOG_FORMAT.md §5.4). Shuffle-read metrics go to the *upstream* Exchange node.
  Timings nest: a WholeStageCodegen's `duration` and an aggregate's `time in aggregation build` run from the
  pipeline's start (everything upstream in the stage), `sort time` is only the sort (35 % of the Sort's work),
  `scan time` is the source's read + decode. Driver-side metrics are posted when Spark posts them, in the iteration
  order of the metric `Map`s. Tests check that SQL totals equal the task metrics they shadow (rows, shuffle bytes,
  write time, records read, written rows/files) and that timings fit inside the task's run time.
- **Consequences:** The History Server's "total (min, med, max)" strings, the plan graph's row counts and the stage
  pages agree with each other by construction.

## ADR-020 — Row sizes and read fractions come from table schemas; Scenario 00 re-baselined

- **Date:** 2026-11-03
- **Status:** accepted
- **Context:** Phase 3 apps gave each operator an UnsafeRow size and each scan a read fraction by hand. With real
  schemas in the plan (`ReadSchema`, `Output [n]: [...]`), hand-picked sizes would contradict what the UI shows.
- **Decision:** Tables declare their columns with an average string length (UnsafeRow sizing: null bitset + 8 bytes
  per field + variable data rounded to 8) and their Parquet bytes per row (read fraction = columns read / all).
  Column pruning decides which columns a scan reads. Two model fixes surfaced by the SQL tab's row counts:
  (1) files written right after a hash shuffle record the key they are clustered on (`HdfsFile.key_fraction`), so a
  partial aggregation on that key meets only the keys of its files (Scenario 00's activity query: 4.06 B rows →
  61 M, not 3.8 B); (2) a final aggregation outputs every key of its reducers (`min(groups, rows)`), not a
  random-draw estimate. Also: an empty map task reports 0 shuffle write time (ref01 stage 5).
- **Consequences:** Scenario 00 changed: 9,448 tasks (was 15,243; `events_enriched` is 34.6 B/row, not 82, so the
  downstream scans have 600 tasks), 5.5 min, the customers scan reads 1.7 GiB of its 58.3 GiB (5 of 20 columns).
  `solution.md` was rewritten from `scripts/evidence.py`; the "2x tasks from file packing" lesson no longer occurs
  and was replaced by the SQL-tab lessons (E15–E19).

## ADR-021 — YARN allocation runs inside the simulation; Scenario 00 re-baselined

- **Date:** 2026-11-03
- **Status:** accepted; replaces the static `place_application` of ADR-013
- **Context:** Phase 3 placed every executor before the run. Executor loss, replacement containers and
  dynamic allocation need containers requested, granted and released *during* the run, by the same
  mechanism.
- **Decision:** `engine/yarn_am.py` ports Spark 3.5.9's `ApplicationMaster.allocationThreadImpl` +
  `YarnAllocator` (requests = target − pending − running; poll every 200 ms doubling to the 3 s heartbeat
  while requests or loss-reason queries are pending; woken when the driver raises the target) and models
  the RM side: one OFF_SWITCH container per NodeManager heartbeat on nodes with room, and YARN's absolute
  asks, re-sent before the AM matched the containers in the same response. That last rule reproduces the
  over-allocation seen on our reference cluster ("Received 1 containers from YARN, launching executors on 0
  of them", container 000005 of ref01) and YARN-1902 in production; the extras are released and use up
  container numbers. Container ids carry the RM epoch (`e23`), `CLUSTER_ID` the RM HA cluster id.
- **Consequences:** Scenario 00 shifted slightly (executors register over ~4 s instead of ~3 s): 9,447 tasks
  (was 9,448: one fewer coalesced partition), E6/E10/E12/E14/E18/E19 re-derived with `scripts/evidence.py`.
  Locality requests (`LocalityPreferredContainerPlacementStrategy`), preemption and queue limits are not
  modelled yet.

## ADR-022 — Container memory is a model of RSS; YARN kills follow from it

- **Date:** 2026-11-03
- **Status:** accepted
- **Context:** Scenario 03 (memoryOverhead kills) needs YARN to kill containers *because* their physical
  memory exceeds the container size, not on a schedule.
- **Decision:** `model/memory.py` computes what the NodeManager measures every 3 s: committed heap (JVM
  default `-Xms` = RAM/64, growing towards `-Xmx` with busy core-seconds, never below 1.25x the live heap)
  + G1 native structures (4.5 % of committed) + metaspace/code cache + netty direct buffers + thread stacks
  + malloc arenas per core (+ Python workers), each JVM with a seeded spread (`[norm]` constants in
  `calibration.py`). Above the container size the container is killed with Hadoop's diagnostics; the
  driver path follows Spark (block manager removed at disconnect, ExecutorLostFailure when the AM gives the
  reason, ExecutorRemoved twice), the tasks re-run, YARN starts a replacement.
- **Consequences:** Scenario 00 peaks at 16.4–17.2 GiB of its 18 GiB containers (tested: busy executors commit
  their heap, nothing is killed). A 384 MiB overhead on a 512 MB allocation grid kills executors from
  minute 2 on (`tests/test_executor_loss.py`). Executor loss requires `spark.shuffle.service.enabled`
  (cluster default here); without it the engine stops with NotImplementedError until FetchFailed / stage
  retry (Scenario 12) exist. A task failing `spark.task.maxFailures` times raises `TaskSetAborted` (job
  abort is not modelled yet).

## ADR-023 — Dynamic allocation is a port of ExecutorAllocationManager

- **Date:** 2026-11-03
- **Status:** accepted
- **Decision:** `engine/dynalloc.py`: the 100 ms `schedule()` loop, `maxNeeded = ceil((pending + running) ×
  ratio / cores)`, exponential ramp-up after `schedulerBacklogTimeout`, immediate target drop, idle timeout
  (60 s) with the `minExecutors`/target guards, `initializing` until the first stage; kills go through the
  AM (release → NodeManager SIGTERM → "Executor killed by driver."). Shuffle files don't pin executors
  because the external shuffle service serves them.
- **Consequences:** Scenario 14 (slow ramp / queue starvation) and dynamic-allocation thrash can be built
  from causes. Scenario 00 keeps `spark.dynamicAllocation.enabled=false`.

## ADR-024 — Container logs are derived from the run and served by a NodeManager mock

- **Date:** 2026-11-03
- **Status:** accepted
- **Context:** Phase 5's done-when: an executor's stderr link in the History Server opens a log that matches
  what that executor did. The links in the event log point at production NodeManager hosts.
- **Decision:** `sparksim/yarnlogs` writes `yarn-logs/<appId>/<containerId>/{stdout,stderr}` from the run's
  records only (tasks, timings, file splits, shuffle blocks, broadcasts, writes, spills, kills). Message
  texts come from the reference container logs and the Spark/Hadoop source; the driver's per-job INFO
  lines from the source (our capture runs the driver at WARN). `services/nm-logs` serves them under the
  NodeManager's `/node/containerlogs/<container>/<user>/<file>?start=-4096` paths, and the History Server's
  `spark.history.custom.executor.log.url` points every executor's and the driver's links at it. The mock
  NodeManager is not the Spark UI, so it is ours to build (non-negotiable 1 is about Spark's pages).
- **Proof:** `tests/test_scenario00_hs.py::test_executor_log_links_open_matching_logs` opens all 41 links
  through the real History Server and checks each executor's `Running task … (TID n)` set against the
  REST task list.
- **Consequences:** ~22 MB of logs for Scenario 00 (~5 s). Not modelled: GC logs, Python worker output,
  `ShufflePartitionsUtil` / `FileSourceStrategy` planning lines, ContextCleaner removals.

## ADR-025 — The Environment tab comes from a real driver's configuration plus a production site config

- **Date:** 2026-11-03
- **Status:** accepted
- **Decision:** Hadoop Properties = the 974 keys a real Spark 3.5.9 driver on Hadoop 3.3.6 logged (ref01),
  with the 19 keys our harness set reset to Hadoop's defaults (`scripts/extract_hadoop_defaults.py` →
  `data/hadoop-3.3.6-defaults.json`), plus the production cluster's site files derived from `ClusterSpec`
  (RM HA + recovery, NodeManager resources and dirs, `spark_shuffle` aux service, log aggregation,
  topology script). Spark Properties start from the cluster's `spark-defaults.conf`
  (`CLUSTER_SPARK_DEFAULTS`: shuffle service, native library paths, SHS address). System Properties have
  every key the reference AMs logged.
- **Consequences:** The configuration the learner reads (allocation grid, NodeManager memory, overhead,
  shuffle service, dirs) is the one the simulation ran with, and the container logs use the same dirs.

## ADR-026 — Scenarios are YAML over Python workloads; incidents run the same job twice

- **Date:** 2026-11-04
- **Status:** accepted; supersedes the per-app `SPEC` of ADR-013/020 (`apps/daily_enrichment.py` is now a workload)
- **Context:** Phase 6 needs scenarios that differ by data, config, nodes and failures while the job's code
  stays the same, and every incident needs its last good run (ADR-006). DataFrame code doesn't belong in
  YAML; seeds, dates, cluster, spark-submit options and faults do.
- **Decision:** A *workload* (`apps/<module>.py`, `WORKLOAD = Workload(...)`) is the PySpark job: its params
  (the date), its usual input data (`datasets(params)`: files, sizes, and the key distributions of the columns
  its queries shuffle on) and its DataFrame queries, which take their `KeySpace`s from those datasets. A
  *scenario* (`scenarios/<id>/scenario.yaml`, pydantic schema in `sparksim/scenario/schema.py`) names the
  workload and gives the job (app name, user, queue, cluster, executors, `--conf` in order) and its runs:
  either one `baseline` (no faults) or `last_good` + `incident` (faults only in the incident, the last good
  run first). Each run has its app sequence number, seed, start time, params, data overrides and faults.
  The schema checks units, roles, fault fields and hosts; loading also builds every run's `AppSpec`, so
  unknown datasets, key columns or params fail at `sparksim validate`. `sparksim generate <id>` writes every
  run's event log and container logs; `scripts/evidence.py` takes app ids from the YAML.
- **Consequences:** Scenario 00's YAML reproduces the old `SPEC` byte for byte (checked before adding
  `spark.sql.adaptive.skewJoin.enabled=false` to the job's conf, which changes no number: all 19 evidence
  values held). Scenario 01's last good run *is* Scenario 00's run (`test_last_good_run_is_scenario_00`),
  so the learner compares the incident with the baseline they already studied. pydantic and PyYAML are
  runtime dependencies.

## ADR-027 — Skewed keys: Spark's own hash for hot keys, Zipf head by rank, tail by its second moment

- **Date:** 2026-11-04
- **Status:** accepted
- **Decision:** `KeySpace` gains `hot` (explicit values with a share of the rows), `dtypes` and `zipf`.
  A hot key goes to `pmod(Murmur3Hash(key, 42), n)`, a port of `Murmur3_x86_32` (int, bigint, string,
  date, multi-column folding) checked against PySpark's `F.hash` and `spark_partition_id()`
  (`customer_id = -1` → partition 1993 of 2400). A Zipf law places its top 4,096 ranks one by one (a seeded
  32-bit hash per rank, so a key keeps its partition for any n) and turns the rest into an equivalent
  rows-per-key CV for the existing gamma spread. Exchanges keep the tail's shares separately
  (`cluster_shares`): files written from a reducer range are clustered on the share of *distinct* keys,
  which a hot key barely changes. Unskewed keys take exactly the old code path (Scenario 00 unchanged).
- **Consequences:** Skew appears only in shuffles keyed on the skewed column, in the partition Spark would
  pick, and the dimension side of a join stays even. Partial aggregation still collapses a hot key (it
  writes distinct keys).

## ADR-028 — Spill is per operator; a straggler's sorters spill in their own windows

- **Date:** 2026-11-04
- **Status:** accepted; refines ADR-014's single-operator spill
- **Context:** A skewed sort-merge join partition is buffered twice in the same task: by the `Sort` under
  the join and by the `Sort` before the partitioned write. Spark spills both, and the SQL tab shows each
  node's `spill size`; the old model charged everything to the biggest operator.
- **Decision:** Memory consumers that hold memory at the same time (the sorts below a join) form a group;
  each operator after the join is its own group. Within a group the biggest consumer spills first, down to
  half the task's execution memory left in memory (a single consumer of M > A spills M − A/2, as before).
  Each operator keeps its spill bytes, its spill I/O time (write + read back) and its spill CPU
  (serialization + compression), which count in its SQL timings. Executor logs write one
  `UnsafeExternalSorter … spilling sort data … (n times so far)` sequence per sorter, spread over the
  time that sorter fills (from the task's cost breakdown).
- **Limitation:** a task's execution memory is fixed at (heap − 300 MiB) × 0.6 / cores. In Spark a task
  alone on its executor may grow to the whole pool, so a straggler's *peak execution memory* is
  under-reported (2.4 GiB instead of up to ~9 GiB); its spill volume barely changes (280 GiB either way).
  Dynamic memory sharing belongs with the contention model (ADR-014).

## ADR-029 — Fault mechanisms change inputs; what Spark would do and we don't model is refused

- **Date:** 2026-11-04
- **Status:** accepted
- **Decision:** Five fault types, each an input of the simulation (`sparksim/scenario/faults.py`):
  `key_skew` (ADR-027); `config` (set/unset `--conf`; `spark.executor.memory/cores/instances/memoryOverhead`
  change the containers); `slow_node` (a host's CPU, disk and NIC factors: CPU work, local disk I/O, remote
  shuffle fetch, non-local HDFS reads, HDFS writes); `memory_pressure` (native memory per running task in the
  container RSS model → NodeManager pmem kills); `executor_killed` (SIGKILL at a time: exit 137 with the
  NodeManager's "Killed by external signal" diagnostics from ref05, ExecutorLostFailure, re-run, replacement
  container, a log that stops without shutdown hooks). The engine now also reads
  `spark.sql.autoBroadcastJoinThreshold` and AQE's coalescing settings (enabled, advisory size, minimum
  size, parallelismFirst). Each mechanism has a test on a scaled Scenario 00 (`tests/test_faults.py`).
- **Guard:** Spark's default `spark.sql.adaptive.skewJoin.enabled=true` would split a join partition above
  max(256 MiB, 5 × median). The split isn't modelled yet, so the engine raises NotImplementedError instead of
  producing a skew Spark wouldn't show; `spark.sql.adaptive.enabled=false` is refused the same way.
- **Not yet:** task exceptions (ExceptionFailure, retries, job abort), node loss with lost shuffle files,
  the skew-join split itself (a "fixed run" of Scenario 01 needs it), GC pressure.

## ADR-030 — Scenario 01: a guest sentinel key after an upstream SDK change, AQE skew join off

- **Date:** 2026-11-04
- **Status:** accepted
- **Decision:** The incident is the next night of Scenario 00's job. Its only differences are data: +15 %
  events (logged-out traffic now tracked) and `customer_id = -1` on 13 % of them (0.15 / 1.15), the CRM's
  guest placeholder, which exists in `customers_snapshot` and so survives the inner join. The job's
  `--conf spark.sql.adaptive.skewJoin.enabled=false` (in both runs) is why AQE doesn't split the partition.
  Hot share and volume were chosen so the runtime lands where real skew incidents do (5.5 min → 1.6 h,
  one task of 1.5 h, 280 GiB spilled), and the ticket adds the realistic red herring of a node whose
  local dirs filled up (the straggler's spill). The solution's 17 evidence values cover both runs, the SQL
  tab and the straggler's container log.

## ADR-031 — The portal is a small server-rendered page set that never shows a metric

- **Date:** 2026-11-05
- **Status:** accepted
- **Context:** Phase 7 needs a place for the ticket, the hints and the solution, with links into the History
  Server (ADR-001: no UI of our own except a small scenario portal). The learner should not be able to read
  the answer by accident, and the portal must not become a second source of numbers.
- **Decision:** `sparksim/portal/`: a standard-library HTTP server in the package, pages rendered on the
  server from the scenario's Markdown (markdown-it-py: CommonMark + tables, inline HTML for `hints.md`'s
  `<details>` blocks), one CSS and one script file, no CDN. Cards show the number, difficulty, title, summary
  and run states; **topics are spoilers** (Scenario 01's say "data skew") and sit in a collapsed
  "Topics (spoiler)" element. Hints are revealed one at a time, the solution behind a button that asks for a
  second click while the diagnosis box is empty; progress and notes are per scenario in localStorage (no
  accounts, nothing on the server). Each run gets deep links into the History Server (Jobs, Stages, SQL,
  Executors, Environment) that open in one named browser tab. `/api/status` reports each app as generating /
  queued / not generated / loading / ready (and out of date), from the manifest (ADR-032) and the History
  Server's application list. The portal shows no metric: every number is read in the History Server.
- **Consequences:** Editing `ticket.md`/`hints.md`/`solution.md` shows on reload. The portal runs anywhere the
  package runs (no Node build). markdown-it-py is a runtime dependency.

## ADR-032 — One command: `sparksim up` without Docker, `docker compose up` with it; a fingerprint manifest

- **Date:** 2026-11-05
- **Status:** accepted; supersedes ADR-007's "Docker Compose path not verified"
- **Context:** "A fresh clone and one command give you Scenario 01 ready to debug." Generating every scenario
  takes ~30 s per two runs and ~1.4 GB of memory per run, so it must not happen on every start, and a
  `git pull` that changes a scenario or the simulator must not leave stale logs behind.
- **Decision:**
  - `sparksim prepare`: every run of every scenario is one app id; runs that are the same (Scenario 01's last
    good run = Scenario 00's run) share their app and are generated once, and two *different* runs claiming
    one app id are an error (`sparksim validate` checks it). An app's fingerprint is sha256 of the job and the
    run in `scenario.yaml` (the label excluded) and of the simulator's source (the package minus the portal
    and the CLI). `<event-logs>/.sparksim-manifest.json` records each log's fingerprint and a running
    prepare's progress; it is a hidden file, which the History Server skips. Apps whose event log, container
    logs or fingerprint is missing or different are regenerated, in sequence (memory). `sparksim generate`
    records into the same manifest.
  - `sparksim up` (needs uv + JDK 17): checks the ports, starts the log server and the History Server
    (`run.sh`, `JAVA_TOOL_OPTIONS` removed, the executor log URL pointed at the chosen port) as
    subprocesses with output in `build/logs/`, the portal in a thread, runs `prepare` meanwhile, waits until
    the History Server lists every app, prints `Ready.` with a link per scenario, and stops everything on
    Ctrl+C or SIGTERM.
  - `docker compose up` (needs Docker only): `generate` (runs `prepare` once, exits), `history-server`
    (`apache/spark:3.5.9-java17`), `nm-logs` and `portal` (the simulator image: `python:3.11-slim`, uv,
    `uv sync --frozen --no-default-groups`, no PySpark, non-root user). Generated logs live in named volumes,
    not bind mounts, so a container never leaves root-owned files in the clone. `pull_policy: build` rebuilds
    the image from cache on every `up`. Host ports move with `PORTAL_PORT`, `HS_PORT`, `NM_PORT`; the
    reference captures are a `reference` profile.
- **Evidence:** both paths were run from a fresh clone in the cloud container (which can run `dockerd` after
  all; images pull from Docker Hub) and pass `scripts/stack_check.py`; the event logs generated in the
  container are byte-identical to the local ones, and a second `docker compose up` regenerates nothing.
  `tests/test_up.py` runs `sparksim up` from empty directories to `Ready.` and checks the stack and the stop.
- **Consequences:** Adding a scenario needs no change to the stack: `prepare` and the portal discover
  `scenarios/*/scenario.yaml`. The sandbox's TLS-intercepting proxy needs a CA in the image's base and a
  relay for builds; that set-up is not part of the repo (SESSION_LOG gotchas).

## ADR-033 — Scenario 02: a migration drops the shuffle partitions; AQE stays on

- **Context:** The backlog's "too few shuffle partitions" asked for 200 partitions on a big shuffle with AQE
  off. AQE off isn't modelled (ADR-029), and Spark 3.5 runs with AQE on by default, so "AQE off" would also be
  the less common production story. The scenario should also not contradict Scenarios 00/01, which run the
  same job with `spark.sql.shuffle.partitions=2400` and whose ticket says its submit options last changed
  "three weeks" before 2026-11-04.
- **Decision:** Same job and cluster, three weeks earlier: last good run 2026-10-14 (app 44657), incident
  2026-10-15 (app 44836). The only fault is `config`: the job's move to the platform's Airflow DAG factory
  (DATAENG-2207) *unsets* `spark.sql.shuffle.partitions` ("AQE sizes partitions on Spark 3") and adds two
  harmless keys (`spark.yarn.maxAppAttempts=1`, `spark.yarn.tags`), so the Environment diff has noise; the
  migration was rolled back the next day (hence 00/01's conf). Unset rather than set to 200: the Environment
  tab then doesn't list the property at all, and the learner has to know the default and confirm it in the
  SQL tab (`number of partitions`, `hashpartitioning(…, 200)`). With AQE on, the scenario teaches why AQE
  didn't help: `CoalesceShufflePartitions` only merges, its start is `initialPartitionNum` (default: the
  shuffle partitions), and with every partition equally big none is "skewed". The ticket comes from Hadoop
  ops (disk alerts on the 40 executor hosts, other tenants degraded), with the HDFS balancer as a red herring;
  the job "only" went from 5.6 to 9.1 min, which is what 200 partitions cost on this data.
- **Planner:** `SparkSession.shuffle_partitions` follows `SQLConf.numShufflePartitions`: with AQE and its
  coalescing on, `spark.sql.adaptive.coalescePartitions.initialPartitionNum` (if set) replaces
  `spark.sql.shuffle.partitions`. The solution's durable fix (`initialPartitionNum=8000`, advisory 128 MiB →
  2,667 tasks, no spill) and tonight's fix (2400) are verified in `tests/test_scenario02.py`; 600 partitions
  would already avoid the spill.
- **Consequence:** the spill is the existing per-operator model (ADR-028): each of the 200 tasks sorts ~3.5 GiB
  of rows for the join and again for the write against ~2.35 GiB of execution memory. No disk contention
  between the 160 concurrent spilling tasks is modelled (ADR-014), so the slowdown is a lower bound.

## ADR-034 — Executor logs: task threads from a cached pool, spill lines as Spark prints them

- **Context:** Scenario 02 is the first with many tasks spilling at once on one executor, and its logs showed
  four concurrent tasks sharing two thread ids (the id was `60 + task id mod 16`), spill counts off by one
  (`(1  time so far)` for the first spill; real logs start at `(0  time so far)`, `reference/yarn-logs/ref02`),
  and the Parquet writer opened in the middle of the task, before the write sort's spills (ref02: committer
  set-up at the start, `ParquetRecordWriter` after the spills).
- **Decision:** (1) `yarnlogs.executor.task_threads` models the executor's task launch pool: a task takes the
  worker that went idle last (SynchronousQueue hand-off), else a new thread with the next JVM thread id (gaps of
  1–3 for other threads); idle workers exit after 60 s. (2) The count is `spillWriters.size()` before the spill.
  (3) A spill line's size is `getMemoryUsage()`: whole data pages (`spark.buffer.pageSize`, 64 MiB here) plus
  the pointer array (a power of two ≥ 64 KiB), never more than the sorter held; the number of spills per sorter
  is unchanged (spill bytes / the task's execution memory). (4) `FileFormatWriter.executeTask` order: committer
  set-up when the task starts, the first output file when the sort before the write has consumed its input
  (the end of that sort's fill window in the task's cost breakdown).
- **Consequence:** every container log changes (fingerprints regenerate all apps); event logs don't. Scenario
  01's evidence is unchanged (120 lines, 53 + 67, 2 sorters); its solution now quotes `Thread 62`.


## ADR-035 — ref09: speculation captured on a two-NodeManager YARN with a CPU-throttled node

- **Date:** 2026-11-08
- **Status:** accepted
- **Context:** Speculative execution is the job-side fix for a bad-node straggler, but no reference log had a
  speculative or killed task, and a single-node cluster can't produce one: a copy never runs on a host where
  its task already ran. Event shapes, kill reasons, metrics of killed attempts and the log lines had to come
  from a real run, not from reading the source alone.
- **Decision:** `REF_SECOND_NM=1 reference/yarn/cluster.sh start` adds a second NodeManager on host `slownode`
  (127.0.0.2 in `/etc/hosts`; own conf, local and log dirs, pid dir, localizer and web ports; both NMs offer
  4.5 GB so the 3 executors split around the AM). `reference/yarn/slow_node.sh` moves every executor JVM on
  `slownode` (and the Python workers it forks) into a cgroup v1 `cpu` group with a quota: a real throttled
  host, the cause Scenario 09 injects. `reference/jobs/ref09_speculation.py` runs a CPU-bound map stage, a
  sort + Parquet write and an aggregation with `spark.speculation=true`. Findings (EVENT_LOG_FORMAT.md §6.2):
  no `SpeculativeTaskSubmitted` in the log; killed attempts that report after their stage completed list no
  accumulables; "Stage finished" overwrites a pending "another attempt succeeded"; a 6-task stage the slow
  host dominates is never speculated. The golden test now re-derives ref09 too, including every killed task's
  own `Accumulator Updates` (`DriverLedger.failure_updates`, `stage_removed`).
- **Consequence:** `tests/test_reference_logs.py` still holds (YARN cluster mode); the reference set is 10 logs.

## ADR-036 — Speculative execution is a port of TaskSetManager; kills take effect when the executor acts

- **Date:** 2026-11-08
- **Status:** accepted
- **Decision:** `sched/scheduler.py` ports Spark 3.5.9's speculation: the 100 ms check (fixed delay from the
  SparkContext start), quantile / multiplier / minTaskRuntime / task.duration.threshold, `PercentileHeap`'s
  median, the 3.4+ efficiency rule (a running task's process rate is always 0 because heartbeats don't carry
  its run time, so it never vetoes), `runningTasksSet` iterated in Scala `mutable.HashSet` order
  (`ordering.ScalaHashSet`, with back-shift removal), separate speculatable pending lists, regular tasks
  first, never a host the task already ran on, revive after a check that marked something. The first
  attempt to succeed wins; the others get a kill request. A kill takes effect after `kill_latency`: the
  RPC plus the task thread noticing it and reporting, CPU work that scales with the host's `cpu_factor`
  (calibration `KILL_*`, ref09). Until then the attempt holds its core. A result stage's job end kills what
  is left with "Stage finished" (the latest reason wins); an attempt that finishes before its kill arrives
  ends as "Finish but did not commit due to another attempt succeeded" (no metrics). A killed attempt
  reports `cost.model.killed_metrics`: run time and GC so far, reads so far, nothing written. Map outputs
  are idempotent per map index (`ShuffleExchange.write`): a copy or re-run hashes the same rows into the
  same blocks. `spark.yarn.exclude.nodes` keeps the RM from granting containers on those hosts.
- **Consequence:** with `spark.speculation` unset nothing changes: Scenarios 00/01/02 regenerate byte for
  byte (event logs and container logs). Not modelled: speculation for barrier stages, executor
  decommissioning, `spark.speculation.task.duration.threshold` on multi-wave stages beyond Spark's rule.

## ADR-037 — Scenario 09: a power-capped node that only some nights' placement hits

- **Date:** 2026-11-08
- **Status:** accepted
- **Context:** The backlog said "one host with a degraded disk". In this job a slow node hardly shows unless
  it is very slow: Spark hands tasks to free cores, so a 3x slower executor just takes fewer of 5,000 tasks
  (5.5 → 5.8 min). The scenario needed a degradation that is real, large and modelled faithfully.
- **Decision:** the cause is CPU, not disk: `wn063` lost one of its two power supplies (HW-6612, three days
  earlier) and its BMC caps the power, so its CPUs run at ~1/20 of their speed (`slow_node cpu: 0.05`). A
  throttled CPU slows everything on the host that is CPU work, so `cpu_factor` now also stretches the fixed
  CPU costs: task deserialization, code generation, result serialization, JVM start-up (executor
  registration), kill handling (healthy hosts have factor 1.0: no other scenario changes). A degraded disk
  would mostly slow *other* hosts' reads and writes through that node's DataNode and shuffle service, which
  the cost model doesn't express yet; CPU keeps the effect on the node's own executor, where the evidence is.
  The fault is in the incident run only, but it stands for a node that was already bad the night before:
  YARN placed none of that night's containers on it, and `test_scenario09.py` proves the last good run is
  byte-identical with the fault. That is the "randomness": 40 of 120 nodes per night. Incident: executor 19
  on `wn063` registers 88 s late, runs 28 tasks (others 225–259), every one of them the longest of its stage
  at 13–24x the median, with normal input, GC share, no spill or failures; 5.5 → 9.3 min. The ticket's
  change calendar lists the PSU alert among red herrings (rack04 switch work, rack02 patching, a NameNode
  upgrade). Fixes, verified in the simulation: `spark.yarn.exclude.nodes` (5.5 min) and
  `spark.speculation=true` (5.7 min, 21 copies, 18 win); the solution explains why `spark.excludeOnFailure`
  would not help (nothing failed).
- **Not modelled:** the degraded node's DataNode and shuffle service serving other executors (its CPU
  throttling would slow HDFS write pipelines through it a little); disk faults remain available as a
  mechanism but no scenario uses them yet.

## ADR-038 — Scenario 05: an inherited default turns off the broadcast the script relied on

- **Date:** 2026-11-13
- **Status:** accepted
- **Context:** The backlog's "missed broadcast join" (stats missing / AQE off → SMJ on a 20 MB dimension) needed
  a cause this simulator models faithfully and a story that doesn't contradict Scenarios 00/01/02/09, whose
  script hints `F.broadcast(pages)`. With a hint, no threshold matters. A path-based Parquet read has no catalog
  statistics to lose (its size comes from the files), and AQE off isn't modelled (ADR-029).
- **Decision:** Scenario 05 is seven weeks before 00 (last good 2026-09-22, app 40741; incident 2026-09-23, app
  40919) on the RM that ran until the restart of 2026-10-13 (its own `cluster_timestamp`, epoch 22). The workload
  gains a parameter `broadcast_hint` (default true: every other scenario is byte-identical): in September the
  script had no hint and relied on the 3 MB catalog being under the 10 MB `spark.sql.autoBroadcastJoinThreshold`
  (the last good run is byte-identical to the same run with the hint: same plan). The fault is `config`: the
  platform's "Spark client defaults 2026.09" (PLAT-1184) in the gateways' `spark-defaults.conf` set the
  threshold to `-1` (and a harmless `spark.driver.maxResultSize=512m`); AQE's runtime threshold falls back to
  it, so nothing re-broadcasts. The page join becomes a sort-merge join on `page_id`. The events' page ids get a
  `KeySpace` with a Zipf law (s = 0.85 over 44,000 visited pages: the top page holds 3.7 % of the events), a
  property of the data in every run that only matters once the events are hash-partitioned on it. Symptoms
  from the simulation: query 0 4.7 → 22 min, a new stage of 2,372 tasks with a 17-minute straggler (9.1 GiB,
  153 M rows) and a tail of heavy partitions on different executors, the events shuffled twice (243.9 GiB +
  295.5 GiB instead of 297.7 GiB once), a 2.1 MiB exchange next to a 580.5 GiB one. The ticket's red herrings:
  the page catalog's migration to a new CMS export (same file, same rows, and the join returns as many rows as
  it gets), DataNode restarts, a queue capacity change; the PLAT change is in the calendar as "no action
  needed". Fixes verified in `tests/test_scenario05.py`: `--conf spark.sql.autoBroadcastJoinThreshold=10m` and
  the hint, both 5.5 min.
- **Not modelled:** AQE's skew-join split and AQE's runtime SMJ → BHJ conversion
  (`spark.sql.adaptive.autoBroadcastJoinThreshold`), so the solution discusses both without simulated numbers.

## ADR-039 — The UnsafeShuffleWriter's buffer is execution memory: peak and spill

- **Date:** 2026-11-13
- **Status:** accepted; extends ADR-028
- **Context:** Scenario 05's straggler is a *map* task: it joins 153 M rows and writes all of them to the next
  shuffle. The cost model only charged memory and spill to operators (sorts, aggregation maps); a map task's
  shuffle output cost no memory at all, and every map stage reported a Peak Execution Memory of 0. A real
  3.5.9 run (local, 400 partitions, `spark.shuffle.spill.numElementsForceSpillThreshold` to force spills) and the
  3.5.9 bytecode settled what Spark does: above `spark.shuffle.sort.bypassMergeThreshold` (200) reduce
  partitions, SQL shuffles use UnsafeShuffleWriter; its ShuffleExternalSorter keeps the serialized records
  (+ 4-byte length) in execution-memory pages with an 8-byte pointer per record in a LongArray that radix sort
  uses half of; `UnsafeShuffleWriter.stop()` adds the sorter's peak to the task's Peak Execution Memory
  (`incPeakExecutionMemory` adds up every consumer's peak); its spills count in Spill (Memory) / (Disk) and log
  `ShuffleExternalSorter: Task <TID> on Thread <id> spilling sort data of <size> to disk (0  times so far)`
  ("time" only for 1, unlike UnsafeExternalSorter). With ≤ 200 partitions (BypassMergeSortShuffleWriter) the peak
  stays 0, as in the reference logs.
- **Decision:** `cost.model._shuffle_sorter`: pages of serialized records + 16 bytes per record; past the task's
  execution memory it spills like a sorter alone in its group (M − A/2, the last run goes into the output file),
  at disk cost only (spill files are LZ4-compressed when written and fast-merged into the output). Its peak is
  added to the task's Peak Execution Memory; the memory the task holds at once (heartbeat snapshots, container
  RSS) is the larger of the operators' and the writer's. Executor logs print its spill lines after the join
  sort's, while the output streams in.
- **Consequences:** every map stage with 2,400 reduce partitions now reports its buffer (~140 MiB for an events
  scan task), and executor memory snapshots follow; no other scenario's timing or evidence changed (their map
  outputs fit in memory; the HS evidence tests of 00/01/02/09 pass unchanged). Still not Spark's: operator peaks
  are combined as the larger of the join's sorts and the operators after the join, while Spark adds every
  sorter's peak, so a spilling sort-merge join task's Peak Execution Memory (Scenario 02's "pinned at 2.4 GiB")
  would read higher in real Spark; the forced spill of a reading sorter's last run when the writer needs memory
  isn't modelled either.

## ADR-040 — ref10/ref11: failed applications captured on YARN; the NodeManager's pmem check needs `memory.enforced=false`

- **Date:** 2026-11-13
- **Status:** accepted
- **Context:** Scenario 03 needs a job aborted by `spark.task.maxFailures` after pmem kills, a FAILED application
  and YARN's second attempt. No reference log had a failed application or a second attempt. The first capture
  succeeded: the NodeManager logged containers at 2.3 GB of 2 GB and never killed them. Hadoop 3.3.6's
  `ContainersMonitorImpl.checkLimit` (javap) returns early while `yarn.nodemanager.resource.memory.enforced` is
  true (its default, which assumes cgroups enforce the limit) and elastic memory control is off.
- **Decision:** the reference cluster's yarn-site sets `resource.memory.enforced=false` (the polling check kills),
  and so does the simulated cluster's (Environment tab: Hadoop Properties), since our scenarios show pmem kills.
  `ref10-pmem-abort` (a Python worker of one partition maps 1.6 GB; a concurrent JVM map stage) and
  `ref11-max-executor-failures` (every task maps 1.2 GB) were captured in both YARN attempts, the driver at INFO
  (`common.session(driver_log_level=...)`), and stored per attempt (`<name>_<attempt>`; `capture.sh`
  `EXPECT_FAILED`). What they settled is in EVENT_LOG_FORMAT.md §6.4: the order and content of the abort events,
  `Stage cancelled: …` kills, AQE's `Job N cancelled `, the JobFailed stack traces (and the `runJob` race that
  appends caller frames), `Resubmitted` map tasks without the shuffle service, the failed AM's log lines (it
  unregisters only on its last attempt), the Python traceback in the AM's stdout, attempt 2's container ids
  and timing. ref11 was meant to reach the AM's `spark.executor.maxNumFailures`; it did not: 3.5.9's
  YarnAllocator counts only "Container from a bad node" exits towards it, never pmem/vmem kills (javap).
- **Consequences:** the golden test re-derives both logs (a `Resubmitted` TaskEnd repeats its first TaskEnd's
  accumulables; a stage none of whose tasks merged takes its task-metric ids from a killed task's updates);
  `test_reference_logs.py` allows `Resubmitted` duplicates and per-attempt logs; the reference HS fixture counts
  apps, not files. Every scenario's Environment tab gains one Hadoop property (the event logs change, nothing
  else).

## ADR-041 — Job abort, failed applications and YARN attempts in the engine

- **Date:** 2026-11-13
- **Status:** accepted; extends ADR-022 and ADR-036
- **Context:** until now the scheduler raised `TaskSetAborted` at the 4th failure of a task index and nothing
  handled it; every run produced one successful application.
- **Decision:**
  - `TaskScheduler.abort` (TaskSetManager.abort): the task set turns zombie, `on_abort` tells the driver; the
    executor's other lost tasks are handled in the same loop; an aborted set leaves the pool when its last attempt
    ends (`on_removed`: "Removed TaskSet …"). `cancel()` is `cancelTasks` (kill without interrupt unless
    `spark.job.interruptOnCancel`).
  - The DAGScheduler's abort is one event-loop step (`_task_set_aborted` → `_fail_job` → `_job_failed_end`):
    the stage fails with "Job aborted due to stage failure: …\nDriver stacktrace:", its running attempts are
    killed with "Stage cancelled: …", the JobEnd carries JobFailed with the 15 DAGScheduler frames; task
    completions that arrive meanwhile are posted after the JobEnd (`_dag_busy_until`), so they merge nothing.
    AQE then cancels the query's other running jobs ("Job N cancelled ", 6 frames); a running broadcast job or a
    failing write job (FileFormatWriter's "Aborting job" path) is refused, not faked, until a reference shows it.
  - The query raises `QueryFailed`: SQLExecutionEnd with the error, the PySpark driver exits with status 1
    (traceback in the AM's stdout), "Final app status: FAILED, exitCode: 1", the shutdown hook stops the
    SparkContext; nothing is posted after that.
  - `run_attempts`: a failed attempt that isn't the last (`spark.yarn.maxAppAttempts`, capped by the RM's 2) is
    followed by the next, 2.6–5.2 s later: same cluster, data and submit time (`AppSpec.data_seed`,
    `submitted_at_ms`), new randomness, attempt-numbered containers and event log. The last attempt unregisters.
  - `prepare` writes every attempt's log and records them in the manifest (`event_logs`); the portal shows one
    row of History Server links per attempt; `hs_api`, `evidence.Ctx` and `stack_check.py` take an attempt.
- **Consequences:** successful runs are byte-identical to before (checked against `main` for 00/09 and their
  shared runs). The AM's executor-failure limit is not modelled (pmem kills don't count towards it; ADR-040).
  Lost-task order within one executor loss stays by task id (Spark iterates a HashMap): it decides which index is
  named in the abort message and which lost TaskEnds come after the JobEnd.

## ADR-042 — Scenario 03: a UDF that memory-maps a 2.0 GiB file in every task

- **Date:** 2026-11-13
- **Status:** accepted
- **Context:** the roadmap's candidates were a native library per task, `--executor-cores 4 → 6`, or Arrow
  buffers. Experiments on the simulation showed that memory spread evenly over every task of a JVM job rarely
  ends an application: executors die and are replaced, retries land on fresh executors and succeed, the job
  limps on (35–150 kills, +5 to +55 %). Cores 4 → 6 with a uniform per-task footprint either survives or needs
  a footprint the 4-core runs can't afford either. The "failed 4 times" ending needs memory that every task of a
  stage brings with it, large against the container's headroom.
- **Decision:** release 2.4 of the clickstream job adds `geo_city` through `geoip_city(ip_address)`, a Java UDF
  from a shared jar whose instances (one per task) each open and memory-map the vendor's 2.0 GiB IP database
  (`--files`). New model inputs: `Func.native_bytes` / `native_log` / `native_scope` (what a function holds
  outside the heap per task or per executor JVM, and the line its library logs), summed per stage and added to
  the NodeManager's RSS check as the task's lookups touch the file (`UDF_NATIVE_RAMP`); `Workload.dist_resources`
  (`spark.yarn.dist.jars/files`, localized by each NodeManager before the app's first container on it,
  `LOCALIZE_MBPS`, and listed in the AM's launch context). That a file mapped by N tasks counts N times in RSS was
  checked in this sandbox (3 mappings of a 300 MB file: 911 MB RSS) and follows from `/proc/<pid>/stat`'s RSS.
  The schema now accepts a code change (a workload param other than `dt`) as an incident's cause.
- **Consequences:** both attempts fail (~150 kills each), the heap stays under 4 GiB of 16 GiB, the fix is
  in the container's overhead (`10g`) or in the UDF (one reader per JVM, plus `4g`); `--executor-memory 24g`
  turns the failure into a coin flip (verified). The ticket's suggestion of more heap is the trap. Not modelled:
  mappings of finished tasks that linger until a GC collects their readers (real JVMs can be worse), page cache
  pressure on the host.

## ADR-043 — ref12: YARN preemption without the shuffle service, captured on the reference cluster

- **Date:** 2026-11-14
- **Status:** accepted
- **Context:** Scenario 12 needs lost shuffle files: FetchFailed, Resubmitted map tasks and stage retries, in a
  DataFrame job under AQE, with a realistic reason for the executor loss. `ref05` has a FetchFailed, but in an RDD
  job (PySpark's writer-thread stack), after a SIGKILL, and nothing about how AQE's re-created (skipped) stages are
  retried.
- **Decision:** `ref12-fetch-failure`: the reference cluster's CapacityScheduler gets two elastic queues
  (`default` 40 %, `ds` 60 %) and the ProportionalCapacityPreemptionPolicy (Hadoop's intervals); the job (AQE, a
  sort-merge join written as Parquet, ~10 s map and ~25 s reduce tasks of chained SHA-256) starts a small
  distributed-shell app in `ds` from its driver twice, once in the map stage and once in the write stage, so YARN
  preempts its youngest executors. `total_preemption_per_round` is 0.5 on the reference cluster: a container is only
  preempted if it fits in that share of the cluster, and 0.1 of a 12 GB node is less than one 2 GB container (a
  single-node artifact; production clusters have 10 % to spare). Facts it settled (EVENT_LOG_FORMAT.md §6.5):
  preempted containers' exit status -102 and Spark's INFO "was preempted." (not caused by the app); without the
  shuffle service the DAGScheduler unregisters an executor's map output on the dropped connection, before the
  reason arrives; Resubmitted and ExecutorLostFailure come in `taskInfos` (Scala `mutable.HashMap`) order; a
  FetchFailed to an executor the driver knows is dead fails at once (ExecutorDeadException, not retried); the stage
  attempt fails with the first FetchFailed's message; zombie attempts' successes count; **a skipped stage's first
  run is attempt 1** (`getMissingParentStages` → `increaseAttemptIdOnFirstSkip`, checked in the 3.5.9 bytecode);
  one epoch increment per handled FetchFailed.
- **Consequences:** the reference cluster's queue layout changed for every job (all still run in `default` at up to
  100 %); `capture.sh` passes `REF_HADOOP_HOME` / `REF_HADOOP_CONF_DIR` to the AM. The YARN cluster must be stopped
  before the nm-logs mock runs (both want port 8042).

## ADR-044 — Stage attempts, lost shuffle files and fetch failures in the engine

- **Date:** 2026-11-14
- **Status:** accepted
- **Context:** the engine refused executor loss without the external shuffle service. Real Spark recovers from it
  through the DAGScheduler's stage attempts, which the engine didn't have (one record per stage, attempt 0).
- **Decision:** a small DAGScheduler in `engine/runtime.py`: `_submit_stage` (missing parents first, the job's
  `waiting` list, `increaseAttemptIdOnFirstSkip`), `_submit_missing_tasks` (a new `StageRecord` per attempt over the
  missing partitions; `run.stages[id]` stays the first record, `run.stage_attempts` holds every attempt,
  `TaskRecord.partition` is the Partition ID), `_stage_completed` (a map stage that lost outputs meanwhile resubmits
  itself; `submitWaitingChildStages`). Without the shuffle service: `_lose_map_outputs` on the dropped connection
  (or the AM's reason if it comes first), `TaskScheduler.remove_executor(resubmit_maps=True)` re-queues a running map
  stage's finished tasks (`Resubmitted` TaskEnds, the success's TaskInfo), and reduce tasks meet the dead executor in
  `_doom_fetches` (running tasks, at the JVM's exit) or `_check_fetches` (tasks launched later with a stale
  map-status cache): each request to it happens at a uniform point of the task's read window (the sort or
  aggregation below the output consumes the whole input first), and fails at once, or after the 5 s retry wait when
  it was in flight. `TaskScheduler.fail_fetch` ends the attempt early, turns the task set into a zombie that never
  completes; `_on_fetch_failed` fails the stage attempt, `_resubmit_failed_stages` runs 200 ms later. The FetchFailed
  message and the executors' error lines are built from the stage's plan and RDD lineage (`engine/fetchfail.py`:
  three variants `init` / `next` / `retry`, line numbers from the 3.5.9 bytecode). YARN preemption is a fault
  (`yarn_preemption`: the policy's rounds of `natural_termination_factor` 0.2 every 3 s, the kill 15 s after marking,
  the youngest containers first, no grants until `until`).
- **Consequences:** runs with the shuffle service are byte-identical except the Environment tab's new
  `yarn.resourcemanager.scheduler.monitor.enable=true`. Refused rather than faked: MetadataFetchFailedException (a
  fresh map-status fetch with an output missing), FetchFailed outside a write after a sort-merge join (other
  operators' frames are unverified), a zombie task finishing a partition a newer attempt also runs
  (TaskCommitDenied), `spark.stage.maxConsecutiveAttempts`. Known gaps: with the shuffle service the lost tasks keep
  the old task-id order and the epoch still moves per lost executor (Scenario 03's trajectory depends on it); a
  task's "Getting N blocks … local / remote" line uses where the map output lives at the end of the run.

## ADR-045 — Scenario 12: preemption meets a disabled shuffle service

- **Date:** 2026-11-14
- **Status:** accepted
- **Context:** the backlog's 12 was "executor lost during shuffle, no ESS". Executor losses alone are an old
  topic (Scenario 03); the interview question is why a FetchFailed happens, what Spark does about it, and why losing
  a few executors can cost minutes.
- **Decision:** two causes, as in real incidents. A latent one in the job's submit options:
  `spark.shuffle.service.enabled=false`, a workaround from the 2026-10-13 NodeManager upgrade (DATA-4127) that
  stayed. A trigger outside the job: the ML platform's retraining in queue `ml` moved into the job's window
  (ML-2290), and YARN preempts the `etl` queue's youngest containers in two waves (6 during the events scan, 4 during
  the write), with no replacements. 5.5 → 7.6 min: 707 Resubmitted map tasks, stage 5 attempt 0 failed on 43
  FetchFailed, stages 3 (attempts 1, 2), 4 (0–2) and 5 (attempt 1, 1,220 tasks). 13 evidence values
  (`tests/test_scenario12_hs.py`); the fix (the shuffle service back on) is verified at 5.8 min with the same
  preemptions; the channel's "more retries / timeouts / executors" are explained away.
- **Consequences:** the solution can show the History Server quirks a learner meets (a Resubmitted task counted as a
  failed task of the stage but listed as SUCCESS; a skipped stage that also has attempts 1 and 2). Not modelled:
  YARN's PreemptionMessage (Spark ignores it), the queue's own view (capacity-scheduler properties are not in the
  driver's Hadoop configuration).


## ADR-046 — Partitioned tables and partition pruning, checked against a local Spark 3.5.9 run

- **Date:** 2026-11-15
- **Status:** accepted
- **Context:** Scenario 06 needs a job that reads a partitioned table's root, a predicate that prunes or doesn't,
  and a scan over several partition directories. The simulator only knew one directory per scan (a table, or one
  partition read with `basePath`). The backlog's cause, "the filter casts the partition column (`cast(dt as date)`)",
  had to be checked first. A local PySpark 3.5.9 run over tiny tables with the production schemas
  (`reference/local/partition_pruning.py`, output in `partition_pruning.txt`: the write's plan, scan metrics, the
  INFO driver lines) settled it. **Casting the partition column still prunes**: any deterministic predicate over
  partition columns only is a `PartitionFilters` entry (`cast(dt as string) = …`, even
  `to_date(cast(dt as string), fmt) = …`). What fails is a predicate on a column that *shadows* the partition column:
  `withColumn("dt", F.to_date("event_ts")).where(F.col("dt") == DT)`. Spark pushes it below the Project as
  `cast(event_ts as date) = DT`, rewrites it to `event_ts >= DT 00:00:00 AND event_ts < DT+1 00:00:00`
  (`UnwrapCastInBinaryComparison`) and pushes that range to Parquet (`PushedFilters`), with no partition filter, so
  every partition is listed and read. With INT96 timestamps (Spark's default writer type) the pushed range skips no
  row group; with `TIMESTAMP_MICROS` it skips row groups by their statistics, but every file is still opened.
  `FileSourceStrategy` outputs *all* partition columns from the scan, used or not. The formatted explain prints a
  Project's `Output` as its project list (`expr AS name#id`), not its output attributes (also in every YARN
  reference log with an aliasing Project).
- **Decision:**
  - Data: `InputDataset(partition_column, partitions=(TablePartition(value, volume), …), arrival_lag)`. The first
    partition is drawn from the file system's random stream exactly as the single directory was (so the day's files
    are identical whether the job reads the root or the day). The others come from their own streams, so runs that
    don't read the root stay byte-identical. `Hdfs.partition_dirs` / `list_tree` list a root.
  - Planner: `DataFrame.with_column`; `where()` pushes through Projects (substituting what they compute) and to
    the side of a join it references; `unwrap_date_cast`; `null_intolerant_refs` sees through `Cast`; the scan
    outputs every partition column; CollapseProject folds a child's aliases into the parent. The three forms of the
    enrichment's events read reproduce real Spark's plan text line for line (`tests/test_scenario06.py`).
  - Engine: `selected_partitions` evaluates the scan's PartitionFilters on each directory's values
    (`expr.eval_predicate`, `PartitioningAwareFileIndex.prunePartitions`). File splits, the scan's driver metrics
    (files, size, `number of partitions read`) and the planning gap's listing follow the selected or listed
    directories. A filter's pass rate can depend on the partition a file is in (`partition_selectivity`; the
    enrichment derives it from the events' `arrival_lag`).
  - Column statistics are not modelled: `Table.timestamp_type="INT96"`, and the engine refuses a pushed comparison
    Parquet could skip row groups with (anything but booleans and INT96 timestamps) instead of overcounting.
- **Consequences:** every existing scenario is byte-identical in its event log apart from the Project explain fix
  (ADR-047). Not modelled: partition discovery's listing job (more than 32 directories,
  `parallelPartitionDiscovery.threshold`), `PrunedInMemoryFileIndex` / catalog tables (`spark.table`), dynamic
  partition pruning, row-group skipping by statistics or dictionaries, and the HashMap order of a root's partitions
  (they are listed sorted, which only changes which task reads which file).

## ADR-047 — Driver log lines of a scan's planning; Project's explain Output

- **Date:** 2026-11-15
- **Status:** accepted
- **Context:** the simulated driver log only had `FileSourceScanExec: Planning scan with bin packing …`. At INFO,
  real 3.5.9 also logs, per `spark.read`, `InMemoryFileIndex: It took N ms to list leaf files for 1 paths.`; while
  planning each scan, `DataSourceStrategy: Pruning directories with: <partition filters>` (partitioned relations
  only, empty when there are none), `FileSourceStrategy: Pushed Filters: …` and `Post-Scan Filters: …`; and, when
  the scan's partitions are selected with partition filters, `InMemoryFileIndex: Selected N partitions out of M,
  pruned X% partitions.` (local INFO run, ADR-046). Scenario 06's learner can find the missing pruning there.
- **Decision:** `QueryRecord.planned_at` / `.scans` (each scan of the initial plan and the files its read lists);
  `yarnlogs.driver._scan_planning` and `_partitions_selected` write the lines from them, with a random stream of
  their own so the driver log's other lines keep their times. `Project.verbose_fields` prints the project list.
- **Consequences:** every scenario's driver log gains these lines and every physicalPlanDescription with an
  aliasing Project changes (`lower(regexp_extract(page_url#…)) AS campaign#…` instead of `campaign#…`); no evidence
  value of another scenario quotes either. The 2026-11-13 session log's note that "a UDF's expressions are not in
  Spark's formatted explain" was wrong: they are, in the Project's Output.

## ADR-048 — Scenario 06: a `withColumn` that shadows the partition column

- **Date:** 2026-11-15
- **Status:** accepted
- **Context:** the backlog's 06 was "filter casts partition column", which real Spark 3.5.9 prunes anyway
  (ADR-046). The interview question is how to tell from the UI that a job reads more partitions than it should,
  and why a filter that looks right doesn't prune.
- **Decision:** a code change as the cause, no fault. DATA-4398 (2026-10-20) attributes late mobile events to the
  day they happened: the events read becomes the table root, `withColumn("dt", F.to_date("event_ts"))` and
  `where(F.col("dt") == DT)` (workload param `events_read: event_date`). The events table keeps 7 days, the next
  day's first two hours have landed at 02:10, and 1.38 % of a day's events land 1–5 days late (`ARRIVAL_LAG`). Last good
  2026-10-20 (app 45702, path read, 5.6 min); incident 2026-10-22 (app 46071, 15 min): 8 partitions, 31,640
  files, 8.6 TiB, 38,285 scan tasks, the Filter keeps 12.5 %, the median scan task writes nothing. 14 evidence values
  from the Jobs, Stages and SQL tabs, the plan's Details, the driver's and an executor's logs
  (`tests/test_scenario06_hs.py`). The fix (`where(F.col("dt").between(DT, NEXT_DT))` before the `withColumn`,
  `events_read: event_date_pruned`) is verified at 5.6 min with the same rows; `maxPartitionBytes=1g` is verified not
  to help (15 min); the cast rule is a myth (planner test against the real capture).
- **Consequences:** the solution also raises the change's own data problem: events landing after the run are never
  attributed to their day. The event log is 205 MB (42,538 tasks); the History Server replays it in a few seconds
  with its default 1 GiB heap (~60 MiB used after GC).

## ADR-049 — Joins whose build side has several rows per key, checked against a local Spark 3.5.9 run

- **Date:** 2026-11-20
- **Status:** accepted
- **Context:** Scenario 07 needs an inner join whose dimension side isn't unique on the join key, so that the join
  outputs more rows than its streamed side. The simulator's joins output `match` rows per streamed row (≤ 1) and
  hashed a dimension's rows by its key count (`unique_keys`). What real Spark does with duplicates was checked
  first with a local PySpark 3.5.9 run over tiny tables with the production schemas
  (`reference/local/exploding_join.py`, output in `exploding_join.txt`):
  - the enrichment over the customer snapshot and over the same path rewritten as an SCD2 history (1–4 versions
    per customer, three appended columns) prints **the same plan** apart from expression ids; the history's new
    columns aren't read. The `SortMergeJoin`'s `number of output rows` is Σ events × versions of their customer
    (66,887 = the expected count, against 26,753 over the snapshot); its `spill size` stays 0;
  - the SMJ's buffer thresholds default to `spark.sql.sortMergeJoinExec.buffer.in.memory.threshold` = 2,147,483,632
    and `…spill.threshold` = `Int.MaxValue`: the buffered matches of a key stay in an on-heap array. One key with
    200,000 buffered rows × 2,000 streamed rows output 400 M rows with `spill size` 0 and 25 MB peak execution
    memory (only the sorts), 22 s of run time and 1.6 s of GC in one task;
  - an extra output row (1 → 4 → 16 buffered rows per key, 8 M streamed rows) costs 42–47 ns locally for the join,
    the Project above it and a noop sink, 56 ns in the 200,000-row key;
  - the fix `customers.where(F.col("is_current") & ~F.col("is_deleted"))` (and the two `where()` chains) plans
    `PushedFilters: [IsNotNull(is_current), IsNotNull(is_deleted), EqualTo(is_current,true),
    Not(EqualTo(is_deleted,true)), IsNotNull(customer_id)]`, the order our planner already produced.
- **Decision:**
  - Data: `KeySpace.rows_per_key` (mean rows per key over a dimension's keys; `freq_cv` their spread) and
    `rows_per_match` (rows per key as the other side's rows meet them, weighted by how often that side carries each
    key). `unique` when both are 1, the default: every existing dataset. The workload declares the customer
    snapshot's key (`CUSTOMER_DIM`), which no engine code read before.
  - Fault `duplicate_keys` (dataset, column, rows_per_key, rows_per_match, spread, added_columns): the dataset gets
    `rows_per_key` × the rows as files of the same size, wider by the appended columns' Parquet bytes, and
    `InputDataset.added_columns`; the queries scan `Table.with_columns(...)`. Refused on a partitioned dataset and on
    a key that already has duplicates.
  - Planner: `join(..., right_key_space=)`; a non-unique right side shuffles with its own KeySpace (the same key
    shares as the streamed side, its rows per key: `model.shuffle.dimension_row_shares`, its own random stream) and
    the `SortMergeJoin` carries `fanout` = `rows_per_match`. A broadcast hash join over duplicates is refused (its
    probe cost per extra match is unmeasured).
  - Cost model: the SMJ outputs `round(matched × fanout × w)`, with `w` the reduce partitions' weight
    (`fanout_weights`: relative std cv_build × sqrt(n (1 + cv_streamed²) / distinct), mean 1, the same in every
    attempt); every output row past the first per matched row costs `SMJ_EXTRA_OUTPUT_NS_PER_ROW` = 20 ns [ref]
    (the local 42–47 ns minus the Project, charged by its own operator). Its buffer holds no execution memory and
    never spills.
- **Consequences:** every existing scenario is byte-identical (Scenario 00's event log checked; `fanout` 1 takes the
  old code path). Downstream operators see the multiplied rows with their existing costs (the write's sort
  spills, the write and later scans grow). Limitations: ADR-028's spill model gives the write's sort the whole task
  memory while the join's input sorts still hold theirs (real Spark's TaskMemoryManager would spill the input
  sorters' unread records first, so their `spill size` would not be 0 in a run that spills as much); an on-heap
  buffer big enough to cause GC pressure or an OutOfMemoryError (a hot key with millions of rows on both
  sides) is not modelled; outer joins, broadcast joins over duplicates, many-to-many joins of two fact tables.

## ADR-050 — Scenario 07: the customer dimension becomes an SCD2 history overnight

- **Date:** 2026-11-20
- **Status:** accepted
- **Context:** the backlog's 07 was "dimension has duplicate business keys; output 50x bigger than expected". The
  interview question is how to see in the UI that a join multiplies rows, why, and why the spill it causes is not
  the problem. 50x on a 4-billion-row day would run for hours; a realistic grain change is a few versions per key.
- **Decision:** an upstream data change as the cause, no code change, fault `duplicate_keys`. CRM-2231 (live
  2026-11-06) turns `crm.db/customers_snapshot` into an SCD type 2 history backfilled since 2025-07-01, same path and
  columns plus `valid_from`, `valid_to`, `is_current`; the announcement says jobs selecting their columns are "not
  affected". 2.6 rows per customer (219 M → 575 M rows, 520 → 1,395 files), 6.2 per event (active customers'
  segment and tier change more often) [norm]. Last good 2026-11-06 (app 48748, 5.6 min); incident 2026-11-07 (app
  48925, 15 min): the same plan, the SMJ outputs 25.1 B rows from 4.1 B events, stage 5's median task reads 1.9 M
  records and writes 10.5 M, the write's sort spills 1.6 TiB to disk, 809 GiB written instead of 131 GiB, the
  aggregates read 6x the rows and output the same 61 M customers / 57,594 funnel cells. 15 evidence values
  (`tests/test_scenario07_hs.py`). The fix (`customers_current`: `is_current` before the join) is verified at 5.5 min
  with one row per event; `spark.sql.shuffle.partitions=9600` is verified to remove the spill but not the 25.1 B
  rows (10 min). The ticket's red herrings: Black Friday traffic, more memory / partitions, broadcast or salting,
  Parquet compression.
- **Consequences:** the solution covers the data repair (three partitions to rewrite, other consumers of the table),
  a contract for the table's grain and a cardinality check in the job. The incident's event log is 103 MB (15,836
  tasks). The dates fit between Scenarios 01 and 12 (2026-11-04 / 2026-11-09).

## ADR-051 — Small files and streaming-sink datasets, checked against a local Spark 3.5.9 run

- **Date:** 2026-12-05
- **Status:** accepted
- **Context:** Scenario 04 needs a day of the events table landed as hundreds of thousands of small files, and the
  roadmap asked to check the event log size and the History Server's heap for it. What real Spark does was checked
  first with a local PySpark 3.5.9 run over synthetic rows with the production schema of `web.db/events`
  (`reference/local/small_files.py`, output in `small_files.txt`):
  - a `withWatermark(...).dropDuplicatesWithinWatermark(["event_id"])` stream into a Parquet file sink
    partitioned by `dt` writes **200 files per micro-batch** (the stateful operator's shuffle has
    `spark.sql.shuffle.partitions` partitions, recorded in the checkpoint). They are named
    `part-<partition>-<random uuid>.c000.snappy.parquet` (`ManifestFileCommitProtocol`: a uuid per file), with one
    `v1` log file per batch in `_spark_metadata` at the table root. A batch `FileFormatWriter` puts one uuid per
    write job in its names. The counter's separator depends on the partitioning, not on the writer: `.c000` from a
    dynamic partition writer, `-c000` from a write without partition columns (the real YARN logs:
    `orders/dt=…/part-…-<uuid>.c000`, `customers/part-…-<uuid>-c000`). *Corrected the same day (Scenario 15's
    check): this ADR first said batch writers name `-c000`, from the local check's unpartitioned files;*
  - reading the `dt=` directory with `basePath` uses an `InMemoryFileIndex` (a listing); reading the table root
    uses the sink's log (`MetadataLogFileIndex`);
  - the same 1,056,000 rows as 3 files and as 200 files: 337.6 → 347.9 Parquet bytes per row. Per column the small
    files are up to 3.66x bigger (`user_agent`; `region` 2.19x, `page_id` 1.97x, `country` 1.16x): a dictionary per
    file. Footers are 6,168 B for a one-row-group file of the 24 columns. The enrichment's columns: +3.3 %;
  - the scan packs small files by size + `openCostInBytes` (200 files → tasks of 44–45 files), not one task per
    file; the scan's `metadata time` is 0–4 ms: it is `FileSourceScanExec.selectedPartitions` (the index's
    `listFiles` over statuses already cached), not the listing, which `spark.read` does and logs as
    `It took N ms to list leaf files`;
  - the same stream with `.coalesce(8)` after the dedup writes 8 files per batch, and the state store keeps the
    checkpoint's 200 partitions (`Coalesce 8 <- StreamingDeduplicateWithinWatermark <- Exchange`).
- **Decision:**
  - Fault `small_files` (`dataset`, `writer: streaming`, `batches`, `files_per_batch`, `footer_bytes`,
    `column_bytes`): the same rows as the usual day, re-encoded with the given Parquet bytes per row for the columns
    that differ (`Table.with_column_bytes`, so the queries' read fractions follow), laid out by
    `Hdfs.create_streaming_dataset` (`InputDataset.stream` = `StreamingLayout`). Each micro-batch's volume follows
    the hour's share of the day (`InputDataset.hourly_traffic`, the workload's 24 shares) with 8 % lognormal noise.
    Its files split it evenly (2 % noise), one row group and one HDFS block each, with a footer of ~`footer_bytes`,
    named from a substream of their own. Refused on a partitioned dataset, a dataset without a table schema or
    hourly traffic, and unknown columns.
  - `HdfsFile.footer` (0 = not described). A split reads `footer + 8` bytes of footer when it is described
    (`cost.model.footer_read`), `PARQUET_FOOTER_READ` (48 KiB) otherwise: every existing dataset is unchanged.
  - The scan's `metadata time` is `FILE_INDEX_LIST_FILES_MS` + `FILE_INDEX_LIST_FILES_MS_PER_FILE` × files [ref]
    (the same random draw as before). It used to be the listing time (`FILE_LISTING_MS_PER_FILE` × files), which
    stays in the planning gap and the driver's `It took N ms` line.
  - Files of unpartitioned tables are named `-c000`, files in a `col=value` directory `.c000`
    (`runtime.file_counter`).
  - `MAX_DIRECTORY_ITEMS` = 1,048,576 (`dfs.namenode.fs-limits.max-directory-items`): `Hdfs` refuses a create past
    it, as the NameNode does (`MaxDirectoryItemsExceededException`).
  - `slots=True` on `HdfsFile`, `Block`, `RowGroup` and `PartitionedFile`: the incident's 864,000 files simulate in
    32 s and 3.4 GB of RSS.
- **Consequences:** the other scenarios' event logs differ only in the scans' `metadata time` (Scenario 06's
  2,019 ms is now 15 ms), and their container logs only in the unpartitioned tables' file names (`-c000`). No evidence value,
  hint or test quotes either; no timing changed. Scenario 04's incident log is 142 MB (23,158 tasks), and the
  History Server replays it with its default 1 GiB heap. Not modelled: the sink's `_spark_metadata` log and readers
  of a table root through it, empty micro-batches, the stream's own checkpoint files.

## ADR-052 — Scenario 04: the events arrive from a streaming sink, 864,000 files a day

- **Date:** 2026-12-05
- **Status:** accepted
- **Context:** the backlog's 04 was "small files / tiny tasks: an input of ~120k small files". The interview
  question: how small files show in the UI, why the split settings don't fix them, and where the fix belongs.
  One task per file (the RDD API, Hive SerDe tables) is not how a DataFrame Parquet scan reads small files: it packs
  them (ADR-051), so the tasks are file-heavy rather than tiny.
- **Decision:** an upstream writer change as the cause, no code change, fault `small_files`. INGEST-812 (live
  2026-11-24 00:00 UTC) replaces the hourly batch that writes `web.db/events` with a Structured Streaming query:
  dedup within a 5-minute watermark, Parquet sink partitioned by `dt`, 20 s trigger. 4,320 micro-batches × 200
  files = 864,000 files of ~1.6 MiB for the same rows (the hourly batch: 4,300 × 284 MiB). Column sizes from
  ADR-051's per-column ratios (332 B per row instead of 291). Last good 2026-11-24 (app 51981, dt=2026-11-23,
  5.5 min); incident 2026-11-25 (app 52162, dt=2026-11-24, 7.0 min): a 51.8 s driver listing before query 0,
  18,908 scan tasks of ~46 files instead of 5,203, `scan time` 3.77 → 5.32 h, 18,908 shuffle blocks per reduce
  task instead of 5,141 (the join stage barely changes). 13 evidence values (`tests/test_scenario04_hs.py`),
  among them the file names in an executor's log, which identify the writer (a uuid per file, part numbers
  0–199). Verified: a compacted day (5.6 min) and `.coalesce(8)` in the stream (34,560 files, 5.6 min) fix it;
  `maxPartitionBytes=1g` (4,743 tasks, 7.2 min) and `openCostInBytes=1m` (7.0 min) don't. The ticket comes from
  hdfs-ops (1.73 M NameNode objects in a day, the audit log blaming the reader); the channel's red herrings:
  Black Friday traffic, `maxPartitionBytes`, `openCostInBytes`, `parallelPartitionDiscovery.threshold`.
- **Consequences:** the solution covers the producer's fix and its trade-offs, why a streaming sink's output
  can't be compacted in place (`_spark_metadata`), HDFS's directory limit (a 15 s trigger would fail every
  evening), namespace quotas and file-size contracts. The slowdown is a lower bound (ADR-053). The dates follow
  Scenario 12 (2026-11-14).

## ADR-053 — The per-file read cost is low; its re-calibration is deferred

- **Date:** 2026-12-05
- **Status:** accepted
- **Context:** a scan task pays per file opened `HDFS_READ_OPEN_MS` (6 ms: NameNode `getBlockLocations` + DataNode
  connect), the footer read and the reader's set-up: ~6.5 ms of `scan time` per file in Scenario 04 (1.55 h over
  860,000 extra files). Two real measurements say a small file costs more:
  - `ref07-driver-bound` (YARN reference cluster): 600 files of ~1.2 KB took 24.3 s of `scan time` (40 ms per
    file), 29.4 s of executor run time in 19 tasks (49 ms per file) and 5.8 s of CPU (9.6 ms per file), on a
    single-node HDFS with short-lived JVMs;
  - the local 3.5.9 run (page-cached files, no HDFS, warm repetitions): +2.6–2.9 ms of task CPU per extra file
    (`small #1/#2` against `big #1/#2` in `small_files.txt`), where the model charges ~0.6 ms of CPU per file.
- **Decision (the user's, 2026-12-05):** keep the current per-file cost. A higher one changes every scenario's
  timings (medians, locality counts, the task ids quoted in 03, 09 and 12), so every evidence table would have to
  be regenerated and every solution re-checked: that is a session of its own. Scenario 04's 5.5 → 7.0 min is a
  lower bound. With ~25 ms per file it would be about 8.5 min, and the cause, the evidence and the fixes would be
  the same.
- **Consequences:** a re-calibration session (backlog): measure the open cost on a multi-node HDFS with warm
  executors (a reference job reading ~20,000 files of 1–2 MB), split it into NameNode RPC, DataNode connect,
  footer read and reader set-up CPU, then re-baseline all scenarios.

## ADR-054 — Repartition and dynamic partition writes, checked against a local Spark 3.5.9 run

- **Date:** 2026-12-05
- **Status:** accepted
- **Context:** Scenario 15 needs `repartition(cols)` before a write partitioned by a second, low-cardinality
  column. The simulator had no repartition, and its write tasks wrote exactly one file each. A local PySpark 3.5.9
  run wrote the same 2,000,000 enriched rows (the production schema, an events x customers sort-merge join, 200
  countries, the biggest 19 %) in seven ways (`reference/local/skewed_output.py`, output in `skewed_output.txt`):
  - `partitionBy("dt", "country")` straight after the join writes a file per task per country (9,590 files from
    48 tasks), sorted by the partition columns first (`Sort [dt ASC NULLS FIRST, country ASC NULLS FIRST]`), with
    twice the bytes and an 80x longer job commit than one directory of 48 files;
  - `repartition("dt", "country")` plans `Exchange hashpartitioning(dt, country, n), REPARTITION_BY_COL`; AQE
    coalesces it (`AQEShuffleRead coalesced`); every country's rows end up in one task (19.1 % in the biggest);
    one file per country. `repartition(192, ...)` is `REPARTITION_BY_NUM`: not coalesced, 69 of 192 tasks empty;
  - `spark.sql.files.maxRecordsPerFile` splits one task's directory into `.c000`, `.c001`, ... (the dynamic
    partition writer's bucket-style counter; unpartitioned writes name `-c000`);
  - `SELECT /*+ REBALANCE(dt, country) */` plans `REBALANCE_PARTITIONS_BY_COL`; AQE splits the big partitions
    (`AQEShuffleRead coalesced and skewed`, 11 partitions into 35 splits), the biggest task 3.2 %. PySpark can't
    pass columns to `DataFrame.hint` (strings are rejected by the hint, `Column`s by PySpark), so it goes through
    SQL;
  - a salt (`pmod(hash(event_id), 8)`) in the repartition: `hashpartitioning(dt, country, pmod(hash(event_id,
    42), 8), n)`, the biggest task 5 %, 1,454 files;
  - each file after a task's first cost 13–15 ms of task time and ~5.1 KB of output;
  - reading the day back with basePath lists 200 `country=` directories in a Spark job ("Listing leaf files and
    directories for 200 paths", 200 tasks, outside any SQL execution): more than
    `parallelPartitionDiscovery.threshold` (32).
- **Decision:**
  - DSL and planner: `DataFrame.repartition(*cols, key_space=, num_partitions=)` (columns or expressions);
    `ShuffleExchange.origin` (`ENSURE_REQUIREMENTS`, `REPARTITION_BY_COL`, `REPARTITION_BY_NUM`) in its explain
    arguments; AQE's coalescing only when every shuffle a stage reads has a supported origin. `__partition_columns`
    prints as Spark's JSON array (`["dt","country"]`).
  - Writes: `WriteSink.partition_dirs` (directory, partition values, share) and `partition_key`. A task's files are
    the directories its rows fall in: the values its reducers hold when it reads a shuffle on (a superset of) the
    partition columns whose every value is placed (`KeySpace.hot` summing to 1), otherwise a multinomial sample
    of the day; split at `maxRecordsPerFile`. Every file after the first costs `PARQUET_WRITER_OPEN_NS` (14.5 ms
    of CPU [ref]) and `HDFS_CREATE_MS` (10 ms [norm]) and adds `PARQUET_FILE_OVERHEAD_BYTES` (5.1 KB [ref]). The
    write metrics count every file and directory; the job commit charges every file. A new Parquet writer logs its
    lines per file; reader lines print every partition value (`[20788,DE]`).
  - Data: 25 shop countries (`COUNTRIES`, the home market 23.2 % [norm]) instead of hundreds of visitor countries,
    so a day's directory holds ≤ 32 partition directories and is listed serially, as Scenario 15's downstream reads
    do. The parallel listing job is not modelled (it would need an RDD job outside SQL executions).
- **Consequences:** every existing scenario's event log and container logs are byte-identical (00 and 03
  regenerated and compared). Not modelled: AQE's skew splits (`REBALANCE`, also Scenario 01's skew join),
  the parallel listing job, the extra per-partition rename of a dynamic overwrite's commit, per-file encoding
  inflation of tiny output files (beyond the fixed overhead), `repartitionByRange`, bucketing.

## ADR-055 — Scenario 15: `repartition("dt", "country")` before `partitionBy`

- **Date:** 2026-12-05
- **Status:** accepted
- **Context:** the backlog's 15 was "`repartition(low-cardinality col)` before write: the write stage takes
  forever, downstream reads 40k files". The two halves are the two sides of one decision: partitioning a table by a
  low-cardinality, skewed column either gives every task every value (many small files) or every value one task
  (skew).
- **Decision:** a code change as the cause (workload param `write_layout`), no fault. Release 2.6 (BI-3107,
  deployed 2026-12-01 14:20) writes `events_enriched` with `repartition("dt", "country")` and
  `partitionBy("dt", "country")`, "one file per country instead of 60,000 a day". Last good 2026-12-01 (app 53240,
  dt=2026-11-30 Cyber Monday, 5.4 min); incident 2026-12-02 (app 53419, 1.5 h): 25 write tasks, Germany's
  935 M rows (23.2 %) sorted (102 GiB spilled to disk) and written in 80 minutes, 25 files, the next query's
  partial aggregation losing the files' customer clustering (61 M → 3.78 B rows). 14 evidence values
  (`tests/test_scenario15_hs.py`). Verified: the salted repartition (`salts` = 32: 10.6 min, 796 files); more
  executor memory (87 min), 4,800 shuffle partitions (86 min) and `maxRecordsPerFile` (91 min) don't help;
  dropping the repartition writes 60,000 files and spends 5.5 minutes in the driver's job commit (12.5 min). The
  `REBALANCE` hint is the solution's other fix, checked on real Spark only (ADR-054).
- **Consequences:** the solution weighs the layout itself (row-group skipping on files sorted by country instead
  of directories), the price of the extra shuffle, and review / CI checks on a column's cardinality and skew. The
  dates follow Scenario 04's (2026-11-25).

## ADR-056 — Cached DataFrames under AQE, checked against ref04 and a local Spark 3.5.9 run

- **Date:** 2026-12-05
- **Status:** accepted
- **Context:** Scenario 13 needs a DataFrame that several actions reuse, without and with `cache()`. ref04 (YARN)
  has cache/persist over a plain scan, with no exchange in the cached plan. What it can't show is a cached plan with
  a broadcast join and a sort-merge join under AQE, and what each action posts. A local PySpark 3.5.9 run reuses the
  enrichment (events x page catalog (broadcast) x customers (sort-merge join), the production schema, 6 M events,
  24 shuffle partitions) for four actions, without cache (A), with `cache()` (B), with `persist(...)` (C), and
  measures what a cache costs (D) (`reference/local/cache_reuse.py`, output in `cache_reuse.txt`).
- **Findings:**
  - Without cache every action plans the whole lineage again: the write and both aggregates each scan the 6 M
    events and run both joins (executions 4–6). Exchange reuse works only inside one plan. A job's skipped stages
    are its own query's map stages.
  - An aggregate on (`dt`, `customer_id`) over the join needs no exchange: the join's `hashpartitioning(customer_id)`
    satisfies it, so the aggregation runs in the join's stage (execution 6: the stage reads the join's two shuffles
    and writes none).
  - With `cache()`, the first action builds the cache inside its own SQL execution. The cached plan's own
    `AdaptiveSparkPlanExec` runs synchronously on the query thread, and its jobs carry the outer execution id. It
    posts `SparkListenerSQLAdaptiveSQLMetricUpdates` (the metrics of each new stage plan, pre-order down to the
    stage leaves, `metric_json_order`; reused nodes keep their ids) rather than plan updates. The three updates of
    B1 carry 45, 34 and 11 metrics. Then one job (`submitJob` over the persisted RDD: no `spark.rdd.scope`,
    ResultTasks, the inner map stages recreated as skipped parents) stores every partition.
  - Later queries read it as `TableCacheQueryStage` over `InMemoryTableScan` / `InMemoryRelation` (the cached plan
    printed under it). A warm cache gives a stage update and an immediate replan, with no job.
  - The cached plan's final stage isn't coalesced: with `canChangeCachedPlanOutputPartitioning` (true),
    `CacheManager` clones the session with `spark.sql.adaptive.applyFinalStageShuffleOptimizations` and
    auto-bucketed scans off (bytecode of `CacheManager.getOrCloneSessionWithConfigsOff`). The cache has the join's
    partitions.
  - The cached RDD: named after the cached plan's tree string (abbreviated to 1,024 chars), `MEMORY_AND_DISK`
    deserialized (`StorageLevel(disk, memory, deserialized, 1 replicas)` in the explain), call site = the building
    action. A read reports the whole block as input bytes and one input record per CachedBatch (10,000 rows).
  - `unpersist()` posts `SparkListenerUnpersistRDD` right after the action's `SQLExecutionEnd`. The ContextCleaner
    posts a second one later, when the driver GCs the RDD.
  - Executor log lines (ref04): `MemoryStore: Block rdd_X_Y stored as values in memory (estimated size …, free …)`,
    `Executor: 1 block locks were not released by task …` + `[rdd_X_Y]`, `BlockManager: Found block rdd_X_Y
    locally`, `BlockManager: Removing RDD N`. The driver logs no `BlockManagerInfo` lines for them.
  - Cost (D): building a cache of the enriched rows added 4,633 ns per row (16 columns: ~290 ns per value; CPU, no
    I/O), reading every column back cost 198 ns per row, and a Parquet scan of the same rows 636 ns. The
    MemoryStore held 49.6 B per row against a sizeInBytes estimate of 119.2.
- **Consequences:** ADR-057 implements this. Dynamic allocation keeps executors with cached blocks
  (`cachedExecutorIdleTimeout` is infinite by default).

## ADR-057 — The simulator's cache model

- **Date:** 2026-12-05
- **Status:** accepted
- **Context:** ADR-056's behaviour, in the planner, the runtime, the event log and the container logs, without
  changing any existing scenario.
- **Decision:**
  - DSL and planner: `DataFrame.cache()` registers a `CachedRelation`: its own `AdaptiveExecution` (stage names
    `c<k>.`, no final-stage shuffle optimization) and the RDD name. Later plans that contain the DataFrame get
    `InMemoryTableScan` (inner children: `InMemoryRelation` and the cached plan) under a `TableCacheQueryStage`;
    `unpersist_after` on a query drops it after its `SQLExecutionEnd`.
  - Runtime: the first query that needs the relation runs the cached plan's stages inside its own execution
    (`_build_cache`: inner jobs, `SQLAdaptiveSQLMetricUpdates`, then the build job, `CACHE_BUILD_JOB_LAG_MS` after
    the last map stage). Its tasks (`CacheSink`) store their partition on their executor (`CachedBlock`: bytes =
    rows x the columns' stats size x `CACHE_COMPRESSED_SHARE`, batches of `CACHE_BATCH_ROWS`). Reads
    (`CacheSource`) are one task per block, `PROCESS_LOCAL` on the executor holding it (the TaskScheduler's
    executor-level locality: `pref_executors`, `for_executor`); a remote read pays the fetch. CPU:
    `CACHE_BUILD_NS_PER_VALUE` and `CACHE_READ_NS_PER_VALUE` [ref]. Execution memory per task is what the unified
    region leaves after storage (at most the storage region). Executor metrics carry the storage memory.
  - Storage guard: a block that would take an executor's cached bytes past its storage region
    (`spark.memory.storageFraction` of the unified region) raises `NotImplementedError`. Eviction by execution
    memory, blocks dropped to disk (`MEMORY_AND_DISK`) and recomputation of lost blocks are not modelled. So a
    cache must fit in the storage regions (Scenario 13's fits on 24g executors, not on 16g).
  - Event log: `SQLAdaptiveSQLMetricUpdates` with new accumulator definitions, `UnpersistRDD`, the cached RDD in the
    RDD infos of the stages that build and read it, no `spark.rdd.scope` on the build job. Container logs: the
    stored, lock, found and removing lines of ADR-056.
  - Refused rather than guessed: two caches built by one query, an executor holding cached blocks being lost
    (blocks would have to be recomputed), a retried build task.
- **Consequences:** every existing scenario's event logs and container logs are byte-identical (all 11
  regenerated and compared). Not modelled: the ContextCleaner's second `UnpersistRDD`, `persist()` with other
  storage levels (`DISK_ONLY`, serialized), `localCheckpoint`, eviction and disk blocks, the Storage tab's
  per-block page beyond what the RDD infos give. `CACHE_COMPRESSED_SHARE` comes from local keys that sit close
  together after the join's sort: on the optimistic side for production keys.

## ADR-058 — Scenario 13: the aggregates recompute the `enriched` DataFrame

- **Date:** 2026-12-05
- **Status:** accepted
- **Context:** the backlog's 13 was "a workload reusing a DataFrame; cache / persist, the Storage tab". The classic
  mistake is reusing a DataFrame across actions without realizing that each action recomputes it. The classic
  answer, "add `cache()`", isn't always the best fix.
- **Decision:** a code change as the cause (workload params `aggregates_from` and `funnel_by_campaign`), no fault.
  Release 2.7 (BI-3150, deployed 2026-12-04 15:05) adds a campaign column to the funnel and makes both aggregates
  group the `enriched` DataFrame instead of reading `events_enriched` back. Last good 2026-12-04 (app 53781,
  dt=2026-12-03, 5.6 min); incident 2026-12-05 (app 53958, 11.2 min): three scans of the day's 1.2 TiB of raw
  events (5,233 tasks each), both joins three times, task time 12.5 h → 26.6 h. Side effects that follow:
  `daily_funnel` writes 2,400 files of ~17 KiB (its 1.38 M groups' partial aggregates are 50 MB per reducer, too
  big to coalesce), and `customer_daily_activity` writes 1,200 (no exchange of its own: the join's partitions,
  coalesced in pairs). 15 evidence values (`tests/test_scenario13_hs.py`). Verified: reading the table back with the
  campaign column (5.9 min) is the fix. `cache()` + `unpersist()` works on 24g executors (8.4 min: the build costs
  2.4 min against the 44-s write stage, and 214.9 GiB of batches) and doesn't fit the storage regions on 16g.
  Recomputing without the campaign column still takes 9.2 min.
- **Known limitation, deferred:** a shuffle's reduce-partition split is drawn per map task, so the same exchange
  run again on the same data spreads its rows a little differently. The incident's three sort-merge joins report
  4,075,048,651 / …677 / …654 rows where real Spark would report one number. Making the draw a function of the data
  (and summing a coalesced task's matches per original reducer) changes every scenario's bytes, so it waits for a
  re-baseline session. The evidence quotes only data-determined counts (the scans, the broadcast join), and the
  solution names the limit.
- **Consequences:** the solution compares the two fixes on cost (memory, CPU to build, bytes read) and answers the
  "skipped stages mean reuse" myth with the jobs' own stages. The dates follow Scenario 15's.

## ADR-059 — Python UDFs in SQL, checked against ref06 and a local Spark 3.5.9 run

- **Date:** 2026-12-05
- **Status:** accepted
- **Context:** Scenario 10 needs what a Python UDF does to a SQL plan, its metrics, its cost and its logs. ref06
  (YARN) has the three Python plan nodes and the runners' `Times:` lines, but on one task of 571,429 rows: worker
  start-up is most of its time. Too little to measure a cost per row.
- **Decision:** a local run of the enrichment's scan stage (`reference/local/python_udf.py` + `.txt`, local[4],
  4 M events, each variant twice) with the campaign column computed in 12 ways: none (Z), the native regexp (A),
  the release's row UDF (B), B with each Arrow conf (C, D), `useArrow=True` (D2), one UDF returning a struct (E),
  pandas UDFs mapping the row function (F), the native `parse_url` fix (G), and trivial UDFs (H1–H3). Findings
  the simulator follows:
  - **Plan.** `ExtractPythonUDFs` puts the calls in a `BatchEvalPython` (`ArrowEvalPython` for eval types 101 and
    200, with the eval type as the last argument). Below it is a Project that prunes the row (the whole row is kept
    in the JVM). Above it is a Project that aliases `pythonUDF<i>`, which are ids allocated once per query and kept
    by AQE's replans. Arguments are deduplicated: the URL is sent once for five calls. Literals are sent with every
    row. The node isn't code-generated, so the codegen stage is split around it, with an `InputAdapter` above it.
  - **Metrics.** `data sent to Python workers` (size), `data returned from Python workers` (size),
    `number of output rows` (sum), in that order. They are created when the node is built (a `val`), so their ids
    precede the stage's lazily created metrics. Every byte matched: row UDFs pickle batches of 100 rows (protocol 2
    out, 5 back), and Arrow sends record batches of 10,000 rows with ~560 bytes of metadata each.
  - **Durations.** The codegen stage below the node runs in the writer thread. It gets ahead of the worker by only
    what the socket buffers hold (4.6–9.2 MB), and it reports its time twice: the batching iterator asks `hasNext`
    twice at the end. Plan B: 109.8 s below, 59.0 s above, for 61.7 s of tasks.
  - **Cost and CPU.** Per row, a row UDF costs 1.4 µs + 8.1 ns per byte sent + 0.3 µs per extra result, plus the
    function itself (the release's `utm_param`: 3.9 µs per call). The task's CPU time stays flat (A 1,378 ns per row,
    B 1,400), while run time grows by the whole Python time (1,709 → 15,212). `useArrow` (D2: 18,828) and pandas
    UDFs that map the row function (F: 17,990) are slower than B. The struct UDF (E: 10,449) is faster, but it isn't
    simulated.
  - **Conf.** `spark.sql.execution.arrow.pyspark.enabled` doesn't touch UDFs (plan C equals B).
    `spark.sql.execution.pythonUDF.arrow.enabled` makes `@udf` eval type 101, but PySpark reads it when `F.udf`
    creates the UDF, so a UDF created before it's set keeps type 100 (plan D equals B).
  - **Workers.** The first task on each core forks a worker (`boot` ~400 ms, `init` ~230 ms). Later tasks reuse an
    idle one, and their `boot` is negative: minus the idle gap, since the worker started waiting before the task
    started. Arrow's allocator lines appear once per JVM, at its first Arrow task.
  - **The native fix.** `lower(url_decode(parse_url(page_url, 'QUERY', name)))` costs 1,585 ns per value.
    `ParseUrl` is a `CodegenFallback`, so its Project isn't code-generated, and `url_decode` prints as
    `staticinvoke(UrlCodec$ …)`. It gives the same values as the UDF (20,000 URLs agree). On 3.5, `url_decode`
    throws on a malformed escape (`try_url_decode` is 4.0).
- **Consequences:** the report's plan-equality check now strips the JVM's object hashes. The first version printed
  "False False" for identical plans. `--check` re-runs the value check alone on an earlier run's input files.

## ADR-060 — The simulator's Python UDF model

- **Date:** 2026-12-05
- **Status:** accepted
- **Context:** ADR-059's findings, in the simulator's chain workload → cost → scheduler → event log, without
  hand-typed metrics.
- **Decision:**
  - **Planner.** `PythonUDF` expressions (eval type 100 / 101 / 200, the value's size and null share, the
    function's ns per call). The DataFrame planner extracts them from a Project as `ExtractPythonUDFs` does:
    `Project(aliases of pythonUDF<i>) → EvalPython → Project(pruned)`, with no CollapseProject across it.
    `EvalPython` takes its three metric ids eagerly, at construction and at every copy. `Project.codegen` is false
    when an expression is a `CodegenFallback` (`parse_url`).
  - **Cost.** AQE's op builder turns the node into a `python` op with a `PythonCost`: bytes sent and returned per
    row and batch (the pickle / Arrow framing above), the worker's wall time per row, GC per row and byte, and the
    task thread's own CPU per row (1.6 ns per byte sent + 170 ns per extra result: the row rebuild that cancels the
    writer thread's uncounted scan).
  - **Time.** On a CPU-saturated node (as many task slots as cores, like the reference box), the Python time adds
    to the task's run time, scaled by host speed and noise. Executor CPU Time adds only the task-thread part. The
    first `cores` Python tasks of an executor get a new worker (boot + init), and later ones reuse a worker (init).
    The non-Python path draws the same random numbers as before, so every other scenario is byte-identical.
  - **Metrics.** The node's three metrics come from the cost per task (an empty task sends the 4-byte end marker
    for row UDFs, nothing for Arrow). The codegen stage below the node reports twice its writer's time: boot + init +
    the larger of the upstream work and the pipeline minus what the socket buffers hold. The stage above reports
    the old formula plus the worker's init.
  - **Lineage and logs.** The node's RDD scope has two `MapPartitionsRDD`s, and a non-codegen Project has one. The
    executor log has a `PythonUDFRunner` / `ArrowPythonRunner` `Times:` line per task, when its worker sends the last
    result (a reused worker's `boot` = minus its idle gap, from a FIFO of idle workers), and Arrow's allocator lines
    at the first Arrow task of each JVM.
- **Not modelled:** a Python node in a side op (a join's build side), workers' memory (PySpark memory or
  `memoryOverhead`), `spark.python.worker.reuse=false`, UDFs returning structs, MapInPandas / grouped pandas
  UDFs. Each raises or isn't reachable from a workload.

## ADR-061 — Scenario 10: five columns from a row-at-a-time Python UDF

- **Date:** 2026-12-05
- **Status:** accepted
- **Context:** the backlog's 10 was "a Python UDF bottleneck". The classic symptom is that CPU time doesn't explain
  run time, and the classic wrong answers are "turn on Arrow" and "rewrite it as a pandas UDF".
- **Decision:** a code change as the cause (workload param `utm_columns`, no fault). Release 2.8 (BI-3188, deployed
  2026-12-08 16:20) computes five UTM columns with `utm_param(page_url, F.lit("utm_…"))`. Last good 2026-12-08
  (app 54493, dt=2026-12-07, release 2.7.1 with the funnel by campaign, 5.9 min). Incident 2026-12-09 (app 54671,
  16.3 min): stage 2's run time is 9.4 → 36.5 h and its CPU time 7.1 → 6.9 h. 897.4 GiB are sent to Python for
  4,133,851,247 rows. 14 evidence values (`tests/test_scenario10_hs.py`), including the REST API's CPU time (the
  stage page doesn't show it, so the ticket quotes the team's dashboard). Verified: the built-in functions are the
  fix (9.0 min; CPU 14.7 h, the work back on the task thread). `arrow.pyspark.enabled` changes nothing.
  `pythonUDF.arrow.enabled` / `useArrow` take 19.7 min, a pandas UDF 19.1 min, and 80 executors 8.8 min for ~47
  vcore-hours.
- **Known gap, deferred:** the JVM's costs are [norm] values, about 4.2x the local box (`PARSE_NS` 2,100 against
  546 locally). The Python costs and `PARSE_URL_DECODE_NS` are [ref] values, used unscaled. Python's share of a
  stage is therefore understated, by up to 4x if the cluster's cores are as fast as the box's. Scaling either side
  re-baselines every scenario (or S10's numbers), so it waits for the calibration session (ROADMAP, with ADR-053's
  and ADR-058's re-baselines).
- **Consequences:** the solution teaches what CPU time measures (the task thread), why a codegen duration under a
  Python node exceeds the tasks' time, and why the fix makes CPU time go up. The dates follow Scenario 13's.

## ADR-062 — Driver-side work, checked against ref07 and a local Spark 3.5.9 run

- **Date:** 2026-12-06
- **Status:** accepted
- **Context:** Scenario 11 needs what a driver-bound PySpark step looks like: the jobs of `toPandas()` and
  `createDataFrame(pandas_df)`, how task results reach the driver, what the driver logs meanwhile, and what each
  step costs per row. ref07 (YARN) has the call sites (`collect at <container dir>/ref07_driver_bound.py:15`,
  `toPandas at …:18`), three `TaskGettingResult` events (results up to 9.3 MB) and the gaps of a `time.sleep` loop.
  But it runs with Arrow on and on too few rows to measure a cost per row, and it has no `createDataFrame`.
- **Decision:** a local run (`reference/local/driver_bottleneck.py` + `.txt`, local[4], 2 M customers of a
  `customer_daily_activity` day, each variant twice): the release's code with Arrow off (R) and on (A), the score as
  Spark expressions (N), `mapInPandas` of the release's code (X), and toPandas past `spark.driver.maxResultSize=16m`
  (M). Findings the simulator follows:
  - **Plans.** A query with no exchange, aggregate, join or subquery isn't adaptive: no `AdaptiveSparkPlan`, one
    plan at SQLExecutionStart and no update. toPandas plans `Project ← ColumnarToRow ← Scan parquet`; the write
    over `createDataFrame` plans `Execute InsertIntoHadoopFsRelationCommand ← WriteFiles ← * Scan ExistingRDD`, the
    RDD printed as `MapPartitionsRDD[n] at applySchemaToPythonRDD at NativeMethodAccessorImpl.java:0`.
  - **Jobs and RDDs.** Non-Arrow toPandas is `collectToPython`: a job whose `callSite.short` is
    `toPandas at <script path>:<line>` (SCCallSiteSync), scope `collect`, its last RDD in `mapPartitionsInternal`.
    `createDataFrame` builds `ParallelCollectionRDD` (parallelize, `readRDDFromFile at PythonRDD.scala:289`) →
    `PythonRDD` → `MapPartitionsRDD` ×3 (`SerDeUtil.scala:117`, `:69`, `applySchemaToPythonRDD`) before any
    action, with `defaultParallelism` slices.
  - **Results.** A task result above `spark.task.maxDirectResultSize` (1 MiB) goes through the executor's
    BlockManager (`taskresult_<tid>`), a `task-result-getter` thread (4) fetches it: TaskGettingResult, Getting
    Result Time, `Added` / `Removed taskresult_…` and the first fetch's `TransportClientFactory` line on the driver,
    `… bytes result sent via BlockManager)` on the executor. The results cost 28.41 B per row (spend never null).
    Past `maxResultSize` the job aborts (`Total size of serialized results of 5 tasks (17.4 MiB) is bigger than
    spark.driver.maxResultSize (16.0 MiB)`).
  - **Tasks that carry rows.** Each `createDataFrame` task holds its slice of pickled rows (30.54 B per row): the
    driver warns once per stage, `Stage N contains a task of very large size (X KiB)`, and each task starts a Python
    worker (`PythonRunner: Times:`).
  - **Costs per row (R, Python's clock).** Decode in the JVM 135 ns, toPandas' Python side 25,261 ns, the `apply`
    14,009 ns, `pd.cut` 156 ns, `createDataFrame` 19,287 ns. With Arrow (A) toPandas costs 42 ns and
    `createDataFrame` 271 ns; the `apply` doesn't change. N's expressions give the same 2,000,000 scores.
  - **Logs.** The driver logs nothing during the Python work (R0: 1 min 56 s between `Job 2 finished` and the
    write's committer lines).
- **Consequences:** the driver and Python costs are [ref] values used unscaled (ADR-061's convention). Arrow's
  toPandas (`collectAsArrowToPython`) and `mapInPandas` are measured but not simulated.

## ADR-063 — The simulator's driver-side model

- **Date:** 2026-12-06
- **Status:** accepted
- **Context:** ADR-062's findings in the chain workload → cost → scheduler → event log, without hand-typed metrics,
  and with every existing scenario byte-identical.
- **Decision:**
  - **Static executions.** `LCollect` (`df.to_pandas(name, py_ns_per_row, result_row_bytes)`) and a write over
    `LLocalRows` (`spark.create_dataframe(name, columns, pickled_row_bytes)`) are planned as `StaticExecution`s: no
    AQE, the plan posted once (`runtime._run_static`). The collect's sink is `ResultSink(collect=True)`; its rows
    are stored in `SparkSession.collected[name]`, and `create_dataframe` reads that count.
  - **Driver time.** After the collect's job: decode (JVM, before SQLExecutionEnd), then toPandas' Python side and
    the script's own `py_ns_per_row` (after it); before the write's planning, `createDataFrame`'s Python side. Each
    is `rows × ns` with ±4 % noise, recorded in `AppRun.driver_work`. No job or task runs meanwhile.
  - **Results.** A collect task's result bytes are rows × `result_row_bytes`. Above 1 MiB it is indirect: the
    task's core is freed at the StatusUpdate (`TaskScheduler._status_update`), and the earliest free of 4 getter
    threads fetches it (fixed + bytes / 200 MB/s, plus a connection on the first fetch per executor), posting
    TaskGettingResult at the fetch start; the task's Finish Time is the fetch's end. Every result counts against
    `spark.driver.maxResultSize` (conf, default 1g); passing it raises `NotImplementedError` (the abort isn't
    modelled).
  - **Local rows.** `LocalRowsSource.slices(defaultParallelism)` splits the rows in pickle batches of 1,024; each
    task's bytes (`TaskResult.task_bytes`) add deserialization and launch time, and the driver serializes the tasks
    one after another before launching them. The task runs a Python worker (boot / init as for UDFs) that
    unpickles its rows.
  - **Call sites.** `toPandas` jobs carry `callSite.short` = `toPandas at <container work dir>/<script>:<line>` and
    `collectToPython`'s long form; other actions keep the Py4J call site.
  - **Logs.** Executors: `MemoryStore: Block taskresult_N stored as bytes in memory`, `… bytes result sent via
    BlockManager)`, `PythonRunner: Times:`. Driver: `Added` / `Removed taskresult_N`, `TransportClientFactory`, the
    large-task WARN.
  - **Byte identity.** The new paths draw random numbers only when a stage has a collect sink or local rows; the
    regenerated 13 scenarios (2,691 files) match the previous build byte for byte.
- **Not modelled:** Arrow's toPandas / createDataFrame, `collect()` of Row objects (the same path, without pandas),
  the maxResultSize abort, the driver's memory (heap and the Python process in the container), the schema-inference
  job of `spark.read.parquet`, the `PythonAccumulatorV2` driver line, and indirect results of broadcast builds
  (BroadcastSink results above 1 MiB). See ROADMAP.

## ADR-064 — Scenario 11: engagement scores in pandas on the driver

- **Date:** 2026-12-06
- **Status:** accepted
- **Context:** the backlog's 11 was "driver bottleneck: collect / toPandas + a driver-side loop; cluster idle".
  The lesson: Spark's UI measures jobs, stages and tasks, and driver time shows up only as empty space between
  them.
- **Decision:** a code change as the cause (workload param `crm_scores`, no fault). Release 2.9 (CRM-2290,
  deployed 2026-12-11 15:40) moves a data scientist's notebook into the job: toPandas of the day's buyers
  (`spend IS NOT NULL`, 11 % of `customer_daily_activity`'s 61 M rows), `apply(engagement_score, axis=1)`, `pd.cut`,
  `createDataFrame(pdf)` and a write to `crm.db.engagement_scores/dt=…`. Last good 2026-12-11 (app 55036,
  dt=2026-12-10, release 2.8.1 = S10's fix, 9.0 min). Incident 2026-12-12 (app 55217, 15.8 min): 6,705,593 rows,
  217.8 MiB of results (165 of 166 indirect), a 6.7-min gap between job 8 (toPandas, 1 s) and job 9 (the write,
  2 s), 6 min 43 s without a driver log line, the large-task WARN (1454 KiB). 16 evidence values
  (`tests/test_scenario11_hs.py`). Verified: the native expressions are the fix (9.1 min); 80 executors or a 16g /
  4-core driver leave the gap as it is; past `maxResultSize` the simulator refuses.
- **Consequences:** the channel's Arrow idea is answered with the local measurements (it would cut the gap to
  ~1.6 min), not a simulation, until Arrow's toPandas is modelled (ROADMAP). The dates follow Scenario 10's.

## ADR-065 — GC pressure, checked against ref02 / ref04 and a local Spark 3.5.9 run

- **Date:** 2026-12-06
- **Status:** accepted
- **Context:** Scenario 08 needs what GC pressure looks like in the UI: GC Time per task, stage and executor, the
  executors' GC log lines, and the peak JVM memory metrics. The YARN references with heap use (ref02 spill, ref04
  cache reuse) only show a heap with room: GC at 1–4 % of the run time, Minor GC only in the executor metrics, no
  GC logging. One detail matters for the model: in ref02's stage 3, tasks 3 and 6 ran side by side on one executor
  and both report 246 ms of GC Time. `Executor.TaskRunner` takes `computeTotalGcTime()` (the sum of every
  GarbageCollectorMXBean's collection time) at the task's start and end: a task's GC Time is the JVM's.
- **Decision:** a local-cluster run (`reference/local/gc_pressure.py` + `.txt`: separate executor JVMs, 2 × 2
  cores, JDK 17, the tuning guide's `-verbose:gc -XX:+PrintGCDetails` flags, plus `-Xlog:gc*` with wall-clock
  time). A: the enrichment with a cached `enriched` on four heap / fraction variants; B: a heap occupancy sweep
  (cached strings at 2 GiB / fraction 0.9, a probe query twice per size); C: a UDF that memoizes a geo record per
  IP address in a static map (`reference/local/memo_udf/MemoGeo.java`), 0–5.5 M entries per executor, a
  `System.gc()` per step and the probe next to the map. Findings the simulator follows:
  - **GC Time.** A task's GC Time is the sum of its executor's young, mixed and full pauses inside its window (271 of
    280 probe tasks within 5 ms); Remark and Cleanup are not in it. Tasks in the same window report the same GC
    Time (39 of 40 pairs). MinorGC* is the "G1 Young Generation" bean, MajorGC* "G1 Old Generation" (full GCs).
  - **A cliff, not a slope.** With room on the heap GC stays at 2–4 % whatever the heap and fraction (A), and
    the sweep's GC stays at 1–3 % while the cache grows to 1,100 of 1,573 MiB of unified memory, eden at its 5 %
    floor. One step later (1,150 MiB) G1 has no room for eden: "To-space exhausted", "G1 Preventive
    Collection", full compactions, GC 22–29 %, the probe twice as long.
  - **Small objects.** C's map costs 299 bytes per entry (10 objects) and a full GC 234 ms per million entries
    with 4 workers (~94 ms per million objects per thread, ~30x what a GiB of byte arrays costs). Up to 5 M
    entries (1,462 MiB live of 2,048) the probe doesn't notice; at 5.5 M (1,597 MiB) it spends 25–36 % in GC: full
    compactions of 1.5–1.8 s on average, mostly two in a row, every 8–10 s.
  - **Allocation.** Executors allocate ~560 MiB per CPU-second of task time (the enrichment with its cache build).
  - **Logs.** `-verbose:gc` on JDK 17 is `-Xlog:gc`: one `[uptime][info][gc]` line per pause, the concurrent cycles
    and "To-space exhausted", in the container's stdout. PrintGCDetails maps to `-Xlog:gc*` (a deprecation warning,
    a dozen lines per pause). The Environment tab shows the user's extraJavaOptions after Spark's JDK 17 module
    options. Spark's 64 MiB execution pages are humongous objects.
  - **Spark's side** (`TaskMemoryManager.allocatePage`, 3.5 source): an `OutOfMemoryError` while allocating a page
    is caught, `Failed to allocate a page ({} bytes), try again.` is logged at WARN, the grant is kept as
    acquired-but-unused and the consumer spills.
- **Consequences:** sweep B's regime (cached CachedBatch buffers humongous on 1 MiB regions pin regions: short full
  GCs every ~0.3 s) is not modelled: on a 16g executor's 8 MiB regions a column buffer would need 4 MiB to be
  humongous. The model is calibrated on C's regime.

## ADR-066 — The simulator's G1 model and user code's retained heap

- **Date:** 2026-12-06
- **Status:** accepted
- **Context:** GC was a per-task share of CPU time (`GC_SHARE_MEDIAN`), blind to what the heap holds. Scenario 08
  needs GC that reacts to heap occupancy, and heap that user code keeps outside Spark's memory manager.
- **Decision:**
  - **`model.g1.pressure`** turns an executor's state into its pauses: the old generation is the JVM's base, the
    MemoryStore's blocks, the running tasks' execution pages (whole humongous regions: a 64 MiB page takes nine
    8 MiB regions) and what user code retains; `free` = heap − old − G1's 5 % waste. While `free` leaves the usual
    eden (15 % of the heap) nothing changes; below it eden shrinks to its 5 % floor after the 10 % reserve and young
    GC time grows with sqrt(usual / eden); below the floor an allocation fails every `(heap − live) / (1.5 % of
    the allocation rate)` and costs two full GCs of `(live GiB × 111 + retained objects / 1e6 × 94) ms / min(GC
    threads, 8)`. On part C's setting it gives 26 % GC, 1.3-s full GCs every ~8 s (measured 25–36 %, 1.5–1.8 s, every
    8–10 s; `tests/test_gc_model.py`).
  - **Cost model.** Each task gets the pressure of its executor at launch (`TaskEnv.cached_bytes`,
    `others_exec`, `retained_*`); the young factor scales its GC time and the full-GC share adds
    `(cpu + gc) × share / (1 − share)`, the same share for every task in the JVM (ADR-065: GC Time is JVM-wide).
    `TaskResult.gc_full_ms` / `gc_full_pause_ms` feed the executor metrics' MajorGC* (the full time over the
    cores). A heap with no room for one more page raises `NotImplementedError` (OutOfMemoryError and the executor's
    loss are not modelled).
  - **The heap caps execution memory.** Spark's memory manager grants the task its pool share; when the heap can't
    hold that many pages next to the cache and the retained objects, a task gets `room / cores` in whole pages
    (`limit`): it spills at `limit` and logs `Failed to allocate a page (N bytes), try again.` (WARN, before the
    spill line) once per page it couldn't get (`TaskResult.page_failures`).
  - **Static result caches (`model.memo.StaticCache`).** `Func(cache=…)` marks a UDF that keeps every distinct
    argument in a static map of its JVM. The runtime logs the rows each task passes to it (`AppRun.memo_log`); a
    JVM's map holds `D (1 − (1 + n cv² / D)^(−1/cv²))` entries after `n` rows (gamma-spread frequencies), at
    299 bytes / 10 objects each for the geo record (part C). `retained_heap(executor, t)` feeds the cost model,
    the executor metrics' JVMHeapMemory and the GC log; the UDF's work per row drops with the hit rate
    (`hit + new × (lookup + insert)`).
  - **`spark.memory.fraction` / `storageFraction`** are read from the conf (unified memory, page size, the
    MemoryStore's capacity in the driver log).
  - **GC log** (`yarnlogs.gclog`): with `-verbose:gc` / `-Xlog:gc` in `spark.executor.extraJavaOptions` the
    executor's stdout is its G1 log from the same state (young pauses each time the tasks fill eden, concurrent
    cycles past IHOP with Remark / Cleanup, evacuation failures and paired full compactions in the cliff). It is a
    log of the run, not the source of its numbers: a task's GC Time comes from the cost model, so the log's pauses
    in its window don't add up to it exactly. `-Xlog:gc*` / PrintGCDetails raise `NotImplementedError`.
  - **Byte identity.** Every new path draws random numbers or changes a value only with a cache, retained heap, a
    non-default fraction, GC logging or a heap without its usual eden; the 14 existing scenarios regenerate byte
    for byte.
- **Not modelled:** sweep B's humongous-pinned regime, a bounded cache's misses once it is full (LRU), OOM,
  `MappedPoolMemory` (the geo database's mapping is 0 in the executor metrics), and the JVM-wide semantics of the
  executor metrics' MinorGC* (they sum the tasks' GC Time, which counts each pause once per running task): fixing
  that changes every scenario's log (ROADMAP, re-baseline session).

## ADR-067 — Scenario 08: an unbounded lookup cache in a shared UDF

- **Date:** 2026-12-06
- **Status:** accepted
- **Context:** the backlog's 08 was "GC pressure: object-heavy rows, cached deserialized data". A cached DataFrame
  is Spark's own memory (Storage Memory shows it, Scenario 13 has it), and Spark's rows are not object-heavy. The
  classic production case is user code: a UDF or library that keeps objects alive in the executor JVM, which
  Spark's memory manager doesn't know about.
- **Decision:** a release as the cause (workload param `geo_cache`, no fault): dp-udfs 2.4.0 (PLAT-2207, released
  2026-11-18 16:05) adds a static, never-evicted `ConcurrentHashMap` of IP address → city record to Scenario 03's
  geo UDF, over its fix (2.3.2, one reader per JVM, `memoryOverhead=4g`). A day has 112 M distinct addresses in
  4.4 billion events (CV 1.2); each executor's map reaches 13.4–14.1 GiB (~50 M entries) by the end of the scan.
  Last good 2026-11-18 (app 50906, dt=2026-11-17, 7.2 min). Incident 2026-11-19 (app 51087, 10 min): stage 5
  0.8 → 4.5 min with GC 37 % and 1282.4 GiB spilled at lower peak execution memory, all 40 executors red
  (12.9–29.3 %), peak heap 16 GiB with nothing cached, paired 4.6–11.5 s full GCs in the executors' G1 logs (the job
  runs with `-verbose:gc`), the scan faster (the cache's hits). 14 evidence values
  (`tests/test_scenario08_hs.py`). Verified: pinning 2.3.2 is the fix (7.1 min); 24g heaps (6.6 min), 80 executors
  (4.0 min) and 6,000 shuffle partitions (7.2 min) are stopgaps (a 20g heap goes red again on a 1.5x day, 6,000
  partitions run out of heap on a 1.3x day); `spark.memory.fraction=0.4` (10.4 min, unchanged) and 2 cores
  (12.4 min) are not fixes.
- **Consequences:** the durable fix (a bounded cache) is argued, not simulated, until a bounded cache's hit rate
  is modelled. The dates fall between Scenario 03 (2026-11-12) and Black Friday (2026-11-27), which the ticket uses
  for the "more heap" question.
