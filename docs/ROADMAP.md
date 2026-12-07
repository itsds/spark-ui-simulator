# Roadmap

Each phase is one branch/PR, sized for roughly one focused Claude session.
A phase is **done** when its "done when" checks pass and every box is ticked.

Status legend: ⬜ not started · 🟨 in progress · ✅ done

| Phase | Name | Status |
|---|---|---|
| 0 | Foundation and project memory | ✅ |
| 1 | Reference capture + real History Server harness | ✅ |
| 2 | Event-log writer (minimal synthetic app) | ✅ |
| 3 | Cluster, cost model, scheduler → Scenario 00 at production scale | ✅ |
| 4 | SQL / DataFrame layer (physical plans, SQL metrics, AQE) | ✅ |
| 5 | YARN realism: IDs, containers, executor logs, Environment tab | ✅ |
| 6 | Scenario DSL + fault injection → Scenario 01 (join skew) | ✅ |
| 7 | Scenario portal + one-command startup | ✅ |
| 8 | Scenario 02 (too few shuffle partitions → spill) | ✅ |
| 9 | Speculative execution + Scenario 09 (bad-node straggler) | ✅ |
| 10+ | Scenario library (one scenario per session) | 🟨 |

---

## Phase 0 — Foundation and project memory ✅

- [x] `CLAUDE.md` with non-negotiables and session protocol
- [x] `docs/ARCHITECTURE.md`, `DECISIONS.md`, `ROADMAP.md`, `SCENARIOS.md`, `SESSION_LOG.md`
- [x] `README.md`, `.gitignore`

## Phase 1 — Reference capture + real History Server harness ✅

Goal: real Spark 3.5.9 event logs that we can trust as format and calibration truth, plus a History Server we can start with one command.

- [x] `uv` project: Python 3.11, `pyproject.toml`, package skeleton `src/sparksim/`, `pytest` + `ruff`
- [x] Settle the Java version → **JDK 17** (JDK 21 breaks Arrow in Spark 3.5; ADR-007)
- [x] `services/history-server/`: `run.sh` (no Docker, uses PySpark's bundled Spark) + `docker-compose.yml` (`apache/spark:3.5.9-java17`, **not yet verified**: no Docker daemon in the cloud dev container)
- [x] Single-node **real YARN** cluster for capture: `reference/yarn/` (HDFS + YARN 3.3.6, cluster mode; ADR-008)
- [x] `reference/jobs/ref00–ref08`: datagen/partitioned writes, AQE ETL (BHJ + SMJ), static plan + spill, skew join (AQE skew off/on),
      cache vs recompute (+ block updates), failures (task retry, failed job, executor kill → stage retry), Python/pandas UDFs,
      driver-bound (collect/toPandas/gaps/small files), pure RDD API
- [x] `reference/event-logs/` (9 apps) + `reference/yarn-logs/` (real container stdout/stderr)
- [x] `docs/EVENT_LOG_FORMAT.md` (data path, file naming, event order, event → UI mapping, accumulators, YARN fields, PySpark tells, single-node artifacts)
      + generated `docs/event-log-schema.md` (`scripts/event_inventory.py`)
- [x] `scripts/hs_api.py`: REST helper + `validate` (log vs server counts); `scripts/screenshot.py` (Playwright)
- [x] Tests: `tests/test_reference_logs.py` (well-formed, YARN cluster mode) + integration replay test
- **Done when:** HS shows every reference app with no replay errors, and `hs_api.py` returns their stages. ✅

## Phase 2 — Event-log writer (minimal synthetic app) ✅

- [x] `sparksim/eventlog/`: typed builders for each event in Phase 1's catalog, serialized exactly as Spark 3.5 JsonProtocol
      (all 22 event types seen in the reference logs, plus `StageExecutorMetrics` and `SQLAdaptiveSQLMetricUpdates`, which
      no reference log contains yet and so are unverified; strict parser; byte-identical round trip of all 3,327 reference lines)
- [x] Golden test: re-emit a reference app from a model and diff it field-by-field against the real log
      (`DriverLedger` re-derives all 26,719 accumulables in the 9 reference logs from task metrics: running `Value`s,
      dropped-zero / touched rules, task-metric ID layout, stage accumulables; see EVENT_LOG_FORMAT.md §5.1)
- [x] Hand-specified tiny synthetic app (1 job, 2 stages, 8 tasks, 2 executors) renders in HS: `sparksim generate tiny`
- [x] Integration test: generate → start HS → REST round-trip assertions (`tests/test_tiny_app.py`)
- **Done when:** the synthetic app looks like a real tiny app in every tab, and the tests pass. ✅ (screenshots checked:
  Jobs + timeline, job DAG, stage DAG/timeline/all metrics/aggregated by executor, Executors, Environment)

## Phase 3 — Cluster, cost model, scheduler → Scenario 00 (healthy baseline) ✅

- [x] Cluster model: racks, NodeManagers with other tenants' load, executor/AM container sizing (overhead, rounding),
      CapacityScheduler placement (one off-switch container per NM heartbeat), executor registration, 80 % start rule
- [x] Workload model: HDFS blocks + rack-aware replicas, Parquet row groups, Spark's file splits (maxSplitBytes,
      Next Fit Decreasing, block hosts, preferred locations), operator pipelines per stage, key spaces, shuffle
      block matrices, AQE coalescing
- [x] Cost model v1 + `calibration.py` (`[ref]` overheads from the reference runs, `[norm]` production throughputs; ADR-014)
- [x] Discrete-event scheduler: core slots, FIFO, Spark 3.5 delay scheduling (locality levels, SPARK-18886 timer rule,
      noPref → PROCESS_LOCAL), stage dependencies, revive timer; AQE driver loop with skipped re-created stages
- [x] Invariant tests: conservation (block by block, rows across queries), no double-booked cores, no task before its
      parents, stage accumulables = task totals, healthy quantiles, determinism (byte-identical log)
- [x] Scenario 00: 40 executors × 4 cores, 8 jobs, 15,243 tasks, 641 GiB scanned, 405 GiB shuffled, max/median 1.26–1.44
      on the big stages; ticket, hints, solution with REST-checked evidence (ADR-017)
- **Done when:** Scenario 00 renders in HS, the invariant tests pass, and screenshots look like a real production app. ✅
  (checked: Jobs + timeline, stages with skipped stages, job DAG with greyed skipped stages, stage DAG / summary /
  aggregated by executor, Executors. The SQL tab arrives in Phase 4.)

## Phase 4 — SQL / DataFrame layer ✅

- [x] Physical plan builder with Spark 3.5 operators: FileScan parquet (PartitionFilters, PushedFilters, DataFilters,
      ReadSchema), Filter, Project, HashAggregate (partial/final, and the 4-aggregate plan for one distinct), Exchange,
      Sort, SortMergeJoin, BroadcastExchange/BroadcastHashJoin, WholeStageCodegen, ColumnarToRow, InputAdapter,
      AdaptiveSparkPlan, Shuffle/BroadcastQueryStage, AQEShuffleRead, WriteFiles, Execute InsertIntoHadoopFsRelationCommand.
      Apps write PySpark-like DataFrame code (`sql/dataframe.py`); the planner infers `isnotnull` filters, prunes
      columns, picks the join strategy and inserts exchanges/sorts; `StageSpec`s are derived from the query stages
- [x] SQL metrics as accumulators updated by tasks (Spark's reporting rules, nested timings from the cost model's
      per-operator work), plus driver accumulator updates (scan files, AQEShuffleRead specs, broadcast, write command)
- [x] AQE replanning events (`SparkListenerSQLAdaptiveExecutionUpdate`): createQueryStages, CoalesceShufflePartitions,
      columnar transitions, CollapseCodegenStages, re-planning with Spark's node identity (metric ids, operator ids)
- [x] `physicalPlanDescription` in Spark's formatted explain, incl. `== Current/Final Plan ==` / `== Initial Plan ==`
      and query-stage `Statistics(...)`
- [x] RDD operation scopes from the execute()/produce() calls of each stage, so stage DAGs show the codegen clusters
- [x] Golden test: `ref01-daily-etl-aqe` execution 0 re-planned with our DSL reproduces all 5 plan events (explain
      text + SparkPlanInfo with every accumulator id) and the RDD scope ids; every operator's metric definitions are
      checked against all 300+ plan nodes in the reference logs (ADR-018)
- [x] Scenario 00 rewritten as 3 DataFrame queries over real table schemas (re-baselined: 9,448 tasks, 5.5 min;
      ADR-020), SQL evidence rows E15–E19 checked against the REST API
- **Done when:** Scenario 00's SQL tab shows plan graphs with coherent metrics that link to its jobs and stages. ✅
  (checked in HS 3.5.9: SQL list, all three plan graphs with Details, job ↔ query links; screenshots reviewed)

## Phase 5 — YARN realism ✅

- [x] YARN app, attempt and container IDs (RM epoch `e23`, HA `CLUSTER_ID`); NodeManager hosts and ports;
      executor attributes; FQDN driver host. YARN allocation now runs inside the simulation (`engine/yarn_am.py`:
      Spark's AM allocate loop, RM grants per NodeManager heartbeat, YARN's absolute-ask over-allocation; ADR-021)
- [x] `services/nm-logs/`: mock NodeManager log server; `sparksim/yarnlogs` writes stdout/stderr per container that
      match its tasks (executors: tasks, broadcasts, file splits, shuffle fetches, writes, spills, kills; the AM
      container: the driver log with YarnAllocator / DAGScheduler / TaskSetManager lines); the History Server's
      `spark.history.custom.executor.log.url` points every link at the mock (ADR-024)
- [x] Executor removal with YARN wording and exit codes: container RSS model (`model/memory.py`), NodeManager pmem
      kills (-104, SIGTERM 143, Hadoop diagnostics), ExecutorLostFailure + re-run, replacement containers,
      ExecutorRemoved twice for unexpected exits (ADR-022)
- [x] Environment tab: full Hadoop 3.3.6 configuration from a real driver + production site files, the cluster's
      spark-defaults, JDK 17 system properties, real classpath (ADR-025)
- [x] Dynamic allocation: ExecutorAllocationManager port (backlog ramp-up, idle timeout, "Executor killed by
      driver."; ADR-023)
- **Done when:** clicking any executor's stderr in HS opens a log that matches what that executor did. ✅
  (`tests/test_scenario00_hs.py`: all 41 links of Scenario 00, opened through HS 3.5.9, list exactly the
  tasks the REST API shows for that executor; screenshots of the Executors tab, a log page and the
  Environment tab reviewed)

## Phase 6 — Scenario DSL + fault injection → Scenario 01 (join skew) ✅

- [x] `scenario.yaml` schema (pydantic) and validator: job (workload, cluster, executors, `--conf`) + runs
      (`baseline`, or `last_good` + `incident` with params, data overrides and faults); `sparksim validate`
      also builds every run against its workload (datasets, key columns, params). Workloads are Python
      (`apps/<module>.py: WORKLOAD`); Scenario 00 moved to YAML byte for byte (ADR-026)
- [x] Fault mechanisms, each tested on a scaled Scenario 00 (`tests/test_faults.py`, ADR-029): key
      distributions (hot keys in Spark's Murmur3 partition, Zipf; ADR-027), config (`--conf` set/unset,
      executor sizing; the engine reads the broadcast threshold and AQE coalescing settings), node faults
      (CPU/disk/NIC factors), memory pressure (native memory per task → pmem kills), failures (SIGKILL →
      exit 137 → ExecutorLostFailure). Spill is per operator now (ADR-028). AQE skew join on + a skewed join
      partition is refused (not modelled yet) instead of faked
- [x] Generator emits "last good run" + "bad run" per scenario (ADR-006): `sparksim generate 01-join-skew`
- [x] Scenario 01: ticket, hints, solution; skew comes **only** from the key distribution (+15 % events,
      13 % of them with `customer_id = -1`; the last good run is Scenario 00's run; ADR-030)
- [x] Solution-evidence test: the 17 numbers quoted in `solution.md` (both runs, SQL tab, the straggler's
      container log) are asserted via the HS REST API (`tests/test_scenario01_hs.py`)
- **Done when:** Scenario 01 can be investigated end to end in HS, and its evidence test passes. ✅
  (checked in HS 3.5.9: application list, Jobs timeline with the 1.5 h job, stage 5 summary metrics /
  task table / timeline / aggregated by executor, SQL plan metrics, Environment, executor 40's stderr)

## Phase 7 — Portal + one-command startup ✅

- [x] `docker compose up`: generate → HS → nm-logs → portal (`generate` runs `sparksim prepare` once and exits;
      HS = `apache/spark:3.5.9-java17`; the simulator image serves nm-logs and the portal; named volumes;
      host ports via `PORTAL_PORT`/`HS_PORT`/`NM_PORT`; reference captures as a `reference` profile). Without
      Docker: `uv run sparksim up` (ADR-032)
- [x] `sparksim prepare`: one app per run, shared runs generated once, fingerprints (job + run + simulator
      source) in `event-logs/.sparksim-manifest.json`; only missing or stale apps are regenerated
- [x] Portal: scenario cards (difficulty; topics behind a spoiler), ticket, progressive hints, notes, solution
      reveal, deep links into HS per run, live run states (generating → loading → ready) (ADR-031)
- [x] README quickstart verified on a clean machine: fresh clones in the cloud container, `uv run sparksim up`
      and `docker compose up` (no image or build cache), both pass `scripts/stack_check.py`
- **Done when:** a fresh clone and one command give you Scenario 01 ready to debug. ✅
  (`docker compose up` from a fresh clone: all runs ready in ~45 s; the portal's Stages link opens the real
  HS page; executor log links open the container logs; `tests/test_up.py` covers `sparksim up`)

## Phase 8 — Scenario 02 (too few shuffle partitions → spill) ✅

- [x] 02 Too few shuffle partitions → spill (`02-shuffle-partitions-spill`, ADR-033): an Airflow migration
      drops `spark.sql.shuffle.partitions=2400` → 200; every join task spills, a partial second wave; 15
      evidence values (`tests/test_scenario02_hs.py`). The planner now follows AQE's `initialPartitionNum`
      (the durable fix, verified). Executor logs fixed along the way (ADR-034): one thread per concurrent
      task (cached thread pool), spill counts from 0, page-sized spills, Parquet writer opened after the
      write sort.

## Phase 9 — Speculative execution + Scenario 09 (bad-node straggler) ✅

- [x] Real reference: `ref09-speculation` on a two-NodeManager YARN whose second node's executors are
      CPU-throttled by a cgroup (`REF_SECOND_NM=1 reference/yarn/cluster.sh start`,
      `reference/yarn/slow_node.sh`); golden test re-derives its accumulables and every killed task's
      `Accumulator Updates`; a TaskEnd after its stage left the DAGScheduler merges nothing (ADR-035)
- [x] Speculation in the scheduler (port of TaskSetManager/TaskSchedulerImpl: 100 ms check, quantile,
      multiplier, efficiency rule, speculatable lists, never the same host, kill latency, "another attempt
      succeeded" / "Stage finished" / "Finish but did not commit"), killed attempts' metrics, events,
      driver + executor log lines; `spark.yarn.exclude.nodes` in the RM model (ADR-036)
- [x] `slow_node` CPU factor also stretches fixed CPU costs (deserialization, codegen, result
      serialization, JVM start-up, kill handling); Scenarios 00/01/02 byte-identical
- [x] Scenario 09 (`09-bad-node-straggler`, ADR-037): a power-capped node (CPU ~1/20) that YARN only puts an
      executor on some nights; 5.5 → 9.3 min; ticket with red herrings, 8 hints, solution with 14 evidence
      values (`tests/test_scenario09_hs.py`); both fixes verified in `tests/test_scenario09.py`
      (`spark.yarn.exclude.nodes` 5.5 min, `spark.speculation=true` 5.7 min)
- **Done when:** Scenario 09 can be investigated end to end in HS 3.5.9, its evidence test passes, and a
  speculation-on run renders (Speculation Summary, killed attempts) with no replay errors. ✅
  (screenshots reviewed: the incident's Stages and Executors (with Add Time) pages, a speculation-on run's
  stage page with its Speculation Summary and killed attempts; every evidence value, executor 19's stderr
  included, through the REST API and its log link)

## Phase 10+ — Scenario library 🟨

**One scenario per session** (decided 2026-11-13, after Scenario 05 needed a whole session: half of it went
into checking a detail against real Spark, which a rushed session would skip). Each scenario is done when it
has `scenario.yaml`, ticket, hints and solution, a test without the History Server (cause → symptoms, and the
recommended fix verified in the simulation) and its evidence test against HS 3.5.9. Where a scenario needs
Spark behaviour the simulator doesn't have yet, check it against a real run first (a `reference/` capture on
the YARN reference cluster, or a local PySpark run + `javap` of the 3.5.9 jars), as for ref09 and ADR-039.

Order (12 sessions; the "needs" column is the simulator work before the scenario itself):

| Session | Scenario | Needs |
|---|---|---|
| ✅ | 05 Missed broadcast join | done (ADR-038, ADR-039) |
| ✅ | 03 YARN memoryOverhead kills | done (ADR-040, ADR-041, ADR-042) |
| ✅ | 12 Fetch failure / stage retry | done (ADR-043, ADR-044, ADR-045) |
| ✅ | 06 Partition pruning failure | done (ADR-046, ADR-047, ADR-048) |
| ✅ | 07 Exploding join | done (ADR-049, ADR-050) |
| ✅ | 04 Small files | done (ADR-051, ADR-052, ADR-053) |
| ✅ | 15 Skewed / small-file output | done (ADR-054, ADR-055) |
| ✅ | 13 Missing cache / recomputation | done (ADR-056, ADR-057, ADR-058) |
| ✅ | 10 Python UDF bottleneck | done (ADR-059, ADR-060, ADR-061) |
| ✅ | 11 Driver bottleneck | done (ADR-062, ADR-063, ADR-064) |
| ✅ | 08 GC pressure | done (ADR-065, ADR-066, ADR-067) |
| **next** | **14 YARN queue starvation** | queue capacity and other tenants in the RM model, a slow executor ramp-up |
| 12 | ★ Capstone(s) | 2–3 faults combined, red herrings |

- [x] 05 Missed broadcast join (`05-missed-broadcast-join`, ADR-038): the script before its `F.broadcast()`
      (workload param `broadcast_hint`), a platform default `spark.sql.autoBroadcastJoinThreshold=-1` from the
      gateways' spark-defaults; the page catalog join becomes a sort-merge join on `page_id`, page popularity
      (Zipf, always in the data) skews it: 5.5 → 22 min, a 17-min straggler; 19 evidence values
      (`tests/test_scenario05_hs.py`); both fixes verified (`--conf …=10m`, the hint: 5.5 min). Along the way
      the UnsafeShuffleWriter's memory (ADR-039): its buffer counts in Peak Execution Memory of every map task
      with > 200 reduce partitions, and spills when a map task's output outgrows its memory (checked on a real
      3.5.9 run)
- [x] 03 YARN memoryOverhead kills (`03-memory-overhead-kills`, ADR-042): release 2.4 adds `geo_city` through a
      Java UDF (`geoip_city(ip_address)`, workload param `geo_udf`) whose every task memory-maps a 2.0 GiB IP
      database shipped with `--files`; 4 tasks hold up to 8 GiB outside the heap in an 18 GiB container. ~150
      executors killed per attempt, task 386 lost 4 times, job 2 aborted, the app FAILED in both YARN attempts
      (5.5 min → 4.0 + 4.4 min); 13 evidence values from both attempts and the AM's / executors' logs
      (`tests/test_scenario03_hs.py`); fixes verified (`memoryOverhead=10g`: 7.3 min; one reader per JVM +
      `4g`: 7.2 min) and non-fixes (`--executor-memory 24g`, 2 cores, the fixed UDF alone)
  - [x] Real references `ref10-pmem-abort` and `ref11-max-executor-failures` (both YARN attempts, INFO driver
        log; ADR-040): the NodeManager only poll-kills with `yarn.nodemanager.resource.memory.enforced=false`;
        abort events and their order, `Stage cancelled: …` kills, AQE's `Job N cancelled `, JobFailed stack
        traces, the failed AM's lines (unregister only on the last attempt), the Python traceback, attempt 2;
        pmem kills never count towards the AM's `spark.executor.maxNumFailures`. Golden test re-derives both
        (`Resubmitted` TaskEnds, task-metric ids of a stage with no merged task)
  - [x] Engine (ADR-041): `TaskSetManager.abort` at `spark.task.maxFailures`, the DAGScheduler's abort in one
        event-loop step (failed StageCompleted, JobFailed, later completions after it), AQE cancelling the query's
        other running jobs, the failed query's SQLExecutionEnd, the PySpark driver's exit, `Final app status:
        FAILED`; executor and driver logs; `Func.native_bytes` (per task or per executor) in the container's RSS;
        `--files` / `--jars` localization per NodeManager
  - [x] Multi-attempt runs: `run_attempts` (same cluster and data, new randomness, the original submit time),
        `prepare` + manifest (`event_logs` per app), portal links per attempt, `hs_api --app-attempt`,
        `evidence.Ctx.attempts`, `stack_check.py`, HS tests; the History Server's 100 retained dead executors
        in `hs_api.validate`
- [x] 12 Fetch failure / stage retry (`12-fetch-failure-stage-retry`, ADR-045): the job without the shuffle service
      (a 2026-10-13 workaround) and YARN preempting its youngest executors for the ML queue's retraining (two
      waves, 10 of 40, no replacements): 5.5 → 7.6 min, 707 Resubmitted map tasks, the write's attempt 0 failed on
      FetchFailed, the lost map partitions re-run in 5 more stage attempts, the write's attempt 1 for the 1,220
      unfinished partitions; 13 evidence values (`tests/test_scenario12_hs.py`); the fix verified (shuffle service
      on: 5.8 min with the same preemptions)
  - [x] Real reference `ref12-fetch-failure` (ADR-043): two elastic queues and the CapacityScheduler's preemption
        monitor on the reference cluster, a distributed-shell app in the second queue started by the driver twice;
        exit -102 / "was preempted.", lost map output on the dropped connection, Resubmitted and ExecutorLostFailure
        in `taskInfos` (Scala HashMap) order, FetchFailed (ExecutorDeadException, not retried), the zombie attempt,
        a skipped stage's first run as attempt 1 (`increaseAttemptIdOnFirstSkip`, bytecode), epochs
  - [x] Engine (ADR-044): stage attempts over missing partitions (`stage_attempts`, `TaskRecord.partition`),
        `submitWaitingChildStages`, a map stage resubmitting itself, `Resubmitted`, `TaskScheduler.fail_fetch`,
        `_doom_fetches` / `_check_fetches` (request times in the read window; immediate, `next()` or retried after
        5 s), `ResubmitFailedStages` after 200 ms, `engine/fetchfail.py` (messages and executor lines from the
        plan), the `yarn_preemption` fault and the RM's blocked grants; driver and executor log lines
- [x] 06 Partition pruning failure (`06-partition-pruning-failure`, ADR-048): DATA-4398 attributes late mobile events
      to their event day with `withColumn("dt", F.to_date("event_ts")).where(F.col("dt") == DT)` on the events
      table's root (workload param `events_read`): the filter is on a column that shadows the partition column, so
      Spark prunes nothing: 8 partitions, 31,640 files, 8.6 TiB, 38,285 scan tasks, the Filter keeps 12.5 %;
      5.6 → 15 min; 14 evidence values (`tests/test_scenario06_hs.py`); the fix (a `dt` range first: 5.6 min) and a
      non-fix (`maxPartitionBytes=1g`: 15 min) verified
  - [x] Checked on real Spark 3.5.9 (local run, `reference/local/partition_pruning.py` + `.txt`, ADR-046): casting
        the partition column still prunes (the backlog's cause was a myth); the shadowing filter is pushed as an
        `event_ts` range (`UnwrapCastInBinaryComparison`) that INT96 files can't use; the scan outputs every
        partition column; a Project's explain Output is its project list; the driver's scan-planning INFO lines
  - [x] Simulator (ADR-046, ADR-047): partitioned input tables (`TablePartition`, `arrival_lag`), `with_column`,
        filters pushed through Projects and joins, the date-cast unwrap, partition filters evaluated on each
        directory (`selected_partitions`), per-partition filter pass rates, scan metrics over the selected
        directories, unmodelled row-group skipping refused; driver log lines `It took … to list leaf files`,
        `Pruning directories with:`, `Pushed Filters` / `Post-Scan Filters`, `Selected N partitions out of M`
- [x] 07 Exploding join (`07-exploding-join`, ADR-050): the CRM team turns `customers_snapshot` into an SCD2 history
      overnight (fault `duplicate_keys`: 2.6 rows per customer, 6.2 per event, three appended columns); the same
      plan, the sort-merge join outputs 25.1 B rows from 4.1 B events, the write's sort spills 1.6 TiB, 809 GiB
      written instead of 131 GiB, the aggregates count every event 6x; 5.6 → 15 min; 15 evidence values
      (`tests/test_scenario07_hs.py`); the fix (`is_current` before the join: 5.5 min, one row per event) and a
      non-fix (`shuffle.partitions=9600`: no spill, still 25.1 B rows, 10 min) verified
  - [x] Checked on real Spark 3.5.9 (local run, `reference/local/exploding_join.py` + `.txt`, ADR-049): the plan over
        a history is the snapshot's; SMJ output rows = Σ events × versions; the SMJ's buffer never spills (in-memory
        threshold 2,147,483,632 rows; a 200,000-row key: `spill size` 0); 42–47 ns per extra output row; the fix's
        PushedFilters
  - [x] Simulator (ADR-049): `KeySpace.rows_per_key` / `rows_per_match`, fault `duplicate_keys` (rows, files,
        appended columns), `join(right_key_space=)`, the dimension's shuffle partitions, SMJ fan-out per reduce
        partition and `SMJ_EXTRA_OUTPUT_NS_PER_ROW`; a broadcast join over duplicates is refused
- [x] 04 Small files (`04-small-files`, ADR-052): INGEST-812 replaces the hourly batch that writes `web.db/events`
      with a Structured Streaming query (dedup within a watermark, Parquet sink by `dt`, 20 s trigger; fault
      `small_files`): 4,320 micro-batches × 200 files = 864,000 files of ~1.6 MiB for the same rows; a 51.8 s driver
      listing before query 0, 18,908 scan tasks of ~46 files instead of 5,203, 15 % more file bytes per row, 3.6x
      the shuffle blocks; 5.5 → 7.0 min; 13 evidence values (`tests/test_scenario04_hs.py`), the writer identified
      from the file names in an executor's log; fixes verified (a compacted day, `.coalesce(8)` in the stream:
      5.6 min) and non-fixes (`maxPartitionBytes=1g`: 7.2 min, `openCostInBytes=1m`: 7.0 min). The incident's log
      is 142 MB (23,158 tasks); the History Server replays it with its default 1 GiB heap
  - [x] Checked on real Spark 3.5.9 (local run, `reference/local/small_files.py` + `.txt`, ADR-051): 200 files per
        micro-batch named with a uuid each, `.c000` / `-c000` for partitioned / unpartitioned writes,
        `_spark_metadata` at the root (`MetadataLogFileIndex`) vs the `dt=` directory (`InMemoryFileIndex`),
        per-column Parquet bytes of small files, footers, bin packing by size + open cost, `metadata time` ≠ the
        listing, `.coalesce(8)` after the dedup (8 files, 200 state partitions)
  - [x] Simulator (ADR-051): fault `small_files`, `Hdfs.create_streaming_dataset` (hourly traffic, footers,
        sink names), footer reads per file, `metadata time` from the index's lookup, `-c000` for unpartitioned
        tables, HDFS's directory limit, `slots` on the file model
  - [ ] Re-calibrate the per-file read cost (ADR-053: ref07 shows ~40 ms per tiny file, the model ~6.5 ms) and
        re-baseline every scenario: a session of its own
- [x] 15 Skewed / small-file output (`15-skewed-output`, ADR-055): release 2.6 writes `events_enriched` with
      `repartition("dt", "country")` + `partitionBy("dt", "country")` (workload param `write_layout`); 25 shop
      countries, the home market 23.2 %: 25 write tasks after AQE's coalescing, Germany's sorting 935 M rows and
      spilling 102 GiB for 80 min; 5.4 min → 1.5 h; 25 files instead of 2,400; the next query's partial
      aggregation loses the files' customer clustering (61 M → 3.78 B rows); 14 evidence values
      (`tests/test_scenario15_hs.py`); the salted repartition verified (10.6 min, 796 files), and non-fixes (more
      memory 87 min, 4,800 partitions 86 min, maxRecordsPerFile 91 min, no repartition: 60,000 files and a 5.5-min
      job commit, 12.5 min)
  - [x] Checked on real Spark 3.5.9 (local run, `reference/local/skewed_output.py` + `.txt`, ADR-054): files per
        task and directory, `REPARTITION_BY_COL` (coalesced) / `REPARTITION_BY_NUM` (not), the write's Sort on the
        partition columns, `.c000`…`.c009` from maxRecordsPerFile, `REBALANCE` (SQL only from PySpark; AQE splits:
        `coalesced and skewed`), the salt expression, ~13–15 ms and ~5 KB per extra file, a listing job for 200
        partition directories (> 32)
  - [x] Simulator (ADR-054): `DataFrame.repartition`, shuffle origins, AQE coalescing only for supported origins,
        dynamic partition writes (`WriteSink.partition_dirs`: a file per directory a task holds, from the shuffle's
        placed keys or a sample of the day, maxRecordsPerFile), per-file write cost and bytes, files and dynamic
        partitions in the write metrics and the job commit, a Parquet writer's log lines per file, multi-column
        partition values in reader lines, `__partition_columns` as Spark prints it
  - [x] Fixed on the way: written files' `.c000` (partitioned) / `-c000` (unpartitioned) counter (ADR-051's
        claim corrected)
- [x] 13 Missing cache / recomputation (`13-missing-cache`, ADR-058): release 2.7 (BI-3150) adds a campaign column to
      the funnel and makes both aggregates group the `enriched` DataFrame instead of reading `events_enriched` back
      (workload params `aggregates_from`, `funnel_by_campaign`): every action recomputes the enrichment, three scans
      of the day's 1.2 TiB of raw events, both joins three times, task time 12.5 h → 26.6 h; 5.6 → 11.2 min;
      `daily_funnel` 2,400 files, `customer_daily_activity` 1,200 (no exchange of its own); 15 evidence values
      (`tests/test_scenario13_hs.py`); the read-back verified as the fix (5.9 min), `cache()` as a slower one that
      needs 24g executors (8.4 min; at 16g the cache exceeds the storage regions), the campaign column as a red
      herring (9.2 min without it)
  - [x] Checked on real Spark 3.5.9 (ref04 + local run, `reference/local/cache_reuse.py` + `.txt`, ADR-056): no reuse
        across actions without cache; the clustered aggregate needs no exchange; the cold cache's inner AQE jobs
        and `SQLAdaptiveSQLMetricUpdates` (45, 34, 11 metrics), the build job, `TableCacheQueryStage` /
        `InMemoryTableScan` / `InMemoryRelation`, no final-stage coalescing in a cached plan (bytecode), the cached
        RDD's name, level and call site, `UnpersistRDD`, the executors' block lines; the cost of building (4,633 ns
        per row) and reading (198 ns) a cache
  - [x] Simulator (ADR-057): `DataFrame.cache()`, `CachedRelation`, `TableCacheQueryStage`, the build inside the
        first action's execution, `CacheSink` / `CacheSource`, executor-level locality (`PROCESS_LOCAL`) in the
        TaskScheduler, storage memory in execution memory and executor metrics, the storage-region guard,
        `unpersist`, dynamic allocation keeping executors with cached blocks, container log lines
  - [ ] Shuffle blocks as a function of the data (ADR-058): the same exchange run twice spreads its rows the same
        way, and a coalesced task's join output sums per original reducer. Re-baselines every scenario: a session
        of its own (with ADR-053's)
  - [ ] Explain after a replan (found this session, pre-existing): real Spark's Initial Plan reuses the current
        plan's operator id of every scan (ref01); the simulator numbers the events scan anew. Fixing it
        re-baselines every scenario's plan text
- [x] 10 Python UDF bottleneck (`10-python-udf`, ADR-061): release 2.8 (BI-3188) computes `utm_source`,
      `utm_medium`, `utm_term`, `utm_content` and a decoded `campaign` with a row-at-a-time Python UDF over
      `urllib.parse`, five calls per row (workload param `utm_columns`): every one of the day's 4.13 billion rows goes
      through a `BatchEvalPython`, 897 GiB pickled to Python workers (233 bytes per row, a third of it the five
      literal parameter names), ~24 µs per row; the scan stage's run time 9.4 → 36.5 h while its Executor CPU Time
      stays at ~7 h; 5.9 → 16.3 min; the codegen stage below the node reports 68 h (its writer thread's time, twice);
      a `PythonUDFRunner: Times:` line per task; 14 evidence values (`tests/test_scenario10_hs.py`); the built-in
      `parse_url` / `url_decode` / `lower` verified as the fix (9.0 min, CPU time up to 14.7 h), and the channel's
      ideas as non-fixes (`arrow.pyspark.enabled`: no change; `pythonUDF.arrow.enabled` and `useArrow`: 19.7 min;
      a pandas UDF mapping the row function: 19.1 min; 80 executors: 8.8 min for ~47 vcore-hours)
  - [x] Checked on real Spark 3.5.9 (ref06 + local run, `reference/local/python_udf.py` + `.txt`, ADR-059):
        `ExtractPythonUDFs`' plan (a Project below and above the node, arguments deduplicated, literals sent per
        row, `pythonUDF<i>` ids), the codegen split and its durations (the writer's time twice), the three eager
        metrics and every byte of `data sent` / `data returned` (pickle and Arrow framing), the cost per row of row,
        `useArrow` and pandas UDFs, CPU time flat with a UDF, the conf that does and the one that doesn't change a
        UDF's evaluation type, worker boot / init / reuse in the `Times:` lines, Arrow's allocator lines, the native
        fix's plan (`ParseUrl` is a `CodegenFallback`) and its values (20,000 URLs agree)
  - [x] Simulator (ADR-060): `PythonUDF` expressions, `EvalPython` (`BatchEvalPython` / `ArrowEvalPython`) planned
        as `ExtractPythonUDFs` does, codegen-fallback Projects, the Python op's cost (`PythonCost`: bytes sent and
        returned, worker wall time, GC, the task thread's row rebuild), worker boot / init / reuse per executor
        core, the node's SQL metrics and the codegen durations around it, its RDD scopes, the runners' `Times:` and
        Arrow allocator lines in the executor logs
  - [ ] Calibration (ADR-061): the JVM's [norm] costs are ~4.2x the local box (e.g. `PARSE_NS` 2,100 against 546
        locally) while the Python costs are [ref] unscaled, which understates Python's share of a stage. Scaling one
        side re-baselines every scenario (or S10's numbers): a session of its own, with ADR-053's and ADR-058's
- [x] 11 Driver bottleneck (`11-driver-bottleneck`, ADR-064): release 2.9 (CRM-2290) scores every paying customer
      in pandas on the driver (workload param `crm_scores`): toPandas of 6,705,593 rows (217.8 MiB of task
      results, 165 of 166 through the executors' BlockManagers and 4 getter threads), `apply(engagement_score,
      axis=1)`, `pd.cut`, `createDataFrame(pdf)` and a write; ~60 µs per row on one core while 160 cores wait; a
      6.7-min gap between a 1-s and a 2-s job on the Event Timeline, 6 min 43 s without a driver log line, the
      large-task WARN (1454 KiB); 9.0 → 15.8 min; 16 evidence values (`tests/test_scenario11_hs.py`); the score as
      Spark expressions verified as the fix (9.1 min), 80 executors and a 16g driver as non-fixes (the same gap)
  - [x] Checked on real Spark 3.5.9 (ref07 + local run, `reference/local/driver_bottleneck.py` + `.txt`,
        ADR-062): non-adaptive plans without an exchange, `Scan ExistingRDD`, `collectToPython`'s job, call site
        and RDDs, `createDataFrame`'s RDD chain and slices, indirect results (BlockManager, getter threads,
        TaskGettingResult, the driver's and executors' lines), the large-task WARN, the cost per row of each
        Python step with Arrow off and on, the native fix's plan and values, the maxResultSize abort
  - [x] Simulator (ADR-063): static (non-AQE) executions, `to_pandas` / `create_dataframe` in the DataFrame DSL,
        collect results and their size, indirect results through a 4-thread getter pool (the core freed at the
        StatusUpdate), `spark.driver.maxResultSize` (refused past it), driver-side Python time between queries,
        tasks that carry pickled rows (launch serialization, deserialization, a Python worker per task), Python call
        sites, the container log lines
  - [ ] Arrow's `toPandas` / `createDataFrame` (`collectAsArrowToPython`, ArrowRDD) and `mapInPandas`, so S11's
        Arrow and `mapInPandas` answers are simulated, not quoted from the local run
  - [ ] The `maxResultSize` abort as a failure path (job and app failure, the TaskSetManager ERROR lines, the
        killed tasks; local variant M has the real lines)
  - [ ] Found this session, pre-existing (each changes every scenario's log, so with the re-baseline session):
        `spark.read.parquet`'s schema-inference job (the 1-task `parquet` job after each write in the local log),
        the `PythonAccumulatorV2: Connected to AccumulatorServer` driver line, and broadcast builds' results above
        1 MiB going through the BlockManager (indirect)
- [x] 08 GC pressure (`08-gc-pressure`, ADR-067): dp-udfs 2.4.0 adds an unbounded static per-IP lookup cache to
      Scenario 03's fixed geo UDF (workload param `geo_cache`); ~50 M entries, 13.4–14.1 GiB of each 16 GiB heap
      outside Spark's memory manager; G1 runs out of eden: evacuation failures and paired 4.6–11.5 s full GCs, all
      40 executors red (12.9–29.3 %), the join stage 0.8 → 4.5 min with GC 37 % and 1282.4 GiB spilled at lower peak
      execution memory, peak heap 16 GiB with nothing cached; 7.2 → 10 min; 14 evidence values from the REST API
      and the executors' G1 logs (`tests/test_scenario08_hs.py`); pinning 2.3.2 verified as the fix (7.1 min),
      24g / 80 executors / 6,000 partitions as stopgaps (a 20g heap red again on a 1.5x day), `memory.fraction=0.4`
      and 2 cores as non-fixes
  - [x] Checked on real Spark 3.5.9 (ref02 + ref04, a local-cluster run `reference/local/gc_pressure.py` + `.txt`
        with a memoizing Java UDF, `reference/local/memo_udf/`, ADR-065): GC Time = the JVM's young + mixed + full
        pauses in the task's window, the same for tasks side by side; G1's cliff (nothing until eden has no room,
        then full compactions); 299 bytes / 10 objects per map entry, 234 ms of full GC per million entries; the
        `-verbose:gc` lines; `TaskMemoryManager`'s caught page OOM
  - [x] Simulator (ADR-066): `model.g1` (eden, young factor, full-GC share and pause from the heap's occupancy),
        `model.memo` (a UDF's static map per JVM: entries from rows and the argument's distribution), the heap
        capping execution memory (page failures + spill), `spark.memory.fraction` / `storageFraction` from the
        conf, executor metrics with retained heap and MajorGC*, executors' stdout G1 log with `-verbose:gc`;
        the 14 existing scenarios byte-identical
  - [ ] A bounded cache (LRU over the argument's distribution: hit rate and churn once full), so S08's durable
        fix is simulated, not argued
  - [ ] OutOfMemoryError (Java heap space) as a failure path: the executor's exit, its lost tasks, the
        `SparkOutOfMemoryError` of a page that can't be granted (both `NotImplementedError` today)
  - [ ] Sweep B's humongous-pinned regime (cached column buffers humongous on small regions: frequent short full
        GCs)
  - [ ] Found this session, pre-existing (each changes every scenario's log, so with the re-baseline session):
        the executor metrics' MinorGCCount / MinorGCTime sum the tasks' GC Time (each JVM pause once per running
        task, ~cores x the JVM's); `MappedPoolMemory` is 0 although the geo UDF memory-maps its 2.0 GiB database
        (S03, S08)
- [ ] the rest, in the order above

## Backlog (later)

- Capstone scenarios with 2–3 combined faults and red herrings
- Optional rendering on Spark 4.x History Server
- YARN ResourceManager UI mock (queues, preemption, AM logs)
- Structured Streaming tab and scenarios (deferred, ADR-005)
- "Interview mode": timed investigation, then spoken-answer checklist
