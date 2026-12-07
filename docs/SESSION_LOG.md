# Session log

Append-only handoff notes. Newest entry at the bottom. Each entry: date, phase,
what was done, what's next, gotchas.

---

## 2026-11-03 — Phase 0: foundation

- **Done:** Settled the approach: synthetic Spark 3.5 event logs rendered by the
  real Spark History Server (ADR-001), not a static replica. Wrote `CLAUDE.md`,
  architecture, ADRs 001–007, roadmap (Phases 0–8+), scenario backlog (00–15),
  README and `.gitignore`.
- **Next:** Phase 1. Set up the `uv` project, settle Java (the dev container has
  JDK 21; Spark 3.5 officially supports 8/11/17), get History Server 3.5.9
  running, and capture reference event logs from real PySpark 3.5.9 jobs.
- **Gotchas:**
  - The dev container has Python 3.13. Use `uv` to get Python 3.11 for PySpark 3.5.9.
  - Docker CLI is present in the cloud container; whether a daemon is available is unverified.
  - The agent-memory plugin failed to connect this session. Repo docs are the canonical memory (ADR-004).

## 2026-11-03 — Phase 1: reference capture + History Server harness

- **Done:**
  - `uv` project (Python 3.11, PySpark 3.5.9, pytest, ruff). `scripts/env.sh` selects **JDK 17**.
  - Real History Server 3.5.9 via `services/history-server/run.sh` (PySpark's bundled Spark), plus a
    `docker-compose.yml` that is still unverified (no Docker daemon in the cloud container).
  - Single-node **Hadoop 3.3.6 HDFS + YARN** (`reference/yarn/cluster.sh`). All nine reference jobs run with
    `--master yarn --deploy-mode cluster`. Logs are in `reference/event-logs/`, real container stdout/stderr
    in `reference/yarn-logs/`.
  - `docs/EVENT_LOG_FORMAT.md` (how logs feed every UI element) and the generated `docs/event-log-schema.md`.
  - `scripts/hs_api.py` (REST + `validate`), `scripts/screenshot.py` (Playwright), tests (unit + integration).
- **Next:** Phase 2, the event-log writer. Start from `docs/event-log-schema.md`. Golden-test it by re-emitting
  `ref01-daily-etl-aqe` from a model and diffing it field by field.
- **Gotchas (all hit for real this session):**
  - JDK 21 breaks Arrow in Spark 3.5 (`DirectByteBuffer.<init>(long, int) not available`). Use JDK 17.
  - `local-cluster` teardown logs dozens of bogus `ExecutorRemoved` events, so it's not usable as truth (ADR-008).
  - PySpark has no `StorageLevel.MEMORY_ONLY_SER` and no `TaskContext.stageAttemptNumber()`.
  - Single host plus the default `spark.shuffle.readHostLocalDisk=true` means a dead executor's shuffle files stay
    readable, so there's no FetchFailed. The harness sets it to `false`.
  - A failed driver in cluster mode is retried by YARN as attempt 2 (two event logs in the same dir).
  - Event-log file names must not contain dots (the extension is read as a compression codec).
  - `pkill -f <pattern>` also matches the invoking shell's own command line; use `pgrep` and kill by PID.
  - `.gitignore` rules must be root-anchored (`/event-logs/`). The unanchored form also ignored
    `reference/event-logs/`.
- **Small open items:** `scripts/screenshot.py` doesn't expand "Show Additional Metrics" on the stage page
  (selector needs fixing). The Docker Compose path is unverified.

## 2026-11-03 — Phase 2: event-log writer + tiny synthetic app

- **Done:**
  - `sparksim.eventlog`: typed dataclasses for every event type in the reference logs (22) plus 2 not yet verified,
    a generic strict codec, Jackson-identical JSON (`jsonfmt`), and read/write. **All 3,327 reference lines round-trip
    byte for byte** (ADR-010).
  - `DriverLedger` derives what the driver adds itself (running accumulator `Value`, dropped-zero and touched rules,
    35 task-metric IDs per stage attempt, stage accumulables). The golden test re-derives **all 26,719 accumulables** in
    the 9 reference logs, and planted bugs make it fail (ADR-011). Rules written up in EVENT_LOG_FORMAT.md §5.1.
  - `Timeline` (time-ordered emission with a fixed preamble), `IdAllocator`, `sparksim.yarn` (app and container IDs,
    NM log URLs and attributes, BlockManager max memory formula that matches the real 1536m and 2g values),
    `sparksim.environment` (PySpark-on-YARN Environment tab; the real Spark 3.5.9 jar list is in `sparksim/data/`).
  - Tiny app `sparksim generate tiny` (1 job, 2 stages, 8 tasks, 2 executors on 2 NodeManagers), modelled on ref08 job 0
    (ADR-012). It renders in every tab of the real HS. Integration test: generate → HS → REST.
  - `scripts/screenshot.py`: fixed "Show Additional Metrics" (`#additionalMetrics` + `#box-0`), added the stage DAG,
    aggregated metrics and a job-detail (DAG) shot.
  - Tests: 68 passed (`uv run pytest`), ruff clean.
- **Next:** Phase 3. Cluster model, workload model, `cost/calibration.py` (move the tiny app's rates there),
  the discrete-event scheduler (replaces the greedy `assign` in `apps/tiny.py`), then Scenario 00 at ~15k tasks.
  Emit through `Timeline` + `DriverLedger`. Check serializer speed at that scale (about 1 s per 3k lines today).
- **Gotchas:**
  - Accumulator `Value` is cumulative in log order, so build TaskEnds at emission time (`Timeline` takes callables).
  - Reduce tasks list all 17 shuffle-read and push-read accumulators even when they're 0. Python RDD stages list
    spill accumulators = 0. Pass them as `touched=` (`SHUFFLE_READ_ACCUMS`, `SPILL_ACCUMS`).
  - The log isn't strictly time-sorted. ApplicationStart (earliest timestamp) comes after the driver's
    BlockManagerAdded and EnvironmentUpdate.
  - The driver row's "Task Time" in the Executors tab equals the app duration. Real Spark does the same (checked on ref08).
  - Python RDD stages: JVM `Executor CPU Time` ≪ `Run Time`, because the work happens in the Python worker process.
  - The session harness required branch `claude/beautiful-mccarthy-dp7e07` rather than `phase-2/<slug>`.
  - `pgrep -f`/`pkill -f` with a pattern also kills the calling shell (exit 144). Kill by the PID from `ps`.
- **Still open:** the Docker Compose path is still unverified (no Docker daemon in the cloud container).

## 2026-11-03 — Phase 3: cluster, cost model, scheduler → Scenario 00

- **Done:**
  - `model/`: YARN cluster (6 racks × 20 NodeManagers, other tenants' load), container sizing (overhead, 1 GiB
    rounding), CapacityScheduler placement (one off-switch container per NM heartbeat), registration and the 80 % start
    rule; HDFS blocks with rack-aware replicas and Parquet row groups; a port of Spark's scan planning (maxSplitBytes,
    splitFiles, Next Fit Decreasing, block hosts, preferred locations); stage pipelines (`StageSpec`: sources →
    operators → sink); shuffle block matrices with host-local reads and empty-block skipping; AQE coalescing.
  - `cost/calibration.py` (`[ref]` overheads from the reference runs, `[norm]` per-stream production rates on shared
    nodes; the tiny app's rates moved here) and `cost/model.py` (per-task phases → `TaskMetrics`).
  - `sched/`: event kernel with generator processes; a port of `TaskSchedulerImpl` + `TaskSetManager` delay
    scheduling (locality levels, SPARK-18886 reset rule, noPref → PROCESS_LOCAL), FIFO, revive timer.
  - `engine/`: AQE driver loop (map-stage jobs, broadcast job on its own thread, re-created skipped stages), RDD
    lineage/scopes, heartbeat-sampled Task Executor Metrics, emission via `Timeline` + `DriverLedger`.
  - `eventlog/ordering.py`: Scala HashSet, JDK Properties and Scala Map iteration orders, verified on every reference
    log (ADR-016). The environment and the tiny app now use them.
  - Scenario 00 `clickstream-daily-enrichment`: 40 × 4 cores, 8 jobs, 15,243 tasks, 6.8 min, 641 GiB in, 405 GiB
    shuffled; ticket, hints, solution. `scripts/evidence.py` + `tests/test_scenario00_hs.py` check the 15 evidence
    numbers against the History Server REST API (ADR-017).
  - Tests: 124 passed (`uv run pytest`, ~55 s), ruff clean. ADRs 013–017.
- **Next:** Phase 4 (SQL layer). The stage pipelines in `apps/daily_enrichment.py` are the hand-written stand-in for
  a planner: Phase 4 builds the physical plan, derives the same `StageSpec`s and lineage from it, adds SQL metric
  accumulators per operator (`cost.model` already traces rows in/out per operator: `TaskResult.trace`), and adds
  `spark.sql.execution.id` to job properties together with `SQLExecutionStart/End` (ADR-015).
- **Gotchas:**
  - A job property `spark.sql.execution.id` without its `SQLExecutionStart` makes HS 3.5.9 answer 404 on `/sql`.
  - HS stage tables measure Duration from `firstTaskLaunchedTime`, not submission; the REST stage data has no locality
    summary (count `taskLocality` over the task list).
  - Next Fit Decreasing packs two small files into one split: the aggregation scans have a 2.2× max task that is
    input-size variance, not skew. The solution teaches it; `test_healthy_quantiles` checks time per byte instead.
  - At a scan stage's start some cores idle up to `spark.locality.wait` (3 s) while their hosts have no node-local
    task. That's Spark's delay scheduling, not a bug.
  - The harness required branch `claude/sharp-davinci-6fpjzj` (not `phase-3/<slug>`).
  - JDK 17 must be installed with apt in a fresh container (`openjdk-17-jdk-headless`).
- **Still open:** dynamic contention between concurrent tasks (ADR-014); the Docker Compose path is unverified.

## 2026-11-03 — Phase 4: SQL / DataFrame layer

- **Done:**
  - `sparksim/sql/`: a PySpark-like DataFrame API (`read`, `where`, `select`, `join`, `group_by().agg()`,
    `write_parquet`) and a physical planner (filter pushdown with `isnotnull` inference, column pruning,
    CollapseProject, BHJ vs SMJ, EnsureRequirements exchanges and sorts, partial/final and one-distinct aggregation,
    planned-write sort); Spark 3.5 operators with their node names, strings and metric maps; AQE
    (`createQueryStages`, CoalesceShufflePartitions → AQEShuffleRead, ColumnarToRow, CollapseCodegenStages,
    re-planning with Spark's node identity, final plan); formatted explain; SparkPlanInfo with lazily allocated
    metric ids; an RDD-scope simulator; per-task and driver-side SQL metrics.
  - Engine: one `AdaptiveExecution` per query drives the jobs; `StageSpec`s and lineage come from the query stages
    (`engine/lineage.py` and `workload.Query` removed). Events: SQLExecutionStart / AQE updates / DriverAccumUpdates /
    SQLExecutionEnd; jobs carry `spark.sql.execution.id`; TaskEnds list SQL accumulables via `DriverLedger`.
  - Golden test (`tests/test_sql_golden.py`, model in `tests/sql_ref01_model.py`): ref01 execution 0 re-planned with
    our DSL matches all 5 plan events (explain + SparkPlanInfo + every accumulator id; `plan_id` normalized) and the
    RDD scope/RDD ids; metric definitions match all 300+ reference plan nodes (ADR-018).
  - Scenario 00 rewritten as 3 DataFrame queries over table schemas; re-baselined (9,448 tasks, 5.5 min); evidence
    E15–E19 from the SQL tab; ticket/hints/solution updated (ADR-020). Model fixes found via the SQL tab: clustered
    files after a shuffle (partial aggregation), final aggregation = all keys of its reducers, 0 write time for empty
    map tasks.
  - `scripts/screenshot.py` also shoots the SQL list, the plan with Details expanded and the other executions.
  - Tests: 145 passed (`uv run pytest`, ~55 s), ruff clean. ADRs 018–020.
- **Next:** Phase 5 (YARN realism): mock NodeManager log server and per-container stdout/stderr, executor removal
  with YARN wording, Environment tab polish, dynamic allocation. Consider the schema-inference jobs PySpark runs at
  `spark.read.parquet` (ref01 jobs 0–2: 1 task, ParallelCollectionRDD, no execution id) for Jobs-tab realism.
- **Gotchas:**
  - The SQL REST endpoint needs the attempt id for YARN apps: `/applications/<id>/1/sql`; node names come back trimmed
    (`Scan parquet`, not `Scan parquet `).
  - Metric ids are allocated when the plan event is built, so record plan events in simulation order relative to
    stage submissions (each takes 35 task-metric ids).
  - The HS counts tasks that didn't report a SQL metric as 0, so `min` is 0 when some tasks had empty splits.
  - A plan event must precede the job whose tasks update its metrics, or the HS ignores the updates.
  - Spark source for checking: `https://raw.githubusercontent.com/apache/spark/v3.5.9/...` is reachable from the
    cloud container (GitHub archive downloads are not).
  - The harness required branch `claude/optimistic-dirac-8ewgqh` (not `phase-4/<slug>`).
- **Still open:** exchange reuse, subqueries/DPP, skew-join splits and local reads in AQEShuffleRead, AQE's runtime
  SMJ→BHJ switch, collect/limit actions, Python UDF nodes; MapStatus size quantization (AQE sees exact sizes);
  dynamic contention (ADR-014); the Docker Compose path is unverified.

## 2026-11-03 — Phase 5: YARN realism

- **Done:**
  - YARN allocation inside the simulation (`engine/yarn_am.py`): Spark's AM allocate loop (200 ms doubling to
    3 s, woken by a higher target), RM grants one OFF_SWITCH container per NodeManager heartbeat, YARN's absolute
    asks over-allocate (as on our reference cluster) and Spark releases the extras. Container ids with the RM
    epoch (`container_e23_…`), RM HA `CLUSTER_ID`, FQDN driver host. `place_application` removed (ADR-021).
  - Executor loss: container RSS model (`model/memory.py`: committed heap growth + G1/native footprint), the
    NodeManager's 3 s pmem check, Hadoop's kill diagnostics, Spark's driver path (BlockManagerRemoved at
    disconnect, ExecutorLostFailure when the AM gives the reason, ExecutorRemoved twice), re-run with the next
    attempt number, replacement containers (ADR-022). Scheduler: disable/remove executors, attempts, failures.
  - Dynamic allocation: ExecutorAllocationManager port (`engine/dynalloc.py`, ADR-023).
  - Container logs (`sparksim/yarnlogs`): executor stderr and the AM's driver log, derived from the run;
    `services/nm-logs` serves them like a NodeManager; the History Server's custom executor log URL points
    every link at it (ADR-024). `sparksim generate` writes `yarn-logs/` by default.
  - Environment tab: Hadoop 3.3.6 defaults from a real driver (`scripts/extract_hadoop_defaults.py`) + production
    site files, cluster spark-defaults (shuffle service on), JDK system properties (ADR-025). `count()` results
    are non-nullable; an explicit memoryOverhead is part of the default ResourceProfile.
  - Scenario 00 re-baselined (9,447 tasks; evidence E3/E6/E7/E10/E12/E14/E18/E19 updated), solution + hint on
    reading container logs.
  - Tests: 162 passed (`uv run pytest`), ruff clean. New: `test_yarn.py`, `test_executor_loss.py` (pmem kills,
    dynamic allocation, their logs), `test_environment.py`, the 41-link check in `test_scenario00_hs.py`.
- **Next:** Phase 6 (scenario DSL + fault injection → Scenario 01 join skew). The mechanisms Scenario 03 (pmem
  kills: `spark.executor.memoryOverhead` + a native-memory cause such as Python/Arrow workers, `python_rss` in
  `ContainerMemory`) and 14 (dynamic allocation / queue starvation) need now exist; they still need job abort
  after `spark.task.maxFailures` (`TaskSetAborted` is raised) and, for Scenario 12, lost shuffle files without
  the shuffle service (FetchFailed, stage retry: currently NotImplementedError).
- **Gotchas:**
  - A fixed-size allocation grid hides small overheads: on a 1024 MB grid a 16 GiB executor with a 384m or 512m
    overhead still gets a 17 GiB container, enough for the ~1 GiB native footprint. The loss test uses a 512 MB
    grid (16.5 GiB containers).
  - `spark.history.custom.executor.log.url` needs `{{FILE_NAME}}` (from `LOG_FILES`) to produce both stdout and
    stderr links; it also rewrites the driver's links. Tests pass it through `SPARK_HISTORY_OPTS`.
  - `ExecutorLostFailure` TaskEnds carry `JVMHeapMemory: -1` in Task Executor Metrics (`ExecutorMetrics(Array.empty)`).
  - The reference driver logs stop at WARN after start-up (`common.py` sets it): driver INFO texts came from the
    Spark 3.5.9 source (raw.githubusercontent.com is reachable; Hadoop sources at `rel/release-3.3.6`).
  - The harness required branch `claude/keen-shannon-045j1o` (not `phase-5/<slug>`).
- **Still open:** node-local container requests, preemption, queue capacity, app attempt 2, GC logs, Python
  worker output, `ShufflePartitionsUtil` / `FileSourceStrategy` planning lines; the Docker Compose path is
  unverified (now with the nm-logs service).

## 2026-11-04 — Phase 6: scenario DSL + fault injection → Scenario 01 (join skew)

- **Done:**
  - `scenarios/<id>/scenario.yaml` + `sparksim/scenario/` (pydantic schema, loader, `faults.py`): the job
    (workload, cluster, executors, ordered `--conf`) and its runs (`baseline`, or `last_good` + `incident`
    with params, data overrides and faults). Workloads are Python (`apps/base.py: Workload`;
    `apps/daily_enrichment.py: WORKLOAD = clickstream_enrichment`, queries take their key spaces from the
    run's datasets). Scenario 00 moved to YAML byte for byte; `daily_enrichment.SPEC/build/generate` are gone
    (tests use `load_scenario(...).spec/build/generate`). CLI: `sparksim generate <scenario> [--run ROLE]`,
    `sparksim scenarios`, `sparksim validate` (ADR-026).
  - Key skew: `model/murmur3.py` (Spark's Murmur3_x86_32 + `pmod`, checked against PySpark), `KeySpace.hot /
    dtypes / zipf`, `row_shares_split` (tail shares for file clustering; unskewed keys unchanged; ADR-027).
  - Spill per operator (`cost.model._spill_group`): concurrent consumers below a join, each operator after it;
    per-op spill bytes, I/O and CPU in the SQL metrics and in per-sorter executor log lines placed in each
    sorter's fill window (ADR-028).
  - Fault mechanisms (ADR-029): `key_skew`, `config` (+ the engine reads `autoBroadcastJoinThreshold` and AQE
    coalescing settings), `slow_node` (`Host.cpu/disk/net_factor`), `memory_pressure` (native memory per task
    in `ContainerMemory`), `executor_killed` (SIGKILL → exit 137, ref05 diagnostics, log stops). Guards: AQE
    skew join on + a skewed join partition, and AQE off, raise NotImplementedError.
  - Scenario 01 `01-join-skew` (ADR-030): last good run = Scenario 00's app 48213; incident app 48391
    (dt=2026-11-03): +15 % events, `customer_id = -1` on 13 %, skew join off in the job's conf → 5.5 min →
    1.6 h, task 1993 (= `pmod(hash(-1L), 2400)`) runs 1.5 h, 44.5 GiB shuffle read, 280.7 GiB spill. Ticket
    (with the "bad node?" red herring: the straggler's spill), 8 hints, solution with 17 evidence values;
    `scripts/evidence.py` takes app ids from the YAML and can read container logs through the log links.
  - Scenario 00's job conf gained `spark.sql.adaptive.skewJoin.enabled=false` (no evidence value changed).
  - Tests: new `test_faults.py` (11), `test_scenario_dsl.py`, `test_scenario01.py`, `test_scenario01_hs.py`;
    `uv run pytest` all green, ruff clean. ADRs 026–030.
- **Next:** Phase 7 (portal + one-command startup). `scenario.yaml` already carries what the portal cards need
  (title, difficulty, topics, summary, run labels, app ids). Then Phase 8 scenarios; the cheapest next ones
  with today's mechanisms: 02 (too few partitions → spill: `config` + the per-op spill), 09 (bad node:
  `slow_node`), 05 (missed broadcast: `config` autoBroadcastJoinThreshold, the hint must go), 03 (pmem kills:
  `memory_pressure`, but "failed after 4 attempts" needs job abort).
- **Gotchas:**
  - AQE coalescing changes the reduce task count at small scales: tests on scaled data must look up a task's
    reducer range (`stage.plans[i].reads`), not assume index = partition.
  - The stage page's Event Timeline only shows the task table's current page (100 tasks): sort by Duration
    before expanding it to see a straggler.
  - The Summary Metrics table rounds durations (`2.8 s` → `3 s`); the evidence quotes both the UI strings and
    the REST values.
  - Spark's `OptimizeSkewedJoin` target piece size is max(advisory, mean non-skewed partition), not the
    advisory size: ~130 MiB pieces for Scenario 01.
  - Python 3.11: no nested same-quote f-strings (PEP 701 is 3.12); PIL isn't installed, use Playwright element
    screenshots to zoom into a page.
  - The harness required branch `claude/gifted-johnson-brvuae` (not `phase-6/<slug>`).
- **Still open:** AQE skew-join split (a "fixed run"), task exceptions / job abort, lost shuffle files without
  the shuffle service, dynamic per-task memory (a straggler's peak execution memory is under-reported,
  ADR-028), GC pressure model; the Docker Compose path is unverified.

## 2026-11-05 — Phase 7: scenario portal + one-command startup

- **Done:**
  - `sparksim prepare` (`src/sparksim/prepare.py`): every run of every scenario is one app id; Scenario 01's last
    good run and Scenario 00's run are one app, generated once; two different runs on one app id are refused
    (also by `sparksim validate`). Fingerprint = sha256(job + run from `scenario.yaml`, label excluded; the
    package source minus portal/CLI). Manifest `event-logs/.sparksim-manifest.json` (hidden, the HS skips it)
    holds fingerprints and a running prepare's progress. `sparksim generate` records into it too and clears
    an app's old container-log dir before writing.
  - Portal (`src/sparksim/portal/`): stdlib server, markdown-it-py rendering of ticket/hints/solution on every
    request, cards with topics behind a spoiler, hints one at a time, notes + solution reveal in localStorage,
    per-run deep links (Jobs, Stages, SQL, Executors, Environment) into one named tab, `/api/status`
    (generating / queued / not generated / loading / ready / out of date; HS and log server up). ADR-031.
  - `sparksim up` (`src/sparksim/up.py`): port check, nm-logs + HS subprocesses (output in `build/logs/`),
    portal thread, prepare, wait until the HS lists every app, `Ready.` + links, Ctrl+C/SIGTERM stop all.
  - `Dockerfile` (python:3.11-slim + uv, `--no-default-groups`, non-root) + `.dockerignore` (allowlist) +
    `docker-compose.yml` (generate, history-server, nm-logs, portal; named volumes; `pull_policy: build`;
    `reference` profile). ADR-032.
  - `scripts/stack_check.py`: smoke-checks a running stack (portal pages, HS deep links, driver + executor
    log links through the REST API).
  - Tickets 00/01 now point at `sparksim up` / `docker compose up` instead of `run.sh` (no evidence changed).
  - Verified from fresh clones: `uv run sparksim up` (new venv) and `docker compose up` (no image, no build
    cache) both pass `stack_check.py`; Docker-generated logs are byte-identical to local ones; a second
    `up` regenerates nothing. Screenshots of the portal (light, dark, 390 px) reviewed.
  - Tests: new `test_prepare.py` (7), `test_portal.py` (6), `test_up.py` (integration: `sparksim up` from
    empty dirs to `Ready.`, stack check, Ctrl+C stops every server). `uv run pytest`: 212 passed (~2.8 min);
    ruff clean.
- **Next:** Phase 8, the scenario library. Cheapest with today's mechanisms (see the 2026-11-04 entry): 02 (too
  few shuffle partitions → spill: `config`), 09 (bad node: `slow_node`), 05 (missed broadcast: `config`
  `autoBroadcastJoinThreshold`), 03 (pmem kills: `memory_pressure`, needs job abort for "failed after 4
  attempts"). A new scenario needs nothing in the stack: `prepare` and the portal discover
  `scenarios/*/scenario.yaml`; give each run a new `app_seq`.
- **Gotchas:**
  - Docker *does* work in the cloud container: `dockerd > /tmp/dockerd.log 2>&1 &`. Docker Hub pulls work
    (python:3.11-slim, apache/spark:3.5.9-java17); ghcr.io blobs return 403 (so the Dockerfile installs uv
    with pip). Image builds need two sandbox-only tweaks, not in the repo: (1) a local `python:3.11-slim`
    rebuilt with the proxy CA (`/root/.ccr/ca-bundle.crt` appended to `/etc/ssl/certs/ca-certificates.crt`,
    `ENV PIP_CERT=… SSL_CERT_FILE=… UV_SYSTEM_CERTS=1`; keep the original as `python:3.11-slim-original`);
    (2) build containers can't reach the proxy on the host's 127.0.0.1: relay `172.17.0.1:42852` →
    `127.0.0.1:<proxy port>` (a 20-line Python socket relay) and set `~/.docker/config.json`
    `{"proxies": {"default": {"httpsProxy": "http://172.17.0.1:42852"}}}`. Compose v5 always builds with bake,
    which refuses `build.network: host` without `--allow`.
  - JDK 17 is not preinstalled in this container image: `apt-get install -y openjdk-17-jdk-headless`.
  - A process started in the background by a non-interactive shell (`(cmd &)`) has SIGINT ignored, so Python
    never raises KeyboardInterrupt: `sparksim up` installs its own SIGINT/SIGTERM handler.
  - A CSS class rule beats an element rule: `.wrap { padding: 0 16px }` silently zeroed `main`'s vertical
    padding; use `main.wrap`.
  - The sandbox exports `UV_NATIVE_TLS` (uv warns it is deprecated); harmless.
  - The harness required branch `claude/sharp-cray-dn2d2m` (not `phase-7/<slug>`).
- **Still open:** links from the solution's evidence rows to the exact HS page; interview mode (backlog);
  native Windows (WSL2 works the same as Linux); HS heap stays at Spark's default 1 GiB (enough for today's
  ~65 MB logs, revisit for bigger scenarios).

## 2026-11-05 — Phase 8: Scenario 02 (too few shuffle partitions → spill)

- **Done:**
  - `scenarios/02-shuffle-partitions-spill` (ADR-033): the same job three weeks before 00/01. Last good run
    2026-10-14 (app 44657), incident 2026-10-15 (app 44836). One `config` fault: the move to the Airflow DAG
    factory unsets `spark.sql.shuffle.partitions` (→ 200) and adds `spark.yarn.maxAppAttempts=1` +
    `spark.yarn.tags` (Environment noise). AQE stays on: coalescing can't split. Symptoms from the simulation:
    stage 5 has 200 tasks instead of 2,400, min/med/max 2.0/2.3/2.6 min, every task spills (1451.9 GiB memory /
    609.8 GiB disk), Peak Execution Memory pinned at 2.4 GiB, 160 + 40 tasks on 160 cores; app 5.6 → 9.1 min.
    Ticket from Hadoop ops (disk alerts on the 40 executor hosts; HDFS balancer as red herring), 8 hints,
    solution with 15 evidence values (`scripts/evidence.py` S02, `tests/test_scenario02_hs.py`).
  - Planner: `SparkSession.shuffle_partitions` follows `SQLConf.numShufflePartitions` (AQE's
    `coalescePartitions.initialPartitionNum` when coalescing is on). The solution's fixes are verified in
    `tests/test_scenario02.py`: 2400 → the last good shape; `initialPartitionNum=8000` + advisory 128m → 2,667
    tasks, no spill; 600 partitions already avoid the spill.
  - Executor logs (ADR-034): task threads from a cached-pool model (`task_threads`; concurrent tasks shared
    thread ids before), spill counts from 0 (`(0  time so far)`, as in ref02), spill sizes = whole 64 MiB pages
    + pointer array, committer set-up at task start and the Parquet writer after the write sort's spills.
    Scenario 00/01 event logs are byte-identical to Phase 7 (checked); their container logs change. 01's
    solution now quotes `Thread 62`; `evidence._spill_log` counts sorters from `(0  time so far)`.
  - `evidence.fmt_bytes_js`: the stage page's Summary Metrics and task tables format bytes in utils.js
    (`1.5 GiB`, `3 GiB`), not with `Utils.bytesToString` (`1544.4 MiB`); summary values use it now.
  - `uv run pytest`: 220 passed (~3.3 min); ruff clean; `sparksim up` + `stack_check.py` pass with 3 scenarios.
- **Next:** 09 (bad-node straggler: `slow_node` exists; speculation off; the evidence is Aggregated Metrics by
  Executor + the same host slow on every stage), then 05 (missed broadcast: `config`
  `autoBroadcastJoinThreshold`, the workload's `broadcast=True` hint has to become a parameter), then 03
  (pmem kills; needs task failure → job abort).
- **Gotchas:**
  - Faults apply after the job conf: to try a fix on an incident, append a `config` fault (as
    `tests/test_scenario02.py::with_fix` does); changing `job.conf` is undone by the incident's `unset`.
  - AQE coalescing is greedy: with `initialPartitionNum=4800` and a 128 MiB advisory size, 64.4 MiB partitions
    never pair up (128.8 MiB > 128 MiB) and you get 3,985 tasks, not 2,400.
  - The local `origin/main` ref was stale (Phase 1) in this container: compare against `HEAD`/`main`, or fetch.
  - Executor logs have no thread names (log4j pattern): attribute spill lines to an executor's stage, not to a
    task, in evidence.
  - The harness required branch `claude/clever-lovelace-n4pa0z` (not `scenario/02-…`).
- **Still open:** a second scenario this session was not started; disk contention between concurrently
  spilling tasks (ADR-014) would make Scenario 02's slowdown larger and is still a lower bound.

## 2026-11-08 — Phase 9: speculative execution + Scenario 09 (bad-node straggler)

- **Done:**
  - Real reference `ref09-speculation` (ADR-035): `REF_SECOND_NM=1 reference/yarn/cluster.sh start` runs a second
    NodeManager on host `slownode` (127.0.0.2), `reference/yarn/slow_node.sh start 50` puts its executors into a
    cgroup CPU quota, `reference/jobs/ref09_speculation.py` runs with `spark.speculation=true`. What it showed:
    no `SpeculativeTaskSubmitted` in the log, killed attempts after their stage completed list no accumulables,
    "Stage finished" overwrites a pending "another attempt succeeded", a killed task's `Accumulator Updates` are
    nameless with `Internal: false` (+ `resultSize` always). `DriverLedger.stage_removed` / `failure_updates`;
    the golden test re-derives all of it. EVENT_LOG_FORMAT.md §6.2.
  - Speculation in `sched/scheduler.py` (ADR-036): port of TaskSetManager/TaskSchedulerImpl (`SpeculationConf`,
    100 ms check, `PercentileHeap` median, efficiency rule, speculatable lists, `ScalaHashSet` running-set order,
    kills with `kill_latency`, `kill_all` "Stage finished" at a result stage's job end, "Finish but did not
    commit"). Engine: `TaskRecord.speculative/killed/killed_metrics`, `cost.model.killed_metrics`, idempotent
    `ShuffleExchange.write`; emit: speculative TaskStarts, TaskKilled TaskEnds, stage removal at job end
    (`Timeline` factories may return None). Logs: driver "Starting speculative execution thread", "Marking task
    … as speculatable", "Killing attempt …", "Lost task … TaskKilled (…)", TaskSet removed after its last killed
    attempt; executor "Executor is trying to kill …" / "Executor (interrupted and) killed …", work cut at the kill.
    `spark.yarn.exclude.nodes` in the RM model + the AM's `YarnAllocatorNodeHealthTracker` line.
  - `slow_node`'s CPU factor also stretches deserialization, codegen (and its log lines), result serialization,
    JVM start-up (registration), kill handling. Healthy hosts have factor 1.0: Scenarios 00/01/02 regenerate
    byte for byte, event logs and container logs (checked against `main` in a worktree).
  - `scenarios/09-bad-node-straggler` (ADR-037): last good 2026-10-27 (app 46958), incident 2026-10-28 (app
    47131). `wn063` power-capped after a PSU failure (`cpu: 0.05`); executor 19 lands on it in the incident only
    → 5.5 → 9.3 min, its tasks the longest of every stage (13–24x the median), 28 tasks vs 225–259, registered
    88 s late. Ticket (BI SLA; change calendar with the PSU alert among red herrings), 8 hints, solution with 14
    evidence values (`scripts/evidence.py` S09, `tests/test_scenario09_hs.py`). `tests/test_scenario09.py`: the
    last good run is byte-identical with the fault (the node was already bad), both fixes verified
    (`spark.yarn.exclude.nodes` 5.5 min, `spark.speculation=true` 5.7 min). `tests/test_speculation.py`: rules,
    events vs ref09's shapes, logs, excluded nodes.
  - `uv run pytest`: 240 passed (~4.9 min, integration included); ruff clean.
- **Next:** 05 (missed broadcast: `config` `autoBroadcastJoinThreshold`, the workload's `broadcast=True` hint has
  to become a parameter), then 03 (pmem kills; needs task failure → job abort). With speculation in place, a
  "speculation can't fix skew" variant of 01 is cheap (a test or a capstone red herring).
- **Gotchas:**
  - Hadoop isn't in the container image: `downloads.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz`
    (730 MB, sha512 in the same dir) → `/opt/hadoop`. JDK 17 needs `apt-get update` first.
  - The second NodeManager needs `127.0.0.2 slownode` in `/etc/hosts`; cgroup v1 `cpu` is writable here, so a
    quota is a real slow node. A single-node YARN can't run a speculative copy (never on the same host).
  - The reference harness sets the driver log to WARN: speculation's INFO lines (Marking/Killing) come from the
    source, the WARN `Lost task … TaskKilled` and every executor line from ref09.
  - A slow node hardly hurts this job unless it is very slow: Spark's dynamic task assignment absorbs it (3x
    slower → +5 %). The tail of each stage is where it shows.
  - The schema forbids faults on a last good run; a "condition that already existed" is shown by building that
    run with the fault and comparing the event logs.
  - A Bash heredoc with JavaScript tripped the sandbox's rm safety check; write such scripts with the Write tool.
  - The harness required branch `claude/phase-9-6f71me` (not `scenario/09-…`).
- **Still open:** the degraded node's DataNode / shuffle service serving others (write pipelines through it);
  disk-fault scenarios; speculation with barrier stages or decommissioning; the BypassMergeSortShuffleWriter's
  exception lines on a killed map task (our map stages use UnsafeShuffleWriter).

## 2026-11-13 — Phase 10: Scenario 05 (missed broadcast join) + the shuffle writer's memory

- **Done:**
  - `scenarios/05-missed-broadcast-join` (ADR-038): the job in September, before its `F.broadcast(pages)`
    (new workload param `broadcast_hint`, default true). Last good 2026-09-22 (app 40741), incident 2026-09-23
    (app 40919), on the RM before the 2026-10-13 restart (`cluster_timestamp` 1787640083508, epoch 22). One
    `config` fault: the platform's new gateway defaults (PLAT-1184) set `spark.sql.autoBroadcastJoinThreshold=-1`
    (+ `spark.driver.maxResultSize=512m`). The page catalog join becomes a sort-merge join on `page_id`; page
    popularity (`PAGE` key space, Zipf 0.85, part of the usual data) skews it: 5.5 → 22 min, stage 5 max 17 min
    vs median 4 s. Ticket (BI SLA; CMS migration of the catalog as red herring, a colleague says "skew, turn on
    AQE skew join"), 8 hints, solution with 19 evidence values (`scripts/evidence.py` S05,
    `tests/test_scenario05_hs.py`). `tests/test_scenario05.py`: cause, plan (auto-broadcast = hinted plan, byte
    for byte), skew from page popularity only in the page join, both fixes (5.5 min).
  - UnsafeShuffleWriter memory (ADR-039), found while checking the straggler against real Spark: a local 3.5.9
    run with forced writer spills + `javap` of `UnsafeShuffleWriter.stop()`. Map tasks with > 200 reduce
    partitions report their ShuffleExternalSorter's peak in Peak Execution Memory (was 0), and spill in the writer
    when their output outgrows the task's memory (log lines in Spark's format, "Task <TID> on Thread …",
    "(0  times so far)"). Scenarios 00/01/02/09 regenerate with different map-stage peak memory and executor
    memory snapshots; their timings and every evidence value are unchanged (HS tests pass).
  - Docs: ROADMAP, SCENARIOS (05 row + workload params), README, ARCHITECTURE (shuffle writer), ADR-038/039.
  - `uv run pytest`: 250 passed (~5.7 min, integration included); ruff clean.
- **Next:** 03 (YARN memoryOverhead kills: `memory_pressure` exists; needs task failure → "failed after 4
  attempts" → job abort, and a failed application in HS). Then 04 (small files: `data` overrides of the events'
  files) or 13 (missing cache: needs a workload reusing a DataFrame and the Storage tab).
- **Gotchas:**
  - A scenario dated before 2026-10-13 needs the earlier RM's `cluster_timestamp` and `rm_epoch: 22`.
  - `sparksim generate` takes `--logs-out`, not `--logs` (argparse accepts the prefix, so `--logs` works too).
  - Map stages with > 200 reduce partitions now spill in the writer when a single map task's output exceeds
    ~2.35 GiB (16g executors, 4 cores): a skewed *map* stage (any join before another shuffle) shows writer
    spills, not only sort spills.
  - Spark's peak execution memory is the sum of every consumer's peak; the model still combines operator peaks
    with max (ADR-039). Fixing it would change Scenario 02's E7 narrative ("pinned at 2.4 GiB").
  - `apt-get install -y openjdk-17-jdk-headless` again (not in the image); `javap` from it reads Spark's jars in
    `.venv/lib/python3.11/site-packages/pyspark/jars/` when the source question is "what does 3.5.9 do?".
  - The harness required branch `claude/admiring-goldberg-haqy9f` (not `scenario/05-…`).
- **Still open:** summing operator peaks like Spark; AQE skew-join split and AQE's runtime SMJ → BHJ conversion
  (05's solution discusses both without simulated numbers); the reading sorter's forced spill when the shuffle
  writer needs memory.

## 2026-11-13 (later) — Phase 10 plan: one scenario per session; Scenario 03 groundwork

- **Done:** PR #11 (Scenario 05 + ADR-039) merged. Decided with the owner: **one scenario per session**, in the
  order of the table in `docs/ROADMAP.md` (Phase 10+): 03 → 12 → 06 → 07 → 04 → 15 → 13 → 10 → 11 → 08 → 14 →
  capstone(s), 12 sessions. Groundwork for 03: its checklist in the roadmap, design notes in `docs/SCENARIOS.md`
  (row 03, three story candidates). No code changed.
- **Next (session for 03):** start with the real reference `ref10-pmem-abort` (Hadoop 3.3.6 into `/opt/hadoop`
  from `downloads.apache.org`, `reference/yarn/cluster.sh start`, a job whose tasks hold native memory beyond
  `memoryOverhead` until the job aborts and the app fails in both YARN attempts). Then the engine's job abort,
  multi-attempt runs (prepare / portal / evidence / HS tests), then the scenario.
- **What 03 starts from:**
  - `sched/scheduler.py` counts failures per task index and raises `TaskSetAborted` at `spark.task.maxFailures`
    (4), which nothing handles yet; pmem kills, ExecutorLostFailure, re-runs and replacement containers work
    (ADR-022, `tests/test_executor_loss.py`); `memory_pressure` sets native memory per running task.
  - `reference/event-logs/ref05-failures` has a real job abort after 4 `ExceptionFailure`s (the app survives:
    the script catches it) and an executor loss with FetchFailed + stage retry (Scenario 12's truth). No real
    log of a *failed application* or of a second YARN attempt exists yet; ref04 once produced one by accident
    (`container_…_02_000001`) but it was not kept.
  - Single-attempt assumptions: `prepare.AppPlan.event_log_name` (`<app>_1`), `portal.server.hs_link`
    (attempt "1"), `portal.status` (first attempt), `scripts/hs_api.HistoryServer.app_path` (first attempt),
    `scripts/evidence.Ctx`.
- **Gotchas:** the reference cluster's `yarn-site.xml` already has `pmem-check-enabled=true`,
  `minimum-allocation-mb=512`; a second NodeManager (`REF_SECOND_NM=1`) helps tasks fail on different hosts.

## 2026-11-13 (evening) — Phase 10: Scenario 03 (YARN memoryOverhead kills), job abort, YARN attempt 2

- **Done:**
  - Real references on the YARN reference cluster (ADR-040): `ref10-pmem-abort` and `ref11-max-executor-failures`,
    both FAILED in both YARN attempts, the driver at INFO (`common.session(driver_log_level=...)`), one log per
    attempt (`<name>_<attempt>`, `capture.sh EXPECT_FAILED`). Found on the way: Hadoop 3.3.6 never poll-kills
    while `yarn.nodemanager.resource.memory.enforced` is true (its default) → the reference yarn-site and the
    simulated cluster's Hadoop properties set it false; pmem kills never count towards the AM's
    `spark.executor.maxNumFailures` (javap). EVENT_LOG_FORMAT.md §6.4 has the abort's event order, messages,
    stack traces, the failed AM's lines and attempt 2. Golden test: `Resubmitted` TaskEnds; stages with no
    merged task.
  - Engine (ADR-041): `TaskScheduler.abort` / `cancel`, the DAGScheduler's abort in one event-loop step
    (`_dag_busy_until`), AQE cancelling sibling jobs, `QueryFailed` → SQLExecutionEnd error → the driver's exit
    → `Final app status: FAILED`; `run_attempts` (attempt 2 on the same cluster and data: `AppSpec.data_seed`,
    `submitted_at_ms`); driver log, AM stdout (Py4JJavaError traceback), killed tasks in executor logs.
    Successful runs are byte-identical to `main` (checked for 00/09 + shared runs in a worktree).
  - Multi-attempt plumbing: `prepare` (all attempts, manifest `event_logs`), portal (one link row per attempt,
    ready when the HS lists every attempt), `hs_api --app-attempt` + `attempts()`, `evidence.Ctx(attempt)` /
    `.attempts`, `stack_check.py`, `screenshot.py --app-attempt`; `hs_api.validate` knows the HS keeps 91–100
    dead executors (`spark.ui.retainedDeadExecutors`).
  - Scenario 03 (ADR-042): release 2.4 adds `geoip_city(ip_address)` (workload params `geo_udf`, `geo_reader`),
    a Java UDF that memory-maps a 2.0 GiB IP database in every task (`Func.native_bytes`, `--files` via
    `Workload.dist_resources`, NodeManager localization). Last good 2026-11-11 (app 49641, 5.5 min), incident
    2026-11-12 (app 49822): 4.0 + 4.4 min, both attempts FAILED, ~150 executor kills each, heap peak 3.8 of
    16 GiB. Ticket (Airflow alert, "more executor memory" suggestion), 8 hints, solution with 13 evidence values
    (`tests/test_scenario03_hs.py`), side-by-side, interview answer; `tests/test_scenario03.py` verifies the
    fixes (`memoryOverhead=10g` 7.3 min; one reader per JVM + `4g` 7.2 min) and the non-fixes (24g: a coin flip;
    2 cores; the fixed UDF alone). The schema accepts a code change (a workload param) as the incident's cause.
  - `uv run pytest`: 286 passed (~8 min, integration included); ruff clean; `sparksim up` +
    `scripts/stack_check.py` pass for Scenario 03 (both attempts' pages and log links).
- **Next:** 12 (fetch failure / stage retry): lost shuffle files without the shuffle service, FetchFailed,
  map-stage resubmission. ref05 has it for real; ref10 attempt 2 adds `Resubmitted` map tasks (the
  executor-lost path without ESS), and the engine's abort/cancel machinery is in place.
- **Gotchas:**
  - Hadoop + JDK 17 are not in the image: `apt-get install -y openjdk-17-jdk-headless`, Hadoop 3.3.6 from
    `downloads.apache.org` → `/opt/hadoop`. Stop the reference cluster before running nm-logs: its NodeManager
    holds port 8042.
  - Uniform per-task native memory rarely fails a JVM app in the simulation (and in life): executors die,
    retries succeed elsewhere. The "failed 4 times" ending needs memory every task of a stage brings with it.
  - A UDF's expressions are not in Spark's formatted explain (Project prints Output/Input only): they're in the
    SQL page's plan-graph node descriptions (`SparkPlanInfo.simpleString`), which `evidence.py` reads from HTML.
  - The NM mock HTML-escapes log text (`&quot;`): unescape before matching.
  - The harness required branch `claude/zen-babbage-uebsw0`.
- **Still open:** FileFormatWriter's "Aborting job" path (a write job that fails) and a running broadcast job
  cancelled by a failed query are refused (no real reference); mappings of finished tasks lingering until GC;
  the AM's executor-failure limit for non-pmem exits; `ExceptionFailure` tasks.

## 2026-11-14 — Phase 10: Scenario 12 (fetch failure / stage retry), YARN preemption, stage attempts

- **Done:**
  - Real reference `ref12-fetch-failure` (ADR-043): the reference cluster's CapacityScheduler has two elastic
    queues (`default` 40 %, `ds` 60 %) and the preemption monitor; the job's driver starts a distributed-shell app in
    `ds` during its map stage and again during its write stage, YARN preempts the job's youngest executors. Settled
    with it and the 3.5.9 bytecode (EVENT_LOG_FORMAT.md §6.5): exit -102 / "was preempted." (INFO, not the app's
    fault); without the shuffle service the map outputs go on the dropped connection; Resubmitted and
    ExecutorLostFailure in `taskInfos` (Scala `mutable.HashMap`) order (`ordering.scala_long_hashmap_order`, all 23
    multi-task losses of the reference logs); FetchFailed with ExecutorDeadException, not retried; the failed
    attempt's zombie successes count; a skipped stage's first run is attempt 1 (`increaseAttemptIdOnFirstSkip`);
    one epoch increment per handled FetchFailed.
  - Engine (ADR-044): stage attempts over missing partitions (`run.stage_attempts`, `attempts_of`, `stage_rec`,
    `TaskRecord.partition`), missing parents and `submitWaitingChildStages`, a map stage that resubmits itself,
    `Resubmitted` TaskEnds, `TaskScheduler.fail_fetch` (zombie task set), `_doom_fetches` / `_check_fetches`,
    `ResubmitFailedStages` after 200 ms, `engine/fetchfail.py` (FetchFailed messages and executor error lines from
    the stage's plan and RDD lineage: `init` / `next` / `retry`), the `yarn_preemption` fault (policy rounds, kill
    after 15 s, youngest first, no grants until `until`), driver and executor log lines. The simulated yarn-site has
    `yarn.resourcemanager.scheduler.monitor.enable=true`: the only byte that changes in the shuffle-service runs
    (checked on Scenario 00: event log differs only in EnvironmentUpdate, container logs identical).
  - Scenario 12 (ADR-045): the job without the shuffle service since a 2026-10-13 workaround (DATA-4127), the ML
    queue's retraining moved into its window (ML-2290): 10 of 40 executors preempted in two waves, no replacements;
    5.5 → 7.6 min, 707 Resubmitted, stage 5 attempt 0 failed on 43 FetchFailed, stages 3 (attempts 1, 2), 4 (0–2),
    5 (attempt 1, 1,220 tasks). Ticket (BI asks about corrupt data; the channel suggests more retries / timeouts /
    executors), 7 hints, solution with 13 evidence values (`scripts/evidence.py` S12, `tests/test_scenario12_hs.py`);
    `tests/test_scenario12.py` checks the causes, the Spark details against ref12 and the fix (shuffle service on:
    5.8 min with the same preemptions).
  - Docs: ROADMAP, SCENARIOS, README, ARCHITECTURE, EVENT_LOG_FORMAT (§6.5, §8, §9), CLAUDE.md layout, ADR-043–045.
  - `uv run pytest`: 305 passed (~11 min, integration included); ruff clean.
- **Next:** 06 (partition pruning failure: the planner keeps `PartitionFilters: []` when the filter casts the
  partition column; a multi-day table).
- **Gotchas:**
  - The reference YARN NodeManager holds port 8042: stop the cluster (`reference/yarn/cluster.sh stop`) before the
    nm-logs mock, or every log link answers with the real NodeManager's page.
  - YARN only preempts a container that fits in `total_preemption_per_round` x the cluster; on the 12 GB reference
    node 0.1 is less than one 2 GB container (0.5 there). A preempting app's demand must outlive the 15 s
    `max_wait_before_kill`, or nothing is killed.
  - AQE's map stages of a write job are named after the write's call site (`parquet at NativeMethodAccessorImpl.java:0`),
    not `$anonfun$withThreadLocalCaptured$1`.
  - The History Server keeps a Resubmitted task's row as SUCCESS but counts it as a failed task of the stage and the
    executor: a stage can show more succeeded tasks than partitions, and more failures than its task table lists.
  - Applying Spark's HashMap order to lost tasks with the shuffle service on changes Scenario 03's trajectory (a task
    fails 4 times elsewhere): kept the task-id order there for now (ADR-044).
  - The harness required branch `claude/clever-curie-nmrktq`.
- **Still open:** MetadataFetchFailedException (a fresh map-status fetch with a missing output) and
  TaskCommitDenied (a zombie and a retry writing the same partition) are refused; FetchFailed in stages other than a
  write after a sort-merge join (aggregations, map stages) has no verified stack; `spark.stage.maxConsecutiveAttempts`;
  the epoch / lost-task order with the shuffle service; "Getting N blocks" lines use the final map output locations;
  push-based shuffle; executor decommissioning.

## 2026-11-15 — Phase 10: Scenario 06 (partition pruning failure), partitioned tables, scan-planning driver lines

- **Done:**
  - PR #14 (Scenario 12) merged; this session did Scenario 06, next in the roadmap's order.
  - Checked on real Spark 3.5.9 first (ADR-046), with a local PySpark run over tiny tables with the production schemas:
    `reference/local/partition_pruning.py` and its output `partition_pruning.txt` (a new folder for local-mode
    checks; `reference/event-logs` stays YARN-only). The backlog's cause was a myth: casting the partition column
    still prunes. What fails is a filter on a column that shadows it (`withColumn("dt", F.to_date("event_ts"))`):
    Spark pushes it as an `event_ts` range (`UnwrapCastInBinaryComparison`) with no partition filter. INT96 files skip
    no row group with it; `TIMESTAMP_MICROS` files skip row groups but are all opened. The scan outputs every
    partition column. A Project's explain `Output` is its project list, which the simulator got wrong in every
    scenario (fixed, ADR-047). At INFO the driver logs the listing, `Pruning directories with:`, Pushed / Post-Scan
    Filters and `Selected N partitions out of M` (now simulated for every scan).
  - Simulator (ADR-046): partitioned input tables (`TablePartition`, `arrival_lag`; the first partition is drawn
    like the old single directory, so existing runs stay byte-identical), `DataFrame.with_column`, `where()` through
    Projects and joins, `unwrap_date_cast`, CollapseProject over aliases, partition-filter evaluation per directory
    (`AppRun.selected_partitions`, `expr.eval_predicate`), per-partition filter pass rates (`partition_selectivity` →
    `Op.by_partition`), scan metrics / splits / listing over the selected or listed directories,
    `Table.timestamp_type` + a refusal of row-group skipping we don't model. The planner reproduces real Spark's
    plan text for the path read, the shadowing read and the fix line for line.
  - Scenario 06 (ADR-048): DATA-4398 (2026-10-20) reads the events root with the shadowing `dt` (workload param
    `events_read: event_date`). Last good 2026-10-20 (app 45702, 5.6 min), incident 2026-10-22 (app 46071, 15 min):
    8 partitions, 31,640 files, 8.6 TiB, 38,285 scan tasks, the Filter keeps 12.5 %. Ticket (HDFS ops + analytics;
    the channel: "PushedFilters has the range", bigger splits, DPP, "never cast a partition column"), 8 hints,
    solution with 14 evidence values (`scripts/evidence.py` S06, `tests/test_scenario06_hs.py`), side by side, the
    late-events design problem, interview answer. `tests/test_scenario06.py`: causes, plans vs the real capture, the
    myth, the refusal, symptoms, driver lines, the fix (5.6 min, same rows) and a non-fix (`maxPartitionBytes=1g`,
    15 min). Screenshots of the SQL page reviewed.
  - Docs: ROADMAP, SCENARIOS, README, ARCHITECTURE, EVENT_LOG_FORMAT (§5.4 "Partitioned scans"), CLAUDE.md layout
    (`reference/local/`), ADR-046–048.
  - `uv run pytest`: 321 passed (~12 min, integration included); ruff clean; `sparksim up` + `scripts/stack_check.py`
    pass for Scenarios 06 and 00. Scenario 00's event log is byte-identical to `main` apart from the Project explain fix.
- **Next:** 07 (exploding join: duplicate keys on the dimension side, `unique_right=False`; join output rows ≫ input).
- **Gotchas:**
  - Check the backlog's "cause" against real Spark before building it: 06's "cast of the partition column" prunes
    fine in 3.5.9. `reference/local/partition_pruning.py` runs in ~1 min with PySpark's local mode: `source
    scripts/env.sh; unset JAVA_TOOL_OPTIONS`, and give it an **absolute** output path (a relative `file://` URI
    fails with "Wrong FS").
  - The History Server's "Details" is the *final* AQE plan: its operator numbers differ from the initial plan's
    (the events scan is `(1)`, the Project with the derived `dt` `(4)`); `SQLExecutionStart` has the initial one.
  - Scenario 06's incident log is 205 MB (42,538 tasks) and generates in ~45 s; the HS replays it in seconds with
    its default 1 GiB heap. Scenario 04 (120k tasks) will be ~3x that.
  - The harness required branch `claude/magical-lovelace-xj08fj`.
- **Still open:** catalog tables (`spark.table`, `PrunedInMemoryFileIndex`, metastore partition pruning),
  partition discovery's listing job above 32 directories, dynamic partition pruning, Parquet row-group skipping by
  statistics or dictionaries (refused), the partition order of a root's listing (sorted, not Spark's HashMap order).

## 2026-11-20 — Phase 10: Scenario 07 (exploding join), joins over duplicate keys

- **Done:**
  - PR #15 (Scenario 06) merged; this session did Scenario 07, next in the roadmap's order.
  - Checked on real Spark 3.5.9 first (ADR-049), with a local PySpark run over tiny tables with the production schemas:
    `reference/local/exploding_join.py` and its output `exploding_join.txt`. Over the customer snapshot rewritten as
    an SCD2 history the enrichment's plan is the same apart from ids; the SMJ's `number of output rows` is
    Σ events × versions; its buffer never spills (in-memory threshold 2,147,483,632 rows: a 200,000-row key showed
    `spill size` 0); an extra output row costs 42–47 ns locally (join + Project + noop); the `is_current` fix's
    PushedFilters order is the one our planner already produces.
  - Simulator (ADR-049): `KeySpace.rows_per_key` / `rows_per_match` (`unique` by default), fault `duplicate_keys`
    (rows × files of the same size, appended columns in `InputDataset.added_columns`, `Table.with_columns`),
    `DataFrame.join(right_key_space=)` (replaces the unused `unique_right` flag), the dimension's shuffle partitions
    (`dimension_row_shares`), the SMJ's `fanout` per reduce partition (`fanout_weights`) and
    `SMJ_EXTRA_OUTPUT_NS_PER_ROW` = 20 ns; a broadcast join over duplicates is refused. The workload declares the
    customers' key (`CUSTOMER_DIM`) and a `customers_current` param (the fix). Scenario 00's event log is
    byte-identical.
  - Scenario 07 (ADR-050): CRM-2231 turns `customers_snapshot` into an SCD2 history on 2026-11-06 (2.6 rows per
    customer, 6.2 per event). Last good 2026-11-06 (app 48748, 5.6 min), incident 2026-11-07 (app 48925, 15 min):
    the same plan, the SMJ outputs 25.1 B rows from 4.1 B events, the write's sort spills 1.6 TiB, 809 GiB written,
    the aggregates read 6x and output the same groups. Ticket (HDFS quota + BI's 6.2x revenue; the channel: Black
    Friday traffic, more memory / partitions, broadcast or salting, compression), 8 hints, solution with 15
    evidence values (`scripts/evidence.py` S07, `tests/test_scenario07_hs.py`), data repair, prevention, interview
    answer. `tests/test_scenario07.py` (19 tests): the cause, the fault's checks, plans vs the real capture, the model,
    the symptoms, the fix (5.5 min, one row per event) and a non-fix (`shuffle.partitions=9600`: no spill, still
    25.1 B rows, 10 min). Screenshot of the SQL page reviewed.
  - Docs: ROADMAP, SCENARIOS, README, ARCHITECTURE, ADR-049–050.
  - `uv run pytest`: 342 passed (~12 min, integration included); ruff clean; `sparksim up 07-exploding-join` +
    `scripts/stack_check.py --scenario 07-exploding-join` pass. The first full run caught a helper of Scenario 07 in
    `scripts/evidence.py` that shadowed Scenario 05's `_join_inputs` (now `_s07_*`, and a test that helper names are
    unique).
- **Next:** 04 (small files / tiny tasks: an input of ~120k small files; check the event log size and the HS heap).
- **Gotchas:**
  - In the local check, a join on a literal key on both sides (`F.lit(7)`) is constant-folded into a nested loop
    join: use an expression (`F.col("id") % 1 + 7`) to get a real sort-merge join.
  - The History Server's REST API needs the attempt id for YARN apps (`/applications/<app>/1/jobs`): a probe without
    it gets an HTML 404 page, not JSON.
  - The plan text can't show a table's grain: the incident's Details are identical to the last good run's. The
    evidence for duplicates is in the row counts (SMJ output vs its inputs, the customers scan's rows).
  - Changing `spark.sql.shuffle.partitions` changes the fan-out weights' partitioning, so the join's total output
    moves by ~1e-5: compare such variants approximately.
  - The harness required branch `claude/scenario-6-status-m8c8sy`.
- **Still open:** the write's sort gets the whole task memory while the join's input sorts still hold theirs (real
  Spark would spill the input sorters' unread records first, ADR-028); an SMJ buffer big enough to cause GC
  pressure or OOM (a key with millions of rows on both sides); many-to-many joins of two fact tables; broadcast and
  outer joins over duplicates; an as-of (range-conditioned) join on the history.

## 2026-12-05 — Phase 10: Scenario 04 (small files), datasets written by a streaming sink

- **Done:**
  - PR #16 (Scenario 07) merged; this session did Scenario 04, next in the roadmap's order.
  - Checked on real Spark 3.5.9 first (ADR-051), with a local PySpark run over synthetic rows with the events'
    production schema: `reference/local/small_files.py` and its output `small_files.txt`. A
    `dropDuplicatesWithinWatermark` stream into a Parquet sink writes 200 files per micro-batch named
    `part-<partition>-<uuid>.c000` (a uuid per file); a batch writer puts its job's uuid in every name. The sink's
    `_spark_metadata` is at the table root (`MetadataLogFileIndex`); the `dt=` directory with basePath is listed
    (`InMemoryFileIndex`). Small files encode some columns in up to 3.7x the bytes (a dictionary per file), with
    6,168 B footers. A DataFrame scan packs small files by size + open cost (44–45 files per task), and the scan's
    `metadata time` is not the listing. `.coalesce(8)` after the dedup writes 8 files per batch and keeps 200 state
    partitions.
  - Simulator (ADR-051): fault `small_files` (`StreamingLayout`, `Hdfs.create_streaming_dataset`: micro-batches
    following the workload's `HOURLY_TRAFFIC`, a footer per file, sink names), `Table.with_column_bytes`,
    `InputDataset.table` / `hourly_traffic` / `stream`, footer reads per file (`cost.model.footer_read`), `metadata
    time` = the index's lookup (`FILE_INDEX_LIST_FILES_MS*`), `-c000` for unpartitioned tables, `MAX_DIRECTORY_ITEMS`,
    `slots` on the file model. Other scenarios: only the scans' `metadata time` and the batch files' names change in
    their logs (Scenario 00 and 06 regenerated and compared); no evidence, hint or test quotes either.
  - Scenario 04 (ADR-052): INGEST-812 replaces the hourly batch writing `web.db/events` with a 20 s streaming
    query on 2026-11-24: 864,000 files of ~1.6 MiB for the day. Last good 2026-11-24 (app 51981, 5.5 min), incident
    2026-11-25 (app 52162, 7.0 min): a 51.8 s listing before query 0 (82 s of the run in no job), 18,908 scan tasks
    of ~46 files instead of 5,203, `scan time` 3.77 → 5.32 h, 290 → 333 file bytes per row, 18,908 shuffle blocks
    per reduce task. Ticket (hdfs-ops: 1.73 M NameNode objects and the audit log blaming the reader; the channel:
    Black Friday, `maxPartitionBytes`, `openCostInBytes`, `parallelPartitionDiscovery.threshold`), 8 hints, solution
    with 13 evidence values (`scripts/evidence.py` S04, `tests/test_scenario04_hs.py`; E13 identifies the writer
    from the file names), the producer's fix and its trade-offs, compaction under a sink, the directory limit,
    prevention, interview answer. `tests/test_scenario04.py` (18 tests): the cause, the fault's checks, the
    directory limit, the local reference, the layout, footers, the listing gap, bin packing, the runtime, the
    fixes (a compacted day, `.coalesce(8)`: 5.6 min) and non-fixes (`maxPartitionBytes=1g`: 7.2 min,
    `openCostInBytes=1m`: 7.0 min).
  - The per-file read cost is low (ADR-053): ref07's 600 tiny files cost ~40 ms each in `scan time`, the model
    ~6.5 ms. The user decided to keep it (the other scenarios' timings stay put) and re-calibrate in a session of
    its own; 04's slowdown is a lower bound.
  - Stack: `sparksim up 04-small-files` + `scripts/stack_check.py --scenario 04-small-files` pass; screenshots of
    the Jobs, stage 2 and SQL pages reviewed. The incident's log is 142 MB (23,158 tasks); the History Server
    (default 1 GiB heap) replays it at ~560 MB RSS.
  - Docs: ROADMAP, SCENARIOS, README, ARCHITECTURE, CLAUDE.md (layout line), ADR-051–053.
- **Next:** 15 (skewed / small-file output: `repartition(col)` in the DataFrame DSL, skewed write tasks, output file
  counts). The per-file cost re-calibration (ADR-053) is in the roadmap as its own item.
- **Gotchas:**
  - Scenario 04's incident simulates in ~32 s with 3.4 GB of RSS (864,000 `HdfsFile`s); `tests/test_scenario04.py`
    runs six incident-sized simulations (~2 min).
  - With 864,000 noisy files, bounds on per-file values need ±5σ (the footer test first failed at ±3 %), and the
    files' row total differs from the layout's by ~16 ppm (per-file rounding).
  - PySpark's `StreamingQuery._jsq` is a wrapper: `q._jsq.explainInternal(False)` gives the plan text
    (`lastExecution()` isn't on the wrapper). Section 5 of the local check must run before `spark.stop()`.
  - The stage page's Summary Metrics have no shuffle-blocks row: blocks per reduce task come from the SQL
    `Exchange`'s `remote blocks read` + `local blocks read`.
  - The harness required branch `claude/friendly-bohr-ejh94q`.
- **Still open:** the per-file cost (ADR-053); the sink's `_spark_metadata` and readers of a table root through it;
  one task per file (the RDD API, Hive SerDe tables) is not modelled.

## 2026-12-05 (later) — Phase 10: Scenario 15 (skewed / small-file output), repartition and partitioned writes

- **Done:**
  - PR #17 (Scenario 04) merged; this session went on with Scenario 15, next in the roadmap's order.
  - Fixed first: written files' counter. A partitioned write names `part-…-<uuid>.c000`, an unpartitioned one
    `-c000` (the real YARN logs and the new local check agree); Scenario 04 had renamed everything `-c000`. The app's
    writes and the events table are `.c000` again, the customers and page catalog `-c000`; Scenario 04's E13, its
    solution and hint 7 and ADR-051 are corrected (commit "Fix written file names").
  - Checked on real Spark 3.5.9 first (ADR-054): `reference/local/skewed_output.py` and its output: the same rows
    written seven ways (`partitionBy` with and without `repartition`, `maxRecordsPerFile`, `repartition(n, ...)`,
    `REBALANCE`, a salt), plans, tasks, files, write metrics, per-file cost, and the read back (a listing job above
    32 partition directories). `--report-only` re-reads a run's event log without the ~6-minute writes.
  - Simulator (ADR-054): `DataFrame.repartition`, shuffle origins and AQE's supported ones, dynamic partition writes
    (`WriteSink.partition_dirs`, files per directory from the shuffle's placed keys or a sample, maxRecordsPerFile),
    per-file write cost and bytes, files / dynamic parts / job commit, Parquet writer lines per file, multi-column
    partition values, `__partition_columns` without spaces. The workload: 25 shop countries (`COUNTRIES`),
    `ENRICHED_BY_COUNTRY`, params `write_layout` and `salts`. Scenarios 00 and 03 regenerate byte-identical.
  - Scenario 15 (ADR-055): release 2.6's `repartition("dt", "country")` + `partitionBy("dt", "country")`. Last good
    2026-12-01 (app 53240, 5.4 min), incident 2026-12-02 (app 53419, 1.5 h): 25 write tasks, Germany's 935 M rows
    in 80 minutes with 102 GiB spilled, 25 files, query 2's partial aggregation 61 M → 3.78 B rows. Ticket (Airflow
    SLA + BI; the channel: Cyber Monday, memory, partitions, maxRecordsPerFile, drop the repartition), 8 hints,
    solution with 14 evidence values (`scripts/evidence.py` S15, `tests/test_scenario15_hs.py`), the fixes and the
    review / CI checks, interview answer. `tests/test_scenario15.py` (16 tests): the cause, the param's checks, the
    local reference, the plan, `REPARTITION_BY_NUM` not coalesced, reader partition values, one task per country,
    the files, the runtime, the lost clustering, the salted fix (10.6 min, 796 files) and four non-fixes.
  - Docs: ROADMAP, SCENARIOS, README, ARCHITECTURE, CLAUDE.md (layout line), ADR-054–055.
  - `uv run pytest`: 378 passed (~16 min, integration included); ruff clean; `sparksim up 15-skewed-output` +
    `scripts/stack_check.py --scenario 15-skewed-output` pass; the stage 9 and SQL screenshots reviewed.
- **Next:** 13 (missing cache / recomputation: a workload reusing a DataFrame, cache / persist, the Storage tab;
  ref04 has it for real). The per-file cost re-calibration (ADR-053) stays on the roadmap.
- **Gotchas:**
  - PySpark's `DataFrame.hint("rebalance", "dt", "country")` fails ("REBALANCE Hint parameter should include
    columns") and `hint("rebalance", F.col(...))` is refused by PySpark: use SQL's `/*+ REBALANCE(dt, country) */`.
  - When every non-empty reducer is bigger than AQE's target, the specs are single reducers: the `AQEShuffleRead`
    prints no `coalesced` argument and has no "number of coalesced partitions" metric, though it dropped 2,375
    empty partitions (Spark's `isCoalescedSpec` needs a range of more than one reducer).
  - A day partitioned into > 32 directories makes every reader list them in a Spark job; the scenario keeps 25 so
    the simulator needn't emit that job (ADR-054).
  - Writing by country loses the clustering by `customer_id` that the join's shuffle gave the files: query 2's
    partial aggregation stops reducing. It follows from `HdfsFile.clustered_on`; it wasn't planned, and it's real.
  - The harness required branch `claude/friendly-bohr-ejh94q`.
- **Still open:** AQE's skew splits (the `REBALANCE` fix; Scenario 01's skew join), the parallel listing job,
  per-file encoding inflation of tiny output files, `sortWithinPartitions`.

## 2026-12-05 (evening) — Phase 10: Scenario 13 (missing cache / recomputation), cached DataFrames

- **Done:**
  - PR #18 (Scenario 15) merged; the branch was synced with main, and this session went on with Scenario 13, next
    in the roadmap's order.
  - Checked on real Spark 3.5.9 first (ADR-056): ref04's event log (cache/persist over a scan), then a local run that
    reuses the enrichment for four actions without cache, with `cache()`, with `persist(...)`, and measures what a
    cache costs (`reference/local/cache_reuse.py` + `.txt`). No reuse across actions without cache; the activity
    aggregate needs no exchange over the join; a cold cache's inner AQE jobs + `SQLAdaptiveSQLMetricUpdates` (45 /
    34 / 11 metrics) + the build job; `TableCacheQueryStage` / `InMemoryTableScan` / `InMemoryRelation`; no
    final-stage coalescing in a cached plan (`CacheManager` turns `applyFinalStageShuffleOptimizations` off:
    bytecode); the cached RDD's name, level and call site; `UnpersistRDD`; the executors' block lines; 4,633 ns per
    row to build, 198 ns to read back.
  - Simulator (ADR-057): `DataFrame.cache()`, `CachedRelation`, the build inside the first action's execution,
    `CacheSink` / `CacheSource`, executor-level locality in the TaskScheduler (`PROCESS_LOCAL`), storage memory
    against execution memory and in the executor metrics, the storage-region guard (eviction / disk not modelled),
    `unpersist`, dynamic allocation keeping executors with cached blocks, `MemoryStore` / `BlockManager` lines in
    the executors' logs, calibration `CACHE_*` [ref]/[spark]/[norm]. Workload params `aggregates_from` (`table`,
    `dataframe`, `dataframe_cached`) and `funnel_by_campaign`. All 11 existing scenarios regenerate byte-identical
    (event logs and container logs; only the manifest's fingerprints change).
  - Scenario 13 (ADR-058): release 2.7 groups the `enriched` DataFrame instead of reading `events_enriched` back,
    plus BI-3150's campaign column. Last good 2026-12-04 (app 53781, 5.6 min), incident 2026-12-05 (app 53958,
    11.2 min): three scans of the raw events, both joins three times, task time 12.5 → 26.6 h, 2,400 / 1,200 small
    files. Ticket (Airflow SLA, BI, FinOps; the channel: revert the campaign column, Friday traffic, `.cache()`,
    "skipped stages mean reuse"), 8 hints, solution with 15 evidence values (`scripts/evidence.py` S13,
    `tests/test_scenario13_hs.py`), both fixes compared, interview answer. `tests/test_scenario13.py` (14 tests):
    the cause, the params' checks, the local reference, every action recomputing, the durations, no cache, the
    activity's missing exchange, the read-back fix (5.9 min), the campaign red herring (9.2 min without it), the
    cache on 24g (8.4 min, build 2.4 min, PROCESS_LOCAL reads, `UnpersistRDD`), the cached plan's tree equal to
    real Spark's line for line, and the 16g refusal.
  - Docs: ROADMAP, SCENARIOS, README, ARCHITECTURE, CLAUDE.md (layout line), ADR-056–058.
  - `uv run pytest`: 393 passed (19.5 min, integration included); `uv run ruff check .` clean.
- **Next:** 10 (Python UDF bottleneck: `BatchEvalPython` / `ArrowEvalPython` plan nodes, Python worker cost and
  logs; ref06 has them for real). Two re-baseline items wait for a session of their own, with ADR-053's per-file
  cost: shuffle blocks as a function of the data (ADR-058) and the explain after a replan (below).
- **Gotchas:**
  - A shuffle's reduce-partition split is drawn per map task: the same exchange run twice on the same data spreads
    its rows a little differently, so the incident's three sort-merge joins report 4,075,048,651 / …677 / …654
    rows. Real Spark would print one number. Scans and broadcast joins are exact (data-determined); the evidence
    quotes only those, and the solution names the limit.
  - Found, pre-existing, deferred: after an AQE replan real Spark's Initial Plan reuses the current plan's operator
    ids for every scan (ref01's query 0: `Scan parquet (1)`, `(4)`, `(13)` in both). The simulator reuses the page
    catalog's and the customers' but gives the initial plan's events scan a new id (`Scan parquet (27)` in
    Scenario 13's query 0). Fixing it changes every scenario's plan text.
  - The Executors tab's "Storage Memory" max (9.4 GiB on a 16g executor) is the whole unified region. Only the
    storage half (4.7 GiB) is safe from eviction. The simulator's guard uses the half, so Scenario 13's cache
    (214.9 GiB) needs 24g executors.
  - A cache read reports the whole block as input bytes (and one record per 10,000-row batch), whatever columns it
    decodes: the cache variant's three read stages each show 214.9 GiB.
  - `reference/local/cache_reuse.txt` prints a plan's tree and its operator blocks without a blank line between
    them; split at the first `(n) ` line to compare trees.
  - The Executors tab formats bytes with utils.js (`1 TiB`), the Scala pages with `Utils.bytesToString`
    (`1030.0 GiB`): evidence uses `fmt_bytes_js` for the Executors tab's totals.
  - The harness required branch `claude/amazing-davinci-evnuc5`.
- **Still open:** eviction and disk blocks (`MEMORY_AND_DISK` beyond the storage region), other storage levels,
  `localCheckpoint`, the ContextCleaner's second `UnpersistRDD`, the two re-baselines above.

## 2026-12-05 (night) — Phase 10: Scenario 10 (Python UDF bottleneck), Python UDFs in SQL

- **Done:**
  - PR #19 (Scenario 13) merged. This session went on with Scenario 10, next in the roadmap's order.
  - Checked on real Spark 3.5.9 first (ADR-059): ref06's Python plan nodes and `Times:` lines, then a local run of
    the enrichment's scan stage with the campaign column computed 12 ways (`reference/local/python_udf.py` +
    `.txt`): the native regexp, the release's row UDF, both Arrow confs, `useArrow`, a struct UDF, pandas UDFs, the
    native `parse_url` fix, trivial UDFs. Covered:
    - the plan: Projects below and above the node, deduplicated arguments, literals sent per row, `pythonUDF<i>`;
    - the codegen split and its durations (the writer's time, twice);
    - the eager metrics, and every byte of data sent and returned;
    - cost per row, and CPU time staying flat;
    - which conf changes a UDF's eval type (`pythonUDF.arrow.enabled`, read at `F.udf` time) and which doesn't
      (`arrow.pyspark.enabled`);
    - worker boot / init / reuse, and Arrow's allocator lines;
    - the native fix's plan (`ParseUrl` is a `CodegenFallback`) and its values (20,000 URLs agree).
  - Simulator (ADR-060):
    - `PythonUDF` expressions, and `EvalPython` (`BatchEvalPython` / `ArrowEvalPython`) planned as
      `ExtractPythonUDFs` does; codegen-fallback Projects;
    - the `python` op's `PythonCost` (bytes each way, worker wall time, GC, the task thread's row rebuild);
    - worker boot / init / reuse per executor core;
    - the node's SQL metrics and the codegen durations around it, and its RDD scopes;
    - `Times:` and Arrow allocator lines in the executor logs;
    - calibration `PY_*` / `ARROW_*` / `PARSE_URL_DECODE_NS` / `UTM_PARAM_PY_NS` [ref]/[spark];
    - workload param `utm_columns` (`campaign`, `python`, `python_arrow`, `pandas`, `native`).

    All existing scenarios regenerate byte-identical (event logs and container logs; only the manifest's
    fingerprints change).
  - Scenario 10 (ADR-061): release 2.8 (BI-3188) computes five UTM columns with `utm_param(page_url, F.lit(...))`.
    - Last good 2026-12-08 (app 54493, 5.9 min); incident 2026-12-09 (app 54671, 16.3 min).
    - 4.13 B rows through a `BatchEvalPython`: 897 GiB sent, 233 B per row.
    - Stage 2: run time 9.4 → 36.5 h, CPU time 7.1 → 6.9 h.
    - Ticket: the Airflow SLA, BI, and the job-metrics dashboard's flat CPU. The channel suggests HDFS, a port to
      Scala, Arrow, a pandas UDF and 80 executors.
    - 8 hints, and a solution with 14 evidence values (`scripts/evidence.py` S10, `tests/test_scenario10_hs.py`),
      the fix and the non-fixes verified, and an interview answer.
    - `tests/test_scenario10.py` (17 tests): the cause, the params' checks, the local reference (calibration
      included), the plan against real Spark's line for line, the durations, CPU flat, every row through Python,
      the workers, the codegen durations, the native fix (9.0 min, CPU 14.7 h, its plan against real G), Arrow
      conf no change, Arrow / pandas slower (19.7 / 19.1 min), 80 executors (8.8 min, ~47 vcore-hours).
  - Fixed in the local reference report: its "plans C and D equal B" check printed False because the JVM's
    object hashes weren't stripped. With them stripped, the plans are identical. `--check` re-runs the value check
    alone, and the report now prints it.
  - Docs: ROADMAP, SCENARIOS, README, ARCHITECTURE, CLAUDE.md (layout line), ADR-059–061.
  - `uv run pytest`: 411 passed (22 min, integration included); `uv run ruff check .` clean.
- **Next:** 11 (Driver bottleneck: driver-side time between jobs, `collect` / `toPandas` result sizes; ref07 has it
  for real). Three re-baseline items wait for a calibration session of their own:
  - ADR-053's per-file cost;
  - ADR-058's shuffle blocks as a function of the data;
  - ADR-061's [norm] vs [ref] gap.

  The explain-after-replan item is still open too.
- **Gotchas:**
  - The stage page doesn't show Executor CPU Time (stagepage.js has no CPU column). Only the REST API has
    `executorCpuTime` (ns) and `executorRunTime` (ms), so the ticket quotes a dashboard built on the REST API, and
    the evidence uses REST too.
  - The codegen stage under a Python node reports about twice the tasks' time (real Spark: 109.8 s for 61.7 s of
    tasks). Don't read it as scan time.
  - The calibration's per-row numbers in `python_udf.txt` are per *input* row (4 M). The node's costs apply per
    row through it (3,720,382 after the bot filter). `PARSE_URL_DECODE_NS` (1,585) is per row through the Project.
    The CPU per byte (1.6) is a fit across H1/H2/H3/B, whose rounds scatter by about 100 ns per row.
  - [norm] JVM costs are ~4.2x the local box, while Python's [ref] costs are unscaled (ADR-061). S10 understates
    Python's share; the fix is deferred because it re-baselines.
  - `url_decode` throws on a malformed `%` escape on 3.5; the solution says to check before shipping the fix.
  - BatchEvalPython's metric ids are lower than the other metrics *of its stage* only. Earlier query stages'
    metrics (the broadcast's) were allocated before it.
  - The harness required branch `claude/amazing-davinci-evnuc5`.
- **Still open:** Python nodes in a join's build side, workers' memory (`spark.executor.pyspark.memory` /
  overhead), `spark.python.worker.reuse=false`, struct-returning UDFs, MapInPandas / grouped pandas UDFs, the
  re-baselines above.

## 2026-12-06 — Phase 10: Scenario 11 (driver bottleneck), driver-side work

- **Done:**
  - PR #20 (Scenario 10) merged; the branch started from main at its merge. This session did Scenario 11, next in
    the roadmap's order.
  - ref07 first: its call sites (`collect` / `toPandas at <container dir>/ref07_driver_bound.py:<line>`), three
    `TaskGettingResult` events and the gaps of its `time.sleep` loop. Not enough: Arrow on, too few rows for a cost
    per row, no `createDataFrame`. So a local run (ADR-062): `reference/local/driver_bottleneck.py` and its output
    `driver_bottleneck.txt`, local[4], 2 M customers, variants:
    - R, the release with Arrow off;
    - A, with Arrow on;
    - N, the score as Spark expressions;
    - X, `mapInPandas`;
    - M, toPandas past `maxResultSize=16m`.

    It shows the non-adaptive plans, `collectToPython`'s job and call site, `createDataFrame`'s RDDs, indirect
    results and their log lines, the large-task WARN, the cost per row of each Python step, and N's identical
    scores.
  - Simulator (ADR-063):
    - static executions (no AQE without an exchange);
    - `to_pandas` / `create_dataframe` in the DSL;
    - collect results sized by rows, indirect above 1 MiB through 4 getter threads (the core freed at the
      StatusUpdate, `TaskGettingResult`);
    - `spark.driver.maxResultSize` (from conf; refused past it);
    - the Python driver's time between queries (`AppRun.driver_work`);
    - tasks that carry pickled rows (serialized one after another at launch, deserialized, a Python worker each);
    - `toPandas` call sites;
    - executor and driver log lines (MemoryStore / BlockManagerInfo taskresult, TransportClientFactory, the WARN,
      `PythonRunner: Times:`);
    - calibration's "results to the driver, driver-side work" section [ref]/[norm]/[spark];
    - workload param `crm_scores` (`none`, `pandas`, `native`).

    All 13 existing scenarios regenerate byte-identical: 2,691 event-log and container-log files, checked
    against a build of main.
  - Scenario 11 (ADR-064): release 2.9 (CRM-2290) scores every buyer in pandas on the driver.
    - Last good 2026-12-11 (app 55036, 9.0 min); incident 2026-12-12 (app 55217, 15.8 min).
    - 6,705,593 rows, 217.8 MiB of results (165 of 166 indirect); a 6.7-min gap between job 8 (toPandas, 1 s) and
      job 9 (2 s); 6 min 43 s without a driver log line; executors' task time 21.2 → 21.3 h.
    - Ticket: the Airflow SLA, CRM's thanks, the dashboard's flat task time. The channel: "only a 1-s and a 2-s
      job", "YARN was slow", a 16g driver, 80 executors, Arrow, and "Black Friday?".
    - 8 hints, and a solution with 16 evidence values (`scripts/evidence.py` S11, `tests/test_scenario11_hs.py`),
      the fix and the non-fixes, and an interview answer.
    - `tests/test_scenario11.py` (14 tests): the cause, the params, the local reference against the calibration,
      the plans, RDDs and call sites against real Spark's, the gap and what fills it, indirect results and the
      getter pool, the tasks' rows, the container logs, the native fix (9.1 min), 80 executors / a 16g driver
      (the same gap), the maxResultSize refusal.
  - Docs: ROADMAP, SCENARIOS, README, ARCHITECTURE, CLAUDE.md (layout line), ADR-062–064.
  - `uv run pytest`: 426 passed (408 unit in 11 min + 18 integration in 10.5 min); `uv run ruff check .` clean.
- **Next:** 08 GC pressure (a GC model that reacts to heap occupancy). The re-baseline session still waits (ADR-053's
  per-file cost, ADR-058's shuffle blocks, ADR-061's [norm] vs [ref] gap, explain after a replan), now with this
  session's pre-existing finds: the schema-inference job of `spark.read.parquet`, the `PythonAccumulatorV2` driver
  line, and broadcast results above 1 MiB going indirect.
- **Gotchas:**
  - Spark's UI has no "driver busy" metric. Driver time is the app's duration minus the time some job ran
    (`scripts/evidence.py` `_s11_busy`), and silence in the driver's stderr.
  - The REST API's sub-paths of a YARN app need the attempt (`/applications/<id>/1/sql`); `hs_api.py` adds it.
  - A plan's first Details block starts after three newlines: split on `\n\n` leaves a leading `\n`.
  - The local log has no committer lines in YARN cluster mode either (log4j levels): don't add them to the driver.
  - `defaultParallelism` on YARN is the total executor cores (160): `createDataFrame`'s slice count.
  - The harness required branch `claude/awesome-cerf-rovw9g`.
- **Still open:** Arrow's toPandas / createDataFrame and `mapInPandas` (S11 quotes the local measurements), the
  maxResultSize abort as a failure path, the driver's memory (heap and the Python process), `collect()` of Rows.

## 2026-12-06 (evening) — Phase 10: Scenario 08 (GC pressure), G1 under heap pressure

- **Done:**
  - PR #21 (Scenario 11) merged; the branch started from main at its merge. This session did Scenario 08, next in
    the roadmap's order.
  - The YARN references first (ADR-065): ref02 / ref04 show a heap with room (GC 1–4 %, Minor GC only, no GC
    logging), and ref02's stage 3 has two tasks side by side on one executor with the same 246 ms of GC Time: a
    task's GC Time is the JVM's. Not enough for pressure, so a local-cluster run (`reference/local/gc_pressure.py`
    + `.txt`, separate executor JVMs, JDK 17, `-Xlog:gc*`):
    - A, the enrichment with a cached `enriched` on four heap / fraction variants: GC 2–4 %;
    - B, a heap occupancy sweep: 1–3 % up to 1,100 MiB cached, then the cliff (to-space exhausted, full GCs,
      22–29 %);
    - C, a memoizing Java UDF (`reference/local/memo_udf/MemoGeo.java`, a static per-IP map): 299 bytes and 10
      objects per entry, 234 ms of full GC per million entries; nothing at 5.0 M entries, 25–36 % GC at 5.5 M
      (paired 1.5–1.8 s full GCs every 8–10 s).
  - Simulator (ADR-066):
    - `model/g1.py`: the old generation (base, cache, execution pages as humongous regions, user code's retained
      heap) → eden, young factor, full-GC share and pause; part C reproduced (`tests/test_gc_model.py`);
    - `model/memo.py` + `Func(cache=StaticCache(...))`: a UDF's static map per JVM, entries from the rows its
      tasks passed (`AppRun.memo_log`, `retained_heap`), work per row falling with the hit rate;
    - the heap caps execution memory: tasks get what fits in whole pages, spill, and log `TaskMemoryManager:
      Failed to allocate a page`;
    - `spark.memory.fraction` / `storageFraction` from the conf; executor metrics with the retained heap and
      MajorGC*; `yarnlogs/gclog.py`: with `-verbose:gc` an executor's stdout is its G1 log;
    - calibration's "G1 under heap pressure" section ([ref]/[norm]/[spark]);
    - workload param `geo_cache` (`none`, `unbounded` = dp-udfs 2.4.0); `geo_reader="per_executor"` now ships
      dp-udfs 2.3.2 (S03's fixed UDF has its own release; S03's incident and its tests are unchanged).

    All 14 existing scenarios regenerate byte-identical: 27 event logs and 2,830 container-log files, checked
    against a build of main (only the manifest's fingerprints differ).
  - Scenario 08 (ADR-067): dp-udfs 2.4.0 (PLAT-2207) adds an unbounded static lookup cache to S03's fixed geo UDF.
    - Last good 2026-11-18 (app 50906, 7.2 min); incident 2026-11-19 (app 51087, 10 min).
    - ~50 M entries, 13.4–14.1 GiB per 16 GiB heap; all 40 executors red (12.9–29.3 %); the join stage 45 s →
      4.5 min, GC 37 %, 1282.4 GiB spilled at a *lower* peak execution memory; peak heap 16 GiB, 0 B cached; the
      executors' G1 logs: paired 4.6–11.5 s full GCs leaving 15.9–16.4 of 16 GiB; the scan got faster.
    - Ticket: the SLA alert, the BI team, a channel suggesting 24 GB executors, G1 tuning, `memory.fraction=0.4`;
      Black Friday next week.
    - 8 hints, and a solution with 14 evidence values (`scripts/evidence.py` S08, `tests/test_scenario08_hs.py`),
      the fix, stopgaps and non-fixes, and an interview answer.
    - `tests/test_scenario08.py` (7 tests): the cause, the healthy last good run, the map filling every heap, the
      incident's symptoms, the logs, the fix (2.3.2: 7.1 min) and stopgaps (24g 6.6, 80 executors 4.0, 6,000
      partitions 7.2 min), the non-fixes (fraction 0.4: 10.4, 2 cores: 12.4, a 20g heap red on a 1.5x day,
      6,000 partitions out of heap on a 1.3x day).
  - Docs: ROADMAP, SCENARIOS, README, ARCHITECTURE, CLAUDE.md (layout), ADR-065–067.
  - `uv run pytest`: 439 passed (420 unit in 16 min + 19 integration in 15 min); `uv run ruff check .` clean.
- **Next:** 14 YARN queue starvation (queue capacity and other tenants in the RM model, a slow executor ramp-up).
  The re-baseline session still waits, now also with the executor metrics' MinorGC* (they sum the tasks' GC Time:
  each JVM pause once per running task) and `MappedPoolMemory` (0, though the geo UDF maps 2.0 GiB).
- **Gotchas:**
  - Spark's Executors tab shades Task Time red at GC > 10 % of *task time* (`totalGCTime / totalDuration`), and GC
    Time is JVM-wide: an executor in trouble is red as a whole.
  - The executors' log pages are HTML: `->` arrives as `-&gt;` (`html.unescape` before a regex).
  - The Executors tab's Total row counts the driver's row, whose Task Time is the application's duration (real
    ref02 too): sum `allexecutors` with the driver to match it.
  - The harness required branch `claude/awesome-pascal-mvzpww`.
  - A sharp cliff makes one executor look different: the one with the smallest map (the slowest host, fewest rows)
    stayed just under it. That is the model behaving, not a bug; the solution uses it as evidence.
  - Spark's `spark.memory.fraction` is a cap, not a reservation: the room user code needs is not what lowering it
    gives back unless the tasks were using the cap.
  - Variants that grow the day's events keep the distinct addresses fixed (`KeySpace` is the workload's): more
    rows repeat more addresses, so a 2x day only adds ~35 % to the map.
- **Still open:** a bounded cache (LRU) so S08's durable fix is simulated; OutOfMemoryError as a failure path;
  sweep B's humongous-pinned regime.
