# Hints (open one at a time)

<details><summary>Hint 1: which stages changed?</summary>

Put the **Stages** tabs of the two runs side by side. Which completed stages took longer last night, and by how
much? Did any get *faster*? (The UI shows times in your browser's time zone; the ticket's are UTC.)
</details>

<details><summary>Hint 2: what the red means</summary>

Hover over the **Task Time (GC Time)** header on the **Executors** tab. Which executors are shaded, and what
share of their task time is GC, last night and the night before? Read the summary table at the top too: how much
of the job's task time was GC in each run?
</details>

<details><summary>Hint 3: the join stage's tasks</summary>

Open stage 5 (the join and write) in both runs. In **Summary Metrics** compare **Duration**, **GC Time**,
**Spill (Memory)** / **Spill (Disk)** and **Peak Execution Memory**. Did the tasks hold more execution memory
than the night before? Then why would they spill?
</details>

<details><summary>Hint 4: whose memory is it?</summary>

On the Executors tab, open **Show Additional Metrics** and turn on **Peak JVM Memory OnHeap / OffHeap**. Compare
it with the heap you gave the executors (`spark.executor.memory`) and with **Storage Memory**. Spark's memory
manager accounts for cached blocks and execution pages. If neither holds much, what else lives on an executor's
heap?
</details>

<details><summary>Hint 5: ask the JVM</summary>

The executors run with `-verbose:gc` (Environment tab, `spark.executor.extraJavaOptions`), so each executor's
`stdout` (Executors tab, Logs) is its G1 log. Open the executor with the highest GC share. How long are the
`Pause Full` lines, and how much heap does each one free? Then scroll to the top: what happens to the heap
*after* each young pause during the first minutes (the events scan)? Compare with the same executor's `stdout`
the night before.
</details>

<details><summary>Hint 6: what changed?</summary>

Compare the **Environment** tabs of the two runs (Spark Properties). Then search that executor's `stderr` for
`GeoIpCity` and for `TaskMemoryManager`, and compare the `GeoIpCity` line with the night before. Read the
ticket's change calendar again.
</details>

<details><summary>Hint 7: one executor did better</summary>

In stage 5, open **Aggregated Metrics by Executor** and sort by **Succeeded Tasks**. One executor ran far more
of the join's tasks than any other, and hardly spilled. In stage 2's table, how many rows did that executor
read compared with the others? What would that mean for something that remembers every address it has seen?
</details>

<details><summary>Hint 8: before you pick a fix</summary>

What does `spark.memory.fraction` limit: what Spark *reserves*, or what it is *allowed to ask for*? Did the join's
tasks get as much as that limit allowed? Can a GC flag make room when the live objects fill the heap? And how
big does a cache of every IP address get over a day of 4.4 billion events, and on Black Friday?
</details>
