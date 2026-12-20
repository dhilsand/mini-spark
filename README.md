![mini-spark — Apache Spark's core from scratch in Scala 3 & Netty](docs/assets/banner.png)

[![CI](https://github.com/dhilsand/mini-spark/actions/workflows/ci.yml/badge.svg)](https://github.com/dhilsand/mini-spark/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Scala](https://img.shields.io/badge/Scala-3.3.4-red.svg)](https://www.scala-lang.org/)

**Apache Spark's core from scratch in less than 2,500 lines of Scala 3 and Netty** — real multi-JVM driver & executors over TCP, lazy RDD lineage, DAG stage splitting (`ShuffleMapStage` → `ResultStage`), and disk-backed hash shuffles (`groupByKey`, `reduceByKey`, `join`, `distinct`).

Built to be read in an afternoon and run on a laptop. See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for all **4 Mermaid diagrams** (processes, core types, narrow action flow, and 2-stage shuffle flow) plus the **3-2-1 Kitchen Mental Model** for reasoning about RDDs, partitions, dependencies, and `SparkContext`.

## Prerequisites

- **Java 17+**
- **sbt** (uses `1.10.11` via `project/build.properties`)

## Quickstart

Four demo jobs, one cluster launcher (`./run.sh`). Each invocation builds a fat jar (unless `SKIP_BUILD=1` and the jar already exists) and spawns **1 driver + N executor JVMs** on localhost:

```bash
./run.sh numbers                                   # squares of 1..N, keep evens (default, 2 executors)
./run.sh grep                                      # log-grep over generated logs/sample.log (narrow)
./run.sh wordcount                                 # flatMap + reduceByKey over logs/sample.log (shuffle)
./run.sh bigshuffle                                # self-verifying 200k-row skewed reduceByKey + distinct (2 shuffles)
./run.sh numbers --executors 3 --n 1000 --slices 8 # custom cluster size & job args
```

Sample `RESULTS` blocks (printed to console and `logs/driver.log`):

```text
# numbers (n=100, default)
========================================
RESULTS
  numbers(1..100): count=50, take(5)=[4,16,36,64,100], sum=171700
========================================

# grep (8-line sample log, 3 ERROR lines)
========================================
RESULTS
  grep(ERROR): matching=3, lengths=[22,29,30]
========================================

# wordcount (8-line sample log)
========================================
RESULTS
  wordcount: totalWords=35, top5=[(info,4),(200,3),(error,3),(request,3),(/home,2)]
========================================

# bigshuffle (n=200000, default)
========================================
RESULTS
  bigshuffle(n=200000): total=200000, distinctKeys=4951, top3=[(hot-key,2000),(key1,40),(key10,40)] VERIFIED
========================================
```

Watch the two sides in parallel:

- **Driver** (`logs/driver.log`): `[DAG]` stage splitting & lineage, `[TRACKER]` `MapStatus` registration, `[SCHED]` serialized task sizes & `Assigning task N -> executor-M`, `[RPC]` sends.
- **Executors** (`logs/executor-*.log`): `[RPC] RECV LaunchTask`, `[TASK] Computing partition N` / shuffle writes, `[RPC] SEND TaskResult`.

### Run processes manually in separate terminals

```bash
sbt assembly
java -cp target/scala-3.3.4/mini-spark-assembly-0.1.0.jar minispark.executor.ExecutorApp --driver-host 127.0.0.1 --driver-port 7077 --executor-id executor-1 &
java -cp target/scala-3.3.4/mini-spark-assembly-0.1.0.jar minispark.executor.ExecutorApp --driver-host 127.0.0.1 --driver-port 7077 --executor-id executor-2 &
java -cp target/scala-3.3.4/mini-spark-assembly-0.1.0.jar minispark.driver.DriverApp --job wordcount --port 7077 --executors 2
```

### Local no-cluster playground

To experiment with RDD transformations and `compute()` directly in a single JVM without starting Netty or executors:

```bash
sbt "runMain minispark.scratch.Scratch"
```

## Guided reading order

If you have ~15 minutes, read in this order:

1. [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — process layout, type diagram, 3-2-1 kitchen mental model, and both sequence diagrams.
2. [RDD.scala](src/main/scala/minispark/core/RDD.scala) & [Dependency.scala](src/main/scala/minispark/core/Dependency.scala) — lazy lineage and the narrow-vs-wide seam.
3. [ShuffledRDDs.scala](src/main/scala/minispark/core/ShuffledRDDs.scala) & [PairOps.scala](src/main/scala/minispark/core/PairOps.scala) — `groupByKey`, `reduceByKey`, `join`, and `distinct`.
4. [DAGScheduler.scala](src/main/scala/minispark/sched/DAGScheduler.scala) & [Task.scala](src/main/scala/minispark/sched/Task.scala) — stage splitting and the task-envelope vs bytecode plane.
5. [ShuffleStore.scala](src/main/scala/minispark/shuffle/ShuffleStore.scala) & [MapOutputTracker.scala](src/main/scala/minispark/sched/MapOutputTracker.scala) — map-output files and driver bookkeeping.
6. [Protocol.scala](src/main/scala/minispark/rpc/Protocol.scala) & [TaskRunner.scala](src/main/scala/minispark/executor/TaskRunner.scala) — zero-import wire contract and executor-side task execution.

## Where to look (mirrors real Spark)

| Real Spark | mini-spark |
|---|---|
| `RDD`, `Partition`, `Dependency`, `NarrowDependency`, `ShuffleDependency`, `GroupedRDD`, `JoinedRDD`, `HashPartitioner`, `PairOps` | `src/main/scala/minispark/core/` |
| `SparkContext.parallelize` / `textFile`, `runJob` | `src/main/scala/minispark/core/SparkContext.scala` |
| `DAGScheduler` (`ShuffleMapStage`, `ResultStage`) | `src/main/scala/minispark/sched/DAGScheduler.scala` |
| `MapOutputTracker` | `src/main/scala/minispark/sched/MapOutputTracker.scala` |
| `TaskScheduler`, `ShuffleMapTask`, `ResultTask` | `src/main/scala/minispark/sched/TaskScheduler.scala`, `src/main/scala/minispark/sched/Task.scala` |
| Shuffle block files (`MapStatus`, `ShuffleBlockId`) | `src/main/scala/minispark/shuffle/ShuffleStore.scala` |
| RPC protocol (`RegisterExecutor`, `ExecutorRegistered`, `LaunchTask`, `TaskResult`, `Heartbeat`) | `src/main/scala/minispark/rpc/` |
| `Executor`, `TaskRunner` | `src/main/scala/minispark/executor/ExecutorApp.scala`, `src/main/scala/minispark/executor/TaskRunner.scala` |
| Local no-cluster playground | `src/main/scala/minispark/scratch/Scratch.scala` |

## Running tests

```bash
sbt test
```

Runs `RddSuite` (narrow RDDs & lineage), `ShuffleSuite` (`groupByKey`, `reduceByKey`, `join`, `distinct`), and `ShuffleLargeSuite` (200k-row `reduceByKey` and 50k-row `join` through the `TaskRunner` serialization path).

## Simplifying assumptions (intentional)

1. **Shared local shuffle directory**: executors write and read shuffle blocks under `$tmp/mini-spark-shuffle` on localhost instead of fetching blocks over the network. Stage ordering and `MapOutputTracker` registration are still real.
2. **In-memory reduce grouping**: `GroupedRDD.compute` groups each reduce slice in a `LinkedHashMap` with no external sort or spill-to-disk.
3. **localhost & Java serialization**: Java `ObjectOutputStream` for task envelopes and closures; round-robin task scheduling.
4. **No fault tolerance**: a failed task fails the job loudly (clear log, non-zero exit code, no retry).
5. **Driver pre-slices `textFile` data**: real Spark has executors read HDFS/object-store splits directly.
6. **`take(n)` collects then slices**: real Spark scans partitions incrementally.

## Learning exercises

1. Replace `ShuffleStore.readReduceSlice` with a real **Netty block-fetch RPC** that looks up owning executor locations in `MapOutputTracker`.
2. Add **map-side combiners** (pre-aggregation before writing shuffle files) for `reduceByKey`. How much shuffle byte volume does it save on `bigshuffle`?
3. Add `coalesce()` to merge partitions without a shuffle. Which `Dependency` fits?
4. Kill an executor mid-job (`kill <pid>`). What does the driver log? Design task retries — what state must `TaskScheduler` and `MapOutputTracker` keep?
5. Log `payloadSize` per action and experiment with closing over large collections. Which closures blow up, and why?

## Contributing

Contributions are welcome! See [CONTRIBUTING.md](CONTRIBUTING.md) for the project philosophy, development commands, and good first ideas.

## License

Licensed under the [MIT License](LICENSE).
