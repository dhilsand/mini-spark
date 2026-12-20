# Architecture — visualizing mini-spark

Four diagrams cover ~95% of "how does this fit together":

1. **Processes** — the driver and executor JVMs, Netty RPC, and the shared local shuffle store (the deployment truth).
2. **Core types** — the RDD / Partition / Dependency / Partitioner relationships (the static truth).
3. **A narrow action's runtime (`count()`)** — single `ResultStage` across the wire (the simple dynamic truth).
4. **A wide/shuffle action's runtime (`reduceByKey().collect()`)** — two-stage `ShuffleMapStage` → `ResultStage` execution (the shuffle dynamic truth).

All four are Mermaid, so they render directly on GitHub.

## 1. Processes

```mermaid
flowchart LR
    subgraph Driver["Driver JVM"]
        DApp[DriverApp]
        SC[SparkContext]
        DAG[DAGScheduler]
        MOT[MapOutputTracker]
        TS[TaskScheduler]
        RPC[DriverRpcServer]
        DApp --> SC --> DAG --> TS --> RPC
        DAG --> MOT
    end
    subgraph Exec1["Executor-1 JVM"]
        EApp1[ExecutorApp]
        Cli1[ExecutorRpcClient]
        TR1[TaskRunner]
        EApp1 --> Cli1 --> TR1
    end
    subgraph Exec2["Executor-2 JVM"]
        EApp2[ExecutorApp]
        Cli2[ExecutorRpcClient]
        TR2[TaskRunner]
        EApp2 --> Cli2 --> TR2
    end
    Shuffle["ShuffleStore ($tmp/mini-spark-shuffle)"]
    Cli1 -- "RegisterExecutor / Heartbeat" --> RPC
    Cli2 -- "RegisterExecutor / Heartbeat" --> RPC
    RPC -- "ExecutorRegistered / LaunchTask" --> Cli1
    RPC -- "ExecutorRegistered / LaunchTask" --> Cli2
    Cli1 -- "TaskResult" --> RPC
    Cli2 -- "TaskResult" --> RPC
    TR1 <-->|"write map / read reduce"| Shuffle
    TR2 <-->|"write map / read reduce"| Shuffle
```

Read it as: intelligence lives left (driver plans & tracks map outputs), muscle lives right (executors compute & write/read shuffle blocks), and **five message types** cross the wire in `rpc/Protocol.scala`: `RegisterExecutor`, `ExecutorRegistered`, `LaunchTask`, `TaskResult`, and `Heartbeat`.

## 2. Core types

```mermaid
classDiagram
    class RDD {
        <<abstract>>
        +id : Int
        +partitions() Array~Partition~
        +dependencies() Seq~Dependency~
        +compute(Partition, TaskContext) Iterator
        +map(f) RDD
        +filter(f) RDD
        +collect() Array
        +count() Long
    }
    RDD <|-- ParallelCollectionRDD : leaf, owns slices
    RDD <|-- TextFileRDD : leaf, owns lines
    RDD <|-- MappedRDD : 1-to-1 view
    RDD <|-- FilteredRDD : 1-to-1 view
    RDD <|-- FlatMappedRDD : 1-to-1 view
    RDD <|-- MapPartitionsRDD : 1-to-1 view, general form
    RDD <|-- GroupedRDD : wide, pulls shuffle
    RDD <|-- JoinedRDD : narrow over 2 GroupedRDDs

    class Partition {
        <<trait>>
        +index : Int
    }
    Partition <|-- ParallelPartition
    Partition <|-- TextPartition
    Partition <|-- ShuffledPartition

    class Dependency {
        <<sealed trait>>
        +rdd : RDD
    }
    Dependency <|-- NarrowDependency : sealed, pipelineable
    Dependency <|-- ShuffleDependency : wide, cuts stage
    NarrowDependency <|-- OneToOneDependency : same index
    NarrowDependency <|-- RangeDependency : offset ranges

    class Partitioner {
        <<trait>>
        +numPartitions : Int
        +getPartition(key) Int
    }
    Partitioner <|-- HashPartitioner

    RDD --> Partition : describes pieces
    RDD --> Dependency : describes parents
    Dependency --> RDD : points at parent
    ShuffleDependency --> Partitioner : maps keys to reducers
    RDD --> SparkContext : coordination facade

    class SparkContext {
        +parallelize(seq) RDD
        +textFile(path) RDD
        +runJob(rdd, func) List
        +start(n)
        +stop()
    }
    SparkContext --> TaskScheduler : owns
    SparkContext --> DAGScheduler : owns
    DAGScheduler --> MapOutputTracker : registers MapStatus
    DAGScheduler --> TaskScheduler : submits stages
    TaskScheduler --> DriverRpcServer : sends tasks
```

The triangle to stare at: `RDD --> Dependency --> RDD`. That cycle
*is* the lineage DAG — a recursive recipe, not data.

### Mental model: the kitchen (how to keep the core types in your head)

The whole system in one sentence: **the driver writes recipes;
executors cook servings.** Every class below is one of four characters.
When you meet a new type, ask which character it is — there is no fifth.

1. **RDD = a recipe card.** It answers exactly three questions and
   nothing else: what are the servings (`partitions`)? which card did I
   copy from (`dependencies`)? how do you cook one serving (`compute`)?
   A transformation (`map`, `filter`) writes a NEW card saying "same as
   card #5, then fry" — no cooking happens. An action (`count`,
   `collect`) shouts "start cooking!" Transformations are handwriting;
   actions are heat.
2. **Partition = a serving number.** Not food — the *idea* of a serving
   ("serving #2 of 4"). The driver deals purely in numbers: it counts
   servings, assigns servings, logs servings. Numbers are cheap to copy,
   argue about, and mail across the network; food is none of those. Any
   time a type carries an `index` but no elements, you are looking at the
   control plane waving at the data plane.
3. **Dependency = the "copied from" line on the card**, plus the mapping
   ("my serving #2 = card #5's serving #2"). This one line does double
   duty, which is why it gets its own type: it tells the *scheduler*
   whether kitchens can work independently (narrow: yes, pipeline it) or
   must coordinate (wide: stop, shuffle, new stage), and it tells
   *recovery* how to remake a burned serving (follow the copied-from
   lines back to a leaf, re-cook forward). One line, two readers.
4. **SparkContext = the head chef.** Takes the customer's order (your
   program), photocopies recipe cards, hands slips to kitchens, collects
   finished plates, and reports the bill. The head chef never cooks —
   if you find the context touching elements, something is wrong.

Two rules fall out, and they settle nearly every "where does this run?"
confusion:

- **Elements vs. recipes.** If code touches *elements*, it runs on an
  executor. If it touches *recipes* (cards, numbers, copied-from lines),
  it runs on the driver. Lost? Ask "elements or recipes?" — you now know
  which JVM you are standing in.
- **Recipes flow down, summaries flow up.** Cards and closures travel
  driver → executor; only small answers (a count, a partial sum) travel
  back. Raw partitions never swim upstream to the driver — `collect` is
  the one explicit exception, and it earns its danger by name.

Run any operation in your head with this cast. `parallelize(1 to 100,
4).map(square).count()`: the chef writes card #0 (4 servings), then card
#1 ("same as #0, then square") — still no heat. `count()` fires the
order: 4 slips go out ("cook your serving of card #1, then count it"),
4 kitchens cook in parallel, 4 numbers come home, the chef adds them.
Failure story in one line: a burned serving is remade from its card —
cards are cheap, food is expensive, and that price difference is the
entire economics of RDDs.

Memory hook for the whole diagram — **3-2-1**:

- **3** questions every RDD answers: what pieces? copied from where?
  how to cook one?
- **2** planes: bytecode distributed once, envelopes per task.
- **1** rule: `compute` runs on executors; everything else is planning.

## 3. One narrow action, end to end (`count()`)

```mermaid
sequenceDiagram
    participant App as DriverApp / Jobs
    participant SC as SparkContext
    participant DAG as DAGScheduler
    participant TS as TaskScheduler
    participant Netty as DriverRpcServer
    participant Exec as Executor (RpcClient + TaskRunner)

    App->>SC: count()
    SC->>SC: newJobId()
    SC->>DAG: runJob(job, rdd, countFunc, partitions)
    DAG->>DAG: build ResultStage + log lineage
    DAG->>TS: submitTasks(stage, rdd, func, partitions)
    loop per partition
        TS->>TS: serialize ResultTask (envelope bytes)
        TS->>Netty: sendLaunchTask(executor, LaunchTask)
        Netty->>Exec: LaunchTask over TCP
        Exec->>Exec: TaskRunner.run — deserialize, rdd.compute(part), apply func
        Exec->>Netty: TaskResult(resultBytes)
        Netty->>TS: complete future
    end
    TS->>DAG: List(per-partition counts)
    DAG->>SC: results
    SC->>App: sum = total
```

Notice where `compute` appears: exactly once, on the executor side.
The driver never touches it.

## 4. One wide/shuffle action, end to end (`reduceByKey().collect()`)

```mermaid
sequenceDiagram
    participant App as DriverApp / Jobs
    participant SC as SparkContext
    participant DAG as DAGScheduler
    participant MOT as MapOutputTracker
    participant TS as TaskScheduler
    participant Exec as Executor (TaskRunner)
    participant Store as ShuffleStore

    App->>SC: collect()
    SC->>DAG: runJob(job, finalRdd, collectFunc, partitions)
    DAG->>DAG: collectShuffles finds ShuffleDependency
    Note over DAG,Store: Stage 0 — ShuffleMapStage
    DAG->>TS: submitMapTasks(stage0, parentRdd, shuffleDep, mapIds)
    loop per map partition
        TS->>Exec: LaunchTask(ShuffleMapTask)
        Exec->>Exec: parentRdd.compute(mapPart) + hash-partition by key
        Exec->>Store: writeMapOutput(shuffleId, mapId, buckets)
        Exec->>TS: TaskResult(MapStatus)
    end
    TS->>DAG: Seq(MapStatus)
    DAG->>MOT: registerAll(statuses)
    Note over DAG,Store: Stage 1 — ResultStage
    DAG->>TS: submitTasks(stage1, finalRdd, collectFunc, reduceIds)
    loop per reduce partition
        TS->>Exec: LaunchTask(ResultTask)
        Exec->>Store: readReduceSlice(shuffleId, numMaps, reduceId)
        Exec->>Exec: GroupedRDD.compute groups by key, applies reduce func
        Exec->>TS: TaskResult(reduced rows)
    end
    TS->>DAG: List(per-partition arrays)
    DAG->>SC: results
    SC->>App: flattened Array[(K, V)]
```

The stage barrier is explicit: `DAGScheduler` awaits all `MapStatus`
results and registers them in `MapOutputTracker` before launching a
single `ResultTask` in Stage 1. Replacing local disk reads in
`ShuffleStore.readReduceSlice` with a network block-fetch RPC does not
change the scheduler at all.

## Alternatives considered

- **IntelliJ / Metals UML diagrams** — good for exploration, but not
  versioned, not reviewable, invisible on GitHub.
- **sbt-dependency-graph** — shows *library* dependencies (Netty, Scala),
  not *our* abstractions. Wrong level for this question.
- **Scaladoc with `-diagrams`** — accurate but generated HTML nobody opens.
- **Whiteboard photos** — great for one meeting, rots immediately.

Mermaid-in-repo wins because the diagram is reviewed, versioned, and
rendered in the same place as the code it describes. When the design
changes, the diff reminds you to update the picture.
