package minispark.core

import minispark.sched.TaskContext
import minispark.util.{Logging, Ser}

/** Resilient Distributed Dataset — the core abstraction of Spark.
  *
  * Runs on: Driver JVM (planning & DAG construction) + Executor JVM (compute)
  * Real Spark equivalent: org.apache.spark.rdd.RDD
  *
  * == Design notes ==
  *
  * An RDD is a LOGICAL recipe, not a data container. Modeling a dataset as
  * "the data" fails the moment a machine dies (replicating terabytes is too
  * expensive); modeling it as the recipe to rebuild any slice makes fault
  * tolerance fall out naturally. Three abstract members define the entire
  * abstraction — everything else in this file derives from them:
  *  - `partitions`: what slices exist
  *  - `dependencies`: which parent RDD(s) each slice comes from
  *  - `compute`: how to materialize one slice
  *
  * Recovery then reduces to replaying the recipe (deterministic recomputation,
  * no checkpointing or replication here). That demands every `compute` be a
  * pure function of its inputs: non-determinism anywhere in the chain silently
  * corrupts recovery.
  *
  * Key ideas (identical to Spark):
  *  - Transformations (`map`/`filter`/...) are LAZY: they wrap `this` in a new
  *    RDD pointing at its parent via a `Dependency`. No data moves yet. The
  *    driver sees the full DAG before any executor runs.
  *  - Actions (`collect`/`count`/...) trigger a job: the driver ships the RDD
  *    lineage + a function to executors, which run `compute(partition)`.
  *
  * On `compute` returning `Iterator`, not a collection: chained transforms
  * (`map(filter(map(...)))`) fuse element-by-element so memory stays flat
  * regardless of lineage depth. Returning `Array` would materialize every
  * intermediate step and blow up memory on deep pipelines.
  *
  * On `partitions`/`dependencies` being `def`s: leaf RDDs precompute slices
  * once while derived RDDs delegate to their parent for free. Because the
  * scheduler may call them repeatedly (validation, serialization, logging),
  * implementations must stay O(1).
  *
  * Simplifying assumptions:
  *  - `sc` is `@transient`: executors receive lineage bytes, never `SparkContext`.
  *  - Shuffle grouping runs in memory (no external sort/spill).
  *  - No task retries on executor failure.
  */
// Why @transient on `sc`? A task ships the whole RDD lineage (this RDD +
// its parents, recursively) to the executor via Java serialization. The
// SparkContext holds NON-serializable driver-only state — the Netty server,
// scheduler threads, counters — so serializing it would fail (and even if
// it succeeded, an executor must never own a driver). @transient (Java's
// `transient` keyword) tells the serializer to SKIP this field: it travels
// as null and is simply never used on the executor, where only
// `partitions`, `dependencies`, and `compute` matter. Real Spark does
// exactly the same for `RDD.sc`.
abstract class RDD[T](@transient val sc: SparkContext) extends Serializable:

  val id: Int = sc.newRddId()

  def partitions: Array[Partition]

  def dependencies: Seq[Dependency[?]]

  /** Compute one partition. Runs ON THE EXECUTOR, not the driver.
    *
    * `TaskContext` is currently lightweight (stage, partition, attemptNumber)
    * and mostly unused inside `compute` bodies. Threading it through up front
    * creates the seam for future retry attempts, metrics, and cancellation
    * without changing every `compute` signature later.
    */
  def compute(split: Partition, context: TaskContext): Iterator[T]

  /** Locality hints, defaulting to "no opinion". A base implementation that
    * returns Nil is a deliberate choice over an abstract method: 90% of
    * RDDs have nothing useful to say, and forcing each to write `= Nil`
    * adds noise that obscures the 10% that override it. Defaults should
    * encode the common case; abstractness should encode "there IS no sane
    * default" (like `compute`). Ask that question for every member.
    */
  def preferredLocations(split: Partition): Seq[String] = Nil

  def numPartitions: Int = partitions.length

  // ---- lineage pretty-printing (for DAG logs) ----
  def shortName: String = getClass.getSimpleName.stripSuffix("RDD").stripSuffix("$")

  def lineageString(indent: String = ""): String =
    val head = s"$indent$shortName[RDD id=$id, partitions=${numPartitions}]"
    val tails = dependencies.map(d => s"\n$indent  \\- ${d} ->\n" + d.rdd.lineageString(indent + "     "))
    head + tails.mkString

  // ---- narrow transformations (lazy) ----
  // Two design rules visible in every method below. (1) Fail fast on the
  // DRIVER: `checkSerializable` runs at definition time, so a closure that
  // captures a socket or a SparkContext blows up in the user's face
  // immediately — not 30 seconds later as a cryptic executor-side
  // NotSerializableException buried in a TaskResult. Errors should surface
  // where the user can act on them: this is the "error locality" principle
  // and you will see it again in TaskScheduler. (2) Build, don't compute:
  // each method only wraps `this` in a new RDD node. The five-line bodies
  // are the point — laziness means transformation code stays trivial
  // because ALL the complexity lives in compute/task execution.
  def map[U: scala.reflect.ClassTag](f: T => U): RDD[U] =
    Ser.checkSerializable(f.asInstanceOf[AnyRef], "map function")
    new MappedRDD(this, f)

  def filter(f: T => Boolean): RDD[T] =
    Ser.checkSerializable(f.asInstanceOf[AnyRef], "filter function")
    new FilteredRDD(this, f)

  def flatMap[U: scala.reflect.ClassTag](f: T => IterableOnce[U]): RDD[U] =
    Ser.checkSerializable(f.asInstanceOf[AnyRef], "flatMap function")
    new FlatMappedRDD(this, f)

  def mapPartitions[U: scala.reflect.ClassTag](f: Iterator[T] => Iterator[U]): RDD[U] =
    Ser.checkSerializable(f.asInstanceOf[AnyRef], "mapPartitions function")
    new MapPartitionsRDD(this, f)

  // ---- actions (eager; go through the scheduler) ----
  // The shape of every action: "run THIS function on each partition over
  // there, combine the small answers over here." That is the move-compute-
  // to-data principle — the network only ever carries per-partition
  // summaries (a count, a partial sum, a List), never raw partitions.
  // `count` sums Longs; `reduce` does a two-level tree (partial reduce per
  // partition, final reduce on the driver). When you design a new action,
  // your first question is always "what is the per-partition summary, and
  // is the combine step associative?" If yes, it scales. If not (median is
  // the classic counterexample), say so loudly in a comment.
  // Each action needs a ClassTag for the element type to rebuild the final
  // Array on the driver. (Real Spark bakes this into the RDD class itself.)
  def collect()(using scala.reflect.ClassTag[T]): Array[T] =
    sc.runJob(this, (it: Iterator[T]) => it.toList).flatMap(identity).toArray

  def count(): Long =
    sc.runJob(this, (it: Iterator[T]) => it.size.toLong).sum

  def reduce(f: (T, T) => T): T =
    Ser.checkSerializable(f.asInstanceOf[AnyRef], "reduce function")
    val perPartition: List[Option[T]] =
      sc.runJob(this, (it: Iterator[T]) => if it.hasNext then Some(it.reduce(f)) else None)
    val defined = perPartition.flatten
    if defined.isEmpty then throw new UnsupportedOperationException("Cannot reduce empty RDD")
    else defined.reduce(f)

  def foreach(f: T => Unit): Unit =
    Ser.checkSerializable(f.asInstanceOf[AnyRef], "foreach function")
    sc.runJob(this, (it: Iterator[T]) => { it.foreach(f); () })
    ()

  def take(n: Int)(using scala.reflect.ClassTag[T]): Array[T] =
    // Simple version: collect then take (real Spark scans partitions incrementally).
    // Deliberate "correct first, fast later": an O(full-scan) take is a
    // performance lie but never a correctness lie, and the log line below
    // documents the lie at the exact site where a user might be misled.
    // Optimizations you can measure later; silent wrong answers you cannot.
    Logging.info("RDD", s"take($n): collecting full RDD then slicing (simplified, real Spark scans incrementally)")
    collect().take(n)

  def first()(using scala.reflect.ClassTag[T]): T = take(1).head

  def saveAsTextFile(path: String)(using scala.reflect.ClassTag[T]): Unit =
    val lines = collect().map(_.toString)
    val file = new java.io.File(path)
    file.getParentFile match
      case null => ()
      case dir => dir.mkdirs()
    java.nio.file.Files.write(file.toPath, lines.mkString("\n").getBytes("UTF-8"))
    Logging.info("RDD", s"saveAsTextFile: wrote ${lines.length} lines to $path")
end RDD
