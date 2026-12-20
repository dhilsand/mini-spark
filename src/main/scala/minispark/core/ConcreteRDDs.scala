package minispark.core

import minispark.sched.TaskContext

/** Leaf and narrow-derived RDD implementations.
  *
  * Runs on: Both (constructed on Driver JVM; compute() runs on Executor JVM)
  * Real Spark equivalent: ParallelCollectionRDD, HadoopRDD, MapPartitionsRDD
  *
  * LEAF RDDs (`ParallelCollectionRDD`, `TextFileRDD`: `dependencies = Nil`)
  * are the only RDDs that OWN data — every other RDD is a view over a parent.
  * Recomputation bottoms out at leaves, so a leaf's source must remain
  * re-readable (driver memory, a file). If a leaf's source can vanish,
  * lineage recovery silently breaks.
  *
  * DERIVED RDDs (`MappedRDD`, `FilteredRDD`, ...) intentionally duplicate
  * the same small skeleton (delegate `partitions`, one `OneToOneDependency`,
  * transform iterator) rather than introducing a premature base class that
  * wide transformations would immediately break.
  */

/** Base collection RDD from SparkContext.parallelize. Holds one slice per partition.
  *
  * Why slice EAGERLY in the constructor instead of keeping the full Seq and
  * computing slice `i` on demand? Two reasons. (1) Compute-once: `partitions`
  * is called repeatedly (scheduler validation, task serialization, logging)
  * and re-slicing per call would be a hidden quadratic on large inputs.
  * (2) Determinism: the slice assignment is frozen at definition time, so a
  * recomputed partition after a failure gets EXACTLY the same elements —
  * recovery correctness depends on this stability. Eager + immutable beats
  * lazy + recomputed whenever the result must be stable across retries.
  */
final class ParallelCollectionRDD[T: scala.reflect.ClassTag](
    sc: SparkContext,
    data: Seq[T],
    numSlices: Int
) extends RDD[T](sc):

  private val slices: Array[Seq[T]] = ParallelCollectionRDD.slice(data, numSlices)

  override def partitions: Array[Partition] =
    slices.zipWithIndex.map { case (s, i) => ParallelPartition(i, s) }

  override def dependencies: Seq[Dependency[?]] = Nil

  override def compute(split: Partition, context: TaskContext): Iterator[T] =
    // The `case other => throw` arm is not paranoia, it is policy: a
    // partition of the wrong type means the lineage is CORRUPT (a scheduler
    // bug routed someone else's partition here). In data systems the worst
    // outcome is silently computing on wrong data and returning a plausible
    // wrong answer — so lineage mismatches fail LOUD, naming the RDD. Never
    // "handle" a corrupt invariant by guessing; crash with the address.
    split match
      case p: ParallelPartition[T @unchecked] => p.values.iterator
      case other => throw new IllegalStateException(s"Unexpected partition $other for ParallelCollectionRDD")

object ParallelCollectionRDD:
  /** Contiguous range slicing that preserves order and tolerates edges.
    *
    * The formula `(i * n) / size` assigns element i to a slice such that
    * slices stay contiguous and differ by at most one element — order
    * preservation matters because users expect partition 0 to hold the
    * "first" elements (and `take` leans on it). The `math.max(1, ...)` guards
    * handle empty input (`size = 0`) and `n > size` cleanly; empty partitions
    * are legal and return empty results fast.
    */
  def slice[T](data: Seq[T], numSlices: Int): Array[Seq[T]] =
    val n = math.max(1, numSlices)
    val grouped = data.zipWithIndex.groupBy { case (_, i) => (i * n) / math.max(1, data.size) }
    Array.tabulate(n)(i => grouped.getOrElse(i, Seq.empty).map(_._1))


/** RDD from SparkContext.textFile. Driver pre-slices lines (simplification).
  *
  * The honest trade: reading the whole file on the driver caps file size at
  * driver memory and skips parallel reads. Real Spark ships (path, offset,
  * length) splits so each executor reads its own bytes. We simplify this
  * intentionally because mini-spark focuses on RDD, scheduler, shuffle, and
  * RPC mechanics — distributed file splitting (block placement, record
  * framing, fault-tolerant re-reads) is a separate subsystem.
  */
final class TextFileRDD(sc: SparkContext, path: String, minPartitions: Int) extends RDD[String](sc):
  private val allLines: Seq[String] =
    import scala.jdk.CollectionConverters.*
    java.nio.file.Files.readAllLines(java.nio.file.Paths.get(path), java.nio.charset.StandardCharsets.UTF_8)
      .asScala.toSeq

  private val slices: Array[Seq[String]] =
    ParallelCollectionRDD.slice(allLines, math.max(1, minPartitions))

  override def partitions: Array[Partition] =
    slices.zipWithIndex.map { case (s, i) => TextPartition(i, s) }

  override def dependencies: Seq[Dependency[?]] = Nil

  override def compute(split: Partition, context: TaskContext): Iterator[String] =
    split match
      case p: TextPartition => p.lines.iterator
      case other => throw new IllegalStateException(s"Unexpected partition $other for TextFileRDD")


/** map: 1-to-1 transform, same partitioning.
  *
  * Read `compute` as the lineage EXECUTING: `prev.compute(...)` recurses
  * down to a leaf, then each level's `f` applies on the way back up — the
  * call stack IS the lineage. Elegant, and it carries a real-world warning
  * worth knowing: stack depth grows with lineage length, so thousand-deep
  * iterative pipelines can StackOverflow. Real Spark has the same property
  * (it is why checkpointing exists: cut the lineage to bound the depth).
  * Recursion depth following data depth is a design smell to at least name.
  */
final class MappedRDD[U: scala.reflect.ClassTag, T](prev: RDD[T], f: T => U)
    extends RDD[U](prev.sc):
  override def partitions: Array[Partition] = prev.partitions
  override def dependencies: Seq[Dependency[?]] = Seq(new OneToOneDependency(prev))
  override def compute(split: Partition, context: TaskContext): Iterator[U] =
    prev.compute(split, context).map(f)


/** filter: 1-to-1, same partitioning. */
final class FilteredRDD[T](prev: RDD[T], f: T => Boolean) extends RDD[T](prev.sc):
  override def partitions: Array[Partition] = prev.partitions
  override def dependencies: Seq[Dependency[?]] = Seq(new OneToOneDependency(prev))
  override def compute(split: Partition, context: TaskContext): Iterator[T] =
    prev.compute(split, context).filter(f)


/** flatMap: 1-to-1, same partitioning. */
final class FlatMappedRDD[U: scala.reflect.ClassTag, T](prev: RDD[T], f: T => IterableOnce[U])
    extends RDD[U](prev.sc):
  override def partitions: Array[Partition] = prev.partitions
  override def dependencies: Seq[Dependency[?]] = Seq(new OneToOneDependency(prev))
  override def compute(split: Partition, context: TaskContext): Iterator[U] =
    prev.compute(split, context).flatMap(f)


/** mapPartitions: the primitive everything above could be built on.
  *
  * Why expose this when map/filter cover most uses? Because it is the
  * GENERAL form: map is mapPartitions(batch => batch.map(f)). The general
  * form is the performance escape hatch — per-partition setup/teardown
  * (open one DB connection per partition, not per element) lives here, and
  * stateful per-partition algorithms can't be expressed element-wise at
  * all. API design lesson: ship the convenient special cases AND the one
  * general primitive; users outgrow conveniences exactly when performance
  * starts to matter, and that is when they need the hatch to already exist.
  */
final class MapPartitionsRDD[U: scala.reflect.ClassTag, T](
    prev: RDD[T],
    f: Iterator[T] => Iterator[U]
) extends RDD[U](prev.sc):
  override def partitions: Array[Partition] = prev.partitions
  override def dependencies: Seq[Dependency[?]] = Seq(new OneToOneDependency(prev))
  override def compute(split: Partition, context: TaskContext): Iterator[U] =
    f(prev.compute(split, context))
