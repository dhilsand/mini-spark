package minispark.core

/** A Dependency answers one question: "to compute MY partition, whose
  * partitions do you need?" It is the edge in the lineage DAG.
  *
  * Runs on: Both (built on Driver JVM for stage planning; serialized inside
  * tasks to Executor JVM)
  * Real Spark equivalent: org.apache.spark.Dependency, NarrowDependency,
  * OneToOneDependency, RangeDependency, ShuffleDependency
  *
  * == Design notes ==
  *
  * `DAGScheduler` never touches data — it only decides which RDDs can be
  * pipelined in one stage and where a shuffle forces a stage cut. That
  * decision needs just the parent `rdd` plus how parent partitions map to
  * child partitions. Keeping `Dependency` minimal avoids dragging extra
  * fields into every serialized task envelope.
  *
  * Why `sealed`? The dependency kinds are a closed set known at compile
  * time. Trading openness for exhaustiveness lets the compiler prove
  * `DAGScheduler` handles every dependency kind — an unhandled dependency
  * is a correctness bug, not a plugin point.
  *
  * Why `extends Serializable` on the base? Dependencies travel inside tasks
  * (RDD -> dependencies -> parent RDDs, recursively), so putting the
  * constraint on the base prevents a subclass from failing at runtime with
  * `NotSerializableException`.
  *
  * `Dependency` splits into two families: `NarrowDependency` (pipelineable
  * in one stage) and `ShuffleDependency` (forces a stage cut and writes/reads
  * partitioned shuffle files).
  */
sealed trait Dependency[T] extends Serializable:
  def rdd: RDD[T]

/** Narrow vs. wide is THE load-bearing distinction in Spark: narrow edges
  * pipeline into a single stage (no shuffle, no barrier), while wide edges
  * (`ShuffleDependency`) force a stage boundary. Grouping narrow subtypes
  * under this sealed trait keeps every `match` site readable as
  * "narrow: pipeline it / shuffle: cut a stage here."
  */
sealed trait NarrowDependency[T] extends Dependency[T]

/** 1-to-1: child partition `i` reads parent partition `i` (`map`/`filter`/...).
  *
  * Because the parent mapping is the identity function, it needs no fields
  * beyond `rdd` (`getParents(partitionId)` is trivially `List(partitionId)`).
  * Kept as a `final class` (not `case class`) because callers don't pattern
  * match on its fields or compare instances structurally.
  */
final class OneToOneDependency[T](val rdd: RDD[T]) extends NarrowDependency[T] with Serializable:
  override def toString: String = s"OneToOneDependency(rdd=${rdd.id})"

/** Wide dependency: child reduce partition R needs rows from EVERY parent
  * map partition. Forces a stage cut — map tasks write partitioned files,
  * reduce tasks pull (read) their slice afterwards.
  *
  * Carries the partitioner (how keys map to reducers) and the shuffleId
  * (which map-output file set to read). Sibling of `NarrowDependency`, not a
  * child — narrow = pipelineable, wide = stage boundary.
  */
final class ShuffleDependency[K, V](
    val rdd: RDD[(K, V)],
    val partitioner: Partitioner,
    val shuffleId: Int
) extends Dependency[(K, V)] with Serializable:
  override def toString: String = s"ShuffleDependency(shuffle=$shuffleId, rdd=${rdd.id}, reducers=${partitioner.numPartitions})"

/** Range dependency for `UnionRDD`-style concatenation (kept minimal).
  *
  * Child partitions `[outStart, outStart + length)` map to parent partitions
  * `[inStart, inStart + length)` with no shuffle — still narrow. Currently
  * unused (there is no `UnionRDD` yet) and included as a second example of
  * the `NarrowDependency` family and a seam for a future `union()`.
  * (`ShuffleDependency` extends `Dependency` directly because it carries a
  * `partitioner` and `shuffleId`, a fundamentally different shape.)
  */
final class RangeDependency[T](val rdd: RDD[T], val inStart: Int, val outStart: Int, val length: Int)
    extends NarrowDependency[T] with Serializable:
  override def toString: String =
    s"RangeDependency(rdd=${rdd.id}, in=$inStart, out=$outStart, len=$length)"
