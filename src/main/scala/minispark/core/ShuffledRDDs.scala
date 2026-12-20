package minispark.core

import minispark.sched.TaskContext
import minispark.shuffle.ShuffleStore
import minispark.util.Ser

/** Reduce-side partition handle (no data, just the reduce index).
  *
  * Runs on: Both (planned on Driver JVM; consumed in compute() on Executor JVM)
  * Real Spark equivalent: org.apache.spark.rdd.ShuffledRDD, CoGroupedRDD
  */
final case class ShuffledPartition(index: Int) extends Partition

/** Grouped (shuffle) RDD: one `ShuffleDependency`, N reduce partitions.
  *
  * Runs on: Both (constructed on Driver JVM; `compute` runs on Executor JVM in `ResultStage`)
  * Real Spark equivalent: org.apache.spark.rdd.ShuffledRDD
  *
  * Notice `compute` does NOT call `parent.compute`: the parent already ran in
  * the preceding `ShuffleMapStage` and wrote its hash-partitioned blocks to
  * `ShuffleStore`. Calling `parent.compute` here would bypass the shuffle
  * boundary completely.
  *
  * Simplification: values are grouped into an in-memory `LinkedHashMap` per
  * reduce slice (no external sort or spill-to-disk).
  */
final class GroupedRDD[K: scala.reflect.ClassTag, V: scala.reflect.ClassTag](
    parent: RDD[(K, V)],
    val partitioner: Partitioner,
    val shuffleId: Int
) extends RDD[(K, Seq[V])](parent.sc):
  val shuffleDep = new ShuffleDependency[K, V](parent, partitioner, shuffleId)

  override def partitions: Array[Partition] =
    Array.tabulate(partitioner.numPartitions)(i => ShuffledPartition(i))

  override def dependencies: Seq[Dependency[?]] = Seq(shuffleDep)

  override def shortName: String = "Shuffled"

  override def compute(split: Partition, context: TaskContext): Iterator[(K, Seq[V])] =
    val reduceId = split.index
    val numMaps = shuffleDep.rdd.numPartitions
    val rows = ShuffleStore.readReduceSlice(shuffleId, numMaps, reduceId)
    val grouped = scala.collection.mutable.LinkedHashMap.empty[K, scala.collection.mutable.ArrayBuffer[V]]
    rows.foreach { case (k, v) =>
      val kk = k.asInstanceOf[K]
      val vv = v.asInstanceOf[V]
      grouped.getOrElseUpdate(kk, scala.collection.mutable.ArrayBuffer.empty) += vv
    }
    grouped.iterator.map { case (k, buf) => (k, buf.toSeq) }

/** Join of two `GroupedRDD`s sharing the same partitioner/reducer count.
  *
  * Runs on: Both (constructed on Driver JVM; `compute` runs on Executor JVM)
  * Real Spark equivalent: org.apache.spark.rdd.CoGroupedRDD (used by `PairRDDFunctions.join`)
  *
  * Uses two `OneToOneDependency` edges instead of a new `ShuffleDependency`
  * because both sides are already co-partitioned with the same `HashPartitioner(n)`:
  * reduce partition `r` on the left and reduce partition `r` on the right
  * already hold every matching key, so the join executes locally with zero
  * extra shuffle (a full outer grouping of values from both sides).
  */
final class JoinedRDD[K: scala.reflect.ClassTag, V: scala.reflect.ClassTag, W: scala.reflect.ClassTag](
    left: GroupedRDD[K, V],
    right: GroupedRDD[K, W]
) extends RDD[(K, (Seq[V], Seq[W]))](left.sc):
  require(
    left.partitioner.numPartitions == right.partitioner.numPartitions,
    s"Join needs equal reducers: left=${left.partitioner.numPartitions} right=${right.partitioner.numPartitions}"
  )
  Ser.checkSerializable(left.asInstanceOf[AnyRef], "join left")
  Ser.checkSerializable(right.asInstanceOf[AnyRef], "join right")

  override def partitions: Array[Partition] = left.partitions

  override def dependencies: Seq[Dependency[?]] =
    Seq(new OneToOneDependency(left), new OneToOneDependency(right))

  override def shortName: String = "Joined"

  override def compute(split: Partition, context: TaskContext): Iterator[(K, (Seq[V], Seq[W]))] =
    val lmap = left.compute(split, context).toMap
    val rmap = right.compute(split, context).toMap
    (lmap.keySet ++ rmap.keySet).iterator.map { k =>
      (k, (lmap.getOrElse(k, Seq.empty), rmap.getOrElse(k, Seq.empty)))
    }
