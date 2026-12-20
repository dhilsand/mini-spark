package minispark.sched

import minispark.core.{RDD, ShuffleDependency}
import minispark.util.Ser

/** What the driver ships to an executor.
  *
  * Runs on: Constructed & serialized on Driver JVM; deserialized & executed on Executor JVM
  * Real Spark equivalent: org.apache.spark.scheduler.ResultTask, ShuffleMapTask
  *
  * Both `ShuffleMapTask` (writes partitioned shuffle outputs, returns
  * `MapStatus`) and `ResultTask` (applies the action function, returns its
  * value) carry stage, partition, and serialized RDD lineage.
  *
  * `payloadBytes` holds only the lightweight task envelope — class names,
  * captured closure values, `partitionId`, and RDD lineage — never bytecode.
  * See `minispark.util.Ser` for the full two-plane explanation (bytecode jar
  * once vs. task envelope per task).
  *
  * We serialize eagerly on the driver so we can log the byte size — a quick
  * signal for spotting closures that accidentally capture large driver state.
  */
final class ResultTask[T, U](
    val taskId: Long,
    val stageId: Int,
    val partitionId: Int,
    val rdd: RDD[T],
    val func: Iterator[T] => U
) extends Serializable:

  /** Full payload bytes as sent over Netty (this task object itself). */
  lazy val payloadBytes: Array[Byte] = Ser.toBytes(this)

  def payloadSize: Int = payloadBytes.length

  override def toString: String =
    s"ResultTask(id=$taskId, stage=$stageId, part=$partitionId, rdd=${rdd.id}, bytes=$payloadSize)"

/** Map-side of a shuffle: compute one parent partition, hash-partition its
  * (K, V) rows by `shuffleDep.partitioner`, write one file per reducer.
  * Returns MapStatus (not an action value). Same envelope rules as ResultTask.
  */
final class ShuffleMapTask(
    val taskId: Long,
    val stageId: Int,
    val partitionId: Int,
    val rdd: RDD[?],
    val shuffleDep: ShuffleDependency[?, ?]
) extends Serializable:

  lazy val payloadBytes: Array[Byte] = Ser.toBytes(this)

  def payloadSize: Int = payloadBytes.length

  override def toString: String =
    s"ShuffleMapTask(id=$taskId, stage=$stageId, map=$partitionId, rdd=${rdd.id}, shuffle=${shuffleDep.shuffleId}, bytes=$payloadSize)"
