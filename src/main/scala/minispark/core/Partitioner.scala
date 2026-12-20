package minispark.core

/** Maps keys to reduce partitions during a shuffle.
  *
  * Runs on: Executor JVM (map tasks route rows) + Driver JVM (serialized inside ShuffleDependency)
  * Real Spark equivalent: org.apache.spark.Partitioner, HashPartitioner
  *
  * Only hash partitioning is implemented: map tasks on executors call
  * `getPartition(key)` to assign each row to a reducer bucket (`TaskRunner.runMap`),
  * so the mapping must be deterministic across JVMs. `key.hashCode` is stable
  * for stdlib types like `String` and `Int`; custom keys must provide a stable
  * `hashCode` (and matching `equals`).
  */
trait Partitioner extends Serializable:
  def numPartitions: Int
  def getPartition(key: Any): Int

final case class HashPartitioner(numPartitions: Int) extends Partitioner:
  require(numPartitions > 0, s"HashPartitioner needs numPartitions > 0, got $numPartitions")
  override def getPartition(key: Any): Int =
    val h = if key == null then 0 else key.hashCode()
    // floorMod handles Int.MinValue (Math.abs would go negative).
    Math.floorMod(h, numPartitions)
