package minispark.sched

/** Per-task execution metadata passed to `RDD.compute`.
  *
  * Runs on: Executor JVM
  * Real Spark equivalent: org.apache.spark.TaskContext
  */
final class TaskContext(
    val stageId: Int,
    val partitionId: Int,
    val attemptNumber: Int = 0
) extends Serializable:
  override def toString: String = s"TaskContext(stage=$stageId, partition=$partitionId, attempt=$attemptNumber)"
