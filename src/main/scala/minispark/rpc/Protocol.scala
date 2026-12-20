package minispark.rpc

/** Wire protocol shared by driver and executors over Netty's
  * `ObjectEncoder`/`ObjectDecoder`.
  *
  * Runs on: Both (wire contract shared by Driver JVM and Executor JVM)
  * Real Spark equivalent: org.apache.spark.scheduler.cluster.CoarseGrainedClusterMessages
  *
  * == Design notes ==
  *
  * - **Zero imports**: the protocol depends on no RDD, scheduler, or Netty
  *   types, keeping the boundary between processes isolated and one-way.
  * - **Sealed pure data**: messages form a closed algebra both ends must
  *   handle exhaustively; behavior lives in handlers, not message classes.
  * - **Correlation IDs everywhere**: `taskId`, `stageId`, `jobId`,
  *   `partitionId`, and `executorId` let you trace one task across logs
  *   from multiple JVMs (`grep taskId=16` across driver and executor logs).
  * - **Opaque `payloadBytes`**: keeps `rpc` decoupled from `sched` (`TaskRunner`
  *   deserializes `ResultTask` / `ShuffleMapTask` on the executor).
  * - **`error: Option[String]` instead of serialized exceptions**: exception
  *   classes may not exist on the receiver; strings always travel, and packing
  *   result-or-error in one message guarantees the driver's wait resolves.
  *   `resultBytes` is `null` iff `error` is defined.
  */
sealed trait Message extends Serializable

final case class RegisterExecutor(
    executorId: String,
    host: String,
    cores: Int
) extends Message

final case class ExecutorRegistered(executorId: String) extends Message

/** Driver -> executor. payloadBytes = serialized ResultTask or ShuffleMapTask. */
final case class LaunchTask(
    taskId: Long,
    stageId: Int,
    jobId: Int,
    partitionId: Int,
    payloadBytes: Array[Byte]
) extends Message:
  def payloadSize: Int = payloadBytes.length

/** Executor -> driver. resultBytes = serialized per-partition result. */
final case class TaskResult(
    taskId: Long,
    executorId: String,
    resultBytes: Array[Byte] | Null,
    error: Option[String],
    millis: Long
) extends Message

final case class Heartbeat(executorId: String, timestamp: Long) extends Message
