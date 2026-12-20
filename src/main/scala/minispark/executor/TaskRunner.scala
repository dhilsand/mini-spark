package minispark.executor

import minispark.rpc.{LaunchTask, TaskResult}
import minispark.sched.{ResultTask, ShuffleMapTask, TaskContext}
import minispark.shuffle.{MapStatus, ShuffleStore}
import minispark.util.{Logging, Ser}

/** Executes one serialized task and produces a `TaskResult`.
  *
  * Runs on: Executor JVM
  * Real Spark equivalent: org.apache.spark.executor.Executor.TaskRunner
  *
  * Handles both task types (dispatched on deserialized class):
  *  - `ShuffleMapTask`: compute parent partition, hash-partition rows,
  *    write one block file per reducer, return `MapStatus`.
  *  - `ResultTask`: compute (possibly pulling shuffle blocks via
  *    `GroupedRDD`/`JoinedRDD`), apply action function, return value.
  * Pure function shape: `(LaunchTask, executorId) => TaskResult`.
  */
object TaskRunner:
  def run(taskMsg: LaunchTask, executorId: String): TaskResult =
    val t0 = System.currentTimeMillis()
    Logging.info("TASK", s"Starting taskId=${taskMsg.taskId} (stage=${taskMsg.stageId}, part=${taskMsg.partitionId}, bytes=${taskMsg.payloadSize})")
    try
      val obj = Ser.fromBytes[AnyRef](taskMsg.payloadBytes)
      obj match
        case m: ShuffleMapTask => runMap(m, taskMsg, executorId, t0)
        case r: ResultTask[?, ?] => runResult(r.asInstanceOf[ResultTask[Any, Any]], taskMsg, executorId, t0)
        case other => throw new IllegalArgumentException(s"Unknown task payload: ${other.getClass.getName}")
    catch
      case e: Throwable =>
        val took = System.currentTimeMillis() - t0
        Logging.error("TASK", s"Task taskId=${taskMsg.taskId} FAILED after ${took}ms: ${e.getMessage}", e)
        TaskResult(taskMsg.taskId, executorId, null, Some(e.toString), took)

  private def runResult(
      task: ResultTask[Any, Any],
      taskMsg: LaunchTask,
      executorId: String,
      t0: Long
  ): TaskResult =
    Logging.info("TASK", s"Deserialized taskId=${taskMsg.taskId}: RDD[${task.rdd.id}] lineage:\n${task.rdd.lineageString("    ")}")
    val rdd = task.rdd
    val part = rdd.partitions.find(_.index == taskMsg.partitionId).getOrElse(
      throw new IllegalArgumentException(s"Partition ${taskMsg.partitionId} not found in RDD[${rdd.id}] (${rdd.numPartitions} partitions)")
    )
    val ctx = new TaskContext(taskMsg.stageId, taskMsg.partitionId)
    Logging.info("TASK", s"Computing partition ${part.index} of RDD[${rdd.id}] with $ctx")
    val iter = rdd.compute(part, ctx).asInstanceOf[Iterator[Any]]
    val result = task.func.asInstanceOf[Iterator[Any] => Any](iter)
    val resultBytes = Ser.toBytes(result.asInstanceOf[AnyRef])
    val took = System.currentTimeMillis() - t0
    Logging.info("TASK", s"Finished taskId=${taskMsg.taskId} in ${took}ms, result bytes=${resultBytes.length}")
    TaskResult(taskMsg.taskId, executorId, resultBytes, None, took)

  private def runMap(
      task: ShuffleMapTask,
      taskMsg: LaunchTask,
      executorId: String,
      t0: Long
  ): TaskResult =
    val dep = task.shuffleDep
    Logging.info("TASK", s"Deserialized map taskId=${taskMsg.taskId}: shuffle=${dep.shuffleId} RDD[${task.rdd.id}] lineage:\n${task.rdd.lineageString("    ")}")
    val parent = task.rdd.asInstanceOf[minispark.core.RDD[Any]]
    val part = parent.partitions.find(_.index == taskMsg.partitionId).getOrElse(
      throw new IllegalArgumentException(s"Map partition ${taskMsg.partitionId} not found in RDD[${parent.id}]")
    )
    val ctx = new TaskContext(taskMsg.stageId, taskMsg.partitionId)
    // Simplification: materialize the map partition and buffer all reducer
    // buckets in memory. Real Spark uses an ExternalSorter that sorts and
    // spills to disk when memory fills up.
    val rows = parent.compute(part, ctx).toSeq
    val numReducers = dep.partitioner.numPartitions
    val buckets = Array.fill(numReducers)(scala.collection.mutable.ArrayBuffer.empty[(Any, Any)])
    rows.foreach {
      case (k, v) =>
        val r = dep.partitioner.getPartition(k)
        buckets(r) += ((k, v))
      case other =>
        throw new IllegalArgumentException(s"Shuffle parent must be RDD[(K,V)], got element $other in RDD[${parent.id}]")
    }
    val sizes = ShuffleStore.writeMapOutput(
      dep.shuffleId,
      taskMsg.partitionId,
      buckets.map(_.toSeq.asInstanceOf[Seq[(Any, Any)]])
    )
    // Report per-reducer byte sizes so MapOutputTracker can monitor skew
    // (and so a real shuffle fetcher could skip empty blocks or plan fetches).
    val status = MapStatus(dep.shuffleId, taskMsg.partitionId, executorId, sizes)
    val statusBytes = Ser.toBytes(status.asInstanceOf[AnyRef])
    val took = System.currentTimeMillis() - t0
    Logging.info("TASK", s"Finished map taskId=${taskMsg.taskId} shuffle=${dep.shuffleId} map=${taskMsg.partitionId} in ${took}ms, wrote ${sizes.sum} bytes across $numReducers reducers")
    TaskResult(taskMsg.taskId, executorId, statusBytes, None, took)
