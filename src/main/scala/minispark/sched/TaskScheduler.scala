package minispark.sched

import minispark.core.{RDD, ShuffleDependency}
import minispark.rpc.{DriverRpcServer, LaunchTask, TaskResult}
import minispark.shuffle.MapStatus
import minispark.util.{Logging, Ser}

import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicLong

/** Assigns tasks to executors and awaits their results.
  *
  * Runs on: Driver JVM
  * Real Spark equivalent: org.apache.spark.scheduler.TaskSchedulerImpl
  *
  * Scheduling policy: round-robin over registered executors with a blocking
  * wait for all task results. No retries, speculation, or locality — a failed
  * task fails the whole job loudly (intentional simplification).
  */
final class TaskScheduler(driverHost: String, driverPort: Int):
  private val server = new DriverRpcServer(driverHost, driverPort)
  private val taskIdCounter = new AtomicLong(0)
  private val rrCounter = new AtomicLong(0)

  def start(): Unit = server.start()

  def stop(): Unit = server.stop()

  def waitForExecutors(expected: Int, timeoutMs: Long): Unit =
    val deadline = System.currentTimeMillis() + timeoutMs
    while server.registeredExecutors.size < expected && System.currentTimeMillis() < deadline do
      Logging.info("SCHED", s"Waiting for executors: ${server.registeredExecutors.size}/$expected registered [${server.registeredExecutors.mkString(",")}]")
      Thread.sleep(500)
    val got = server.registeredExecutors.size
    if got < expected then
      throw new IllegalStateException(
        s"Timed out waiting for $expected executors, only $got registered: [${server.registeredExecutors.mkString(",")}]. " +
          "Start executors with run.sh or ExecutorApp before/while the driver waits."
      )

  def submitTasks[T, U](
      stage: ResultStage,
      rdd: RDD[T],
      func: Iterator[T] => U,
      partitions: Array[Int],
      jobId: Int
  ): List[U] =
    val executors = server.registeredExecutors
    require(executors.nonEmpty, "No executors registered — cannot run tasks")
    Logging.info("SCHED", s"Submitting ${partitions.length} tasks for stage ${stage.id} to executors [${executors.mkString(",")}] (round-robin)")

    val futures: Array[(Long, CompletableFuture[TaskResult])] = partitions.map { partId =>
      val taskId = taskIdCounter.getAndIncrement()
      // Serialize the task envelope (class descriptors + captured state +
      // lineage; see util/Ser.scala for the two-plane model). A sudden jump
      // in `bytes` usually means a closure captured large driver state.
      val task = new ResultTask[T, U](taskId, stage.id, partId, rdd, func)
      val bytes =
        try task.payloadBytes
        catch
          case e: Exception =>
            Logging.error("SCHED", s"Task $taskId serialization FAILED — usually a non-serializable closure capturing driver state", e)
            throw e
      Logging.info("SCHED", s"Task $taskId serialized: stage=${stage.id} part=$partId bytes=${bytes.length} (RDD[${rdd.id}] lineage + closure)")

      val target = executors((rrCounter.getAndIncrement() % executors.size).toInt)
      Logging.info("SCHED", s"Assigning task $taskId (part=$partId) -> $target")

      val future = new CompletableFuture[TaskResult]()
      server.registerPendingTask(taskId, future)
      val sent = server.sendLaunchTask(target, LaunchTask(taskId, stage.id, jobId, partId, bytes))
      if !sent then
        server.failPendingTask(taskId, s"Executor $target unreachable")
        throw new RuntimeException(s"Failed to send task $taskId to $target (channel down)")
      (taskId, future)
    }

    // Block for every task; fail fast on first error (no retries configured).
    futures.toList.map { case (taskId, f) =>
      val res =
        try f.get()
        catch
          case e: java.util.concurrent.ExecutionException =>
            throw new RuntimeException(s"Task $taskId failed: ${e.getCause}", e.getCause)
      res.error match
        case Some(err) =>
          Logging.error("SCHED", s"Task $taskId FAILED on ${res.executorId} after ${res.millis}ms: $err")
          throw new RuntimeException(s"Task $taskId failed on ${res.executorId}: $err")
        case None =>
          Logging.info("SCHED", s"Task $taskId OK from ${res.executorId} in ${res.millis}ms, result bytes=${res.resultBytes.nn.length}")
          Ser.fromBytes[U](res.resultBytes.nn)
    }

  /** Map stage of a shuffle: one ShuffleMapTask per parent partition.
    * Returns MapStatus per task (locations + sizes). Same fail-fast policy.
    */
  def submitMapTasks(
      stage: ShuffleMapStage,
      parent: RDD[?],
      dep: ShuffleDependency[?, ?],
      partitions: Array[Int],
      jobId: Int
  ): List[MapStatus] =
    val executors = server.registeredExecutors
    require(executors.nonEmpty, "No executors registered — cannot run map tasks")
    Logging.info("SCHED", s"Submitting ${partitions.length} map tasks for shuffle ${dep.shuffleId} stage ${stage.id} to [${executors.mkString(",")}]")

    val futures: Array[(Long, CompletableFuture[TaskResult])] = partitions.map { partId =>
      val taskId = taskIdCounter.getAndIncrement()
      val task = new ShuffleMapTask(taskId, stage.id, partId, parent, dep)
      val bytes =
        try task.payloadBytes
        catch
          case e: Exception =>
            Logging.error("SCHED", s"Map task $taskId serialization FAILED", e)
            throw e
      Logging.info("SCHED", s"Map task $taskId serialized: stage=${stage.id} map=$partId shuffle=${dep.shuffleId} bytes=${bytes.length}")
      val target = executors((rrCounter.getAndIncrement() % executors.size).toInt)
      Logging.info("SCHED", s"Assigning map task $taskId (map=$partId) -> $target")
      val future = new CompletableFuture[TaskResult]()
      server.registerPendingTask(taskId, future)
      val sent = server.sendLaunchTask(target, LaunchTask(taskId, stage.id, jobId, partId, bytes))
      if !sent then
        server.failPendingTask(taskId, s"Executor $target unreachable")
        throw new RuntimeException(s"Failed to send map task $taskId to $target (channel down)")
      (taskId, future)
    }

    futures.toList.map { case (taskId, f) =>
      val res =
        try f.get()
        catch
          case e: java.util.concurrent.ExecutionException =>
            throw new RuntimeException(s"Map task $taskId failed: ${e.getCause}", e.getCause)
      res.error match
        case Some(err) =>
          Logging.error("SCHED", s"Map task $taskId FAILED on ${res.executorId} after ${res.millis}ms: $err")
          throw new RuntimeException(s"Map task $taskId failed on ${res.executorId}: $err")
        case None =>
          Logging.info("SCHED", s"Map task $taskId OK from ${res.executorId} in ${res.millis}ms, result bytes=${res.resultBytes.nn.length}")
          Ser.fromBytes[MapStatus](res.resultBytes.nn)
    }
