package minispark.sched

import minispark.core.{RDD, ShuffleDependency}
import minispark.util.Logging

/** A stage = a set of tasks that can run without a shuffle.
  * ShuffleMapStage writes map-output files; ResultStage runs the action func.
  */
final case class ResultStage(id: Int, rdd: RDD[?], numPartitions: Int)
final case class ShuffleMapStage(id: Int, shuffleId: Int, parent: RDD[?], numMaps: Int, numReducers: Int)

/** Turns an action into stages + tasks.
  *
  * Runs on: Driver JVM
  * Real Spark equivalent: org.apache.spark.scheduler.DAGScheduler,
  * ShuffleMapStage, ResultStage
  *
  * DFS walks the lineage for `ShuffleDependency` nodes, runs one
  * `ShuffleMapStage` per shuffle in topological order (deduped by `shuffleId`),
  * then runs the final `ResultStage`. Narrow-only jobs skip map stages and
  * run a single `ResultStage`.
  */
final class DAGScheduler(taskScheduler: TaskScheduler):
  private val stageIdCounter = new java.util.concurrent.atomic.AtomicInteger(0)
  val tracker = new MapOutputTracker()

  /** Collect shuffle dependencies in parent-first topological order.
    *
    * Parent-first ordering is required for chained or multi-parent shuffles
    * (e.g., `reduceByKey().distinct()` or `join`): an upstream
    * `ShuffleMapStage` must write its blocks before any downstream stage can
    * read them. `visiting` guards against cycles/diamonds and `LinkedHashMap`
    * deduplicates by `shuffleId` while preserving execution order.
    */
  def collectShuffles(rdd: RDD[?]): List[ShuffleDependency[?, ?]] =
    val seen = scala.collection.mutable.LinkedHashMap.empty[Int, ShuffleDependency[?, ?]]
    val visiting = scala.collection.mutable.Set.empty[Int]
    def visit(node: RDD[?]): Unit =
      if visiting.contains(node.id) then return // DAG is a tree here; guard anyway
      visiting += node.id
      node.dependencies.foreach {
        case s: ShuffleDependency[?, ?] =>
          visit(s.rdd)
          seen.getOrElseUpdate(s.shuffleId, s)
        case other =>
          visit(other.rdd)
      }
    visit(rdd)
    seen.values.toList

  def runJob[T, U](jobId: Int, finalRdd: RDD[T], func: Iterator[T] => U, partitions: Array[Int]): List[U] =
    Logging.info("DAG", s"=== Job $jobId started (action on RDD[${finalRdd.id}]) ===")
    Logging.info("DAG", s"Lineage for job $jobId:\n${finalRdd.lineageString("  ")}")

    val shuffles = collectShuffles(finalRdd)
    val t0 = System.currentTimeMillis()

    if shuffles.isEmpty then
      val stageId = stageIdCounter.getAndIncrement()
      val stage = ResultStage(stageId, finalRdd, partitions.length)
      Logging.info("DAG", s"Stage $stageId created: 1 ResultStage, ${partitions.length} partitions (no shuffle)")
      Logging.info("DAG", s"Missing partitions to compute: ${partitions.mkString("[", ",", "]")}")
      val results = taskScheduler.submitTasks[T, U](stage, finalRdd, func, partitions, jobId)
      val took = System.currentTimeMillis() - t0
      Logging.info("DAG", s"=== Job $jobId finished in ${took}ms, ${results.length} results ===")
      results
    else
      Logging.info("DAG", s"Job $jobId has ${shuffles.length} shuffle(s): ${shuffles.map(s => s"shuffle=${s.shuffleId}(rdd=${s.rdd.id})").mkString(", ")}")
      shuffles.foreach { dep =>
        val numMaps = dep.rdd.numPartitions
        val numReducers = dep.partitioner.numPartitions
        // Skip already-computed shuffles (e.g. take() calls collect() twice in one process).
        if tracker.containsShuffle(dep.shuffleId, numMaps) then
          Logging.info("DAG", s"Shuffle ${dep.shuffleId} already computed — reusing map outputs")
        else
          val stageId = stageIdCounter.getAndIncrement()
          val stage = ShuffleMapStage(stageId, dep.shuffleId, dep.rdd, numMaps, numReducers)
          Logging.info("DAG", s"Stage $stageId created: ShuffleMapStage(shuffle=${dep.shuffleId}, maps=$numMaps, reducers=$numReducers)")
          // Stage barrier: await all MapStatus results and register them BEFORE
          // launching any downstream stage, ensuring reduce tasks never race
          // incomplete map outputs.
          val statuses = taskScheduler.submitMapTasks(stage, dep.rdd, dep, dep.rdd.partitions.indices.toArray, jobId)
          tracker.registerAll(statuses)
          Logging.info("DAG", s"Shuffle ${dep.shuffleId} map stage done: ${statuses.length} outputs, ${statuses.map(_.sizes.sum).sum} bytes total")
      }
      val stageId = stageIdCounter.getAndIncrement()
      val stage = ResultStage(stageId, finalRdd, partitions.length)
      Logging.info("DAG", s"Stage $stageId created: ResultStage, ${partitions.length} partitions (after ${shuffles.length} shuffle(s))")
      Logging.info("DAG", s"Missing partitions to compute: ${partitions.mkString("[", ",", "]")}")
      val results = taskScheduler.submitTasks[T, U](stage, finalRdd, func, partitions, jobId)
      val took = System.currentTimeMillis() - t0
      Logging.info("DAG", s"=== Job $jobId finished in ${took}ms, ${results.length} results ===")
      results
