package minispark.core

import minispark.sched.{DAGScheduler, TaskScheduler}
import minispark.util.Logging

import scala.reflect.ClassTag

/** Entry point coordinating the driver, schedulers, and ID generation.
  *
  * Runs on: Driver JVM (marked `@transient` on `RDD`, so it never ships to executors)
  * Real Spark equivalent: org.apache.spark.SparkContext
  *
  * == Design notes ==
  *
  * `SparkContext` is a facade with explicit ownership: whoever starts it
  * stops it (`stop()` mirrors `start()`). Construction vs. startup are
  * deliberately split: `new SparkContext(...)` wires objects with no bound
  * ports or background threads, while `start()` binds Netty and blocks until
  * executors register. That split lets unit tests (`RddSuite`, `ShuffleSuite`)
  * construct contexts freely without starting a cluster.
  *
  * `start()` blocks until all expected executors register (with a timeout and
  * clear error) so a misconfigured cluster fails once at startup rather than
  * as N per-task timeouts later.
  *
  * Owns: RDD/job/shuffle ID counters, `DAGScheduler`, and `TaskScheduler`
  * (which owns the Netty driver server). `runJob` is what every action calls.
  */
final class SparkContext(
    val driverHost: String,
    val driverPort: Int,
    val appName: String = "mini-spark"
):
  // Monotonic small ints keep logs scannable ("RDD[3], task 16") across
  // terminals, and lock-free Atomics avoid contention. Scoped per-context
  // because one driver owns one SparkContext.
  private val rddIdCounter = new java.util.concurrent.atomic.AtomicInteger(0)
  private val jobIdCounter = new java.util.concurrent.atomic.AtomicInteger(0)
  private val shuffleIdCounter = new java.util.concurrent.atomic.AtomicInteger(0)

  def newRddId(): Int = rddIdCounter.getAndIncrement()
  def newJobId(): Int = jobIdCounter.getAndIncrement()
  def newShuffleId(): Int = shuffleIdCounter.getAndIncrement()

  // Schedulers are wired here (TaskScheduler starts the Netty server lazily).
  val taskScheduler = new TaskScheduler(driverHost, driverPort)
  val dagScheduler = new DAGScheduler(taskScheduler)

  /** Start Netty + block until `expectedExecutors` register (with timeout). */
  def start(expectedExecutors: Int = 1, timeoutMs: Long = 60_000): Unit =
    Logging.info("SC", s"Starting SparkContext(app=$appName) on $driverHost:$driverPort, waiting for $expectedExecutors executor(s)")
    taskScheduler.start()
    taskScheduler.waitForExecutors(expectedExecutors, timeoutMs)
    Logging.info("SC", s"All $expectedExecutors executor(s) registered — ready to run jobs")

  // ---- RDD factories ----
  // Note what these methods DON'T do: no slicing logic, no networking, no
  // validation beyond construction. Factories stay thin; the DATA recipe
  // lives in the RDD classes (separation: context = coordination, RDD =
  // data). The day parallelize grows options (a Partitioner? a placement
  // hint?), the context signature stays stable and the RDD absorbs it.
  def parallelize[T: ClassTag](seq: Seq[T], numSlices: Int = 4): RDD[T] =
    val rdd = new ParallelCollectionRDD[T](this, seq, numSlices)
    Logging.info("RDD", s"parallelize -> RDD[${rdd.id}] with ${rdd.numPartitions} partitions over ${seq.size} elements")
    rdd

  def textFile(path: String, minPartitions: Int = 4): RDD[String] =
    val rdd = new TextFileRDD(this, path, minPartitions)
    Logging.info("RDD", s"textFile($path) -> RDD[${rdd.id}] with ${rdd.numPartitions} partitions")
    rdd

  // ---- job entry point (called by every action) ----
  // Returns List (not Array) to avoid pushing a ClassTag[U] into the scheduler
  // core; only actions that materialize Arrays pay the ClassTag requirement.
  // `partitions = null` means "all partitions" — a seam for incremental `take`.
  def runJob[T, U](rdd: RDD[T], func: Iterator[T] => U, partitions: Array[Int] | Null = null): List[U] =
    val jobId = newJobId()
    val parts = if partitions == null then rdd.partitions.indices.toArray else partitions
    dagScheduler.runJob(jobId, rdd, func, parts).toList

  def stop(): Unit =
    Logging.info("SC", "Stopping SparkContext")
    taskScheduler.stop()
