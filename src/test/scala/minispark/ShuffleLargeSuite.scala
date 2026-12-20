package minispark

import org.scalatest.funsuite.AnyFunSuite
import minispark.core.*
import minispark.rpc.LaunchTask
import minispark.executor.TaskRunner
import minispark.sched.{ShuffleMapTask, TaskContext}
import minispark.shuffle.ShuffleStore

/** Realistically-large shuffle tests (still local, no cluster sockets).
  *
  * Unlike ShuffleSuite (2–6 rows), these push ~10^5 rows through the REAL
  * executor path: ShuffleMapTask is Java-serialized into a LaunchTask and
  * executed via TaskRunner.run (same Ser round-trip + file writes the
  * cluster does), then reduce-side GroupedRDD/JoinedRDD pulls the files.
  * Reference results come from a single-threaded HashMap fold.
  */
class ShuffleLargeSuite extends AnyFunSuite:
  private def testSc(): SparkContext = new SparkContext("127.0.0.1", 17079)

  /** Write all map outputs for `dep` by running each map partition through
    * TaskRunner (exercises task serialization, not just ShuffleStore). */
  private def runMapsViaTaskRunner(
      parent: RDD[?],
      dep: ShuffleDependency[?, ?],
      stageId: Int,
      executorId: String
  ): Unit =
    parent.partitions.foreach { part =>
      val task = new ShuffleMapTask(0L, stageId, part.index, parent, dep)
      val msg = LaunchTask(0L, stageId, 0, part.index, task.payloadBytes)
      val res = TaskRunner.run(msg, executorId)
      assert(res.error.isEmpty, s"map task failed: ${res.error}")
    }

  test("reduceByKey over 200k skewed pairs matches single-threaded reference") {
    val sc = testSc()
    val N = 200000
    val DistinctKeys = 5000
    // Skewed: key0 appears every 100th row (~2% of data on one key).
    val rows: Seq[(String, Int)] = (0 until N).map { i =>
      val k = if i % 100 == 0 then "hot-key" else s"key${i % DistinctKeys}"
      (k, 1)
    }
    val parent = sc.parallelize(rows, 8)
    val grouped = parent.groupByKey(8)
    val dep = grouped.shuffleDep

    runMapsViaTaskRunner(parent, dep, stageId = 0, executorId = "test-exec")

    // Every reducer file set exists and total bytes look like real data.
    val totalBytes = (0 until 8).flatMap(m => (0 until 8).map(r => ShuffleStore.blockFile(dep.shuffleId, m, r)))
      .filter(_.exists()).map(_.length()).sum
    assert(totalBytes > 100000, s"suspiciously small shuffle output: $totalBytes bytes for $N rows")

    // Reduce side pull + sum, compared against reference fold.
    val reference = rows.groupBy(_._1).map { case (k, vs) => (k, vs.map(_._2).sum) }
    val ctx = new TaskContext(1, 0)
    val got = grouped.partitions
      .flatMap(p => grouped.compute(p, new TaskContext(1, p.index)))
      .map { case (k, vs) => (k, vs.sum) }.toMap
    assert(got == reference)
    assert(got("hot-key") == N / 100)
    // Keys key0, key100, ... (i % 5000 == 0 mod 100) only occur on rows that
    // become "hot-key", so they are absent: size comes from the reference.
    assert(got.size == reference.size)
    ShuffleStore.cleanup(dep.shuffleId)
  }

  test("join over 50k pairs per side matches reference") {
    val sc = testSc()
    val N = 50000
    val leftRows: Seq[(String, Int)] = (0 until N).map(i => (s"user${i % 8000}", i))
    val rightRows: Seq[(String, Int)] = (0 until N).map(i => (s"user${i % 8000}", i * 2))
    val left = sc.parallelize(leftRows, 8)
    val right = sc.parallelize(rightRows, 8)
    val joined = left.join(right, 8)
    // JoinedRDD holds two grouped sides; fetch their shuffle deps.
    val deps = new minispark.sched.DAGScheduler(null).collectShuffles(joined)
    assert(deps.length == 2)
    val ldep = deps.find(_.rdd eq left).getOrElse(deps(0))
    val rdep = deps.find(_.rdd eq right).getOrElse(deps(1))
    runMapsViaTaskRunner(left, ldep.asInstanceOf[ShuffleDependency[?, ?]], stageId = 0, "test-exec")
    runMapsViaTaskRunner(right, rdep.asInstanceOf[ShuffleDependency[?, ?]], stageId = 1, "test-exec")

    val got = joined.partitions
      .flatMap(p => joined.compute(p, new TaskContext(2, p.index))).toSeq
    // Reference: per key, left-values x right-values cartesian size.
    val lref = leftRows.groupBy(_._1).map { case (k, vs) => (k, vs.map(_._2)) }
    val rref = rightRows.groupBy(_._1).map { case (k, vs) => (k, vs.map(_._2)) }
    val refTotal = lref.keySet.intersect(rref.keySet).toSeq.map(k => lref(k).size.toLong * rref(k).size).sum
    val gotTotal = got.map { case (_, (vs, ws)) => vs.size.toLong * ws.size }.sum
    assert(gotTotal == refTotal)
    assert(got.size == 8000)
    ShuffleStore.cleanup(ldep.shuffleId)
    ShuffleStore.cleanup(rdep.shuffleId)
  }
