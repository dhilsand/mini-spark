package minispark.scratch

import minispark.core.{RDD, SparkContext}
import minispark.sched.TaskContext

/** Scratch playground — try Scala code / RDDs WITHOUT the cluster.
  *
  * Runs on: Local single JVM (no Netty cluster)
  *
  * Why this shape?
  *  - No `sc.start()`, no Netty, no executors. We construct a SparkContext
  *    only for RDD ids (bogus port, never started) and call `compute`
  *    directly per partition — same trick as `RddSuite`.
  *  - To use any other class, just import it and call it here.
  *
  * Run with:
  *   sbt "runMain minispark.scratch.Scratch"
  */
object Scratch:

  def main(args: Array[String]): Unit =
    // Bogus port on purpose — never call sc.start(), so nothing binds.
    val sc = new SparkContext("127.0.0.1", 17077, appName = "scratch")
    val ctx = new TaskContext(0, 0)

    // Example 1: parallelize + transforms, computed locally.
    val base: RDD[Int] = sc.parallelize(1 to 10, 3)
    val rdd = base.map(_ * 2).filter(_ % 4 == 0)

    println(s"Lineage:\n${rdd.lineageString("  ")}")

    val perPartition = rdd.partitions.map(p => rdd.compute(p, ctx).toList)
    perPartition.zipWithIndex.foreach { case (elems, i) =>
      println(s"partition $i: ${elems.mkString(",")}")
    }
    val all = perPartition.flatten.sorted
    println(s"all sorted: ${all.mkString("[", ",", "]")}")

    // Example 2: try your own code here — import any class and use it.
    // e.g.:
    //   import minispark.examples.Jobs
    //   val res = Jobs.numbers(sc, n = 20, slices = 2)  // NOTE: Jobs.* needs a
    //   running cluster (sc.start + executors), so keep cluster jobs in
    //   DriverApp/run.sh and keep pure RDD.compute experiments here.
