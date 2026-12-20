package minispark

import org.scalatest.funsuite.AnyFunSuite
import minispark.core.*
import minispark.sched.TaskContext
import minispark.util.Ser

/** Unit tests that run WITHOUT the cluster (pure local compute).
  * They verify the RDD abstraction itself: lineage, compute chaining,
  * and that RDDs + closures survive a serialization round-trip
  * (the same trip they take driver -> executor over Netty).
  */
class RddSuite extends AnyFunSuite:
  // A SparkContext is only needed for RDD ids here; use a bogus port and
  // never call start() so no Netty server binds during tests.
  private def testSc(): SparkContext = new SparkContext("127.0.0.1", 17077)

  test("parallelize slices data into N partitions") {
    val sc = testSc()
    val rdd = sc.parallelize(1 to 10, 3)
    assert(rdd.numPartitions == 3)
    val ctx = new TaskContext(0, 0)
    val all = rdd.partitions.flatMap(p => rdd.compute(p, ctx)).sorted
    assert(all.toSeq == (1 to 10))
  }

  test("map/filter/flatMap chain computes correctly") {
    val sc = testSc()
    val rdd = sc.parallelize(1 to 10, 2).map(_ * 2).filter(_ % 4 == 0).flatMap(x => Seq(x, -x))
    val ctx = new TaskContext(0, 0)
    val all = rdd.partitions.flatMap(p => rdd.compute(p, ctx)).sorted
    assert(all.toSeq == Seq(-20, -16, -12, -8, -4, 4, 8, 12, 16, 20))
  }

  test("lineage tracks dependencies like Spark") {
    val sc = testSc()
    val base = sc.parallelize(1 to 4, 2)
    val mapped = base.map(_ + 1)
    assert(mapped.dependencies.head.isInstanceOf[OneToOneDependency[?]])
    assert(mapped.dependencies.head.rdd eq base)
    val s = mapped.lineageString()
    assert(s.contains("ParallelCollection"), s"lineage was: $s")
    assert(s.contains("Mapped"), s"lineage was: $s")
  }

  test("RDD lineage + closure survive serialization round-trip") {
    val sc = testSc()
    val rdd = sc.parallelize(1 to 6, 2).map(x => x * 10).filter(_ > 20)
    val bytes = Ser.toBytes(rdd)
    assert(bytes.length > 0)
    val back = Ser.fromBytes[RDD[Int]](bytes)
    val ctx = new TaskContext(0, 0)
    val all = back.partitions.flatMap(p => back.compute(p, ctx)).sorted
    assert(all.toSeq == Seq(30, 40, 50, 60))
  }

  test("non-serializable closure is rejected with a clear error") {
    val sc = testSc()
    // A closure capturing a Thread (not serializable) must fail.
    val t = new Thread()
    val f: Int => Int = x => x + t.hashCode()
    assertThrows[IllegalArgumentException] {
      sc.parallelize(1 to 3, 1).map(f)
    }
  }
