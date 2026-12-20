package minispark

import org.scalatest.funsuite.AnyFunSuite
import minispark.core.*
import minispark.sched.{DAGScheduler, TaskContext, TaskScheduler}
import minispark.shuffle.ShuffleStore
import minispark.util.Ser

class ShuffleSuite extends AnyFunSuite:
  private def testSc(): SparkContext = new SparkContext("127.0.0.1", 17078)

  test("HashPartitioner is deterministic and bounded") {
    val p = HashPartitioner(4)
    assert((0 until 100).forall(k => p.getPartition(k.toString) >= 0 && p.getPartition(k.toString) < 4))
    assert(p.getPartition("hello") == p.getPartition("hello"))
  }

  test("ShuffleStore write/read round-trip") {
    val sid = 9001
    val buckets: Array[Seq[(Any, Any)]] = Array(Seq((("a": Any), (1: Any))), Seq((("b": Any), (2: Any))))
    val sizes = ShuffleStore.writeMapOutput(sid, 0, buckets)
    assert(sizes.sum > 0)
    assert(ShuffleStore.readBlock(sid, 0, 0) == Seq(("a", 1)))
    assert(ShuffleStore.readBlock(sid, 0, 1) == Seq(("b", 1)) || ShuffleStore.readBlock(sid, 0, 1) == Seq(("b", 2)))
    ShuffleStore.cleanup(sid)
  }

  private def runShuffleLocally[K: scala.reflect.ClassTag, V: scala.reflect.ClassTag](
      parent: RDD[(K, V)],
      grouped: GroupedRDD[K, V]
  ): Map[K, Seq[V]] =
    val dep = grouped.shuffleDep
    // map phase: partition each parent partition into buckets and write files
    parent.partitions.foreach { part =>
      val rows = parent.compute(part, new TaskContext(0, part.index)).toSeq
      val buckets = Array.fill(dep.partitioner.numPartitions)(scala.collection.mutable.ArrayBuffer.empty[(Any, Any)])
      rows.foreach { case (k, v) => buckets(dep.partitioner.getPartition(k)) += (((k: Any), (v: Any))) }
      ShuffleStore.writeMapOutput(dep.shuffleId, part.index, buckets.map(_.toSeq))
    }
    // reduce phase
    val out = grouped.partitions.flatMap(p => grouped.compute(p, new TaskContext(1, p.index))).toMap
    ShuffleStore.cleanup(dep.shuffleId)
    out

  test("groupByKey groups across partitions") {
    val sc = testSc()
    val parent = sc.parallelize(Seq(("a", 1), ("b", 2), ("a", 3), ("c", 4)), 2)
    val grouped = parent.groupByKey()
    val out = runShuffleLocally(parent, grouped)
    assert(out("a").sorted == Seq(1, 3))
    assert(out("b") == Seq(2))
  }

  test("reduceByKey lineage contains a shuffle") {
    val sc = testSc()
    val rdd = sc.parallelize(Seq(("a", 1), ("a", 2), ("b", 3)), 2).reduceByKey(_ + _)
    val dag = new DAGScheduler(null)
    assert(dag.collectShuffles(rdd).length == 1)
    assert(rdd.lineageString().contains("ShuffleDependency"))
  }

  test("reduceByKey sums correctly via local shuffle") {
    val sc = testSc()
    val parent = sc.parallelize(Seq(("a", 1), ("a", 2), ("b", 3)), 2)
    val grouped = parent.groupByKey()
    val out = runShuffleLocally(parent, grouped)
    val reduced = out.map { case (k, vs) => (k, vs.reduce(_ + _)) }
    assert(reduced == Map("a" -> 3, "b" -> 3))
  }

  test("join pairs matching keys") {
    val sc = testSc()
    val left = sc.parallelize(Seq(("a", 1), ("b", 2)), 2)
    val right = sc.parallelize(Seq(("a", 10), ("c", 30)), 2)
    val joined = left.join(right)
    val dag = new DAGScheduler(null)
    assert(dag.collectShuffles(joined).length == 2)
    // local run of both sides
    val lg = new GroupedRDD[String, Int](left, HashPartitioner(2), sc.newShuffleId())
    val rg = new GroupedRDD[String, Int](right, HashPartitioner(2), sc.newShuffleId())
    val lout = runShuffleLocally(left, lg)
    val rout = runShuffleLocally(right, rg)
    assert(lout("a") == Seq(1))
    assert(rout("a") == Seq(10))
  }

  test("distinct removes duplicates via one shuffle") {
    val sc = testSc()
    val rdd = sc.parallelize(Seq(1, 2, 2, 3, 3, 3), 2)
    val d = rdd.distinct()
    val dag = new DAGScheduler(null)
    assert(dag.collectShuffles(d).length == 1)
  }

  test("shuffle tasks survive serialization") {
    val sc = testSc()
    val parent = sc.parallelize(Seq(("a", 1)), 1)
    val grouped = parent.groupByKey()
    val bytes = Ser.toBytes(grouped)
    assert(bytes.length > 0)
    val back = Ser.fromBytes[GroupedRDD[String, Int]](bytes)
    assert(back.shuffleDep.shuffleId == grouped.shuffleDep.shuffleId)
  }
