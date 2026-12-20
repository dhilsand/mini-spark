package minispark.core

import minispark.util.Ser

/** Wide transformations for pair RDDs. Each creates one shuffle (`join`: two).
  *
  * Runs on: Driver JVM (builds lazy shuffle RDD lineage)
  * Real Spark equivalent: org.apache.spark.rdd.PairRDDFunctions
  *
  * Default reducers = parent partitions (keeps parallelism stable without a
  * new knob). `distinct` = map to pairs + group + map keys back (one shuffle).
  *
  * Note on `reduceByKey`: here it is implemented as `groupByKey` + narrow
  * `map(vs.reduce(f))` for clarity — meaning every raw `(K, V)` pair is
  * shuffled to disk before reduction. Real Spark's `reduceByKey` adds a
  * **map-side combiner** that pre-aggregates per key inside each map task,
  * dramatically shrinking shuffle volume on skewed keys (see Learning
  * Exercise #2 in `README.md`).
  */
extension [K: scala.reflect.ClassTag, V: scala.reflect.ClassTag](rdd: RDD[(K, V)])
  def groupByKey(numReducers: Int | Null = null): GroupedRDD[K, V] =
    val n = if numReducers == null then rdd.numPartitions else numReducers.asInstanceOf[Int]
    Ser.checkSerializable(rdd.asInstanceOf[AnyRef], "groupByKey parent")
    new GroupedRDD[K, V](rdd, HashPartitioner(n), rdd.sc.newShuffleId())

  def reduceByKey(f: (V, V) => V, numReducers: Int | Null = null): RDD[(K, V)] =
    Ser.checkSerializable(f.asInstanceOf[AnyRef], "reduce function")
    val grouped = rdd.groupByKey(numReducers)
    grouped.map { case (k, vs) => (k, vs.reduce(f)) }

  def join[W: scala.reflect.ClassTag](other: RDD[(K, W)], numReducers: Int | Null = null): RDD[(K, (Seq[V], Seq[W]))] =
    val n1 = rdd.numPartitions
    val n2 = other.numPartitions
    val n = if numReducers == null then math.max(n1, n2) else numReducers.asInstanceOf[Int]
    val lg = new GroupedRDD[K, V](rdd, HashPartitioner(n), rdd.sc.newShuffleId())
    val rg = new GroupedRDD[K, W](other, HashPartitioner(n), other.sc.newShuffleId())
    new JoinedRDD[K, V, W](lg, rg)

extension [T: scala.reflect.ClassTag](rdd: RDD[T])
  def distinct(numReducers: Int | Null = null): RDD[T] =
    val pairs = rdd.map(x => (x, 1))
    val n = if numReducers == null then rdd.numPartitions else numReducers.asInstanceOf[Int]
    val grouped = new GroupedRDD[T, Int](pairs, HashPartitioner(n), rdd.sc.newShuffleId())
    grouped.map { case (k, _) => k }
