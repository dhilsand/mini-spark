package minispark.examples

import minispark.core.{SparkContext, *}
import minispark.util.Logging

/** Demo jobs run by DriverApp / run.sh.
  *
  * Runs on: Driver JVM (defines RDD recipes and triggers actions)
  *
  * Job 1 — numbers (narrow): parallelize(1..N) -> map(square) -> filter(even)
  * -> count + take(5) + reduce(sum). Shows lazy lineage + task fan-out.
  *
  * Job 2 — grep (narrow): textFile -> filter(contains) -> map(length) ->
  * count + collect. Classic log-grep pipeline without a shuffle.
  *
  * Job 3 — wordCount (shuffle): textFile -> flatMap(words) -> map((w, 1)) ->
  * reduceByKey(+). Exercises ShuffleMapStage + MapOutputTracker + ResultStage.
  *
  * Job 4 — bigShuffle (2 shuffles): 200k skewed (key, 1) pairs -> reduceByKey(+)
  * -> distinct, self-verified against a local driver-side reference.
  */
object Jobs:
  case class NumbersResult(count: Long, take5: Array[Int], sum: Int)
  case class GrepResult(matching: Long, lengths: Array[Int])

  def numbers(sc: SparkContext, n: Int = 100, slices: Int = 4): NumbersResult =
    Logging.info("APP", s"--- Job: numbers(1..$n, slices=$slices) ---")
    val base = sc.parallelize(1 to n, slices)
    Logging.info("APP", "Defined base RDD (LAZY — nothing computed yet)")

    val squares = base.map(x => x * x)
    val evens = squares.filter(x => x % 2 == 0)
    Logging.info("APP", s"Defined transforms (still lazy). Lineage:\n${evens.lineageString("  ")}")

    Logging.info("APP", ">>> ACTION count() — this triggers the distributed job")
    val c = evens.count()
    Logging.info("APP", s"<<< count result = $c")

    Logging.info("APP", ">>> ACTION take(5)")
    val sample = evens.take(5)
    Logging.info("APP", s"<<< take(5) = ${sample.mkString("[", ",", "]")}")

    Logging.info("APP", ">>> ACTION reduce(sum)")
    val sum = evens.reduce((a, b) => a + b)
    Logging.info("APP", s"<<< sum = $sum")

    NumbersResult(c, sample, sum)

  def grep(sc: SparkContext, path: String, keyword: String, slices: Int = 4): GrepResult =
    Logging.info("APP", s"--- Job: grep(file=$path, keyword=$keyword) ---")
    val lines = sc.textFile(path, slices)
    val hits = lines.filter(line => line.contains(keyword))
    val lengths = hits.map(line => line.length)
    Logging.info("APP", s"Lineage:\n${lengths.lineageString("  ")}")
    Logging.info("APP", ">>> ACTION count()")
    val c = hits.count()
    Logging.info("APP", s"<<< matching lines = $c")
    Logging.info("APP", ">>> ACTION collect() on lengths")
    val lens = lengths.collect().sorted
    Logging.info("APP", s"<<< line lengths = ${lens.mkString("[", ",", "]")}")

    GrepResult(c, lens)

  case class WordCountResult(totalWords: Long, top5: Array[(String, Int)])

  /** Shuffle demo: textFile -> flatMap(words) -> map((w,1)) -> reduceByKey(+) */
  def wordCount(sc: SparkContext, path: String, slices: Int = 4): WordCountResult =
    Logging.info("APP", s"--- Job: wordCount(file=$path, slices=$slices) ---")
    val lines = sc.textFile(path, slices)
    val words = lines.flatMap(line => line.split("\\s+").filter(_.nonEmpty))
    val pairs = words.map(w => (w.toLowerCase, 1))
    val counts = pairs.reduceByKey((a, b) => a + b)
    Logging.info("APP", s"Lineage:\n${counts.lineageString("  ")}")
    Logging.info("APP", ">>> ACTION collect() on word counts (triggers shuffle)")
    val collected = counts.collect().sortBy { case (w, c) => (-c, w) }
    Logging.info("APP", s"<<< wordCount top=${collected.take(5).mkString(",")}")
    WordCountResult(collected.map(_._2.toLong).sum, collected.take(5))

  case class BigShuffleResult(total: Long, distinctKeys: Int, top3: Array[(String, Int)])

  /** Large multi-JVM shuffle scenario for run.sh (NOT a unit test).
    * 200k skewed (key, 1) pairs -> reduceByKey(+) -> distinct check.
    * Self-verifying: folds a local reference on the driver and throws on
    * any mismatch, so a wrong cluster result fails loudly (exit 1).
    */
  def bigShuffle(sc: SparkContext, n: Int = 200000, slices: Int = 8): BigShuffleResult =
    Logging.info("APP", s"--- Job: bigShuffle(n=$n, slices=$slices) ---")
    val rows: Seq[(String, Int)] = (0 until n).map { i =>
      val k = if i % 100 == 0 then "hot-key" else s"key${i % 5000}"
      (k, 1)
    }
    val reference = rows.groupBy(_._1).map { case (k, vs) => (k, vs.map(_._2).sum) }

    val base = sc.parallelize(rows, slices)
    val counts = base.reduceByKey((a, b) => a + b, slices)
    Logging.info("APP", s"Lineage:\n${counts.lineageString("  ")}")
    Logging.info("APP", ">>> ACTION collect() on counts (shuffle 1: group + sum)")
    val got = counts.collect().toMap
    require(got == reference, s"reduceByKey mismatch: got ${got.size} keys, expected ${reference.size}")
    Logging.info("APP", s"<<< reduceByKey verified: ${got.size} keys, total=${got.values.sum}")

    Logging.info("APP", ">>> ACTION distinct on keys (shuffle 2)")
    val keys = sc.parallelize(got.keys.toSeq, slices)
    val distinctKeys = keys.distinct(slices).collect()
    require(distinctKeys.toSet.size == reference.size, s"distinct mismatch: ${distinctKeys.length} vs ${reference.size}")

    val top3 = got.toArray.sortBy { case (k, c) => (-c, k) }.take(3)
    Logging.info("APP", s"<<< bigShuffle top3=${top3.mkString(",")}")
    BigShuffleResult(got.values.sum.toLong, distinctKeys.length, top3)
