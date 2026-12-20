package minispark.shuffle

import minispark.util.{Logging, Ser}

import java.io.File
import java.nio.file.Files

/** Local-file shuffle store holding map-output blocks.
  *
  * Runs on: Executor JVM (map writes & reduce reads)
  * Real Spark equivalent: org.apache.spark.shuffle.IndexShuffleBlockResolver,
  * MapStatus, ShuffleBlockId
  *
  * Layout (shared localhost dir, visible to all executor JVMs on this host):
  *   $tmp/mini-spark-shuffle/shuffle_<id>/map_<m>_reduce_<r>.data
  * Each file = Ser.toBytes(Seq[(Any, Any)]) for one (map, reduce) pair.
  *
  * Localhost simplification (documented): real Spark fetches blocks over the
  * network from the owning executor. On localhost every executor shares the
  * filesystem, so "pull" collapses to "read my reduce slice from the shared
  * dir". The stage ordering (maps finish before reduces start) is still
  * enforced by DAGScheduler, and MapOutputTracker still records locations —
  * a future network fetch only changes `readReduceSlice`, not the scheduler.
  */
object ShuffleStore:
  def baseDir: File =
    val root = new File(System.getProperty("java.io.tmpdir"), "mini-spark-shuffle")
    root.mkdirs()
    root

  def shuffleDir(shuffleId: Int): File =
    val d = new File(baseDir, s"shuffle_$shuffleId")
    d.mkdirs()
    d

  def blockFile(shuffleId: Int, mapId: Int, reduceId: Int): File =
    new File(shuffleDir(shuffleId), s"map_${mapId}_reduce_${reduceId}.data")

  /** Write one map partition's buckets (indexed by reduceId). Returns byte sizes. */
  def writeMapOutput(shuffleId: Int, mapId: Int, buckets: Array[Seq[(Any, Any)]]): Array[Long] =
    buckets.zipWithIndex.map { case (rows, reduceId) =>
      val f = blockFile(shuffleId, mapId, reduceId)
      val bytes = Ser.toBytes(rows.asInstanceOf[AnyRef])
      Files.write(f.toPath, bytes)
      bytes.length.toLong
    }

  /** Read a single (map, reduce) block; missing file = empty (no keys hashed here). */
  def readBlock(shuffleId: Int, mapId: Int, reduceId: Int): Seq[(Any, Any)] =
    val f = blockFile(shuffleId, mapId, reduceId)
    if !f.exists() then return Seq.empty
    val bytes = Files.readAllBytes(f.toPath)
    if bytes.isEmpty then Seq.empty
    else Ser.fromBytes[Seq[(Any, Any)]](bytes)

  /** Pull: read my reduce slice across all map outputs. */
  def readReduceSlice(shuffleId: Int, numMaps: Int, reduceId: Int): Seq[(Any, Any)] =
    val buf = scala.collection.mutable.ArrayBuffer.empty[(Any, Any)]
    var m = 0
    while m < numMaps do
      buf ++= readBlock(shuffleId, m, reduceId)
      m += 1
    buf.toSeq

  def cleanup(shuffleId: Int): Unit =
    val d = new File(baseDir, s"shuffle_$shuffleId")
    if d.exists() then
      d.listFiles().foreach(_.delete())
      d.delete()
    Logging.info("SHUFFLE", s"Cleaned shuffle_$shuffleId")

/** Location record for one finished map task. Returned as TaskResult payload. */
final case class MapStatus(
    shuffleId: Int,
    mapId: Int,
    executorId: String,
    sizes: Array[Long]
) extends Serializable:
  def numReducers: Int = sizes.length
  override def toString: String =
    s"MapStatus(shuffle=$shuffleId, map=$mapId, exec=$executorId, bytes=${sizes.sum})"

/** Block identifier for fetch RPC / file lookup. */
final case class ShuffleBlockId(shuffleId: Int, mapId: Int, reduceId: Int) extends Serializable:
  override def toString: String = s"shuffle_${shuffleId}/map_${mapId}_reduce_${reduceId}"
