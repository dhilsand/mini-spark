package minispark.sched

import minispark.shuffle.MapStatus
import minispark.util.Logging

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

/** Driver-side registry: `shuffleId -> mapId -> MapStatus`.
  *
  * Runs on: Driver JVM
  * Real Spark equivalent: org.apache.spark.MapOutputTrackerMaster
  *
  * On localhost the reduce side reads files directly from the shared dir,
  * so the tracker is bookkeeping + logs (not on the read path). It still
  * enforces the stage barrier (every map finishes before reduces start) and
  * provides the seam where a future network block fetch would look up
  * owning executor locations.
  */
final class MapOutputTracker:
  private val table = new ConcurrentHashMap[(Int, Int), MapStatus]()

  def register(status: MapStatus): Unit =
    table.put((status.shuffleId, status.mapId), status)
    Logging.info("TRACKER", s"Registered $status")

  def registerAll(statuses: Seq[MapStatus]): Unit = statuses.foreach(register)

  def get(shuffleId: Int, mapId: Int): Option[MapStatus] =
    Option(table.get((shuffleId, mapId)))

  def getShuffle(shuffleId: Int): List[MapStatus] =
    table.entrySet().asScala.collect {
      case e if e.getKey._1 == shuffleId => e.getValue
    }.toList.sortBy(_.mapId)

  def containsShuffle(shuffleId: Int, numMaps: Int): Boolean =
    (0 until numMaps).forall(m => table.containsKey((shuffleId, m)))
