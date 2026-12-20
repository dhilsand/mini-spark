package minispark.core

/** A partition is the unit of parallelism (one task per partition), failure
  * recovery (recompute one slice, not the dataset), and scheduling (assign
  * partitions to executors).
  *
  * Runs on: Both (handles planned on Driver JVM; resolved in compute() on Executor JVM)
  * Real Spark equivalent: org.apache.spark.Partition
  *
  * == Design notes ==
  *
  * The driver assigns work ("executor-1, compute partition 2 of RDD 5") but
  * should not carry unnecessary data. So a `Partition` is a lightweight handle
  * carrying `index` — the control-plane/data-plane split that runs through
  * this entire codebase. Locality hints belong on `RDD.preferredLocations`,
  * not on the partition handle.
  *
  * `extends Serializable` lives on the base trait because partitions travel
  * inside serialized task payloads.
  */
trait Partition extends Serializable:
  def index: Int

/** Driver-side handle for a slice of an in-memory collection.
  *
  * Why a `case class` HERE but plain classes for Dependencies? Because here
  * we genuinely use what case classes buy: `compute` pattern-matches on
  * the partition type (`case p: ParallelPartition`), and tests compare
  * partitions structurally. The rule of thumb: reach for case classes when
  * you match on or compare the shape; skip them when identity is enough.
  * Different files, different choices — each justified by its use site.
  */
final case class ParallelPartition[T](index: Int, values: Seq[T]) extends Partition

/** Handle for a slice of a text file (lines already split on the driver).
  *
  * Kept separate from `ParallelPartition[String]` because provenance differs:
  * one lives in driver memory, the other comes from a file that must remain
  * re-readable on failure. If `TextPartition` later switches to
  * `(path, offset, length)` splits, the change stays local here.
  *
  * Simplifying assumption: the driver reads and slices the file; real Spark
  * lets executors read blocks directly from distributed storage.
  */
final case class TextPartition(index: Int, lines: Seq[String]) extends Partition
