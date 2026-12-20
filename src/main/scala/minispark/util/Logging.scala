package minispark.util

import java.time.LocalTime
import java.time.format.DateTimeFormatter

/** Tiny logger so every line shows WHO is talking.
  *
  * Runs on: Both (Driver JVM and Executor JVM)
  *
  * Real Spark uses log4j/slf4j. We use plain println with a timestamp,
  * a process role (DRIVER / EXECUTOR-1) and a tag (DAG / SCHED / RPC / TASK / RDD)
  * so you can follow "driver sends task -> executor runs partition" in the terminal.
  */
object Logging:
  private val fmt = DateTimeFormatter.ofPattern("HH:mm:ss.SSS")

  /** Set once at process startup, e.g. "DRIVER" or "EXECUTOR-1". */
  @volatile var role: String = "UNKNOWN"

  def info(tag: String, msg: String): Unit = synchronized {
    val ts = LocalTime.now().format(fmt)
    val thread = Thread.currentThread().getName
    println(s"[$ts] [$role] [$tag] $msg (thread=$thread)")
  }

  def warn(tag: String, msg: String): Unit = info(s"$tag/WARN", msg)

  def error(tag: String, msg: String, e: Throwable | Null = null): Unit = synchronized {
    info(s"$tag/ERROR", msg)
    if e != null then e.printStackTrace(System.out)
  }
