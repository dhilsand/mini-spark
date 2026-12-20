package minispark.executor

import minispark.rpc.ExecutorRpcClient
import minispark.util.Logging

/** EXECUTOR process entry point. Run one per JVM (e.g. 2 executors = 2 JVMs):
  *   java -cp <fatjar> minispark.executor.ExecutorApp --driver-port 7077 --executor-id executor-1
  *
  * Runs on: Executor JVM
  * Real Spark equivalent: org.apache.spark.executor.CoarseGrainedExecutorBackend
  *
  * == Design notes ==
  *
  * The executor is intentionally stateless and dumb: all planning (lineage,
  * stage cuts, task assignment) lives on the driver. Executors dial home,
  * announce their cores, and run whatever `LaunchTask` arrives. That
  * asymmetry is why workers scale trivially without consensus.
  *
  * Startup order between driver and executors is never guaranteed, so
  * registration retries with backoff (bounded to 30 attempts so a bad port
  * fails loudly). Each attempt creates and disposes a fresh `ExecutorRpcClient`
  * because Netty `EventLoopGroup`s cannot be reused after shutdown.
  */
object ExecutorApp:
  case class Conf(driverHost: String = "127.0.0.1", driverPort: Int = 7077, executorId: String = "executor-1", cores: Int = 2)

  def parseArgs(args: Array[String]): Conf =
    var c = Conf()
    var i = 0
    while i < args.length do
      args(i) match
        case "--driver-host" => c = c.copy(driverHost = args(i + 1)); i += 2
        case "--driver-port" => c = c.copy(driverPort = args(i + 1).toInt); i += 2
        case "--executor-id" => c = c.copy(executorId = args(i + 1)); i += 2
        case "--cores" => c = c.copy(cores = args(i + 1).toInt); i += 2
        case other => println(s"Unknown arg: $other"); i += 1
    c

  def main(args: Array[String]): Unit =
    val conf = parseArgs(args)
    // Identity FIRST, speech second: the role tags every subsequent log
    // line, and in a 3-terminal cluster those tags are the only way to tell
    // whose words you are reading. Set it before the first log call —
    // logging before identity is established produces orphan lines.
    Logging.role = conf.executorId.toUpperCase
    Logging.info("APP", s"Executor starting: id=${conf.executorId}, cores=${conf.cores}, driver=${conf.driverHost}:${conf.driverPort}")

    // Retry loop: the executor may start before the driver is listening
    // (real Spark executors also retry registration).
    var attempt = 0
    var connected = false
    var client: ExecutorRpcClient | Null = null
    while !connected && attempt < 30 do
      attempt += 1
      try
        client = new ExecutorRpcClient(
          conf.driverHost,
          conf.driverPort,
          conf.executorId,
          conf.cores,
          taskMsg => TaskRunner.run(taskMsg, conf.executorId)
        )
        client.start()
        client.awaitRegistered(60_000)
        connected = true
      catch
        case e: Throwable =>
          Logging.warn("APP", s"Registration attempt $attempt/30 failed (${e.getMessage}) — retrying in 2s...")
          try if client != null then client.stop() catch case _: Throwable => ()
          Thread.sleep(2000)

    if !connected then
      Logging.error("APP", "Could not register with driver after 30 attempts. Exiting.")
      System.exit(1)

    Logging.info("APP", s"Executor ${conf.executorId} registered and serving tasks. Kill with Ctrl-C / kill when driver exits.")
    // Park the main thread forever so the process stays alive serving tasks
    // until killed (`CountDownLatch(1).await()` expresses the same intent).
    try
      // Block forever; driver shutdown closes the channel and run.sh kills us.
      Thread.currentThread().join()
    catch
      case e: Throwable =>
        Logging.error("APP", s"Executor failed: ${e.getMessage}", e)
        System.exit(1)
