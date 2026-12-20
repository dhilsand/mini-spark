package minispark.driver

import minispark.core.SparkContext
import minispark.examples.Jobs
import minispark.util.Logging

/** DRIVER process entry point. Run in its OWN JVM:
  *   java -cp <fatjar> minispark.driver.DriverApp --job numbers --port 7077 --executors 2
  *   java -cp <fatjar> minispark.driver.DriverApp --job grep --port 7077 --executors 2
  *   java -cp <fatjar> minispark.driver.DriverApp --job wordcount --port 7077 --executors 2
  *   java -cp <fatjar> minispark.driver.DriverApp --job bigshuffle --port 7077 --executors 2
  *
  * Runs on: Driver JVM
  * Real Spark equivalent: User driver `main()` / `spark-submit` entrypoint
  *
  * == Design notes ==
  *
  * `main` is a thin orchestrator — parse args, start cluster, run job, shut
  * down — while the pipelines live in `examples/Jobs.scala`. Keeping business
  * logic out of `main` preserves testability and mirrors real Spark.
  *
  * `System.exit(1)` on failure is a contract with `run.sh`, CI, and any
  * supervisor. The `finally { sc.stop(); exit(0) }` block guarantees Netty's
  * non-daemon threads don't keep the JVM alive after the job finishes.
  *
  * The `Thread.sleep(2000)` before shutdown is a simple drain window so async
  * Netty writes and executor logs flush; a production system replaces this
  * with an explicit shutdown acknowledgment.
  *
  * Starts the Netty RPC server, waits for executors to register, then runs
  * the selected job (`--job numbers|grep|wordcount|bigshuffle`).
  */
object DriverApp:
  case class Conf(port: Int = 7077, executors: Int = 2, n: Int = 100, slices: Int = 4, job: String = "numbers")

  // Hand-rolled arg parsing, no CLI library, on purpose: four flags do not
  // justify a dependency. Every dependency is supply-chain surface, version-
  // conflict surface, and "why is this 40MB jar in our assembly" surface.
  // Pull in scopt the day flags grow features (subcommands, validation,
  // help text) — need, not anticipation, drives dependencies.
  def parseArgs(args: Array[String]): Conf =
    var c = Conf()
    var i = 0
    while i < args.length do
      args(i) match
        case "--port" => c = c.copy(port = args(i + 1).toInt); i += 2
        case "--executors" => c = c.copy(executors = args(i + 1).toInt); i += 2
        case "--n" => c = c.copy(n = args(i + 1).toInt); i += 2
        case "--slices" => c = c.copy(slices = args(i + 1).toInt); i += 2
        case "--job" => c = c.copy(job = args(i + 1)); i += 2
        case other => println(s"Unknown arg: $other"); i += 1
    c

  def main(args: Array[String]): Unit =
    Logging.role = "DRIVER"
    val conf = parseArgs(args)
    Logging.info("APP", s"Driver starting: port=${conf.port}, expecting ${conf.executors} executors, job=${conf.job}, n=${conf.n}, slices=${conf.slices}")
    Logging.info("APP", "Simplifying assumptions: localhost only, shared local shuffle files (no network fetch), no retry, driver pre-slices data")

    if conf.job != "numbers" && conf.job != "grep" && conf.job != "wordcount" && conf.job != "bigshuffle" then
      Logging.error("APP", s"Unknown job: ${conf.job}. Valid jobs: numbers, grep, wordcount, bigshuffle.")
      System.exit(1)

    val sc = new SparkContext("127.0.0.1", conf.port, appName = s"mini-spark-${conf.job}")
    try
      sc.start(expectedExecutors = conf.executors)
      // Plain println (not Logging): a grep-able block that survives tee
      // interleaving from 3 JVMs. Printed before sc.stop() so it shows
      // even if shutdown is slow.
      println("========================================")
      println("RESULTS")
      conf.job match
        case "numbers" =>
          val numbersResult = Jobs.numbers(sc, n = conf.n, slices = conf.slices)
          println(s"  numbers(1..${conf.n}): count=${numbersResult.count}, take(5)=${numbersResult.take5.mkString("[", ",", "]")}, sum=${numbersResult.sum}")
        case "grep" =>
          // Grep demo: input log is generated on the fly so the demo is
          // self-contained (no download, deterministic: exactly 3 ERROR lines).
          val samplePath = "logs/sample.log"
          writeSampleLog(samplePath)
          val grepResult = Jobs.grep(sc, samplePath, keyword = "ERROR", slices = conf.slices)
          println(s"  grep(ERROR): matching=${grepResult.matching}, lengths=${grepResult.lengths.mkString("[", ",", "]")}")
        case "wordcount" =>
          val samplePath = "logs/sample.log"
          writeSampleLog(samplePath)
          val wc = Jobs.wordCount(sc, samplePath, slices = conf.slices)
          println(s"  wordcount: totalWords=${wc.totalWords}, top5=${wc.top5.mkString("[", ",", "]")}")
        case "bigshuffle" =>
          // --n default (100) belongs to the numbers job; bigshuffle defaults
          // to 200k unless --n is passed explicitly.
          val n = if conf.n == 100 then 200000 else conf.n
          val r = Jobs.bigShuffle(sc, n = n, slices = conf.slices)
          println(s"  bigshuffle(n=$n): total=${r.total}, distinctKeys=${r.distinctKeys}, top3=${r.top3.mkString("[", ",", "]")} VERIFIED")
        case other =>
          // Unreachable: validated above, kept so match is exhaustive.
          Logging.error("APP", s"Unknown job: $other")
          System.exit(1)
      println("========================================")
      System.out.flush()

      Logging.info("APP", "All jobs done. Shutting down in 2s (gives executors time to flush)...")
      Thread.sleep(2000)
    catch
      case e: Throwable =>
        Logging.error("APP", s"Driver failed: ${e.getMessage}", e)
        System.exit(1)
    finally
      sc.stop()
      Logging.info("APP", "Driver stopped. Bye!")
      System.exit(0)

  // Self-contained demo data: the sample log is generated, not downloaded,
  // so the demo runs on a plane with no network. And it is SMALL and
  // DETERMINISTIC — exactly 3 ERROR lines — so a learner can hand-verify
  // the answer the cluster prints. Demos should be checkable by counting
  // on fingers; if your example needs a README to interpret its output,
  // shrink the example.
  private def writeSampleLog(path: String): Unit =
    val f = new java.io.File(path)
    f.getParentFile.mkdirs()
    val lines = Seq(
      "INFO server started on :8080",
      "INFO request /home 200",
      "ERROR connection timeout to db",
      "INFO request /about 200",
      "ERROR null pointer in handler",
      "INFO request /home 200",
      "WARN slow query 900ms",
      "ERROR disk almost full"
    )
    java.nio.file.Files.write(f.toPath, lines.mkString("\n").getBytes("UTF-8"))
    Logging.info("APP", s"Wrote sample log to $path (${lines.size} lines)")
