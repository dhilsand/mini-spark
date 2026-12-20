package minispark.rpc

import io.netty.bootstrap.ServerBootstrap
import io.netty.channel.*
import io.netty.channel.nio.NioEventLoopGroup
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioServerSocketChannel
import io.netty.handler.codec.serialization.{ClassResolvers, ObjectDecoder, ObjectEncoder}
import minispark.util.Logging

import java.util.concurrent.{CompletableFuture, ConcurrentHashMap}
import scala.jdk.CollectionConverters.*

/** Netty server living in the driver process.
  *
  * Runs on: Driver JVM
  * Real Spark equivalent: org.apache.spark.rpc.netty.NettyRpcEnv (driver endpoint)
  *
  * == Design notes ==
  *
  * Holds two `ConcurrentHashMap`s: `executorChannels` (active executors) and
  * `pendingTasks` (in-flight futures). Using lock-free concurrent maps keeps
  * Netty I/O threads from stalling behind scheduler locks (which would delay
  * heartbeats and task completions).
  *
  * Each task's `CompletableFuture` bridges async Netty arrival to the
  * scheduler's blocking wait. `TaskScheduler` must always call
  * `registerPendingTask` BEFORE `sendLaunchTask` so a fast reply can never
  * arrive before its waiter exists.
  *
  * Responsibilities:
  *  - accept executor registrations (`RegisterExecutor` -> `ExecutorRegistered`)
  *  - route `TaskResult` messages back to per-task `CompletableFuture`s
  *  - expose `sendLaunchTask()` used by `TaskScheduler`
  */
final class DriverRpcServer(host: String, port: Int):

  private val executorChannels = new ConcurrentHashMap[String, Channel]()
  private val pendingTasks = new ConcurrentHashMap[Long, CompletableFuture[TaskResult]]()

  @volatile private var bossGroup: EventLoopGroup | Null = null
  @volatile private var workerGroup: EventLoopGroup | Null = null
  @volatile private var serverChannel: Channel | Null = null

  def registeredExecutors: List[String] = executorChannels.keys().asScala.toList.sorted

  def registerPendingTask(taskId: Long, f: CompletableFuture[TaskResult]): Unit =
    pendingTasks.put(taskId, f)

  def failPendingTask(taskId: Long, err: String): Unit =
    Option(pendingTasks.remove(taskId)).foreach(_.completeExceptionally(new RuntimeException(err)))

  def failAllPending(err: String): Unit =
    val it = pendingTasks.entrySet().iterator()
    while it.hasNext do
      val e = it.next()
      it.remove()
      e.getValue.completeExceptionally(new RuntimeException(err))

  /** A FRESH handler per connection. Netty forbids sharing one handler
    * instance across channels unless it is @Sharable — reusing a single
    * `val` here rejects the 2nd executor with ChannelPipelineException.
    * (This exact bug bit us on the first cluster run.)
    */
  private def newChannelHandler(): ChannelInboundHandlerAdapter =
    new ChannelInboundHandlerAdapter:
      override def channelRead(ctx: ChannelHandlerContext, msg: Any): Unit =
        msg match
          case reg: RegisterExecutor =>
            Logging.info("RPC", s"RECV RegisterExecutor(id=${reg.executorId}, host=${reg.host}, cores=${reg.cores}) from ${ctx.channel().remoteAddress()}")
            executorChannels.put(reg.executorId, ctx.channel())
            Logging.info("RPC", s"Executor ${reg.executorId} registered. Total: ${executorChannels.size()} [${registeredExecutors.mkString(",")}]")
            ctx.writeAndFlush(ExecutorRegistered(reg.executorId))
            Logging.info("RPC", s"SEND ExecutorRegistered(id=${reg.executorId})")
          case res: TaskResult =>
            val errStr = res.error.getOrElse("none")
            Logging.info("RPC", s"RECV TaskResult(taskId=${res.taskId}, executor=${res.executorId}, bytes=${if res.resultBytes == null then 0 else res.resultBytes.length}, millis=${res.millis}, error=$errStr)")
            Option(pendingTasks.remove(res.taskId)) match
              case Some(f) => f.complete(res)
              case None => Logging.warn("RPC", s"No pending future for taskId=${res.taskId} (duplicate/late result?)")
          case hb: Heartbeat =>
            Logging.info("RPC", s"RECV Heartbeat(executor=${hb.executorId})")
          case other =>
            Logging.warn("RPC", s"RECV unknown message: $other")

      override def channelInactive(ctx: ChannelHandlerContext): Unit =
        // Remove by CHANNEL identity, not executor id: a reconnecting
        // executor arrives on a NEW channel, and keying removal on the id
        // would evict its fresh registration. Identity follows the
        // connection, names follow the process — don't confuse the two.
        executorChannels.entrySet().removeIf(e => e.getValue == ctx.channel())
        Logging.warn("RPC", s"Channel closed: ${ctx.channel().remoteAddress()}. Remaining executors: [${registeredExecutors.mkString(",")}]")
        // No task retry: fail in-flight tasks fast instead of hanging the job forever.
        failAllPending(s"An executor disconnected (remaining: [${registeredExecutors.mkString(",")}]). No task retry configured — job aborted.")

      override def exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable): Unit =
        Logging.error("RPC", s"Channel error: ${cause.getMessage}", cause)
        ctx.close()

  def start(): Unit =
    val boss: EventLoopGroup = new NioEventLoopGroup(1)
    val worker: EventLoopGroup = new NioEventLoopGroup()
    bossGroup = boss
    workerGroup = worker
    val b = new ServerBootstrap()
    b.group(boss, worker)
      .channel(classOf[NioServerSocketChannel])
      .childHandler(new ChannelInitializer[SocketChannel]:
        override def initChannel(ch: SocketChannel): Unit =
          ch.pipeline().addLast(
            new ObjectEncoder(),
            new ObjectDecoder(256 * 1024 * 1024, ClassResolvers.cacheDisabled(getClass.getClassLoader)),
            newChannelHandler() // fresh instance per connection!
          )
      )
      .option(ChannelOption.SO_BACKLOG, 128)
      .childOption(ChannelOption.SO_KEEPALIVE, true)

    val ch = b.bind(host, port).sync().channel()
    serverChannel = ch
    Logging.info("RPC", s"Driver RPC server listening on $host:$port")

  /** Round-robin target selection happens in TaskScheduler; this just sends.
    *
    * Returns `Boolean` instead of throwing so the transport reports delivery
    * failure while the scheduler owns recovery policy (fail fast vs. retry).
    */
  def sendLaunchTask(executorId: String, msg: LaunchTask): Boolean =
    val ch = executorChannels.get(executorId)
    if ch == null || !ch.isActive then
      Logging.warn("RPC", s"Cannot SEND LaunchTask(taskId=${msg.taskId}) — executor $executorId has no active channel")
      false
    else
      Logging.info(
        "RPC",
        s"SEND LaunchTask(taskId=${msg.taskId}, job=${msg.jobId}, stage=${msg.stageId}, part=${msg.partitionId}, bytes=${msg.payloadSize}) -> $executorId"
      )
      ch.writeAndFlush(msg)
      true

  // Swallow per-step exceptions during LIFO teardown so cleanup never masks
  // an earlier failure.
  def stop(): Unit =
    Logging.info("RPC", "Shutting down driver RPC server")
    try if serverChannel != null then serverChannel.close().sync() catch case _: Throwable => ()
    try if bossGroup != null then bossGroup.shutdownGracefully().sync() catch case _: Throwable => ()
    try if workerGroup != null then workerGroup.shutdownGracefully().sync() catch case _: Throwable => ()
