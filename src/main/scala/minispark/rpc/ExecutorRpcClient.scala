package minispark.rpc

import io.netty.bootstrap.Bootstrap
import io.netty.channel.*
import io.netty.channel.nio.NioEventLoopGroup
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioSocketChannel
import io.netty.handler.codec.serialization.{ClassResolvers, ObjectDecoder, ObjectEncoder}
import minispark.util.Logging

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{CompletableFuture, TimeUnit}

/** Netty client living in each executor process.
  *
  * Runs on: Executor JVM
  * Real Spark equivalent: org.apache.spark.rpc.netty.NettyRpcEnv (executor endpoint)
  *
  * == Design notes ==
  *
  * Notice this file imports no `minispark.core` or `minispark.sched` types:
  * the transport layer only moves messages and invokes the injected `onTask`
  * callback (`ExecutorApp` wires `TaskRunner.run` at the composition root).
  * That keeps networking unit-testable with a fake callback and decouples
  * RPC changes from task execution.
  *
  * On connect it sends `RegisterExecutor`, dispatches incoming `LaunchTask`
  * messages on a worker pool, and replies with `TaskResult`.
  */
final class ExecutorRpcClient(
    driverHost: String,
    driverPort: Int,
    executorId: String,
    cores: Int,
    onTask: LaunchTask => TaskResult
):
  @volatile private var group: EventLoopGroup | Null = null
  @volatile private var channel: Channel | Null = null
  private val registered = new CompletableFuture[Unit]()
  private val stopped = new AtomicBoolean(false)

  def awaitRegistered(timeoutMs: Long): Unit =
    registered.get(timeoutMs, TimeUnit.MILLISECONDS)

  def start(): Unit =
    val g: EventLoopGroup = new NioEventLoopGroup()
    group = g
    // Fresh handler per connection (same @Sharable rule as on the driver).
    val newHandler: ChannelInboundHandlerAdapter = new ChannelInboundHandlerAdapter:
      override def channelActive(ctx: ChannelHandlerContext): Unit =
        Logging.info("RPC", s"Connected to driver $driverHost:$driverPort — sending RegisterExecutor(id=$executorId, cores=$cores)")
        ctx.writeAndFlush(RegisterExecutor(executorId, "localhost", cores))

      override def channelRead(ctx: ChannelHandlerContext, msg: Any): Unit =
        msg match
          case ExecutorRegistered(id) =>
            Logging.info("RPC", s"RECV ExecutorRegistered(id=$id) — ready for tasks")
            registered.complete(())
          case task: LaunchTask =>
            Logging.info("RPC", s"RECV LaunchTask(taskId=${task.taskId}, job=${task.jobId}, stage=${task.stageId}, part=${task.partitionId}, bytes=${task.payloadSize})")
            // Never block the Netty I/O thread: it services heartbeats, acks,
            // and every in-flight task, so run compute on a worker pool.
            CompletableFuture
              .supplyAsync(() => onTask(task))
              .thenAccept((res: TaskResult) =>
                Logging.info("RPC", s"SEND TaskResult(taskId=${res.taskId}, bytes=${if res.resultBytes == null then 0 else res.resultBytes.length}, millis=${res.millis}, error=${res.error.getOrElse("none")})")
                ctx.writeAndFlush(res)
              )
          case other =>
            Logging.warn("RPC", s"RECV unknown message: $other")

      override def channelInactive(ctx: ChannelHandlerContext): Unit =
        // Fail fast so ExecutorApp's retry loop reconnects in ~2s instead of
        // waiting out the 60s registration timeout.
        if !registered.isDone then
          registered.completeExceptionally(new RuntimeException("Connection to driver lost before registration ack"))

      override def exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable): Unit =
        Logging.error("RPC", s"Connection error: ${cause.getMessage}")
        if !registered.isDone then
          registered.completeExceptionally(new RuntimeException(s"Connection to driver failed: ${cause.getMessage}"))
        ctx.close()

    val b = new Bootstrap()
    b.group(g)
      .channel(classOf[NioSocketChannel])
      .option(ChannelOption.SO_KEEPALIVE, true)
      .handler(new ChannelInitializer[SocketChannel]:
        override def initChannel(ch: SocketChannel): Unit =
          ch.pipeline().addLast(
            new ObjectEncoder(),
            new ObjectDecoder(256 * 1024 * 1024, ClassResolvers.cacheDisabled(getClass.getClassLoader)),
            newHandler
          )
      )
    val ch = b.connect(driverHost, driverPort).sync().channel()
    channel = ch
    Logging.info("RPC", s"Executor $executorId TCP connected, awaiting registration ack...")

    // Daemon heartbeat loop: (1) daemon so it never keeps the JVM alive,
    // (2) re-read @volatile `channel` each tick in case a reconnect replaced
    // it, (3) guard with `isActive` so closed channels don't spam errors.
    val hb = new Thread(() => {
      while !stopped.get() do
        try
          Thread.sleep(10_000)
          val c = channel
          if c != null && c.isActive then c.writeAndFlush(Heartbeat(executorId, System.currentTimeMillis()))
        catch case _: InterruptedException => ()
    }, s"heartbeat-$executorId")
    hb.setDaemon(true)
    hb.start()

  def stop(): Unit =
    stopped.set(true)
    try if channel != null then channel.close().sync() catch case _: Throwable => ()
    try if group != null then group.shutdownGracefully().sync() catch case _: Throwable => ()
