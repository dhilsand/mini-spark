package minispark.util

import java.io.*

/** Java-serialization helpers — canonical note on the two-plane model.
  *
  * Runs on: Both (Driver JVM serializes tasks; Executor JVM deserializes tasks and serializes results)
  * Real Spark equivalent: org.apache.spark.serializer.JavaSerializer / KryoSerializer
  *
  * Real Spark ships tasks (RDD lineage + user closures) from driver to
  * executors by serializing them. We do the same with plain
  * `ObjectOutputStream`, and log the byte size so you see closure cost.
  *
  * == What these bytes actually contain (and what they DON'T) ==
  *
  * A common misconception: "the function is sent to the other machine,"
  * as if compiled code travels in the packet. It does not. Java
  * serialization writes an object's CLASS DESCRIPTORS (fully qualified
  * class names, field names and types) plus its FIELD VALUES — never
  * bytecode, never method bodies. The bytes say "an instance of
  * minispark.core.MappedRDD whose `f` field holds an instance of
  * com.example.Jobs$$anon$1 whose captured `threshold` is 5" — a recipe of
  * pointers plus data. The compiled logic those names POINT TO must already
  * exist on the receiving JVM, resolved through its ClassLoader at
  * readObject time (see fromBytes below). So there are always TWO planes:
  * heavy bytecode, distributed ONCE (in real Spark, jars served over HTTP
  * and loaded into a per-executor custom ClassLoader; in mini-spark, the
  * fat jar that run.sh puts on every JVM's classpath), and the lightweight
  * per-task envelope produced here — names plus captured values — which is
  * the only thing that travels per task. When a task packet is 2KB, that
  * is the envelope; the megabytes of code arrived earlier, once.
  *
  * Rule for learners: everything inside a task — the RDD chain and the
  * user function `f` — must be Serializable. Don't capture SparkContext,
  * sockets, or other non-serializable objects in `map`/`filter` closures.
  */
object Ser:
  def toBytes(o: AnyRef): Array[Byte] =
    val bos = new ByteArrayOutputStream()
    val oos = new ObjectOutputStream(bos)
    oos.writeObject(o)
    oos.flush()
    oos.close()
    bos.toByteArray

  def fromBytes[T](bytes: Array[Byte]): T =
    // THE receive side of the two-plane model: readObject looks up each
    // class name in the envelope against the LOCAL classpath — it does not
    // download code. If the executor's ClassLoader cannot resolve a name
    // (ClassNotFoundException), the class was never distributed and no
    // envelope can save you: that is a deployment bug, not a serialization
    // bug. Hence the fallback below to the context classloader (Netty's
    // decoder and our fat jar may disagree about which loader is "current").
    // Real Spark answers the same failure with a per-executor
    // MutableURLClassLoader that fetches missing jars from the driver over
    // HTTP — same idea, dynamic instead of our deploy-the-fat-jar-first.
    val bis = new ByteArrayInputStream(bytes)
    // Use the context classloader so executor JVMs can resolve our classes
    // from the fat jar even when Netty's decoder classloader differs.
    val cl = Thread.currentThread().getContextClassLoader
    val ois = new ObjectInputStream(bis) {
      override def resolveClass(desc: ObjectStreamClass): Class[?] =
        try super.resolveClass(desc)
        catch
          case _: ClassNotFoundException =>
            Class.forName(desc.getName, false, cl)
    }
    ois.readObject().asInstanceOf[T]

  /** Fail fast with a readable message instead of a raw NotSerializableException. */
  def checkSerializable(o: AnyRef, what: String): Unit =
    try toBytes(o)
    catch
      case e: NotSerializableException =>
        throw new IllegalArgumentException(
          s"$what is not serializable: ${e.getMessage}. " +
            "Closures sent to executors must be Serializable and must not capture " +
            "SparkContext, channels, or other driver-only objects.",
          e
        )
