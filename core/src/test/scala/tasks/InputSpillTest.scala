package tasks

import org.scalatest.funsuite.{AnyFunSuite => FunSuite}
import org.scalatest.matchers.should._
import org.ekrich.config.ConfigFactory

import tasks._
import tasks.jsonitersupport._

import com.github.plokhotnyuk.jsoniter_scala.macros._
import com.github.plokhotnyuk.jsoniter_scala.core._
import cats.effect.IO
import cats.effect.unsafe.implicits.global

object InputSpillTest {
  case class In(xs: List[Int])
  object In {
    implicit val codec: JsonValueCodec[In] = JsonCodecMaker.make
  }
  case class Out(sum: Int)
  object Out {
    implicit val codec: JsonValueCodec[Out] = JsonCodecMaker.make
  }

  val sumTask: TaskDefinition[In, Out] =
    Task[In, Out]("input-spill-sum", 1) { in => _ =>
      IO.pure(Out(in.xs.sum))
    }

  case class BigOut(xs: List[Int])
  object BigOut {
    implicit val codec: JsonValueCodec[BigOut] = JsonCodecMaker.make
  }

  val echoTask: TaskDefinition[In, BigOut] =
    Task[In, BigOut]("output-spill-echo", 1) { in => _ =>
      IO.pure(BigOut(in.xs))
    }

  val blockerStarted = new java.util.concurrent.CountDownLatch(1)
  val blockerRelease = new java.util.concurrent.CountDownLatch(1)

  val blockerTask: TaskDefinition[In, Out] =
    Task[In, Out]("input-spill-blocker", 1) { _ => _ =>
      IO.blocking {
        blockerStarted.countDown()
        blockerRelease.await()
        Out(0)
      }
    }

  val missingSpillTask: TaskDefinition[In, Out] =
    Task[In, Out]("input-spill-missing", 1) { in => _ =>
      IO.pure(Out(in.xs.sum))
    }

  val bcExecutions = new java.util.concurrent.atomic.AtomicInteger(0)

  val bcEchoTask: TaskDefinition[In, BigOut] =
    Task[In, BigOut]("bc-spill-echo", 1) { in => _ =>
      IO {
        bcExecutions.incrementAndGet()
        BigOut(in.xs)
      }
    }
}

class InputSpillTestSuite extends FunSuite with Matchers with TestHelpers {
  import InputSpillTest._

  def config(storageURI: String, maxInline: String) =
    ConfigFactory.parseString(
      s"""
tasks.cache.enabled = true
tasks.disableRemoting = true
hosts.numCPU = 4
tasks.maxInlinePayloadBytes = $maxInline
tasks.fileservice.storageURI=$storageURI
"""
    )

  test(
    "a task input larger than maxInlinePayloadBytes spills and round-trips"
  ) {
    val tmp = tasks.util.TempFile.createTempFile(".temp")
    tmp.delete
    val storage = tmp.getAbsolutePath
    val input = In((1 to 1000).toList)

    val result = withTaskSystem(Some(config(storage, "1"))) { implicit ts =>
      sumTask(input)(ResourceRequest(1, 500))
    }.unsafeRunSync()

    result shouldBe Right(Out(input.xs.sum))
  }

  test("the same input hits the cache whether first inlined or spilled") {
    val tmp = tasks.util.TempFile.createTempFile(".temp")
    tmp.delete
    val storage = tmp.getAbsolutePath
    val input = In((1 to 1000).toList)

    val inlined = withTaskSystem(Some(config(storage, "1 GiB"))) {
      implicit ts =>
        sumTask(input)(ResourceRequest(1, 500))
    }.unsafeRunSync()
    inlined shouldBe Right(Out(input.xs.sum))

    val spilledHit = withTaskSystem(Some(config(storage, "1"))) { implicit ts =>
      sumTask(input)(ResourceRequest(1, 500))
    }.unsafeRunSync()
    spilledHit shouldBe Right(Out(input.xs.sum))
  }

  test(
    "a spilled input that cannot be read fails the task and releases the launcher resources"
  ) {
    import scala.concurrent.duration._
    import scala.jdk.CollectionConverters._

    val tmp = tasks.util.TempFile.createTempFile(".temp")
    tmp.delete
    val storage = tmp.getAbsolutePath
    val input = In((1 to 1000).toList)

    def spillFiles: List[java.nio.file.Path] =
      if (!tmp.exists) Nil
      else {
        val walk = java.nio.file.Files.walk(tmp.toPath)
        try
          walk.iterator.asScala.toList.filter { p =>
            val name = p.getFileName.toString
            name.startsWith("__meta__input__") && !name.endsWith(".history")
          }
        finally walk.close()
      }

    def deleteNewSpillWhenWritten(
        existing: Set[java.nio.file.Path]
    ): IO[Unit] =
      IO.blocking(spillFiles.filterNot(existing.contains)).flatMap {
        case Nil => IO.sleep(50.millis) >> deleteNewSpillWhenWritten(existing)
        case files =>
          IO.blocking(files.foreach(java.nio.file.Files.delete))
      }

    val cfg = ConfigFactory.parseString(
      s"""
tasks.cache.enabled = false
tasks.disableRemoting = true
hosts.numCPU = 1
tasks.maxInlinePayloadBytes = 1
tasks.fileservice.storageURI=$storage
"""
    )

    val result = withTaskSystem(Some(cfg)) { implicit ts =>
      for {
        blocker <- blockerTask(In(Nil))(ResourceRequest(1, 500)).start
        _ <- IO.blocking(blockerStarted.await())
        existing <- IO.blocking(spillFiles.toSet)
        failing <- missingSpillTask(input)(
          ResourceRequest(1, 500)
        ).attempt.start
        _ <- deleteNewSpillWhenWritten(existing).timeout(30.seconds)
        _ <- IO(blockerRelease.countDown())
        _ <- blocker.joinWithNever
        failed <- failing.joinWithNever.timeout(30.seconds)
        after <- sumTask(In(List(1, 2)))(ResourceRequest(1, 500))
          .timeout(30.seconds)
      } yield (failed.isLeft, after)
    }.unsafeRunSync()

    result shouldBe Right((true, Out(3)))
  }

  test(
    "a task output larger than maxInlinePayloadBytes spills and round-trips"
  ) {
    val tmp = tasks.util.TempFile.createTempFile(".temp")
    tmp.delete
    val storage = tmp.getAbsolutePath
    val input = In((1 to 1000).toList)

    val result = withTaskSystem(Some(config(storage, "1"))) { implicit ts =>
      echoTask(input)(ResourceRequest(1, 500))
    }.unsafeRunSync()

    result shouldBe Right(BigOut(input.xs))
  }

  test(
    "a spilled output whose base64 data exceeds the default jsoniter maxCharBufSize round-trips"
  ) {
    val tmp = tasks.util.TempFile.createTempFile(".temp")
    tmp.delete
    val storage = tmp.getAbsolutePath
    val input = In((1 to 1000000).toList)

    val result = withTaskSystem(Some(config(storage, "1"))) { implicit ts =>
      echoTask(input)(ResourceRequest(1, 500))
    }.unsafeRunSync()

    result shouldBe Right(BigOut(input.xs))
  }

  test("a spilled output round-trips on a cache hit") {
    val tmp = tasks.util.TempFile.createTempFile(".temp")
    tmp.delete
    val storage = tmp.getAbsolutePath
    val input = In((1 to 1000).toList)

    val first = withTaskSystem(Some(config(storage, "1"))) { implicit ts =>
      echoTask(input)(ResourceRequest(1, 500))
    }.unsafeRunSync()
    first shouldBe Right(BigOut(input.xs))

    val second = withTaskSystem(Some(config(storage, "1"))) { implicit ts =>
      echoTask(input)(ResourceRequest(1, 500))
    }.unsafeRunSync()
    second shouldBe Right(BigOut(input.xs))
  }

  test(
    "UntypedResult codec omits spilled=None and decodes an absent spilled as None"
  ) {
    val sf = tasks.fileservice.SharedFileHelper.createForTesting("x")
    val inline = tasks.queue.UntypedResult(
      Set(sf),
      tasks.queue.Base64Data("YWJj"),
      None,
      None
    )
    val bytes = writeToArray(inline)(tasks.queue.UntypedResult.codec)
    val json = new String(bytes, "UTF-8")
    assert(!json.contains("spilled"))
    val decoded =
      readFromArray[tasks.queue.UntypedResult](bytes)(
        tasks.queue.UntypedResult.codec
      )
    decoded shouldBe inline
    decoded.spilled shouldBe None
  }

  def configBC(storageURI: String, createFilePrefixForTaskId: Boolean) =
    ConfigFactory.parseString(
      s"""
tasks.cache.enabled = true
tasks.cache.sharefilecache.path = cachemeta
tasks.disableRemoting = true
hosts.numCPU = 4
tasks.maxInlinePayloadBytes = 1
tasks.createFilePrefixForTaskId = $createFilePrefixForTaskId
tasks.fileservice.storageURI=$storageURI
"""
    )

  test(
    "a result spilled under the pre-change prefix still resolves on a cache hit after the switch to task-prefix spills"
  ) {
    val tmp = tasks.util.TempFile.createTempFile(".temp")
    tmp.delete
    val storage = tmp.getAbsolutePath
    val input = In((1 to 1000).toList)

    val populated =
      withTaskSystem(
        Some(configBC(storage, createFilePrefixForTaskId = false))
      ) { implicit ts =>
        bcEchoTask(input)(ResourceRequest(1, 500))
      }.unsafeRunSync()
    populated shouldBe Right(BigOut(input.xs))
    bcExecutions.get shouldBe 1

    val afterSwitch =
      withTaskSystem(
        Some(configBC(storage, createFilePrefixForTaskId = true))
      ) { implicit ts =>
        bcEchoTask(input)(ResourceRequest(1, 500))
      }.unsafeRunSync()
    afterSwitch shouldBe Right(BigOut(input.xs))
    bcExecutions.get shouldBe 1
  }
}
