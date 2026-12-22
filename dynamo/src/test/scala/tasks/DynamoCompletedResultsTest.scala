package tasks

import org.scalatest.funsuite.{AnyFunSuite => FunSuite}
import org.scalatest.matchers.should.Matchers

import cats.effect.IO
import cats.effect.unsafe.implicits.global

import scala.concurrent.duration._

import tasks.queue.DynamoDiff
import tasks.queue.DynamoQueueState
import tasks.queue.ProxyResultStore
import tasks.queue.QueueImpl
import tasks.util.message.Address

object DynamoCompletedResultsTest {
  private def randomBytes(count: Int, seed: Long): Array[Byte] = {
    val rng = new scala.util.Random(seed)
    val out = new Array[Byte](count)
    rng.nextBytes(out)
    out
  }

  private def randomIso(count: Int, seed: Long): String =
    new String(
      randomBytes(count, seed),
      java.nio.charset.StandardCharsets.ISO_8859_1
    )
}

class DynamoCompletedResultsTest extends FunSuite with Matchers {

  private val tableName = "completed-results-table"

  private def newClient(): FakeDynamoDbAsyncClient =
    new FakeDynamoDbAsyncClient(tableName)

  private def transactionResource(client: FakeDynamoDbAsyncClient) =
    DynamoQueueState.makeTransaction(
      client = client,
      table = tableName,
      retryBaseDelay = 1.millisecond
    )

  private def withStore[A](
      client: FakeDynamoDbAsyncClient
  )(f: ProxyResultStore => IO[A]): A =
    transactionResource(client)
      .use {
        case store: ProxyResultStore => f(store)
        case other =>
          IO.raiseError(
            new RuntimeException(s"expected a ProxyResultStore, got $other")
          )
      }
      .unsafeRunSync()

  private def resultAddresses(client: FakeDynamoDbAsyncClient): Set[String] =
    client.rawStore.keys
      .filter(_.pk == DynamoQueueState.ResultsPartitionKey)
      .map(k => DynamoDiff.parseAddressFromSk(k.sk))
      .toSet

  private def chunksFor(
      client: FakeDynamoDbAsyncClient,
      address: Address
  ): Set[String] =
    client.rawStore.keys
      .filter(k =>
        k.pk == DynamoQueueState.ResultsPartitionKey &&
          DynamoDiff.parseAddressFromSk(k.sk) == address.value
      )
      .map(_.sk)
      .toSet

  test(
    "putProxyResult writes a per-proxy item and does not grow the resources item"
  ) {
    val client = newClient()
    val address = Address("stored-proxy")
    val result = QueueImpl.ProxyResultSuccess(
      SchedulerFixtures.untypedResult(),
      retrievedFromCache = false
    )
    withStore(client)(_.putProxyResult(address, result))

    val resultItem = client.currentItem(
      DynamoQueueState.ResultsPartitionKey,
      DynamoDiff.chunkSk(address.value, 0)
    )
    resultItem shouldBe defined

    val resources = client
      .currentItem(
        DynamoQueueState.ResourcesPartitionKey,
        DynamoQueueState.ResourcesSortKey
      )
      .get
    withClue(
      "resources singleton item should not carry a completedResults attribute " +
        "so its size does not grow with task completions"
    ) {
      resources.contains(DynamoQueueState.Attr.CompletedResults) shouldBe false
    }
  }

  test(
    "many putProxyResult calls do not grow the resources item past a bound"
  ) {
    val client = newClient()
    val N = 400
    val largePayloadByteCount = 1024
    val sampleBytes = Array.fill[Byte](largePayloadByteCount)(0x7a.toByte)
    withStore(client) { store =>
      (0 until N).toList.foldLeft(IO.unit) { (acc, i) =>
        acc *> store.putProxyResult(
          Address(s"bulk-$i"),
          QueueImpl.ProxyResultFailure(
            new RuntimeException(
              new String(
                sampleBytes,
                java.nio.charset.StandardCharsets.ISO_8859_1
              )
            )
          )
        )
      }
    }

    val resourceItemCount = client.rawStore.keys.count(
      _.pk ==
        DynamoQueueState.ResourcesPartitionKey
    )
    resourceItemCount shouldBe 1

    val perProxyItemCount = client.rawStore.keys.count(
      _.pk ==
        DynamoQueueState.ResultsPartitionKey
    )
    perProxyItemCount shouldBe N

    val resources = client
      .currentItem(
        DynamoQueueState.ResourcesPartitionKey,
        DynamoQueueState.ResourcesSortKey
      )
      .get
    val resourcesSize = estimateSize(resources)
    withClue(
      s"resources item size $resourcesSize bytes must stay small; " +
        s"DDB's 400 KB per-item cap must not be approached by the singleton"
    ) {
      resourcesSize should be < 32768
    }
  }

  test("pollProxyResult delivers the result then deletes the per-proxy item") {
    val client = newClient()
    val address = Address("delivered-proxy")
    val result = QueueImpl.ProxyResultSuccess(
      SchedulerFixtures.untypedResult(),
      retrievedFromCache = false
    )
    val (first, second) = withStore(client) { store =>
      for {
        _ <- store.putProxyResult(address, result)
        a <- store.pollProxyResult(address)
        b <- store.pollProxyResult(address)
      } yield (a, b)
    }
    first shouldBe defined
    second shouldBe empty
    chunksFor(client, address) shouldBe empty
  }

  test(
    "a single oversized ProxyResult spans multiple chunks under its address prefix"
  ) {
    val client = newClient()
    val address = Address("fatty")
    val bigMessage = DynamoCompletedResultsTest.randomIso(
      DynamoQueueState.ChunkPayloadBytes * 3,
      seed = 101
    )
    val result = QueueImpl.ProxyResultFailure(new RuntimeException(bigMessage))
    val (chunks, stored) = withStore(client) { store =>
      for {
        _ <- store.putProxyResult(address, result)
        chunks <- IO(chunksFor(client, address))
        r <- store.pollProxyResult(address)
      } yield (chunks, r)
    }
    chunks.size should be > 1
    val delivered = stored.getOrElse(fail("expected a result"))
    delivered shouldBe a[QueueImpl.ProxyResultFailure]
    delivered
      .asInstanceOf[QueueImpl.ProxyResultFailure]
      .cause
      .getMessage shouldBe bigMessage
  }

  test("polling an oversized chunked result deletes every chunk") {
    val client = newClient()
    val address = Address("fat-delivered")
    val bigMessage = new String(
      Array.fill[Byte](DynamoQueueState.ChunkPayloadBytes * 2)(0x42.toByte),
      java.nio.charset.StandardCharsets.ISO_8859_1
    )
    val result = QueueImpl.ProxyResultFailure(new RuntimeException(bigMessage))
    val second = withStore(client) { store =>
      for {
        _ <- store.putProxyResult(address, result)
        _ <- store.pollProxyResult(address)
        b <- store.pollProxyResult(address)
      } yield b
    }
    second shouldBe empty
    chunksFor(client, address) shouldBe empty
  }

  test(
    "a ProxyResult whose chunks exceed the per-txn data budget fails at putProxyResult time without writing anything"
  ) {
    val client = newClient()
    val address = Address("ginormous")
    val serializedBytes =
      DynamoQueueState.MaxDataBytesPerTransaction + 512 * 1024
    val payload =
      DynamoCompletedResultsTest.randomIso(serializedBytes, seed = 300)
    val result = QueueImpl.ProxyResultFailure(new RuntimeException(payload))
    val outcome = transactionResource(client)
      .use {
        case store: ProxyResultStore => store.putProxyResult(address, result)
        case _                       => IO.unit
      }
      .attempt
      .unsafeRunSync()
    val error = outcome.left.toOption.getOrElse(fail("expected put to fail"))
    error shouldBe a[DynamoQueueState.OversizedUnitException]
    val msg = error.getMessage
    msg should include("ginormous")
    msg should include("SharedFile")
    msg should include("ProxyResultFailure")
    msg should include("RuntimeException")
    msg should include("messageLength=")
    msg should include("messagePrefix=")
    msg should include("stackHead=")

    val resultChunks =
      client.rawStore.keys.count(_.pk == DynamoQueueState.ResultsPartitionKey)
    resultChunks shouldBe 0
  }

  test(
    "oversized ProxyResultSuccess diagnostic names files, inline length, and payload prefix"
  ) {
    val client = newClient()
    val address = Address("plus-size-success")
    val huge = DynamoCompletedResultsTest.randomIso(
      DynamoQueueState.MaxDataBytesPerTransaction + 512 * 1024,
      seed = 400
    )
    val result = QueueImpl.ProxyResultSuccess(
      tasks.queue.UntypedResult(
        files = Set.empty,
        data = tasks.queue.Base64Data(huge),
        mutableFiles = None
      ),
      retrievedFromCache = false
    )
    val outcome = transactionResource(client)
      .use {
        case store: ProxyResultStore => store.putProxyResult(address, result)
        case _                       => IO.unit
      }
      .attempt
      .unsafeRunSync()
    val error = outcome.left.toOption.getOrElse(fail("expected put to fail"))
    val msg = error.getMessage
    msg should include("plus-size-success")
    msg should include("ProxyResultSuccess")
    msg should include("files=0")
    msg should include("inlineBase64Length=")
    msg should include("inlineBase64Prefix=")
  }

  test(
    "dropProxyResultsForSession sweeps per-proxy result items for addresses in the dead session"
  ) {
    val client = newClient()
    val deadSession = "ghost"
    val deadTag = tasks.util.SessionId.tag(
      deadSession,
      "Launcher-SimpleSocketAddress(localhost,9999)"
    )
    val deadAddr = Address(deadTag)
    val liveAddr = Address("alive")
    val result = QueueImpl.ProxyResultSuccess(
      SchedulerFixtures.untypedResult(),
      retrievedFromCache = false
    )
    withStore(client) { store =>
      store.putProxyResult(deadAddr, result) *>
        store.putProxyResult(liveAddr, result) *>
        store.dropProxyResultsForSession(deadSession)
    }

    resultAddresses(client) shouldBe Set(liveAddr.value)
  }

  private def estimateSize(
      attrs: Map[
        String,
        software.amazon.awssdk.services.dynamodb.model.AttributeValue
      ]
  ): Int = {
    import software.amazon.awssdk.services.dynamodb.model.AttributeValue
    def one(av: AttributeValue): Int = {
      var size = 0
      if (av.s() != null) size += av.s().getBytes("UTF-8").length
      if (av.n() != null) size += av.n().getBytes("UTF-8").length
      if (av.b() != null) size += av.b().asByteArray().length
      if (av.bool() != null) size += 1
      if (av.hasL) {
        import scala.jdk.CollectionConverters._
        av.l().asScala.foreach(x => size += one(x))
      }
      if (av.hasM) {
        import scala.jdk.CollectionConverters._
        av.m().asScala.foreach { case (k, v) =>
          size += k.getBytes("UTF-8").length
          size += one(v)
        }
      }
      if (av.hasSs) {
        import scala.jdk.CollectionConverters._
        av.ss().asScala.foreach(s => size += s.getBytes("UTF-8").length)
      }
      size
    }
    attrs.foldLeft(0) { case (acc, (k, v)) =>
      acc + k.getBytes("UTF-8").length + one(v)
    }
  }

}
