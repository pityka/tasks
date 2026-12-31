package tasks

import org.scalatest.funsuite.{AnyFunSuite => FunSuite}
import org.scalatest.matchers.should.Matchers

import cats.effect.IO
import cats.effect.unsafe.implicits.global

import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import software.amazon.awssdk.services.dynamodb.model._

import tasks.queue.DynamoQueueState
import tasks.queue.QueueImpl
import tasks.queue.QueueStateDiff
import tasks.util.message.LauncherName

class DynamoRobustnessTest extends FunSuite with Matchers {

  private val tableName = "robustness-table"

  private def cancellation(code: String): TransactionCanceledException =
    TransactionCanceledException
      .builder()
      .message("transaction cancelled")
      .cancellationReasons(
        List(CancellationReason.builder().code(code).build()).asJava
      )
      .build()
      .asInstanceOf[TransactionCanceledException]

  private def cancelTimes(
      times: Int,
      code: String,
      counter: AtomicInteger
  ): () => Unit =
    () =>
      if (counter.get() < times) {
        counter.incrementAndGet()
        throw cancellation(code)
      }

  private val joinLauncher: QueueImpl.State => (QueueImpl.State, IO[Unit]) =
    state =>
      (
        state.update(QueueImpl.LauncherJoined(LauncherName("l1"), None)),
        IO.unit
      )

  test("a non retryable transaction cancellation is raised and not retried") {
    val client = new FakeDynamoDbAsyncClient(tableName)
    val thrown = new AtomicInteger(0)
    client.beforeTransactWrite.set(cancelTimes(1000, "ValidationError", thrown))

    val outcome = DynamoQueueState
      .makeTransaction(
        client = client,
        table = tableName,
        retryBaseDelay = 1.millisecond
      )
      .use(tx => tx.flatModify(joinLauncher))
      .attempt
      .timeout(10.seconds)
      .unsafeRunSync()

    outcome.left.toOption.get shouldBe a[TransactionCanceledException]
    thrown.get() shouldBe 1
  }

  test("a conditional check cancellation is retried until the write succeeds") {
    val client = new FakeDynamoDbAsyncClient(tableName)
    val thrown = new AtomicInteger(0)
    client.beforeTransactWrite.set(
      cancelTimes(2, "ConditionalCheckFailed", thrown)
    )

    val state = DynamoQueueState
      .makeTransaction(
        client = client,
        table = tableName,
        retryBaseDelay = 1.millisecond
      )
      .use(tx => tx.flatModify(joinLauncher) *> tx.get)
      .timeout(10.seconds)
      .unsafeRunSync()

    thrown.get() shouldBe 2
    state.knownLaunchers.keySet shouldBe Set(LauncherName("l1"))
  }

  test("counters removed from the state are deleted from the table") {
    val client = new FakeDynamoDbAsyncClient(tableName)
    val launcher = LauncherName("l1")
    val counterKey = QueueStateDiff.counterLauncherKey(launcher)

    def transaction =
      DynamoQueueState.makeTransaction(
        client = client,
        table = tableName,
        retryBaseDelay = 1.millisecond
      )

    transaction
      .use { tx =>
        tx.flatModify(joinLauncher) *>
          tx.incrementCounter(
            counterKey,
            1L,
            _.update(QueueImpl.Incremented(launcher))
          ) *>
          tx.flatModify(state =>
            (state.update(QueueImpl.LauncherCrashed(launcher)), IO.unit)
          )
      }
      .unsafeRunSync()

    client.currentItem(
      DynamoQueueState.CountersPartitionKey,
      counterKey
    ) shouldBe None
    transaction.use(_.get).unsafeRunSync().counters shouldBe empty
  }

  test("table creation tolerates a concurrent creator") {
    val fake = new FakeDynamoDbAsyncClient(tableName)
    val describeCalls = new AtomicInteger(0)
    val client = new DynamoDbAsyncClient {
      def serviceName(): String = "dynamodb"
      def close(): Unit = ()

      override def describeTable(
          request: DescribeTableRequest
      ): CompletableFuture[DescribeTableResponse] =
        if (describeCalls.getAndIncrement() == 0) {
          val cf = new CompletableFuture[DescribeTableResponse]()
          cf.completeExceptionally(
            ResourceNotFoundException.builder().message("missing").build()
          )
          cf
        } else
          CompletableFuture.completedFuture(
            DescribeTableResponse
              .builder()
              .table(
                TableDescription
                  .builder()
                  .tableStatus(TableStatus.ACTIVE)
                  .build()
              )
              .build()
          )

      override def createTable(
          request: CreateTableRequest
      ): CompletableFuture[CreateTableResponse] = {
        val cf = new CompletableFuture[CreateTableResponse]()
        cf.completeExceptionally(
          ResourceInUseException.builder().message("being created").build()
        )
        cf
      }

      override def putItem(
          request: PutItemRequest
      ): CompletableFuture[PutItemResponse] = fake.putItem(request)
    }

    DynamoQueueState
      .makeTransaction(
        client = client,
        table = tableName,
        retryBaseDelay = 1.millisecond,
        readCacheTtl = 1.millisecond,
        ensureTable = true
      )
      .use(_ => IO.unit)
      .timeout(10.seconds)
      .unsafeRunSync()

    describeCalls.get() should be >= 2
  }

}
