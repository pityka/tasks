package tasks.queue

import cats.effect.IO
import cats.effect.kernel.Ref
import cats.effect.kernel.Resource
import cats.effect.std.Mutex
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider
import software.amazon.awssdk.core.SdkBytes
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import software.amazon.awssdk.services.dynamodb.model._

import tasks.elastic.NodeRegistryState
import tasks.queue.QueueImpl._
import tasks.util.Transaction
import tasks.util.message.Address
import tasks.util.message.LauncherName
import tasks.util.message.MessageData.ScheduleTask
import tasks.util.message.Node

object DynamoQueueState {

  val DefaultRetryBaseDelay: FiniteDuration = 50.milliseconds
  val DefaultReadCacheTtl: FiniteDuration = 150.milliseconds

  private[tasks] val MaxOpsPerTransaction: Int = 100
  private[tasks] val MaxDataBytesPerTransaction: Int = 3 * 1024 * 1024
  private[tasks] val MaxDataOpsPerChunk: Int = 98
  private[tasks] val MaxItemBytes: Int = 380 * 1024

  final class OversizedUnitException(message: String)
      extends tasks.util.transactional.TransactionalStateDiff.OversizedUnitException(
        message
      )

  final class OversizedItemException(message: String)
      extends RuntimeException(message)

  private[tasks] val TasksPartitionKey: String = "tasks"
  private[tasks] val ResultsPartitionKey: String = "results"
  private[tasks] val ResourcesPartitionKey: String = "resources"
  private[tasks] val ResourcesSortKey: String = "singleton"
  private[tasks] val CountersPartitionKey: String = "counters"

  private[tasks] val ChunkPayloadBytes: Int = 300 * 1024

  private[tasks] object Attr {
    val Pk = "pk"
    val Sk = "sk"
    val Ver = "ver"
    val Count = "c"
    val Status = "status"
    val Sch = "sch"
    val Proxies = "proxies"
    val Dispatches = "dispatches"
    val PlacementValue = "placementValue"
    val ResultDelivered = "resultDelivered"
    val KnownLaunchers = "knownLaunchers"
    val Nodes = "nodes"
    val CompletedResults = "completedResults"
    val MainProcesses = "mainProcesses"
    val Blob = "blob"
    val EnqueueTimestamps = "enqueueTimestamps"
  }

  def clientResource(region: Region): Resource[IO, DynamoDbAsyncClient] =
    Resource.fromAutoCloseable(IO.blocking {
      DynamoDbAsyncClient
        .builder()
        .region(region)
        .credentialsProvider(DefaultCredentialsProvider.create())
        .build()
    })

  def clientResource(
      region: Region,
      endpointOverride: java.net.URI
  ): Resource[IO, DynamoDbAsyncClient] =
    Resource.fromAutoCloseable(IO.blocking {
      DynamoDbAsyncClient
        .builder()
        .region(region)
        .endpointOverride(endpointOverride)
        .credentialsProvider(DefaultCredentialsProvider.create())
        .build()
    })

  def makeTransaction(
      client: DynamoDbAsyncClient,
      table: String
  ): Resource[IO, Transaction[State]] =
    makeTransaction(
      client,
      table,
      DefaultRetryBaseDelay,
      DefaultReadCacheTtl,
      ensureTable = false
    )

  def makeTransaction(
      client: DynamoDbAsyncClient,
      table: String,
      retryBaseDelay: FiniteDuration
  ): Resource[IO, Transaction[State]] =
    makeTransaction(
      client,
      table,
      retryBaseDelay,
      DefaultReadCacheTtl,
      ensureTable = false
    )

  def makeTransaction(
      client: DynamoDbAsyncClient,
      table: String,
      retryBaseDelay: FiniteDuration,
      readCacheTtl: FiniteDuration
  ): Resource[IO, Transaction[State]] =
    makeTransaction(
      client,
      table,
      retryBaseDelay,
      readCacheTtl,
      ensureTable = false
    )

  def makeTransaction(
      client: DynamoDbAsyncClient,
      table: String,
      retryBaseDelay: FiniteDuration,
      readCacheTtl: FiniteDuration,
      ensureTable: Boolean
  ): Resource[IO, Transaction[State]] = {
    val setup: IO[Unit] =
      (if (ensureTable) ensureTableExists(client, table) else IO.unit) *>
        ensureResourcesItem(client, table)

    for {
      _ <- Resource.eval(setup)
      cached <- Resource.eval(Ref.of[IO, Option[Cached]](None))
      writeMutex <- Resource.eval(Mutex[IO])
      readMutex <- Resource.eval(Mutex[IO])
    } yield new DynamoTransaction(
      client = client,
      table = table,
      retryBaseDelay = retryBaseDelay,
      readCacheTtl = readCacheTtl,
      cached = cached,
      writeMutex = writeMutex,
      readMutex = readMutex
    )
  }

  private[tasks] case class Cached(
      state: State,
      taskVersions: Map[String, Long],
      resourcesVersion: Long,
      confirmedAtNanos: Long
  )

  private[tasks] def projectionSk(p: ScheduleTaskEqualityProjection): String =
    p.description.hash

  private def ensureTableExists(
      client: DynamoDbAsyncClient,
      table: String
  ): IO[Unit] = {
    val describe = IO
      .fromCompletableFuture(
        IO(
          client.describeTable(
            DescribeTableRequest.builder().tableName(table).build()
          )
        )
      )
      .map(_ => true)
      .recover { case _: ResourceNotFoundException => false }

    val create = IO
      .fromCompletableFuture(
        IO(
          client.createTable(
            CreateTableRequest
              .builder()
              .tableName(table)
              .attributeDefinitions(
                AttributeDefinition
                  .builder()
                  .attributeName(Attr.Pk)
                  .attributeType(ScalarAttributeType.S)
                  .build(),
                AttributeDefinition
                  .builder()
                  .attributeName(Attr.Sk)
                  .attributeType(ScalarAttributeType.S)
                  .build()
              )
              .keySchema(
                KeySchemaElement
                  .builder()
                  .attributeName(Attr.Pk)
                  .keyType(KeyType.HASH)
                  .build(),
                KeySchemaElement
                  .builder()
                  .attributeName(Attr.Sk)
                  .keyType(KeyType.RANGE)
                  .build()
              )
              .billingMode(BillingMode.PAY_PER_REQUEST)
              .build()
          )
        )
      )
      .void
      .recover { case _: ResourceInUseException => () }

    val waitActive: IO[Unit] = {
      def loop: IO[Unit] =
        IO.fromCompletableFuture(
          IO(
            client.describeTable(
              DescribeTableRequest.builder().tableName(table).build()
            )
          )
        ).flatMap { response =>
          val status = response.table().tableStatus()
          if (status == TableStatus.ACTIVE) IO.unit
          else IO.sleep(200.milliseconds) *> loop
        }
      loop
    }

    describe.flatMap(exists => if (exists) IO.unit else create *> waitActive)
  }

  private def ensureResourcesItem(
      client: DynamoDbAsyncClient,
      table: String
  ): IO[Unit] = {
    val attrs = DynamoDiff
      .encodeResources(
        knownLaunchers = Map.empty,
        nodes = NodeRegistryState.State.empty,
        mainProcesses = Set.empty,
        ver = 0L
      )
      .asJava
    val request = PutItemRequest
      .builder()
      .tableName(table)
      .item(attrs)
      .conditionExpression("attribute_not_exists(#pk)")
      .expressionAttributeNames(Map("#pk" -> Attr.Pk).asJava)
      .build()
    IO.fromCompletableFuture(IO(client.putItem(request)))
      .void
      .recover { case _: ConditionalCheckFailedException => () }
  }

  private[tasks] class DynamoTransaction(
      client: DynamoDbAsyncClient,
      table: String,
      retryBaseDelay: FiniteDuration,
      readCacheTtl: FiniteDuration,
      cached: Ref[IO, Option[Cached]],
      writeMutex: Mutex[IO],
      readMutex: Mutex[IO]
  ) extends Transaction[State]
      with ProxyResultStore {

    private def queryPartition(
        pk: String
    ): IO[List[java.util.Map[String, AttributeValue]]] = {
      def loop(
          startKey: Option[java.util.Map[String, AttributeValue]],
          acc: List[java.util.Map[String, AttributeValue]]
      ): IO[List[java.util.Map[String, AttributeValue]]] = {
        val requestBuilder = QueryRequest
          .builder()
          .tableName(table)
          .keyConditionExpression("#pk = :pk")
          .expressionAttributeNames(Map("#pk" -> Attr.Pk).asJava)
          .expressionAttributeValues(
            Map(":pk" -> AttributeValue.builder().s(pk).build()).asJava
          )
          .consistentRead(true)
        val request = startKey match {
          case None    => requestBuilder.build()
          case Some(k) => requestBuilder.exclusiveStartKey(k).build()
        }
        withTransientRetry(0)(
          IO.fromCompletableFuture(IO(client.query(request)))
        ).flatMap { response =>
          val items = response.items().asScala.toList
          val next = acc ++ items
          if (
            response.hasLastEvaluatedKey && !response.lastEvaluatedKey().isEmpty
          )
            loop(Some(response.lastEvaluatedKey()), next)
          else IO.pure(next)
        }
      }
      loop(None, Nil)
    }

    private def queryAllTasks
        : IO[Map[String, (ScheduleTask, DynamoDiff.TaskItemFields, Long)]] =
      queryPartition(TasksPartitionKey).map(items =>
        items.map(DynamoDiff.decodeTaskItem).toMap
      )

    private def queryCounters: IO[Map[LauncherName, Long]] =
      queryPartition(CountersPartitionKey).map { items =>
        items.flatMap { item =>
          val attrs = item.asScala
          QueueStateDiff.parseCounterLauncherKey(attrs(Attr.Sk).s()).map {
            launcher =>
              launcher -> attrs
                .get(Attr.Count)
                .map(_.n().toLong)
                .getOrElse(0L)
          }
        }.toMap
      }

    private def queryAllResultChunks: IO[Map[String, (Array[Byte], Long)]] =
      queryPartition(ResultsPartitionKey).map(items =>
        items.map(DynamoDiff.decodeResultChunkItem).toMap
      )

    private def getResources: IO[(DynamoDiff.ResourcesFields, Long)] = {
      val request = GetItemRequest
        .builder()
        .tableName(table)
        .key(
          Map(
            Attr.Pk -> AttributeValue
              .builder()
              .s(ResourcesPartitionKey)
              .build(),
            Attr.Sk -> AttributeValue.builder().s(ResourcesSortKey).build()
          ).asJava
        )
        .consistentRead(true)
        .build()
      withTransientRetry(0)(
        IO.fromCompletableFuture(IO(client.getItem(request)))
      ).map { response =>
        if (response.hasItem) DynamoDiff.decodeResources(response.item())
        else
          (
            DynamoDiff.ResourcesFields(
              knownLaunchers = Map.empty,
              nodes = NodeRegistryState.State.empty,
              mainProcesses = Set.empty
            ),
            0L
          )
      }
    }

    private def forceRead: IO[(State, Map[String, Long], Long)] = for {
      taskMap <- queryAllTasks
      counters <- queryCounters
      resourcesPair <- getResources
      now <- IO.monotonic
      state = DynamoDiff.assembleState(taskMap, counters, resourcesPair._1)
      taskVersions = taskMap.map { case (sk, (_, _, ver)) => sk -> ver }
      _ <- cached.set(
        Some(
          Cached(
            state = state,
            taskVersions = taskVersions,
            resourcesVersion = resourcesPair._2,
            confirmedAtNanos = now.toNanos
          )
        )
      )
    } yield (state, taskVersions, resourcesPair._2)

    private def readLatest: IO[(State, Map[String, Long], Long)] =
      IO.monotonic.flatMap { now =>
        cached.get.flatMap {
          case Some(c)
              if now.toNanos - c.confirmedAtNanos <= readCacheTtl.toNanos =>
            IO.pure((c.state, c.taskVersions, c.resourcesVersion))
          case _ =>
            readMutex.lock.surround {
              IO.monotonic.flatMap { now2 =>
                cached.get.flatMap {
                  case Some(c)
                      if now2.toNanos - c.confirmedAtNanos <= readCacheTtl.toNanos =>
                    IO.pure((c.state, c.taskVersions, c.resourcesVersion))
                  case _ => forceRead
                }
              }
            }
        }
      }

    override def get: IO[State] = readLatest.map(_._1)

    private def backoff(attempt: Int): IO[Unit] =
      IO.sleep(
        retryBaseDelay * math.pow(2d, math.min(attempt, 5).toDouble).toLong
      )

    private def isTransientConflict(e: Throwable): Boolean = e match {
      case _: TransactionConflictException => true
      case _                               => false
    }

    private def withTransientRetry[A](attempt: Int)(io: IO[A]): IO[A] =
      io.handleErrorWith {
        case e if isTransientConflict(e) =>
          backoff(attempt) *> withTransientRetry(attempt + 1)(io)
        case e => IO.raiseError(e)
      }

    private def submitTxn(
        chunk: List[TransactWriteItem]
    ): IO[Either[TransactionCanceledException, Unit]] = {
      val request = TransactWriteItemsRequest
        .builder()
        .transactItems(chunk.asJava)
        .build()
      IO.fromCompletableFuture(IO(client.transactWriteItems(request)))
        .void
        .attempt
        .flatMap {
          case Right(_) => IO.pure(Right(()))
          case Left(e: TransactionCanceledException)
              if isRetryableCancellation(e) =>
            IO.pure(Left(e))
          case Left(e) => IO.raiseError(e)
        }
    }

    private val retryableCancellationCodes = Set(
      "None",
      "ConditionalCheckFailed",
      "TransactionConflict",
      "ProvisionedThroughputExceeded",
      "ThrottlingError"
    )

    private def isRetryableCancellation(
        e: TransactionCanceledException
    ): Boolean =
      !e.hasCancellationReasons || e
        .cancellationReasons()
        .asScala
        .forall(reason =>
          retryableCancellationCodes.contains(reason.code())
        )

    override def flatModify[B](update: State => (State, IO[B])): IO[B] = {
      def commit(attempt: Int): IO[IO[B]] =
        readLatest.flatMap {
          case (baseState, baseTaskVersions, baseResourcesVersion) =>
            val (newState, sideEffect) = update(baseState)
            if (newState == baseState) IO.pure(sideEffect)
            else {
              val plan = DynamoDiff.plan(
                table = table,
                oldState = baseState,
                newState = newState,
                baseTaskVersions = baseTaskVersions,
                baseResourcesVersion = baseResourcesVersion
              )
              if (plan.chunks.isEmpty) IO.pure(sideEffect)
              else runChunks(plan.chunks, sideEffect, attempt)
            }
        }

      def runChunks(
          chunks: List[List[TransactWriteItem]],
          sideEffect: IO[B],
          attempt: Int
      ): IO[IO[B]] = chunks match {
        case Nil => IO.pure(sideEffect)
        case head :: tail =>
          submitTxn(head).flatMap {
            case Right(_) =>
              cached.set(None) *> runChunks(tail, sideEffect, attempt)
            case Left(_) =>
              cached.set(None) *> backoff(attempt) *> commit(attempt + 1)
          }
      }

      IO.uncancelable(poll => poll(writeMutex.lock.surround(commit(0))).flatten)
    }

    private def submitMailbox(
        items: List[TransactWriteItem],
        attempt: Int
    ): IO[Unit] =
      withTransientRetry(attempt)(submitTxn(items)).flatMap {
        case Right(_) => IO.unit
        case Left(_)  => backoff(attempt) *> submitMailbox(items, attempt + 1)
      }

    private def resultChunkKey(
        sk: String
    ): java.util.Map[String, AttributeValue] =
      Map(
        Attr.Pk -> AttributeValue.builder().s(ResultsPartitionKey).build(),
        Attr.Sk -> AttributeValue.builder().s(sk).build()
      ).asJava

    private def putChunkItem(
        sk: String,
        chunk: Array[Byte]
    ): TransactWriteItem =
      TransactWriteItem
        .builder()
        .put(
          Put
            .builder()
            .tableName(table)
            .item(
              (resultChunkKey(sk).asScala.toMap ++ Map(
                Attr.Blob -> AttributeValue
                  .builder()
                  .b(SdkBytes.fromByteArray(chunk))
                  .build(),
                Attr.Ver -> AttributeValue.builder().n("1").build()
              )).asJava
            )
            .build()
        )
        .build()

    private def deleteChunkItem(sk: String): TransactWriteItem =
      TransactWriteItem
        .builder()
        .delete(
          Delete.builder().tableName(table).key(resultChunkKey(sk)).build()
        )
        .build()

    private def deleteChunks(sks: List[String]): IO[Unit] =
      sks
        .grouped(MaxDataOpsPerChunk)
        .toList
        .foldLeft(IO.unit)((acc, group) =>
          acc *> submitMailbox(group.map(deleteChunkItem), 0)
        )

    private def queryResultChunksForAddress(
        addressValue: String
    ): IO[Map[String, (Array[Byte], Long)]] = {
      val prefix = addressValue + QueueStateDiff.ChunkSeparator
      def loop(
          startKey: Option[java.util.Map[String, AttributeValue]],
          acc: List[java.util.Map[String, AttributeValue]]
      ): IO[List[java.util.Map[String, AttributeValue]]] = {
        val builder = QueryRequest
          .builder()
          .tableName(table)
          .keyConditionExpression("#pk = :pk AND begins_with(#sk, :prefix)")
          .expressionAttributeNames(
            Map("#pk" -> Attr.Pk, "#sk" -> Attr.Sk).asJava
          )
          .expressionAttributeValues(
            Map(
              ":pk" -> AttributeValue.builder().s(ResultsPartitionKey).build(),
              ":prefix" -> AttributeValue.builder().s(prefix).build()
            ).asJava
          )
          .consistentRead(true)
        val request = startKey match {
          case None    => builder.build()
          case Some(k) => builder.exclusiveStartKey(k).build()
        }
        withTransientRetry(0)(
          IO.fromCompletableFuture(IO(client.query(request)))
        ).flatMap { response =>
          val next = acc ++ response.items().asScala.toList
          if (
            response.hasLastEvaluatedKey && !response.lastEvaluatedKey().isEmpty
          )
            loop(Some(response.lastEvaluatedKey()), next)
          else IO.pure(next)
        }
      }
      loop(None, Nil).map(items =>
        items
          .map(DynamoDiff.decodeResultChunkItem)
          .filter { case (sk, _) =>
            QueueStateDiff.parseAddressFromSk(sk) == addressValue
          }
          .toMap
      )
    }

    override def putProxyResult(
        address: Address,
        result: QueueImpl.ProxyResult
    ): IO[Unit] = {
      val chunks = QueueStateDiff
        .completedResultChunks(Map(address -> result), ChunkPayloadBytes)
        .toList
        .sortBy(_._1)
      if (chunks.isEmpty) IO.unit
      else {
        val estimatedBytes =
          chunks.map { case (sk, bytes) => sk.length + bytes.length + 64 }.sum
        if (
          estimatedBytes > MaxDataBytesPerTransaction || chunks.size > MaxDataOpsPerChunk
        )
          IO.raiseError(
            new OversizedUnitException(
              DynamoDiff.formatOversizedMessage(
                addressValue = address.value,
                bytes = estimatedBytes,
                limit = MaxDataBytesPerTransaction,
                result = Some(result),
                taskDescription = None
              )
            )
          )
        else
          submitMailbox(
            chunks.map { case (sk, bytes) => putChunkItem(sk, bytes) },
            0
          )
      }
    }

    override def pollProxyResult(
        address: Address
    ): IO[Option[QueueImpl.ProxyResult]] =
      queryResultChunksForAddress(address.value).flatMap { chunkMap =>
        if (chunkMap.isEmpty) IO.pure(Option.empty[QueueImpl.ProxyResult])
        else
          QueueStateDiff.assembleCompletedResults(chunkMap).get(address) match {
            case None => IO.pure(Option.empty[QueueImpl.ProxyResult])
            case Some(result) =>
              deleteChunks(chunkMap.keys.toList).as(Some(result))
          }
      }

    override def dropProxyResultsForSession(session: String): IO[Unit] =
      queryAllResultChunks.flatMap { chunkMap =>
        val toDelete = chunkMap.keys
          .filter(sk =>
            tasks.util.SessionId
              .belongsTo(QueueStateDiff.parseAddressFromSk(sk), session)
          )
          .toList
        deleteChunks(toDelete)
      }

    override def clearAllProxyResults: IO[Unit] =
      queryAllResultChunks.flatMap(chunkMap =>
        deleteChunks(chunkMap.keys.toList)
      )

    private def counterKeyMap(
        counterKey: String
    ): java.util.Map[String, AttributeValue] =
      Map(
        Attr.Pk -> AttributeValue.builder().s(CountersPartitionKey).build(),
        Attr.Sk -> AttributeValue.builder().s(counterKey).build()
      ).asJava

    override def incrementCounter(
        counterKey: String,
        delta: Long,
        stateUpdate: State => State
    ): IO[Unit] = {
      val request = UpdateItemRequest
        .builder()
        .tableName(table)
        .key(counterKeyMap(counterKey))
        .updateExpression("ADD #c :delta")
        .expressionAttributeNames(Map("#c" -> Attr.Count).asJava)
        .expressionAttributeValues(
          Map(
            ":delta" -> AttributeValue.builder().n(delta.toString).build()
          ).asJava
        )
        .build()
      withTransientRetry(0)(
        IO.fromCompletableFuture(IO(client.updateItem(request)))
      ).void
    }

    override def deleteCounter(counterKey: String): IO[Unit] = {
      val request = DeleteItemRequest
        .builder()
        .tableName(table)
        .key(counterKeyMap(counterKey))
        .build()
      withTransientRetry(0)(
        IO.fromCompletableFuture(IO(client.deleteItem(request)))
      ).void
    }
  }

}
