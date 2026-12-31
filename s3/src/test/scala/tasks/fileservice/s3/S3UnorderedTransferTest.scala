package tasks.fileservice.s3

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import fs2.{Chunk, Stream}
import org.reactivestreams.{Subscriber, Subscription}
import org.scalatest.funsuite.AnyFunSuite
import software.amazon.awssdk.core.ResponseBytes
import software.amazon.awssdk.core.async.{
  AsyncRequestBody,
  AsyncResponseTransformer
}
import software.amazon.awssdk.services.s3.S3AsyncClient
import software.amazon.awssdk.services.s3.model._

import java.nio.ByteBuffer
import java.nio.file.Files
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters._

final class DelayingMultipartS3 extends S3AsyncClient {

  val objects = new ConcurrentHashMap[String, Array[Byte]]()
  private val uploads =
    new ConcurrentHashMap[String, ConcurrentHashMap[Integer, Array[Byte]]]()
  private val uploadKeys = new ConcurrentHashMap[String, String]()
  private val uploadCounter = new AtomicInteger(0)
  val completionOrder = new java.util.concurrent.ConcurrentLinkedQueue[Long]()

  def serviceName(): String = "s3"
  def close(): Unit = ()

  private def delayed[A](compute: => A): CompletableFuture[A] = {
    val millis = scala.util.Random.nextInt(40).toLong
    CompletableFuture.supplyAsync(
      () => compute,
      CompletableFuture.delayedExecutor(millis, TimeUnit.MILLISECONDS)
    )
  }

  override def headObject(
      request: HeadObjectRequest
  ): CompletableFuture[HeadObjectResponse] =
    Option(objects.get(request.key())) match {
      case None =>
        CompletableFuture.failedFuture(
          NoSuchKeyException.builder().message("no such key").build()
        )
      case Some(bytes) =>
        CompletableFuture.completedFuture(
          HeadObjectResponse
            .builder()
            .contentLength(bytes.length.toLong)
            .eTag("\"etag\"")
            .build()
        )
    }

  override def getObject[ReturnT](
      request: GetObjectRequest,
      transformer: AsyncResponseTransformer[GetObjectResponse, ReturnT]
  ): CompletableFuture[ReturnT] = {
    val bytes = objects.get(request.key())
    val rangePattern = "bytes=(\\d+)-(\\d*)".r
    val (start, endInclusive) = Option(request.range()) match {
      case Some(rangePattern(s, e)) =>
        val last = bytes.length.toLong - 1
        (s.toLong, if (e.isEmpty) last else math.min(e.toLong, last))
      case _ => (0L, bytes.length.toLong - 1)
    }
    delayed {
      completionOrder.add(start)
      val slice = java.util.Arrays
        .copyOfRange(bytes, start.toInt, (endInclusive + 1).toInt)
      ResponseBytes
        .fromByteArray(GetObjectResponse.builder().build(), slice)
        .asInstanceOf[ReturnT]
    }
  }

  override def createMultipartUpload(
      request: CreateMultipartUploadRequest
  ): CompletableFuture[CreateMultipartUploadResponse] = {
    val id = "upload-" + uploadCounter.incrementAndGet().toString
    uploads.put(id, new ConcurrentHashMap[Integer, Array[Byte]]())
    uploadKeys.put(id, request.key())
    CompletableFuture.completedFuture(
      CreateMultipartUploadResponse.builder().uploadId(id).build()
    )
  }

  override def uploadPart(
      request: UploadPartRequest,
      body: AsyncRequestBody
  ): CompletableFuture[UploadPartResponse] = {
    val bytes = drain(body)
    delayed {
      completionOrder.add(request.partNumber().toLong)
      uploads.get(request.uploadId()).put(request.partNumber(), bytes)
      UploadPartResponse
        .builder()
        .eTag("\"part-" + request.partNumber().toString + "\"")
        .build()
    }
  }

  override def completeMultipartUpload(
      request: CompleteMultipartUploadRequest
  ): CompletableFuture[CompleteMultipartUploadResponse] = {
    val numbers =
      request.multipartUpload().parts().asScala.map(_.partNumber().toInt).toList
    if (numbers != numbers.sorted)
      CompletableFuture.failedFuture(
        S3Exception
          .builder()
          .statusCode(400)
          .message("InvalidPartOrder")
          .build()
      )
    else {
      val parts = uploads.get(request.uploadId())
      val assembled =
        numbers.toArray.flatMap(n => parts.get(Integer.valueOf(n)))
      objects.put(uploadKeys.get(request.uploadId()), assembled)
      CompletableFuture.completedFuture(
        CompleteMultipartUploadResponse.builder().eTag("\"final\"").build()
      )
    }
  }

  override def abortMultipartUpload(
      request: AbortMultipartUploadRequest
  ): CompletableFuture[AbortMultipartUploadResponse] = {
    uploads.remove(request.uploadId())
    CompletableFuture.completedFuture(
      AbortMultipartUploadResponse.builder().build()
    )
  }

  private def drain(body: AsyncRequestBody): Array[Byte] = {
    val out = new java.io.ByteArrayOutputStream()
    val done = new CompletableFuture[Array[Byte]]()
    body.subscribe(new Subscriber[ByteBuffer] {
      def onSubscribe(subscription: Subscription): Unit =
        subscription.request(Long.MaxValue)
      def onNext(buffer: ByteBuffer): Unit = {
        val array = new Array[Byte](buffer.remaining())
        buffer.get(array)
        out.write(array)
      }
      def onError(error: Throwable): Unit = done.completeExceptionally(error)
      def onComplete(): Unit = done.complete(out.toByteArray)
    })
    done.get()
  }
}

class S3UnorderedTransferTest extends AnyFunSuite {

  private val mb = 1048576

  private def payload(length: Int): Array[Byte] =
    Array.tabulate(length)(i => ((i * 31 + i / 7) % 253).toByte)

  private def isOutOfOrder(order: List[Long]): Boolean = order != order.sorted

  test(
    "uploadFileMultipart assembles parts in order despite unordered completion"
  ) {
    val fake = new DelayingMultipartS3
    val s3 = new S3(fake, None)
    val input = payload(40 * mb + 12345)
    val response = Stream
      .chunk(Chunk.array(input))
      .covary[IO]
      .through(
        s3.uploadFileMultipart("bucket", "up", 5, 8, Nil, None, Nil)
      )
      .compile
      .lastOrError
      .unsafeRunSync()
    assert(response.contentLength == input.length.toLong)
    assert(fake.objects.get("up").sameElements(input))
    assert(isOutOfOrder(fake.completionOrder.asScala.toList))
  }

  test("downloadFileMultipart writes every part at its offset") {
    val fake = new DelayingMultipartS3
    val s3 = new S3(fake, None)
    val input = payload(9 * mb + 777)
    fake.objects.put("down", input)
    val target = Files.createTempFile("s3-unordered-", ".bin")
    try {
      s3.downloadFileMultipart("bucket", "down", 1, 8, 0, target)
        .unsafeRunSync()
      assert(Files.readAllBytes(target).sameElements(input))
      assert(isOutOfOrder(fake.completionOrder.asScala.toList))
    } finally Files.deleteIfExists(target)
  }

  test("downloadFileMultipart truncates a longer pre-existing target") {
    val fake = new DelayingMultipartS3
    val s3 = new S3(fake, None)
    val input = payload(3 * mb + 5)
    fake.objects.put("down", input)
    val target = Files.createTempFile("s3-unordered-", ".bin")
    try {
      Files.write(target, new Array[Byte](5 * mb))
      s3.downloadFileMultipart("bucket", "down", 1, 4, 0, target)
        .unsafeRunSync()
      assert(Files.readAllBytes(target).sameElements(input))
    } finally Files.deleteIfExists(target)
  }

  test("readFileMultipart keeps stream order despite unordered completion") {
    val fake = new DelayingMultipartS3
    val s3 = new S3(fake, None)
    val input = payload(9 * mb + 777)
    fake.objects.put("down", input)
    val read = s3
      .readFileMultipart("bucket", "down", 1, 8, 0L, 0)
      .compile
      .to(Array)
      .unsafeRunSync()
    assert(read.sameElements(input))
  }
}
