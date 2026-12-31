package tasks.fileservice

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.ekrich.config.ConfigFactory
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import tasks.util.config.TasksConfig
import tasks.util.Uri

class RemoteFileStorageRewriteTest extends AnyFunSuite with Matchers {

  def configWith(hocon: String): TasksConfig =
    tasks.util.config.parse(() =>
      ConfigFactory.parseString(hocon).withFallback(ConfigFactory.load())
    )

  def plainStream: StreamHelper =
    new StreamHelper(
      s3Client = None,
      httpClient = None,
      s3DownloadPartSizeMB = 1,
      s3DownloadParallelism = 64,
      s3MultipartThreshold = 1024L * 1024 * 10,
      s3DownloadRetries = 0
    )

  def rw(c: TasksConfig): RemoteUriRewrite =
    RemoteUriRewrite(c.remoteUriRewriteRules)

  test("RemoteUriRewrite is identity when no rules are configured") {
    val c = configWith("")
    rw(c)(Uri("s3://bucket/key")) shouldBe Uri("s3://bucket/key")
  }

  test(
    "RemoteUriRewrite applies the longest matching prefix and may change scheme"
  ) {
    val c = configWith(
      "tasks.fileservice.remote.uriRewrite = [ { from = \"file:///data/\", to = \"s3://newbucket/root/\" }, { from = \"file:///data/old/\", to = \"s3://newbucket/moved/\" } ]"
    )
    rw(c)(Uri("file:///data/old/x/y.bam")) shouldBe Uri(
      "s3://newbucket/moved/x/y.bam"
    )
    rw(c)(Uri("file:///data/other/z")) shouldBe Uri(
      "s3://newbucket/root/other/z"
    )
    rw(c)(Uri("https://host/p")) shouldBe Uri("https://host/p")
  }

  test(
    "a recorded RemoteFilePath serializes its logical uri regardless of config"
  ) {
    import com.github.plokhotnyuk.jsoniter_scala.core._
    val handle: FilePath = RemoteFilePath(Uri("file:///data/old/x.bam"))
    val serialized = new String(writeToArray(handle), "UTF-8")
    serialized should include("file:///data/old/x.bam")
  }

  test("getSizeAndHash and contains resolve a file to file rewrite") {
    val tmpDir = java.nio.file.Files.createTempDirectory("rewrite-test")
    val target = tmpDir.resolve("moved.txt")
    java.nio.file.Files.write(target, "hello world".getBytes("UTF-8"))

    implicit val c: TasksConfig = configWith(
      "tasks.fileservice.remote.uriRewrite = [ { from = \"file:///does/not/exist/\", to = \"file://" + tmpDir.toString + "/\" } ]"
    )
    implicit val sh: StreamHelper = plainStream
    val storage = new RemoteFileStorage

    val recorded = RemoteFilePath(Uri("file:///does/not/exist/moved.txt"))

    val (size, hash) = storage.getSizeAndHash(recorded).unsafeRunSync()
    size shouldBe 11L
    storage.contains(recorded, size, hash).unsafeRunSync() shouldBe true
    storage.contains(recorded, size, hash + 1).unsafeRunSync() shouldBe false
    storage.uri(recorded) shouldBe Uri(
      "file://" + tmpDir.toString + "/moved.txt"
    )
  }

  test("a cross scheme rewrite verifies by size only") {
    val stub = new StreamHelper(
      s3Client = None,
      httpClient = None,
      s3DownloadPartSizeMB = 1,
      s3DownloadParallelism = 64,
      s3MultipartThreshold = 1024L * 1024 * 10,
      s3DownloadRetries = 0
    ) {
      override def getContentLengthAndETag(
          uri: Uri
      ): IO[(Option[Long], Option[String])] =
        IO.pure((Some(123L), Some("etag-after-migration")))
    }

    implicit val c: TasksConfig = configWith(
      "tasks.fileservice.remote.uriRewrite = [ { from = \"file:///data/\", to = \"s3://newbucket/root/\" } ]"
    )
    implicit val sh: StreamHelper = stub
    val storage = new RemoteFileStorage

    val recorded = RemoteFilePath(Uri("file:///data/x.bam"))

    storage.contains(recorded, 123L, 987654321).unsafeRunSync() shouldBe true
  }

  test("contains returns false for a missing local remote file") {
    implicit val c: TasksConfig = configWith("")
    implicit val sh: StreamHelper = plainStream
    val storage = new RemoteFileStorage
    val missing = java.io.File.createTempFile("missing", ".txt")
    missing.delete()
    val recorded = RemoteFilePath(Uri("file://" + missing.getAbsolutePath))
    storage.contains(recorded, 11L, 0).unsafeRunSync() shouldBe false
    storage.contains(recorded, -1L, 0).unsafeRunSync() shouldBe false
  }

  test("contains returns false for a missing s3 or http remote file") {
    val stub = new StreamHelper(
      s3Client = None,
      httpClient = None,
      s3DownloadPartSizeMB = 1,
      s3DownloadParallelism = 64,
      s3MultipartThreshold = 1024L * 1024 * 10,
      s3DownloadRetries = 0
    ) {
      override def getContentLengthAndETag(
          uri: Uri
      ): IO[(Option[Long], Option[String])] =
        IO.pure((None, None))
    }
    implicit val c: TasksConfig = configWith("")
    implicit val sh: StreamHelper = stub
    val storage = new RemoteFileStorage
    storage
      .contains(RemoteFilePath(Uri("s3://bucket/gone")), 5L, 0)
      .unsafeRunSync() shouldBe false
  }

  test("a same scheme rewrite keeps content hash verification") {
    val stub = new StreamHelper(
      s3Client = None,
      httpClient = None,
      s3DownloadPartSizeMB = 1,
      s3DownloadParallelism = 64,
      s3MultipartThreshold = 1024L * 1024 * 10,
      s3DownloadRetries = 0
    ) {
      override def getContentLengthAndETag(
          uri: Uri
      ): IO[(Option[Long], Option[String])] =
        IO.pure((Some(123L), Some("new-etag")))
    }

    implicit val c: TasksConfig = configWith(
      "tasks.fileservice.remote.uriRewrite = [ { from = \"s3://old/\", to = \"s3://new/\" } ]"
    )
    implicit val sh: StreamHelper = stub
    val storage = new RemoteFileStorage

    val recorded = RemoteFilePath(Uri("s3://old/x.bam"))

    storage.contains(recorded, 123L, 987654321).unsafeRunSync() shouldBe false
  }
}
