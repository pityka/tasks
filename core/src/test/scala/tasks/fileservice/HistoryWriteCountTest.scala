package tasks.fileservice

import java.util.concurrent.atomic.AtomicInteger

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.ekrich.config.ConfigFactory
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import tasks.util.TempFile
import tasks.util.config.TasksConfig

class HistoryWriteCountTest extends AnyFunSuite with Matchers {

  implicit val tconfig: TasksConfig =
    tasks.util.config.parse(() =>
      ConfigFactory
        .parseString("tasks.fileservice.writeFileHistories = true")
        .withFallback(ConfigFactory.load())
    )

  implicit val streamHelper: StreamHelper =
    new StreamHelper(
      s3Client = None,
      httpClient = None,
      s3DownloadPartSizeMB = 1,
      s3DownloadParallelism = 64,
      s3MultipartThreshold = 1024L * 1024 * 10,
      s3DownloadRetries = 0
    )

  test("createFromStream writes the history file once") {
    val folder = {
      val t = TempFile.createTempFile("historycount")
      t.delete
      assert(t.mkdir)
      t
    }
    val historyWrites = new AtomicInteger(0)
    val storage = new FolderFileStorage(folder) {
      override def sink(
          path: ProposedManagedFilePath
      ): fs2.Pipe[IO, Byte, (Long, Int, ManagedFilePath)] = {
        if (path.name.endsWith(".history")) historyWrites.incrementAndGet()
        super.sink(path)
      }
    }
    implicit val service: FileServiceComponent =
      FileServiceComponent(storage, new RemoteFileStorage)
    implicit val prefix: FileServicePrefix = FileServicePrefix(Vector("p"))
    implicit val historyContext: HistoryContext =
      HistoryContextImpl(History.TaskVersion("task", 1), "code", None)

    SharedFileHelper
      .createFromStream(
        fs2.Stream.chunk(fs2.Chunk.array("payload".getBytes)),
        "data.txt"
      )
      .unsafeRunSync()

    historyWrites.get shouldBe 1
  }

}
