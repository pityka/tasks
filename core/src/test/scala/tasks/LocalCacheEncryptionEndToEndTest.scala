package tasks

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import cats.effect.{IO, Resource}
import cats.effect.unsafe.implicits.global
import org.ekrich.config.ConfigFactory

import java.io.File

import tasks.jsonitersupport._

object LocalCacheEncryptionEndToEndTest extends TestHelpers with Matchers {

  val plaintext = "the-secret-local-cache-payload".getBytes("UTF-8")

  val writeTask = Task[Input, SharedFile]("local-cache-encryption-e2e", 1) {
    _ => implicit computationEnvironment =>
      SharedFile.scoped(
        fs2.Stream.chunk(fs2.Chunk.array(plaintext)),
        "payload"
      )
  }

  def freshDir(prefix: String): File = {
    val f = tasks.util.TempFile.createTempFile(prefix)
    f.delete()
    f
  }

  def config(cacheRoot: File): org.ekrich.config.Config = {
    val storage = freshDir(".storage")
    ConfigFactory.parseString(
      s"""tasks.fileservice.storageURI=${storage.getAbsolutePath}
      hosts.numCPU=4
      tasks.fileservice.encryptMainStorage=false
      tasks.fileservice.encryptLocalFileCache=true
      tasks.fileservice.localFileCacheRoot="${cacheRoot.getAbsolutePath}"
      """
    )
  }

  def run(
      storageEncryptionKey: Resource[IO, Option[String]],
      cacheRoot: File
  ): (Array[Byte], Array[Byte]) =
    withTaskSystem(
      config(cacheRoot),
      Resource.pure(None),
      Resource.pure(None),
      Resource.pure(None),
      storageEncryptionKey
    ) { implicit ts =>
      for {
        sf <- writeTask(Input(1))(ResourceRequest(1, 500))
        mainUri <- sf.uri
        mainOnDisk = readBinaryFile(mainUri.path)
        cacheContent <- sf.filePersistent.use(f =>
          IO(readBinaryFile(f.getCanonicalPath))
        )
      } yield (mainOnDisk, cacheContent)
    }.unsafeRunSync() match {
      case Right(result) => result
      case Left(exit) =>
        throw new RuntimeException(s"Task system exited: $exit")
    }

}

class LocalCacheEncryptionEndToEndTestSuite extends AnyFunSuite with Matchers {

  test(
    "main storage stays plaintext while the local cache is encrypted with the shared key"
  ) {
    val cacheRoot = LocalCacheEncryptionEndToEndTest.freshDir("cacheroot")
    val key = "00".repeat(32)

    val (mainOnDisk, cacheContent) =
      LocalCacheEncryptionEndToEndTest.run(Resource.pure(Some(key)), cacheRoot)

    mainOnDisk.toVector should equal(
      LocalCacheEncryptionEndToEndTest.plaintext.toVector
    )
    cacheContent.toVector should equal(
      LocalCacheEncryptionEndToEndTest.plaintext.toVector
    )

    val cachedFiles = cacheRoot.listFiles.toList.filter(_.isFile)
    cachedFiles.size should equal(1)
    val cachedBytes =
      LocalCacheEncryptionEndToEndTest.readBinaryFile(
        cachedFiles.head.getCanonicalPath
      )
    cachedBytes.toVector should not equal LocalCacheEncryptionEndToEndTest.plaintext.toVector
    cachedBytes.length should be > LocalCacheEncryptionEndToEndTest.plaintext.length
  }

  test(
    "enabling local cache encryption without a key fails the task system startup"
  ) {
    val cacheRoot = LocalCacheEncryptionEndToEndTest.freshDir("cacheroot-nokey")
    an[Exception] should be thrownBy
      LocalCacheEncryptionEndToEndTest.run(Resource.pure(None), cacheRoot)
  }

}
