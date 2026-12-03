package tasks

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import cats.effect.{IO, Resource}
import cats.effect.unsafe.implicits.global

import tasks.jsonitersupport._

object StorageEncryptionResourceTest extends TestHelpers with Matchers {

  val plaintext = "abcdefgh".getBytes("UTF-8")

  val writeTask = Task[Input, SharedFile]("storage-encryption-resource", 1) {
    _ => implicit computationEnvironment =>
      SharedFile.scoped(
        fs2.Stream.chunk(fs2.Chunk.array(plaintext)),
        "payload"
      )
  }

  def run(storageEncryptionKey: Resource[IO, Option[String]]): Array[Byte] =
    withTaskSystem(
      testConfig,
      Resource.pure(None),
      Resource.pure(None),
      Resource.pure(None),
      storageEncryptionKey
    ) { implicit ts =>
      for {
        sf <- writeTask(Input(1))(ResourceRequest(1, 500))
        uri <- sf.uri
      } yield readBinaryFile(uri.path)
    }.unsafeRunSync() match {
      case Right(onDisk) => onDisk
      case Left(exit) =>
        throw new RuntimeException(s"Task system exited: $exit")
    }

}

class StorageEncryptionResourceTestSuite extends AnyFunSuite with Matchers {

  test("a key supplied as a factory resource encrypts the stored bytes") {
    val onDisk = StorageEncryptionResourceTest.run(
      Resource.pure(Some("00".repeat(32)))
    )
    onDisk.toVector should not equal StorageEncryptionResourceTest.plaintext.toVector
    onDisk.length should be > StorageEncryptionResourceTest.plaintext.length
  }

  test("no key leaves the stored bytes as plaintext") {
    val onDisk = StorageEncryptionResourceTest.run(Resource.pure(None))
    onDisk.toVector should equal(
      StorageEncryptionResourceTest.plaintext.toVector
    )
  }

}
