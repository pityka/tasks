package tasks

import org.scalatest.funsuite.{AnyFunSuite => FunSuite}
import org.scalatest.matchers.should.Matchers

import tasks.fileservice._
import tasks.util._
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.ekrich.config.ConfigFactory

class CheckContentEqualityTestSuite
    extends FunSuite
    with Matchers
    with TestHelpers {

  implicit val tconfig: tasks.util.config.TasksConfig =
    tasks.util.config.parse(() =>
      ConfigFactory
        .parseString(
          "tasks.fileservice.folderFileStorageCompleteFileCheck = true"
        )
        .withFallback(ConfigFactory.load())
    )

  test(
    "re-importing identical file should not create .old.0 backup"
  ) {
    val folder = {
      val t = TempFile.createTempFile("equalitytest")
      t.delete
      assert(t.mkdir)
      t
    }

    val fs = new FolderFileStorage(folder)
    val data = "hello world".getBytes

    val source1 = TempFile.createTempFile(".src1")
    writeBinaryToFile(source1, data)

    val source2 = TempFile.createTempFile(".src2")
    writeBinaryToFile(source2, data)

    val proposed = ProposedManagedFilePath(Vector("test", "file.txt"))

    (for {
      _ <- fs.importFile(source1, proposed, canMove = false)
      _ <- fs.importFile(source2, proposed, canMove = false)
    } yield {
      // With the fix, checkContentEquality correctly detects identical files,
      // so no backup is created. With the bug, .old.0 would exist because
      // checkContentEquality wrongly returned false for non-empty identical files.
      val backup =
        new java.io.File(
          folder,
          "test" + java.io.File.separator + "file.txt.old.0"
        )
      backup.exists shouldBe false
    }).unsafeRunSync()
  }

  test(
    "re-importing different file should create .old.0 backup"
  ) {
    val folder = {
      val t = TempFile.createTempFile("inequalitytest")
      t.delete
      assert(t.mkdir)
      t
    }

    val fs = new FolderFileStorage(folder)

    val source1 = TempFile.createTempFile(".src1")
    writeBinaryToFile(source1, "content A".getBytes)

    val source2 = TempFile.createTempFile(".src2")
    writeBinaryToFile(source2, "content B".getBytes)

    val proposed = ProposedManagedFilePath(Vector("test", "file.txt"))

    (for {
      _ <- fs.importFile(source1, proposed, canMove = false)
      _ <- fs.importFile(source2, proposed, canMove = false)
    } yield {
      // Different content — old file should be renamed to .old.0
      val backup =
        new java.io.File(
          folder,
          "test" + java.io.File.separator + "file.txt.old.0"
        )
      backup.exists shouldBe true
    }).unsafeRunSync()
  }

  private def freshFolder(name: String) = {
    val t = TempFile.createTempFile(name)
    t.delete
    assert(t.mkdir)
    t
  }

  private def reimportReplaces(first: Array[Byte], second: Array[Byte]) = {
    val folder = freshFolder("lengthtest")
    val fs = new FolderFileStorage(folder)
    val source1 = TempFile.createTempFile(".src1")
    writeBinaryToFile(source1, first)
    val source2 = TempFile.createTempFile(".src2")
    writeBinaryToFile(source2, second)
    val proposed = ProposedManagedFilePath(Vector("test", "file.txt"))

    (for {
      _ <- fs.importFile(source1, proposed, canMove = false)
      imported <- fs.importFile(source2, proposed, canMove = false)
      stored = new java.io.File(
        folder,
        "test" + java.io.File.separator + "file.txt"
      )
      storedMatches <- fs.contains(imported._3, imported._1, imported._2)
    } yield {
      stored.length shouldBe second.length.toLong
      storedMatches shouldBe true
      new java.io.File(
        folder,
        "test" + java.io.File.separator + "file.txt.old.0"
      ).exists shouldBe true
    }).unsafeRunSync()
  }

  test("re-importing a non-empty file over an empty file replaces it") {
    reimportReplaces(Array.emptyByteArray, "content".getBytes)
  }

  test("re-importing a longer file over its prefix replaces it") {
    val prefix = Array.fill[Byte](65536)(7.toByte)
    reimportReplaces(prefix, prefix ++ "tail".getBytes)
  }

  test("a path that resolves outside of the storage folder is rejected") {
    val folder = freshFolder("escapetest")
    val fs = new FolderFileStorage(folder)
    val source = TempFile.createTempFile(".src")
    writeBinaryToFile(source, "x".getBytes)
    val proposed = ProposedManagedFilePath(Vector("..", "escaped.txt"))
    an[IllegalArgumentException] should be thrownBy fs
      .importFile(source, proposed, canMove = false)
      .unsafeRunSync()
    new java.io.File(folder.getParentFile, "escaped.txt").exists shouldBe false
  }

}
