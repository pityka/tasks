/*
 * The MIT License
 *
 * Copyright (c) 2015 ECOLE POLYTECHNIQUE FEDERALE DE LAUSANNE, Switzerland,
 * Group Fellay
 * Modified work, Copyright (c) 2016 Istvan Bartha

 *
 * Permission is hereby granted, free of charge, to any person obtaining
 * a copy of this software and associated documentation files (the "Software"),
 * to deal in the Software without restriction, including without limitation
 * the rights to use, copy, modify, merge, publish, distribute, sublicense,
 * and/or sell copies of the Software, and to permit persons to whom the Software
 * is furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package tasks.fileservice

import java.io.{File, InputStream}

import tasks.util._
import tasks.util.config.TasksConfig
import tasks.util.eq._
import cats.effect.kernel.Resource
import cats.effect.IO
import fs2.Stream

private[tasks] object FileStorage {
  def getContentHash(is: fs2.Stream[IO, Byte]): IO[Int] = {
    val checkedSize = 1024 * 256
    is.take(checkedSize)
      .through(fs2.hashing.Hashing[IO].hash(fs2.hashing.HashAlgorithm.MD5))
      .compile
      .lastOrError
      .map(_.bytes.take(4).toByteBuffer.asIntBuffer().get())
  }
}

private[tasks] final case class RemoteUriRewrite(
    rules: List[(String, String)]
) {
  private val sorted = rules.sortBy { case (from, _) => -from.length }
  def apply(original: Uri): Uri =
    sorted.find { case (from, _) => original.uri.startsWith(from) } match {
      case None             => original
      case Some((from, to)) => Uri(to + original.uri.drop(from.length))
    }
}

private[tasks] class RemoteFileStorage(implicit
    streamHelper: StreamHelper,
    config: TasksConfig
) {

  private val rewrite = RemoteUriRewrite(config.remoteUriRewriteRules)

  private def resolve(mp: RemoteFilePath): Uri = rewrite(mp.uri)

  private def schemeChanged(mp: RemoteFilePath): Boolean =
    resolve(mp).scheme != mp.uri.scheme

  def uri(mp: RemoteFilePath): Uri = resolve(mp)

  def stream(
      path: RemoteFilePath,
      fromOffset: Long
  ): Stream[IO, Byte] =
    streamHelper.createStream(uri(path), fromOffset)

  private def getSizeAndHashIfExists(
      path: RemoteFilePath
  ): IO[Option[(Long, Int)]] = {
    val resolved = resolve(path)
    resolved.scheme match {
      case "file" => {
        val file = new File(resolved.path)
        IO.blocking(file.canRead).flatMap { canRead =>
          if (!canRead) IO.pure(None)
          else
            FileStorage
              .getContentHash(
                fs2.io.file
                  .Files[IO]
                  .readAll(fs2.io.file.Path.fromNioPath(file.toPath))
              )
              .flatMap { hash =>
                IO.blocking(file.length()).map { length =>
                  Some((length, hash))
                }
              }
        }
      }
      case "s3" | "http" | "https" =>
        streamHelper
          .getContentLengthAndETag(resolved)
          .map { case (size, etag) =>
            size.map(size => (size, etag.map(_.hashCode).getOrElse(-1)))
          }
    }
  }

  def getSizeAndHash(path: RemoteFilePath): IO[(Long, Int)] =
    getSizeAndHashIfExists(path).map {
      case Some(sizeAndHash) => sizeAndHash
      case None =>
        throw new RuntimeException(s"Size can't retrieved for $path")
    }

  def contains(path: RemoteFilePath, size: Long, hash: Int): IO[Boolean] =
    tasks.util.retryIO(s"lookup remote file $path")(
      getSizeAndHashIfExists(path)
        .map {
          case None => false
          case Some((size1, hash1)) =>
            size < 0 || (size1 === size && (schemeChanged(
              path
            ) || config.skipContentHashVerificationAfterCache || hash === hash1))
        },
      4
    )(scribe.Logger[RemoteFileStorage])

  def exportFile(path: RemoteFilePath): Resource[IO, File] = {
    val resolved = resolve(path)
    val localFile = resolved.scheme == "file" && new File(
      resolved.path.toString
    ).canRead
    if (localFile) Resource.pure(new File(resolved.path.toString))
    else {
      Resource.make({
        val file = TempFile.createTempFile("")
        stream(path, fromOffset = 0L)
          .through(
            fs2.io.file
              .Files[IO]
              .writeAll(fs2.io.file.Path.fromNioPath(file.toPath))
          )
          .compile
          .drain
          .map(_ => file)

      })(file => IO(file.delete()))
    }

  }

}

private[tasks] trait ManagedFileStorage {

  def uri(mp: ManagedFilePath): IO[Uri]

  def stream(
      path: ManagedFilePath,
      fromOffset: Long
  ): Stream[IO, Byte]

  /* If size < 0 then it must not check the size and the hash
   *  but must return true iff the file is readable
   */
  def contains(path: ManagedFilePath, size: Long, hash: Int): IO[Boolean]

  def contains(
      path: ManagedFilePath,
      retrieveSizeAndHash: Boolean
  ): IO[Option[SharedFile]]

  private[tasks] def buffer(
      path: ManagedFilePath
  ): IO[Option[Array[Byte]]] =
    contains(path, retrieveSizeAndHash = false).flatMap {
      case None => IO.pure(Option.empty[Array[Byte]])
      case Some(_) =>
        stream(path, 0L).compile
          .foldChunks(fs2.Chunk.empty[Byte])(_ ++ _)
          .map(c => Some(c.toArray))
    }

  def importFile(
      f: File,
      path: ProposedManagedFilePath,
      canMove: Boolean
  ): IO[(Long, Int, ManagedFilePath)] =
    tasks.util.retryIO(s"upload to $path")(importFile1(f, path), 4)(
      scribe.Logger[ManagedFileStorage]
    )

  private def importFile1(
      f: File,
      path: ProposedManagedFilePath
  ): IO[(Long, Int, ManagedFilePath)] = IO.unit.flatMap { _ =>
    fs2.io.file
      .Files[IO]
      .readAll(fs2.io.file.Path.fromNioPath(f.toPath))
      .through(sink(path))
      .compile
      .lastOrError
  }

  def sink(
      path: ProposedManagedFilePath
  ): fs2.Pipe[IO, Byte, (Long, Int, ManagedFilePath)]

  def exportFile(path: ManagedFilePath): Resource[IO, File]

  def sharedFolder(prefix: Seq[String]): IO[Option[File]]

  def delete(
      path: ManagedFilePath,
      expectedSize: Long,
      expectedHash: Int
  ): IO[Boolean]

}
