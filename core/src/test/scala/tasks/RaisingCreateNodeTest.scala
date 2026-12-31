package test

import org.scalatest.funsuite.{AnyFunSuite => FunSuite}
import org.scalatest.matchers.should.Matchers
import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref, Resource}
import cats.effect.unsafe.implicits.global
import cats.effect.ExitCode

import org.ekrich.config.ConfigFactory

import tasks.{
  Task,
  withTaskSystem,
  TestHelpers,
  codeVersionFromTasksConfig,
  tasksConfig
}
import tasks.jsonitersupport._
import tasks.elastic._
import tasks.shared._
import tasks.util.config.TasksConfig

import scala.concurrent.duration._

object RaisingCreateNodeTest extends TestHelpers {

  val MaxNodes = 2

  val sleepingTask = Task[Input, Int]("raisingCreateNodeTask", 1) { _ => _ =>
    IO.sleep(60.seconds).as(0)
  }

  class RaisingCreateNode(counter: Ref[IO, Int]) extends CreateNode {
    def requestOneNewJobFromJobScheduler(
        requestSize: ResourceRequest
    )(implicit
        config: TasksConfig
    ): IO[Either[String, (PendingJobId, ResourceAvailable)]] =
      counter.update(_ + 1) *>
        IO.raiseError(new RuntimeException("node request raised"))
  }

  class NoOpShutdown extends ShutdownNode with ShutdownSelfNode {
    def shutdownRunningNode(nodeName: RunningJobId): IO[Unit] = IO.unit
    def shutdownRunningNode(
        exitCode: Deferred[IO, ExitCode],
        nodeName: RunningJobId
    ): IO[Unit] = IO.unit
    def shutdownPendingNode(nodeName: PendingJobId): IO[Unit] = IO.unit
  }

  class RaisingCreateNodeFactory(counter: Ref[IO, Int])
      extends CreateNodeFactory {
    def apply(
        master: tasks.util.SimpleSocketAddress,
        masterPrefix: String,
        codeAddress: CodeAddress
    ) = new RaisingCreateNode(counter)
  }

  object FixedGetNodeName extends GetNodeName {
    def getNodeName(config: TasksConfig) =
      IO.pure(RunningJobId(config.nodeName))
  }

  def elasticSupport(
      counter: Ref[IO, Int]
  ): Resource[IO, Option[ElasticSupport]] =
    Resource.pure(
      Some(
        ElasticSupport(
          hostConfig = None,
          shutdownFromNodeRegistry = new NoOpShutdown,
          shutdownFromWorker = new NoOpShutdown,
          createNodeFactory = new RaisingCreateNodeFactory(counter),
          getNodeName = FixedGetNodeName
        )
      )
    )

  val config = {
    val tmp = tasks.util.TempFile.createTempFile(".temp")
    tmp.delete
    ConfigFactory.parseString(
      s"""tasks.fileservice.storageURI=${tmp.getAbsolutePath}
      hosts.numCPU = 0
      tasks.addShutdownHook = false
      tasks.elastic.maxNodes = $MaxNodes
      tasks.elastic.maxNodesCumulative = 1000
      tasks.disableRemoting = false
      """
    )
  }

  def run: IO[Int] =
    Ref.of[IO, Int](0).flatMap { counter =>
      withTaskSystem(
        config,
        Resource.pure(None),
        elasticSupport(counter)
      ) { implicit ts =>
        val n = 10
        val submit = IO
          .parTraverseN(n)((1 to n).toList) { i =>
            sleepingTask(Input(i))(
              tasks
                .ResourceRequest(cpu = (1, 1), memory = 1, scratch = 0, gpu = 0)
            ).attempt.void
          }
          .start

        for {
          fiber <- submit
          _ <- IO.sleep(5.seconds)
          c <- counter.get
          _ <- fiber.cancel
        } yield c
      }.map(_.toOption.get)
    }
}

class RaisingCreateNodeTestSuite extends FunSuite with Matchers {

  test("a node request that raises releases its in-flight slot") {
    val count = RaisingCreateNodeTest.run.unsafeRunSync()
    count should be > RaisingCreateNodeTest.MaxNodes
  }

}
