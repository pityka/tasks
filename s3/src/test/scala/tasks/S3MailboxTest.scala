package tasks

import org.scalatest.funsuite.{AnyFunSuite => FunSuite}
import org.scalatest.matchers.should.Matchers

import cats.effect.IO
import cats.effect.unsafe.implicits.global

import scala.concurrent.duration._

import tasks.queue.ProxyResultStore
import tasks.queue.QueueImpl
import tasks.queue.S3QueueState
import tasks.util.SessionId
import tasks.util.message.Address

class S3MailboxTest extends FunSuite with Matchers {

  private val bucket = "mailbox-bucket"
  private val stateKey = "queue-state"

  private def result(tag: String): QueueImpl.ProxyResult =
    QueueImpl.ProxyResultSuccess(
      tasks.queue.UntypedResult(
        files = Set.empty,
        data = tasks.queue.Base64Data(tag),
        mutableFiles = None
      ),
      retrievedFromCache = false
    )

  private def withStore[A](
      client: FakeS3AsyncClient
  )(f: ProxyResultStore => IO[A]): A =
    S3QueueState
      .makeTransaction(
        client = client,
        bucket = bucket,
        key = stateKey,
        retryBaseDelay = 1.millisecond
      )
      .use {
        case store: ProxyResultStore => f(store)
        case other =>
          IO.raiseError(
            new RuntimeException(s"expected a ProxyResultStore, got $other")
          )
      }
      .unsafeRunSync()

  test("putProxyResult then pollProxyResult delivers once and then drops it") {
    val client = new FakeS3AsyncClient()
    val address = Address("proxy-a")
    val (first, second) = withStore(client) { store =>
      for {
        _ <- store.putProxyResult(address, result("YQ=="))
        a <- store.pollProxyResult(address)
        b <- store.pollProxyResult(address)
      } yield (a, b)
    }
    first shouldBe defined
    second shouldBe empty
  }

  test(
    "results live under the state key's results prefix, not in the state object"
  ) {
    val client = new FakeS3AsyncClient()
    withStore(client)(_.putProxyResult(Address("proxy-b"), result("Yg==")))
    client.keys.exists(_.startsWith(stateKey + ".results/")) shouldBe true
    client.keys.contains(stateKey) shouldBe false
  }

  test("dropProxyResultsForSession removes only the dead session's results") {
    val client = new FakeS3AsyncClient()
    val deadAddr = Address(SessionId.tag("deadsession000000", "ProxyTask-x"))
    val liveAddr = Address("live-proxy")
    withStore(client) { store =>
      store.putProxyResult(deadAddr, result("ZA==")) *>
        store.putProxyResult(liveAddr, result("bA==")) *>
        store.dropProxyResultsForSession("deadsession000000")
    }
    val (live, dead) = withStore(client) { store =>
      for {
        l <- store.pollProxyResult(liveAddr)
        d <- store.pollProxyResult(deadAddr)
      } yield (l, d)
    }
    live shouldBe defined
    dead shouldBe empty
  }

  test("clearAllProxyResults removes every per-proxy result") {
    val client = new FakeS3AsyncClient()
    withStore(client) { store =>
      store.putProxyResult(Address("p1"), result("MQ==")) *>
        store.putProxyResult(Address("p2"), result("Mg==")) *>
        store.clearAllProxyResults
    }
    val remaining = withStore(client) { store =>
      for {
        a <- store.pollProxyResult(Address("p1"))
        b <- store.pollProxyResult(Address("p2"))
      } yield List(a, b).flatten
    }
    remaining shouldBe empty
  }

}
