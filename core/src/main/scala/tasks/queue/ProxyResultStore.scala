package tasks.queue

import cats.effect.IO
import cats.effect.kernel.Ref

import tasks.util.SessionId
import tasks.util.Transaction
import tasks.util.message.Address

private[tasks] trait ProxyResultStore {
  def putProxyResult(address: Address, result: QueueImpl.ProxyResult): IO[Unit]
  def pollProxyResult(address: Address): IO[Option[QueueImpl.ProxyResult]]
  def dropProxyResultsForSession(session: String): IO[Unit]
  def clearAllProxyResults: IO[Unit]
}

private[tasks] class RefProxyResultStore(
    ref: Ref[IO, Map[Address, QueueImpl.ProxyResult]]
) extends ProxyResultStore {
  def putProxyResult(
      address: Address,
      result: QueueImpl.ProxyResult
  ): IO[Unit] = ref.update(_.updated(address, result))

  def pollProxyResult(
      address: Address
  ): IO[Option[QueueImpl.ProxyResult]] =
    ref.modify { current =>
      current.get(address) match {
        case Some(result) => (current - address, Some(result))
        case None         => (current, None)
      }
    }

  def dropProxyResultsForSession(session: String): IO[Unit] =
    ref.update(_.filterNot { case (address, _) =>
      SessionId.belongsTo(address.value, session)
    })

  def clearAllProxyResults: IO[Unit] = ref.set(Map.empty)
}

private[tasks] object RefProxyResultStore {
  def make: IO[RefProxyResultStore] =
    Ref
      .of[IO, Map[Address, QueueImpl.ProxyResult]](Map.empty)
      .map(new RefProxyResultStore(_))
}

private[tasks] class RefQueueState(
    stateRef: Ref[IO, QueueImpl.State],
    proxyStore: ProxyResultStore
) extends Transaction[QueueImpl.State]
    with ProxyResultStore {
  def get: IO[QueueImpl.State] = stateRef.get
  def flatModify[B](
      update: QueueImpl.State => (QueueImpl.State, IO[B])
  ): IO[B] = stateRef.flatModify(update)
  def putProxyResult(
      address: Address,
      result: QueueImpl.ProxyResult
  ): IO[Unit] = proxyStore.putProxyResult(address, result)
  def pollProxyResult(
      address: Address
  ): IO[Option[QueueImpl.ProxyResult]] = proxyStore.pollProxyResult(address)
  def dropProxyResultsForSession(session: String): IO[Unit] =
    proxyStore.dropProxyResultsForSession(session)
  def clearAllProxyResults: IO[Unit] = proxyStore.clearAllProxyResults
}

private[tasks] object RefQueueState {
  private val proxyRefs =
    new java.util.concurrent.ConcurrentHashMap[
      Ref[IO, QueueImpl.State],
      Ref[IO, Map[Address, QueueImpl.ProxyResult]]
    ]()

  def fromStateRef(stateRef: Ref[IO, QueueImpl.State]): RefQueueState = {
    val proxyRef = proxyRefs.computeIfAbsent(
      stateRef,
      _ => Ref.unsafe[IO, Map[Address, QueueImpl.ProxyResult]](Map.empty)
    )
    new RefQueueState(stateRef, new RefProxyResultStore(proxyRef))
  }
}
