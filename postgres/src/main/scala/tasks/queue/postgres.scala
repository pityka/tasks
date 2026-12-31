package tasks.queue
import tasks.queue.QueueImpl._

import cats.effect._
import skunk._
import natchez.Trace.Implicits.noop
import skunk.util.Origin
import skunk.data.TransactionIsolationLevel
import skunk.data.TransactionAccessMode

object Postgres {

  def makeTransaction(
      table: String,
      host: String,
      port: Int,
      user: String,
      database: String,
      password: Option[String]
  ): Resource[IO, tasks.util.Transaction[tasks.queue.QueueImpl.State]] = Session
    .single[IO](
      host = host,
      port = port,
      user = user,
      database = database,
      password = password
    )
    .flatMap { session => makeTransaction(session, table) }

  def makeTransaction(
      session: Session[IO],
      table: String
  ): Resource[IO, tasks.util.Transaction[tasks.queue.QueueImpl.State]] = {
    assert(table.matches("[a-zA-Z0-9]+"), "table name must match [a-zA-Z0-9]+")
    import skunk.implicits._
    import skunk.codec.all._
    val prepare = session.transaction.use { _ =>
      val created = session
        .execute(
          Command(
            s"CREATE TABLE if not exists $table (value text)",
            Origin.unknown,
            Void.codec
          )
        )
      val createdResults = session
        .execute(
          Command(
            s"CREATE TABLE if not exists ${table}results (address text primary key, value text)",
            Origin.unknown,
            Void.codec
          )
        )
      val count = session
        .unique(
          Query(
            s"select count(*) from $table",
            Origin.unknown,
            Void.codec,
            int8
          )
        )

      val insert = count.flatMap(i =>
        if (i == 0)
          session
            .prepare(
              Command(
                s"insert into $table values ($$1)",
                Origin.unknown,
                varchar
              )
            )
            .flatMap(_.execute(SerializableQueueState.emptyStateAsString))
        else IO.unit
      )

      created *> createdResults *> insert
    }
    Resource.eval(prepare.map(_ => new PostgresTransaction(session, table)))

  }

  private[tasks] class PostgresTransaction(
      session: Session[IO],
      table: String
  ) extends tasks.util.Transaction[tasks.queue.QueueImpl.State]
      with ProxyResultStore {
    import skunk.implicits._
    import skunk.codec.all._

    private val resultsTable: String = table + "results"

    private val sessionLock: cats.effect.std.Mutex[IO] =
      cats.effect.std.Mutex.in[SyncIO, IO].unsafeRunSync()

    private def exclusive[A](io: IO[A]): IO[A] = sessionLock.lock.surround(io)

    private def serializationRetryBackoff(attempt: Int): IO[Unit] =
      IO(scala.util.Random.nextInt(10)).flatMap { jitterMillis =>
        IO.sleep(
          scala.concurrent.duration.FiniteDuration(
            math.min(1000L, 10L << math.min(attempt, 7)) + jitterMillis,
            java.util.concurrent.TimeUnit.MILLISECONDS
          )
        )
      }

    override def flatModify[B](update: State => (State, IO[B])): IO[B] = {
      val tx = session
        .transaction(
          TransactionIsolationLevel.Serializable,
          TransactionAccessMode.ReadWrite
        )
        .use { _ =>
          readState.flatMap { state =>
            val (updated, sideEffect) = update(state)
            if (updated == state) IO.pure(sideEffect)
            else {
              val str = new String(
                SerializableQueueState.encode(updated),
                java.nio.charset.StandardCharsets.UTF_8
              )
              val command =
                Command(s"UPDATE $table SET value = $$1", Origin.unknown, text)
              session.prepare(command).flatMap(_.execute(str)).map { _ =>
                sideEffect
              }
            }
          }
        }
      def loop(attempt: Int): IO[IO[B]] = exclusive(tx).recoverWith {
        case SqlState.SerializationFailure(_) =>
          IO(
            scribe.info(
              s"Transaction failed to commit due to serialization failure (an other transaction in process). Try again."
            )
          ) *> serializationRetryBackoff(attempt) *> loop(attempt + 1)
      }

      IO.uncancelable { poll =>
        poll(loop(0)).flatten
      }
    }

    private def readState: IO[State] = {
      val query = Query(
        s"SELECT value FROM $table limit 1",
        Origin.unknown,
        Void.codec,
        text
      )
      val raw = session.option(query)
      raw.map {
        case None      => State.empty
        case Some(raw) => SerializableQueueState.decode(raw)
      }
    }

    override def get: IO[State] = exclusive(readState)

    override def putProxyResult(
        address: tasks.util.message.Address,
        result: QueueImpl.ProxyResult
    ): IO[Unit] = {
      val value = new String(
        QueueStateCodecs.encode(result)(QueueStateCodecs.proxyResultCodec),
        java.nio.charset.StandardCharsets.UTF_8
      )
      val command = Command(
        s"INSERT INTO $resultsTable (address, value) VALUES ($$1, $$2) " +
          "ON CONFLICT (address) DO UPDATE SET value = EXCLUDED.value",
        Origin.unknown,
        text ~ text
      )
      exclusive(
        session.prepare(command).flatMap(_.execute((address.value, value))).void
      )
    }

    override def pollProxyResult(
        address: tasks.util.message.Address
    ): IO[Option[QueueImpl.ProxyResult]] = {
      val selectQuery = Query(
        s"SELECT value FROM $resultsTable WHERE address = $$1",
        Origin.unknown,
        text,
        text
      )
      exclusive(
        session.prepare(selectQuery).flatMap(_.option(address.value)).flatMap {
          case None => IO.pure(Option.empty[QueueImpl.ProxyResult])
          case Some(value) =>
            val deleteCommand = Command(
              s"DELETE FROM $resultsTable WHERE address = $$1",
              Origin.unknown,
              text
            )
            session
              .prepare(deleteCommand)
              .flatMap(_.execute(address.value))
              .as(
                (Some(
                  QueueStateCodecs.decode(
                    value.getBytes(java.nio.charset.StandardCharsets.UTF_8)
                  )(QueueStateCodecs.proxyResultCodec)
                ): Option[QueueImpl.ProxyResult])
              )
        }
      )
    }

    override def dropProxyResultsForSession(sessionId: String): IO[Unit] = {
      val selectAll = Query(
        s"SELECT address FROM $resultsTable",
        Origin.unknown,
        Void.codec,
        text
      )
      exclusive(session.execute(selectAll).flatMap { addresses =>
        val toDelete =
          addresses.filter(a => tasks.util.SessionId.belongsTo(a, sessionId))
        val deleteCommand = Command(
          s"DELETE FROM $resultsTable WHERE address = $$1",
          Origin.unknown,
          text
        )
        session.prepare(deleteCommand).flatMap { pc =>
          toDelete.foldLeft(IO.unit)((acc, a) => acc *> pc.execute(a).void)
        }
      })
    }

    override def clearAllProxyResults: IO[Unit] =
      exclusive(
        session
          .execute(
            Command(
              s"DELETE FROM $resultsTable",
              Origin.unknown,
              Void.codec
            )
          )
          .void
      )

  }

}
