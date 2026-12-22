/*
 * The MIT License
 *
 * Copyright (c) 2026 Istvan Bartha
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
 */

package tasks

import cats.effect.IO
import cats.effect.std.Console
import cats.effect.unsafe.implicits.global
import org.ekrich.config.ConfigFactory
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.typelevel.otel4s.context.LocalProvider
import org.typelevel.otel4s.sdk.common.Diagnostic
import org.typelevel.otel4s.sdk.context.{Context, LocalContextProvider}
import org.typelevel.otel4s.sdk.metrics.data.{
  MetricData,
  MetricPoints,
  PointData
}
import org.typelevel.otel4s.sdk.testkit.metrics.MetricsTestkit
import tasks.queue.{HashedTaskDescription, QueueImpl, QueueMetrics, TaskId}

class QueueMetricsTest extends AnyFunSuite with Matchers {

  // Implicits the testkit needs (Async[IO] is built-in).
  // Args are passed via implicit resolution so the source works on both
  // Scala 2.13 (positional) and Scala 3 (using) without `using` keyword.
  private implicit val diagnostic: Diagnostic[IO] =
    Diagnostic.fromConsole[IO]
  private implicit val localProvider: LocalContextProvider[IO] =
    LocalProvider.fromLiftIO[IO, Context]

  private val testConfig =
    tasks.util.config.parse(() =>
      ConfigFactory.load(ConfigFactory.parseString(""))
    )

  private def collect(
      stateSnapshot: IO[QueueImpl.State] = IO.pure(QueueImpl.State.empty)
  )(
      body: QueueMetrics => IO[Unit]
  ): List[MetricData] =
    MetricsTestkit
      .inMemory[IO]()
      .use { testkit =>
        QueueMetrics
          .make(testkit.meterProvider, stateSnapshot)(testConfig)
          .use { qm =>
            // collectMetrics must run inside the QueueMetrics resource scope:
            // observable gauge callbacks are unregistered when the resource closes.
            body(qm) *> testkit.collectMetrics
          }
      }
      .unsafeRunSync()

  private def find(metrics: List[MetricData], name: String): MetricData =
    metrics
      .find(_.name == name)
      .getOrElse(
        fail(
          s"metric $name not found; got: ${metrics.map(_.name).mkString(", ")}"
        )
      )

  private def sumPointsByTask(
      m: MetricData,
      taskId: String,
      version: String
  ): Long =
    m.data match {
      case s: MetricPoints.Sum =>
        s.points.toVector.collect {
          case p: PointData.LongNumber
              if attr(p.attributes, QueueMetrics.idKey) == Some(taskId) &&
                attr(p.attributes, QueueMetrics.versionKey) == Some(version) =>
            p.value
        }.sum
      case _ => fail(s"$m is not a Sum")
    }

  private def attr(
      attrs: org.typelevel.otel4s.Attributes,
      key: String
  ): Option[String] = attrs.get[String](key).map(_.value)

  private val descA = HashedTaskDescription(TaskId("alignment", 3), "hash-a")
  private val descB = HashedTaskDescription(TaskId("variant_call", 1), "hash-b")

  test(
    "one collection reads the queue state once, not once per observable instrument"
  ) {
    val reads = cats.effect.kernel.Ref.of[IO, Int](0).unsafeRunSync()

    val metrics = collect(reads.update(_ + 1).as(QueueImpl.State.empty)) { _ =>
      IO.unit
    }

    val observableInstruments = metrics.count { m =>
      m.name.startsWith("tasks.queued.") ||
      m.name.startsWith("tasks.running.") ||
      m.name.startsWith("tasks.nodes.") ||
      m.name.startsWith("tasks.launchers.") ||
      m.name.startsWith("tasks.resources.")
    }

    withClue(s"observable instruments collected: $observableInstruments: ") {
      observableInstruments should be > 1
    }

    reads.get.unsafeRunSync() shouldBe 1
  }

  test(
    "onTaskDone and onTaskFailed increment the completed/failed counters per task"
  ) {
    val metrics = collect() { qm =>
      qm.onTaskDone(descA, 1000L) *>
        qm.onTaskDone(descA, 1000L) *>
        qm.onTaskDone(descB, 1000L) *>
        qm.onTaskFailed(descA)
    }

    sumPointsByTask(
      find(metrics, "tasks.completed.count"),
      "alignment",
      "3"
    ) shouldBe 2L
    sumPointsByTask(
      find(metrics, "tasks.completed.count"),
      "variant_call",
      "1"
    ) shouldBe 1L
    sumPointsByTask(
      find(metrics, "tasks.failed.count"),
      "alignment",
      "3"
    ) shouldBe 1L
  }

  test(
    "each process counts only its own completions so the backend sum is the true total"
  ) {
    val processA = collect() { qm =>
      qm.onTaskDone(descA, 1000L) *> qm.onTaskDone(descA, 1000L)
    }
    val processB = collect() { qm =>
      qm.onTaskDone(descA, 1000L) *>
        qm.onTaskDone(descA, 1000L) *>
        qm.onTaskDone(descA, 1000L)
    }

    val a =
      sumPointsByTask(find(processA, "tasks.completed.count"), "alignment", "3")
    val b =
      sumPointsByTask(find(processB, "tasks.completed.count"), "alignment", "3")

    a shouldBe 2L
    b shouldBe 3L
    (a + b) shouldBe 5L
  }

  test(
    "cache_hit counter is process-local — onCacheHit increments it without touching the shared state"
  ) {
    val metrics = collect() { qm =>
      qm.onCacheHit(descA) *>
        qm.onCacheHit(descA) *>
        qm.onCacheHit(descB)
    }
    sumPointsByTask(
      find(metrics, "tasks.cache_hit.count"),
      "alignment",
      "3"
    ) shouldBe 2L
    sumPointsByTask(
      find(metrics, "tasks.cache_hit.count"),
      "variant_call",
      "1"
    ) shouldBe 1L
  }

  test(
    "execution.duration histogram records seconds with buckets [1,10,60,600,3600]"
  ) {
    val metrics = collect() { qm =>
      qm.onTaskDone(descA, elapsedNanos = 5_000_000_000L) *>
        qm.onTaskDone(descA, elapsedNanos = 30_000_000_000L)
    }

    val hist = find(metrics, "tasks.execution.duration")
    hist.unit shouldBe Some("s")
    hist.data match {
      case h: MetricPoints.Histogram =>
        val pt = h.points.toVector
          .collectFirst {
            case p: PointData.Histogram
                if attr(p.attributes, QueueMetrics.idKey).contains(
                  "alignment"
                ) =>
              p
          }
          .getOrElse(fail("no histogram point for alignment"))
        pt.boundaries.boundaries shouldBe Vector(1.0, 10.0, 60.0, 600.0, 3600.0)
        pt.stats.map(_.count) shouldBe Some(2L)
        // 5s in bucket le=10, 30s in bucket le=60. sum = 35s.
        pt.stats.map(_.sum) shouldBe Some(35.0)
      case other => fail(s"expected histogram, got $other")
    }
  }

  test(
    "queue.wait_time records the elapsed seconds the caller passes in"
  ) {
    val metrics = collect() { qm =>
      qm.onTaskScheduled(descA, waitSeconds = Some(0.05))
    }

    find(metrics, "tasks.queue.wait_time").data match {
      case h: MetricPoints.Histogram =>
        val pt = h.points.toVector.head.asInstanceOf[PointData.Histogram]
        pt.stats.map(_.count) shouldBe Some(1L)
        pt.stats.map(_.sum).exists(s => s > 0.04 && s < 0.06) shouldBe true
        pt.boundaries.boundaries shouldBe Vector(0.1, 1.0, 10.0, 60.0, 600.0)
      case other => fail(s"expected histogram, got $other")
    }
  }

  test("onTaskScheduled with None does not emit a wait_time point") {
    val metrics = collect() { qm =>
      qm.onTaskScheduled(descA, waitSeconds = None)
    }
    metrics.find(_.name == "tasks.queue.wait_time") shouldBe None
  }

  test(
    "re-enqueue overwrites the enqueueTimestamp in state"
  ) {
    val sch = stubScheduleTask(descA)
    val afterSecondEnqueue = QueueImpl.State.empty
      .update(QueueImpl.Enqueued(sch, Nil, enqueueMillis = 1_000L))
      .update(QueueImpl.Enqueued(sch, Nil, enqueueMillis = 5_000L))

    afterSecondEnqueue
      .enqueueTimestamps(QueueImpl.project(sch)) shouldBe 5_000L
  }

  test(
    "TaskScheduled clears the enqueueTimestamp so a replicated schedule records no second wait"
  ) {
    val sch = stubScheduleTask(descA)
    val launcher = tasks.util.message.LauncherName("w1")
    val allocated = tasks.shared.VersionedResourceAllocated(
      tasks.shared.CodeVersion("v1"),
      tasks.shared.ResourceAllocated(
        cpu = 1,
        memory = 1,
        scratch = 0,
        gpu = Nil,
        image = None
      )
    )
    val afterSchedule = QueueImpl.State.empty
      .update(QueueImpl.Enqueued(sch, Nil, enqueueMillis = 1_000L))
      .update(
        QueueImpl.TaskScheduled(
          sch,
          launcher,
          allocated,
          placementValue = None,
          scheduledAtMillis = 0L
        )
      )

    afterSchedule.enqueueTimestamps
      .contains(QueueImpl.project(sch)) shouldBe false
  }

  test("cardinality cap folds overflow pairs to (_other, _other)") {
    val capOverrideConfig = tasks.util.config.parse(() =>
      ConfigFactory
        .parseString(
          "tasks.otel.maxSeries = 47"
        ) // pairCap = floor((47-2)/21)-1 = 1
        .withFallback(ConfigFactory.load())
    )

    val derivedCap = QueueMetrics.pairCap(capOverrideConfig.otelMaxSeries)
    derivedCap shouldBe 1

    val descC = HashedTaskDescription(TaskId("third_task", 1), "h")

    val metrics = MetricsTestkit
      .inMemory[IO]()
      .use { testkit =>
        QueueMetrics
          .make(testkit.meterProvider, IO.pure(QueueImpl.State.empty))(
            capOverrideConfig
          )
          .use { qm =>
            qm.onTaskDone(descA, 1000L) *>
              qm.onTaskDone(descB, 1000L) *>
              qm.onTaskDone(descC, 1000L) *>
              testkit.collectMetrics
          }
      }
      .unsafeRunSync()

    val completed = find(metrics, "tasks.completed.count")

    // Exactly one of the three task ids is admitted (iteration order of
    // Map.toVector picks it); the other two fold into the (_other, _other)
    // overflow bucket. We assert the aggregate is intact rather than guess
    // which pair won admittance.
    val admittedTotal =
      sumPointsByTask(completed, "alignment", "3") +
        sumPointsByTask(completed, "variant_call", "1") +
        sumPointsByTask(completed, "third_task", "1")
    val overflowTotal = sumPointsByTask(
      completed,
      QueueMetrics.otherSentinel,
      QueueMetrics.otherSentinel
    )

    admittedTotal shouldBe 1L
    overflowTotal shouldBe 2L
  }

  test("observable gauges read the current state snapshot at collect time") {
    // Synthesize a state with two queued tasks and one running task.
    val schA = stubScheduleTask(descA)
    val schB = stubScheduleTask(descB)
    val launcher = tasks.util.message.LauncherName("test-launcher")
    val allocated = tasks.shared.VersionedResourceAllocated(
      tasks.shared.CodeVersion("v1"),
      tasks.shared.ResourceAllocated(
        cpu = 4,
        memory = 1024,
        scratch = 0,
        gpu = Nil,
        image = None
      )
    )
    val state = QueueImpl.State.empty.copy(
      queuedTasks = Map(
        QueueImpl.ScheduleTaskEqualityProjection(schA.description) ->
          ((schA, Nil)),
        QueueImpl.ScheduleTaskEqualityProjection(schB.description) ->
          ((schB, Nil))
      ),
      scheduledTasks = Map(
        QueueImpl.ScheduleTaskEqualityProjection(schA.description) ->
          QueueImpl.ScheduledTask.dispatchedOnce(schA, launcher, allocated, Nil)
      )
    )

    val metrics = collect(IO.pure(state))(_ => IO.unit)

    val queued = find(metrics, "tasks.queued.count").data match {
      case g: MetricPoints.Gauge => g.points.toVector
      case _                     => fail("expected gauge")
    }
    queued.size shouldBe 2

    val running = find(metrics, "tasks.running.count").data match {
      case g: MetricPoints.Gauge => g.points.toVector
      case _                     => fail("expected gauge")
    }
    running.size shouldBe 1

    val cpuTotal = find(metrics, "tasks.resources.allocated.cpu").data match {
      case g: MetricPoints.Gauge =>
        g.points.toVector.head.asInstanceOf[PointData.LongNumber].value
      case _ => fail("expected gauge")
    }
    cpuTotal shouldBe 4L

    val memTotal =
      find(metrics, "tasks.resources.allocated.memory").data match {
        case g: MetricPoints.Gauge =>
          g.points.toVector.head.asInstanceOf[PointData.LongNumber].value
        case _ => fail("expected gauge")
      }
    memTotal shouldBe 1024L
  }

  test("node-registry gauges reflect running/pending/inflight and cumulative") {
    val shape = tasks.shared.ResourceAvailable(
      cpu = 2,
      memory = 256,
      scratch = 0,
      gpu = Nil,
      image = None
    )
    val cv = tasks.shared.CodeVersion("test")
    val vshape = tasks.shared.VersionedResourceAvailable(cv, shape)
    val node1 = tasks.util.message.Node(
      tasks.shared.RunningJobId("r1"),
      shape,
      tasks.util.message.LauncherName("l1")
    )
    val node2 = tasks.util.message.Node(
      tasks.shared.RunningJobId("r2"),
      shape,
      tasks.util.message.LauncherName("l2")
    )

    val nodeRegistry = tasks.elastic.NodeRegistryState.State.empty
      .update(tasks.elastic.NodeRegistryState.NodeRequested(vshape))
      .update(
        tasks.elastic.NodeRegistryState.NodeIsPending(
          tasks.shared.PendingJobId("p1"),
          vshape,
          vshape
        )
      )
      .update(
        tasks.elastic.NodeRegistryState.NodeIsUp(
          node1,
          cv,
          tasks.shared.PendingJobId("p1")
        )
      )
      .update(tasks.elastic.NodeRegistryState.NodeRequested(vshape))
      .update(
        tasks.elastic.NodeRegistryState.NodeIsPending(
          tasks.shared.PendingJobId("p2"),
          vshape,
          vshape
        )
      )
      .update(
        tasks.elastic.NodeRegistryState
          .NodeIsUp(node2, cv, tasks.shared.PendingJobId("p2"))
      )
      .update(tasks.elastic.NodeRegistryState.NodeRequested(vshape))
      .update(
        tasks.elastic.NodeRegistryState.NodeIsPending(
          tasks.shared.PendingJobId("p3"),
          vshape,
          vshape
        )
      )
      .update(tasks.elastic.NodeRegistryState.NodeRequested(vshape))
      .update(tasks.elastic.NodeRegistryState.NodeRequested(vshape))

    nodeRegistry.running.size shouldBe 2
    nodeRegistry.pending.size shouldBe 1
    nodeRegistry.inFlightRequests.size shouldBe 2
    nodeRegistry.cumulativeRequested shouldBe 5

    val state = QueueImpl.State.empty.copy(nodes = nodeRegistry)

    val metrics = collect(IO.pure(state))(_ => IO.unit)

    def gaugeLong(name: String): Long =
      find(metrics, name).data match {
        case g: MetricPoints.Gauge =>
          g.points.toVector.head.asInstanceOf[PointData.LongNumber].value
        case other => fail(s"expected gauge for $name, got $other")
      }

    gaugeLong("tasks.nodes.running.count") shouldBe 2L
    gaugeLong("tasks.nodes.pending.count") shouldBe 1L
    gaugeLong("tasks.nodes.inflight.count") shouldBe 2L

    find(metrics, "tasks.nodes.cumulative_requested").data match {
      case s: MetricPoints.Sum =>
        s.points.toVector.head
          .asInstanceOf[PointData.LongNumber]
          .value shouldBe 5L
      case other =>
        fail(s"expected sum for tasks.nodes.cumulative_requested, got $other")
    }
  }

  // Constructs a ScheduleTask with only the description field meaningfully populated.
  // QueueMetrics' state-snapshot callbacks read description.taskId and the resource
  // allocation tuple on scheduled tasks; everything else is irrelevant for these
  // tests.
  private def stubScheduleTask(
      description: HashedTaskDescription,
      nodeSelector: Option[tasks.shared.NodeSelector] = None
  ): tasks.util.message.MessageData.ScheduleTask = {
    val emptySpore = tasks.queue.Spore[AnyRef, AnyRef](
      fqcn = "",
      dependencies = Seq.empty
    )
    tasks.util.message.MessageData.ScheduleTask(
      description = description,
      inputDeserializer = emptySpore,
      outputSerializer = emptySpore,
      function = emptySpore,
      resource = tasks.shared.VersionedResourceRequest(
        tasks.shared.CodeVersion("v1"),
        tasks.shared.ResourceRequest(
          cpu = (1, 1),
          memory = 100,
          scratch = 0,
          gpu = 0,
          image = None,
          nodeSelector = nodeSelector
        )
      ),
      input = tasks.util.message.MessageData.InputData(
        tasks.queue.Base64Data(""),
        noCache = false
      ),
      fileServicePrefix = tasks.fileservice.FileServicePrefix(Vector.empty),
      tryCache = true,
      priority = tasks.shared.Priority(0),
      labels = tasks.shared.Labels.empty,
      lineage = tasks.queue.TaskLineage.root,
      proxy = tasks.util.message.Address("test")
    )
  }

  private def labelGaugePoints(
      m: MetricData
  ): Map[String, Long] = m.data match {
    case g: MetricPoints.Gauge =>
      g.points.toVector.flatMap {
        case p: PointData.LongNumber =>
          attr(p.attributes, QueueMetrics.labelKey).map(_ -> p.value)
        case _ => None
      }.toMap
    case other => fail(s"expected gauge for ${m.name}, got $other")
  }

  test(
    "by_label gauges break down running/pending nodes per advertised label"
  ) {
    val a = tasks.shared.ResourceAvailable(
      cpu = 4,
      memory = 1024,
      scratch = 0,
      gpu = Nil,
      image = None,
      labels = Set("aws-batch-queue:prod", "zone:us-east-1a")
    )
    val b = tasks.shared.ResourceAvailable(
      cpu = 4,
      memory = 1024,
      scratch = 0,
      gpu = Nil,
      image = None,
      labels = Set("aws-batch-queue:prod")
    )
    val c = tasks.shared.ResourceAvailable(
      cpu = 4,
      memory = 1024,
      scratch = 0,
      gpu = Nil,
      image = None,
      labels = Set("aws-batch-queue:spot")
    )
    val cv = tasks.shared.CodeVersion("test")
    val va = tasks.shared.VersionedResourceAvailable(cv, a)
    val vb = tasks.shared.VersionedResourceAvailable(cv, b)
    val vc = tasks.shared.VersionedResourceAvailable(cv, c)

    val node1 = tasks.util.message.Node(
      tasks.shared.RunningJobId("r1"),
      a,
      tasks.util.message.LauncherName("l1")
    )
    val node2 = tasks.util.message.Node(
      tasks.shared.RunningJobId("r2"),
      b,
      tasks.util.message.LauncherName("l2")
    )

    val nodeRegistry = tasks.elastic.NodeRegistryState.State.empty
      // Two running with shared "aws-batch-queue:prod"; one of them also has "zone:us-east-1a".
      .update(tasks.elastic.NodeRegistryState.NodeRequested(va))
      .update(
        tasks.elastic.NodeRegistryState.NodeIsPending(
          tasks.shared.PendingJobId("p1"),
          va,
          va
        )
      )
      .update(
        tasks.elastic.NodeRegistryState
          .NodeIsUp(node1, cv, tasks.shared.PendingJobId("p1"))
      )
      .update(tasks.elastic.NodeRegistryState.NodeRequested(vb))
      .update(
        tasks.elastic.NodeRegistryState.NodeIsPending(
          tasks.shared.PendingJobId("p2"),
          vb,
          vb
        )
      )
      .update(
        tasks.elastic.NodeRegistryState
          .NodeIsUp(node2, cv, tasks.shared.PendingJobId("p2"))
      )
      // One pending with "aws-batch-queue:spot" — still waiting to come up.
      .update(tasks.elastic.NodeRegistryState.NodeRequested(vc))
      .update(
        tasks.elastic.NodeRegistryState.NodeIsPending(
          tasks.shared.PendingJobId("p3"),
          vc,
          vc
        )
      )

    val state = QueueImpl.State.empty.copy(nodes = nodeRegistry)

    val metrics = collect(IO.pure(state))(_ => IO.unit)

    labelGaugePoints(
      find(metrics, "tasks.nodes.running.by_label")
    ) shouldBe Map(
      "aws-batch-queue:prod" -> 2L,
      "zone:us-east-1a" -> 1L
    )
    labelGaugePoints(
      find(metrics, "tasks.nodes.pending.by_label")
    ) shouldBe Map(
      "aws-batch-queue:spot" -> 1L
    )
  }

  test(
    "affinity_label gauge counts queued tasks per positive Has(label) clause"
  ) {
    val schA = stubScheduleTask(
      descA,
      nodeSelector = Some(tasks.shared.NodeSelector.Has("aws-batch-queue:prod"))
    )
    val schB = stubScheduleTask(
      descB,
      nodeSelector = Some(
        tasks.shared.NodeSelector.And(
          List(
            tasks.shared.NodeSelector.Has("aws-batch-queue:prod"),
            tasks.shared.NodeSelector.Not(tasks.shared.NodeSelector.Has("spot"))
          )
        )
      )
    )
    val schC = stubScheduleTask(
      HashedTaskDescription(TaskId("third", 1), "hash-c"),
      nodeSelector =
        None // no selector — should NOT contribute to affinity_label.
    )

    val state = QueueImpl.State.empty.copy(
      queuedTasks = Map(
        QueueImpl.ScheduleTaskEqualityProjection(schA.description) ->
          ((schA, Nil)),
        QueueImpl.ScheduleTaskEqualityProjection(schB.description) ->
          ((schB, Nil)),
        QueueImpl.ScheduleTaskEqualityProjection(schC.description) ->
          ((schC, Nil))
      )
    )

    val metrics = collect(IO.pure(state))(_ => IO.unit)

    // schA and schB both have Has("aws-batch-queue:prod"); schC has no selector.
    // The Not(Has("spot")) inside schB does NOT contribute (avoidance only).
    labelGaugePoints(find(metrics, "tasks.queued.affinity_label")) shouldBe Map(
      "aws-batch-queue:prod" -> 2L
    )

    // The scalar with_selector gauge counts schA + schB (both have a selector).
    find(metrics, "tasks.queued.with_selector.count").data match {
      case g: MetricPoints.Gauge =>
        g.points.toVector.head
          .asInstanceOf[PointData.LongNumber]
          .value shouldBe 2L
      case other => fail(s"expected gauge, got $other")
    }
  }

  test("label cardinality cap folds overflow labels into the _other sentinel") {
    val capOverrideConfig = tasks.util.config.parse(() =>
      ConfigFactory
        // labelCap = max(1, 50 / 50) = 1 — exactly one distinct label admitted.
        .parseString("tasks.otel.maxSeries = 50")
        .withFallback(ConfigFactory.load())
    )
    QueueMetrics.labelCap(capOverrideConfig.otelMaxSeries) shouldBe 1

    def labeled(label: String) = tasks.shared.ResourceAvailable(
      cpu = 1,
      memory = 1,
      scratch = 0,
      gpu = Nil,
      image = None,
      labels = Set(label)
    )

    def node(id: String, r: tasks.shared.ResourceAvailable) =
      tasks.util.message.Node(
        tasks.shared.RunningJobId(id),
        r,
        tasks.util.message.LauncherName(s"launcher-$id")
      )

    val cv = tasks.shared.CodeVersion("test")

    val registry = List("a", "b", "c").foldLeft(
      tasks.elastic.NodeRegistryState.State.empty
    ) { (st, l) =>
      val r = labeled(l)
      val vr = tasks.shared.VersionedResourceAvailable(cv, r)
      st.update(tasks.elastic.NodeRegistryState.NodeRequested(vr))
        .update(
          tasks.elastic.NodeRegistryState.NodeIsPending(
            tasks.shared.PendingJobId(s"p-$l"),
            vr,
            vr
          )
        )
        .update(
          tasks.elastic.NodeRegistryState.NodeIsUp(
            node(s"r-$l", r),
            cv,
            tasks.shared.PendingJobId(s"p-$l")
          )
        )
    }

    val state = QueueImpl.State.empty.copy(nodes = registry)

    val metrics = MetricsTestkit
      .inMemory[IO]()
      .use { testkit =>
        QueueMetrics
          .make(testkit.meterProvider, IO.pure(state))(capOverrideConfig)
          .use(_ => testkit.collectMetrics)
      }
      .unsafeRunSync()

    val points = labelGaugePoints(find(metrics, "tasks.nodes.running.by_label"))
    // Exactly one of {a,b,c} is admitted (whichever was seen first by the
    // gauge callback); the other two fold into _other.
    val admitted = points.view.filterKeys(_ != QueueMetrics.otherSentinel).toMap
    admitted.size shouldBe 1
    admitted.values.head shouldBe 1L
    points.get(QueueMetrics.otherSentinel) shouldBe Some(2L)
  }
}
