import sbtcrossproject.CrossPlugin.autoImport.{crossProject, CrossType}
import com.typesafe.tools.mima.core._

// new setting for the Central Portal
ThisBuild / publishTo := {
  val centralSnapshots =
    "https://central.sonatype.com/repository/maven-snapshots/"
  if (isSnapshot.value) Some("central-snapshots" at centralSnapshots)
  else localStaging.value
}

ThisBuild / credentials ++= {
  for {
    actor <- sys.env.get("GITHUB_ACTOR").orElse(Some("_"))
    token <- sys.env.get("GITHUB_TOKEN")
  } yield Credentials(
    "GitHub Package Registry",
    "maven.pkg.github.com",
    actor,
    token
  )
}.toSeq

ThisBuild / credentials ++= {
  for {
    token <- sys.env.get("GITLAB_DEPLOY_TOKEN")
    user <- sys.env.get("GITLAB_DEPLOY_TOKEN_USER")
  } yield Credentials(
    "GitLab Packages Registry",
    "gitlab.com",
    user,
    token)
}.toSeq

ThisBuild / resolvers ++= Seq(
  "GitHub Package Registry" at "https://maven.pkg.github.com/pityka/tasks"
  // + your GitLab Maven endpoint: https://gitlab.com/api/v4/projects/<ID>/packages/maven
)

ThisBuild / versionScheme := Some("early-semver")

ThisBuild / versionPolicyIntention := Compatibility.None
ThisBuild / versionPolicyIgnoredInternalDependencyVersions := Some(
  "^\\d+\\.\\d+\\.\\d+\\+\\d+".r
)

inThisBuild(
  List(
    organization := "io.github.pityka",
    homepage := Some(url("https://pityka.github.io/tasks/")),
    licenses := List(
      ("Apache-2.0", url("https://opensource.org/licenses/Apache-2.0"))
    ),
    developers := List(
      Developer(
        "pityka",
        "Istvan Bartha",
        "bartha.pityu@gmail.com",
        url("https://github.com/pityka/tasks")
      )
    )
  )
)

lazy val commonSettings = Seq(
  scalaVersion := "3.9.0",
  crossScalaVersions := Seq("2.13.18", "3.9.0"),
  parallelExecution in Test := false,
  scalacOptions ++= (CrossVersion.partialVersion(scalaVersion.value) match {
    case Some((2, 13)) =>
      Seq(
        "-deprecation", // Emit warning and location for usages of deprecated APIs.
        "-encoding",
        "utf-8", // Specify character encoding used by source files.
        "-feature", // Emit warning and location for usages of features that should be imported explicitly.
        "-language:postfixOps",
        "-language:implicitConversions",
        "-unchecked", // Enable additional warnings where generated code depends on assumptions.
        "-Xfatal-warnings", // Fail the compilation if there are any warnings.
        "-Xlint:adapted-args", // Warn if an argument list is modified to match the receiver.
        "-Xlint:constant", // Evaluation of a constant arithmetic expression results in an error.
        "-Xlint:delayedinit-select", // Selecting member of DelayedInit.
        "-Xlint:doc-detached", // A Scaladoc comment appears to be detached from its element.
        "-Xlint:inaccessible", // Warn about inaccessible types in method signatures.
        "-Xlint:infer-any", // Warn when a type argument is inferred to be `Any`.
        "-Xlint:missing-interpolator", // A string literal appears to be missing an interpolator id.
        "-Xlint:nullary-unit", // Warn when nullary methods return Unit.
        "-Xlint:option-implicit", // Option.apply used implicit view.
        "-Xlint:poly-implicit-overload", // Parameterized overloaded implicit methods are not visible as view bounds.
        "-Xlint:private-shadow", // A private field (or class parameter) shadows a superclass field.
        "-Xlint:stars-align", // Pattern sequence wildcard must align with sequence component.
        "-Xlint:type-parameter-shadow" // A local type parameter shadows a type already in scope.
        // "-Ywarn-extra-implicit", // Warn when more than one implicit parameter section is defined.
        // "-Ywarn-numeric-widen", // Warn when numerics are widened.
        // "-Ywarn-unused:implicits", // Warn if an implicit parameter is unused.
        // "-Ywarn-unused:imports", // Warn if an import selector is not referenced.
        // "-Ywarn-unused:locals", // Warn if a local definition is unused.
        // "-Ywarn-unused:params", // Warn if a value parameter is unused.
        // "-Ywarn-unused:patvars", // Warn if a variable bound in a pattern is unused.
        // "-Ywarn-unused:privates" // Warn if a private member is unused.
      )
    case _ =>
      Seq(
        "-encoding",
        "utf-8",
        "-feature",
        "-language:postfixOps",
        "-language:implicitConversions",
        "-unchecked",
        "-deprecation",
        "-Wconf:msg=Implicit parameters should be provided with a `using` clause:s,msg=no longer supported for vararg splices:s,msg=eta-expansion is unnecessary:s,msg=which is reserved for internal compiler use:s,msg=Discarded non-Unit value of type Left:s,msg=is defined in the compilation unit:s,msg=reflectiveSelectableFromLangReflectiveCalls:s,msg=trait App in package scala is deprecated:s"
      )
  })
) ++ Seq(
  fork := true,
  ThisBuild / parallelExecution := false,
  cancelable in Global := true,
  scalacOptions in (Compile, doc) ~= (_ filterNot (_ == "-Xfatal-warnings")),
  scalacOptions in (Compile, console) ~= (_ filterNot (_ == "-Xfatal-warnings")),
  Compile / doc / sources := Seq.empty
)

lazy val stableBinarySettings = Seq(
  versionPolicyIntention := Compatibility.BinaryCompatible
)

lazy val circeVersion = "0.14.9"
lazy val jsoniterVersion = "2.34.0"

lazy val otel4sCoreVersion = "1.0.0"
lazy val http4sVersion = "0.23.27"
lazy val scribeVersion = "3.16.1"
lazy val fs2Version = "3.12.0"

lazy val shared = crossProject(JVMPlatform)
  .crossType(sbtcrossproject.CrossPlugin.autoImport.CrossType.Pure)
  .in(file("shared"))
  .settings(
    name := "tasks-shared",
    libraryDependencies ++= Seq(
      "com.outr" %% "scribe" % scribeVersion,
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-core" % jsoniterVersion,
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-macros" % jsoniterVersion % "compile-internal"
    )
  )
  .settings(commonSettings: _*)
  .settings(stableBinarySettings)

lazy val sharedJVM = shared.jvm

// lazy val sharedJS = shared.js

lazy val spores = project
  .in(file("spores"))
  .settings(commonSettings: _*)
  .settings(stableBinarySettings)
  .settings(
    name := "tasks-spores",
    libraryDependencies ++= Seq(
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-core" % jsoniterVersion,
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-macros" % jsoniterVersion % "compile-internal"
    ) ++ (CrossVersion.partialVersion(scalaVersion.value) match {
      case Some((2, 13)) =>
        Seq(
          "org.scala-lang" % "scala-reflect" % scalaVersion.value
        )
      case _ => Seq.empty
    }) ++ List(
      "org.scalatest" %% "scalatest" % "3.2.19" % "test"
    )
  )

lazy val core = project
  .in(file("core"))
  .settings(commonSettings: _*)
  .settings(stableBinarySettings)
  .settings(
    mimaBinaryIssueFilters ++= Seq(
      ProblemFilters.exclude[ReversedMissingMethodProblem](
        "tasks.util.Transaction.incrementCounter"
      ),
      ProblemFilters.exclude[ReversedMissingMethodProblem](
        "tasks.util.Transaction.deleteCounter"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.util.message.MessageData#AskForWork.this"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.util.message.MessageData#AskForWork.copy"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.util.message.MessageData#AskForWork.apply"
      ),
      ProblemFilters.exclude[IncompatibleMethTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeIsPending.this"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeIsPending.resource"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeIsPending.committedResource"
      ),
      ProblemFilters.exclude[IncompatibleMethTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeIsPending.copy"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeIsPending.copy$default$2"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeIsPending.copy$default$3"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeIsPending._2"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeIsPending._3"
      ),
      ProblemFilters.exclude[IncompatibleMethTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeIsPending.apply"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.elastic.NodeRegistryState#NodeIsUp.this"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.elastic.NodeRegistryState#NodeIsUp.copy"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeIsUp.copy$default$2"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeIsUp._2"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.elastic.NodeRegistryState#NodeIsUp.apply"
      ),
      ProblemFilters.exclude[IncompatibleMethTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeRequestFailed.this"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeRequestFailed.committedResource"
      ),
      ProblemFilters.exclude[IncompatibleMethTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeRequestFailed.copy"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeRequestFailed.copy$default$1"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeRequestFailed._1"
      ),
      ProblemFilters.exclude[IncompatibleMethTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeRequestFailed.apply"
      ),
      ProblemFilters.exclude[IncompatibleMethTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeRequested.this"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeRequested.committedResource"
      ),
      ProblemFilters.exclude[IncompatibleMethTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeRequested.copy"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeRequested.copy$default$1"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeRequested._1"
      ),
      ProblemFilters.exclude[IncompatibleMethTypeProblem](
        "tasks.elastic.NodeRegistryState#NodeRequested.apply"
      ),
      ProblemFilters.exclude[MissingClassProblem](
        "tasks.queue.QueueImpl$ResultDeliveredToProxy"
      ),
      ProblemFilters.exclude[MissingClassProblem](
        "tasks.queue.QueueImpl$ResultDeliveredToProxy$"
      ),
      ProblemFilters.exclude[MissingClassProblem](
        "tasks.queue.QueueImpl$ResultStoredForProxy"
      ),
      ProblemFilters.exclude[MissingClassProblem](
        "tasks.queue.QueueImpl$ResultStoredForProxy$"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#Diff.this"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#Diff.resultChunkOps"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#Diff.copy"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.queue.QueueStateDiff#Diff.copy$default$2"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#Diff.copy$default$3"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.queue.QueueStateDiff#Diff._2"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#Diff._3"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#Diff.apply"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields.this"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields.counters"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields.completedCount"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields.failedCount"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields.copy"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields.copy$default$2"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields.copy$default$3"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields.copy$default$4"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields.copy$default$5"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields.copy$default$6"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields._2"
      ),
      ProblemFilters.exclude[IncompatibleResultTypeProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields._3"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields._4"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields._5"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields._6"
      ),
      ProblemFilters.exclude[DirectMissingMethodProblem](
        "tasks.queue.QueueStateDiff#ResourcesFields.apply"
      ),
      ProblemFilters.exclude[MissingTypesProblem](
        "tasks.queue.QueueStateDiff$Diff$"
      ),
      ProblemFilters.exclude[MissingTypesProblem](
        "tasks.queue.QueueStateDiff$ResourcesFields$"
      )
    )
  )
  .settings(
    name := "tasks-core",
    libraryDependencies ++= Seq(
      "co.fs2" %% "fs2-io" % fs2Version,
      "org.http4s" %% "http4s-ember-client" % http4sVersion,
      "org.http4s" %% "http4s-ember-server" % http4sVersion,
      "org.http4s" %% "http4s-dsl" % http4sVersion,
      "org.ekrich" %% "sconfig" % "1.8.1",
      "org.typelevel" %% "cats-effect" % "3.6.3",
      "io.github.pityka" %% "selfpackage" % "2.1.6",
      "org.scalatest" %% "scalatest" % "3.2.19" % "test",
      "com.outr" %% "scribe" % scribeVersion,
      "com.outr" %% "scribe-slf4j" % scribeVersion,
      "org.typelevel" %% "otel4s-core" % otel4sCoreVersion,
      "org.typelevel" %% "otel4s-sdk-metrics-testkit" % "0.19.0" % "test",
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-macros" % jsoniterVersion % "compile-internal",
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-macros" % jsoniterVersion % "test"
    ) ++ (CrossVersion
      .partialVersion(scalaVersion.value) match {
      case Some((2, 13)) =>
        Seq(
          "org.scala-lang" % "scala-reflect" % scalaVersion.value
        )
      case _ => Seq.empty
    })
  )
  .dependsOn(sharedJVM, spores)

lazy val batch = project
  .in(file("batch"))
  .settings(commonSettings: _*)
  .settings(
    versionCheck := {},
    versionPolicyCheck := {}
  )
  .settings(
    name := "tasks-batch",
    libraryDependencies ++= Seq(
      "software.amazon.awssdk" % "batch" % "2.28.0", // scala-steward:off
      "software.amazon.awssdk" % "cloudwatchlogs" % "2.28.0", // scala-steward:off
      "software.amazon.awssdk" % "ec2" % "2.28.0", // scala-steward:off
      "io.github.pityka" %% "selfpackage-jib" % "2.1.6",
      "org.scalatest" %% "scalatest" % "3.2.19" % "test"
    )
  )
  .dependsOn(core)

lazy val ecs = project
  .in(file("ecs"))
  .settings(commonSettings: _*)
  .settings(
    versionCheck := {},
    versionPolicyCheck := {}
  )
  .settings(
    name := "tasks-ecs",
    libraryDependencies ++= Seq(
      "software.amazon.awssdk" % "ecs" % "2.28.0", // scala-steward:off
      "software.amazon.awssdk" % "autoscaling" % "2.28.0", // scala-steward:off
      "software.amazon.awssdk" % "ec2" % "2.28.0", // scala-steward:off
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-macros" % jsoniterVersion % "compile-internal",
      "org.scalatest" %% "scalatest" % "3.2.19" % "test"
    )
  )
  .dependsOn(core)

lazy val s3 = project
  .in(file("s3"))
  .settings(commonSettings: _*)
  .settings(stableBinarySettings)
  .settings(
    name := "tasks-s3",
    libraryDependencies ++= Seq(
      "software.amazon.awssdk" % "s3" % "2.28.0", // scala-steward:off
      "software.amazon.awssdk" % "sso" % "2.28.0" % "test", // scala-steward:off
      "software.amazon.awssdk" % "ssooidc" % "2.28.0" % "test", // scala-steward:off
      "org.typelevel" %% "cats-effect-testkit" % "3.6.3" % "test",
      "org.scalatest" %% "scalatest" % "3.2.19" % "test",
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-macros" % jsoniterVersion % "compile-internal"
    )
  )
  .dependsOn(core)

lazy val secretsmanager = project
  .in(file("secretsmanager"))
  .settings(commonSettings: _*)
  .settings(
    versionCheck := {},
    versionPolicyCheck := {}
  )
  .settings(
    name := "tasks-secretsmanager",
    libraryDependencies ++= Seq(
      "software.amazon.awssdk" % "secretsmanager" % "2.28.0", // scala-steward:off
      "org.scalatest" %% "scalatest" % "3.2.19" % "test"
    )
  )
  .dependsOn(core)

lazy val postgres = project
  .in(file("postgres"))
  .settings(commonSettings: _*)
  .settings(
    name := "tasks-postgres",
    libraryDependencies ++= Seq(
      "org.tpolecat" %% "skunk-core" % "0.6.4",
      "org.scalatest" %% "scalatest" % "3.2.19" % "test",
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-macros" % jsoniterVersion % "compile-internal"
    )
  )
  .dependsOn(core)

lazy val dynamo = project
  .in(file("dynamo"))
  .settings(commonSettings: _*)
  .settings(stableBinarySettings)
  .settings(
    name := "tasks-dynamo",
    libraryDependencies ++= Seq(
      "software.amazon.awssdk" % "dynamodb" % "2.28.0", // scala-steward:off
      "software.amazon.awssdk" % "sso" % "2.28.0" % "test", // scala-steward:off
      "software.amazon.awssdk" % "ssooidc" % "2.28.0" % "test", // scala-steward:off
      "org.typelevel" %% "cats-effect-testkit" % "3.6.3" % "test",
      "org.scalatest" %% "scalatest" % "3.2.19" % "test",
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-macros" % jsoniterVersion % "compile-internal",
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-macros" % jsoniterVersion % "test"
    )
  )
  .dependsOn(core)

lazy val kubernetes = project
  .in(file("kubernetes"))
  .settings(commonSettings: _*)
  .settings(
    versionCheck := {},
    versionPolicyCheck := {}
  )
  .settings(
    name := "tasks-kubernetes",
    libraryDependencies ++= Seq(
      "com.goyeau" %% "kubernetes-client" % "0.11.0",
      "io.github.pityka" %% "selfpackage-jib" % "2.1.6"
    )
  )
  .dependsOn(core % "compile->compile;test->test")

lazy val kubernetesTest = project
  .in(file("kubernetes-test"))
  .settings(commonSettings: _*)
  .settings(
    name := "tasks-kubernetes-test",
    publish / skip := true
  )
  .enablePlugins(JavaAppPackaging)
  .dependsOn(kubernetes)

lazy val example = project
  .in(file("example"))
  .settings(commonSettings: _*)
  .dependsOn(core)
  .enablePlugins(JavaAppPackaging)
  .settings(
    executableScriptName := "entrypoint",
    topLevelDirectory := None,
    publishArtifact := false,
    publish / skip := true,
    libraryDependencies ++= Seq(
      ("com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-macros" % jsoniterVersion % "compile-internal")
    )
  )

lazy val upicklesupport = project
  .in(file("upickle"))
  .settings(commonSettings: _*)
  .settings(stableBinarySettings)
  .settings(
    name := "tasks-upickle",
    libraryDependencies ++= Seq(
      "com.lihaoyi" %% "upickle" % "1.4.4"
    )
  )
  .dependsOn(core)

lazy val circe = project
  .in(file("circe"))
  .settings(commonSettings: _*)
  .settings(stableBinarySettings)
  .settings(
    name := "tasks-circe",
    libraryDependencies ++= Seq(
      "io.circe" %% "circe-core" % circeVersion,
      "io.circe" %% "circe-generic" % circeVersion,
      "io.circe" %% "circe-parser" % circeVersion,
      "org.scalatest" %% "scalatest" % "3.2.19" % "test"
    )
  )
  .dependsOn(core)

lazy val root = (project in file("."))
  .settings(commonSettings: _*)
  .settings(
    publishArtifact := false,
    publish / skip := true,
    publishLocal / skip := true,
    crossScalaVersions := Nil
  )
  .aggregate(
    spores,
    core,
    upicklesupport,
    circe,
    sharedJVM,
    // sharedJS,
    batch,
    ecs,
    s3,
    secretsmanager,
    dynamo,
    kubernetes,
    kubernetesTest,
    example,
  )

lazy val testables = (project in file("testables"))
  .settings(commonSettings: _*)
  .settings(
    publishArtifact := false,
    publish / skip := true
  )
  .aggregate(
    spores,
    core,
    upicklesupport,
    circe,
    sharedJVM,
    s3,
    secretsmanager,
    dynamo,
    batch,
    ecs
  )
