ThisBuild / scalaVersion := "3.3.4"
ThisBuild / organization := "minispark"
ThisBuild / version := "0.1.0"

lazy val root = (project in file("."))
  .settings(
    name := "mini-spark",
    // Keep it simple: plain scalac options, forked JVMs for driver/executors
    scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked"),
    fork := true,
    libraryDependencies ++= Seq(
      "io.netty" % "netty-all" % "4.1.115.Final",
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),
    // Fat jar so run.sh can do `java -cp <jar> <Driver|Executor>` in separate JVMs
    assembly / assemblyJarName := "mini-spark-assembly-0.1.0.jar",
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", _*) => MergeStrategy.discard
      case PathList("module-info.class") => MergeStrategy.discard
      case x => MergeStrategy.first
    }
  )
