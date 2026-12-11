scalaVersion := "2.13.18"

lazy val root = rootProject
  .settings(
    name := "SparkLearning",

    fork := true,

    javaOptions ++= Seq("-Dfile.encoding=UTF-8", "-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8"),

    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % "4.2.0",
      "org.apache.spark" %% "spark-sql" % "4.2.0",
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.2.0"
    )
  )
