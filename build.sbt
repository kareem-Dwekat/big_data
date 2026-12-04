scalaVersion := "2.13.18"

lazy val root = rootProject
  .settings(
    name := "SparkLearning",

    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % "4.2.0"
    )
  )