scalaVersion := "2.13.18"

lazy val root = rootProject
  .settings(
    name := "SparkLearning",

    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % "4.2.0",
      "org.apache.kafka" % "kafka-clients" % "4.1.2",
     "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.2.0",
      "org.apache.spark" %% "spark-sql" % "4.2.0",
      "org.mongodb" % "mongodb-driver-sync" % "5.5.0",
      "org.mongodb.spark" %% "mongo-spark-connector" % "11.2.0",
      "org.apache.spark" %% "spark-mllib" % "4.2.0"
    )
  )