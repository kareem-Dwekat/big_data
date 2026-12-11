package airsense

import java.nio.file.{Files, Paths}
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

/** Transport smoke test only. Karim can reuse readMeasurements for his analytics and sink. */
object KafkaSmokeTest {
  final case class Config(
      bootstrapServers: String = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
      topic: String = sys.env.getOrElse("KAFKA_TOPIC", "air_quality_raw"),
      checkpoint: String = s".local/checkpoints/kafka-smoke-${UUID.randomUUID()}",
      startingOffsets: String = "earliest",
      runId: Option[String] = None,
      once: Boolean = false,
      timeoutSeconds: Int = 60,
      expectedCount: Option[Long] = None
  )

  val measurementSchema: StructType = new StructType()
    .add("location_id", LongType)
    .add("location", StringType)
    .add("sensor_id", LongType)
    .add("parameter", StringType)
    .add("value", DoubleType)
    .add("unit", StringType)
    .add("timestamp", StringType)
    .add("_corrupt_record", StringType)

  def readMeasurements(spark: SparkSession, config: Config): DataFrame = {
    val raw = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", config.bootstrapServers)
      .option("subscribe", config.topic)
      .option("startingOffsets", config.startingOffsets)
      .option("failOnDataLoss", "true")
      .option("includeHeaders", "true")
      .option("maxOffsetsPerTrigger", "10000")
      .load()

    // An optional header isolates a diagnostic run without changing the measurement JSON.
    val selected = config.runId.map { id =>
      raw.filter(exists(col("headers"), header =>
        header.getField("key") === lit("airsense-run-id") &&
          header.getField("value").cast("string") === lit(id)))
    }.getOrElse(raw)

    selected.withColumn("raw_json", col("value").cast("string"))
      .withColumn("measurement", from_json(col("raw_json"), measurementSchema,
        Map("mode" -> "PERMISSIVE", "columnNameOfCorruptRecord" -> "_corrupt_record")))
      .select(col("measurement.*"), col("topic").as("kafka_topic"),
        col("partition").as("kafka_partition"), col("offset").as("kafka_offset"), col("raw_json"))
  }

  private def parse(args: List[String], config: Config = Config()): Config = args match {
    case Nil => config
    case "--bootstrap-servers" :: value :: tail => parse(tail, config.copy(bootstrapServers = value))
    case "--topic" :: value :: tail => parse(tail, config.copy(topic = value))
    case "--checkpoint" :: value :: tail => parse(tail, config.copy(checkpoint = value))
    case "--starting-offsets" :: value :: tail => parse(tail, config.copy(startingOffsets = value))
    case "--run-id" :: value :: tail => parse(tail, config.copy(runId = Some(value)))
    case "--timeout-seconds" :: value :: tail => parse(tail, config.copy(timeoutSeconds = value.toInt))
    case "--expected-count" :: value :: tail => parse(tail, config.copy(expectedCount = Some(value.toLong)))
    case "--once" :: tail => parse(tail, config.copy(once = true))
    case unexpected :: _ => throw new IllegalArgumentException(s"Unknown or incomplete option: $unexpected")
  }

  def main(args: Array[String]): Unit = {
    val config = parse(args.toList)
    require(config.timeoutSeconds > 0, "timeout-seconds must be positive")
    require(Set("earliest", "latest").contains(config.startingOffsets), "starting-offsets must be earliest or latest")
    require(config.expectedCount.forall(_ >= 0), "expected-count must be nonnegative")
    require(config.bootstrapServers.trim.nonEmpty && config.topic.trim.nonEmpty, "Kafka address and topic are required")

    val spark = SparkSession.builder().appName("AirSense Kafka Integration Smoke Test")
      .master(sys.env.getOrElse("SPARK_MASTER", "local[2]"))
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "3")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    val received = new AtomicLong(0)
    val invalid = new AtomicLong(0)
    val missingValues = new AtomicLong(0)
    try {
      val writer = readMeasurements(spark, config).writeStream
        .option("checkpointLocation", config.checkpoint)
        .foreachBatch { (batch: DataFrame, batchId: Long) =>
          batch.persist()
          try {
            val count = batch.count()
            val requiredMissing = Seq("location_id", "location", "sensor_id", "parameter", "unit", "timestamp")
              .map(name => col(name).isNull).reduce(_ || _)
            val valueFieldAbsent = !coalesce(array_contains(json_object_keys(col("raw_json")), "value"), lit(false))
            val invalidCount = batch.filter(requiredMissing || valueFieldAbsent || col("_corrupt_record").isNotNull).count()
            received.addAndGet(count)
            invalid.addAndGet(invalidCount)
            missingValues.addAndGet(batch.filter(col("value").isNull).count())
            println(s"AIRSENSE_BATCH batch=$batchId received=$count invalid=$invalidCount total=${received.get()}")
            batch.drop("raw_json", "_corrupt_record").show(20, truncate = false)
          } finally { batch.unpersist() }
        }
      val query = (if (config.once) writer.trigger(Trigger.AvailableNow())
        else writer.trigger(Trigger.ProcessingTime("2 seconds"))).start()
      println(s"AIRSENSE_STREAM_STARTED topic=${config.topic} run_id=${config.runId.getOrElse("all")}")
      val completed = query.awaitTermination(config.timeoutSeconds.toLong * 1000)
      if (!completed) query.stop()
      if (config.once && !completed) throw new IllegalStateException("Available-now smoke test timed out")
      println(s"AIRSENSE_SPARK_RESULT received=${received.get()} invalid=${invalid.get()} missing_values=${missingValues.get()} run_id=${config.runId.getOrElse("all")}")
      config.expectedCount.foreach(expected => require(received.get() == expected,
        s"Expected $expected records but Spark received ${received.get()}"))
      require(invalid.get() == 0, s"Spark observed ${invalid.get()} malformed measurements")
      val summary = s"""{"received":${received.get()},"invalid":${invalid.get()},"missing_values":${missingValues.get()},"checkpoint":"${config.checkpoint.replace("\\", "/")}"}"""
      val report = Paths.get(".local", "spark-smoke-summary.json")
      Files.createDirectories(report.getParent)
      Files.writeString(report, summary)
    } finally { spark.stop() }
  }
}
