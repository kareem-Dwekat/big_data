package weathersense

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.Trigger
import java.nio.file.Files
import java.util.UUID
import scala.collection.mutable
import java.util.concurrent.atomic.AtomicLong

object WeatherKafkaSmokeTest {
  def run(spark: SparkSession, config: WeatherConfig): Map[String, Any] = {
    val received = new AtomicLong()
    val invalid = new AtomicLong()
    val keyErrors = new AtomicLong()
    val identified = new AtomicLong()
    val ids = mutable.HashSet.empty[String]
    val checkpoint = config.checkpointRoot.resolve("diagnostic-" + UUID.randomUUID().toString)
    Files.createDirectories(checkpoint.getParent)
    val writer = WeatherSpark.stream(spark, config).writeStream
      .option("checkpointLocation", checkpoint.toString)
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        val rows = batch.select("event_id","city_id","timestamp","kafka_key","validation_errors","kafka_partition","kafka_offset").toLocalIterator()
        while (rows.hasNext) {
          val row = rows.next()
          received.incrementAndGet()
          val errors = row.getAs[scala.collection.Seq[String]]("validation_errors")
          if (errors.nonEmpty) invalid.incrementAndGet()
          if (errors.exists(_.contains("Kafka key"))) keyErrors.incrementAndGet()
          Option(row.getAs[String]("event_id")).foreach { id => identified.incrementAndGet(); ids.add(id) }
        }
        println("WEATHER_SMOKE_BATCH batch=" + batchId + " received=" + received.get() + " invalid=" + invalid.get())
      }
    val query = (if (config.flag("once")) writer.trigger(Trigger.AvailableNow())
      else writer.trigger(Trigger.ProcessingTime("2 seconds"))).start()
    try {
      println("WEATHER_STREAM_STARTED topic=" + config.topic + " run_id=" + config.runId.getOrElse("all"))
      val completed = query.awaitTermination(config.timeoutSeconds.toLong*1000)
      if (!completed) query.stop()
      require(!config.flag("once") || completed, "Available-now diagnostic timed out")
    } finally { if (query.isActive) query.stop() }
    val expected = config.options.get("expected-count").map(_.toLong)
    val result = Map[String, Any]("received" -> received.get(), "invalid" -> invalid.get(),
      "key_errors" -> keyErrors.get(), "unique_events" -> ids.size, "duplicates" -> (identified.get()-ids.size),
      "records_without_event_id" -> (received.get()-identified.get()),
      "run_id" -> config.runId, "checkpoint" -> checkpoint,
      "ok" -> (invalid.get()==0 && expected.forall(_==received.get())))
    WeatherJson.write(config.reportPath(".local/weather/spark-smoke.json"), result)
    println("WEATHER_SPARK_RESULT " + WeatherJson.json(result))
    result
  }
  def main(args: Array[String]): Unit = {
    val config = WeatherConfig.fromArgs(args)
    val spark = WeatherSpark.session(config, "WeatherSense Kafka Diagnostic")
    try {
      val result = run(spark, config)
      require(config.flag("allow-invalid") || result("ok")==true, "Weather diagnostic failed; inspect its JSON report")
    } finally spark.stop()
  }
}
