import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{DataStreamWriter, StreamingQuery, Trigger}
import org.apache.spark.util.sketch.BloomFilter
import com.mongodb.client.model.{Filters, ReplaceOptions, UpdateOptions}
import org.bson.Document
import java.time.Instant
import java.util.Date
import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal
import weathersense._

object WeatherStreaming {
  private def start(writer: DataStreamWriter[Row], config: WeatherConfig): StreamingQuery =
    (if (config.flag("once")) writer.trigger(Trigger.AvailableNow())
     else writer.trigger(Trigger.ProcessingTime("5 seconds"))).start()

  def run(spark: SparkSession, config: WeatherConfig): Map[String, Any] = {
    val mongo = WeatherMongo.client(config)
    val queries = ArrayBuffer.empty[StreamingQuery]
    val received = new AtomicLong()
    val invalid = new AtomicLong()
    val inserted = new AtomicLong()
    val duplicates = new AtomicLong()
    val aggregates = new AtomicLong()
    val hook = new Thread(() => queries.foreach(query => try query.stop() catch { case NonFatal(_) => () }), "weather-stream-shutdown")
    Runtime.getRuntime.addShutdownHook(hook)
    try {
      val database = mongo.getDatabase(config.database)
      database.runCommand(new Document("ping", 1))
      val readings = database.getCollection("weather_readings")
      val windows = database.getCollection("weather_aggregations")
      val bloom = BloomFilter.create(175200L, 0.01)
      val existing = readings.find().projection(new Document("_id", 1)).iterator()
      try { while (existing.hasNext) bloom.putString(existing.next().getString("_id")) }
      finally existing.close()
      val weather = WeatherSpark.stream(spark, config)
      val clean = weather.filter(size(col("validation_errors")) === 0)
      val fields = WeatherContract.schema.fieldNames.map(col).toSeq ++ Seq(col("event_time"), col("kafka_timestamp"))

      val readingWriter = weather.writeStream.queryName("WeatherReadings")
        .option("checkpointLocation", config.checkpointRoot.resolve("readings").toString)
        .foreachBatch { (batch: DataFrame, batchId: Long) =>
          batch.persist()
          try {
            received.addAndGet(batch.count())
            invalid.addAndGet(batch.filter(size(col("validation_errors")) > 0).count())
            val rows = batch.filter(size(col("validation_errors")) === 0).select(fields: _*).toJSON.toLocalIterator()
            var possibleDuplicates = 0L
            var falsePositives = 0L
            while (rows.hasNext) {
              val document = Document.parse(rows.next())
              val id = document.getString("event_id")
              val filter = Filters.eq("_id", id)
              val maybeDuplicate = bloom.mightContainString(id)
              if (maybeDuplicate) possibleDuplicates += 1
              val exists = maybeDuplicate && readings.find(filter).first() != null
              if (exists) duplicates.incrementAndGet()
              else {
                if (maybeDuplicate) falsePositives += 1
                document.put("_id", id)
                document.put("event_time", Date.from(Instant.parse(document.getString("timestamp"))))
                val arrival = document.getString("kafka_timestamp")
                if (arrival != null) document.put("kafka_timestamp", Date.from(Instant.parse(arrival)))
                val result = readings.updateOne(filter, new Document("$setOnInsert", document), new UpdateOptions().upsert(true))
                if (result.getUpsertedId != null) inserted.incrementAndGet() else duplicates.incrementAndGet()
              }
              bloom.putString(id)
            }
            println("WEATHER_READINGS batch=" + batchId + " inserted=" + inserted.get() +
              " duplicates=" + duplicates.get() + " bloom_possible=" + possibleDuplicates + " false_positives=" + falsePositives)
          } finally batch.unpersist()
        }
      queries += start(readingWriter, config)

      val windowed = clean.withWatermark("event_time", "6 hours").dropDuplicatesWithinWatermark("event_id")
        .groupBy(window(col("event_time"), "3 hours"), col("city_id"), col("city"), col("state"))
        .agg(round(avg("temperature"), 2).as("avg_temperature"), min("temperature").as("min_temperature"),
          max("temperature").as("max_temperature"), round(avg("humidity"), 2).as("avg_humidity"),
          round(avg("wind_speed"), 2).as("avg_wind_speed"), count("*").as("total_readings"))
        .select(col("city_id"), col("city"), col("state"), col("window.start").as("window_start"),
          col("window.end").as("window_end"), col("avg_temperature"), col("min_temperature"),
          col("max_temperature"), col("avg_humidity"), col("avg_wind_speed"), col("total_readings"))
      val aggregateWriter = windowed.writeStream.queryName("WeatherAggregations").outputMode("append")
        .option("checkpointLocation", config.checkpointRoot.resolve("aggregations").toString)
        .foreachBatch { (batch: DataFrame, batchId: Long) =>
          val rows = batch.toJSON.toLocalIterator()
          while (rows.hasNext) {
            val document = Document.parse(rows.next())
            val start = document.getString("window_start")
            val end = document.getString("window_end")
            val id = document.getString("city_id") + "_" + start
            document.put("_id", id)
            document.put("window_start", Date.from(Instant.parse(start)))
            document.put("window_end", Date.from(Instant.parse(end)))
            windows.replaceOne(Filters.eq("_id", id), document, new ReplaceOptions().upsert(true))
            aggregates.incrementAndGet()
          }
          println("WEATHER_AGGREGATIONS batch=" + batchId + " saved=" + aggregates.get())
        }
      queries += start(aggregateWriter, config)
      println("WEATHER_STREAMING_STARTED topic=" + config.topic + " database=" + config.database)
      if (config.flag("once")) queries.foreach(query =>
        require(query.awaitTermination(config.timeoutSeconds.toLong*1000), "Weather stream timed out"))
      else if (config.options.contains("timeout-seconds")) {
        queries.foreach(_.awaitTermination(config.timeoutSeconds.toLong*1000))
      } else spark.streams.awaitAnyTermination()
      val result = Map[String, Any]("received" -> received.get(), "invalid" -> invalid.get(),
        "inserted" -> inserted.get(), "duplicates" -> duplicates.get(), "aggregation_writes" -> aggregates.get(),
        "database" -> config.database, "ok" -> (invalid.get()==0))
      WeatherJson.write(config.reportPath(".local/weather/streaming.json"), result)
      println("WEATHER_STREAMING_RESULT " + WeatherJson.json(result))
      result
    } finally {
      queries.foreach(query => if (query.isActive) query.stop())
      try Runtime.getRuntime.removeShutdownHook(hook) catch { case _: IllegalStateException => () }
      mongo.close()
    }
  }
  def main(args: Array[String]): Unit = {
    val config = WeatherConfig.fromArgs(args)
    val spark = WeatherSpark.session(config, "WeatherSense Streaming")
    try run(spark, config) finally spark.stop()
  }
}
