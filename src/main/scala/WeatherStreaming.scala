
import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.util.sketch.BloomFilter

import com.mongodb.client.MongoClients
import com.mongodb.client.model.{
  Filters,
  UpdateOptions,
  ReplaceOptions
}

import org.bson.Document

import java.time.Instant
import java.util.Date

object WeatherStreaming {

  def main(args: Array[String]): Unit = {

    // ==========================================
    // 1. Spark Session
    // ==========================================

    val spark = SparkSession.builder()
      .appName("WeatherSense Streaming")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // ==========================================
    // 2. Weather Schema
    // ==========================================

    val schema = new StructType()
      .add("event_id", StringType)
      .add("city_id", StringType)
      .add("city", StringType)
      .add("state", StringType)
      .add("latitude", DoubleType)
      .add("longitude", DoubleType)
      .add("timestamp", StringType)
      .add("temperature", DoubleType)
      .add("feels_like", DoubleType)
      .add("humidity", IntegerType)
      .add("wind_speed", DoubleType)
      .add("wind_direction", StringType)
      .add("pressure", DoubleType)
      .add("visibility", DoubleType)
      .add("precipitation", DoubleType)
      .add("condition", StringType)
      .add("source", StringType)

    // ==========================================
    // 3. Read Kafka Stream
    // ==========================================

    val kafkaDF = spark.readStream
      .format("kafka")
      .option(
        "kafka.bootstrap.servers",
        "localhost:9092"
      )
      .option("subscribe", "weather.raw")
      .option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", "1000")
      .load()

    // ==========================================
    // 4. Parse JSON
    // ==========================================

    val weatherDF = kafkaDF
      .select(
        from_json(
          col("value").cast("string"),
          schema
        ).as("data"),
        col("timestamp").as("kafka_timestamp")
      )
      .select("data.*", "kafka_timestamp")
      .withColumn(
        "event_time",
        to_timestamp(col("timestamp"))
      )

    // ==========================================
    // 5. Data Cleaning
    // ==========================================

    val cleanDF = weatherDF
      .filter(col("event_id").isNotNull)
      .filter(col("city_id").isNotNull)
      .filter(col("event_time").isNotNull)
      .filter(col("temperature").between(-60, 60))
      .filter(col("humidity").between(0, 100))
      .filter(col("wind_speed") >= 0)

    // ==========================================
    // 6. MongoDB Connection
    // ==========================================

    val mongoClient = MongoClients.create(
      "mongodb://localhost:27018"
    )

    try {

      val database =
        mongoClient.getDatabase("weathersense")

      val readingsCollection =
        database.getCollection("weather_readings")

      val aggregationCollection =
        database.getCollection("weather_aggregations")

      database.runCommand(new Document("ping", 1))

      println("MongoDB connected successfully!")

      // ==========================================
      // 7. Initialize Bloom Filter
      // ==========================================

      val expectedItems = 175200L
      val targetFpp = 0.01

      val bloom = BloomFilter.create(
        expectedItems,
        targetFpp
      )

      // Restore Bloom Filter from existing records

      val existingRecords = readingsCollection
        .find()
        .projection(new Document("_id", 1))
        .iterator()

      try {

        while (existingRecords.hasNext) {

          val id = existingRecords.next()
            .getString("_id")

          bloom.putString(id)
        }

      } finally {
        existingRecords.close()
      }

      val upsertOptions =
        new UpdateOptions().upsert(true)

      println("Bloom Filter initialized!")
      println(s"Expected items: $expectedItems")
      println(s"Target FPP: $targetFpp")
      println(s"Bit array size: ${bloom.bitSize()}")

      // ==========================================
      // 8. Stream 1: Store Weather Readings
      // ==========================================

      val readingsQuery = cleanDF.writeStream
        .queryName("WeatherReadings")
        .outputMode("append")
        .option(
          "checkpointLocation",
          "checkpoints/weather_mongo_readings_v1"
        )
        .trigger(
          Trigger.ProcessingTime("5 seconds")
        )
        .foreachBatch {

          (batch: DataFrame, batchId: Long) =>

            val startTime = System.nanoTime()

            var processed = 0L
            var inserted = 0L
            var duplicates = 0L
            var possibleDuplicates = 0L
            var falsePositives = 0L

            val iterator =
              batch.toJSON.toLocalIterator()

            while (iterator.hasNext) {

              val document =
                Document.parse(iterator.next())

              val eventId =
                document.getString("event_id")

              processed += 1

              val filter =
                Filters.eq("_id", eventId)

              // Bloom Filter membership check

              val maybeDuplicate =
                bloom.mightContainString(eventId)

              if (maybeDuplicate) {
                possibleDuplicates += 1
              }

              // Exact verification in MongoDB

              val alreadyExists =
                maybeDuplicate &&
                  readingsCollection
                    .find(filter)
                    .first() != null

              if (alreadyExists) {

                duplicates += 1

              } else {

                if (maybeDuplicate) {
                  falsePositives += 1
                }

                // Set unique document ID

                document.put("_id", eventId)

                // Convert event time to MongoDB Date

                document.put(
                  "event_time",
                  Date.from(
                    Instant.parse(
                      document.getString("timestamp")
                    )
                  )
                )

                // Convert Kafka timestamp to MongoDB Date

                val kafkaTimestamp =
                  document.getString("kafka_timestamp")

                if (kafkaTimestamp != null) {

                  document.put(
                    "kafka_timestamp",
                    Date.from(
                      Instant.parse(kafkaTimestamp)
                    )
                  )
                }

                // Insert only if record does not exist

                val result =
                  readingsCollection.updateOne(
                    filter,
                    new Document(
                      "$setOnInsert",
                      document
                    ),
                    upsertOptions
                  )

                if (result.getUpsertedId != null) {

                  inserted += 1

                } else {

                  duplicates += 1
                }
              }

              // Register successfully handled event

              bloom.putString(eventId)
            }

            val executionTime =
              (System.nanoTime() - startTime) /
                1000000.0

            // Print batch statistics

            println()
            println(
              s"===== READINGS BATCH $batchId ====="
            )

            println(s"Processed: $processed")
            println(s"Inserted: $inserted")
            println(s"Duplicates: $duplicates")

            println(
              s"Bloom possible duplicates: $possibleDuplicates"
            )

            println(
              s"Bloom false positives: $falsePositives"
            )

            println(
              f"Batch execution time: $executionTime%.2f ms"
            )

            println(
              "Weather readings saved to MongoDB!"
            )
        }
        .start()

      // ==========================================
      // 9. Watermark & Exact Deduplication
      // ==========================================

      val uniqueDF = cleanDF
        .withWatermark(
          "event_time",
          "6 hours"
        )
        .dropDuplicatesWithinWatermark(
          "event_id"
        )

      // ==========================================
      // 10. Window Aggregation
      // ==========================================

      val aggregatedDF = uniqueDF
        .groupBy(
          window(
            col("event_time"),
            "3 hours"
          ),
          col("city_id"),
          col("city"),
          col("state")
        )
        .agg(
          round(
            avg("temperature"), 2
          ).as("avg_temperature"),

          min("temperature")
            .as("min_temperature"),

          max("temperature")
            .as("max_temperature"),

          round(
            avg("humidity"), 2
          ).as("avg_humidity"),

          round(
            avg("wind_speed"), 2
          ).as("avg_wind_speed"),

          count("*")
            .as("total_readings")
        )
        .select(
          col("city_id"),
          col("city"),
          col("state"),

          col("window.start")
            .as("window_start"),

          col("window.end")
            .as("window_end"),

          col("avg_temperature"),
          col("min_temperature"),
          col("max_temperature"),
          col("avg_humidity"),
          col("avg_wind_speed"),
          col("total_readings")
        )

      // ==========================================
      // 11. Stream 2: Store Aggregations
      // ==========================================

      val aggregationQuery =
        aggregatedDF.writeStream
          .queryName("WeatherAggregations")
          .outputMode("append")
          .option(
            "checkpointLocation",
            "checkpoints/weather_mongo_aggregations_v1"
          )
          .trigger(
            Trigger.ProcessingTime("5 seconds")
          )
          .foreachBatch {

            (batch: DataFrame, batchId: Long) =>

              var saved = 0L

              val iterator =
                batch.toJSON.toLocalIterator()

              while (iterator.hasNext) {

                val document =
                  Document.parse(iterator.next())

                val cityId =
                  document.getString("city_id")

                val windowStart =
                  document.getString("window_start")

                val windowEnd =
                  document.getString("window_end")

                // Unique aggregation identifier

                val id =
                  s"${cityId}_$windowStart"

                document.put("_id", id)

                document.put(
                  "window_start",
                  Date.from(
                    Instant.parse(windowStart)
                  )
                )

                document.put(
                  "window_end",
                  Date.from(
                    Instant.parse(windowEnd)
                  )
                )

                aggregationCollection.replaceOne(
                  Filters.eq("_id", id),
                  document,
                  new ReplaceOptions().upsert(true)
                )

                saved += 1
              }

              println()

              println(
                s"===== AGGREGATION BATCH $batchId ====="
              )

              println(
                s"Saved aggregations: $saved"
              )

              println(
                "Aggregations saved to MongoDB!"
              )
          }
          .start()

      // ==========================================
      // 12. Keep Streaming Running
      // ==========================================

      println()
      println("====================================")
      println("WeatherSense Streaming Started!")
      println("Kafka: localhost:9092")
      println("Topic: weather.raw")
      println("MongoDB: localhost:27018")
      println("Database: weathersense")
      println("Window: 3 hours")
      println("Watermark: 6 hours")
      println("====================================")

      spark.streams.awaitAnyTermination()

    } finally {

      spark.streams.active.foreach(_.stop())

      mongoClient.close()

      spark.stop()
    }
  }
}
