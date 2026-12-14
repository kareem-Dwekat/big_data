
import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._

object WeatherBatch {

  def main(args: Array[String]): Unit = {

    // 1. Spark Session

    val spark = SparkSession.builder()
      .appName("WeatherSense Batch Analysis")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val mongoUri = "mongodb://localhost:27018"
    val database = "weathersense"

    try {

      // 2. Read MongoDB data

      val weatherDF = spark.read
        .format("mongodb")
        .option("connection.uri", mongoUri)
        .option("database", database)
        .option("collection", "weather_readings")
        .load()
        .cache()

      val totalRecords = weatherDF.count()

      println(s"Total weather records: $totalRecords")

      require(totalRecords > 0, "No weather data found")

      weatherDF.createOrReplaceTempView("weather")

      // 3. Latest reading per city

      val latestWeather = spark.sql("""
        SELECT *
        FROM (
          SELECT *,
            ROW_NUMBER() OVER (
              PARTITION BY city_id
              ORDER BY event_time DESC, event_id DESC
            ) AS rn
          FROM weather
        )
        WHERE rn = 1
      """)
        .drop("rn")
        .withColumn("_id", col("city_id"))
        .withColumn(
          "alert_type",
          when(
            col("temperature") >= 40,
            "Extreme Heat"
          ).when(
            col("temperature") <= 0,
            "Freezing Temperature"
          ).otherwise("Normal")
        )
        .cache()

      latestWeather.createOrReplaceTempView(
        "latest_weather"
      )

      println("\n===== LATEST WEATHER =====")

      latestWeather.select(
        "city",
        "state",
        "temperature",
        "humidity",
        "condition"
      ).show(20, false)

      // 4. Dashboard Overview

      val overview = spark.sql("""
        SELECT
          COUNT(*) AS monitored_cities,
          ROUND(AVG(temperature), 2) AS avg_temperature,
          MAX(temperature) AS max_temperature,
          MIN(temperature) AS min_temperature,
          ROUND(AVG(humidity), 2) AS avg_humidity,
          ROUND(AVG(wind_speed), 2) AS avg_wind_speed,
          SUM(
            CASE WHEN alert_type != 'Normal'
            THEN 1 ELSE 0 END
          ) AS active_alerts,
          MAX(event_time) AS simulation_time
        FROM latest_weather
      """)
        .withColumn("_id", lit("overview"))
        .withColumn(
          "total_records",
          lit(totalRecords)
        )
        .withColumn(
          "updated_at",
          current_timestamp()
        )

      // 5. Weather Conditions

      val conditions = spark.sql("""
        SELECT
          condition,
          COUNT(*) AS total_cities
        FROM latest_weather
        GROUP BY condition
        ORDER BY total_cities DESC
      """)

      println("\n===== WEATHER CONDITIONS =====")

      conditions.show(false)

      val conditionsSummary = conditions.agg(
        collect_list(
          struct(
            col("condition"),
            col("total_cities")
          )
        ).as("weather_conditions")
      )

      val finalOverview =
        overview.crossJoin(conditionsSummary)

      println("\n===== DASHBOARD OVERVIEW =====")

      finalOverview.show(false)

      // 6. Top 10 hottest cities

      val hottestCities = spark.sql("""
        SELECT city, state, temperature, condition
        FROM latest_weather
        ORDER BY temperature DESC
        LIMIT 10
      """)

      println("\n===== TOP 10 HOTTEST CITIES =====")

      hottestCities.show(false)

      // 7. Top 10 coldest cities

      val coldestCities = spark.sql("""
        SELECT city, state, temperature, condition
        FROM latest_weather
        ORDER BY temperature ASC
        LIMIT 10
      """)

      println("\n===== TOP 10 COLDEST CITIES =====")

      coldestCities.show(false)

      // 8. Weather Alerts

      val alerts = spark.sql("""
        SELECT
          city_id,
          city,
          state,
          temperature,
          alert_type,
          event_time
        FROM latest_weather
        WHERE alert_type != 'Normal'
      """)

      println("\n===== WEATHER ALERTS =====")

      alerts.show(20, false)

      // 9. MongoDB Writer

      def saveToMongo(
                       df: DataFrame,
                       collection: String
                     ): Unit = {

        df.write
          .format("mongodb")
          .mode("append")
          .option("connection.uri", mongoUri)
          .option("database", database)
          .option("collection", collection)
          .option("operationType", "replace")
          .option("idFieldList", "_id")
          .option("upsertDocument", "true")
          .save()

        println(s"Saved to MongoDB: $collection")
      }

      // 10. Save results

      saveToMongo(
        latestWeather,
        "latest_weather"
      )

      saveToMongo(
        finalOverview,
        "weather_overview"
      )

      println("\n================================")
      println("WeatherSense Batch Completed!")
      println("================================")

      latestWeather.unpersist()
      weatherDF.unpersist()

    } finally {

      spark.stop()
    }
  }
}
