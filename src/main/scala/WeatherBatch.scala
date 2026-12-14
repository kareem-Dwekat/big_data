import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import weathersense._

object WeatherBatch {
  final case class Analysis(latest: DataFrame, overview: DataFrame, hottest: DataFrame, coldest: DataFrame)
  def analyze(readings: DataFrame): Analysis = {
    val spark = readings.sparkSession
    readings.createOrReplaceTempView("weather")
    val latest = spark.sql("""
      SELECT * FROM (
        SELECT *, ROW_NUMBER() OVER (
          PARTITION BY city_id ORDER BY event_time DESC, event_id DESC
        ) AS rn FROM weather WHERE city_id IS NOT NULL AND event_time IS NOT NULL
      ) WHERE rn = 1
    """).drop("rn").withColumn("_id", col("city_id"))
      .withColumn("alert_type", when(col("temperature") >= 40, "Extreme Heat")
        .when(col("temperature") <= 0, "Freezing Temperature").otherwise("Normal"))
    latest.createOrReplaceTempView("latest_weather")
    val base = spark.sql("""
      SELECT COUNT(*) AS monitored_cities, ROUND(AVG(temperature),2) AS avg_temperature,
        MAX(temperature) AS max_temperature, MIN(temperature) AS min_temperature,
        ROUND(AVG(humidity),2) AS avg_humidity, ROUND(AVG(wind_speed),2) AS avg_wind_speed,
        SUM(CASE WHEN alert_type != 'Normal' THEN 1 ELSE 0 END) AS active_alerts,
        MAX(event_time) AS simulation_time
      FROM latest_weather
    """).withColumn("_id", lit("overview")).withColumn("total_records", lit(readings.count()))
      .withColumn("updated_at", current_timestamp())
    val conditions = latest.groupBy("condition").count().withColumnRenamed("count", "total_cities")
      .agg(sort_array(collect_list(struct(col("condition"), col("total_cities")))).as("weather_conditions"))
    val cityDetails = struct(col("temperature"), col("city_id"), col("city"), col("state"), col("condition"))
    val ranks = latest.agg(
      slice(sort_array(collect_list(cityDetails), asc=false), 1, 10).as("hottest_cities"),
      slice(sort_array(collect_list(cityDetails), asc=true), 1, 10).as("coldest_cities"))
    val alerts = latest.filter(col("alert_type") =!= "Normal")
      .agg(sort_array(collect_list(struct(col("city_id"),col("city"),col("temperature"),col("alert_type")))).as("alerts"))
    Analysis(latest, base.crossJoin(conditions).crossJoin(ranks).crossJoin(alerts),
      latest.orderBy(col("temperature").desc, col("city_id")).limit(10),
      latest.orderBy(col("temperature").asc, col("city_id")).limit(10))
  }

  def run(spark: SparkSession, config: WeatherConfig): Map[String, Any] = {
    require(WeatherMongo.count(config, "weather_readings") > 0, "No stored weather readings; run WeatherStreaming first")
    val readings = WeatherMongo.readings(spark, config).cache()
    try {
      val total = readings.count()
      val analysis = analyze(readings)
      analysis.latest.persist()
      try {
        require(analysis.latest.count() > 0, "No valid city/time records are available for analytics")
        WeatherMongo.save(analysis.latest, config, "latest_weather")
        WeatherMongo.save(analysis.overview, config, "weather_overview")
        analysis.hottest.select("city","temperature","alert_type").show(10, false)
        analysis.coldest.select("city","temperature","alert_type").show(10, false)
        val result = Map[String, Any]("records" -> total, "cities" -> analysis.latest.count(),
          "latest_documents" -> WeatherMongo.count(config,"latest_weather"),
          "overview_documents" -> WeatherMongo.count(config,"weather_overview"),
          "database" -> config.database, "ok" -> true)
        WeatherJson.write(config.reportPath(".local/weather/batch.json"), result)
        println("WEATHER_BATCH_RESULT " + WeatherJson.json(result))
        result
      } finally analysis.latest.unpersist()
    } finally readings.unpersist()
  }

  def main(args: Array[String]): Unit = {
    val config = WeatherConfig.fromArgs(args)
    val spark = WeatherSpark.session(config, "WeatherSense Batch Analytics")
    try run(spark, config) finally spark.stop()
  }
}
