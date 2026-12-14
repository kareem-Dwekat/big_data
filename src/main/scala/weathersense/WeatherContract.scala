package weathersense

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.Instant
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

final case class WeatherRecord(raw: String, eventId: String, cityId: String, timestamp: Instant)

object WeatherContract {
  val runHeader = "weathersense-run-id"
  val schema: StructType = new StructType()
    .add("event_id", StringType).add("city_id", StringType).add("city", StringType).add("state", StringType)
    .add("latitude", DoubleType).add("longitude", DoubleType).add("timestamp", StringType)
    .add("temperature", DoubleType).add("feels_like", DoubleType).add("humidity", IntegerType)
    .add("wind_speed", DoubleType).add("wind_direction", StringType).add("pressure", DoubleType)
    .add("visibility", DoubleType).add("precipitation", DoubleType).add("condition", StringType).add("source", StringType)
  val storedSchema: StructType = StructType(schema.fields.toSeq ++ Seq(
    StructField("_id", StringType), StructField("event_time", TimestampType), StructField("kafka_timestamp", TimestampType)))

  def errors(raw: String, key: Option[String] = None, checkKey: Boolean = true): Seq[String] = {
    val issues = ArrayBuffer.empty[String]
    try {
      val node = WeatherJson.mapper.readTree(raw)
      if (node == null || !node.isObject) return Seq("Weather record must be a JSON object")
      Seq("event_id", "city_id", "city", "state", "timestamp", "wind_direction", "condition", "source").foreach { name =>
        if (!node.path(name).isTextual || node.path(name).asText().trim.isEmpty) issues += (name + " must be a nonempty string")
      }
      Seq("latitude", "longitude", "temperature", "feels_like", "wind_speed", "pressure", "visibility", "precipitation").foreach { name =>
        if (!node.path(name).isNumber || !java.lang.Double.isFinite(node.path(name).asDouble())) issues += (name + " must be finite")
      }
      if (!node.path("humidity").isIntegralNumber || node.path("humidity").asInt() < 0 || node.path("humidity").asInt() > 100)
        issues += "humidity must be an integer in 0..100"
      for ((name, low, high) <- Seq(("temperature", -60.0, 60.0), ("latitude", -90.0, 90.0), ("longitude", -180.0, 180.0))) {
        if (node.path(name).isNumber && (node.path(name).asDouble() < low || node.path(name).asDouble() > high))
          issues += (name + " is outside its allowed range")
      }
      Seq("wind_speed", "visibility", "precipitation").foreach { name =>
        if (node.path(name).isNumber && node.path(name).asDouble() < 0) issues += (name + " must be nonnegative")
      }
      if (node.path("pressure").isNumber && node.path("pressure").asDouble() <= 0) issues += "pressure must be positive"
      try { Instant.parse(node.path("timestamp").asText()) }
      catch { case _: Exception => issues += "timestamp must be a UTC ISO-8601 instant" }
      if (node.path("event_id").isTextual && node.path("city_id").isTextual && node.path("timestamp").isTextual &&
          node.path("event_id").asText() != node.path("city_id").asText() + "_" + node.path("timestamp").asText())
        issues += "event_id must combine city_id and timestamp"
      if (checkKey && key != Some(node.path("city_id").asText())) issues += "Kafka key must equal city_id"
    } catch { case _: Exception => issues += "Malformed weather JSON" }
    issues.toSeq
  }

  def record(raw: String): WeatherRecord = {
    val problems = errors(raw, checkKey = false)
    require(problems.isEmpty, problems.mkString("; "))
    val node = WeatherJson.mapper.readTree(raw)
    WeatherRecord(raw, node.path("event_id").asText(), node.path("city_id").asText(), Instant.parse(node.path("timestamp").asText()))
  }

  def load(path: Path, limit: Int = 0, startIndex: Int = 0, resume: Option[Instant] = None): Vector[WeatherRecord] = {
    require(limit >= 0 && startIndex >= 0, "limit and start-index must be nonnegative")
    val lines = Files.lines(path, StandardCharsets.UTF_8)
    try {
      val iterator = lines.iterator().asScala.filter(_.trim.nonEmpty).map(record)
        .filter(row => resume.forall(time => !row.timestamp.isBefore(time))).drop(startIndex)
      val selected = if (limit > 0) iterator.take(limit) else iterator
      val records = selected.toVector
      require(records.nonEmpty, "The selected weather dataset is empty")
      records
    } finally { lines.close() }
  }

  def attach(raw: DataFrame): DataFrame = {
    val validate = udf((json: String, key: String) => errors(json, Option(key)).toArray)
    raw.select(col("key").cast("string").as("kafka_key"), col("value").cast("string").as("raw_json"),
      col("topic").as("kafka_topic"), col("partition").as("kafka_partition"), col("offset").as("kafka_offset"),
      col("timestamp").as("kafka_timestamp"))
      .withColumn("validation_errors", validate(col("raw_json"), col("kafka_key")))
      .withColumn("weather", from_json(col("raw_json"), schema))
      .select(col("weather.*"), col("kafka_key"), col("raw_json"), col("kafka_topic"), col("kafka_partition"),
        col("kafka_offset"), col("kafka_timestamp"), col("validation_errors"))
      .withColumn("event_time", to_timestamp(col("timestamp")))
  }
}
