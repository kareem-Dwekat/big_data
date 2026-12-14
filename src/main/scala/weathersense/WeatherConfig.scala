package weathersense

import java.nio.file.{Files, Path, Paths}
import scala.jdk.CollectionConverters._

final case class WeatherConfig(
    bootstrapServers: String = "localhost:9092",
    topic: String = "weather.raw",
    mongoUri: String = "mongodb://localhost:27018",
    database: String = "weathersense",
    dataset: Path = Paths.get("data/weather_history.jsonl"),
    modelPath: Path = Paths.get(".local/models/weather_gbt"),
    checkpointRoot: Path = Paths.get(".local/checkpoints/weather-v2"),
    options: Map[String, String] = Map.empty) {
  def value(name: String, default: String): String = options.getOrElse(name, default)
  def int(name: String, default: Int): Int = value(name, default.toString).toInt
  def double(name: String, default: Double): Double = value(name, default.toString).toDouble
  def flag(name: String): Boolean = options.get(name).contains("true")
  def runId: Option[String] = options.get("run-id")
  def timeoutSeconds: Int = {
    val seconds = int("timeout-seconds", 180)
    require(seconds > 0, "timeout-seconds must be positive")
    seconds
  }
  def reportPath(default: String): Path = Paths.get(value("report", default))
}

object WeatherConfig {
  private val flags = Set("once", "dry-run", "allow-invalid")
  private val keys = flags ++ Set("bootstrap-servers", "topic", "mongo-uri", "database", "file", "model-path",
    "checkpoint-root", "timeout-seconds", "run-id", "report", "limit", "start-index", "rate-per-minute",
    "duplicate-every", "resume-from", "refresh-seconds", "forecast-refresh-seconds", "max-cycles", "mode",
    "max-iterations", "max-depth", "min-history", "max-offsets", "master", "spark-ui", "expected-count")
  def fromArgs(args: Array[String]): WeatherConfig = {
    var values = Map.empty[String, String]
    var index = 0
    while (index < args.length) {
      require(args(index).startsWith("--"), "Expected an option, got: " + args(index))
      val name = args(index).drop(2)
      require(keys(name), "Unknown option: " + name)
      if (flags(name)) { values += name -> "true"; index += 1 }
      else {
        require(index + 1 < args.length, "Missing value for " + name)
        values += name -> args(index + 1); index += 2
      }
    }
    val file = Paths.get(".env")
    val settings = if (Files.isRegularFile(file)) {
      Files.readAllLines(file).asScala.flatMap { line =>
        val parts = line.trim.split("=", 2)
        if (parts.length == 2 && !parts(0).startsWith("#"))
          Some(parts(0).trim -> parts(1).trim.stripPrefix("\"").stripSuffix("\"").stripPrefix("'").stripSuffix("'"))
        else None
      }.toMap
    } else Map.empty[String, String]
    def setting(option: String, variable: String, default: String): String =
      values.getOrElse(option, sys.env.getOrElse(variable, settings.getOrElse(variable, default)))
    val config = WeatherConfig(
      setting("bootstrap-servers", "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
      setting("topic", "KAFKA_TOPIC", "weather.raw"),
      setting("mongo-uri", "MONGODB_URI", "mongodb://localhost:27018"),
      setting("database", "MONGODB_DATABASE", "weathersense"),
      Paths.get(setting("file", "WEATHER_DATASET", "data/weather_history.jsonl")),
      Paths.get(setting("model-path", "WEATHER_MODEL_PATH", ".local/models/weather_gbt")),
      Paths.get(setting("checkpoint-root", "WEATHER_CHECKPOINT_ROOT", ".local/checkpoints/weather-v2")),
      values ++ Map(
        "rate-per-minute" -> setting("rate-per-minute", "INGESTION_RATE_PER_MINUTE", "300"),
        "refresh-seconds" -> setting("refresh-seconds", "WEATHER_REFRESH_SECONDS", "15"),
        "forecast-refresh-seconds" -> setting("forecast-refresh-seconds", "WEATHER_FORECAST_REFRESH_SECONDS", "300")))
    require(config.topic.nonEmpty && config.bootstrapServers.nonEmpty, "Kafka address and topic are required")
    require(config.database.matches("[A-Za-z0-9_-]+"), "Use a simple MongoDB database name")
    config
  }
}
