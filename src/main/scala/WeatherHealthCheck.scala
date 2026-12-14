import weathersense._
object WeatherHealthCheck {
  def main(args: Array[String]): Unit = {
    val config = WeatherConfig.fromArgs(args)
    WeatherKafka.ensureTopic(config)
    WeatherMongo.ping(config)
    println(WeatherJson.json(Map("kafka" -> "ok", "topic" -> config.topic, "mongodb" -> "ok", "database" -> config.database)))
  }
}
