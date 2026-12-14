package airsense

/** Retained Scala entry point for previous commands; all diagnostic logic now uses WeatherSense. */
object KafkaSmokeTest {
  def main(args: Array[String]): Unit = weathersense.WeatherKafkaSmokeTest.main(args)
}
