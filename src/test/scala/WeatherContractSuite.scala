import munit.FunSuite
import java.nio.file.{Files, Paths}
import java.time.Instant
import weathersense._

class WeatherContractSuite extends FunSuite {
  private def sample = WeatherContract.load(Paths.get("data/weather_history.jsonl"),1).head
  private def change(name: String, value: Any): String = {
    val node = WeatherJson.mapper.readTree(sample.raw).deepCopy[com.fasterxml.jackson.databind.node.ObjectNode]()
    value match {
      case number: Int => node.put(name,number)
      case number: Double => node.put(name,number)
      case text: String => node.put(name,text)
      case _ => node.putNull(name)
    }
    node.toString
  }
  test("weather payload and original timestamp are preserved") {
    val row = sample
    assertEquals(WeatherContract.record(row.raw).raw,row.raw)
    assertEquals(WeatherContract.errors(row.raw,Some(row.cityId)),Seq.empty)
    assertEquals(WeatherJson.mapper.readTree(row.raw).size(),17)
  }
  test("malformed JSON and missing weather fields are rejected") {
    assert(WeatherContract.errors("{").nonEmpty)
    assert(WeatherContract.errors("""{"city_id":"NYC"}""").nonEmpty)
    assert(WeatherContract.errors("null").nonEmpty)
  }
  test("weather limits and sensor keys are checked") {
    for (raw <- Seq(change("temperature",61.0),change("humidity",101),change("wind_speed",-1.0),
      change("latitude",91.0),change("pressure",0.0),change("visibility",null))) {
      assert(WeatherContract.errors(raw,checkKey=false).nonEmpty)
    }
    assert(WeatherContract.errors(sample.raw,Some("wrong-city")).contains("Kafka key must equal city_id"))
  }
  test("event ID must match city and observation time") {
    assert(WeatherContract.errors(change("event_id","wrong"),checkKey=false).nonEmpty)
    assert(WeatherContract.errors(change("timestamp","not-a-time"),checkKey=false).nonEmpty)
  }
  test("duplicate injection is reproducible and does not change measurements") {
    val input = WeatherContract.load(Paths.get("data/weather_history.jsonl"),40)
    val output = KafkaProducer.messages(input,20)
    assertEquals(output.size,42)
    assertEquals(output.map(_.eventId).distinct.size,40)
    assertEquals(output,KafkaProducer.messages(input,20))
    assert(output.forall(input.contains))
    assertEquals(KafkaProducer.messages(input,0),input)
  }
  test("resume timestamp is applied before the selected limit") {
    val rows = WeatherContract.load(Paths.get("data/weather_history.jsonl"),1,resume=Some(Instant.parse("2025-01-13T01:00:00Z")))
    assertEquals(rows.head.timestamp,Instant.parse("2025-01-13T01:00:00Z"))
  }
  test("invalid rate is rejected before opening a broker connection") {
    for (rate <- Seq("-1","NaN","Infinity")) {
      intercept[IllegalArgumentException] {
        KafkaProducer.publish(Vector(sample),WeatherConfig(options=Map("rate-per-minute" -> rate)))
      }
    }
  }
  test("configuration is native Scala and command line overrides defaults") {
    val config=WeatherConfig.fromArgs(Array("--topic","weather.unit","--database","weather_unit","--refresh-seconds","2"))
    assertEquals(config.topic,"weather.unit")
    assertEquals(config.database,"weather_unit")
    assertEquals(config.double("refresh-seconds",15),2.0)
    intercept[IllegalArgumentException](WeatherConfig.fromArgs(Array("--unknown-option","x")))
  }
  test("canonical comparison ignores JSON field ordering") {
    assertEquals(WeatherJson.canonical("""{"a":1,"b":"x"}"""),WeatherJson.canonical("""{"b":"x","a":1}"""))
  }
  test("a missing saved model has a useful error") {
    val error=intercept[IllegalArgumentException] {
      WeatherPrediction.loadModel(WeatherConfig(modelPath=Paths.get(".local/no-such-model-for-unit-check")))
    }
    assert(error.getMessage.contains("run WeatherPrediction --mode train"))
  }
}
