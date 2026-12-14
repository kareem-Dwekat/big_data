
import java.time.{Instant, ZoneId}
import java.time.temporal.ChronoUnit
import java.nio.file.{Files, Paths}
import scala.util.Random

object WeatherSimulator {

  case class City(
                   id: String,
                   name: String,
                   state: String,
                   lat: Double,
                   lon: Double,
                   baseTemp: Double,
                   seasonalRange: Double,
                   timezone: String
                 )

  val cities = Seq(
    City("NYC", "New York", "NY", 40.7128, -74.0060, 13, 12, "America/New_York"),
    City("LAX", "Los Angeles", "CA", 34.0522, -118.2437, 20, 5, "America/Los_Angeles"),
    City("CHI", "Chicago", "IL", 41.8781, -87.6298, 10, 15, "America/Chicago"),
    City("HOU", "Houston", "TX", 29.7604, -95.3698, 22, 9, "America/Chicago"),
    City("PHX", "Phoenix", "AZ", 33.4484, -112.0740, 25, 12, "America/Phoenix"),
    City("PHL", "Philadelphia", "PA", 39.9526, -75.1652, 13, 12, "America/New_York"),
    City("SAT", "San Antonio", "TX", 29.4241, -98.4936, 21, 10, "America/Chicago"),
    City("SAN", "San Diego", "CA", 32.7157, -117.1611, 19, 4, "America/Los_Angeles"),
    City("DAL", "Dallas", "TX", 32.7767, -96.7970, 19, 13, "America/Chicago"),
    City("SJC", "San Jose", "CA", 37.3382, -121.8863, 17, 6, "America/Los_Angeles"),
    City("AUS", "Austin", "TX", 30.2672, -97.7431, 21, 10, "America/Chicago"),
    City("JAX", "Jacksonville", "FL", 30.3322, -81.6557, 22, 7, "America/New_York"),
    City("SEA", "Seattle", "WA", 47.6062, -122.3321, 12, 7, "America/Los_Angeles"),
    City("DEN", "Denver", "CO", 39.7392, -104.9903, 10, 13, "America/Denver"),
    City("BOS", "Boston", "MA", 42.3601, -71.0589, 11, 13, "America/New_York"),
    City("MIA", "Miami", "FL", 25.7617, -80.1918, 26, 4, "America/New_York"),
    City("CLT", "Charlotte", "NC", 35.2271, -80.8431, 16, 10, "America/New_York"),
    City("IND", "Indianapolis", "IN", 39.7684, -86.1581, 12, 14, "America/Indiana/Indianapolis"),
    City("CMH", "Columbus", "OH", 39.9612, -82.9988, 12, 13, "America/New_York"),
    City("MSP", "Minneapolis", "MN", 44.9778, -93.2650, 8, 18, "America/Chicago")
  )

  val random = new Random(42)

  def round(value: Double): Double =
    math.round(value * 100.0) / 100.0

  val previousNoise =
    scala.collection.mutable.Map.empty[String, Double]

  def generateWeather(
                       city: City,
                       timestamp: Instant
                     ): String = {

    val localTime =
      timestamp.atZone(ZoneId.of(city.timezone))

    val hour = localTime.getHour
    val day = localTime.getDayOfYear

    // Seasonal temperature variation
    val seasonal = city.seasonalRange *
      math.cos(2 * math.Pi * (day - 200) / 365.0)

    // Daily temperature variation
    val daily = 4 *
      math.cos(2 * math.Pi * (hour - 15) / 24.0)

    // Gradual random weather changes
    val noise =
      previousNoise.getOrElse(city.id, 0.0) * 0.85 +
        random.nextGaussian() * 0.8

    previousNoise(city.id) = noise

    val temperature = round(
      city.baseTemp + seasonal + daily + noise
    )

    val humidity = math.max(
      15,
      math.min(100,
        (70 - daily * 3 +
          random.nextGaussian() * 10).toInt)
    )

    val windSpeed =
      round(3 + random.nextDouble() * 22)

    val directions =
      Seq("N", "NE", "E", "SE", "S", "SW", "W", "NW")

    val windDirection =
      directions(random.nextInt(directions.size))

    val pressure =
      round(1013 + random.nextGaussian() * 8)

    val precipitation =
      if (humidity > 75 && random.nextDouble() < 0.4)
        round(random.nextDouble() * 8)
      else 0.0

    val condition =
      if (precipitation > 0 && temperature <= 0) "Snow"
      else if (precipitation > 0) "Rain"
      else if (humidity > 90) "Fog"
      else if (windSpeed > 20) "Windy"
      else if (humidity > 75) "Cloudy"
      else if (humidity > 55) "Partly cloudy"
      else "Clear"

    val visibility =
      if (condition == "Fog") 0.5
      else if (condition == "Rain") 5.0
      else if (condition == "Snow") 3.0
      else 16.0

    val feelsLike =
      round(temperature - windSpeed * 0.08)

    val eventId = s"${city.id}_$timestamp"

    s"""{"event_id":"$eventId",
       |"city_id":"${city.id}",
       |"city":"${city.name}",
       |"state":"${city.state}",
       |"latitude":${city.lat},
       |"longitude":${city.lon},
       |"timestamp":"$timestamp",
       |"temperature":$temperature,
       |"feels_like":$feelsLike,
       |"humidity":$humidity,
       |"wind_speed":$windSpeed,
       |"wind_direction":"$windDirection",
       |"pressure":$pressure,
       |"visibility":$visibility,
       |"precipitation":$precipitation,
       |"condition":"$condition",
       |"source":"simulation"}"""
      .stripMargin.replace("\n", "")
  }

  def main(args: Array[String]): Unit = {

    val start =
      Instant.parse("2025-01-01T00:00:00Z")

    Files.createDirectories(Paths.get("data"))

    val writer = Files.newBufferedWriter(
      Paths.get("data/weather_history.jsonl")
    )

    var count = 0

    try {
      for (hour <- 0 until 8760) {

        val timestamp =
          start.plus(hour.toLong, ChronoUnit.HOURS)

        cities.foreach { city =>
          writer.write(generateWeather(city, timestamp))
          writer.newLine()
          count += 1
        }
      }
    } finally {
      writer.close()
    }

    println("Weather simulation completed!")
    println(s"Total cities: ${cities.size}")
    println(s"Total records: $count")
    println("File: data/weather_history.jsonl")
  }
}
