
import org.apache.kafka.clients.producer.{
  KafkaProducer => Producer,
  ProducerRecord
}

import java.util.Properties
import scala.io.Source
import scala.util.Random
import java.time.Instant

object KafkaProducer {

  def main(args: Array[String]): Unit = {

    val props = new Properties()

    props.put("bootstrap.servers", "localhost:9092")

    props.put(
      "key.serializer",
      "org.apache.kafka.common.serialization.StringSerializer"
    )

    props.put(
      "value.serializer",
      "org.apache.kafka.common.serialization.StringSerializer"
    )

    props.put("acks", "all")

    val producer = new Producer[String, String](props)

    val topic = "weather.raw"
    val random = new Random(42)

    // Resume from the latest stored simulation time
    val resumeFrom = Instant.parse("2025-01-13T01:00:00Z")

    // Send one simulated hour every 5 seconds
    val delayMs = 5000L

    val cityPattern =
      """"city_id"\s*:\s*"([^"]+)"""".r

    val timestampPattern =
      """"timestamp"\s*:\s*"([^"]+)"""".r

    var total = 0
    var duplicates = 0

    def extractTimestamp(line: String): Instant = {

      val timestamp = timestampPattern
        .findFirstMatchIn(line)
        .map(_.group(1))
        .getOrElse(
          throw new IllegalArgumentException("Missing timestamp")
        )

      Instant.parse(timestamp)
    }

    def sendRecord(line: String): Unit = {

      val cityId = cityPattern
        .findFirstMatchIn(line)
        .map(_.group(1))
        .getOrElse("unknown")

      val record =
        new ProducerRecord[String, String](
          topic,
          cityId,
          line
        )

      producer.send(record).get()
    }

    println("====================================")
    println("WeatherSense Kafka Producer started!")
    println(s"Topic: $topic")
    println(s"Resume from: $resumeFrom")
    println(s"Batch interval: $delayMs ms")
    println("====================================")

    try {

      val source = Source.fromFile(
        "data/weather_history.jsonl",
        "UTF-8"
      )

      try {

        val records = source.getLines()
          .dropWhile(line =>
            extractTimestamp(line).isBefore(resumeFrom)
          )
          .buffered

        require(
          records.hasNext,
          "No weather records found after resume time"
        )

        records.grouped(20).foreach { batch =>

          val simulationTime =
            extractTimestamp(batch.head)

          batch.foreach(sendRecord)

          total += batch.size

          // Inject 5% duplicate records
          if (batch.size == 20) {

            val duplicate =
              batch(random.nextInt(batch.size))

            sendRecord(duplicate)

            duplicates += 1
          }

          println(
            s"Time: $simulationTime | " +
              s"Sent: $total | " +
              s"Duplicates: $duplicates | " +
              s"Total messages: ${total + duplicates}"
          )

          Thread.sleep(delayMs)
        }

      } finally {
        source.close()
      }

    } finally {
      producer.close()
    }

    println("Streaming completed!")
  }
}
