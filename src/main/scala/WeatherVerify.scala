import org.apache.kafka.clients.consumer.KafkaConsumer
import java.time.Duration
import java.nio.file.Paths
import java.util.{Properties, UUID}
import scala.jdk.CollectionConverters._
import scala.collection.mutable.ArrayBuffer
import weathersense._

object WeatherVerify {
  def run(initial: WeatherConfig): Map[String, Any] = {
    val runId = initial.runId.getOrElse(UUID.randomUUID().toString.replace("-", ""))
    val directory = Paths.get(".local/weather/verification", runId)
    val config = initial.copy(options=initial.options + ("run-id" -> runId))
    WeatherKafka.ensureTopic(config)
    val records = KafkaProducer.selected(config, 20)
    val expected = KafkaProducer.messages(records, config.int("duplicate-every", 20))
    val props = new Properties()
    props.put("bootstrap.servers", config.bootstrapServers)
    props.put("group.id", "weathersense-check-" + runId)
    props.put("enable.auto.commit", "false")
    props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
    props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
    props.put("default.api.timeout.ms", "15000")
    val consumer = new KafkaConsumer[String, String](props)
    val received = ArrayBuffer.empty[(String, String, Int, Long, Long)]
    var invalid = 0
    var delivery = Map.empty[String, Any]
    try {
      val partitions = consumer.partitionsFor(config.topic, Duration.ofSeconds(15)).asScala
        .map(info => new org.apache.kafka.common.TopicPartition(config.topic, info.partition())).toList
      consumer.assign(partitions.asJava)
      consumer.endOffsets(partitions.asJava).asScala.foreach { case (partition, offset) => consumer.seek(partition, offset) }
      println("WEATHER_CONSUMER_READY run_id=" + runId)
      delivery = KafkaProducer.publish(records, config.copy(options=config.options + ("report" -> directory.resolve("producer.json").toString)))
      require(delivery("ok")==true, "Producer failed during verification")
      val deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(config.timeoutSeconds)
      while (received.size < expected.size && System.nanoTime() < deadline) {
        consumer.poll(Duration.ofMillis(200)).asScala.foreach { message =>
          val header = Option(message.headers().lastHeader(WeatherContract.runHeader))
          if (header.exists(value => new String(value.value(), "UTF-8")==runId)) {
            if (WeatherContract.errors(message.value(), Option(message.key())).nonEmpty) invalid += 1
            received += ((message.key(), message.value(), message.partition(), message.offset(), message.timestamp()))
          }
        }
      }
    } finally consumer.close(Duration.ofSeconds(5))
    val expectedCounts = expected.groupMapReduce(row => WeatherJson.canonical(row.raw))(_ => 1)(_ + _)
    val receivedCounts = received.toVector.groupMapReduce(row => WeatherJson.canonical(row._2))(_ => 1)(_ + _)
    val offsets = received.map(row => (row._3,row._4)).toSet
    val duplicates = received.size-received.map(row => WeatherJson.mapper.readTree(row._2).path("event_id").asText()).distinct.size
    val keysMatch = received.forall(row => row._1==WeatherJson.mapper.readTree(row._2).path("city_id").asText())
    val rate = config.double("rate-per-minute",300)
    val span = if (received.isEmpty) 0.0 else (received.map(_._5).max-received.map(_._5).min)/1000.0
    val nominalSpan = if (rate>0) (expected.size-1)*60.0/rate else 0.0
    val rateOk = rate==0 || span>=nominalSpan*0.9
    val result = Map[String, Any]("run_id" -> runId, "selected" -> records.size, "expected_messages" -> expected.size,
      "received" -> received.size, "invalid" -> invalid, "keys_match_city_id" -> keysMatch,
      "unique_offsets" -> offsets.size, "duplicates" -> duplicates, "exact_records_and_timestamps" -> (expectedCounts==receivedCounts),
      "rate_per_minute" -> rate, "timestamp_span_seconds" -> span, "rate_limit_respected" -> rateOk,
      "ok" -> (received.size==expected.size && offsets.size==received.size && invalid==0 && keysMatch && expectedCounts==receivedCounts && rateOk))
    WeatherJson.write(directory.resolve("verification.json"), result)
    WeatherJson.write(config.reportPath(".local/weather/verification/latest.json"), result)
    println(WeatherJson.json(result))
    result
  }
  def main(args: Array[String]): Unit =
    require(run(WeatherConfig.fromArgs(args))("ok")==true, "Kafka verification failed")
}
