import org.apache.kafka.clients.producer.{KafkaProducer => JavaProducer, Producer, ProducerRecord}
import org.apache.kafka.common.header.internals.RecordHeader
import java.time.Instant
import java.util.Properties
import java.util.concurrent.{TimeUnit, TimeoutException}
import scala.util.Random
import weathersense._

object KafkaProducer {
  def client(config: WeatherConfig): Producer[String, String] = {
    val props = new Properties()
    props.put("bootstrap.servers", config.bootstrapServers)
    props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("acks", "all")
    props.put("enable.idempotence", "true")
    props.put("retries", "10")
    props.put("request.timeout.ms", "10000")
    props.put("delivery.timeout.ms", "30000")
    props.put("max.block.ms", "10000")
    new JavaProducer[String, String](props)
  }

  def messages(records: Vector[WeatherRecord], duplicateEvery: Int): Vector[WeatherRecord] = {
    require(duplicateEvery >= 0, "duplicate-every must be nonnegative; 0 disables injected duplicates")
    if (duplicateEvery == 0) records
    else {
      val random = new Random(42)
      records.grouped(duplicateEvery).flatMap { batch =>
        if (batch.size == duplicateEvery) batch :+ batch(random.nextInt(batch.size)) else batch
      }.toVector
    }
  }

  def selected(config: WeatherConfig, defaultLimit: Int = 0): Vector[WeatherRecord] =
    WeatherContract.load(config.dataset, config.int("limit", defaultLimit), config.int("start-index", 0),
      config.options.get("resume-from").map(Instant.parse))

  def publish(records: Vector[WeatherRecord], config: WeatherConfig): Map[String, Any] = {
    val rate = config.double("rate-per-minute", 300)
    require(java.lang.Double.isFinite(rate) && rate >= 0, "rate-per-minute must be finite and nonnegative")
    val planned = messages(records, config.int("duplicate-every", 20))
    val started = System.nanoTime()
    val runTimeout = config.options.get("timeout-seconds").map(_.toLong).getOrElse(
      if (rate > 0) math.max(180L, math.ceil(planned.size * 60.0 / rate).toLong + 60L) else 180L)
    val deadline = started + TimeUnit.SECONDS.toNanos(runTimeout)
    var delivered = 0
    var attempted = 0
    var failure: Option[String] = None
    var producer: Producer[String, String] = null
    try {
      producer = client(config)
      var nextSend = System.nanoTime()
      val iterator = planned.iterator
      while (iterator.hasNext && failure.isEmpty) {
        val record = iterator.next()
        if (rate > 0) {
          val now = System.nanoTime()
          if (nextSend > now) TimeUnit.NANOSECONDS.sleep(math.min(nextSend - now, math.max(0L, deadline - now)))
        }
        if (System.nanoTime() >= deadline) throw new TimeoutException("Producer run timeout")
        attempted += 1
        try {
          val message = new ProducerRecord[String, String](config.topic, record.cityId, record.raw)
          config.runId.foreach(id => message.headers().add(new RecordHeader(WeatherContract.runHeader, id.getBytes("UTF-8"))))
          val confirmation = producer.send(message)
          if (rate > 0) nextSend = System.nanoTime() + (60e9 / rate).toLong
          confirmation.get(35, TimeUnit.SECONDS)
          delivered += 1
        } catch {
          case interrupted: InterruptedException => Thread.currentThread().interrupt(); failure = Some("Interrupted before acknowledgment")
          case error: Exception => failure = Some(error.getClass.getSimpleName + ": " + error.getMessage)
        }
      }
      producer.flush()
    } catch {
      case interrupted: InterruptedException => Thread.currentThread().interrupt(); failure = Some("Producer interrupted")
      case error: Exception => failure = Some(error.getClass.getSimpleName + ": " + error.getMessage)
    } finally {
      if (producer != null) {
        try producer.close(java.time.Duration.ofSeconds(5))
        catch { case error: Exception => failure = failure.orElse(Some(error.toString)) }
      }
    }
    val result = Map[String, Any]("selected" -> records.size, "planned_messages" -> planned.size,
      "intentional_duplicates" -> (planned.size-records.size), "attempted" -> attempted, "delivered" -> delivered,
      "unconfirmed" -> (attempted-delivered), "not_sent" -> (planned.size-attempted), "error" -> failure,
      "run_id" -> config.runId, "topic" -> config.topic, "rate_per_minute" -> rate,
      "elapsed_seconds" -> ((System.nanoTime()-started)/1e9), "ok" -> (failure.isEmpty && delivered==planned.size))
    WeatherJson.write(config.reportPath(".local/weather/producer.json"), result)
    result
  }

  def main(args: Array[String]): Unit = {
    val config = WeatherConfig.fromArgs(args)
    val records = selected(config)
    if (config.flag("dry-run")) println(WeatherJson.json(Map("validated" -> records.size, "file" -> config.dataset)))
    else {
      val result = publish(records, config)
      println(WeatherJson.json(result))
      require(result("ok") == true, "Producer incomplete; inspect its delivery report")
    }
  }
}
