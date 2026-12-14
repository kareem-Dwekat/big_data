import java.nio.file.{Files,Path,Paths}
import java.security.MessageDigest
import java.util.UUID
import org.apache.kafka.clients.producer.ProducerRecord
import com.mongodb.client.model.Filters
import org.apache.spark.sql.functions._
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import weathersense._

/** Actual local integration check. Its topic, database, models and checkpoints are isolated by a unique ID. */
object WeatherIntegrationCheck {
  private def modelFingerprint(path: Path): Map[String,String] = {
    val paths=Files.walk(path)
    try paths.iterator().asScala.filter(Files.isRegularFile(_)).map { file =>
      val digest=MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)).map(b=>f"$b%02x").mkString
      path.relativize(file).toString -> digest
    }.toMap finally paths.close()
  }
  def main(args: Array[String]): Unit = {
    val initial=WeatherConfig.fromArgs(args)
    val id=UUID.randomUUID().toString.replace("-","")
    val directory=Paths.get(".local/weather-tests",id)
    Files.createDirectories(directory)
    val steps=mutable.LinkedHashMap.empty[String,Any]
    val config=initial.copy(topic="weather.raw.it."+id,database="weathersense_it_"+id,
      checkpointRoot=directory.resolve("checkpoints"),modelPath=directory.resolve("model"),
      options=initial.options ++ Map("spark-ui" -> "false","once" -> "true","timeout-seconds" -> "240"))
    def stepConfig(name: String, values: (String,String)*): WeatherConfig =
      config.copy(options=config.options ++ values.toMap + ("report" -> directory.resolve(name+".json").toString))
    def record(name: String, value: Any): Unit = {
      steps(name)=value
      WeatherJson.write(directory.resolve("results.json"),Map("run_id" -> id,"database" -> config.database,"steps" -> steps.toMap,"complete" -> false))
      println("WEATHER_CHECK_PASSED " + name)
    }
    WeatherKafka.ensureTopic(initial)
    WeatherMongo.ping(initial)
    record("default_service_connectivity",Map("topic" -> initial.topic,"mongodb" -> "ok"))
    val spark=WeatherSpark.session(config,"WeatherSense Isolated Integration Checks")
    try {
      val small=WeatherVerify.run(stepConfig("small-kafka","limit" -> "20","rate-per-minute" -> "300","run-id" -> id))
      assert(small("ok")==true && small("received")==21 && small("duplicates")==1)
      record("small_keyed_delivery_with_duplicate",small)
      val diagnostic=weathersense.WeatherKafkaSmokeTest.run(spark,stepConfig("small-spark",
        "run-id" -> id,"expected-count" -> "21"))
      assert(diagnostic("ok")==true && diagnostic("duplicates")==1)
      record("producer_to_spark",diagnostic)

      val bad=config.copy(topic=config.topic+".invalid")
      WeatherKafka.ensureTopic(bad)
      val client=KafkaProducer.client(bad)
      try {
        val row=WeatherContract.load(config.dataset,1).head
        client.send(new ProducerRecord[String,String](bad.topic,"wrong-city",row.raw)).get()
        client.send(new ProducerRecord[String,String](bad.topic,"NYC","not-json")).get()
      } finally client.close()
      val malformed=weathersense.WeatherKafkaSmokeTest.run(spark,bad.copy(options=bad.options ++ Map(
        "expected-count" -> "2","report" -> directory.resolve("invalid-spark.json").toString)))
      assert(malformed("invalid")==2L && malformed("key_errors")==1L && malformed("duplicates")==0L && malformed("ok")==false)
      record("malformed_and_wrong_key_detected",malformed)

      val historyConfig=config.copy(topic=config.topic+".history")
      val source=WeatherContract.load(config.dataset,2000)
      WeatherKafka.ensureTopic(historyConfig)
      val delivery=KafkaProducer.publish(source,historyConfig.copy(options=historyConfig.options ++ Map(
        "rate-per-minute" -> "0","duplicate-every" -> "20","report" -> directory.resolve("history-producer.json").toString)))
      assert(delivery("ok")==true && delivery("delivered")==2100)
      record("historical_delivery",delivery)
      val stream=WeatherStreaming.run(spark,historyConfig.copy(options=historyConfig.options + ("report" -> directory.resolve("stream.json").toString)))
      assert(stream("ok")==true)
      assert(WeatherMongo.count(config,"weather_readings")==2000L)
      assert(WeatherMongo.count(config,"weather_aggregations")>0)
      WeatherMongo.withClient(config) { mongo =>
        val windows=mongo.getDatabase(config.database).getCollection("weather_aggregations")
        assert(windows.countDocuments(Filters.ne("total_readings",3L))==0L,"Closed three-hour windows must contain exactly three unique hourly readings")
      }
      record("stateful_stream_and_duplicate_handling",stream)
      val before=WeatherMongo.count(config,"weather_readings")
      val replay=WeatherStreaming.run(spark,historyConfig.copy(checkpointRoot=directory.resolve("replay-checkpoints"),
        options=historyConfig.options + ("report" -> directory.resolve("replayed-stream.json").toString)))
      assert(WeatherMongo.count(config,"weather_readings")==before && replay("inserted")==0L)
      record("idempotent_stream_replay",replay)

      val batch1=WeatherBatch.run(spark,stepConfig("batch-first"))
      val batch2=WeatherBatch.run(spark,stepConfig("batch-repeat"))
      assert(batch1("cities")==20L && batch2("latest_documents")==20L && batch2("overview_documents")==1L)
      record("batch_repeated_without_duplicate_dashboard_records",batch2)
      val training=WeatherPrediction.train(spark,stepConfig("training"))
      assert(training("ok")==true && training("forecasts")==60L && training("leakage_check")==true)
      assert(WeatherMongo.count(config,"weather_model_metrics")==3L)
      val modelBefore=modelFingerprint(config.modelPath)
      val inference=WeatherPrediction.infer(spark,config,WeatherPrediction.loadModel(config))
      assert(inference("forecast_documents")==60L && modelBefore==modelFingerprint(config.modelPath))
      record("prediction_train_evaluate_save_and_reuse",training)
      val latestOnly=config.copy(database=config.database+"_latest")
      val recent=WeatherMongo.readings(spark,config).orderBy(col("event_time").desc,col("city_id")).limit(20)
      WeatherMongo.save(recent,latestOnly,"weather_readings")
      val smallInference=WeatherPrediction.infer(spark,latestOnly,WeatherPrediction.loadModel(config))
      assert(smallInference("forecasts")==60L && WeatherMongo.count(latestOnly,"weather_readings")==20L)
      record("saved_model_inference_requires_only_current_readings",smallInference)
      val refresh=WeatherLiveRefresh.run(spark,stepConfig("refresh",
        "max-cycles" -> "2","refresh-seconds" -> "1","forecast-refresh-seconds" -> "1"))
      assert(refresh("ok")==true && refresh("cycles")==2 && refresh("forecast_runs")==2 && refresh("model_trained")==false)
      assert(modelBefore==modelFingerprint(config.modelPath),"Refresh must not retrain or overwrite the model")
      assert(WeatherMongo.count(config,"latest_weather")==20L && WeatherMongo.count(config,"weather_overview")==1L &&
        WeatherMongo.count(config,"weather_forecasts")==60L)
      record("periodic_refresh_reuses_saved_model",refresh)

      val empty=config.copy(database=config.database+"_empty")
      var insufficient=false
      try WeatherPrediction.train(spark,empty) catch {case error:IllegalArgumentException => insufficient=error.getMessage.contains("Insufficient")}
      assert(insufficient,"Missing history must fail clearly")
      var missingModel=false
      try WeatherPrediction.loadModel(config.copy(modelPath=directory.resolve("absent-model")))
      catch {case _:IllegalArgumentException => missingModel=true}
      assert(missingModel)
      record("missing_history_and_missing_model",Map("insufficient_history_rejected" -> insufficient,"missing_model_rejected" -> missingModel))
      val failed=KafkaProducer.publish(source.take(2),config.copy(bootstrapServers="127.0.0.1:1",
        options=config.options ++ Map("rate-per-minute" -> "0","report" -> directory.resolve("unavailable-broker.json").toString)))
      assert(failed("ok")==false && failed("delivered")==0)
      record("unavailable_broker_accounting",failed)
      val result=Map("run_id" -> id,"database" -> config.database,"directory" -> directory,
        "steps" -> steps.toMap,"complete" -> true,"ok" -> true)
      WeatherJson.write(directory.resolve("results.json"),result)
      WeatherJson.write(initial.reportPath(".local/weather/integration-latest.json"),result)
      println("WEATHER_INTEGRATION_RESULT " + WeatherJson.json(Map("run_id" -> id,"database" -> config.database,"passed" -> steps.size,"ok" -> true)))
    } catch {
      case error:Throwable =>
        WeatherJson.write(directory.resolve("results.json"),Map("run_id" -> id,"database" -> config.database,"steps" -> steps.toMap,"complete" -> false,"ok" -> false,"error" -> error.toString))
        throw error
    } finally spark.stop()
  }
}
