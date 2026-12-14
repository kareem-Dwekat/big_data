import munit.FunSuite
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import java.nio.file.Paths
import java.util.concurrent.atomic.AtomicBoolean
import weathersense._

class WeatherAnalyticsSuite extends FunSuite {
  private var spark: SparkSession = _
  override def beforeAll(): Unit = {
    spark=WeatherSpark.session(WeatherConfig(options=Map("spark-ui" -> "false")),"WeatherSense Scala Unit Tests")
  }
  override def afterAll(): Unit = if(spark!=null)spark.stop()
  private def input = {
    val session=spark
    import session.implicits._
    val rows=WeatherContract.load(Paths.get("data/weather_history.jsonl"),400).map(_.raw)
    spark.read.schema(WeatherContract.schema).json(rows.toDS()).withColumn("event_time",to_timestamp(col("timestamp")))
  }
  test("latest readings are deterministic and each city appears once") {
    val frame=WeatherBatch.analyze(input).latest
    assertEquals(frame.count(),20L)
    assertEquals(frame.select("city_id").distinct().count(),20L)
    assert(frame.filter(hour(col("event_time")) =!= 19).count()==0)
  }
  test("alert thresholds include freezing zero and extreme heat forty") {
    val frame=input.withColumn("temperature",when(col("city_id")==="NYC",lit(40.0))
      .when(col("city_id")==="LAX",lit(0.0)).otherwise(lit(20.0)))
    val alerts=WeatherBatch.analyze(frame).latest
    assertEquals(alerts.filter(col("city_id")==="NYC").select("alert_type").first().getString(0),"Extreme Heat")
    assertEquals(alerts.filter(col("city_id")==="LAX").select("alert_type").first().getString(0),"Freezing Temperature")
    assertEquals(alerts.filter(col("alert_type")==="Normal").count(),18L)
  }
  test("dashboard overview contains both rankings and current alerts") {
    val frame=WeatherBatch.analyze(input).overview
    assertEquals(frame.count(),1L)
    val row=frame.select(size(col("hottest_cities")),size(col("coldest_cities")),col("monitored_cities")).first()
    assertEquals(row.getInt(0),10);assertEquals(row.getInt(1),10);assertEquals(row.getLong(2),20L)
  }
  test("future labels join the same city at the correct horizon") {
    val frame=WeatherPrediction.labeled(input)
    assertEquals(frame.select("horizon_hours").distinct().count(),3L)
    assertEquals(frame.filter(unix_timestamp(col("forecast_time"))-unix_timestamp(col("event_time")) =!= col("horizon_hours")*3600).count(),0L)
  }
  test("chronological split separates training targets from test features") {
    val weather=input
    val dataset=WeatherPrediction.labeled(weather)
    val (training,testing,cutoff)=WeatherPrediction.chronologicalSplit(dataset,weather)
    assert(training.count()>0 && testing.count()>0)
    assert(training.agg(max("forecast_time")).first().getTimestamp(0).before(cutoff))
    assert(!testing.agg(min("event_time")).first().getTimestamp(0).before(cutoff))
    assertEquals(training.select("city_id","event_time","horizon_hours").intersect(testing.select("city_id","event_time","horizon_hours")).count(),0L)
    assert(!WeatherPrediction.featureColumns.contains("label"))
  }
  test("refresh honors a stop request without opening MongoDB or training") {
    val result=WeatherLiveRefresh.run(spark,WeatherConfig(options=Map("forecast-refresh-seconds" -> "0")),new AtomicBoolean(true))
    assertEquals(result("cycles"),0)
    assertEquals(result("model_trained"),false)
  }
  test("refresh rejects invalid intervals") {
    intercept[IllegalArgumentException] {
      WeatherLiveRefresh.run(spark,WeatherConfig(options=Map("refresh-seconds" -> "0")),new AtomicBoolean(true))
    }
  }
  test("diagnostic error arrays are readable across the Spark Row boundary") {
    val session=spark
    import session.implicits._
    val record=WeatherContract.load(Paths.get("data/weather_history.jsonl"),1).head
    val raw=Seq((record.cityId,record.raw,"weather.unit",0,0L,java.sql.Timestamp.from(record.timestamp)),
      (record.cityId,"not-json","weather.unit",0,1L,java.sql.Timestamp.from(record.timestamp)))
      .toDF("key","value","topic","partition","offset","timestamp")
    val rows=WeatherContract.attach(raw).orderBy("kafka_offset").collect()
    assertEquals(rows.head.getAs[scala.collection.Seq[String]]("validation_errors").size,0)
    assert(rows.last.getAs[scala.collection.Seq[String]]("validation_errors").nonEmpty)
  }
}
