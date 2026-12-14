import java.nio.file.Files
import java.util.concurrent.atomic.AtomicBoolean
import org.apache.spark.sql.SparkSession
import scala.util.control.NonFatal
import weathersense._

object WeatherLiveRefresh {
  def run(spark: SparkSession, config: WeatherConfig, stop: AtomicBoolean = new AtomicBoolean(false)): Map[String,Any] = {
    val interval = config.double("refresh-seconds",15)
    val forecastInterval = config.double("forecast-refresh-seconds",300)
    val maximum = config.int("max-cycles",0)
    require(java.lang.Double.isFinite(interval) && interval>0 && java.lang.Double.isFinite(forecastInterval) &&
      forecastInterval>=0 && maximum>=0, "Refresh intervals must be finite; batch >0, forecast >=0, max-cycles >=0")
    // Load once and infer periodically; refresh never calls model training.
    val model = if (forecastInterval>0 && Files.isDirectory(config.modelPath)) Some(WeatherPrediction.loadModel(config)) else None
    if (forecastInterval>0 && model.isEmpty) System.err.println("Saved model absent: batch refresh will continue; train a model and restart to enable forecasts.")
    var cycles = 0; var batchFailures = 0; var forecastFailures = 0; var forecastRuns = 0
    var nextForecast = 0L
    while (!stop.get() && (maximum==0 || cycles<maximum)) {
      try WeatherBatch.run(spark,config)
      catch { case NonFatal(error) => batchFailures+=1; System.err.println("Batch refresh failed: " + error.getMessage) }
      if (model.nonEmpty && System.nanoTime()>=nextForecast && !stop.get()) {
        try { WeatherPrediction.infer(spark,config,model.get); forecastRuns+=1 }
        catch { case NonFatal(error) => forecastFailures+=1; System.err.println("Forecast refresh failed: " + error.getMessage) }
        nextForecast = System.nanoTime()+(forecastInterval*1e9).toLong
      }
      cycles+=1
      if (!stop.get() && (maximum==0 || cycles<maximum)) {
        val deadline = System.nanoTime()+(interval*1e9).toLong
        try {
          while (!stop.get() && System.nanoTime()<deadline)
            Thread.sleep(math.max(1L, math.min(100L,(deadline-System.nanoTime())/1000000L)))
        } catch { case _: InterruptedException => stop.set(true); Thread.currentThread().interrupt() }
      }
    }
    val result = Map[String,Any]("cycles" -> cycles,"batch_failures" -> batchFailures,
      "forecast_failures" -> forecastFailures, "forecast_runs" -> forecastRuns, "model_trained" -> false,
      "forecast_status" -> (if (forecastInterval==0) "disabled" else if(model.isEmpty) "model_missing" else "saved_model"),
      "ok" -> (batchFailures==0 && forecastFailures==0))
    WeatherJson.write(config.reportPath(".local/weather/refresh.json"),result)
    println("WEATHER_REFRESH_RESULT " + WeatherJson.json(result)); result
  }
  def main(args: Array[String]): Unit = {
    val config = WeatherConfig.fromArgs(args)
    val spark = WeatherSpark.session(config,"WeatherSense Live Refresh")
    val stop = new AtomicBoolean(false)
    val worker = Thread.currentThread()
    val hook = new Thread(() => { stop.set(true); spark.sparkContext.cancelAllJobs(); worker.interrupt() }, "weather-refresh-shutdown")
    Runtime.getRuntime.addShutdownHook(hook)
    try require(run(spark,config,stop)("ok")==true,"Some refresh cycles failed; inspect the report")
    finally {
      try Runtime.getRuntime.removeShutdownHook(hook) catch { case _: IllegalStateException => () }
      spark.stop()
    }
  }
}
