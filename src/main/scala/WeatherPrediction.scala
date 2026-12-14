import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.regression.{GBTRegressor, GBTRegressionModel}
import java.sql.Timestamp
import java.nio.file.Files
import weathersense._

object WeatherPrediction {
  val featureColumns: Array[String] = Array("temperature","humidity","pressure","wind_speed","precipitation",
    "latitude","longitude","hour_sin","hour_cos","day_of_year","horizon_hours")

  def features(frame: DataFrame): DataFrame = frame
    .withColumn("hour_sin", sin(hour(col("forecast_time")) * lit(2.0*math.Pi/24.0)))
    .withColumn("hour_cos", cos(hour(col("forecast_time")) * lit(2.0*math.Pi/24.0)))
    .withColumn("day_of_year", dayofyear(col("forecast_time")))

  def horizons(frame: DataFrame): DataFrame = {
    val spark = frame.sparkSession
    import spark.implicits._
    frame.crossJoin(Seq(1,2,3).toDF("horizon_hours"))
      .withColumn("forecast_time", timestamp_seconds(unix_timestamp(col("event_time")) + col("horizon_hours")*3600))
  }
  def labeled(weather: DataFrame): DataFrame =
    horizons(weather).join(weather.select(col("city_id"),col("event_time").as("forecast_time"),col("temperature").as("label")),
      Seq("city_id","forecast_time"),"inner")

  def chronologicalSplit(dataset: DataFrame, weather: DataFrame): (DataFrame,DataFrame,Timestamp) = {
    val bounds = weather.agg(min("event_time").as("minimum"),max("event_time").as("maximum")).first()
    val start = bounds.getAs[Timestamp]("minimum").getTime
    val end = bounds.getAs[Timestamp]("maximum").getTime
    require(end>start, "Historical data must span multiple observation times")
    val cutoff = new Timestamp(start + ((end-start)*0.8).toLong)
    // No training target reaches the test period; test features also start after the cutoff.
    (dataset.filter(col("forecast_time") < lit(cutoff)), dataset.filter(col("event_time") >= lit(cutoff)), cutoff)
  }
  private def assembler = new VectorAssembler().setInputCols(featureColumns).setOutputCol("features")

  private def history(spark: SparkSession, config: WeatherConfig, minimum: Int): DataFrame = {
    require(minimum>0, "min-history must be positive")
    require(WeatherMongo.count(config,"weather_readings")>=minimum,
      "Insufficient stored history: need at least " + minimum + " valid readings before training/inference")
    val numeric = Seq("latitude","longitude","temperature","humidity","pressure","wind_speed","precipitation")
    val base = WeatherMongo.readings(spark,config).select((Seq(col("city_id"),col("city"),col("state"),
      col("event_time").cast("timestamp")) ++ numeric.map(name => col(name).cast("double").as(name))): _*)
      .na.drop().dropDuplicates("city_id","event_time")
    val finite = numeric.map(name => !isnan(col(name)) && abs(col(name)) < lit(Double.MaxValue)).reduce(_ && _)
    val clean = base.filter(finite && col("temperature").between(-60,60) && col("humidity").between(0,100) &&
      col("wind_speed") >= 0 && length(trim(col("city_id"))) > 0).cache()
    if (clean.count()<minimum) { clean.unpersist(); throw new IllegalArgumentException("Insufficient valid historical weather readings") }
    clean
  }

  def loadModel(config: WeatherConfig): GBTRegressionModel = {
    require(Files.isDirectory(config.modelPath), "Saved model not found; run WeatherPrediction --mode train first")
    val model = GBTRegressionModel.load(config.modelPath.toString)
    require(model.numFeatures==featureColumns.length,"Saved model has incompatible features")
    model
  }

  private def forecasts(weather: DataFrame, model: GBTRegressionModel): DataFrame = {
    val latest = weather.withColumn("rn",row_number().over(Window.partitionBy("city_id").orderBy(col("event_time").desc)))
      .filter(col("rn")===1).drop("rn")
    model.transform(assembler.transform(features(horizons(latest))))
      .select(col("city_id"),col("city"),col("state"),col("event_time").as("base_time"),col("forecast_time"),
        col("horizon_hours"),col("temperature").as("current_temperature"),round(col("prediction"),2).as("predicted_temperature"))
      .withColumn("_id",concat_ws("_",col("city_id"),col("horizon_hours")))
      .withColumn("temperature_change",round(col("predicted_temperature")-col("current_temperature"),2))
      .withColumn("model_name",lit("Gradient Boosted Trees")).withColumn("source",lit("simulation"))
      .withColumn("generated_at",current_timestamp())
  }

  def infer(spark: SparkSession, config: WeatherConfig, model: GBTRegressionModel): Map[String,Any] = {
    val weather = history(spark,config,1)
    try {
      val output = forecasts(weather,model).cache()
      try {
        WeatherMongo.save(output,config,"weather_forecasts")
        val result = Map[String,Any]("mode" -> "infer", "forecasts" -> output.count(),
          "forecast_documents" -> WeatherMongo.count(config,"weather_forecasts"), "trained" -> false,
          "database" -> config.database, "ok" -> true)
        println("WEATHER_FORECAST_RESULT " + WeatherJson.json(result)); result
      } finally output.unpersist()
    } finally weather.unpersist()
  }

  def train(spark: SparkSession, config: WeatherConfig): Map[String,Any] = {
    val weather = history(spark,config,config.int("min-history",100))
    var dataset: DataFrame = null
    var training: DataFrame = null
    var testing: DataFrame = null
    try {
      dataset = assembler.transform(features(labeled(weather))).cache()
      val split = chronologicalSplit(dataset,weather)
      training = split._1.cache(); testing = split._2.cache()
      val trainCount = training.count(); val testCount = testing.count()
      require(trainCount>0 && testCount>0, "Insufficient chronological history for nonempty training and test sets")
      require(training.select("horizon_hours").distinct().count()==3 &&
        testing.select("horizon_hours").distinct().count()==3, "History must provide labels for all three forecast horizons")
      val maxTrainingTarget = training.agg(max("forecast_time")).first().getTimestamp(0)
      val minTestingBase = testing.agg(min("event_time")).first().getTimestamp(0)
      require(maxTrainingTarget.before(split._3) && !minTestingBase.before(split._3), "Chronological leakage check failed")
      val started = System.nanoTime()
      val model = new GBTRegressor().setLabelCol("label").setFeaturesCol("features").setPredictionCol("prediction")
        .setMaxIter(config.int("max-iterations",30)).setMaxDepth(config.int("max-depth",5))
        .setStepSize(0.1).setSeed(42L).fit(training)
      val seconds = (System.nanoTime()-started)/1e9
      val evaluated = model.transform(testing)
      val metrics = evaluated.groupBy("horizon_hours").agg(
        count("*").as("test_samples"), round(avg(abs(col("prediction")-col("label"))),4).as("mae"),
        round(sqrt(avg(pow(col("prediction")-col("label"),2))),4).as("rmse"),
        round(avg(abs(col("temperature")-col("label"))),4).as("baseline_mae"),
        round(sqrt(avg(pow(col("temperature")-col("label"),2))),4).as("baseline_rmse"))
        .withColumn("_id",concat(lit("GBT_"),col("horizon_hours").cast("string")))
        .withColumn("model_name",lit("Gradient Boosted Trees")).withColumn("training_examples",lit(trainCount))
        .withColumn("training_time_seconds",lit(seconds)).withColumn("updated_at",current_timestamp()).cache()
      try {
        require(metrics.count()==3, "Expected evaluation metrics for all three horizons")
        model.write.overwrite().save(config.modelPath.toString)
        WeatherMongo.save(metrics,config,"weather_model_metrics")
        val predicted = infer(spark,config,model)
        metrics.orderBy("horizon_hours").show(false)
        val result = Map[String,Any]("mode" -> "train", "training_examples" -> trainCount, "testing_examples" -> testCount,
          "cutoff" -> split._3.toInstant.toString, "max_training_target" -> maxTrainingTarget.toInstant.toString,
          "min_testing_base" -> minTestingBase.toInstant.toString, "leakage_check" -> true, "training_seconds" -> seconds,
          "metrics" -> metrics.orderBy("horizon_hours").toJSON.collect().map(WeatherJson.mapper.readTree),
          "forecasts" -> predicted("forecasts"), "model_path" -> config.modelPath, "ok" -> true)
        WeatherJson.write(config.reportPath(".local/weather/prediction-train.json"),result)
        println("WEATHER_MODEL_RESULT " + WeatherJson.json(result)); result
      } finally metrics.unpersist()
    } finally {
      Seq(Option(training),Option(testing),Option(dataset),Some(weather)).flatten.foreach(_.unpersist())
    }
  }
  def main(args: Array[String]): Unit = {
    val config = WeatherConfig.fromArgs(args)
    val spark = WeatherSpark.session(config,"WeatherSense Temperature Forecasting")
    try {
      config.value("mode","train") match {
        case "train" => train(spark,config)
        case "infer" =>
          val result = infer(spark,config,loadModel(config))
          WeatherJson.write(config.reportPath(".local/weather/prediction-infer.json"),result)
        case other => throw new IllegalArgumentException("mode must be train or infer, got: " + other)
      }
    } finally spark.stop()
  }
}
