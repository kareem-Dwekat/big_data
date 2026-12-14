
import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.regression.GBTRegressor

import java.sql.Timestamp

object WeatherPrediction {

  def main(args: Array[String]): Unit = {

    // 1. Spark Session

    val spark = SparkSession.builder()
      .appName("WeatherSense Temperature Prediction")
      .master("local[4]")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    val mongoUri = "mongodb://localhost:27018"
    val database = "weathersense"

    try {

      // 2. Read historical weather data

      val weather = spark.read
        .format("mongodb")
        .option("connection.uri", mongoUri)
        .option("database", database)
        .option("collection", "weather_readings")
        .load()
        .select(
          col("city_id"),
          col("city"),
          col("state"),
          col("event_time").cast("timestamp"),
          col("latitude").cast("double"),
          col("longitude").cast("double"),
          col("temperature").cast("double"),
          col("humidity").cast("double"),
          col("pressure").cast("double"),
          col("wind_speed").cast("double"),
          col("precipitation").cast("double")
        )
        .na.drop()
        .dropDuplicates("city_id", "event_time")
        .cache()

      val totalRecords = weather.count()

      require(
        totalRecords > 100,
        "Not enough weather data for training"
      )

      println(s"Historical records: $totalRecords")

      // 3. Forecast horizons

      val horizons = Seq(1, 2, 3)
        .toDF("horizon_hours")

      def addForecastTime(df: DataFrame): DataFrame = {

        df.crossJoin(horizons)
          .withColumn(
            "forecast_time",
            timestamp_seconds(
              unix_timestamp(col("event_time")) +
                col("horizon_hours") * 3600
            )
          )
      }

      // 4. Create supervised learning dataset

      val actualTemperatures = weather.select(
        col("city_id"),
        col("event_time").as("forecast_time"),
        col("temperature").as("label")
      )

      val labeledData = addForecastTime(weather)
        .join(
          actualTemperatures,
          Seq("city_id", "forecast_time"),
          "inner"
        )

      // 5. Feature Engineering

      def addFeatures(df: DataFrame): DataFrame = {

        df.withColumn(
            "hour_sin",
            sin(
              hour(col("forecast_time")) *
                lit(2.0 * math.Pi / 24.0)
            )
          )
          .withColumn(
            "hour_cos",
            cos(
              hour(col("forecast_time")) *
                lit(2.0 * math.Pi / 24.0)
            )
          )
          .withColumn(
            "day_of_year",
            dayofyear(col("forecast_time"))
          )
      }

      val featureColumns = Array(
        "temperature",
        "humidity",
        "pressure",
        "wind_speed",
        "precipitation",
        "latitude",
        "longitude",
        "hour_sin",
        "hour_cos",
        "day_of_year",
        "horizon_hours"
      )

      val assembler = new VectorAssembler()
        .setInputCols(featureColumns)
        .setOutputCol("features")

      val dataset = assembler
        .transform(addFeatures(labeledData))
        .cache()

      // 6. Chronological Train/Test Split

      val bounds = weather.agg(
        min("event_time").as("min_time"),
        max("event_time").as("max_time")
      ).first()

      val minTime = bounds
        .getAs[Timestamp]("min_time")
        .getTime

      val maxTime = bounds
        .getAs[Timestamp]("max_time")
        .getTime

      val cutoff = new Timestamp(
        minTime + ((maxTime - minTime) * 0.8).toLong
      )

      val trainingData = dataset
        .filter(col("forecast_time") < lit(cutoff))
        .cache()

      val testingData = dataset
        .filter(col("event_time") >= lit(cutoff))
        .cache()

      val trainingCount = trainingData.count()
      val testingCount = testingData.count()

      require(
        trainingCount > 0 && testingCount > 0,
        "Training or testing dataset is empty"
      )

      println()
      println("===== DATASET =====")
      println(s"Training examples: $trainingCount")
      println(s"Testing examples: $testingCount")
      println(s"Temporal cutoff: $cutoff")

      // 7. Train Gradient Boosted Trees

      val gbt = new GBTRegressor()
        .setLabelCol("label")
        .setFeaturesCol("features")
        .setPredictionCol("prediction")
        .setMaxIter(30)
        .setMaxDepth(5)
        .setStepSize(0.1)
        .setSeed(42L)

      println()
      println("Training GBT model...")

      val startTime = System.nanoTime()

      val model = gbt.fit(trainingData)

      val trainingTime =
        (System.nanoTime() - startTime) / 1e9

      println(f"Training time: $trainingTime%.2f seconds")

      // 8. Evaluate model

      val evaluated = model
        .transform(testingData)
        .cache()

      val metrics = evaluated
        .groupBy("horizon_hours")
        .agg(
          count("*").as("test_samples"),

          round(
            avg(
              abs(col("prediction") - col("label"))
            ),
            4
          ).as("mae"),

          round(
            sqrt(
              avg(
                pow(
                  col("prediction") - col("label"),
                  2.0
                )
              )
            ),
            4
          ).as("rmse"),

          round(
            avg(
              abs(col("temperature") - col("label"))
            ),
            4
          ).as("baseline_mae"),

          round(
            sqrt(
              avg(
                pow(
                  col("temperature") - col("label"),
                  2.0
                )
              )
            ),
            4
          ).as("baseline_rmse")
        )
        .withColumn(
          "_id",
          concat(
            lit("GBT_"),
            col("horizon_hours").cast("string")
          )
        )
        .withColumn(
          "model_name",
          lit("Gradient Boosted Trees")
        )
        .withColumn(
          "training_examples",
          lit(trainingCount)
        )
        .withColumn(
          "training_time_seconds",
          lit(trainingTime)
        )
        .withColumn(
          "updated_at",
          current_timestamp()
        )

      println()
      println("===== MODEL EVALUATION =====")

      metrics.orderBy("horizon_hours").show(false)

      // 9. Save trained model

      model.write
        .overwrite()
        .save("models/weather_gbt")

      println("Model saved successfully!")

      // 10. Get latest weather for each city

      val cityWindow = Window
        .partitionBy("city_id")
        .orderBy(col("event_time").desc)

      val latestWeather = weather
        .withColumn(
          "rn",
          row_number().over(cityWindow)
        )
        .filter(col("rn") === 1)
        .drop("rn")

      // 11. Predict next 1, 2 and 3 hours

      val forecastFeatures = assembler.transform(
        addFeatures(
          addForecastTime(latestWeather)
        )
      )

      val forecasts = model
        .transform(forecastFeatures)
        .select(
          col("city_id"),
          col("city"),
          col("state"),
          col("event_time").as("base_time"),
          col("forecast_time"),
          col("horizon_hours"),

          col("temperature")
            .as("current_temperature"),

          round(col("prediction"), 2)
            .as("predicted_temperature")
        )
        .withColumn(
          "_id",
          concat_ws(
            "_",
            col("city_id"),
            col("horizon_hours")
          )
        )
        .withColumn(
          "temperature_change",
          round(
            col("predicted_temperature") -
              col("current_temperature"),
            2
          )
        )
        .withColumn(
          "model_name",
          lit("Gradient Boosted Trees")
        )
        .withColumn(
          "source",
          lit("simulation")
        )
        .withColumn(
          "generated_at",
          current_timestamp()
        )

      println()
      println("===== TEMPERATURE FORECASTS =====")

      forecasts
        .orderBy("city", "horizon_hours")
        .show(60, false)

      // 12. Save results to MongoDB

      def saveToMongo(
                       df: DataFrame,
                       collection: String
                     ): Unit = {

        df.write
          .format("mongodb")
          .mode("append")
          .option("connection.uri", mongoUri)
          .option("database", database)
          .option("collection", collection)
          .option("operationType", "replace")
          .option("idFieldList", "_id")
          .option("upsertDocument", "true")
          .save()

        println(s"Saved to MongoDB: $collection")
      }

      saveToMongo(
        forecasts,
        "weather_forecasts"
      )

      saveToMongo(
        metrics,
        "weather_model_metrics"
      )

      println()
      println("====================================")
      println("WeatherSense Prediction Completed!")
      println(s"Generated forecasts: ${forecasts.count()}")
      println("====================================")

      evaluated.unpersist()
      trainingData.unpersist()
      testingData.unpersist()
      dataset.unpersist()
      weather.unpersist()

    } finally {

      spark.stop()
    }
  }
}
