package weathersense

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.client.{MongoClient, MongoClients}
import org.apache.kafka.clients.admin.{AdminClient, NewTopic}
import org.bson.Document
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import java.util.Properties
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._

object WeatherMongo {
  def client(config: WeatherConfig): MongoClient = MongoClients.create(MongoClientSettings.builder()
    .applyConnectionString(new ConnectionString(config.mongoUri))
    .applyToClusterSettings(builder => builder.serverSelectionTimeout(5, TimeUnit.SECONDS))
    .build())
  def withClient[A](config: WeatherConfig)(body: MongoClient => A): A = {
    val connection = client(config)
    try body(connection) finally connection.close()
  }
  def ping(config: WeatherConfig): Unit = withClient(config)(_.getDatabase(config.database).runCommand(new Document("ping", 1)))
  def count(config: WeatherConfig, collection: String): Long =
    withClient(config)(_.getDatabase(config.database).getCollection(collection).countDocuments())
  def readings(spark: SparkSession, config: WeatherConfig): DataFrame = spark.read
    .format("mongodb").schema(WeatherContract.storedSchema)
    .option("connection.uri", config.mongoUri).option("database", config.database)
    .option("collection", "weather_readings").load()
  def save(frame: DataFrame, config: WeatherConfig, collection: String): Unit =
    frame.write.format("mongodb").mode("append")
      .option("connection.uri", config.mongoUri).option("database", config.database)
      .option("collection", collection).option("operationType", "replace")
      .option("idFieldList", "_id").option("upsertDocument", "true").save()
}

object WeatherKafka {
  def ensureTopic(config: WeatherConfig): Unit = {
    val props = new Properties()
    props.put("bootstrap.servers", config.bootstrapServers)
    props.put("request.timeout.ms", "10000")
    props.put("default.api.timeout.ms", "15000")
    val admin = AdminClient.create(props)
    try {
      if (!admin.listTopics().names().get(15, TimeUnit.SECONDS).contains(config.topic))
        admin.createTopics(List(new NewTopic(config.topic, 3, 1.toShort)).asJava).all().get(15, TimeUnit.SECONDS)
      val topic = admin.describeTopics(List(config.topic).asJava).allTopicNames().get(15, TimeUnit.SECONDS).get(config.topic)
      require(topic.partitions().size() > 0, "Kafka topic has no partitions")
    } finally admin.close()
  }
}

object WeatherSpark {
  def session(config: WeatherConfig, application: String): SparkSession = {
    val spark = SparkSession.builder().appName(application)
      .master(config.value("master", sys.env.getOrElse("SPARK_MASTER", "local[2]")))
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.ui.enabled", config.value("spark-ui", "true")).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark
  }
  def stream(spark: SparkSession, config: WeatherConfig): DataFrame = {
    val raw = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", config.bootstrapServers).option("subscribe", config.topic)
      .option("startingOffsets", "earliest").option("includeHeaders", "true")
      .option("failOnDataLoss", "true").option("maxOffsetsPerTrigger", config.int("max-offsets", 1000)).load()
    val selected = config.runId.map { id =>
      raw.filter(exists(col("headers"), header =>
        header.getField("key") === lit(WeatherContract.runHeader) && header.getField("value").cast("string") === lit(id)))
    }.getOrElse(raw)
    WeatherContract.attach(selected)
  }
}
