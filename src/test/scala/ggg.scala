import org.apache.spark.{SparkConf, SparkContext}
object ggg {
  def main(args: Array[String]): Unit = {

    val conf = new SparkConf()

      .setAppName("Spark Test")

      .setMaster("local[*]")

    val sc = new SparkContext(conf)



      sc.stop()
  }
}