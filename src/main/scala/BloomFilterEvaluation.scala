
import org.apache.spark.util.sketch.BloomFilter
import org.apache.spark.util.SizeEstimator

import scala.collection.mutable
import scala.io.Source
import scala.util.Random

object BloomFilterEvaluation {

  def main(args: Array[String]): Unit = {

    // 1. Read weather event IDs

    val pattern =
      "\"event_id\"\\s*:\\s*\"([^\"]+)\"".r

    val source = Source.fromFile(
      "data/weather_history.jsonl",
      "UTF-8"
    )

    val ids = try {
      source.getLines().map { line =>
        pattern.findFirstMatchIn(line).get.group(1)
      }.toVector
    } finally {
      source.close()
    }

    // 2. Inject duplicate records

    val random = new Random(42)

    val events = ids.grouped(20).flatMap { batch =>

      if (batch.size == 20)
        batch :+ batch(random.nextInt(batch.size))
      else
        batch

    }.toVector

    // 3. Exact HashSet

    val exactSet = mutable.HashSet.empty[String]

    val exactResults = new Array[Boolean](events.size)

    val exactStart = System.nanoTime()

    events.indices.foreach { i =>

      val id = events(i)

      exactResults(i) = !exactSet.add(id)
    }

    val exactTime =
      (System.nanoTime() - exactStart) / 1000000.0

    val exactMemory =
      SizeEstimator.estimate(exactSet)

    // 4. Bloom Filter

    val expectedItems = 175200L
    val targetFpp = 0.01

    val bloom = BloomFilter.create(
      expectedItems,
      targetFpp
    )

    val bloomResults = new Array[Boolean](events.size)

    val bloomStart = System.nanoTime()

    events.indices.foreach { i =>

      val id = events(i)

      bloomResults(i) =
        bloom.mightContainString(id)

      bloom.putString(id)
    }

    val bloomTime =
      (System.nanoTime() - bloomStart) / 1000000.0

    val bloomMemory =
      SizeEstimator.estimate(bloom)

    // 5. Compare results

    var truePositives = 0
    var trueNegatives = 0
    var falsePositives = 0
    var falseNegatives = 0

    events.indices.foreach { i =>

      val exact = exactResults(i)
      val approximate = bloomResults(i)

      if (exact && approximate)
        truePositives += 1

      else if (!exact && !approximate)
        trueNegatives += 1

      else if (!exact && approximate)
        falsePositives += 1

      else
        falseNegatives += 1
    }

    val falsePositiveRate =
      falsePositives.toDouble /
        (falsePositives + trueNegatives) * 100

    val memorySaving =
      (1 - bloomMemory.toDouble / exactMemory) * 100

    // 6. Print evaluation

    println("\n===== BLOOM FILTER EVALUATION =====")

    println(s"Total messages: ${events.size}")
    println(s"Unique records: ${exactSet.size}")
    println(s"Actual duplicates: ${exactResults.count(identity)}")

    println("\n===== EXACT HASHSET =====")

    println(f"Execution time: $exactTime%.2f ms")
    println(f"Estimated memory: ${exactMemory / 1024.0}%.2f KB")

    println("\n===== BLOOM FILTER =====")

    println(f"Execution time: $bloomTime%.2f ms")
    println(f"Estimated memory: ${bloomMemory / 1024.0}%.2f KB")
    println(s"Bit array size: ${bloom.bitSize()} bits")

    println("\n===== ACCURACY =====")

    println(s"True positives: $truePositives")
    println(s"True negatives: $trueNegatives")
    println(s"False positives: $falsePositives")
    println(s"False negatives: $falseNegatives")

    println(f"False positive rate: $falsePositiveRate%.4f%%")
    println(f"Memory saving: $memorySaving%.2f%%")
  }
}
