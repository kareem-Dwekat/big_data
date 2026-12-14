
import scala.util.control.NonFatal
import java.time.Instant

object WeatherLiveRefresh {

  def main(args: Array[String]): Unit = {

    val refreshIntervalMs = 15000L

    println("WeatherSense Live Refresh Started!")
    println(s"Refresh interval: $refreshIntervalMs ms")

    try {

      while (!Thread.currentThread().isInterrupted) {

        println(s"\n[${Instant.now()}] Updating weather dashboard...")

        try {

          WeatherBatch.main(Array.empty[String])

          println("Dashboard data updated successfully!")

        } catch {

          case NonFatal(e) =>
            System.err.println(
              s"Dashboard update failed: ${e.getMessage}"
            )
        }

        Thread.sleep(refreshIntervalMs)
      }

    } catch {

      case _: InterruptedException =>
        Thread.currentThread().interrupt()

    } finally {

      println("WeatherSense Live Refresh Stopped!")
    }
  }
}
