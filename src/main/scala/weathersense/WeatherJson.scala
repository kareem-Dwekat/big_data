package weathersense

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters._

object WeatherJson {
  val mapper = new ObjectMapper()
  private def toJava(value: Any): AnyRef = value match {
    case null => null
    case map: collection.Map[_, _] =>
      val result = new java.util.LinkedHashMap[String, AnyRef]()
      map.foreach { case (key, item) => result.put(key.toString, toJava(item)) }; result
    case items: Iterable[_] => items.map(toJava).toList.asJava
    case items: Array[_] => items.map(toJava).toList.asJava
    case path: Path => path.toString
    case Some(item) => toJava(item)
    case None => null
    case other => other.asInstanceOf[AnyRef]
  }
  def json(value: Any): String = mapper.writeValueAsString(toJava(value))
  def write(path: Path, value: Any): Unit = {
    Option(path.toAbsolutePath.getParent).foreach(Files.createDirectories(_))
    Files.writeString(path, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(toJava(value)), StandardCharsets.UTF_8)
  }
  def canonical(raw: String): String = {
    val node = mapper.readTree(raw)
    val sorted = new java.util.TreeMap[String, JsonNode]()
    node.fields().asScala.foreach(entry => sorted.put(entry.getKey, entry.getValue))
    mapper.writeValueAsString(sorted)
  }
}
