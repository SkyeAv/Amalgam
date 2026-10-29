package biolinkamalgam.model

import biolinkamalgam.config.StrictYaml

import java.security.MessageDigest
import scala.jdk.CollectionConverters._

/** Pinned LinkML class and predicate hierarchy. LinkML names are normalized only at the CURIE boundary. */
object BiolinkModel {
  case class Node(id: String, kind: String, parents: Seq[String], modelVersion: String)
  case class Entry(id: String, parents: Seq[String])

  case class Model(version: String, categories: Map[String, Entry], predicates: Map[String, Entry]) {
    def requireCategory(id: String): Unit = require(categories.contains(id), s"unknown Biolink category: $id")
    def requirePredicate(id: String): Unit = require(isPredicate(id), s"not a Biolink association predicate: $id")
    def isPredicate(id: String): Boolean = predicates.contains(id)
    def schemaNodes: Seq[Node] = (categories.values.map(e => Node(e.id, "category", e.parents, version)) ++
      predicates.values.map(e => Node(e.id, "predicate", e.parents, version))).toSeq.sortBy(n => (n.kind, n.id))
  }

  def loadPinned(configPath: os.Path): Model = {
    val fields = StrictYaml.map(
      StrictYaml.parse(os.read(configPath)),
      Set("schema_version", "path", "version", "sha256"),
      "model config"
    )
    require(StrictYaml.integer(fields, "schema_version", "model config") == 1, "unsupported model schema_version")
    val path = StrictYaml.relativePath(StrictYaml.string(fields, "path", "model config"), "model.path")
    val expected = StrictYaml.string(fields, "sha256", "model config")
    require(expected.matches("[a-f0-9]{64}"), "model.sha256 must be a SHA-256 digest")
    val bytes = os.read.bytes(configPath / os.up / os.RelPath(path))
    val actual = MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"$b%02x").mkString
    require(actual == expected, "pinned Biolink model checksum mismatch")
    val model = parse(new String(bytes, java.nio.charset.StandardCharsets.UTF_8))
    require(
      model.version == StrictYaml.string(fields, "version", "model config"),
      "model version does not match its pin"
    )
    model
  }

  def parse(text: String): Model = {
    val root = mapping(StrictYaml.parse(text), "Biolink model")
    val version = root.get("version") match {
      case Some(value: String) => value
      case _                   => throw new IllegalArgumentException("Biolink model version must be a string")
    }
    def entries(key: String, predicate: Boolean): Map[String, Entry] = {
      val definitions =
        mapping(root.getOrElse(key, throw new IllegalArgumentException(s"Biolink model has no $key")), s"Biolink $key")
      val raw = definitions.map { case (name, body) =>
        val id = name match {
          case value: String => curie(value, predicate)
          case _             => throw new IllegalArgumentException(s"Biolink $key names must be strings")
        }
        val fields = mapping(body, s"Biolink definition $name")
        val parent = fields.get("is_a") match {
          case None                => Seq.empty
          case Some(value: String) => Seq(curie(value, predicate))
          case _                   => throw new IllegalArgumentException(s"Biolink is_a for $name must be a string")
        }
        id -> Entry(id, parent)
      }.toMap
      raw.values.foreach(entry =>
        entry.parents.foreach(parent => require(raw.contains(parent), s"unknown Biolink parent: $parent"))
      )
      raw
    }
    val categories = entries("classes", predicate = false)
    val slots = entries("slots", predicate = true)
    def descendants(id: String, seen: Set[String] = Set.empty): Set[String] = {
      require(!seen.contains(id), s"Biolink predicate inheritance cycle at $id")
      slots.get(id) match {
        case None        => Set.empty
        case Some(entry) => entry.parents.flatMap(parent => descendants(parent, seen + id)).toSet + id
      }
    }
    val predicates = slots.filter { case (id, _) => descendants(id).contains("biolink:related_to") }
    require(categories.nonEmpty && predicates.nonEmpty, "Biolink model has no categories or predicates")
    Model(version, categories, predicates)
  }

  private def mapping(value: Any, context: String): Map[String, Any] = value match {
    case map: java.util.Map[_, _] =>
      map.asScala.map { case (key, field) =>
        require(key.isInstanceOf[String], s"$context field names must be strings")
        key.asInstanceOf[String] -> field
      }.toMap
    case _ => throw new IllegalArgumentException(s"$context must be a mapping")
  }

  private def curie(name: String, predicate: Boolean): String = {
    val value = name.trim
    require(value.nonEmpty, "empty Biolink name")
    if (predicate)
      "biolink:" + value.toLowerCase(java.util.Locale.ROOT).replaceAll("[^a-z0-9]+", "_").replaceAll("^_|_$", "")
    else "biolink:" + value.split("[\\s_-]+").map(part => part.head.toUpper + part.tail).mkString
  }
}
