package amalgam.config

import org.yaml.snakeyaml.constructor.SafeConstructor
import org.yaml.snakeyaml.{LoaderOptions, Yaml}

import scala.jdk.CollectionConverters._

/** Small strict YAML boundary: safe tags, no duplicate keys, and no unchecked casts for user configuration. */
object StrictYaml {
  def parse(text: String): Any = {
    val options = new LoaderOptions()
    options.setAllowDuplicateKeys(false)
    new Yaml(new SafeConstructor(options)).load[Any](text)
  }

  def map(value: Any, keys: Set[String], context: String): Map[String, Any] =
    fields(value, keys, Set.empty, context)

  def fields(value: Any, required: Set[String], optional: Set[String], context: String): Map[String, Any] = {
    require(value.isInstanceOf[java.util.Map[_, _]], s"$context must be a mapping")
    val fields = value
      .asInstanceOf[java.util.Map[_, _]]
      .asScala
      .map { case (key, field) =>
        require(key.isInstanceOf[String], s"$context field names must be strings")
        key.asInstanceOf[String] -> field
      }
      .toMap
    require(required.subsetOf(fields.keySet), s"$context is missing required fields")
    require(fields.keySet.subsetOf(required ++ optional), s"$context contains unknown fields")
    fields
  }

  def string(fields: Map[String, Any], key: String, context: String): String = {
    val value = fields(key)
    require(
      value.isInstanceOf[String] && value.asInstanceOf[String].nonEmpty,
      s"$context.$key must be a non-empty string"
    )
    value.asInstanceOf[String]
  }

  def integer(fields: Map[String, Any], key: String, context: String): Int = {
    val value = fields(key)
    require(value.isInstanceOf[java.lang.Integer], s"$context.$key must be an integer")
    value.asInstanceOf[java.lang.Integer].intValue()
  }

  def boolean(fields: Map[String, Any], key: String, context: String): Boolean = {
    val value = fields(key)
    require(value.isInstanceOf[java.lang.Boolean], s"$context.$key must be a boolean")
    value.asInstanceOf[java.lang.Boolean].booleanValue()
  }

  def list(value: Any, context: String): Seq[Any] = {
    require(value.isInstanceOf[java.util.List[_]], s"$context must be a list")
    value.asInstanceOf[java.util.List[_]].asScala.toSeq
  }

  def relativePath(value: String, context: String): String = {
    require(
      value.nonEmpty && !value.startsWith("/") && !value.contains("\\") &&
        !value.split('/').exists(part => part.isEmpty || part == "." || part == ".."),
      s"$context must be a normalized relative path"
    )
    value
  }

  def https(value: String, context: String): String = {
    val uri = new java.net.URI(value)
    require(
      uri.getScheme == "https" && uri.getHost != null && uri.getUserInfo == null && uri.getFragment == null,
      s"$context must be a credential-free HTTPS URL"
    )
    value
  }
}
