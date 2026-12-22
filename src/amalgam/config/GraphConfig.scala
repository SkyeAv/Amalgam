package amalgam.config

/** Reviewed edge-first graph table layout. Spark types are never inferred from data. */
object GraphConfig {
  case class Column(name: String, dataType: String, nullable: Boolean) {
    require(name.matches("[A-Z][A-Z0-9_]*"), s"invalid graph column: $name")
    require(
      Set("string", "string_array", "long", "long_array", "int", "int_array", "boolean").contains(dataType),
      s"invalid graph type for $name: $dataType"
    )
  }

  case class Output(name: String, directory: String, partitionBy: String, columns: Seq[Column]) {
    require(name.matches("[a-z][a-z0-9_]*"), s"invalid graph output: $name")
    StrictYaml.relativePath(directory, s"$name.directory")
    require(columns.nonEmpty, s"$name requires columns")
    require(columns.map(_.name).distinct.size == columns.size, s"duplicate $name columns")
    require(partitionBy.isEmpty || partitionBy.matches("[A-Z][A-Z0-9_]*"), s"invalid $name partition key")
  }

  case class VertexId(namespace: String)
  case class Config(outputs: Seq[Output], vertexId: VertexId = VertexId("162143c9-fcda-461a-8859-b1ac5d87a9d0")) {
    require(
      outputs.map(_.name).toSet == Set("relations", "attributes", "categories", "predicates", "taxa"),
      "graph outputs must be relations, attributes, categories, predicates and taxa"
    )
    require(outputs.map(_.name).distinct.size == outputs.size, "duplicate graph outputs")
    require(outputs.map(_.directory).distinct.size == outputs.size, "duplicate graph directories")
    require(outputs.size == 5, "exactly five graph table families are required")
  }

  def load(path: os.Path): Config = parse(os.read(path))

  def parse(text: String): Config = {
    val root = StrictYaml.map(StrictYaml.parse(text), Set("schema_version", "vertex_id", "outputs"), "graph config")
    require(StrictYaml.integer(root, "schema_version", "graph config") == 6, "unsupported graph schema_version")
    val vertex = StrictYaml.map(
      root("vertex_id"),
      Set(
        "type",
        "format",
        "version",
        "namespace",
        "global",
        "generator",
        "name_encoding",
        "name_separator",
        "truncate"
      ),
      "vertex_id"
    )
    require(StrictYaml.string(vertex, "type", "vertex_id") == "string", "vertex_id.type must be string")
    require(StrictYaml.string(vertex, "format", "vertex_id") == "uuid", "vertex_id.format must be uuid")
    require(StrictYaml.integer(vertex, "version", "vertex_id") == 5, "vertex_id.version must be 5")
    val namespace = StrictYaml.string(vertex, "namespace", "vertex_id")
    val parsedNamespace = java.util.UUID.fromString(namespace)
    require(namespace == parsedNamespace.toString, "vertex_id.namespace must be canonical lowercase UUID")
    require(StrictYaml.boolean(vertex, "global", "vertex_id"), "vertex IDs must be global")
    require(
      StrictYaml.string(vertex, "generator", "vertex_id") == "namespace-and-canonical-key",
      "unsupported vertex generator"
    )
    require(StrictYaml.string(vertex, "name_encoding", "vertex_id") == "utf-8", "UUID names must be UTF-8")
    require(StrictYaml.string(vertex, "name_separator", "vertex_id") == "nul", "UUID names must use NUL separation")
    require(!StrictYaml.boolean(vertex, "truncate", "vertex_id"), "UUID truncation is forbidden")
    val outputs = StrictYaml.list(root("outputs"), "outputs").map { raw =>
      val fields = StrictYaml.map(raw, Set("name", "directory", "partition_by", "columns"), "graph output")
      val name = StrictYaml.string(fields, "name", "graph output")
      val columns = StrictYaml.list(fields("columns"), s"$name.columns").map { rawColumn =>
        val column = StrictYaml.map(rawColumn, Set("name", "type", "nullable"), s"$name column")
        Column(
          StrictYaml.string(column, "name", name),
          StrictYaml.string(column, "type", name),
          StrictYaml.boolean(column, "nullable", name)
        )
      }
      Output(
        name = name,
        directory = StrictYaml.string(fields, "directory", name),
        partitionBy = fields("partition_by") match {
          case value: String => value
          case _             => throw new IllegalArgumentException(s"$name.partition_by must be a string")
        },
        columns = columns
      )
    }
    Config(outputs, VertexId(namespace))
  }
}
