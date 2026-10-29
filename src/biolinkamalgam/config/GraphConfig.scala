package biolinkamalgam.config

/** Reviewed database-neutral graph table layout. Spark types are never inferred from data. */
object GraphConfig {
  case class Column(name: String, dataType: String, nullable: Boolean) {
    require(name.matches("[A-Z][A-Z0-9_]*"), s"invalid graph column: $name")
    require(Set("string", "string_array", "boolean").contains(dataType), s"invalid graph type for $name: $dataType")
  }

  case class Output(name: String, directory: String, partitionBy: String, columns: Seq[Column]) {
    require(name.matches("[a-z][a-z0-9_]*"), s"invalid graph output: $name")
    StrictYaml.relativePath(directory, s"$name.directory")
    require(columns.nonEmpty, s"$name requires columns")
    require(columns.map(_.name).distinct.size == columns.size, s"duplicate $name columns")
    require(
      columns.exists(c => c.name == partitionBy && c.dataType == "string"),
      s"$name partition key must be a string column"
    )
  }

  case class Config(outputs: Seq[Output]) {
    require(
      outputs.map(_.name).toSet == Set("nodes", "edges", "provenance", "schema"),
      "graph outputs must be nodes, edges, provenance and schema"
    )
    require(outputs.map(_.name).distinct.size == outputs.size, "duplicate graph outputs")
    require(outputs.map(_.directory).distinct.size == outputs.size, "duplicate graph directories")
  }

  def load(path: os.Path): Config = parse(os.read(path))

  def parse(text: String): Config = {
    val root = StrictYaml.map(StrictYaml.parse(text), Set("schema_version", "outputs"), "graph config")
    require(StrictYaml.integer(root, "schema_version", "graph config") == 1, "unsupported graph schema_version")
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
        partitionBy = StrictYaml.string(fields, "partition_by", name),
        columns = columns
      )
    }
    Config(outputs)
  }
}
