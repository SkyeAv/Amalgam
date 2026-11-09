package amalgam.config

import amalgam.model.BiolinkModel

/** The compact category/predicate vocabulary and its exact definitions. */
object OntologyConfig {
  case class Category(id: Int, name: String, parent: Option[String], definition: String)
  case class Predicate(id: Int, name: String, kind: String, parent: Option[String], definition: String)
  case class Config(categories: Seq[Category], predicates: Seq[Predicate], modelVersion: String) {
    val categoryByName: Map[String, Category] = categories.map(c => c.name -> c).toMap
    val predicateByName: Map[String, Predicate] = predicates.map(p => p.name -> p).toMap
    val predicateById: Map[Int, Predicate] = predicates.map(p => p.id -> p).toMap

    def categoryId(biolinkCategory: String): Int = {
      val name = biolinkCategory.stripPrefix("biolink:")
      categoryByName
        .getOrElse(name, throw new IllegalArgumentException(s"unmapped graph category: $biolinkCategory"))
        .id
    }
  }

  def load(path: os.Path, model: BiolinkModel.Model): Config = {
    val config = parse(os.read(path))
    require(config.modelVersion == model.version, "ontology model_version differs from the pinned Biolink model")
    config.categories.filterNot(c => Set("Category", "Predicate").contains(c.name)).foreach { category =>
      model.requireCategory("biolink:" + category.name)
    }
    config
  }

  def parse(text: String): Config = {
    val root = StrictYaml.map(
      StrictYaml.parse(text),
      Set("schema_version", "model_version", "classes", "predicate_defaults", "predicates"),
      "ontology config"
    )
    require(StrictYaml.integer(root, "schema_version", "ontology config") == 3, "unsupported ontology schema_version")
    val modelVersion = StrictYaml.string(root, "model_version", "ontology config")
    val categories = StrictYaml.list(root("classes"), "classes").map { raw =>
      val fields = StrictYaml.fields(raw, Set("id", "name", "definition"), Set("parent"), "category")
      Category(
        StrictYaml.integer(fields, "id", "category"),
        StrictYaml.string(fields, "name", "category"),
        optionalParent(fields, "category"),
        StrictYaml.string(fields, "definition", "category")
      )
    }
    require(categories.size == 19, "exactly 19 categories are required")
    require(categories.map(_.id).distinct.size == 19, "duplicate category ID")
    require(categories.map(_.name).distinct.size == 19, "duplicate category name")
    require(categories.map(_.id).toSet == (1 to 19).toSet, "category IDs must be 1 through 19")
    require(categories.forall(_.name.matches("[A-Z][A-Za-z0-9]*")), "category names must be PascalCase")
    val categoryNames = categories.map(_.name).toSet
    categories.foreach(c =>
      c.parent.foreach(parent => require(categoryNames.contains(parent), s"unknown category parent: $parent"))
    )
    rejectCycles(categories.map(c => c.name -> c.parent), "category")

    val defaults = StrictYaml.map(root("predicate_defaults"), Set("parent"), "predicate_defaults")
    val defaultParent = StrictYaml.string(defaults, "parent", "predicate_defaults")
    val predicates = StrictYaml.list(root("predicates"), "predicates").map { raw =>
      val fields = StrictYaml.fields(raw, Set("id", "name", "kind", "definition"), Set("parent"), "predicate")
      val name = StrictYaml.string(fields, "name", "predicate")
      Predicate(
        StrictYaml.integer(fields, "id", "predicate"),
        name,
        StrictYaml.string(fields, "kind", "predicate"),
        optionalParent(fields, "predicate").orElse(if (name == defaultParent) None else Some(defaultParent)),
        StrictYaml.string(fields, "definition", "predicate")
      )
    }
    require(predicates.size == 28, "exactly 28 predicates are required")
    require(predicates.map(_.id).toSet == (100 to 127).toSet, "predicate IDs must be 100 through 127")
    require(predicates.map(_.name).distinct.size == 28, "duplicate predicate name")
    require(predicates.forall(_.name.matches("[a-z][a-z0-9-]*")), "predicate names must be kebab-case")
    require(predicates.count(_.kind == "relation") == 25, "exactly 25 relation predicates are required")
    require(predicates.count(_.kind == "attribute") == 3, "exactly 3 attribute predicates are required")
    val predicateNames = predicates.map(_.name).toSet
    require(predicateNames.contains(defaultParent), "default predicate parent is undeclared")
    predicates.foreach(p =>
      p.parent.foreach(parent => require(predicateNames.contains(parent), s"unknown predicate parent: $parent"))
    )
    rejectCycles(predicates.map(p => p.name -> p.parent), "predicate")
    Config(categories, predicates, modelVersion)
  }

  private def optionalParent(fields: Map[String, Any], context: String): Option[String] = fields.get("parent") match {
    case None | Some(null)                     => None
    case Some(value: String) if value.nonEmpty => Some(value)
    case _ => throw new IllegalArgumentException(s"$context.parent must be null or a non-empty string")
  }

  private def rejectCycles(entries: Seq[(String, Option[String])], kind: String): Unit = {
    val parents = entries.toMap
    def visit(name: String, seen: Set[String]): Unit = {
      require(!seen.contains(name), s"$kind hierarchy cycle at $name")
      parents(name).foreach(parent => visit(parent, seen + name))
    }
    entries.foreach { case (name, _) => visit(name, Set.empty) }
  }
}
