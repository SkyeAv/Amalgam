package amalgam.config

import amalgam.model.PredicateMap

/** Explicit 59-to-25 predicate condensation and ordered Tablassert taxon policy. */
object TransformConfig {
  case class Rule(target: String, reverse: Boolean)
  case class Config(rules: Map[String, Rule], taxonLimit: Int, selectedTaxa: Seq[String]) {
    require(selectedTaxa.nonEmpty, "Tablassert taxon selection must not be empty")
    require(selectedTaxa.size <= taxonLimit, "selected taxa exceed the configured limit")
    require(selectedTaxa.distinct.size == selectedTaxa.size, "duplicate selected taxon")
    require(selectedTaxa.forall(_.matches("^NCBITaxon:[1-9][0-9]*$")), "invalid selected NCBITaxon CURIE")

    def target(predicate: String): String =
      rules.getOrElse(predicate, throw new IllegalArgumentException(s"unmapped compact predicate: $predicate")).target
    def reverse(predicate: String): Boolean =
      rules.getOrElse(predicate, throw new IllegalArgumentException(s"unmapped compact predicate: $predicate")).reverse
  }

  def load(path: os.Path, taxaPath: os.Path, source: PredicateMap, ontology: OntologyConfig.Config): Config = {
    val config = parse(os.read(path), ontology, amalgam.config.Config.loadOrderedTaxonAllowlist(taxaPath))
    require(
      config.rules.keySet == source.mappings.values.toSet,
      "transform source predicates differ from the 59 normalized source predicates"
    )
    config
  }

  def parse(text: String, ontology: OntologyConfig.Config, orderedTaxa: Seq[String]): Config = {
    val root = StrictYaml.map(
      StrictYaml.parse(text),
      Set("schema_version", "vertex_rules", "taxa", "source_predicates", "predicate_groups"),
      "transform config"
    )
    require(StrictYaml.integer(root, "schema_version", "transform config") == 1, "unsupported transform schema_version")
    validateVertexRules(root("vertex_rules"))
    val taxa = StrictYaml.map(
      root("taxa"),
      Set("limit", "selection", "filter_genes", "filter_taxon_vertices", "drop_incident_edges"),
      "taxa"
    )
    val limit = StrictYaml.integer(taxa, "limit", "taxa")
    require(limit == 25, "exactly 25 taxa are required")
    require(
      StrictYaml.string(taxa, "selection", "taxa") == "tablassert-experimental-taxa-order",
      "taxa must follow Tablassert experimental_taxa.yaml order"
    )
    require(StrictYaml.boolean(taxa, "filter_genes", "taxa"), "gene filtering must be enabled")
    require(StrictYaml.boolean(taxa, "filter_taxon_vertices", "taxa"), "taxon filtering must be enabled")
    require(StrictYaml.boolean(taxa, "drop_incident_edges", "taxa"), "incident-edge removal must be enabled")

    val sources = StrictYaml.list(root("source_predicates"), "source_predicates").map { raw =>
      val fields = StrictYaml.map(raw, Set("id", "name"), "source predicate")
      StrictYaml.string(fields, "id", "source predicate") -> StrictYaml.string(fields, "name", "source predicate")
    }
    require(sources.size == 59, "exactly 59 source predicates are required")
    require(sources.map(_._1).distinct.size == 59, "duplicate source predicate ID")
    require(sources.map(_._2).distinct.size == 59, "duplicate source predicate name")

    val grouped = StrictYaml.list(root("predicate_groups"), "predicate_groups").flatMap { raw =>
      val fields = StrictYaml.fields(raw, Set("to", "from"), Set("reverse"), "predicate group")
      val target = StrictYaml.string(fields, "to", "predicate group")
      require(
        ontology.predicateByName.get(target).exists(_.kind == "relation"),
        s"predicate group target is not a relation: $target"
      )
      val reverse = fields.get("reverse") match {
        case None                       => false
        case Some(v: java.lang.Boolean) => v.booleanValue()
        case _                          => throw new IllegalArgumentException("predicate group.reverse must be boolean")
      }
      StrictYaml.list(fields("from"), "predicate group.from").map {
        case name: String => name -> Rule(target, reverse)
        case _            => throw new IllegalArgumentException("predicate group.from entries must be strings")
      }
    }
    require(grouped.size == 59, "predicate groups must cover exactly 59 inputs")
    require(grouped.map(_._1).distinct.size == 59, "an input predicate occurs in multiple groups")
    require(sources.map(_._2).toSet == grouped.map(_._1).toSet, "source names and predicate groups differ")
    val sourceNames = sources.map { case (id, name) => name -> id }.toMap
    val rules = grouped.map { case (name, rule) => sourceNames(name) -> rule }.toMap
    Config(rules, limit, orderedTaxa.take(limit))
  }

  private def validateVertexRules(value: Any): Unit = {
    val root =
      StrictYaml.map(value, Set("category", "preferred_name", "synonyms", "definitions", "taxon"), "vertex_rules")
    def rule(key: String, fields: Set[String], predicate: String, target: String): Unit = {
      val values = StrictYaml.map(root(key), fields, s"vertex_rules.$key")
      require(StrictYaml.string(values, "predicate", key) == predicate, s"invalid $key predicate")
      require(StrictYaml.string(values, "target", key) == target, s"invalid $key target")
    }
    rule("category", Set("predicate", "target"), "has-category", "category-vertex")
    rule("preferred_name", Set("predicate", "target"), "has-name", "literal")
    rule(
      "synonyms",
      Set("predicate", "target", "one_edge_per_value"),
      "has-synonym",
      "literal"
    )
    rule(
      "definitions",
      Set("predicate", "target", "one_edge_per_category_or_predicate"),
      "has-definition",
      "literal"
    )
    rule("taxon", Set("predicate", "target"), "in-taxon", "taxon-vertex")
    val synonyms = StrictYaml.map(root("synonyms"), Set("predicate", "target", "one_edge_per_value"), "synonyms")
    val definitions = StrictYaml.map(
      root("definitions"),
      Set("predicate", "target", "one_edge_per_category_or_predicate"),
      "definitions"
    )
    require(StrictYaml.boolean(synonyms, "one_edge_per_value", "synonyms"), "one edge per synonym is required")
    require(
      StrictYaml.boolean(definitions, "one_edge_per_category_or_predicate", "definitions"),
      "one definition per category/predicate is required"
    )
  }
}
