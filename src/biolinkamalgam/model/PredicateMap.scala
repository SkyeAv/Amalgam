package biolinkamalgam.model

import biolinkamalgam.config.StrictYaml

/** Exact source-relation mapping. Standard external terms are explicitly registered; no catch-all related_to fallback.
  */
case class PredicateMap(mappings: Map[String, String], external: Set[String]) {
  require(mappings.nonEmpty, "predicate map is empty")
  require(mappings.keySet.forall(_.matches("[A-Za-z][A-Za-z0-9_:-]*")), "invalid source relation")
  require(external.forall(_.matches("[A-Za-z][A-Za-z0-9_]*:[A-Za-z0-9][A-Za-z0-9_:.]*")), "invalid external predicate")

  def normalize(relation: String): String =
    mappings.getOrElse(relation, throw new IllegalArgumentException(s"unmapped source relation: $relation"))
}

object PredicateMap {
  val default: PredicateMap = PredicateMap(
    Map(
      "gene_association" -> "biolink:related_to",
      "dbsnp_reference" -> "oboInOwl:hasDbXref",
      "NCBI_Gene_dbXrefs" -> "oboInOwl:hasDbXref",
      "gene2ensembl" -> "oboInOwl:hasDbXref",
      "NCBI_Taxonomy_parent" -> "biolink:subclass_of",
      "is_a" -> "biolink:subclass_of",
      "part_of" -> "biolink:part_of",
      "BFO:0000050" -> "biolink:part_of",
      "xref" -> "oboInOwl:hasDbXref",
      "replaced_by" -> "IAO:0100001"
    ),
    Set("oboInOwl:hasDbXref", "IAO:0100001")
  )

  def load(path: os.Path, model: BiolinkModel.Model): PredicateMap = parse(os.read(path), model)

  def parse(text: String, model: BiolinkModel.Model): PredicateMap = {
    val root = StrictYaml.map(
      StrictYaml.parse(text),
      Set("schema_version", "external_predicates", "mappings"),
      "predicate config"
    )
    require(StrictYaml.integer(root, "schema_version", "predicate config") == 1, "unsupported predicate schema_version")
    val external = StrictYaml
      .list(root("external_predicates"), "external_predicates")
      .map {
        case value: String => value
        case _             => throw new IllegalArgumentException("external predicates must be strings")
      }
      .toSet
    val mappings = StrictYaml
      .list(root("mappings"), "predicate mappings")
      .map { raw =>
        val fields = StrictYaml.map(raw, Set("relation", "predicate"), "predicate mapping")
        StrictYaml.string(fields, "relation", "predicate mapping") -> StrictYaml.string(
          fields,
          "predicate",
          "predicate mapping"
        )
      }
      .toMap
    require(mappings.size == StrictYaml.list(root("mappings"), "predicate mappings").size, "duplicate relation mapping")
    mappings.foreach { case (relation, predicate) =>
      if (predicate.startsWith("biolink:")) model.requirePredicate(predicate)
      else require(external.contains(predicate), s"unregistered external predicate for $relation: $predicate")
    }
    PredicateMap(mappings, external)
  }
}
