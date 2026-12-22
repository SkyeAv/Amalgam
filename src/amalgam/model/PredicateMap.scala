package amalgam.model

import amalgam.config.StrictYaml

/** Exact source-relation mapping. Standard external terms are explicitly registered; no catch-all related_to fallback.
  * Annotation-only relations are ignored by name, never by pattern. IRI edge targets become CURIEs only through
  * declared prefix rewrites.
  */
case class PredicateMap(
    mappings: Map[String, String],
    external: Set[String],
    ignored: Set[String] = Set.empty,
    iriPrefixes: Seq[PredicateMap.IriPrefix] = Seq.empty
) {
  require(mappings.nonEmpty, "predicate map is empty")
  require(mappings.keySet.forall(_.matches("[A-Za-z][A-Za-z0-9_:-]*")), "invalid source relation")
  require(ignored.forall(_.matches("[A-Za-z][A-Za-z0-9_:-]*")), "invalid ignored relation")
  require(ignored.intersect(mappings.keySet).isEmpty, "a relation cannot be both mapped and ignored")
  require(external.forall(_.matches("[A-Za-z][A-Za-z0-9_]*:[A-Za-z0-9][A-Za-z0-9_:.]*")), "invalid external predicate")
  require(iriPrefixes.map(_.iri).distinct.size == iriPrefixes.size, "duplicate IRI prefix")

  def normalize(relation: String): String =
    mappings.getOrElse(relation, throw new IllegalArgumentException(s"unmapped source relation: $relation"))

  def isIgnored(relation: String): Boolean = ignored.contains(relation)

  /** CURIEs pass through. A declared IRI with a valid local id becomes a CURIE; a declared IRI with a malformed local
    * id yields None (upstream data error, reported by the caller). An undeclared IRI fails when `strict`, else None.
    */
  def resolveTarget(value: String, strict: Boolean): Option[String] =
    if (!value.contains("://")) Some(value)
    else
      iriPrefixes.find(p => value.startsWith(p.iri)) match {
        case Some(p) =>
          val local = value.substring(p.iri.length)
          if (local.matches(p.localPattern)) Some(s"${p.prefix}:$local") else None
        case None =>
          require(!strict, s"undeclared IRI edge target: $value")
          None
      }
}

object PredicateMap {
  case class IriPrefix(iri: String, prefix: String, localPattern: String) {
    StrictYaml.https(iri.replaceFirst("^http://", "https://"), s"iri prefix $iri")
    require(iri.endsWith("/") || iri.endsWith("#") || iri.endsWith("_"), s"IRI prefix must end in a separator: $iri")
    require(prefix.matches("[A-Za-z][A-Za-z0-9_.]*"), s"invalid CURIE prefix: $prefix")
    java.util.regex.Pattern.compile(localPattern)
  }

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

  private def strings(value: Any, context: String): Seq[String] =
    StrictYaml.list(value, context).map {
      case value: String => value
      case _             => throw new IllegalArgumentException(s"$context entries must be strings")
    }

  def parse(text: String, model: BiolinkModel.Model): PredicateMap = {
    val root = StrictYaml.map(
      StrictYaml.parse(text),
      Set("schema_version", "external_predicates", "ignored_relations", "iri_prefixes", "mappings"),
      "predicate config"
    )
    require(StrictYaml.integer(root, "schema_version", "predicate config") == 1, "unsupported predicate schema_version")
    val externalList = strings(root("external_predicates"), "external_predicates")
    require(externalList.distinct.size == externalList.size, "duplicate external predicate")
    val ignoredList = strings(root("ignored_relations"), "ignored_relations")
    require(ignoredList.distinct.size == ignoredList.size, "duplicate ignored relation")
    val iriPrefixes = StrictYaml.list(root("iri_prefixes"), "iri_prefixes").map { raw =>
      val fields = StrictYaml.map(raw, Set("iri", "prefix", "local_pattern"), "iri prefix")
      IriPrefix(
        StrictYaml.string(fields, "iri", "iri prefix"),
        StrictYaml.string(fields, "prefix", "iri prefix"),
        StrictYaml.string(fields, "local_pattern", "iri prefix")
      )
    }
    val rawMappings = StrictYaml.list(root("mappings"), "predicate mappings")
    val mappings = rawMappings.map { raw =>
      val fields = StrictYaml.map(raw, Set("relation", "predicate"), "predicate mapping")
      StrictYaml.string(fields, "relation", "predicate mapping") -> StrictYaml.string(
        fields,
        "predicate",
        "predicate mapping"
      )
    }.toMap
    require(mappings.size == rawMappings.size, "duplicate relation mapping")
    val external = externalList.toSet
    mappings.foreach { case (relation, predicate) =>
      if (predicate.startsWith("biolink:")) model.requirePredicate(predicate)
      else require(external.contains(predicate), s"unregistered external predicate for $relation: $predicate")
    }
    val unused = external -- mappings.values
    require(unused.isEmpty, s"registered external predicates are never used: ${unused.toSeq.sorted.mkString(", ")}")
    PredicateMap(mappings, external, ignoredList.toSet, iriPrefixes)
  }
}
