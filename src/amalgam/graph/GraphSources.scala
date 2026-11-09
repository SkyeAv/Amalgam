package amalgam.graph

import amalgam.config.SourceManifest.Source
import amalgam.model.PredicateMap
import amalgam.source.{ClinVarSource, OboSource}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Pure graph projections for readers that already have offline Spark fixtures. */
object GraphSources {
  private def provenance(nodes: DataFrame, source: Source): DataFrame = nodes
    .select(col("ID"), explode(col("IDENTIFIERS")).as("SOURCE_RECORD"))
    .select(col("ID"), col("SOURCE_RECORD"), lit(source.id).as("SOURCE"), lit(source.license).as("SOURCE_LICENSE"))
    .distinct()

  def clinvar(raw: DataFrame, source: Source, predicates: PredicateMap = PredicateMap.default): GraphProjection = {
    require(source.parser == "clinvar", "incorrect ClinVar declaration")
    val cliques = ClinVarSource.cliques(raw)
    val nodes = cliques.select(
      col("leader").as("ID"),
      lit(source.category).as("CATEGORY"),
      col("preferred_name").as("NAME"),
      col("names").as("SYNONYMS"),
      array_distinct(array_union(array(col("leader")), col("identifiers"))).as("IDENTIFIERS"),
      col("taxa").as("TAXA"),
      lit(null).cast("string").as("RANK"),
      array(lit(source.id)).as("SOURCES")
    )
    val normalize = udf((relation: String) => predicates.normalize(relation))
    val edges = ClinVarSource
      .crossrefs(raw)
      .select(
        col("subject").as("SUBJECT"),
        normalize(col("predicate")).as("PREDICATE"),
        col("object").as("OBJECT"),
        col("predicate").as("RELATION"),
        array(lit(source.id)).as("SOURCES"),
        lit(true).as("DIRECT")
      )
    GraphProjection(nodes, edges, provenance(nodes, source))
  }

  def obo(source: OboSource, declaration: Source, spark: SparkSession, predicates: PredicateMap): GraphProjection = {
    require(declaration.parser == "obo" && source.category == declaration.category, "incorrect OBO declaration")
    val terms = source.terms(spark)
    val dropped = source.droppedRelationshipTargets(terms, predicates).cache()
    val droppedCount = dropped.count()
    if (droppedCount > 0) {
      val examples = dropped.orderBy("subject", "relation", "object").limit(5).collect().map(_.mkString(" "))
      System.err.println(
        s"[obo] ${declaration.id}: dropped $droppedCount relationship(s) with malformed declared-IRI targets; e.g. ${examples.mkString("; ")}"
      )
    }
    dropped.unpersist()
    val ids = array_distinct(array_union(array(col("id")), col("alt_ids")))
    val nodes = terms.select(
      col("id").as("ID"),
      lit(declaration.category).as("CATEGORY"),
      col("name").as("NAME"),
      when(col("obsolete"), array().cast("array<string>"))
        .otherwise(array_union(array(col("name")), col("exact")))
        .as("SYNONYMS"),
      ids.as("IDENTIFIERS"),
      typedLit(declaration.taxa).as("TAXA"),
      lit(null).cast("string").as("RANK"),
      array(lit(declaration.id)).as("SOURCES")
    )
    val edges = source
      .graphEdges(spark, predicates)
      .withColumn("sources", array(lit(declaration.id)))
      .toDF("SUBJECT", "PREDICATE", "OBJECT", "RELATION", "SOURCES", "DIRECT")
    GraphProjection(nodes, edges, provenance(nodes, declaration))
  }
}
