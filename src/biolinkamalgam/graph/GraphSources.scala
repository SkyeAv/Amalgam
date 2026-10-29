package biolinkamalgam.graph

import biolinkamalgam.config.SourceManifest.Source
import biolinkamalgam.model.PredicateMap
import biolinkamalgam.source.{ClinVarSource, OboSource}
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
    val ids = array_distinct(array_union(array(col("id")), col("alt_ids")))
    val nodes = terms.select(
      col("id").as("ID"),
      lit(declaration.category).as("CATEGORY"),
      col("name").as("NAME"),
      when(col("obsolete"), array().cast("array<string>"))
        .otherwise(array_union(array(col("name")), col("exact")))
        .as("SYNONYMS"),
      ids.as("IDENTIFIERS"),
      array().cast("array<string>").as("TAXA"),
      array(lit(declaration.id)).as("SOURCES")
    )
    val edges = source
      .graphEdges(spark, predicates)
      .withColumn("sources", array(lit(declaration.id)))
      .toDF("SUBJECT", "PREDICATE", "OBJECT", "RELATION", "SOURCES", "DIRECT")
    GraphProjection(nodes, edges, provenance(nodes, declaration))
  }
}
