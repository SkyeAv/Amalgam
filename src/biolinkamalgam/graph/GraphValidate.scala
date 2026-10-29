package biolinkamalgam.graph

import biolinkamalgam.config.{GraphConfig, SourceManifest}
import biolinkamalgam.model.{BiolinkModel, PredicateMap}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** Data integrity checks are Spark queries, not driver-side collections of graph records. */
object GraphValidate {
  private def absent(frame: DataFrame, message: String): Unit =
    require(frame.limit(1).count() == 0, message)

  def apply(
      graph: GraphProjection,
      config: GraphConfig.Config,
      sources: SourceManifest.Manifest,
      model: BiolinkModel.Model,
      predicates: PredicateMap
  ): Unit = {
    GraphSchemas.require(graph, GraphSchemas.fromConfig(config))
    val nodes = graph.nodes
    val edges = graph.edges
    val provenance = graph.provenance
    absent(nodes.groupBy("ID").count().filter(col("count") > 1), "duplicate graph node ID")
    absent(nodes.filter(!col("ID").rlike("^[A-Za-z][A-Za-z0-9_./-]*:[^\\s]+$")), "invalid graph node CURIE")
    absent(nodes.filter(!col("CATEGORY").isin(model.categories.keys.toSeq: _*)), "unknown graph node category")
    absent(nodes.filter(!array_contains(col("IDENTIFIERS"), col("ID"))), "node identifiers omit canonical ID")
    absent(nodes.filter(size(col("SOURCES")) === 0), "graph node has no source provenance")
    absent(
      edges.filter(!col("PREDICATE").isin((model.predicates.keySet ++ predicates.external).toSeq: _*)),
      "unknown graph predicate"
    )
    absent(
      edges.groupBy("SUBJECT", "PREDICATE", "OBJECT", "RELATION", "DIRECT").count().filter(col("count") > 1),
      "duplicate graph assertion"
    )
    val endpoints = edges.select(col("SUBJECT").as("ID")).union(edges.select(col("OBJECT").as("ID"))).distinct()
    absent(endpoints.join(nodes.select("ID"), Seq("ID"), "left_anti"), "dangling graph edge endpoint")
    absent(provenance.join(nodes.select("ID"), Seq("ID"), "left_anti"), "provenance references missing node")
    val sourceIds = sources.sources.map(_.id)
    absent(provenance.filter(!col("SOURCE").isin(sourceIds: _*)), "unapproved graph provenance source")
    val declared = nodes.select(col("ID"), explode(col("SOURCES")).as("SOURCE"))
    absent(
      declared.join(provenance.select("ID", "SOURCE").distinct(), Seq("ID", "SOURCE"), "left_anti"),
      "missing graph record provenance"
    )
    val edgeSources = edges.select(explode(col("SOURCES")).as("SOURCE"))
    absent(edgeSources.filter(!col("SOURCE").isin(sourceIds: _*)), "unapproved graph assertion source")
    sources.sources.foreach { source =>
      absent(
        provenance.filter(col("SOURCE") === source.id && col("SOURCE_LICENSE") =!= source.license),
        s"license mismatch for ${source.id}"
      )
      require(
        provenance.filter(col("SOURCE") === source.id).limit(1).count() > 0,
        s"source has no graph provenance: ${source.id}"
      )
    }
  }
}
