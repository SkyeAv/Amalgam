package amalgam.graph

import amalgam.config.SourceManifest
import org.apache.spark.sql.Row
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** Consolidate source assertions without synonym-driven identity merges or inferred external equivalence. Edge
  * endpoints that are not source nodes become typed `biolink:NamedThing` stubs with explicit provenance; they carry no
  * invented labels or aliases.
  */
object GraphAssembly {
  def apply(inputs: Seq[GraphProjection], sources: SourceManifest.Manifest): GraphProjection = {
    require(inputs.nonEmpty, "no graph source projections")
    val rawNodes = inputs.map(_.nodes).reduce(_ unionByName _)
    val categoryConflicts = rawNodes
      .groupBy("ID")
      .agg(countDistinct("CATEGORY").as("categories"))
      .filter(col("categories") > 1)
    require(categoryConflicts.limit(1).count() == 0, "graph node has conflicting source categories")
    val sourceNodes = rawNodes
      .groupBy("ID", "CATEGORY")
      .agg(
        min("NAME").as("NAME"),
        sort_array(array_distinct(flatten(collect_list("SYNONYMS")))).as("SYNONYMS"),
        sort_array(array_distinct(flatten(collect_list("IDENTIFIERS")))).as("IDENTIFIERS"),
        sort_array(array_distinct(flatten(collect_list("TAXA")))).as("TAXA"),
        min(col("RANK")).as("RANK"),
        sort_array(array_distinct(flatten(collect_list("SOURCES")))).as("SOURCES")
      )
      .localCheckpoint(eager = true)
    val rawEdges = inputs
      .map(_.edges)
      .reduce(_ unionByName _)
      .groupBy("SUBJECT", "PREDICATE", "OBJECT", "RELATION", "DIRECT")
      .agg(sort_array(array_distinct(flatten(collect_list("SOURCES")))).as("SOURCES"))
      .select("SUBJECT", "PREDICATE", "OBJECT", "RELATION", "SOURCES", "DIRECT")
      .localCheckpoint(eager = true)
    val endpointSources = rawEdges
      .select(col("SUBJECT").as("ID"), explode(col("SOURCES")).as("SOURCE"))
      .union(rawEdges.select(col("OBJECT").as("ID"), explode(col("SOURCES")).as("SOURCE")))
      .distinct()
    val licenses = sources.sources.map(source => source.id -> source.license).toMap
    val licenseRows = licenses.toSeq.map { case (source, license) => Row(source, license) }
    val licenseFrame = rawNodes.sparkSession.createDataFrame(
      rawNodes.sparkSession.sparkContext.parallelize(licenseRows),
      StructType(
        Seq(StructField("SOURCE", StringType, nullable = false), StructField("LICENSE", StringType, nullable = false))
      )
    )
    val stubs = endpointSources
      .join(sourceNodes.select("ID"), Seq("ID"), "left_anti")
      .join(licenseFrame.select("SOURCE"), Seq("SOURCE"))
      .groupBy("ID")
      // Licenses are attributed per source in provenance; a node row never picks one governing license.
      .agg(sort_array(collect_list("SOURCE")).as("SOURCES"))
      .select(
        col("ID"),
        lit("biolink:NamedThing").as("CATEGORY"),
        lit(null).cast("string").as("NAME"),
        array().cast("array<string>").as("SYNONYMS"),
        array(col("ID")).as("IDENTIFIERS"),
        array().cast("array<string>").as("TAXA"),
        lit(null).cast("string").as("RANK"),
        col("SOURCES")
      )
    val nodes = sourceNodes.unionByName(stubs).localCheckpoint(eager = true)
    val stubProvenance = nodes
      .join(sourceNodes.select("ID"), Seq("ID"), "left_anti")
      .select(col("ID"), explode(col("SOURCES")).as("SOURCE"))
      .join(licenseFrame, Seq("SOURCE"))
      .select(col("ID"), col("ID").as("SOURCE_RECORD"), col("SOURCE"), col("LICENSE").as("SOURCE_LICENSE"))
    val provenance = inputs
      .map(_.provenance)
      .reduce(_ unionByName _)
      .distinct()
      .unionByName(stubProvenance)
      .distinct()
      .localCheckpoint(eager = true)
    GraphProjection(nodes, rawEdges, provenance)
  }
}
