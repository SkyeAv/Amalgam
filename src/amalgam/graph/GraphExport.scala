package amalgam.graph

import amalgam.config.{GraphConfig, SourceManifest}
import amalgam.export.Parquet
import amalgam.model.{BiolinkModel, PredicateMap}
import org.apache.spark.sql.Row
import org.apache.spark.sql.functions._

/** Fresh-run export is staged beside its destination. Existing outputs are never overwritten. */
object GraphExport {
  def write(
      graph: GraphProjection,
      config: GraphConfig.Config,
      sources: SourceManifest.Manifest,
      model: BiolinkModel.Model,
      out: os.Path,
      predicates: PredicateMap = PredicateMap.default
  ): Unit = {
    require(!os.exists(out), s"graph output already exists: $out")
    val staging = out / os.up / s".${out.last}.staging-${java.util.UUID.randomUUID()}"
    os.makeDir.all(staging)
    try {
      val spark = graph.nodes.sparkSession
      val schema = GraphSchemas.fromConfig(config)
      // External vocabulary has no asserted hierarchy here; never invent Biolink parents.
      val rows = model.schemaNodes.map(n => Row(n.id, n.kind, n.parents, n.modelVersion)) ++
        predicates.external.toSeq.sorted.map(id => Row(id, "predicate", Seq.empty[String], "external"))
      val modelFrame = spark.createDataFrame(spark.sparkContext.parallelize(rows), schema("schema"))
      val frames =
        Map("nodes" -> graph.nodes, "edges" -> graph.edges, "provenance" -> graph.provenance, "schema" -> modelFrame)
      val counts = config.outputs.map { output =>
        val frame = frames(output.name)
        val split = regexp_replace(
          lower(regexp_replace(col(output.partitionBy), "[^A-Za-z0-9]+", "_")),
          "^biolink_",
          ""
        )
        val started = System.nanoTime()
        Parquet.writePartitioned(
          frame.withColumn("__split", split),
          "__split",
          staging / os.RelPath(output.directory),
          sortBy = frame.columns.toSeq
        )
        val rows = frame.count()
        output.name -> amalgam.export.Manifest.Stage(output.name, rows, (System.nanoTime() - started) / 1000000L)
      }
      val sourceNotices =
        sources.sources.map(s => s"- ${s.id}: ${s.license}; ${s.attribution}. ${s.licenseUrl}").mkString("\n")
      os.write(
        staging / "LICENSE.md",
        s"""# Amalgam graph data terms
        |
        |Apache-2.0 covers the code and original database compilation. It does not replace upstream content terms.
        |Retain the following source notices when redistributing these records.
        |
        |$sourceNotices
        |""".stripMargin
      )
      os.write(
        staging / "README.md",
        s"""# Amalgam
        |
        |A biomedical metaontology represented as nodes, edges, source-record provenance and model hierarchy.
        |Typed cross-references are not equivalence assertions. Inheritance edges use standardized predicates.
        |Source data retains its upstream terms; see LICENSE.md. This build is not a blanket Apache-2.0 relicensing.
        |
        |Biolink model: ${model.version}. Source manifest: ${sources.fingerprint}.
        |""".stripMargin
      )
      amalgam.export.Manifest.write(
        staging / "run_manifest.json",
        counts.map { case (_, stage) => stage },
        Map("model_version" -> model.version, "sources_fingerprint" -> sources.fingerprint) ++
          sources.sources.flatMap(s => Seq(s"${s.id}.sha256" -> s.sha256, s"${s.id}.license" -> s.license)).toMap
      )
      os.move(staging, out)
    } catch {
      case error: Exception =>
        os.remove.all(staging)
        throw error
    }
  }
}
