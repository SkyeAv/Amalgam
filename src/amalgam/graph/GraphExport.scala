package amalgam.graph

import amalgam.config.{GraphConfig, OntologyConfig, SourceManifest, TextConfig, TransformConfig}
import amalgam.export.{Manifest, Parquet, Tsv}
import org.apache.spark.sql.functions._

/** Fresh-run compact export is staged beside its destination. Existing outputs are never overwritten. */
object GraphExport {
  def write(
      graph: GraphProjection,
      config: GraphConfig.Config,
      sources: SourceManifest.Manifest,
      ontology: OntologyConfig.Config,
      transforms: TransformConfig.Config,
      text: TextConfig.Config,
      out: os.Path,
      requireComplete: Boolean = false,
      licensePath: os.Path = os.Path("LICENSE", os.pwd)
  ): Unit = {
    require(!os.exists(out), s"graph output already exists: $out")
    require(config.vertexId.namespace == VertexIds.Namespace.toString, "graph UUID namespace differs from VertexIds")
    val staging = out / os.up / s".${out.last}.staging"
    require(!os.exists(staging), s"graph staging already exists: $staging")
    os.makeDir.all(staging)
    try {
      val compact = GraphCompact(graph, sources, ontology, transforms, text)
      require(compact.categories.count() == 19, "category dictionary must contain exactly 19 rows")
      require(compact.predicates.count() == 28, "predicate dictionary must contain exactly 28 rows")
      if (requireComplete) require(compact.taxa.count() == 25, "production graph must contain exactly 25 taxa")

      val schemas = GraphSchemas.fromConfig(config)
      val frames = Map(
        "relations" -> compact.relations,
        "attributes" -> compact.attributes,
        "categories" -> compact.categories,
        "predicates" -> compact.predicates,
        "taxa" -> compact.taxa
      ).map { case (name, frame) =>
        val projected = frame.select(schemas(name).fieldNames.map(col).toIndexedSeq: _*)
        name -> GraphSchemas.conform(projected, schemas(name))
      }

      writePredicateSplits(
        frames("relations"),
        ontology.predicates.filter(_.kind == "relation"),
        staging / "relations"
      )
      writePredicateSplits(
        frames("attributes"),
        ontology.predicates.filter(_.kind == "attribute"),
        staging / "attributes"
      )
      Parquet.writeSingleFile(frames("categories"), staging / "categories" / "categories.parquet")
      Parquet.writeSingleFile(frames("predicates"), staging / "predicates" / "predicates.parquet")
      Parquet.writeSingleFile(frames("taxa"), staging / "taxa" / "taxa.parquet")

      val expectedParquet = ontology.predicates.size + 3
      val actualParquet = os.walk(staging).count(path => os.isFile(path) && path.last.endsWith(".parquet"))
      require(actualParquet == expectedParquet, s"expected $expectedParquet parquet files, found $actualParquet")

      Tsv.writeSingleFile(
        compact.vertices.select("VERTEX_ID", "KIND", "KEY", "NAME").orderBy("KIND", "KEY"),
        staging / "vertex-ids.tsv"
      )
      Tsv.writeSingleFile(
        compact.conflicts.orderBy("LEVEL", "CATEGORY", "TAXON", "NAME_KEY"),
        staging / "conflicts.tsv"
      )

      require(os.isFile(licensePath), s"full PolyForm Noncommercial LICENSE is missing: $licensePath")
      os.copy(licensePath, staging / "LICENSE.md")
      val notices = sources.sources
        .map(source => s"- ${source.id}: ${source.license}; ${source.attribution}. ${source.licenseUrl}")
        .mkString("# Upstream notices\n\n", "\n", "\n")
      os.write(staging / "NOTICES.md", notices)
      os.write(
        staging / "README.md",
        """# Amalgam
          |
          |Edge-first biomedical metaontology for TigerGraph, built from SHA-256-pinned raw sources.
          |
          |The complete graph is licensed under PolyForm Noncommercial 1.0.0. See LICENSE.md.
          |Upstream notices are preserved separately in NOTICES.md. Cross-references are not equivalence assertions.
          |
          |## Tables
          |
          |- relations: vertex-to-vertex edges, partitioned by kebab-case predicate.
          |- attributes: literal name, synonym and definition edges.
          |- categories: 19 category definitions with UUID vertices.
          |- predicates: 25 relation and 3 attribute predicates.
          |- taxa: the first 25 taxa from Tablassert's ordered experimental_taxa.yaml allowlist.
          |
          |Physical filenames use kebab-case. Hugging Face split names replace hyphens with underscores.
          |There is no nodes parquet and no source/licensing parquet. vertex-ids.tsv records the deterministic
          |UUID-to-canonical-key mapping; conflicts.tsv records synonym arbitration losses.
          |""".stripMargin
      )
      val counts = frames.toSeq.sortBy(_._1).map { case (name, frame) => (name, frame.count()) }
      Manifest.write(
        staging / "run_manifest.json",
        counts.map { case (name, rows) => Manifest.Stage(name, rows, 0L) },
        Map(
          "model_version" -> ontology.modelVersion,
          "taxa_selection" -> transforms.selectedTaxa.mkString(","),
          "sources_fingerprint" -> sources.fingerprint,
          "uuid_namespace" -> VertexIds.Namespace.toString,
          "vertices" -> compact.audit.vertices.toString,
          "gate_drops" -> compact.audit.gateDrops.toString,
          "arbitration_losses" -> compact.audit.arbitrationLosses.toString,
          "preferred_name_fallbacks" -> compact.audit.preferredNameFallbacks.toString,
          "multi_taxon_gene_drops" -> compact.audit.multiTaxonGeneDrops.toString
        ) ++ sources.sources.flatMap(s => Seq(s"${s.id}.sha256" -> s.sha256, s"${s.id}.license" -> s.license)).toMap
      )
      os.move(staging, out)
    } catch {
      case error: Exception =>
        os.remove.all(staging)
        throw error
    }
  }

  private def writePredicateSplits(
      frame: org.apache.spark.sql.DataFrame,
      expected: Seq[OntologyConfig.Predicate],
      directory: os.Path
  ): Unit = {
    val namesById = expected.map(predicate => s"p${predicate.id}" -> predicate.name).toMap
    val written = Parquet
      .writePartitioned(
        frame.withColumn("SPLIT_ID", concat(lit("p"), col("PREDICATE_ID"))),
        "SPLIT_ID",
        directory,
        sortBy = Seq("SUBJECT_ID", "PREDICATE_ID", "OBJECT_ID", "CATEGORY_ID", "TAXON_ID", "VALUE", "L1", "L2")
          .filter(frame.columns.contains)
      )
      .toSet
    written.foreach { id =>
      val name = namesById.getOrElse(id, throw new IllegalArgumentException(s"unexpected predicate partition: $id"))
      os.move(directory / s"$id.parquet", directory / s"$name.parquet")
      os.remove(directory / s".$id.parquet.crc", checkExists = false)
    }
    expected.filterNot(predicate => written(s"p${predicate.id}")).sortBy(_.name).foreach { predicate =>
      Parquet.writeSingleFile(
        frame.filter(col("PREDICATE_ID") === predicate.id),
        directory / s"${predicate.name}.parquet"
      )
    }
  }
}
