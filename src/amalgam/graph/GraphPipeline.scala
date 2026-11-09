package amalgam.graph

import amalgam.config.{GraphConfig, OntologyConfig, SourceManifest, TextConfig, TransformConfig}
import amalgam.model.{BiolinkModel, PredicateMap}
import amalgam.source.{ClinVarSource, NcbiGeneGraph, NcbiTaxonomyGraph, OboSource}
import org.apache.spark.sql.SparkSession

/** Separate manifest-only ingest. Legacy BABEL/GTDB readers cannot enter this pipeline. */
object GraphPipeline {
  def run(
      spark: SparkSession,
      rawRoot: os.Path,
      out: os.Path,
      sourcePath: os.Path,
      graphPath: os.Path,
      modelPath: os.Path,
      predicatePath: os.Path,
      ontologyPath: os.Path,
      transformPath: os.Path,
      textPath: os.Path,
      taxaPath: os.Path,
      requireComplete: Boolean = false,
      licensePath: os.Path = os.Path("LICENSE", os.pwd)
  ): Unit = {
    require(!os.exists(out), s"graph output already exists: $out")
    val sources = SourceManifest.load(sourcePath)
    val config = GraphConfig.load(graphPath)
    val model = BiolinkModel.loadPinned(modelPath)
    val predicates = PredicateMap.load(predicatePath, model)
    val ontology = OntologyConfig.load(ontologyPath, model)
    val transforms = TransformConfig.load(transformPath, taxaPath, predicates, ontology)
    val text = TextConfig.load(textPath)
    sources.sources.foreach(source => model.requireCategory(source.category))
    sources.verifyFiles(rawRoot)
    def file(source: SourceManifest.Source): os.Path = rawRoot / os.RelPath(source.path)
    val geneInfo = sources.sources.filter(_.parser == "ncbi_gene_info")
    val ensembl = sources.sources.filter(_.parser == "ncbi_gene_ensembl")
    require(geneInfo.size <= 1 && ensembl.size <= 1, "ambiguous NCBI Gene source declarations")
    require(geneInfo.nonEmpty == ensembl.nonEmpty, "NCBI Gene requires both gene_info and gene2ensembl")
    geneInfo.headOption.foreach(source =>
      require(ensembl.head.category == source.category, "NCBI Gene declarations disagree on category")
    )
    val genes = geneInfo.headOption.map { source =>
      val mapping = ensembl.head
      NcbiGeneGraph.project(
        NcbiGeneGraph.readGeneInfo(spark, file(source)),
        NcbiGeneGraph.readEnsembl(spark, file(mapping)),
        source,
        mapping,
        predicates
      )
    }.toSeq
    val remaining = sources.sources
      .filterNot(source => source.parser == "ncbi_gene_info" || source.parser == "ncbi_gene_ensembl")
      .map { source =>
        source.parser match {
          case "ncbi_taxonomy" =>
            NcbiTaxonomyGraph.project(NcbiTaxonomyGraph.read(spark, file(source)), source, predicates)
          case "clinvar" => GraphSources.clinvar(ClinVarSource.readSummary(spark, file(source)), source, predicates)
          case "obo" =>
            GraphSources
              .obo(new OboSource(file(source), source.prefix, source.category, source.taxa), source, spark, predicates)
          case other => throw new IllegalArgumentException(s"unsupported graph parser: $other")
        }
      }
    val graph = GraphAssembly(genes ++ remaining, sources)
    GraphValidate(graph, config, sources, model, predicates)
    GraphExport.write(graph, config, sources, ontology, transforms, text, out, requireComplete, licensePath)
  }
}
