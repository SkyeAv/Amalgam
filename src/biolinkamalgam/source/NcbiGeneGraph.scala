package biolinkamalgam.source

import biolinkamalgam.config.SourceManifest.Source
import biolinkamalgam.graph.GraphProjection
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Native NCBI Gene projection. It does not consume BABEL's mixed labels, synonyms or compendia. */
object NcbiGeneGraph {
  private val geneInfoFields = Seq(
    "#tax_id",
    "GeneID",
    "Symbol",
    "LocusTag",
    "Synonyms",
    "dbXrefs",
    "chromosome",
    "map_location",
    "description",
    "type_of_gene",
    "Symbol_from_nomenclature_authority",
    "Full_name_from_nomenclature_authority",
    "Nomenclature_status",
    "Other_designations",
    "Modification_date",
    "Feature_type"
  )
  private val ensemblFields = Seq(
    "#tax_id",
    "GeneID",
    "Ensembl_gene_identifier",
    "RNA_nucleotide_accession.version",
    "Ensembl_rna_identifier",
    "protein_accession.version",
    "Ensembl_protein_identifier"
  )
  private val geneInfoSchema = StructType(geneInfoFields.map(StructField(_, StringType, nullable = true)))
  private val ensemblSchema = StructType(ensemblFields.map(StructField(_, StringType, nullable = true)))

  private def read(spark: SparkSession, path: os.Path, schema: StructType, header: String): DataFrame = {
    val actual = spark.read.textFile(path.toString).head()
    require(actual == header, s"unexpected raw NCBI header in $path")
    spark.read
      .schema(schema)
      .option("header", "true")
      .option("sep", "\t")
      .option("quote", "\u0000")
      .option("nullValue", "-")
      .option("mode", "FAILFAST")
      .csv(path.toString)
  }

  def readGeneInfo(spark: SparkSession, path: os.Path): DataFrame =
    read(spark, path, geneInfoSchema, geneInfoFields.mkString("\t"))
  def readEnsembl(spark: SparkSession, path: os.Path): DataFrame =
    read(spark, path, ensemblSchema, ensemblFields.mkString("\t"))

  /** NCBI's doubled-prime quoting can shred comma-containing names into pipe fragments. */
  private[biolinkamalgam] def synonyms(value: String, fullName: String = ""): Seq[String] = {
    if (value == null) return Seq.empty
    val fragments = value.split("\\|", -1).toSeq.map(_.trim).filter(_.nonEmpty)
    if (!value.contains("''")) return fragments.distinct
    val marked = fragments.map(part => (part, part.startsWith("''"), part.endsWith("''")))
    val open = marked.exists { case (_, starts, ends) => starts && !ends }
    val shredded = if (open && fullName != null) fullName.split(",").toSeq.map(_.trim).toSet else Set.empty[String]
    marked.flatMap { case (part, starts, ends) =>
      if (starts && ends) Seq(part.substring(2, part.length - 2).trim).filter(_.nonEmpty)
      else if (starts || (ends && open) || (open && shredded.contains(part))) Seq.empty
      else Seq(part)
    }.distinct
  }

  private def positiveCurie(prefix: String, value: String): String = {
    require(value != null && value.matches("[1-9][0-9]*"), s"invalid $prefix identifier: $value")
    s"$prefix:$value"
  }

  private[biolinkamalgam] def xref(value: String): String = {
    val parts = if (value == null) "" else value.trim
    if (parts.startsWith("HGNC:HGNC:")) "HGNC:" + parts.substring(10)
    else if (parts.startsWith("MIM:")) "OMIM:" + parts.substring(4)
    else {
      require(parts.matches("[A-Za-z][A-Za-z0-9_./-]*:[^\\s]+"), s"invalid NCBI Gene xref: $value")
      parts
    }
  }

  def project(
      geneInfo: DataFrame,
      ensembl: DataFrame,
      geneSource: Source,
      ensemblSource: Source,
      predicates: biolinkamalgam.model.PredicateMap = biolinkamalgam.model.PredicateMap.default
  ): GraphProjection = {
    require(
      geneSource.parser == "ncbi_gene_info" && ensemblSource.parser == "ncbi_gene_ensembl",
      "incorrect NCBI Gene declarations"
    )
    val curie = udf((id: String) => positiveCurie("NCBIGene", id))
    val taxon = udf((id: String) => positiveCurie("NCBITaxon", id))
    val splitNames = udf((value: String, full: String) => synonyms(value, full))
    val splitXrefs = udf((value: String) =>
      if (value == null) Seq.empty else value.split("\\|").toSeq.map(_.trim).filter(_.nonEmpty).map(xref)
    )
    val valid = geneInfo
      .filter(!col("type_of_gene").isin("biological-region", "other", "unknown"))
      .withColumn("id", curie(col("GeneID")))
      .withColumn("taxon", taxon(col("#tax_id")))
      .withColumn("full", coalesce(col("Full_name_from_nomenclature_authority"), col("Other_designations")))
      .withColumn(
        "synonyms",
        array_distinct(
          flatten(
            array(
              splitNames(col("Synonyms"), col("full")),
              splitNames(col("Other_designations"), lit("")),
              splitNames(col("Full_name_from_nomenclature_authority"), lit("")),
              array(col("Symbol_from_nomenclature_authority"), col("Symbol"))
            )
          )
        )
      )
      .withColumn("synonyms", expr("filter(synonyms, value -> value is not null and length(value) > 0)"))
    val name = when(length(col("Symbol_from_nomenclature_authority")) > 0, col("Symbol_from_nomenclature_authority"))
      .when(length(col("Symbol")) > 0, col("Symbol"))
      .otherwise(element_at(sort_array(col("synonyms")), 1))
    val nodes = valid.select(
      col("id").as("ID"),
      lit(geneSource.category).as("CATEGORY"),
      name.as("NAME"),
      col("synonyms").as("SYNONYMS"),
      array(col("id")).as("IDENTIFIERS"),
      array(col("taxon")).as("TAXA"),
      array(lit(geneSource.id)).as("SOURCES")
    )
    val xrefEdges = valid
      .withColumn("xref", explode(splitXrefs(col("dbXrefs"))))
      .select(
        col("id").as("SUBJECT"),
        lit(predicates.normalize("NCBI_Gene_dbXrefs")).as("PREDICATE"),
        col("xref").as("OBJECT"),
        lit("NCBI_Gene_dbXrefs").as("RELATION"),
        array(lit(geneSource.id)).as("SOURCES"),
        lit(true).as("DIRECT")
      )
    val mapped = ensembl
      .withColumn("gene", curie(col("GeneID")))
      .withColumn("taxon", taxon(col("#tax_id")))
      .filter(col("Ensembl_gene_identifier").isNotNull)
    val ensemblEdges = mapped.select(
      col("gene").as("SUBJECT"),
      lit(predicates.normalize("gene2ensembl")).as("PREDICATE"),
      concat(lit("Ensembl:"), col("Ensembl_gene_identifier")).as("OBJECT"),
      lit("gene2ensembl").as("RELATION"),
      array(lit(ensemblSource.id)).as("SOURCES"),
      lit(true).as("DIRECT")
    )
    val provenance = valid
      .select(
        col("id").as("ID"),
        col("id").as("SOURCE_RECORD"),
        lit(geneSource.id).as("SOURCE"),
        lit(geneSource.license).as("SOURCE_LICENSE")
      )
      .unionByName(
        mapped.select(
          col("gene").as("ID"),
          col("gene").as("SOURCE_RECORD"),
          lit(ensemblSource.id).as("SOURCE"),
          lit(ensemblSource.license).as("SOURCE_LICENSE")
        )
      )
    GraphProjection(nodes, xrefEdges.unionByName(ensemblEdges).distinct(), provenance.distinct())
  }
}
