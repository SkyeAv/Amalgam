package amalgam

import amalgam.config.{GraphConfig, SourceManifest}
import amalgam.graph.{GraphSchemas, GraphSources}
import amalgam.source.{NcbiGeneGraph, NcbiTaxonomyGraph, OboSource}
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._
import utest._

import java.io.ByteArrayOutputStream
import java.util.zip.GZIPOutputStream

/** Raw fixtures exercise the actual gzip/tar boundaries, not only hand-built DataFrames. */
object RawSourceSuite extends TestSuite {
  private val spark = TestSupport.spark
  private val schemas = GraphSchemas.fromConfig(GraphConfig.load(TestSupport.resource("/config/graph.yaml")))

  private def declaration(id: String, parser: String, category: String, taxa: Seq[String] = Seq.empty) =
    SourceManifest.Source(
      id = id,
      parser = parser,
      prefix = if (parser == "obo") "TEST" else "",
      url = "https://example.org/data",
      path = "raw/data",
      category = category,
      taxa = taxa,
      license = "NCBI-No-Restrictions",
      licenseUrl = "https://example.org/license",
      attribution = "Example upstream",
      reviewedOn = "2026-10-29",
      sha256 = "a" * 64
    )

  private def gzipBytes(path: os.Path, bytes: Array[Byte]): Unit = {
    val stream = new GZIPOutputStream(java.nio.file.Files.newOutputStream(path.toNIO))
    try stream.write(bytes)
    finally stream.close()
  }

  private def gzip(path: os.Path, text: String): Unit =
    gzipBytes(path, text.getBytes(java.nio.charset.StandardCharsets.UTF_8))

  private def tar(files: Map[String, String]): Array[Byte] = {
    val out = new ByteArrayOutputStream()
    files.foreach { case (name, content) =>
      val header = new Array[Byte](512)
      val nameBytes = name.getBytes(java.nio.charset.StandardCharsets.US_ASCII)
      System.arraycopy(nameBytes, 0, header, 0, nameBytes.length)
      val size = "%011o".format(content.getBytes(java.nio.charset.StandardCharsets.UTF_8).length)
      System.arraycopy(size.getBytes(java.nio.charset.StandardCharsets.US_ASCII), 0, header, 124, size.length)
      java.util.Arrays.fill(header, 148, 156, ' '.toByte)
      val checksum = header.map(_ & 0xff).sum
      val encodedChecksum = "%06o".format(checksum).getBytes(java.nio.charset.StandardCharsets.US_ASCII)
      System.arraycopy(encodedChecksum, 0, header, 148, encodedChecksum.length)
      header(154) = 0
      header(155) = ' '.toByte
      out.write(header)
      val bytes = content.getBytes(java.nio.charset.StandardCharsets.UTF_8)
      out.write(bytes)
      out.write(new Array[Byte]((512 - bytes.length % 512) % 512))
    }
    out.write(new Array[Byte](1024))
    out.toByteArray
  }

  val tests = Tests {
    test("NCBI Gene reads pinned TSV headers and preserves double-prime names") {
      val dir = os.temp.dir()
      try {
        val info = dir / "gene_info.gz"
        val ensembl = dir / "gene2ensembl.gz"
        val header = Seq(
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
        ).mkString("\t")
        val row = Seq(
          "9606",
          "1",
          "U2B''",
          "-",
          "''cytochrome P450| family 1''|alias",
          "Ensembl:ENSG000001|HGNC:HGNC:5",
          "1",
          "-",
          "example",
          "protein-coding",
          "OFFICIAL",
          "cytochrome P450, family 1",
          "O",
          "-",
          "20260101",
          "-"
        ).mkString("\t")
        gzip(info, header + "\n" + row + "\n")
        gzip(
          ensembl,
          "#tax_id\tGeneID\tEnsembl_gene_identifier\tRNA_nucleotide_accession.version\tEnsembl_rna_identifier\tprotein_accession.version\tEnsembl_protein_identifier\n9606\t1\tENSG000001\t-\t-\t-\t-\n"
        )
        val projection = NcbiGeneGraph.project(
          NcbiGeneGraph.readGeneInfo(spark, info),
          NcbiGeneGraph.readEnsembl(spark, ensembl),
          declaration("ncbi_gene_info", "ncbi_gene_info", "biolink:Gene"),
          declaration("ncbi_gene_ensembl", "ncbi_gene_ensembl", "biolink:Gene")
        )
        GraphSchemas.require(projection, schemas)
        val node = projection.nodes.head()
        assert(node.getAs[String]("ID") == "NCBIGene:1")
        assert(node.getAs[String]("NAME") == "OFFICIAL")
        val names = node.getSeq[String](node.fieldIndex("SYNONYMS")).toSet
        assert(names.contains("U2B''") && names.contains("alias"))
        assert(!names.contains("family 1") && !names.contains("''cytochrome P450"))
        assert(projection.edges.count() == 3)
        assert(projection.provenance.count() == 2)
        assert(NcbiGeneGraph.xref("IMGT/GENE-DB:IGHV1") == "IMGT/GENE-DB:IGHV1")
        assertThrows[IllegalArgumentException](NcbiGeneGraph.xref("not a curie"))
        val wrongHeader = dir / "bad_gene_info.gz"
        gzip(wrongHeader, "GeneID\tSymbol\n1\tG6PC1\n")
        assertThrows[IllegalArgumentException](NcbiGeneGraph.readGeneInfo(spark, wrongHeader))
      } finally os.remove.all(dir)
    }

    test("NCBI taxdump streams scientific names and non-self parent hierarchy") {
      val dir = os.temp.dir()
      try {
        val file = dir / "taxdump.tar.gz"
        val bytes = tar(
          Map(
            "names.dmp" -> "9606\t|\tHomo sapiens\t|\t|\tscientific name\t|\n9606\t|\thuman\t|\t|\tcommon name\t|\n1\t|\troot\t|\t|\tscientific name\t|\n",
            "nodes.dmp" -> "9606\t|\t1\t|\tspecies\t|\n1\t|\t1\t|\tno rank\t|\n"
          )
        )
        gzipBytes(file, bytes)
        val projection = NcbiTaxonomyGraph.project(
          NcbiTaxonomyGraph.read(spark, file),
          declaration("ncbi_taxonomy", "ncbi_taxonomy", "biolink:OrganismTaxon")
        )
        GraphSchemas.require(projection, schemas)
        assert(projection.nodes.count() == 2)
        val human = projection.nodes.filter("ID = 'NCBITaxon:9606'").head()
        assert(human.getAs[String]("NAME") == "Homo sapiens")
        assert(human.getSeq[String](human.fieldIndex("SYNONYMS")).contains("human"))
        assert(projection.edges.count() == 1)
        assert(projection.edges.head().getAs[String]("OBJECT") == "NCBITaxon:1")
      } finally os.remove.all(dir)
    }

    test("taxdump rejects corrupt archives and missing required members") {
      val dir = os.temp.dir()
      try {
        val missing = dir / "missing.tar.gz"
        gzipBytes(missing, tar(Map("names.dmp" -> "1\\t|\\troot\\t|\\t|\\tscientific name\\t|\\n")))
        assertThrows[Exception](NcbiTaxonomyGraph.read(spark, missing).collect())
        val truncated = dir / "truncated.tar.gz"
        gzipBytes(truncated, new Array[Byte](100))
        assertThrows[Exception](NcbiTaxonomyGraph.read(spark, truncated).collect())
        val corrupt = dir / "corrupt.tar.gz"
        val bytes = tar(Map("names.dmp" -> "1\\t|\\troot\\t|\\t|\\tscientific name\\t|\\n"))
        bytes(124) = 'x'.toByte
        gzipBytes(corrupt, bytes)
        assertThrows[Exception](NcbiTaxonomyGraph.read(spark, corrupt).collect())
      } finally os.remove.all(dir)
    }

    test("graph schema row checks execute and reject null values") {
      val schema = StructType(schemas("edges").fields.map(_.copy(nullable = true)))
      val bad = spark.createDataFrame(
        spark.sparkContext.parallelize(
          Seq(
            Row(null, "biolink:subclass_of", "TEST:2", "is_a", Seq("test"), true)
          )
        ),
        schema
      )
      assertThrows[Exception](GraphSchemas.conform(bad, schemas("edges")).collect())
    }

    test("ClinVar graph projection keeps alleles and loci distinct with typed provenance") {
      val schema = StructType(
        Seq("AlleleID", "Type", "Name", "GeneID", "RS# (dbSNP)", "Assembly", "VariationID")
          .map(StructField(_, StringType, nullable = true))
      )
      val raw = spark.createDataFrame(
        spark.sparkContext.parallelize(
          Seq(
            Row("1", "SNV", "NM_000001:c.1A>T", "2", "3", "GRCh38", "1")
          )
        ),
        schema
      )
      val projection = GraphSources.clinvar(raw, declaration("clinvar", "clinvar", "biolink:SequenceVariant"))
      GraphSchemas.require(projection, schemas)
      assert(projection.nodes.count() == 2)
      assert(projection.edges.count() == 2)
      assert(projection.edges.select("PREDICATE").distinct().count() == 2)
      assert(projection.provenance.count() == 2)
    }

    test("OBO graph projection retains class hierarchy without making aliases equivalence edges") {
      val dir = os.temp.dir()
      try {
        val file = dir / "mini.obo"
        os.write(
          file,
          """format-version: 1.4
                         |[Term]
                         |id: TEST:1
                         |name: parent
                         |[Term]
                         |id: TEST:2
                         |name: child
                         |alt_id: TEST:old
                         |is_a: TEST:1
                         |""".stripMargin
        )
        val projection = GraphSources.obo(
          new OboSource(file, "TEST", "biolink:Disease"),
          declaration("test_obo", "obo", "biolink:Disease", Seq("NCBITaxon:9606")),
          spark,
          amalgam.model.PredicateMap.default
        )
        GraphSchemas.require(projection, schemas)
        assert(projection.nodes.count() == 2)
        assert(
          projection.nodes.select("TAXA").distinct().collect().map(_.getSeq[String](0).toList).toList ==
            List(List("NCBITaxon:9606"))
        )
        assert(projection.edges.count() == 1)
        assert(projection.edges.head().getAs[String]("PREDICATE") == "biolink:subclass_of")
        assert(projection.provenance.count() == 3)
      } finally os.remove.all(dir)
    }
  }
}
