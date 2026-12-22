package amalgam

import amalgam.graph.GraphPipeline
import org.apache.spark.sql.functions._
import utest._

import java.io.ByteArrayOutputStream
import java.security.MessageDigest
import java.util.zip.GZIPOutputStream

/** End-to-end manifest-only ingest: raw bytes -> validated graph tables, with no legacy BABEL path. */
object GraphPipelineSuite extends TestSuite {
  private val spark = TestSupport.spark

  private def gzip(path: os.Path, text: String): Unit = {
    val stream = new GZIPOutputStream(java.nio.file.Files.newOutputStream(path.toNIO))
    try stream.write(text.getBytes(java.nio.charset.StandardCharsets.UTF_8))
    finally stream.close()
  }

  private def sha256(path: os.Path): String =
    MessageDigest.getInstance("SHA-256").digest(os.read.bytes(path)).map(b => f"$b%02x").mkString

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
      val encoded = "%06o".format(checksum).getBytes(java.nio.charset.StandardCharsets.US_ASCII)
      System.arraycopy(encoded, 0, header, 148, encoded.length)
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

  private def source(id: String, parser: String, prefix: String, path: os.Path, category: String, root: os.Path) =
    Seq(
      s"  - id: $id",
      s"    parser: $parser",
      s"    prefix: '$prefix'",
      "    url: https://example.org/data",
      s"    path: ${path.relativeTo(root)}",
      s"    category: $category",
      "    taxa: []",
      "    license: CC0-1.0",
      "    license_url: https://example.org/license",
      "    attribution: Example upstream",
      "    reviewed_on: '2026-10-29'",
      s"    sha256: ${sha256(path)}"
    ).mkString("\n")

  val tests = Tests {
    test("graph pipeline builds a validated graph exclusively from reviewed raw sources") {
      val root = os.temp.dir()
      try {
        val geneDir = root / "raw" / "ncbi_gene"; os.makeDir.all(geneDir)
        val geneInfo = geneDir / "gene_info.gz"
        val geneHeader = Seq(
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
        val geneRow = Seq(
          "9606",
          "1",
          "G6PC1",
          "-",
          "G6PC1|glucose-6-phosphatase",
          "Ensembl:ENSG00000169006",
          "17",
          "-",
          "glucose-6-phosphatase catalytic subunit 1",
          "protein-coding",
          "G6PC1",
          "glucose-6-phosphatase catalytic subunit 1",
          "O",
          "-",
          "20260101",
          "-"
        ).mkString("\t")
        gzip(geneInfo, geneHeader + "\n" + geneRow + "\n")
        val ensembl = geneDir / "gene2ensembl.gz"
        gzip(
          ensembl,
          "#tax_id\tGeneID\tEnsembl_gene_identifier\tRNA_nucleotide_accession.version\tEnsembl_rna_identifier\tprotein_accession.version\tEnsembl_protein_identifier\n9606\t1\tENSG00000169006\t-\t-\t-\t-\n"
        )
        val taxonomyDir = root / "raw" / "ncbi_taxonomy"; os.makeDir.all(taxonomyDir)
        val taxonomy = taxonomyDir / "taxdump.tar.gz"
        val taxonomyBytes = tar(
          Map(
            "names.dmp" -> "9606\t|\tHomo sapiens\t|\t|\tscientific name\t|\n1\t|\troot\t|\t|\tscientific name\t|\n",
            "nodes.dmp" -> "9606\t|\t1\t|\tspecies\t|\n1\t|\t1\t|\tno rank\t|\n"
          )
        )
        val taxonomyStream = new GZIPOutputStream(java.nio.file.Files.newOutputStream(taxonomy.toNIO))
        try taxonomyStream.write(taxonomyBytes)
        finally taxonomyStream.close()
        val clinvarDir = root / "raw" / "clinvar"; os.makeDir.all(clinvarDir)
        val clinvar = clinvarDir / "variant_summary.txt.gz"
        gzip(
          clinvar,
          "AlleleID\tType\tName\tGeneID\tRS# (dbSNP)\tAssembly\tVariationID\n1\tSNV\tNM_000001:c.1A>T\t1\t3\tGRCh38\t1\n"
        )
        val oboDir = root / "raw" / "obo"; os.makeDir.all(oboDir)
        val obo = oboDir / "test.obo"
        os.write(
          obo,
          "format-version: 1.4\n[Term]\nid: TEST:1\nname: parent\n[Term]\nid: TEST:2\nname: child\nis_a: TEST:1\n" +
            "relationship: only_in_taxon NCBITaxon:9606\nrelationship: only_in_taxon NCBITaxon:999999\n"
        )
        val sourcesYaml = root / "sources.yaml"
        os.write(
          sourcesYaml,
          "schema_version: 1\nsources:\n" + Seq(
            source("ncbi_gene_info", "ncbi_gene_info", "", geneInfo, "biolink:Gene", root),
            source("ncbi_gene_ensembl", "ncbi_gene_ensembl", "", ensembl, "biolink:Gene", root),
            source("ncbi_taxonomy", "ncbi_taxonomy", "", taxonomy, "biolink:OrganismTaxon", root),
            source("clinvar", "clinvar", "", clinvar, "biolink:SequenceVariant", root),
            source("test_obo", "obo", "TEST", obo, "biolink:Disease", root)
          ).mkString("\n")
        )
        val out = root / "graph"
        GraphPipeline.run(
          spark,
          root,
          out,
          sourcesYaml,
          TestSupport.resource("/config/graph.yaml"),
          TestSupport.resource("/config/model.yaml"),
          TestSupport.repoRoot / "config" / "predicates.yaml",
          TestSupport.resource("/config/ontology.yaml"),
          TestSupport.resource("/config/transforms.yaml"),
          TestSupport.resource("/config/text.yaml"),
          TestSupport.resource("/config/taxa.yaml"),
          licensePath = TestSupport.repoRoot / "LICENSE"
        )
        val parquet = os.walk(out).filter(path => os.isFile(path) && path.last.endsWith(".parquet"))
        assert(parquet.size == 31)
        assert(spark.read.parquet((out / "categories" / "categories.parquet").toString).count() == 19)
        assert(spark.read.parquet((out / "predicates" / "predicates.parquet").toString).count() == 28)
        assert(spark.read.parquet((out / "taxa" / "taxa.parquet").toString).count() == 1)
        val names = spark.read.parquet((out / "attributes" / "has-name.parquet").toString)
        assert(names.filter(col("VALUE") === "glucose-6-phosphatase catalytic subunit 1").count() == 1)
        val synonyms = spark.read.parquet((out / "attributes" / "has-synonym.parquet").toString)
        assert(synonyms.filter(col("VALUE") === "G6PC1" && col("L1") === "g6pc1").count() == 1)
        val taxonEdges = spark.read.parquet((out / "relations" / "in-taxon.parquet").toString)
        assert(taxonEdges.count() == 4)
        assert(taxonEdges.filter(col("OBJECT_ID").isNotNull).isEmpty)
        assert(taxonEdges.filter(col("TAXON_ID").isNull).isEmpty)
        val xrefs = spark.read.parquet((out / "relations" / "database-cross-reference.parquet").toString)
        assert(xrefs.count() == 2)
        assert(!os.exists(out / "nodes"))
        assert(!os.exists(out / "sources"))
        assert(os.read(out / "LICENSE.md").contains("PolyForm Noncommercial"))
        assert(os.read(out / "NOTICES.md").contains("Example upstream"))
      } finally os.remove.all(root)
    }
  }
}
