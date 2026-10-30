package amalgam

import amalgam.config.SourceManifest
import utest._

/** A missing license or hash must stop ingestion before restricted data reaches the graph. */
object SourceLicenseSuite extends TestSuite {
  private val checksum = "a" * 64
  private def entry(license: String) =
    s"""  - id: test_source
       |    parser: obo
       |    prefix: TEST
       |    url: https://example.org/releases/1/test.obo
       |    path: raw/test.obo
       |    category: biolink:Disease
       |    taxa: []
       |    license: $license
       |    license_url: https://example.org/license
       |    attribution: Test source authors
       |    reviewed_on: '2026-10-29'
       |    sha256: $checksum
       |""".stripMargin

  private def document(license: String = "CC0-1.0") = "schema_version: 1\nsources:\n" + entry(license)

  val tests = Tests {
    test("approved sources bind identity, provenance and content hash") {
      val manifest = SourceManifest.parse(document())
      assert(manifest.sources.head.id == "test_source")
      assert(manifest.sources.head.category == "biolink:Disease")
      assert(manifest.sources.head.taxa.isEmpty)
      assert(manifest.fingerprint.matches("[a-f0-9]{64}"))
      val checkedIn = SourceManifest.load(TestSupport.resource("/config/sources.yaml"))
      assert(
        os.read(TestSupport.resource("/config/sources.yaml")) == os.read(
          TestSupport.repoRoot / "config" / "sources.yaml"
        )
      )
      assert(checkedIn.sources.size == 21)
      assert(
        checkedIn.sources.map(_.id).take(4) == Seq("ncbi_gene_info", "ncbi_gene_ensembl", "ncbi_taxonomy", "clinvar")
      )
      assert(
        checkedIn.sources
          .drop(4)
          .forall(source => source.parser == "obo" && source.id == s"obo_${source.prefix.toLowerCase}")
      )
      assert(checkedIn.sources.map(_.sha256).distinct.size == checkedIn.sources.size)
      assert(!checkedIn.sources.exists(source => Set("GTDB", "HP", "GARD").contains(source.prefix)))
    }

    test("raw inventory verifies every hash and rejects missing or undeclared files") {
      val dir = os.temp.dir()
      try {
        val file = dir / "raw" / "test.obo"
        os.makeDir.all(file / os.up)
        os.write(file, "abc")
        val manifest = SourceManifest.parse(
          document().replace(checksum, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
        )
        manifest.verifyFiles(dir)
        os.write.over(file, "changed")
        assertThrows[IllegalArgumentException](manifest.verifyFiles(dir))
        os.write.over(file, "abc")
        os.write(dir / "raw" / "unapproved.obo", "bad")
        assertThrows[IllegalArgumentException](manifest.verifyFiles(dir))
      } finally os.remove.all(dir)
    }

    test("noncommercial, share-alike, restricted and unknown licenses fail closed") {
      Seq("CC-BY-NC-4.0", "CC-BY-SA-4.0", "UMLS", "unknown", "").foreach { license =>
        assertThrows[IllegalArgumentException](SourceManifest.parse(document(license)))
      }
    }

    test("strict source types, keys, paths, URLs and dates reject malformed declarations") {
      val invalid = Seq(
        document().replace("schema_version: 1", "schema_version: 2"),
        document() + "unexpected: true\n",
        document().replace("    taxa: []", "    taxa: none\n"),
        document().replace("    sha256: " + checksum, "    sha256: latest\n"),
        document().replace("https://example.org/releases", "http://example.org/releases"),
        document().replace("raw/test.obo", "../test.obo"),
        document().replace("'2026-10-29'", "'not-a-date'"),
        document().replace("parser: obo", "parser: python"),
        document().replace("    prefix: TEST", "    prefix: 1bad"),
        document().replace("category: biolink:Disease", "category: disease")
      )
      invalid.foreach(yaml => assertThrows[IllegalArgumentException](SourceManifest.parse(yaml)))
    }

    test("duplicate source identities and unsafe taxon identifiers fail") {
      assertThrows[IllegalArgumentException](SourceManifest.parse(document() + entry("CC-BY-4.0")))
      assertThrows[IllegalArgumentException](
        SourceManifest.parse(document().replace("taxa: []", "taxa: [human]"))
      )
    }
  }
}
