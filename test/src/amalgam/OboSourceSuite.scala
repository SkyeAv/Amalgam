package amalgam

import amalgam.source.{OboSource, OboTerms}
import utest._

/** EXACT synonyms and alt_ids are equivalence; BROAD/NARROW/RELATED are not. Obsolete terms and foreign-prefix terms
  * never enter the dataset.
  */
object OboSourceSuite extends TestSuite {
  private val spark = TestSupport.spark
  private val obo = TestSupport.resource("/obo/mini.obo")

  val tests = Tests {
    test("parser takes EXACT synonyms, alt_ids and names; skips obsolete, broad and related") {
      val terms = OboTerms.parseTerms(os.read.lines(obo).iterator, _ => true).toSeq
      assert(terms.map(_.id) == Seq("TEST:0000001", "TEST:0000002", "FOREIGN:0000003", "TEST:0000004", "TEST:0000005"))
      val t1 = terms.head
      assert(t1.exact == Seq("test process exact variant"))
      assert(t1.altIds == Seq("TEST:9000001"))
      assert(!t1.obsolete)
      val obsolete = terms(1)
      assert(obsolete.obsolete && obsolete.replacedBy == Seq("TEST:0000003"))
      assert(terms(3).name.isEmpty)
    }

    test("source keeps own-prefix active terms and drops foreign imports") {
      val cliques = new OboSource(obo, "TEST", "biolink:PhenotypicFeature").transform(
        new OboSource(obo, "TEST", "biolink:PhenotypicFeature").read(spark, obo)
      )
      val byLeader = cliques
        .select("leader", "preferred_name", "names", "category")
        .collect()
        .map(r => r.getString(0) -> r)
        .toMap
      assert(byLeader.keySet == Set("TEST:0000001", "TEST:0000004", "TEST:0000005"))
      val names = byLeader("TEST:0000001").getSeq[String](2).toSet
      assert(names == Set("test process", "test process exact variant", "TEST:9000001"))
      assert(!names.exists(_.contains("broad")))
      assert(!names.exists(_.contains("related")))
      assert(byLeader("TEST:0000005").getString(1) == "escaped characters  colon:")
      assert(byLeader.forall(_._2.getString(3) == "biolink:PhenotypicFeature"))
      assert(cliques.filter(org.apache.spark.sql.functions.col("preferred_name").isNull).count() == 0)
    }

    test("ontology parents and relationships become standardized graph assertions") {
      val text = """format-version: 1.4
                   |[Term]
                   |id: TEST:7
                   |name: child
                   |is_a: TEST:1 ! parent
                   |relationship: part_of TEST:2
                   |relationship: BFO:0000050 TEST:3
                   |""".stripMargin
      val dir = os.temp.dir()
      try {
        val file = dir / "test.obo"
        os.write(file, text)
        val source = new OboSource(file, "TEST", "biolink:PhenotypicFeature")
        val rows = source
          .graphEdges(spark, amalgam.model.PredicateMap.default)
          .collect()
          .map(r => (r.getString(1), r.getString(2), r.getString(3)))
          .toSet
        assert(
          rows == Set(
            ("biolink:subclass_of", "TEST:1", "is_a"),
            ("biolink:part_of", "TEST:2", "part_of"),
            ("biolink:part_of", "TEST:3", "BFO:0000050")
          )
        )
      } finally os.remove.all(dir)
    }

    test("real-release relation shapes: ignored annotations, IRI genes, foreign stanzas, quoted replacements") {
      val model = amalgam.model.BiolinkModel.parse(os.read(TestSupport.resource("/model/mini.yaml")))
      val predicates = amalgam.model.PredicateMap.load(TestSupport.resource("/config/predicates.yaml"), model)
      val text = """format-version: 1.2
                   |[Term]
                   |id: IAO:8000018
                   |relationship: seeAlso 6.2
                   |[Term]
                   |id: TEST:1
                   |name: disease
                   |is_a: TEST:0
                   |relationship: excluded_subClassOf TEST:9
                   |relationship: curated_content_resource https://example.org/kb/TEST:1
                   |relationship: has_material_basis_in_germline_mutation_in http://identifiers.org/hgnc/1100
                   |relationship: has_material_basis_in_germline_mutation_in http://identifiers.org/ncbigene/None
                   |relationship: disease_triggers TEST:3
                   |xref: https://example.org/page
                   |xref: OMIM:100100
                   |[Term]
                   |id: TEST:2
                   |is_obsolete: true
                   |replaced_by: 'TEST:1'
                   |""".stripMargin
      val dir = os.temp.dir()
      try {
        val file = dir / "test.obo"
        os.write(file, text)
        val rows = new OboSource(file, "TEST", "biolink:Disease")
          .graphEdges(spark, predicates)
          .collect()
          .map(r => (r.getString(0), r.getString(1), r.getString(2), r.getString(3)))
          .toSet
        assert(
          rows == Set(
            ("TEST:1", "biolink:subclass_of", "TEST:0", "is_a"),
            ("TEST:1", "RO:0004003", "HGNC:1100", "has_material_basis_in_germline_mutation_in"),
            ("TEST:1", "MONDO:disease_triggers", "TEST:3", "disease_triggers"),
            ("TEST:1", "oboInOwl:hasDbXref", "OMIM:100100", "xref"),
            ("TEST:2", "IAO:0100001", "TEST:1", "replaced_by")
          )
        )
        // excluded_subClassOf is a negative assertion and must never surface as subclass_of TEST:9.
        assert(!rows.exists(_._3 == "TEST:9"))
        val auditSource = new OboSource(file, "TEST", "biolink:Disease")
        val dropped = auditSource
          .droppedRelationshipTargets(auditSource.terms(spark), predicates)
          .collect()
          .map(r => (r.getString(0), r.getString(1), r.getString(2)))
          .toSet
        assert(
          dropped == Set(
            ("TEST:1", "has_material_basis_in_germline_mutation_in", "http://identifiers.org/ncbigene/None")
          )
        )
        // Parent IRIs fail closed on own terms; trailing {source="https://..."} modifiers are stripped and harmless.
        val withModifier = OboTerms
          .parseTerms(
            "[Term]\nid: TEST:10\nis_a: TEST:1 {source=\"https://orcid.org/0000\"} ! parent\n".linesIterator,
            _.startsWith("TEST:")
          )
          .next()
        assert(withModifier.isA == Seq("TEST:1"))
        assertThrows[IllegalArgumentException](
          OboTerms
            .parseTerms(
              "[Term]\nid: TEST:11\nis_a: http://identifiers.org/ncbigene/None\n".linesIterator,
              _.startsWith("TEST:")
            )
            .toList
        )
        // IRI replacements are not CURIEs: warned and skipped, never shipped raw.
        val iriReplacement = OboTerms
          .parseTerms(
            "[Term]\nid: TEST:12\nis_obsolete: true\nreplaced_by: http://purl.obolibrary.org/obo/FOODON_00001002\n".linesIterator,
            _.startsWith("TEST:")
          )
          .next()
        assert(iriReplacement.replacedBy.isEmpty)
        // An id-less stanza cannot be classified as foreign, so it fails closed.
        assertThrows[IllegalArgumentException](
          OboTerms.parseTerms("[Term]\nname: no id\n".linesIterator, _.startsWith("TEST:")).toList
        )

        val undeclared = dir / "undeclared.obo"
        os.write(
          undeclared,
          "format-version: 1.2\n[Term]\nid: TEST:5\nrelationship: disease_triggers http://example.org/x/1\n"
        )
        assertThrows[org.apache.spark.SparkException](
          new OboSource(undeclared, "TEST", "biolink:Disease").graphEdges(spark, predicates).count()
        )
        val ownMalformed = dir / "own.obo"
        os.write(ownMalformed, "format-version: 1.2\n[Term]\nid: TEST:6\nrelationship: seeAlso 6.2\n")
        assertThrows[org.apache.spark.SparkException](
          new OboSource(ownMalformed, "TEST", "biolink:Disease").terms(spark).count()
        )
        // Foreign imports with duplicate names or bad parents are skipped; the same defect on an own term fails.
        val foreign = "[Term]\nid: GO:1\nname: a\nname: b\nis_a: bad\nsynonym: unquoted EXACT []\n"
        val tolerated =
          OboTerms.parseTerms((foreign + "[Term]\nid: TEST:8\nname: ok\n").linesIterator, _.startsWith("TEST:"))
        assert(tolerated.map(_.id).toList == List("TEST:8"))
        assertThrows[IllegalArgumentException](
          OboTerms.parseTerms(foreign.replace("GO:1", "TEST:9").linesIterator, _.startsWith("TEST:")).toList
        )
      } finally os.remove.all(dir)
    }

    test("malformed upstream alt ids are warned and skipped, without discarding the term") {
      val term = OboTerms
        .parseTerms(
          Iterator("[Term]", "id: TEST:1", "name: valid label", "alt_id: curators", "alt_id: TEST:2"),
          _ => true
        )
        .next()
      assert(term.name.contains("valid label"))
      assert(term.altIds == Seq("TEST:2"))
    }

    test("non-OBO files and invalid prefixes fail loudly") {
      val dir = os.temp.dir()
      try {
        val bad = dir / "bad.obo"
        os.write(bad, "hello world\n")
        assertThrows[org.apache.spark.SparkException](
          new OboSource(bad, "TEST", "biolink:NamedThing").read(spark, bad).count()
        )
        val headerOnly = dir / "header.obo"
        os.write(headerOnly, "format-version: 1.4\n")
        assertThrows[org.apache.spark.SparkException](
          new OboSource(headerOnly, "TEST", "biolink:NamedThing").read(spark, headerOnly).count()
        )
        assertThrows[IllegalArgumentException](new OboSource(obo, "1bad", "biolink:NamedThing"))
      } finally os.remove.all(dir)
    }
    test("quoted punctuation, escaped backslashes and gzip preserve original strings") {
      val text = """[Term]
                   |id: TEST:99
                   |name: punctuation
                   |synonym: "keep ! {braces} \"quote\"" EXACT [X:1 "citation"] ! trailing comment
                   |synonym: "literal \\n text" EXACT []
                   |""".stripMargin
      val term = OboTerms.parseTerms(text.linesIterator, _ => true).next()
      assert(term.exact.head == "keep ! {braces} \"quote\"")
      assert(term.exact(1) == "literal \\n text")
      val dir = os.temp.dir()
      try {
        val gz = dir / "test.obo.gz"
        val out = new java.util.zip.GZIPOutputStream(java.nio.file.Files.newOutputStream(gz.toNIO))
        try out.write(os.read.bytes(obo))
        finally out.close()
        val source = new OboSource(gz, "TEST", "biolink:PhenotypicFeature", Seq("NCBITaxon:9606"))
        val rows = source.transform(source.read(spark, gz))
        assert(rows.count() == 3)
        assert(rows.select("taxa").head().getSeq[String](0) == Seq("NCBITaxon:9606"))
      } finally os.remove.all(dir)
    }

    test("registry binds one reviewed source per ontology file and fails on gaps") {
      val dir = os.temp.dir()
      try {
        os.copy(obo, dir / "test.obo")
        val cfg = dir / "obo_sources.yaml"
        os.write(
          cfg,
          """ontologies:
                          |  - prefix: TEST
                          |    url: http://example.org/test.obo
                          |    category: biolink:PhenotypicFeature
                          |    license: CC-BY-4.0
                          |    taxa: []
                          |""".stripMargin
        )
        val entries = amalgam.source.OboRegistry.entries(cfg)
        assert(entries.map(_.prefix) == Seq("TEST"))
        val sources = amalgam.source.OboRegistry.sources(dir, entries)
        assert(sources.map(_.name) == Seq("obo:TEST"))
        os.copy(obo, dir / "test.obo.gz")
        assertThrows[IllegalArgumentException](amalgam.source.OboRegistry.sources(dir, entries))
        os.remove(dir / "test.obo.gz")
        os.write(
          dir / "duplicate.yaml",
          os.read(cfg) + "  - prefix: test\n    url: http://example.org/2.obo\n" +
            "    category: biolink:PhenotypicFeature\n    license: CC0-1.0\n    taxa: []\n"
        )
        assertThrows[IllegalArgumentException](amalgam.source.OboRegistry.entries(dir / "duplicate.yaml"))
        os.remove(dir / "test.obo")
        assertThrows[IllegalArgumentException](amalgam.source.OboRegistry.sources(dir, entries))
        os.write(dir / "bad.yaml", "ontologies:\n  - prefix: X\n    bogus: 1\n")
        assertThrows[IllegalArgumentException](amalgam.source.OboRegistry.entries(dir / "bad.yaml"))
      } finally os.remove.all(dir)
    }
  }
}
