package amalgam

import amalgam.model.{BiolinkModel, Hierarchy, PredicateMap}
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._
import utest._

/** Model inheritance and ontology closure must preserve semantics and terminate on bad graphs. */
object GraphModelSuite extends TestSuite {
  private val spark = TestSupport.spark

  val tests = Tests {
    test("pinned model exposes class and predicate inheritance, not arbitrary slots") {
      val mini = BiolinkModel.parse(os.read(TestSupport.resource("/model/mini.yaml")))
      assert(mini.version == "1.0.0")
      assert(mini.categories("biolink:Gene").parents == Seq("biolink:BiologicalEntity"))
      assert(mini.predicates("biolink:subclass_of").parents == Seq("biolink:related_to_at_concept_level"))
      assert(mini.isPredicate("biolink:part_of"))
      assert(!mini.isPredicate("biolink:name"))
      mini.requireCategory("biolink:Gene")
      assertThrows[IllegalArgumentException](mini.requireCategory("biolink:Missing"))
      assertThrows[IllegalArgumentException](mini.requirePredicate("biolink:name"))
      val pinned = BiolinkModel.loadPinned(TestSupport.resource("/config/model.yaml"))
      assert(pinned.version == "4.4.4")
      pinned.requirePredicate("biolink:subclass_of")
      pinned.requirePredicate("biolink:part_of")
    }

    test("model pin rejects content substitution and unknown model parents") {
      val dir = os.temp.dir()
      try {
        val cfg = dir / "model.yaml"
        os.write(cfg, os.read(TestSupport.resource("/config/model.yaml")))
        os.write(dir / "biolink-model-4.4.4.yaml", "version: 4.4.4\n")
        assertThrows[IllegalArgumentException](BiolinkModel.loadPinned(cfg))
        val bad = os.read(TestSupport.resource("/model/mini.yaml")).replace("is_a: entity", "is_a: missing")
        assertThrows[IllegalArgumentException](BiolinkModel.parse(bad))
      } finally os.remove.all(dir)
    }

    test("predicate mappings are explicit and reject unregistered external predicates") {
      val model = BiolinkModel.parse(os.read(TestSupport.resource("/model/mini.yaml")))
      val predicates = PredicateMap.load(TestSupport.resource("/config/predicates.yaml"), model)
      assert(predicates.normalize("is_a") == "biolink:subclass_of")
      assert(predicates.normalize("xref") == "oboInOwl:hasDbXref")
      assertThrows[IllegalArgumentException](predicates.normalize("related_to"))
      val invalid = os.read(TestSupport.resource("/config/predicates.yaml")).replace("biolink:part_of", "biolink:name")
      assertThrows[IllegalArgumentException](PredicateMap.parse(invalid, model))

      // The production map must validate against pinned Biolink 4.4.4 and match the test copy outside Biolink.
      val pinned = BiolinkModel.loadPinned(TestSupport.resource("/config/model.yaml"))
      val production = PredicateMap.load(TestSupport.repoRoot / "config" / "predicates.yaml", pinned)
      assert(production.normalize("disease_responds_to") == "biolink:treated_by")
      assert(production.normalize("has_material_basis_in_germline_mutation_in") == "RO:0004003")
      assert(production.isIgnored("excluded_subClassOf"))
      assert(production.external == predicates.external)
      assert(production.ignored == predicates.ignored)
      assert(production.iriPrefixes == predicates.iriPrefixes)
      assert(predicates.mappings.toSet.subsetOf(production.mappings.toSet))
      assert((production.mappings -- predicates.mappings.keySet).values.forall(_.startsWith("biolink:")))
      assert(production.resolveTarget("http://identifiers.org/hgnc/1100", strict = true).contains("HGNC:1100"))
      assert(production.resolveTarget("http://identifiers.org/ncbigene/None", strict = true).isEmpty)
      assert(production.resolveTarget("https://example.org/x", strict = false).isEmpty)
      assertThrows[IllegalArgumentException](production.resolveTarget("https://example.org/x", strict = true))
      val unusedExternal = os
        .read(TestSupport.repoRoot / "config" / "predicates.yaml")
        .replace("external_predicates:\n", "external_predicates:\n  - RO:9999999\n")
      assertThrows[IllegalArgumentException](PredicateMap.parse(unusedExternal, pinned))
      val ignoredAndMapped = os
        .read(TestSupport.repoRoot / "config" / "predicates.yaml")
        .replace("ignored_relations:\n", "ignored_relations:\n  - is_a\n")
      assertThrows[IllegalArgumentException](PredicateMap.parse(ignoredAndMapped, pinned))
    }

    test("closure preserves direct edges and derives only transitive inheritance") {
      val schema = StructType(
        Seq(
          StructField("subject", StringType, nullable = false),
          StructField("predicate", StringType, nullable = false),
          StructField("object", StringType, nullable = false),
          StructField("relation", StringType, nullable = false),
          StructField("sources", ArrayType(StringType, containsNull = false), nullable = false),
          StructField("direct", BooleanType, nullable = false)
        )
      )
      def frame(rows: Seq[Row]) = spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
      val direct = frame(
        Seq(
          Row("A:1", "biolink:subclass_of", "B:1", "is_a", Seq("test"), true),
          Row("B:1", "biolink:subclass_of", "C:1", "is_a", Seq("test"), true)
        )
      )
      val result = Hierarchy
        .closure(direct, maxDepth = 4)
        .collect()
        .map(r => (r.getString(0), r.getString(2), r.getBoolean(5)))
        .toSet
      assert(result == Set(("A:1", "B:1", true), ("B:1", "C:1", true), ("A:1", "C:1", false)))
      val cycle = frame(
        Seq(
          Row("A:1", "biolink:subclass_of", "B:1", "is_a", Seq("test"), true),
          Row("B:1", "biolink:subclass_of", "A:1", "is_a", Seq("test"), true)
        )
      )
      assertThrows[IllegalArgumentException](Hierarchy.closure(cycle, maxDepth = 4))
      assertThrows[IllegalArgumentException](Hierarchy.closure(direct, maxDepth = 1))
    }
  }
}
