package amalgam

import amalgam.config.{OntologyConfig, TransformConfig}
import amalgam.model.{BiolinkModel, PredicateMap}
import utest._

object GraphPolicySuite extends TestSuite {
  private val root = TestSupport.repoRoot / "config"
  private val model = BiolinkModel.loadPinned(root / "model.yaml")
  private val source = PredicateMap.load(root / "predicates.yaml", model)
  private val ontology = OntologyConfig.load(root / "ontology.yaml", model)
  private val transforms = TransformConfig.load(root / "transforms.yaml", root / "taxa.yaml", source, ontology)

  val tests = Tests {
    test("ontology has exact dictionaries and valid parents") {
      assert(ontology.categories.size == 19)
      assert(ontology.predicates.size == 28)
      assert(ontology.predicates.count(_.kind == "relation") == 25)
      assert(ontology.predicates.count(_.kind == "attribute") == 3)
      assert(ontology.categoryId("biolink:Disease") == 10)
      assert(ontology.predicateByName("has-name").parent.contains("related-to"))
      assert(!ontology.predicateByName("related-to").parent.isDefined)
    }

    test("all 59 normalized source predicates map exactly once") {
      assert(transforms.rules.size == 59)
      assert(transforms.rules.keySet == source.mappings.values.toSet)
      assert(transforms.target("biolink:subclass_of") == "subclass-of")
      assert(transforms.target("biolink:has_part") == "part-of")
      assert(transforms.reverse("biolink:has_part"))
      assert(!transforms.reverse("biolink:part_of"))
      assert(transforms.target("RO:0002087") == "precedes")
      assert(transforms.reverse("RO:0002087"))
      assertThrows[IllegalArgumentException](transforms.target("unknown:predicate"))
    }

    test("taxon selection preserves the Tablassert YAML ranks") {
      // Dictionary IDs are a public contract: raw NCBI Gene frequencies must never reorder this reviewed allowlist.
      val expected = Seq(
        "NCBITaxon:9606",
        "NCBITaxon:10090",
        "NCBITaxon:9913",
        "NCBITaxon:559292",
        "NCBITaxon:3702",
        "NCBITaxon:185431",
        "NCBITaxon:69293",
        "NCBITaxon:7227",
        "NCBITaxon:208964",
        "NCBITaxon:386585",
        "NCBITaxon:1069680",
        "NCBITaxon:4896",
        "NCBITaxon:1186058",
        "NCBITaxon:8030",
        "NCBITaxon:77519",
        "NCBITaxon:1094350",
        "NCBITaxon:8260",
        "NCBITaxon:76775",
        "NCBITaxon:1567544",
        "NCBITaxon:296543",
        "NCBITaxon:1518534",
        "NCBITaxon:8078",
        "NCBITaxon:375899",
        "NCBITaxon:68895",
        "NCBITaxon:2492962"
      )
      assert(transforms.selectedTaxa == expected)
      assert(transforms.selectedTaxa == amalgam.config.Config.loadOrderedTaxonAllowlist(root / "taxa.yaml").take(25))
      assertThrows[IllegalArgumentException](
        TransformConfig.parse(os.read(root / "transforms.yaml"), ontology, Seq.empty)
      )
      assertThrows[IllegalArgumentException](
        TransformConfig.parse(os.read(root / "transforms.yaml"), ontology, Seq("NCBITaxon:9606", "NCBITaxon:9606"))
      )
    }

    test("strict configs reject duplicates, unknown parents and missing mappings") {
      val ontologyText = os.read(root / "ontology.yaml")
      assertThrows[IllegalArgumentException](OntologyConfig.parse(ontologyText + "unknown: true\n"))
      assertThrows[IllegalArgumentException](
        OntologyConfig.parse(ontologyText.replace("parent: BiologicalEntity", "parent: Missing"))
      )
      val transformText = os.read(root / "transforms.yaml")
      assertThrows[IllegalArgumentException](
        TransformConfig.parse(transformText + "unknown: true\n", ontology, transforms.selectedTaxa)
      )
      assertThrows[IllegalArgumentException](
        TransformConfig.parse(
          transformText.replace("to: derives-from", "to: missing"),
          ontology,
          transforms.selectedTaxa
        )
      )
      assertThrows[IllegalArgumentException](
        TransformConfig.parse(
          transformText.replace("name: realized-in }", "name: occurs-at }"),
          ontology,
          transforms.selectedTaxa
        )
      )
    }
  }
}
