package amalgam

import amalgam.config.{GraphConfig, SourceManifest}
import amalgam.graph.{GraphProjection, GraphSchemas, GraphValidate}
import amalgam.model.{BiolinkModel, PredicateMap}
import org.apache.spark.sql.Row
import org.apache.spark.sql.functions._
import utest._

/** Invalid graph references must stop publication even when parquet itself is readable. */
object GraphValidateSuite extends TestSuite {
  private val spark = TestSupport.spark
  val config: GraphConfig.Config = GraphConfig.load(TestSupport.resource("/config/graph.yaml"))
  val model: BiolinkModel.Model = BiolinkModel.parse(os.read(TestSupport.resource("/model/mini.yaml")))
  val predicates: PredicateMap = PredicateMap.load(TestSupport.resource("/config/predicates.yaml"), model)
  val sources: SourceManifest.Manifest = SourceManifest.Manifest(
    Seq(
      SourceManifest.Source(
        id = "test",
        parser = "obo",
        prefix = "TEST",
        url = "https://example.org/data",
        path = "raw/test.obo",
        category = "biolink:Gene",
        taxa = Seq.empty,
        license = "CC0-1.0",
        licenseUrl = "https://example.org/license",
        attribution = "Test authors",
        reviewedOn = "2026-10-29",
        sha256 = "a" * 64
      )
    )
  )

  def fixture: GraphProjection = {
    val schemas = GraphSchemas.source
    def frame(name: String, rows: Seq[Row]) = spark.createDataFrame(spark.sparkContext.parallelize(rows), schemas(name))
    GraphProjection(
      frame(
        "nodes",
        Seq(
          Row(
            "TEST:1",
            "biolink:Gene",
            "one",
            Seq("One", "one"),
            Seq("TEST:1"),
            Seq("NCBITaxon:9606"),
            null,
            Seq("test")
          ),
          Row(
            "TEST:2",
            "biolink:Gene",
            "two",
            Seq("two"),
            Seq("TEST:2"),
            Seq("NCBITaxon:9606"),
            null,
            Seq("test")
          ),
          Row(
            "NCBITaxon:9606",
            "biolink:OrganismTaxon",
            "Homo sapiens",
            Seq("Homo sapiens"),
            Seq("NCBITaxon:9606"),
            Seq("NCBITaxon:9606"),
            "species",
            Seq("test")
          )
        )
      ),
      frame("edges", Seq(Row("TEST:1", "biolink:subclass_of", "TEST:2", "is_a", Seq("test"), true))),
      frame(
        "provenance",
        Seq(
          Row("TEST:1", "TEST:1", "test", "CC0-1.0"),
          Row("TEST:2", "TEST:2", "test", "CC0-1.0"),
          Row("NCBITaxon:9606", "NCBITaxon:9606", "test", "CC0-1.0")
        )
      )
    )
  }

  val tests = Tests {
    test("complete graph validates") {
      GraphValidate(fixture, config, sources, model, predicates)
    }
    test("duplicate nodes, dangling edges and missing provenance fail") {
      val good = fixture
      assertThrows[IllegalArgumentException](
        GraphValidate(good.copy(nodes = good.nodes.union(good.nodes)), config, sources, model, predicates)
      )
      assertThrows[IllegalArgumentException](
        GraphValidate(
          good.copy(edges = good.edges.withColumn("OBJECT", lit("TEST:missing"))),
          config,
          sources,
          model,
          predicates
        )
      )
      assertThrows[IllegalArgumentException](
        GraphValidate(good.copy(provenance = good.provenance.limit(0)), config, sources, model, predicates)
      )
    }
    test("unregistered predicates and mismatched license notices fail") {
      val good = fixture
      assertThrows[IllegalArgumentException](
        GraphValidate(
          good.copy(edges = good.edges.withColumn("PREDICATE", lit("biolink:name"))),
          config,
          sources,
          model,
          predicates
        )
      )
      assertThrows[IllegalArgumentException](
        GraphValidate(
          good.copy(provenance = good.provenance.withColumn("SOURCE_LICENSE", lit("CC-BY-SA-4.0"))),
          config,
          sources,
          model,
          predicates
        )
      )
    }
    test("invalid categories, unapproved provenance and inactive sources fail") {
      val good = fixture
      assertThrows[IllegalArgumentException](
        GraphValidate(
          good.copy(nodes = good.nodes.withColumn("CATEGORY", lit("biolink:notaclass"))),
          config,
          sources,
          model,
          predicates
        )
      )
      assertThrows[IllegalArgumentException](
        GraphValidate(
          good.copy(provenance = good.provenance.withColumn("SOURCE", lit("unapproved"))),
          config,
          sources,
          model,
          predicates
        )
      )
      val twoSources =
        SourceManifest.Manifest(sources.sources :+ sources.sources.head.copy(id = "test2", path = "raw/test2.obo"))
      assertThrows[IllegalArgumentException](GraphValidate(good, config, twoSources, model, predicates))
    }
  }
}
