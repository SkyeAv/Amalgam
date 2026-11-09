package amalgam

import amalgam.config.{OntologyConfig, TextConfig, TransformConfig}
import amalgam.graph.{GraphCompact, GraphExport, GraphSchemas, VertexIds}
import amalgam.model.{BiolinkModel, PredicateMap}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.Type.Repetition
import org.apache.spark.sql.functions._
import utest._

/** Readers must never see a partial graph or the superseded node/source layout. */
object GraphExportSuite extends TestSuite {
  private val spark = TestSupport.spark
  private val resources = TestSupport.repoRoot / "config"

  private def assertPhysicalSchema(file: os.Path, expected: org.apache.spark.sql.types.StructType): Unit = {
    val reader = ParquetFileReader.open(HadoopInputFile.fromPath(new Path(file.toString), new Configuration()))
    try {
      val schema = reader.getFileMetaData.getSchema
      expected.fields.foreach { field =>
        val repetition = if (field.nullable) Repetition.OPTIONAL else Repetition.REQUIRED
        assert(schema.getType(Seq(field.name): _*).getRepetition == repetition)
      }
    } finally reader.close()
  }
  private val model = BiolinkModel.loadPinned(resources / "model.yaml")
  private val sourcePredicates = PredicateMap.load(resources / "predicates.yaml", model)
  private val ontology = OntologyConfig.load(resources / "ontology.yaml", model)
  private val transforms =
    TransformConfig.load(resources / "transforms.yaml", resources / "taxa.yaml", sourcePredicates, ontology)
  private val text = TextConfig.load(resources / "text.yaml")

  val tests = Tests {
    test("graph exporter writes 31 edge-first files and valid dictionary-backed edges") {
      val root = os.temp.dir(prefix = "amalgam-compact")
      val out = root / "graph"
      try {
        GraphExport.write(
          GraphValidateSuite.fixture,
          GraphValidateSuite.config,
          GraphValidateSuite.sources,
          ontology,
          transforms,
          text,
          out,
          licensePath = TestSupport.repoRoot / "LICENSE"
        )
        val parquet = os.walk(out).filter(path => os.isFile(path) && path.last.endsWith(".parquet"))
        assert(parquet.size == 31)
        assert(os.isFile(out / "relations" / "subclass-of.parquet"))
        assert(os.isFile(out / "relations" / "has-category.parquet"))
        assert(os.isFile(out / "attributes" / "has-name.parquet"))
        assert(os.isFile(out / "attributes" / "has-synonym.parquet"))
        assert(os.isFile(out / "attributes" / "has-definition.parquet"))
        assert(os.isFile(out / "categories" / "categories.parquet"))
        assert(os.isFile(out / "predicates" / "predicates.parquet"))
        assert(os.isFile(out / "taxa" / "taxa.parquet"))
        assert(!os.exists(out / "nodes"))
        assert(!os.exists(out / "sources"))
        assert(!os.exists(out / "schema"))

        val categories = spark.read.parquet((out / "categories" / "categories.parquet").toString)
        val predicates = spark.read.parquet((out / "predicates" / "predicates.parquet").toString)
        val taxa = spark.read.parquet((out / "taxa" / "taxa.parquet").toString)
        val declared = GraphSchemas.fromConfig(GraphValidateSuite.config)
        assertPhysicalSchema(out / "categories" / "categories.parquet", declared("categories"))
        assertPhysicalSchema(out / "predicates" / "predicates.parquet", declared("predicates"))
        assertPhysicalSchema(out / "taxa" / "taxa.parquet", declared("taxa"))
        assert(categories.count() == 19)
        assert(predicates.count() == 28)
        assert(taxa.count() == 1)
        assert(taxa.head().getAs[Int]("ID") == 1)
        assert(taxa.head().getAs[String]("VERTEX_ID") == VertexIds.taxon("NCBITaxon:9606"))

        val categoryEdges = spark.read.parquet((out / "relations" / "has-category.parquet").toString)
        assert(categoryEdges.count() == 50)
        assert(categoryEdges.filter(col("OBJECT_ID").isNotNull || col("CATEGORY_ID").isNull).isEmpty)
        val taxonEdges = spark.read.parquet((out / "relations" / "in-taxon.parquet").toString)
        assert(taxonEdges.count() == 2)
        assert(taxonEdges.filter(col("OBJECT_ID").isNotNull || col("TAXON_ID") =!= 1).isEmpty)
        val ordinary = spark.read.parquet((out / "relations" / "subclass-of.parquet").toString)
        assert(ordinary.filter(col("OBJECT_ID").isNull).isEmpty)
        assert(
          ordinary
            .filter(
              col("SUBJECT_ID") === VertexIds.entity("TEST:1") && col("OBJECT_ID") === VertexIds.entity("TEST:2")
            )
            .count() == 1
        )
        assert(spark.read.parquet((out / "relations" / "never-in-taxon.parquet").toString).isEmpty)

        val names = spark.read.parquet((out / "attributes" / "has-name.parquet").toString)
        val definitions = spark.read.parquet((out / "attributes" / "has-definition.parquet").toString)
        val synonyms = spark.read.parquet((out / "attributes" / "has-synonym.parquet").toString)
        assert(names.count() == 50)
        assert(definitions.count() == 47)
        assert(synonyms.filter(col("L1").isNull || length(col("L1")) === 0).isEmpty)
        assert(synonyms.filter(col("VALUE") === "TEST:1").count() == 1)
        assertPhysicalSchema(out / "relations" / "subclass-of.parquet", declared("relations"))
        assertPhysicalSchema(out / "attributes" / "has-name.parquet", declared("attributes"))
        assertPhysicalSchema(out / "attributes" / "has-synonym.parquet", declared("attributes"))
        val oneVariants = synonyms.filter(
          col("SUBJECT_ID") === VertexIds.entity("TEST:1") && lower(col("VALUE")) === "one"
        )
        assert(oneVariants.select("VALUE").distinct().count() == 2)
        assert(os.read(out / "LICENSE.md") == os.read(TestSupport.repoRoot / "LICENSE"))
        assert(os.read(out / "NOTICES.md").contains("Test authors"))
        assert(os.isFile(out / "vertex-ids.tsv"))
        assert(os.isFile(out / "conflicts.tsv"))
        assertThrows[IllegalArgumentException](
          GraphExport.write(
            GraphValidateSuite.fixture,
            GraphValidateSuite.config,
            GraphValidateSuite.sources,
            ontology,
            transforms,
            text,
            out
          )
        )
      } finally os.remove.all(root)
    }

    test("Tablassert taxon order overrides raw gene frequencies") {
      // More raw genes must not promote an unlisted taxon: the Tablassert YAML owns both selection and dictionary IDs.
      val base = GraphValidateSuite.fixture
      def node(id: String, category: String, name: String, taxa: Seq[String], rank: String) =
        org.apache.spark.sql.Row(id, category, name, Seq(name), Seq(id), taxa, rank, Seq("test"))
      val extra = Seq(
        node("NCBITaxon:10090", "biolink:OrganismTaxon", "Mus musculus", Seq("NCBITaxon:10090"), "species"),
        node("NCBITaxon:9913", "biolink:OrganismTaxon", "Bos taurus", Seq("NCBITaxon:9913"), "species"),
        node("NCBITaxon:3703", "biolink:OrganismTaxon", "Plant with many genes", Seq("NCBITaxon:3703"), "species")
      ) ++ (1 to 4).map(i => node(s"TEST:plant$i", "biolink:Gene", s"plant gene $i", Seq("NCBITaxon:3703"), null))
      val extraFrame = spark.createDataFrame(spark.sparkContext.parallelize(extra), base.nodes.schema)
      val compact = GraphCompact(
        base.copy(nodes = base.nodes.unionByName(extraFrame)),
        GraphValidateSuite.sources,
        ontology,
        transforms,
        text
      )
      val dictionary =
        compact.taxa.select("ID", "NAME").orderBy("ID").collect().map(row => row.getInt(0) -> row.getString(1))
      assert(dictionary.toSeq == Seq(1 -> "Homo sapiens", 2 -> "Mus musculus", 3 -> "Bos taurus"))
    }

    test("declared output schemas reject null nonnullable attributes") {
      val attributes = GraphValidateSuite.config.outputs.find(_.name == "attributes").get
      val expected = GraphSchemas.fromConfig(GraphValidateSuite.config)("attributes")
      val nullable = org.apache.spark.sql.types.StructType(expected.fields.map(_.copy(nullable = true)))
      val rows = spark.createDataFrame(
        spark.sparkContext.parallelize(
          Seq(org.apache.spark.sql.Row(VertexIds.entity("TEST:1"), 125, null, "one", "one"))
        ),
        nullable
      )
      assertThrows[IllegalArgumentException](
        GraphSchemas.conform(rows.select(attributes.columns.map(c => col(c.name)): _*), expected)
      )
      assert(attributes.columns.find(_.name == "L1").get.nullable)
    }
  }
}
