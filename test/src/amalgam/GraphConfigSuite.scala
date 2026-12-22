package amalgam

import amalgam.config.GraphConfig
import utest._

/** Output schemas are reviewed configuration, not inferred Spark column layouts. */
object GraphConfigSuite extends TestSuite {
  private val graph = GraphConfig.load(TestSupport.resource("/config/graph.yaml"))

  val tests = Tests {
    test("graph declaration covers five edge-first families and full UUIDs") {
      assert(graph.outputs.map(_.name) == Seq("relations", "attributes", "categories", "predicates", "taxa"))
      assert(graph.vertexId.namespace == "162143c9-fcda-461a-8859-b1ac5d87a9d0")
      val relations = graph.outputs.find(_.name == "relations").get
      assert(relations.columns.map(_.name) == Seq("SUBJECT_ID", "PREDICATE_ID", "OBJECT_ID", "CATEGORY_ID", "TAXON_ID"))
      assert(relations.columns.find(_.name == "OBJECT_ID").get.nullable)
      assert(graph.outputs.filter(_.partitionBy.isEmpty).map(_.name).toSet == Set("categories", "predicates", "taxa"))
      assert(graph.outputs.forall(_.columns.nonEmpty))
    }

    test("wrong types, unknown fields, unsafe paths and duplicate columns fail") {
      val original = os.read(TestSupport.resource("/config/graph.yaml"))
      val invalid = Seq(
        "schema_version: 6\nvertex_id: {}\noutputs: []\n",
        original.replace("schema_version: 6", "schema_version: 5"),
        original.replace("schema_version: 6", "schema_version: true"),
        original + "unexpected: true\n",
        original.replace("partition_by: PREDICATE_ID", "partition_by: 3"),
        original.replace("directory: relations", "directory: ../relations"),
        original.replace(
          "{ name: ID, type: int, nullable: false }",
          "{ name: ID, type: int, nullable: false }\n      - { name: ID, type: int, nullable: false }"
        ),
        original.replace("version: 5", "version: 3"),
        original.replace("truncate: false", "truncate: true"),
        original.replace(
          "{ name: SUBJECT_ID, type: string, nullable: false }",
          "{ name: SUBJECT_ID, type: string, nullable: false, bogus: true }"
        )
      )
      invalid.foreach(yaml => assertThrows[IllegalArgumentException](GraphConfig.parse(yaml)))
    }
  }
}
