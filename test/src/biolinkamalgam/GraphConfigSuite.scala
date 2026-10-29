package biolinkamalgam

import biolinkamalgam.config.GraphConfig
import utest._

/** Output schemas are reviewed configuration, not inferred Spark column layouts. */
object GraphConfigSuite extends TestSuite {
  private val graph = GraphConfig.load(TestSupport.resource("/config/graph.yaml"))

  val tests = Tests {
    test("graph declaration covers nodes, edges, provenance and model schema") {
      assert(graph.outputs.map(_.name) == Seq("nodes", "edges", "provenance", "schema"))
      assert(graph.outputs.head.partitionBy == "CATEGORY")
      assert(graph.outputs.find(_.name == "edges").get.columns.map(_.name).contains("PREDICATE"))
      assert(graph.outputs.forall(_.columns.nonEmpty))
    }

    test("wrong types, unknown fields, unsafe paths and duplicate columns fail") {
      val original = os.read(TestSupport.resource("/config/graph.yaml"))
      val invalid = Seq(
        "schema_version: 1\noutputs: []\n",
        original.replace("schema_version: 1", "schema_version: true"),
        original + "unexpected: true\n",
        original.replace("    partition_by: CATEGORY", "    partition_by: 3"),
        original.replace("directory: nodes", "directory: ../nodes"),
        original.replace(
          "{name: ID, type: string, nullable: false}",
          "{name: ID, type: string, nullable: false}\n      - {name: ID, type: string, nullable: false}"
        ),
        original.replace("type: string_array", "type: map"),
        original.replace(
          "{name: ID, type: string, nullable: false}",
          "{name: ID, type: string, nullable: false, bogus: true}"
        )
      )
      invalid.foreach(yaml => assertThrows[IllegalArgumentException](GraphConfig.parse(yaml)))
    }
  }
}
