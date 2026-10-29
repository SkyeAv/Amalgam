package biolinkamalgam

import biolinkamalgam.graph.GraphExport
import utest._

/** Readers must never see a partially written graph or a blanket third-party relicensing claim. */
object GraphExportSuite extends TestSuite {
  private val spark = TestSupport.spark

  val tests = Tests {
    test("graph exporter writes all declared tables and preserves upstream notices") {
      val dir = os.temp.dir()
      try {
        val out = dir / "graph"
        GraphExport.write(
          GraphValidateSuite.fixture,
          GraphValidateSuite.config,
          GraphValidateSuite.sources,
          GraphValidateSuite.model,
          out
        )
        assert(os.exists(out / "run_manifest.json"))
        assert(os.exists(out / "LICENSE.md"))
        assert(os.read(out / "LICENSE.md").contains("does not replace upstream content terms"))
        assert(os.read(out / "LICENSE.md").contains("Test authors"))
        assert(spark.read.parquet((out / "nodes").toString).count() == 2)
        assert(spark.read.parquet((out / "edges").toString).count() == 1)
        assert(spark.read.parquet((out / "provenance").toString).count() == 2)
        assert(spark.read.parquet((out / "schema").toString).count() > 0)
        assertThrows[IllegalArgumentException](
          GraphExport.write(
            GraphValidateSuite.fixture,
            GraphValidateSuite.config,
            GraphValidateSuite.sources,
            GraphValidateSuite.model,
            out
          )
        )
      } finally os.remove.all(dir)
    }
  }
}
