package amalgam

import amalgam.graph.VertexIds
import utest._

object VertexIdSuite extends TestSuite {
  val tests = Tests {
    test("UUIDv5 vectors match Python uuid.uuid5") {
      assert(VertexIds.entity("DOID:0001816") == "eb7981fc-d84e-592b-91f4-96a31973f3fe")
      assert(VertexIds.category("Disease") == "8220e215-fd5c-5335-9882-adcd0fe5b1c5")
      assert(VertexIds.predicate("subclass-of") == "6e033989-b9b7-5281-8604-bec4c3a463be")
      assert(VertexIds.taxon("NCBITaxon:9606") == "c23f8c50-1865-5d72-a00c-d36300d68e9c")
    }
    test("IDs are deterministic, full UUIDs and kind-separated") {
      val id = java.util.UUID.fromString(VertexIds.entity("DOID:0001816"))
      assert(id.version() == 5)
      assert(id.variant() == 2)
      assert(VertexIds.entity("NCBITaxon:9606") != VertexIds.taxon("NCBITaxon:9606"))
      assert(VertexIds.taxon("NCBITaxon:9606") == VertexIds.taxon("NCBITaxon:9606"))
      assert(VertexIds.entity("DOID:0001816").matches("[0-9a-f-]{36}"))
    }
    test("invalid kinds and empty keys fail") {
      assertThrows[IllegalArgumentException](VertexIds("invalid", "x"))
      assertThrows[IllegalArgumentException](VertexIds.entity(""))
    }
  }
}
