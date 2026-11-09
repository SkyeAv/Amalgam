package amalgam

import amalgam.config.TextConfig
import amalgam.transform.{NameKey, TermGates}
import utest._

object TextConfigSuite extends TestSuite {
  private val config = TextConfig.load(TestSupport.repoRoot / "config" / "text.yaml")

  val tests = Tests {
    test("strict text configuration loads the pinned compatibility contract") {
      assert(config.compatibilityCommit == "1285c690b6a88b42820535472ac1364010a99988")
      assert(config.bannedSubstrings == Seq("uncharacterized", "hypothetical", "language"))
      assert(config.deadTerms.contains("symbol"))
    }

    test("golden Tablassert vectors match L1, L2 and admission byte-for-byte") {
      val lines = os.read.lines(TestSupport.resource("/nlp/tablassert-golden.tsv")).drop(1)
      lines.foreach { line =>
        val fields = line.split("\t", -1)
        assert(fields.length == 4)
        val input = fields(0)
        val expectedL1 = fields(1)
        val expectedL2 = fields(2)
        val admittedText = fields(3)
        assert(NameKey.l1(input) == expectedL1)
        assert(NameKey.l2FromL1(expectedL1) == expectedL2)
        val normalized = TermGates.normalize(input, config)
        if (admittedText == "true") {
          assert(normalized.nonEmpty)
          val expectedConditionalL2 =
            if (expectedL2.nonEmpty && expectedL2 != expectedL1) expectedL2 else null
          assert(normalized.get.l1 == expectedL1)
          assert(normalized.get.l2 == expectedConditionalL2)
        } else {
          assert(admittedText == "false")
          assert(normalized.isEmpty)
        }
      }
    }

    test("unknown fields, duplicates and unsupported algorithms fail") {
      val original = os.read(TestSupport.repoRoot / "config" / "text.yaml")
      assertThrows[IllegalArgumentException](TextConfig.parse(original + "unknown: true\n"))
      assertThrows[org.yaml.snakeyaml.constructor.DuplicateKeyException](TextConfig.parse(original + "locale: ROOT\n"))
      assertThrows[IllegalArgumentException](TextConfig.parse(original.replace("input: l1", "input: original")))
      assertThrows[IllegalArgumentException](
        TextConfig.parse(original.replace("algorithm: porter2-snowball-english", "algorithm: porter1"))
      )
    }
  }
}
