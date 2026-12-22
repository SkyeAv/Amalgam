package amalgam

import amalgam.transform.NameKey
import utest._

/** Pure match-key tests with byte-for-byte Tablassert L1/L2 compatibility vectors. */
object NameKeySuite extends TestSuite {

  val tests = Tests {

    test("strip lowercases, trims, collapses whitespace") {
      assert(NameKey.strip("  Examplein  ") == "examplein")
      assert(NameKey.strip("EXA   Protein") == "exa protein")
    }

    test("strip drops non-word chars") {
      assert(NameKey.strip("Glucose-6-Phosphatase") == "glucose 6 phosphatase")
      assert(NameKey.strip("G6PC1 (Hsap)") == "g6pc1 hsap")
    }

    test("strip keeps underscores (word chars)") {
      assert(NameKey.strip("a_b") == "a_b")
    }

    test("strip handles null and junk") {
      assert(NameKey.strip(null) == "")
      assert(NameKey.strip("!!!") == "")
    }

    test("preferred names match as written, never stemmed") {
      // strip-only equality is what CliqueMerge uses: plurals must NOT merge
      assert(NameKey.strip("glucoses") != NameKey.strip("glucose"))
      // but case/whitespace/punctuation variants must
      assert(NameKey.strip(" examplein") == NameKey.strip("Examplein"))
    }

    test("clean strips matching and duplicate quotes, then lowercases") {
      assert(NameKey.clean("\"aspirin\"") == "aspirin")
      assert(NameKey.clean("'aspirin'") == "aspirin")
      // duplicate leading quote drops ONE char per fixpoint round
      assert(NameKey.clean("''aspirin") == "'aspirin")
      assert(NameKey.clean("  \"Quoted Name\"  ") == "quoted name")
      assert(NameKey.clean(null) == "")
    }

    test("L1 matches Tablassert normalize_l1") {
      assert(NameKey.l1("aspirin") == "aspirin")
      assert(NameKey.l1("oral aspirin") == "aspirin oral")
      assert(NameKey.l1("gene genes") == "gene")
      assert(NameKey.l1("pancreatic cancer") == "cancer pancreat")
      assert(NameKey.l1("tnf-alpha") == "tnf-alpha")
      assert(NameKey.l1("bcl2") == "bcl2")
      assert(NameKey.l1("51") == "51")
      assert(NameKey.l1("ÄTHÉROGENIC") == "äthérogenic")
      assert(NameKey.l1("\"  Aspirin Oral  \"") == "aspirin oral")
      assert(NameKey.l1("  aspirin   oral\t") == "aspirin oral")
      assert(NameKey.l1("\u00a0aspirin\u00a0oral\u00a0") == "aspirin oral")
      assert(NameKey.l1("") == "")
    }

    test("L2 filters the normalized L1 key, not the original text") {
      assert(NameKey.l2FromL1(NameKey.l1("pancreatic cancer")) == "cancerpancreat")
      assert(NameKey.l2FromL1(NameKey.l1("oral aspirin")) == "aspirinoral")
      assert(NameKey.l2FromL1(NameKey.l1("tnf-alpha")) == "tnfalpha")
      assert(NameKey.l2FromL1("äthérogenic") == "throgenic")
    }

  }
}
