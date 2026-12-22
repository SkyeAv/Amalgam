package amalgam.config

import scala.util.matching.Regex

/** Versioned Tablassert-compatible text policy. Only the declared algorithms are accepted. */
object TextConfig {
  case class Config(
      compatibilityCommit: String,
      bannedSubstrings: Seq[String],
      deadTerms: Set[String],
      excludeNameRegex: Seq[String]
  ) extends Serializable {
    @transient lazy val compiledExcludeNameRegex: Seq[Regex] = excludeNameRegex.map(_.r)
  }

  def load(path: os.Path): Config = parse(os.read(path))

  def parse(text: String): Config = {
    val root = StrictYaml.map(
      StrictYaml.parse(text),
      Set(
        "schema_version",
        "locale",
        "compatibility",
        "preserve_original_values",
        "strip",
        "clean",
        "l1",
        "l2",
        "admission",
        "preferred_name",
        "arbitration"
      ),
      "text config"
    )
    require(StrictYaml.integer(root, "schema_version", "text config") == 1, "unsupported text schema_version")
    expectString(root, "locale", "ROOT")
    require(StrictYaml.boolean(root, "preserve_original_values", "text config"), "original values must be preserved")

    val compatibility = StrictYaml.map(
      root("compatibility"),
      Set("repository", "commit", "normalizer", "level_two_and_gates", "rust_stemmers", "parity"),
      "compatibility"
    )
    expectString(compatibility, "repository", "SkyeAv/Tablassert")
    val commit = expectString(compatibility, "commit", "1285c690b6a88b42820535472ac1364010a99988")
    expectString(compatibility, "normalizer", "rust/src/nlp.rs#normalize_l1")
    expectString(compatibility, "level_two_and_gates", "rust/src/fullmap.rs#emit_term")
    expectString(compatibility, "rust_stemmers", "1.2.0")
    expectString(compatibility, "parity", "exact-utf8-bytes-for-retained-terms")

    val strip = StrictYaml.map(
      root("strip"),
      Set("trim", "lowercase", "replace_non_word_with_space", "collapse_whitespace", "use"),
      "strip"
    )
    Seq("trim", "lowercase", "replace_non_word_with_space", "collapse_whitespace").foreach(expectTrue(strip, _))
    expectString(strip, "use", "preferred-name-equality-only")

    val clean = StrictYaml.map(
      root("clean"),
      Set(
        "trim",
        "duplicate_leading_quote",
        "matching_quotes",
        "duplicate_start_precedes_matching_quotes",
        "lowercase"
      ),
      "clean"
    )
    expectString(clean, "trim", "unicode-whitespace")
    expectString(clean, "duplicate_leading_quote", "drop-one-character")
    expectString(clean, "matching_quotes", "strip-to-fixpoint")
    expectTrue(clean, "duplicate_start_precedes_matching_quotes")
    expectString(clean, "lowercase", "unicode-full")

    val l1 = StrictYaml.map(
      root("l1"),
      Set(
        "enabled",
        "input",
        "algorithm",
        "tokenize",
        "stem_tokens",
        "pass_through_tokens",
        "token_order",
        "token_duplicates",
        "join"
      ),
      "l1"
    )
    expectTrue(l1, "enabled")
    expectString(l1, "input", "cleaned-lowercase")
    expectString(l1, "algorithm", "porter2-snowball-english")
    expectString(l1, "tokenize", "unicode-whitespace")
    expectString(l1, "stem_tokens", "ascii-alphabetic-only")
    expectString(l1, "pass_through_tokens", "digits-punctuation-or-non-ascii")
    expectString(l1, "token_order", "utf8-byte-lexicographic")
    expectString(l1, "token_duplicates", "remove-after-stemming")
    expectString(l1, "join", "single-ascii-space")

    val l2 = StrictYaml.map(
      root("l2"),
      Set(
        "enabled",
        "input",
        "lowercase",
        "operation",
        "keep_regex",
        "stem",
        "token_qc",
        "dead_term_check",
        "emit_only_when_nonempty_admitted_and_different_from_l1"
      ),
      "l2"
    )
    expectTrue(l2, "enabled")
    expectString(l2, "input", "l1")
    require(!StrictYaml.boolean(l2, "lowercase", "l2"), "L2 must not lowercase again")
    expectString(l2, "operation", "filter-characters-not-replacement")
    expectString(l2, "keep_regex", "[a-z0-9_]")
    require(!StrictYaml.boolean(l2, "stem", "l2"), "L2 must not stem again")
    Seq("token_qc", "dead_term_check", "emit_only_when_nonempty_admitted_and_different_from_l1").foreach(
      expectTrue(l2, _)
    )

    val admission = StrictYaml.map(
      root("admission"),
      Set(
        "reject_control_characters",
        "banned_substrings_pre_stem",
        "dead_term_checks",
        "dead_terms",
        "exclude_name_regex"
      ),
      "admission"
    )
    require(
      strings(admission("reject_control_characters"), "reject_control_characters") == Seq(
        "tab",
        "carriage-return",
        "line-feed"
      ),
      "invalid rejected control characters"
    )
    val banned = strings(admission("banned_substrings_pre_stem"), "banned_substrings_pre_stem")
    require(banned == Seq("uncharacterized", "hypothetical", "language"), "banned substring order or values differ")
    require(
      strings(admission("dead_term_checks"), "dead_term_checks") == Seq("cleaned", "l1", "conditional-l2"),
      "dead terms must be checked on cleaned, L1 and conditional L2"
    )
    val dead = strings(admission("dead_terms"), "dead_terms")
    require(dead.distinct.size == dead.size && dead.nonEmpty, "dead terms must be nonempty and unique")
    val regex = strings(admission("exclude_name_regex"), "exclude_name_regex")
    regex.foreach(java.util.regex.Pattern.compile)

    val preferred = StrictYaml.map(
      root("preferred_name"),
      Set("candidates", "exclude", "quality", "rank", "fallback"),
      "preferred_name"
    )
    expectString(preferred, "candidates", "existing-name-and-admitted-synonyms")
    expectString(preferred, "exclude", "curies-and-identifier-like-values")
    expectString(preferred, "quality", "prefer-letter-rich-human-readable-text")
    expectString(preferred, "rank", "longest-then-existing-name-then-casefolded-lexical")
    expectString(preferred, "fallback", "full-vertex-uuid-as-text")

    val arbitration = StrictYaml.map(
      root("arbitration"),
      Set(
        "scope",
        "passes",
        "conditional_l2",
        "winner_order",
        "duplicate_within_vertex",
        "losing_synonyms",
        "vertices",
        "conflicts"
      ),
      "arbitration"
    )
    require(
      strings(arbitration("scope"), "scope") == Seq("category", "taxon"),
      "arbitration scope must be category,taxon"
    )
    require(strings(arbitration("passes"), "passes") == Seq("l1", "conditional-l2"), "arbitration passes must be L1,L2")
    expectString(arbitration, "conditional_l2", "nonempty-and-different-from-l1")
    require(
      strings(arbitration("winner_order"), "winner_order") == Seq(
        "preferred-name-strip-match",
        "most-synonyms",
        "most-identifiers",
        "internal-source-priority",
        "smallest-upstream-curie"
      ),
      "arbitration winner order differs"
    )
    expectString(arbitration, "duplicate_within_vertex", "deduplicate-silently")
    expectString(arbitration, "losing_synonyms", "remove-from-losing-vertex")
    expectString(arbitration, "vertices", "never-merge")
    expectString(arbitration, "conflicts", "write-audit-tsv-outside-parquet")
    Config(commit, banned, dead.toSet, regex)
  }

  private def strings(value: Any, context: String): Seq[String] = StrictYaml.list(value, context).map {
    case value: String => value
    case _             => throw new IllegalArgumentException(s"$context entries must be strings")
  }

  private def expectString(fields: Map[String, Any], key: String, expected: String): String = {
    val actual = StrictYaml.string(fields, key, "text config")
    require(actual == expected, s"text config.$key must be $expected")
    actual
  }

  private def expectTrue(fields: Map[String, Any], key: String): Unit =
    require(StrictYaml.boolean(fields, key, "text config"), s"text config.$key must be true")
}
