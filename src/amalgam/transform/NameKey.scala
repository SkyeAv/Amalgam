package amalgam.transform

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._
import org.tartarus.snowball.ext.EnglishStemmer

/** Match-key normalization with byte parity to Tablassert's `normalize_l1` and `level_two` at commit 1285c690. Original
  * strings are never rewritten by these functions.
  *
  *   - `strip`: trim, lowercase, replace non-word characters and collapse whitespace. Used only for preferred-name
  *     equality; inflections remain distinct.
  *   - `clean`: Unicode trim, duplicate/matching quote removal to a fixed point, then Unicode lowercase.
  *   - `l1`: clean, split on Unicode whitespace, Porter2-stem only ASCII-alphabetic tokens, sort by Unicode code point
  *     (equivalent to Rust's UTF-8 byte order), deduplicate and join with one ASCII space.
  *   - `l2FromL1`: filter an existing L1 key to ASCII `[a-z0-9_]`; it neither cleans nor stems the original again.
  */
object NameKey {

  private val NonWord = "\\W+".r
  private val Whitespace = "\\s+".r
  private val UnicodeWhitespace =
    "[\\t\\n\\u000B\\u000C\\r\\u0020\\u0085\\u00A0\\u1680\\u2000-\\u200A\\u2028\\u2029\\u202F\\u205F\\u3000]+".r

  def strip(s: String): String =
    if (s == null) ""
    else Whitespace.replaceAllIn(NonWord.replaceAllIn(s.trim.toLowerCase(java.util.Locale.ROOT), " "), " ").trim

  /** Spark expression equivalent of `strip` — pure SQL. */
  def stripKey(c: Column): Column =
    trim(regexp_replace(regexp_replace(lower(trim(c)), "\\W+", " "), "\\s+", " "))

  /** Rust's Unicode `str::trim` White_Space set. Java's `trim` is ASCII-only and `strip` excludes NBSP. */
  private def unicodeWhitespace(c: Char): Boolean =
    (c >= '\u0009' && c <= '\u000d') || c == '\u0020' || c == '\u0085' || c == '\u00a0' || c == '\u1680' ||
      (c >= '\u2000' && c <= '\u200a') || c == '\u2028' || c == '\u2029' || c == '\u202f' || c == '\u205f' ||
      c == '\u3000'

  private def unicodeTrim(value: String): String = {
    var start = 0
    var end = value.length
    while (start < end && unicodeWhitespace(value.charAt(start))) start += 1
    while (end > start && unicodeWhitespace(value.charAt(end - 1))) end -= 1
    value.substring(start, end)
  }

  /** Fullmap `clean_and_lower`: duplicate leading quotes win over matching quotes in every fixed-point round. */
  def clean(s: String): String = {
    if (s == null) return ""
    var cur = s
    var done = false
    while (!done) {
      val t = unicodeTrim(cur)
      val duplicateStart =
        t.length >= 2 && ((t.charAt(0) == '\'' && t.charAt(1) == '\'') || (t.charAt(0) == '"' && t.charAt(1) == '"'))
      val matchingQuotes =
        t.length >= 2 && ((t.charAt(0) == '\'' && t.charAt(t.length - 1) == '\'') ||
          (t.charAt(0) == '"' && t.charAt(t.length - 1) == '"'))
      val next =
        if (duplicateStart) t.substring(1)
        else if (matchingQuotes) t.substring(1, t.length - 1)
        else t
      if (next == cur) done = true
      cur = next
    }
    cur.toLowerCase(java.util.Locale.ROOT)
  }

  private val stemmer = new ThreadLocal[EnglishStemmer] {
    override def initialValue(): EnglishStemmer = new EnglishStemmer()
  }

  private def isAsciiAlpha(token: String): Boolean =
    token.nonEmpty && token.forall(c => (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'))

  /** Rust strings sort by unsigned UTF-8 bytes; Scala's default String ordering uses UTF-16 code units. */
  private object Utf8Ordering extends Ordering[String] {
    override def compare(left: String, right: String): Int =
      java.util.Arrays.compareUnsigned(
        left.getBytes(java.nio.charset.StandardCharsets.UTF_8),
        right.getBytes(java.nio.charset.StandardCharsets.UTF_8)
      )
  }

  def l1(s: String): String = {
    val cleaned = clean(s)
    if (cleaned.isEmpty) ""
    else {
      val st = stemmer.get()
      UnicodeWhitespace
        .split(cleaned)
        .toSeq
        .filter(_.nonEmpty)
        .map { token =>
          if (isAsciiAlpha(token)) {
            st.setCurrent(token)
            st.stem()
            st.getCurrent
          } else token
        }
        .distinct
        .sorted(Utf8Ordering)
        .mkString(" ")
    }
  }

  def l1Key(c: Column): Column = udf((s: String) => l1(s)).apply(c)

  /** Fullmap level-two key. The caller supplies L1, never the original unnormalized value. */
  def l2FromL1(l1: String): String =
    if (l1 == null) ""
    else l1.filter(c => (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_')

  def l2Key(l1: Column): Column = regexp_replace(l1, "[^a-z0-9_]", "")
}
