package amalgam.source

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, Row, SparkSession}

/** OBO term semantics: only EXACT synonyms and alt_id aliases are lexical equivalence claims. */
object OboTerms {
  case class Relationship(predicate: String, target: String)

  case class Term(
      id: String,
      name: Option[String],
      exact: Seq[String],
      altIds: Seq[String],
      obsolete: Boolean,
      replacedBy: Seq[String],
      xrefs: Seq[String] = Seq.empty,
      isA: Seq[String] = Seq.empty,
      relationships: Seq[Relationship] = Seq.empty
  )

  private val SynonymQuoted = """^"((?:\\.|[^"\\])*)"\s+(EXACT|BROAD|NARROW|RELATED)(?:\s.*)?$""".r

  /** Strip comments/modifiers only outside quoted strings and escaped characters. */
  private def content(s: String): String = {
    var quoted = false
    var escaped = false
    val end = s.indices
      .find { i =>
        val c = s(i)
        if (escaped) { escaped = false; false }
        else if (c == '\\') { escaped = true; false }
        else if (c == '"') { quoted = !quoted; false }
        else !quoted && (c == '!' || c == '{')
      }
      .getOrElse(s.length)
    s.take(end).trim
  }

  private def unescape(s: String): String = {
    val out = new StringBuilder
    val chars = s.iterator
    while (chars.hasNext) {
      val c = chars.next()
      if (c != '\\') out.append(c)
      else {
        require(chars.hasNext, s"trailing OBO escape: $s")
        out.append(chars.next() match {
          case 'n'   => '\n'
          case 't'   => '\t'
          case 'W'   => ' '
          case other => other
        })
      }
    }
    out.toString.trim
  }

  /** Streaming stanza iterator, with memory proportional to the largest stanza. */
  def parseTerms(lines: Iterator[String], idFilter: String => Boolean): Iterator[Term] = {
    val input = lines.buffered
    new Iterator[Term] {
      private var pending: Option[Term] = None
      override def hasNext: Boolean = {
        while (pending.isEmpty && input.hasNext) {
          if (input.next().trim == "[Term]") {
            var id: Option[String] = None
            var name: Option[String] = None
            val exact = scala.collection.mutable.ArrayBuffer.empty[String]
            val aliases = scala.collection.mutable.ArrayBuffer.empty[String]
            val replacements = scala.collection.mutable.ArrayBuffer.empty[String]
            val xrefs = scala.collection.mutable.ArrayBuffer.empty[String]
            val parents = scala.collection.mutable.ArrayBuffer.empty[String]
            val relationships = scala.collection.mutable.ArrayBuffer.empty[Relationship]
            // Foreign-prefix stanzas are discarded, so their malformed lines must not abort the file. A stanza
            // without a valid id cannot be classified as foreign, so it still fails closed below.
            val malformed = scala.collection.mutable.ArrayBuffer.empty[String]
            var obsolete = false
            while (input.hasNext && !input.head.trim.startsWith("[")) {
              val line = input.next()
              val colon = line.indexOf(':')
              if (colon >= 0) {
                val tag = line.take(colon).trim
                val value = content(line.drop(colon + 1))
                tag match {
                  case "id" =>
                    require(id.isEmpty && value.matches("[^\\s:]+:[^\\s]+"), s"invalid or duplicate OBO id: $line")
                    id = Some(value)
                  case "name" =>
                    if (name.isEmpty) name = Some(unescape(value))
                    else malformed += s"duplicate OBO name: $line"
                  case "alt_id" =>
                    if (value.matches("[A-Za-z][A-Za-z0-9_.-]*:[^\\s]+")) aliases += value
                    else System.err.println(s"[obo] skipping malformed alt_id for ${id.getOrElse("unknown")}: $value")
                  case "synonym" =>
                    value match {
                      case SynonymQuoted(text, "EXACT") => exact += unescape(text)
                      case SynonymQuoted(_, _)          => ()
                      case _                            => malformed += s"invalid OBO synonym: $line"
                    }
                  case "is_obsolete" =>
                    if (Set("true", "false").contains(value)) obsolete = value == "true"
                    else malformed += s"invalid is_obsolete: $line"
                  case "replaced_by" =>
                    // Some releases quote the target ('TO:0000495'); strip quotes, warn on anything else.
                    val target = value.stripPrefix("'").stripSuffix("'")
                    if (target.matches("[A-Za-z][A-Za-z0-9_.-]*:[^\\s/]+")) replacements += target
                    else
                      System.err.println(s"[obo] skipping malformed replaced_by for ${id.getOrElse("unknown")}: $value")
                  case "is_a" =>
                    // Parents must be CURIEs; an IRI parent on an own term fails closed rather than shipping raw.
                    if (value.matches("[A-Za-z][A-Za-z0-9_.-]*:[^\\s/]+")) parents += value
                    else malformed += s"invalid OBO parent: $line"
                  case "relationship" =>
                    value.split("\\s+").toSeq match {
                      case Seq(relation, target) if relation.matches("[^\\s]+") && target.matches("[^\\s:]+:[^\\s]+") =>
                        relationships += Relationship(relation, target)
                      case _ => malformed += s"invalid OBO relationship: $line"
                    }
                  // xref value is "CURIE" optionally followed by a quoted description; keep the CURIE only.
                  case "xref" =>
                    val curie = value.takeWhile(c => !c.isWhitespace)
                    if (curie.matches("[A-Za-z][A-Za-z0-9_.-]*:[^\\s]+")) xrefs += curie
                  case _ => ()
                }
              }
            }
            require(id.isDefined, "OBO Term stanza has no id")
            if (id.exists(idFilter)) malformed.headOption.foreach(error => throw new IllegalArgumentException(error))
            pending = id
              .filter(idFilter)
              .map(i =>
                Term(
                  i,
                  name,
                  exact.toSeq.distinct,
                  aliases.toSeq.distinct,
                  obsolete,
                  replacements.toSeq.distinct,
                  xrefs.toSeq.distinct,
                  parents.toSeq.distinct,
                  relationships.toSeq.distinct
                )
              )
          }
        }
        pending.isDefined
      }
      override def next(): Term = {
        if (!hasNext) throw new NoSuchElementException("no more OBO terms")
        val term = pending.get
        pending = None
        term
      }
    }
  }
}

/** Parse on an executor, streaming each file; never collect ontology terms on the driver. Cliques carry only active
  * own-prefix terms; `crossrefs` exposes xref and replaced_by as typed edges (never equivalence).
  */
class OboSource(file: os.Path, prefix: String, val category: String, taxa: Seq[String] = Seq.empty)
    extends SynonymSource(s"obo:$prefix", priority = 10) {
  require(prefix.matches("[A-Za-z][A-Za-z0-9_-]*"), s"invalid OBO prefix: $prefix")

  /** Every own-prefix term, obsolete ones included (replaced_by edges need them). */
  def terms(spark: SparkSession): DataFrame = {
    val prefixKey = prefix.toLowerCase(java.util.Locale.ROOT) + ":"
    val rows = spark.sparkContext.binaryFiles(file.toString).flatMap { case (name, data) =>
      val stream = data.open()
      val input = if (name.endsWith(".gz")) new java.util.zip.GZIPInputStream(stream) else stream
      val reader = scala.io.Source.fromInputStream(input)(scala.io.Codec.UTF8)
      org.apache.spark.TaskContext.get().addTaskCompletionListener[Unit](_ => reader.close())
      val lines = reader.getLines().buffered
      var formatSeen = false
      while (lines.hasNext && !lines.head.trim.startsWith("[")) {
        if (lines.next().startsWith("format-version:")) formatSeen = true
      }
      require(formatSeen && lines.hasNext, s"not a term-bearing OBO document: $name")
      OboTerms
        .parseTerms(lines, _.toLowerCase(java.util.Locale.ROOT).startsWith(prefixKey))
        .map(t =>
          org.apache.spark.sql.Row(
            t.id,
            t.name.orNull,
            t.exact,
            t.altIds,
            t.obsolete,
            t.replacedBy,
            t.xrefs,
            t.isA,
            t.relationships.map(r => Row(r.predicate, r.target))
          )
        )
    }
    import org.apache.spark.sql.types._
    val strings = ArrayType(StringType, containsNull = false)
    spark.createDataFrame(
      rows,
      StructType(
        Seq(
          StructField("id", StringType, nullable = false),
          StructField("name", StringType),
          StructField("exact", strings, nullable = false),
          StructField("alt_ids", strings, nullable = false),
          StructField("obsolete", BooleanType, nullable = false),
          StructField("replaced_by", strings, nullable = false),
          StructField("xrefs", strings, nullable = false),
          StructField("is_a", strings, nullable = false),
          StructField(
            "relationships",
            ArrayType(
              StructType(
                Seq(
                  StructField("relation", StringType, nullable = false),
                  StructField("target", StringType, nullable = false)
                )
              ),
              containsNull = false
            ),
            nullable = false
          )
        )
      )
    )
  }

  override def read(spark: SparkSession, path: os.Path): DataFrame =
    terms(spark).filter(!col("obsolete")).select("id", "name", "exact", "alt_ids")

  /** Typed edges: `xref` (relevance only, OBO 1.4) and `replaced_by` (obsolete term -> successor). */
  def crossrefs(spark: SparkSession, sample: Option[Long] = None): DataFrame = {
    val all = terms(spark)
    val t = sample.fold(all)(n => all.limit(n.toInt))
    val xref =
      t.select(col("id").as("subject"), explode(col("xrefs")).as("object")).withColumn("predicate", lit("xref"))
    val replaced = t
      .filter(col("obsolete"))
      .select(col("id").as("subject"), explode(col("replaced_by")).as("object"))
      .withColumn("predicate", lit("replaced_by"))
    xref
      .unionByName(replaced)
      .withColumn("source", lit(name))
      .select("subject", "predicate", "object", "source")
      .distinct()
  }

  private def relationshipTargets(t: DataFrame, ignored: Seq[String]): DataFrame = t
    .filter(!col("obsolete"))
    .select(col("id").as("subject"), explode(col("relationships")).as("edge"))
    .select(col("subject"), col("edge.target").as("object"), col("edge.relation").as("relation"))
    .filter(!col("relation").isin(ignored: _*))

  /** Relationship targets in a declared IRI namespace whose local id is malformed (e.g. `ncbigene/None`). They cannot
    * become CURIEs, so `graphEdges` omits them; this frame makes those omissions auditable instead of silent. `is_a`
    * and `replaced_by` targets are CURIE-validated at parse time and never reach this path.
    */
  def droppedRelationshipTargets(terms: DataFrame, predicates: amalgam.model.PredicateMap): DataFrame = {
    val unresolved =
      udf((value: String) => value.contains("://") && predicates.resolveTarget(value, strict = true).isEmpty)
    relationshipTargets(terms, predicates.ignored.toSeq)
      .filter(unresolved(col("object")))
      .select("subject", "relation", "object")
      .distinct()
  }

  /** Standardized graph assertions; source relations remain in `relation` for audit. */
  def graphEdges(
      spark: SparkSession,
      predicates: amalgam.model.PredicateMap,
      sample: Option[Long] = None
  ): DataFrame = {
    val all = terms(spark)
    val t = sample.fold(all)(n => all.limit(n.toInt))
    val normalize = udf((relation: String) => predicates.normalize(relation))
    // Relationship targets must resolve (undeclared IRIs fail); xref web links are not identifiers and drop.
    val relationTarget = udf((value: String) => predicates.resolveTarget(value, strict = true).orNull)
    val xrefTarget = udf((value: String) => predicates.resolveTarget(value, strict = false).orNull)
    val ignored = predicates.ignored.toSeq
    val base = Seq("subject", "predicate", "object", "relation", "sources", "direct")
    val parent = t
      .filter(!col("obsolete"))
      .select(col("id").as("subject"), explode(col("is_a")).as("object"))
      .withColumn("relation", lit("is_a"))
    val relationship = relationshipTargets(t, ignored)
      .withColumn("object", relationTarget(col("object")))
    val xref = t
      .select(col("id").as("subject"), explode(col("xrefs")).as("object"))
      .withColumn("object", xrefTarget(col("object")))
      .withColumn("relation", lit("xref"))
    val replaced = t
      .filter(col("obsolete"))
      .select(col("id").as("subject"), explode(col("replaced_by")).as("object"))
      .withColumn("relation", lit("replaced_by"))
    Seq(parent, relationship, xref, replaced)
      .map(
        _.filter(col("object").isNotNull)
          .withColumn("predicate", normalize(col("relation")))
          .withColumn("sources", array(lit(name)))
          .withColumn("direct", lit(true))
          .select(base.map(col): _*)
      )
      .reduce(_ unionByName _)
      .distinct()
  }

  override def transform(raw: DataFrame): DataFrame = raw
    .select(
      col("id").as("leader"),
      coalesce(col("name"), col("id")).as("preferred_name"),
      array_distinct(
        concat(
          filter(col("exact"), n => length(n) > 0),
          when(length(col("name")) > 0, array(col("name"))).otherwise(array()),
          col("alt_ids")
        )
      ).as("names"),
      array_distinct(concat(array(col("id")), col("alt_ids"))).as("identifiers")
    )
    .withColumn("category", lit(category))
    .withColumn("taxa", typedLit(taxa))
    .withColumn("identifier_count", size(col("identifiers")))
}
