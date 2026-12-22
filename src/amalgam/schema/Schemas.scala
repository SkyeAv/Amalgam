package amalgam.schema

import org.apache.spark.sql.types._

/** Explicit StructTypes for every file shape Amalgam reads or writes.
  *
  * Never rely on Spark schema inference: on 30-40GB of gzipped JSONL it costs a full extra pass and can silently change
  * between snapshots. Every reader must use these.
  */
object Schemas {

  /** One identifier entry inside a BABEL compendium line: i=CURIE, l=label, t=taxa. */
  val identifier: StructType = StructType(
    Seq(
      StructField("i", StringType, nullable = true),
      StructField("l", StringType, nullable = true),
      StructField("t", ArrayType(StringType, containsNull = false), nullable = true)
    )
  )

  /** A BABEL compendia `.txt` JSONL line (one clique). First identifier is the leader. */
  val compendium: StructType = StructType(
    Seq(
      StructField("type", StringType, nullable = false),
      StructField("identifiers", ArrayType(identifier, containsNull = false), nullable = false),
      StructField("preferred_name", StringType, nullable = true),
      StructField("taxa", ArrayType(StringType, containsNull = false), nullable = true)
    )
  )

  /** A BABEL synonyms `.txt.gz` JSONL line (one clique leader). `types` is narrowest-first. */
  val synonym: StructType = StructType(
    Seq(
      StructField("curie", StringType, nullable = false),
      StructField("names", ArrayType(StringType, containsNull = false), nullable = true),
      StructField("types", ArrayType(StringType, containsNull = false), nullable = true),
      StructField("preferred_name", StringType, nullable = true),
      StructField("taxa", ArrayType(StringType, containsNull = false), nullable = true),
      StructField("clique_identifier_count", IntegerType, nullable = true)
    )
  )

  /** A custom-ontology JSONL row (TSV variant is parsed with the same target shape). */
  val custom: StructType = StructType(
    Seq(
      StructField("curie", StringType, nullable = false),
      StructField("label", StringType, nullable = true),
      StructField("synonyms", ArrayType(StringType, containsNull = false), nullable = true),
      StructField("category", StringType, nullable = false),
      StructField("taxa", ArrayType(StringType, containsNull = false), nullable = true)
    )
  )

  /** Canonical clique table flowing through merge and arbitration. */
  val clique: StructType = StructType(
    Seq(
      StructField("leader", StringType, nullable = false),
      StructField("preferred_name", StringType, nullable = true),
      StructField("category", StringType, nullable = false),
      StructField("taxa", ArrayType(StringType, containsNull = false), nullable = false),
      StructField("names", ArrayType(StringType, containsNull = false), nullable = false),
      // Every identifier CURIE in the clique (leader first for compendia
      // sources). Needed for prefix-scoped filtering; identifier_count is the
      // authoritative count (BABEL synonyms rows carry clique_identifier_count
      // even though they list only the leader).
      StructField("identifiers", ArrayType(StringType, containsNull = false), nullable = false),
      StructField("identifier_count", IntegerType, nullable = false),
      StructField("source", StringType, nullable = false),
      StructField("priority", IntegerType, nullable = false)
    )
  )

  /** A hand-curated manual entry (BABEL PR #887 `manual_terms.ndjson` shape): one clique per row, `curie` first among
    * identifiers, `equivalents` for multi-CURIE cliques, `alternatives` as extra names. Priority 0 — manual entries
    * outrank every other source.
    */
  val manual: StructType = StructType(
    Seq(
      StructField("curie", StringType, nullable = true),
      StructField("type", StringType, nullable = true),
      StructField("preferred", StringType, nullable = true),
      StructField("alternatives", ArrayType(StringType, containsNull = false), nullable = true),
      StructField("equivalents", ArrayType(StringType, containsNull = false), nullable = true),
      StructField("taxa", ArrayType(StringType, containsNull = false), nullable = true)
    )
  )

  /** Public typed edges, partitioned by source (source lives in the split name, not in the file). */
  val crossrefOutput: StructType = StructType(
    Seq(
      StructField("SUBJECT", StringType, nullable = false),
      StructField("PREDICATE", StringType, nullable = false),
      StructField("OBJECT", StringType, nullable = false)
    )
  )

  /** Clique deliverable: one parquet per Biolink class, one row per clique leader. SYNONYMS keeps ORIGINAL strings,
    * sorted; junk gates (filters.yaml) are the only filtering — real NLP (stemming, level keys) is downstream's job.
    */
  val output: StructType = StructType(
    Seq(
      StructField("CURIE", StringType, nullable = false),
      StructField("PREFERRED_NAME", StringType, nullable = true),
      StructField("CLASS", StringType, nullable = false),
      StructField("SYNONYMS", ArrayType(StringType, containsNull = false), nullable = false),
      // Valid NCBITaxon CURIEs of the clique (BABEL taxa, or inferred from single-species identifier
      // namespaces), sorted; empty = taxonless. Every non-OrganismTaxon row with taxa meets the allowlist.
      StructField("TAXA", ArrayType(StringType, containsNull = false), nullable = false)
    )
  )
}
