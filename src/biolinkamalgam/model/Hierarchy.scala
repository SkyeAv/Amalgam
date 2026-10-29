package biolinkamalgam.model

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** Bounded Spark transitive closure with lineage checkpoints. Direct assertions are never rewritten as inferred ones.
  */
object Hierarchy {
  def closure(direct: DataFrame, maxDepth: Int = 256): DataFrame = {
    require(maxDepth > 0, "closure maxDepth must be positive")
    require(
      direct.columns.toSeq == Seq("subject", "predicate", "object", "relation", "sources", "direct"),
      "invalid hierarchy schema"
    )
    val start = direct.filter(col("direct")).distinct().localCheckpoint(eager = true)
    require(start.filter(col("subject") === col("object")).limit(1).count() == 0, "hierarchy contains a self-cycle")
    var visited = start.select("subject", "object").distinct().localCheckpoint(eager = true)
    var frontier = start
    var output = start
    var depth = 0
    var continue = true
    while (continue) {
      depth += 1
      require(depth < maxDepth, s"hierarchy exceeds maximum depth $maxDepth")
      val f = frontier.alias("frontier")
      val d = start.alias("direct")
      val extended = f
        .join(
          d,
          col("frontier.object") === col("direct.subject") && col("frontier.predicate") === col("direct.predicate")
        )
        .select(
          col("frontier.subject").as("subject"),
          col("frontier.predicate").as("predicate"),
          col("direct.object").as("object"),
          lit("derived_transitive_closure").as("relation"),
          array_distinct(concat(col("frontier.sources"), col("direct.sources"))).as("sources"),
          lit(false).as("direct")
        )
      require(extended.filter(col("subject") === col("object")).limit(1).count() == 0, "hierarchy contains a cycle")
      val next = extended
        .join(
          visited,
          extended("subject") === visited("subject") && extended("object") === visited("object"),
          "left_anti"
        )
        .distinct()
        .localCheckpoint(eager = true)
      if (next.limit(1).count() == 0) continue = false
      else {
        output = output.unionByName(next)
        visited = visited.union(next.select("subject", "object")).distinct().localCheckpoint(eager = true)
        frontier = next
      }
    }
    output.distinct()
  }
}
