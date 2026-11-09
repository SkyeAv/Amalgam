package amalgam.graph

import amalgam.config.{OntologyConfig, SourceManifest, TextConfig, TransformConfig}
import amalgam.transform.{NameKey, TermGates}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Row}

case class GraphAudit(
    vertices: Long,
    gateDrops: Long,
    arbitrationLosses: Long,
    preferredNameFallbacks: Long,
    multiTaxonGeneDrops: Long
)

case class CompactGraph(
    relations: DataFrame,
    attributes: DataFrame,
    categories: DataFrame,
    predicates: DataFrame,
    taxa: DataFrame,
    vertices: DataFrame,
    conflicts: DataFrame,
    audit: GraphAudit
)

/** Edge-first compact projection. Original CURIEs remain internal keys and admitted synonym values; no normalization
  * changes identity or merges vertices. Only the five declared public families are exported as parquet.
  */
object GraphCompact {
  private val EmptyStrings = array().cast("array<string>")
  private val Curie = "^[A-Za-z][A-Za-z0-9_.-]*:\\S.*$"

  private def absent(frame: DataFrame, message: String): Unit =
    require(frame.limit(1).count() == 0, message)

  private def smallFrame(spark: org.apache.spark.sql.SparkSession, rows: Seq[Row], schema: StructType): DataFrame =
    spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)

  def apply(
      graph: GraphProjection,
      sources: SourceManifest.Manifest,
      ontology: OntologyConfig.Config,
      transforms: TransformConfig.Config,
      text: TextConfig.Config
  ): CompactGraph = {
    val spark = graph.nodes.sparkSession

    val categoryRows = ontology.categories.map { c =>
      Row(c.id, VertexIds.category(c.name), c.name, c.definition, c.parent.orNull)
    }
    val categorySchema = StructType(
      Seq(
        StructField("ID", IntegerType, nullable = false),
        StructField("VERTEX_ID", StringType, nullable = false),
        StructField("NAME", StringType, nullable = false),
        StructField("DEFINITION", StringType, nullable = false),
        StructField("PARENT", StringType, nullable = true)
      )
    )
    val categoryFrame = smallFrame(spark, categoryRows, categorySchema)
    val predicateRows = ontology.predicates.map { p =>
      Row(p.id, VertexIds.predicate(p.name), p.name, p.kind, p.definition, p.parent.orNull)
    }
    val predicateSchema = StructType(
      Seq(
        StructField("ID", IntegerType, nullable = false),
        StructField("VERTEX_ID", StringType, nullable = false),
        StructField("NAME", StringType, nullable = false),
        StructField("KIND", StringType, nullable = false),
        StructField("DEFINITION", StringType, nullable = false),
        StructField("PARENT", StringType, nullable = true)
      )
    )
    val predicateFrame = smallFrame(spark, predicateRows, predicateSchema)

    val geneTaxonCounts = graph.nodes
      .filter(col("CATEGORY") === "biolink:Gene")
      .select(col("ID"), explode(col("TAXA")).as("TAXON"))
      .filter(col("TAXON").rlike("^NCBITaxon:[1-9][0-9]*$"))
      .groupBy("ID")
      .agg(countDistinct("TAXON").as("TAXON_COUNT"))
    val taxonIds = transforms.selectedTaxa.zipWithIndex.map { case (curie, index) => curie -> (index + 1) }.toMap
    val selectedTaxa = taxonIds.keySet
    val taxonId = udf((curie: String) => taxonIds.get(curie).map(Int.box).orNull)
    val selectedTaxaUdf =
      udf((taxa: Seq[String]) => Option(taxa).getOrElse(Seq.empty).filter(selectedTaxa.contains).sorted)
    val keepGene = udf { (category: String, taxa: Seq[String]) =>
      category != "biolink:Gene" || {
        val valid = Option(taxa).getOrElse(Seq.empty).filter(_.matches("^NCBITaxon:[1-9][0-9]*$")).distinct
        valid.size == 1 && selectedTaxa.contains(valid.head)
      }
    }
    val keepTaxon = udf { (category: String, id: String) =>
      category != "biolink:OrganismTaxon" || selectedTaxa.contains(id)
    }
    val retained = graph.nodes
      .filter(keepGene(col("CATEGORY"), col("TAXA")))
      .filter(keepTaxon(col("CATEGORY"), col("ID")))
      .withColumn("TAXA", selectedTaxaUdf(col("TAXA")))

    val priorities = sources.sources.map(_.id).zipWithIndex.toMap
    val priority = udf { (ids: Seq[String]) =>
      Option(ids).getOrElse(Seq.empty).flatMap(priorities.get).foldLeft(Int.MaxValue)(math.min)
    }
    val categoryId = udf((category: String) => ontology.categoryId(category))
    val entityId = udf((curie: String) => VertexIds.entity(curie))
    val taxonVertexId = udf((curie: String) => VertexIds.taxon(curie))
    val rawVertices = retained
      .withColumn("KEY", col("ID"))
      .withColumn("KIND", when(col("CATEGORY") === "biolink:OrganismTaxon", "taxon").otherwise("entity"))
      .withColumn(
        "VERTEX_ID",
        when(col("KIND") === "taxon", taxonVertexId(col("ID"))).otherwise(entityId(col("ID")))
      )
      .withColumn("CATEGORY_ID", categoryId(col("CATEGORY")))
      .withColumn("CATEGORY", regexp_replace(col("CATEGORY"), "^biolink:", ""))
      .withColumn("TAXON_ID", when(col("KIND") === "taxon", taxonId(col("ID"))).otherwise(lit(null).cast("int")))
      .withColumn("NAMES", array_distinct(concat(array(col("NAME")), col("SYNONYMS"))))
      .withColumn("PRIORITY", priority(col("SOURCES")))
      .withColumn("DEFINITION", lit(null).cast("string"))
      .withColumn("PARENT", lit(null).cast("string"))
      .select(
        col("KEY"),
        col("KIND"),
        col("VERTEX_ID"),
        col("CATEGORY_ID"),
        col("CATEGORY"),
        col("TAXON_ID"),
        col("NAME"),
        col("NAMES"),
        col("IDENTIFIERS"),
        col("TAXA"),
        col("RANK"),
        col("PRIORITY"),
        col("DEFINITION"),
        col("PARENT")
      )

    val categoryVertices = categoryFrame.select(
      col("NAME").as("KEY"),
      lit("category").as("KIND"),
      col("VERTEX_ID"),
      lit(1).as("CATEGORY_ID"),
      lit("Category").as("CATEGORY"),
      lit(null).cast("int").as("TAXON_ID"),
      col("NAME"),
      EmptyStrings.as("NAMES"),
      EmptyStrings.as("IDENTIFIERS"),
      EmptyStrings.as("TAXA"),
      lit(null).cast("string").as("RANK"),
      lit(0).as("PRIORITY"),
      col("DEFINITION"),
      col("PARENT")
    )
    val predicateVertices = predicateFrame.select(
      col("NAME").as("KEY"),
      lit("predicate").as("KIND"),
      col("VERTEX_ID"),
      lit(2).as("CATEGORY_ID"),
      lit("Predicate").as("CATEGORY"),
      lit(null).cast("int").as("TAXON_ID"),
      col("NAME"),
      EmptyStrings.as("NAMES"),
      EmptyStrings.as("IDENTIFIERS"),
      EmptyStrings.as("TAXA"),
      lit(null).cast("string").as("RANK"),
      lit(0).as("PRIORITY"),
      col("DEFINITION"),
      col("PARENT")
    )

    val preferredName = udf { (current: String, names: Seq[String], vertexId: String) =>
      def readable(value: String): Boolean =
        value != null && value.trim.nonEmpty && !value.trim.matches(Curie) && TermGates.normalize(value, text).nonEmpty
      def letters(value: String): Int =
        value.codePoints().filter((codePoint: Int) => Character.isLetter(codePoint)).toArray.length
      val candidates = (Option(current).toSeq ++ Option(names).getOrElse(Seq.empty)).filter(readable).distinct
      candidates
        .sortBy(value =>
          (
            -letters(value),
            -value.length,
            if (value == current) 0 else 1,
            value.toLowerCase(java.util.Locale.ROOT),
            value
          )
        )
        .headOption
        .getOrElse(vertexId)
    }
    val vertices = rawVertices
      .unionByName(categoryVertices)
      .unionByName(predicateVertices)
      .withColumn("NAME", preferredName(col("NAME"), col("NAMES"), col("VERTEX_ID")))
      .localCheckpoint(eager = true)

    absent(
      vertices.groupBy("VERTEX_ID").agg(countDistinct("KIND", "KEY").as("KEYS")).filter(col("KEYS") > 1),
      "UUID collision between distinct vertex kind/key pairs"
    )
    absent(vertices.groupBy("KIND", "KEY").count().filter(col("count") > 1), "duplicate vertex kind/key")

    val categoriesOut = categoryFrame.select("ID", "VERTEX_ID", "NAME", "DEFINITION")
    val predicatesOut = predicateFrame.select("ID", "VERTEX_ID", "NAME", "KIND", "DEFINITION")
    val taxaOut = rawVertices
      .filter(col("KIND") === "taxon")
      .select(col("TAXON_ID").as("ID"), col("VERTEX_ID"), col("NAME"), col("RANK"))
      .orderBy("ID")
    absent(
      taxaOut.filter(
        col("RANK").isNull || length(trim(col("RANK"))) === 0 || col("NAME").isNull || length(trim(col("NAME"))) === 0
      ),
      "retained taxon lacks scientific name or rank"
    )

    val normalize = udf { value: String =>
      TermGates.normalize(value, text).map(n => Seq(n.cleaned, n.l1, n.l2))
    }
    val nameAttributes = vertices
      .withColumn("NORMALIZED", normalize(col("NAME")))
      .filter(col("NORMALIZED").isNotNull)
      .select(
        col("VERTEX_ID").as("SUBJECT_ID"),
        lit(125).as("PREDICATE_ID"),
        col("NAME").as("VALUE"),
        col("NORMALIZED")(1).as("L1"),
        col("NORMALIZED")(2).as("L2"),
        lit("has-name").as("PREDICATE_NAME")
      )
    val definitionAttributes = vertices
      .filter(col("DEFINITION").isNotNull)
      .select(
        col("VERTEX_ID").as("SUBJECT_ID"),
        lit(127).as("PREDICATE_ID"),
        col("DEFINITION").as("VALUE"),
        lit(null).cast("string").as("L1"),
        lit(null).cast("string").as("L2"),
        lit("has-definition").as("PREDICATE_NAME")
      )

    val candidates = rawVertices
      .withColumn("NAME", col("NAME"))
      .join(vertices.select(col("VERTEX_ID"), col("NAME").as("PREFERRED_NAME")), Seq("VERTEX_ID"))
      .withColumn("VALUE", explode(array_distinct(concat(col("NAMES"), col("IDENTIFIERS")))))
      .filter(col("VALUE").isNotNull)
      .select(
        col("VERTEX_ID"),
        col("KEY"),
        col("CATEGORY"),
        col("TAXA"),
        col("PREFERRED_NAME"),
        col("VALUE"),
        size(col("NAMES")).as("NAME_COUNT"),
        size(col("IDENTIFIERS")).as("IDENTIFIER_COUNT"),
        col("PRIORITY")
      )
      .distinct()
    val admittedCandidates = candidates
      .withColumn("NORMALIZED", normalize(col("VALUE")))
      .filter(col("NORMALIZED").isNotNull)
      .withColumn("L1", col("NORMALIZED")(1))
      .withColumn("L2", col("NORMALIZED")(2))
    val normalizedCandidates = admittedCandidates
      .withColumn(
        "TAXON_SCOPE",
        explode(when(size(col("TAXA")) === 0, array(lit("__NO_TAXON__"))).otherwise(col("TAXA")))
      )
      .withColumn(
        "IS_PREFERRED",
        col("PREFERRED_NAME") =!= col("VERTEX_ID") &&
          NameKey.stripKey(col("VALUE")) === NameKey.stripKey(col("PREFERRED_NAME"))
      )
    val rank = Seq(
      col("IS_PREFERRED").desc,
      col("NAME_COUNT").desc,
      col("IDENTIFIER_COUNT").desc,
      col("PRIORITY").asc,
      col("KEY").asc
    )
    def arbitrate(rows: DataFrame, key: String, level: String): (DataFrame, DataFrame) = {
      val scope = Seq(key, "CATEGORY", "TAXON_SCOPE")
      val window = Window.partitionBy(scope.map(col): _*).orderBy(rank: _*)
      val rankedRows = rows.withColumn("RN", row_number().over(window))
      val winners = rankedRows
        .filter(col("RN") === 1)
        .select((scope :+ "VERTEX_ID").map(col): _*)
        .withColumnRenamed("VERTEX_ID", "WINNER_ID")
      val resolved = rankedRows.join(winners, scope)
      val kept = resolved.filter(col("VERTEX_ID") === col("WINNER_ID")).drop("RN", "WINNER_ID")
      val losses = resolved
        .filter(col("VERTEX_ID") =!= col("WINNER_ID"))
        .select(
          lit(level).as("LEVEL"),
          col("CATEGORY"),
          col("TAXON_SCOPE").as("TAXON"),
          col("VALUE"),
          col(key).as("NAME_KEY"),
          col("KEY").as("LOSER_KEY"),
          col("WINNER_ID")
        )
        .distinct()
      (kept, losses)
    }
    val (keptL1, lossesL1) = arbitrate(normalizedCandidates, "L1", "l1")
    val conditional = coalesce(length(col("L2")) > 0 && col("L2") =!= col("L1"), lit(false))
    val (keptL2, lossesL2) = arbitrate(keptL1.filter(conditional), "L2", "l2")
    val keptSynonyms = keptL1.filter(!conditional).unionByName(keptL2)
    val synonymAttributes = keptSynonyms
      .select(
        col("VERTEX_ID").as("SUBJECT_ID"),
        lit(126).as("PREDICATE_ID"),
        col("VALUE"),
        col("L1"),
        col("L2"),
        lit("has-synonym").as("PREDICATE_NAME")
      )
      .distinct()
    val conflicts = lossesL1.unionByName(lossesL2)
    val attributes = nameAttributes
      .unionByName(definitionAttributes)
      .unionByName(synonymAttributes)
      .localCheckpoint(eager = true)

    val hasCategory = vertices.select(
      col("VERTEX_ID").as("SUBJECT_ID"),
      lit(102).as("PREDICATE_ID"),
      lit(null).cast("string").as("OBJECT_ID"),
      col("CATEGORY_ID"),
      lit(null).cast("int").as("TAXON_ID"),
      lit("has-category").as("PREDICATE_NAME")
    )
    val generatedTaxon = rawVertices
      .filter(col("KIND") === "entity")
      .select(col("VERTEX_ID").as("SUBJECT_ID"), explode(col("TAXA")).as("TAXON"))
      .select(
        col("SUBJECT_ID"),
        lit(103).as("PREDICATE_ID"),
        lit(null).cast("string").as("OBJECT_ID"),
        lit(null).cast("int").as("CATEGORY_ID"),
        taxonId(col("TAXON")).as("TAXON_ID"),
        lit("in-taxon").as("PREDICATE_NAME")
      )
    val categoryHierarchy = categoryFrame
      .filter(col("PARENT").isNotNull)
      .withColumn("OBJECT_ID", udf((name: String) => VertexIds.category(name)).apply(col("PARENT")))
      .select(
        col("VERTEX_ID").as("SUBJECT_ID"),
        lit(101).as("PREDICATE_ID"),
        col("OBJECT_ID"),
        lit(null).cast("int").as("CATEGORY_ID"),
        lit(null).cast("int").as("TAXON_ID"),
        lit("subclass-of").as("PREDICATE_NAME")
      )
    val predicateHierarchy = predicateFrame
      .filter(col("PARENT").isNotNull)
      .withColumn("OBJECT_ID", udf((name: String) => VertexIds.predicate(name)).apply(col("PARENT")))
      .select(
        col("VERTEX_ID").as("SUBJECT_ID"),
        lit(101).as("PREDICATE_ID"),
        col("OBJECT_ID"),
        lit(null).cast("int").as("CATEGORY_ID"),
        lit(null).cast("int").as("TAXON_ID"),
        lit("subclass-of").as("PREDICATE_NAME")
      )

    val target = udf((predicate: String) => transforms.target(predicate))
    val reverse = udf((predicate: String) => transforms.reverse(predicate))
    val condensed = graph.edges
      .join(rawVertices.select(col("KEY").as("SUBJECT")), Seq("SUBJECT"))
      .join(rawVertices.select(col("KEY").as("OBJECT")), Seq("OBJECT"))
      .withColumn("PREDICATE_NAME", target(col("PREDICATE")))
      .withColumn("REVERSE", reverse(col("PREDICATE")))
      // Unselected NCBITaxon endpoints can remain as NamedThing stubs; they have no taxon dictionary key.
      .filter(!col("PREDICATE_NAME").isin("in-taxon", "never-in-taxon") || taxonId(col("OBJECT")).isNotNull)
      .select(
        when(col("REVERSE"), col("OBJECT")).otherwise(col("SUBJECT")).as("SUBJECT"),
        when(col("REVERSE"), col("SUBJECT")).otherwise(col("OBJECT")).as("OBJECT"),
        col("PREDICATE_NAME")
      )
      .distinct()
    val subjectIds = rawVertices.select(col("KEY").as("SUBJECT"), col("VERTEX_ID").as("SUBJECT_UUID"))
    val objectIds = rawVertices.select(col("KEY").as("OBJECT"), col("VERTEX_ID").as("OBJECT_UUID"))
    val predicateIds = predicateFrame.select(col("NAME").as("PREDICATE_NAME"), col("ID").as("PREDICATE_ID"))
    val rawRelations = condensed
      .join(subjectIds, Seq("SUBJECT"))
      .join(objectIds, Seq("OBJECT"))
      .join(predicateIds, Seq("PREDICATE_NAME"))
      .select(
        col("SUBJECT_UUID").as("SUBJECT_ID"),
        col("PREDICATE_ID"),
        when(!col("PREDICATE_NAME").isin("in-taxon", "never-in-taxon"), col("OBJECT_UUID")).as("OBJECT_ID"),
        lit(null).cast("int").as("CATEGORY_ID"),
        when(col("PREDICATE_NAME").isin("in-taxon", "never-in-taxon"), taxonId(col("OBJECT"))).as("TAXON_ID"),
        col("PREDICATE_NAME")
      )
    val relations = rawRelations
      .unionByName(generatedTaxon)
      .unionByName(hasCategory)
      .unionByName(categoryHierarchy)
      .unionByName(predicateHierarchy)
      .distinct()
      .localCheckpoint(eager = true)

    validate(relations, attributes, vertices, categoriesOut, predicatesOut, taxaOut)
    val candidateCount = candidates.count()
    val admittedCount = admittedCandidates.count()
    val audit = GraphAudit(
      vertices.count(),
      candidateCount - admittedCount,
      conflicts.count(),
      vertices.filter(col("KIND") === "entity" && col("NAME") === col("VERTEX_ID")).count(),
      geneTaxonCounts.filter(col("TAXON_COUNT") > 1).count()
    )
    CompactGraph(relations, attributes, categoriesOut, predicatesOut, taxaOut, vertices, conflicts, audit)
  }

  private def validate(
      relations: DataFrame,
      attributes: DataFrame,
      vertices: DataFrame,
      categories: DataFrame,
      predicates: DataFrame,
      taxa: DataFrame
  ): Unit = {
    val vertexIds = vertices.select("VERTEX_ID")
    absent(
      relations
        .join(vertexIds, relations("SUBJECT_ID") === vertices("VERTEX_ID"), "left_anti")
        .select(relations("SUBJECT_ID")),
      "dangling relation subject"
    )
    absent(
      relations
        .filter(col("OBJECT_ID").isNotNull)
        .join(
          vertexIds,
          relations("OBJECT_ID") === vertices("VERTEX_ID"),
          "left_anti"
        ),
      "dangling relation object"
    )
    absent(
      attributes.join(vertexIds, attributes("SUBJECT_ID") === vertices("VERTEX_ID"), "left_anti"),
      "dangling attribute subject"
    )
    absent(
      relations.filter(
        col("PREDICATE_NAME") === "has-category" && (col("OBJECT_ID").isNotNull || col("CATEGORY_ID").isNull || col(
          "TAXON_ID"
        ).isNotNull)
      ),
      "invalid has-category object columns"
    )
    absent(
      relations.filter(
        col("PREDICATE_NAME").isin("in-taxon", "never-in-taxon") && (col("OBJECT_ID").isNotNull || col(
          "TAXON_ID"
        ).isNull || col("CATEGORY_ID").isNotNull)
      ),
      "invalid taxon relation object columns"
    )
    absent(
      relations.filter(
        !col("PREDICATE_NAME").isin("has-category", "in-taxon", "never-in-taxon") && (col("OBJECT_ID").isNull || col(
          "CATEGORY_ID"
        ).isNotNull || col("TAXON_ID").isNotNull)
      ),
      "ordinary relation lacks exactly one direct object"
    )
    absent(
      relations
        .filter(col("CATEGORY_ID").isNotNull)
        .join(categories, relations("CATEGORY_ID") === categories("ID"), "left_anti"),
      "dangling category dictionary key"
    )
    absent(
      relations.filter(col("TAXON_ID").isNotNull).join(taxa, relations("TAXON_ID") === taxa("ID"), "left_anti"),
      "dangling taxon dictionary key"
    )
    absent(
      relations.join(
        predicates,
        relations("PREDICATE_ID") === predicates("ID") && predicates("KIND") === "relation",
        "left_anti"
      ),
      "unknown relation predicate"
    )
    absent(
      attributes.join(
        predicates,
        attributes("PREDICATE_ID") === predicates("ID") && predicates("KIND") === "attribute",
        "left_anti"
      ),
      "unknown attribute predicate"
    )
    val categoryCounts = relations.filter(col("PREDICATE_NAME") === "has-category").groupBy("SUBJECT_ID").count()
    absent(
      vertices
        .join(categoryCounts, vertices("VERTEX_ID") === categoryCounts("SUBJECT_ID"), "left")
        .filter(col("count").isNull || col("count") =!= 1),
      "every vertex needs exactly one category"
    )
    val nameCounts = attributes.filter(col("PREDICATE_ID") === 125).groupBy("SUBJECT_ID").count()
    absent(
      vertices
        .join(nameCounts, vertices("VERTEX_ID") === nameCounts("SUBJECT_ID"), "left")
        .filter(col("count").isNull || col("count") =!= 1),
      "every vertex needs exactly one name"
    )
    require(taxa.count() <= 25, "more than 25 taxa were retained")
  }
}
