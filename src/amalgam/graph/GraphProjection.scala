package amalgam.graph

import amalgam.config.GraphConfig
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, exists, lit}
import org.apache.spark.sql.types._

case class GraphProjection(nodes: DataFrame, edges: DataFrame, provenance: DataFrame)

object GraphSchemas {
  def fromConfig(config: GraphConfig.Config): Map[String, StructType] = config.outputs.map { output =>
    output.name -> StructType(output.columns.map { column =>
      val dataType = column.dataType match {
        case "string"       => StringType
        case "string_array" => ArrayType(StringType, containsNull = false)
        case "long"         => LongType
        case "long_array"   => ArrayType(LongType, containsNull = false)
        case "int"          => IntegerType
        case "int_array"    => ArrayType(IntegerType, containsNull = false)
        case "boolean"      => BooleanType
      }
      StructField(column.name, dataType, nullable = column.nullable)
    })
  }.toMap

  /** Internal source projection. This remains CURIE-based; only the public storage layer is dictionary-encoded. */
  val source: Map[String, StructType] = {
    val strings = ArrayType(StringType, containsNull = false)
    Map(
      "nodes" -> StructType(
        Seq(
          StructField("ID", StringType, nullable = false),
          StructField("CATEGORY", StringType, nullable = false),
          StructField("NAME", StringType, nullable = true),
          StructField("SYNONYMS", strings, nullable = false),
          StructField("IDENTIFIERS", strings, nullable = false),
          StructField("TAXA", strings, nullable = false),
          StructField("RANK", StringType, nullable = true),
          StructField("SOURCES", strings, nullable = false)
        )
      ),
      "edges" -> StructType(
        Seq(
          StructField("SUBJECT", StringType, nullable = false),
          StructField("PREDICATE", StringType, nullable = false),
          StructField("OBJECT", StringType, nullable = false),
          StructField("RELATION", StringType, nullable = false),
          StructField("SOURCES", strings, nullable = false),
          StructField("DIRECT", BooleanType, nullable = false)
        )
      ),
      "provenance" -> StructType(
        Seq(
          StructField("ID", StringType, nullable = false),
          StructField("SOURCE_RECORD", StringType, nullable = false),
          StructField("SOURCE", StringType, nullable = false),
          StructField("SOURCE_LICENSE", StringType, nullable = false)
        )
      )
    )
  }

  /** Validate declared types and null constraints with Catalyst expressions, then restore the exact declared schema
    * through a distributed Row boundary. No graph rows are collected on the driver.
    */
  def conform(frame: DataFrame, schema: StructType): DataFrame = {
    Predef.require(
      frame.columns.toSeq == schema.fieldNames.toSeq,
      s"graph columns ${frame.columns.toSeq} do not match ${schema.fieldNames.toSeq}"
    )
    schema.fields.foreach { field =>
      val actual = frame.schema(field.name)
      val compatible = (actual.dataType, field.dataType) match {
        case (ArrayType(left, _), ArrayType(right, _)) => left == right
        case (left, right)                             => left == right
      }
      Predef.require(compatible, s"graph field ${field.name} has ${actual.dataType}, expected ${field.dataType}")
    }
    val violations = schema.fields
      .map { field =>
        val requiredNull = if (field.nullable) lit(false) else col(field.name).isNull
        field.dataType match {
          case ArrayType(_, false) => col(field.name).isNull || exists(col(field.name), value => value.isNull)
          case _                   => requiredNull
        }
      }
      .reduce(_ || _)
    Predef.require(frame.filter(violations).limit(1).count() == 0, "null required graph field or array element")
    frame.sparkSession.createDataFrame(frame.rdd, schema)
  }

  def conform(projection: GraphProjection, schemas: Map[String, StructType]): GraphProjection = GraphProjection(
    conform(projection.nodes, schemas("nodes")),
    conform(projection.edges, schemas("edges")),
    conform(projection.provenance, schemas("provenance"))
  )

  def require(projection: GraphProjection, schemas: Map[String, StructType]): Unit = {
    conform(projection, schemas)
    ()
  }
}
