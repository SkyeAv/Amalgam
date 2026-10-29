package biolinkamalgam.graph

import biolinkamalgam.config.GraphConfig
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
        case "boolean"      => BooleanType
      }
      StructField(column.name, dataType, nullable = column.nullable)
    })
  }.toMap

  /** Validate declared types and null constraints with Catalyst expressions, without per-row JVM conversion. Spark's
    * conservative inferred nullability is not rewritten; export schemas remain the declared contract.
    */
  def conform(frame: DataFrame, schema: StructType): DataFrame = {
    Predef.require(
      frame.columns.toSeq == schema.fieldNames.toSeq,
      s"graph columns ${frame.columns.toSeq} do not match ${schema.fieldNames.toSeq}"
    )
    schema.fields.foreach { field =>
      val actual = frame.schema(field.name)
      val compatible = (actual.dataType, field.dataType) match {
        case (ArrayType(StringType, _), ArrayType(StringType, _)) => true
        case (left, right)                                        => left == right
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
    frame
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
