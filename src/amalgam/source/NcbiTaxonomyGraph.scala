package amalgam.source

import amalgam.config.SourceManifest.Source
import amalgam.graph.GraphProjection
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Row, SparkSession}

import java.io.{BufferedInputStream, ByteArrayOutputStream, DataInputStream, EOFException, InputStream}
import java.nio.charset.StandardCharsets
import java.util.zip.GZIPInputStream

/** NCBI taxdump projection. Decode one line at a time on an executor, without buffering archive members. */
object NcbiTaxonomyGraph {
  private val schema = StructType(
    Seq(
      StructField("kind", StringType, nullable = false),
      StructField("id", StringType, nullable = false),
      StructField("name", StringType, nullable = true),
      StructField("name_class", StringType, nullable = true),
      StructField("parent", StringType, nullable = true),
      StructField("rank", StringType, nullable = true)
    )
  )

  private def positiveId(value: String): String = {
    require(value.matches("[1-9][0-9]*"), s"invalid NCBI taxon: $value")
    "NCBITaxon:" + value
  }

  private def parseLine(kind: String, line: String): Row = {
    val fields = line.split("\\|", -1).map(_.trim)
    require(fields.length >= (if (kind == "names") 5 else 4), s"malformed taxdump $kind record: $line")
    val id = positiveId(fields(0))
    if (kind == "names") {
      require(fields(1).nonEmpty && fields(3).nonEmpty, s"empty taxdump name or name class: $line")
      Row(kind, id, fields(1), fields(3), null, null)
    } else Row(kind, id, null, null, positiveId(fields(1)), fields(2))
  }

  /** Limited POSIX tar support: reject duplicates, invalid checksums, links and truncation. */
  private def entries(input: InputStream): Iterator[Row] = new Iterator[Row] {
    private val tar = new DataInputStream(new BufferedInputStream(new GZIPInputStream(input)))
    org.apache.spark.TaskContext.get().addTaskCompletionListener[Unit](_ => tar.close())
    private val seen = scala.collection.mutable.Set.empty[String]
    private var remaining = 0L
    private var padding = 0L
    private var kind = ""
    private var pending: Option[Row] = None
    private var done = false

    private def skip(size: Long): Unit = {
      var left = size
      while (left > 0) {
        val skipped = tar.skipBytes(math.min(left, Int.MaxValue.toLong).toInt)
        if (skipped <= 0) throw new EOFException("truncated NCBI taxdump member")
        left -= skipped
      }
    }

    private def header(): Unit = {
      skip(padding)
      padding = 0
      val bytes = new Array[Byte](512)
      tar.readFully(bytes)
      if (bytes.forall(_ == 0)) {
        val trailer = new Array[Byte](512)
        tar.readFully(trailer)
        require(trailer.forall(_ == 0), "invalid taxdump tar end marker")
        require(seen.toSet == Set("names", "nodes"), "taxdump lacks names.dmp or nodes.dmp")
        done = true
        tar.close()
      } else {
        def text(start: Int, length: Int): String =
          new String(bytes, start, length, StandardCharsets.US_ASCII).takeWhile(_ != 0).trim
        def octal(start: Int, length: Int): Long = {
          val value = text(start, length)
          require(value.nonEmpty && value.forall(c => c >= '0' && c <= '7'), "invalid taxdump tar numeric field")
          java.lang.Long.parseLong(value, 8)
        }
        val checksum = bytes.zipWithIndex.map { case (b, index) =>
          if (index >= 148 && index < 156) 32 else b & 0xff
        }.sum
        require(checksum == octal(148, 8), "invalid taxdump tar checksum")
        val name = text(0, 100).stripPrefix("./")
        val size = octal(124, 12)
        require(size >= 0, "negative taxdump member size")
        padding = (512 - size % 512) % 512
        kind = name match {
          case "names.dmp" => "names"
          case "nodes.dmp" => "nodes"
          case _           => ""
        }
        if (kind.nonEmpty) {
          require(bytes(156) == 0 || bytes(156) == '0'.toByte, s"taxdump $name is not a regular file")
          require(seen.add(kind), s"duplicate taxdump member: $name")
          remaining = size
        } else skip(size)
      }
    }

    override def hasNext: Boolean = {
      while (pending.isEmpty && !done) {
        if (remaining == 0) header()
        else {
          val line = new ByteArrayOutputStream()
          var end = false
          while (remaining > 0 && !end) {
            val b = tar.read()
            if (b < 0) throw new EOFException("truncated taxdump record")
            remaining -= 1
            if (b == '\n') end = true else line.write(b)
            require(line.size() <= 1024 * 1024, "taxdump line exceeds 1 MiB")
          }
          val text = new String(line.toByteArray, StandardCharsets.UTF_8).stripSuffix("\r")
          if (text.nonEmpty) pending = Some(parseLine(kind, text))
        }
      }
      pending.nonEmpty
    }

    override def next(): Row = {
      if (!hasNext) throw new NoSuchElementException("no more taxdump records")
      val row = pending.get
      pending = None
      row
    }
  }

  def read(spark: SparkSession, path: os.Path): DataFrame = {
    val rows = spark.sparkContext.binaryFiles(path.toString).flatMap { case (_, stream) => entries(stream.open()) }
    spark.createDataFrame(rows, schema)
  }

  def project(
      raw: DataFrame,
      source: Source,
      predicates: amalgam.model.PredicateMap = amalgam.model.PredicateMap.default
  ): GraphProjection = {
    require(source.parser == "ncbi_taxonomy", "incorrect NCBI Taxonomy declaration")
    val nameClasses = Seq("scientific name", "common name", "genbank common name", "synonym", "equivalent name")
    val names = raw.filter(col("kind") === "names" && col("name_class").isin(nameClasses: _*))
    val grouped = names
      .groupBy("id")
      .agg(
        min(when(col("name_class") === "scientific name", col("name"))).as("scientific"),
        sort_array(array_distinct(collect_list(col("name")))).as("synonyms")
      )
    val ranks = raw.filter(col("kind") === "nodes").select(col("id"), col("rank"))
    val nodes = grouped
      .join(ranks, Seq("id"))
      .select(
        col("id").as("ID"),
        lit(source.category).as("CATEGORY"),
        coalesce(col("scientific"), element_at(col("synonyms"), 1)).as("NAME"),
        col("synonyms").as("SYNONYMS"),
        array(col("id")).as("IDENTIFIERS"),
        array(col("id")).as("TAXA"),
        col("rank").as("RANK"),
        array(lit(source.id)).as("SOURCES")
      )
    val edges = raw
      .filter(col("kind") === "nodes" && col("parent") =!= col("id"))
      .select(
        col("id").as("SUBJECT"),
        lit(predicates.normalize("NCBI_Taxonomy_parent")).as("PREDICATE"),
        col("parent").as("OBJECT"),
        lit("NCBI_Taxonomy_parent").as("RELATION"),
        array(lit(source.id)).as("SOURCES"),
        lit(true).as("DIRECT")
      )
    val provenance = raw
      .select(
        col("id").as("ID"),
        col("id").as("SOURCE_RECORD"),
        lit(source.id).as("SOURCE"),
        lit(source.license).as("SOURCE_LICENSE")
      )
      .distinct()
    GraphProjection(nodes, edges.distinct(), provenance)
  }
}
