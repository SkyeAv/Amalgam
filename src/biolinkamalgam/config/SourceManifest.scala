package biolinkamalgam.config

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.LocalDate

/** Reviewed, reproducible upstream inputs. Every listed source is active; exclusions belong in review documentation,
  * not in an enabled-by-default field that can silently discard data.
  */
object SourceManifest {
  val AllowedLicenses: Set[String] =
    Set("Public-Domain", "CC0-1.0", "CC-BY-3.0", "CC-BY-4.0", "Apache-2.0", "NCBI-No-Restrictions")
  val Parsers: Set[String] = Set("ncbi_gene_info", "ncbi_gene_ensembl", "ncbi_taxonomy", "clinvar", "obo")
  private val Keys = Set(
    "id",
    "parser",
    "prefix",
    "url",
    "path",
    "category",
    "taxa",
    "license",
    "license_url",
    "attribution",
    "reviewed_on",
    "sha256"
  )

  case class Source(
      id: String,
      parser: String,
      url: String,
      path: String,
      category: String,
      taxa: Seq[String],
      license: String,
      licenseUrl: String,
      attribution: String,
      reviewedOn: String,
      sha256: String,
      prefix: String = ""
  ) {
    require(id.matches("[a-z][a-z0-9_]*"), s"invalid source id: $id")
    require(Parsers.contains(parser), s"unsupported source parser for $id: $parser")
    require(
      if (parser == "obo") prefix.matches("[A-Za-z][A-Za-z0-9_-]*") else prefix.isEmpty,
      s"source $id requires an own-prefix for OBO only"
    )
    StrictYaml.https(url, s"$id.url")
    StrictYaml.relativePath(path, s"$id.path")
    require(category.matches("biolink:[A-Z][A-Za-z0-9]*"), s"invalid category for $id")
    require(taxa.forall(_.matches("NCBITaxon:[1-9][0-9]*")), s"invalid taxa for $id")
    require(AllowedLicenses.contains(license), s"source $id has unapproved or unclear license: $license")
    StrictYaml.https(licenseUrl, s"$id.license_url")
    require(attribution.trim.nonEmpty, s"missing attribution for $id")
    try LocalDate.parse(reviewedOn)
    catch {
      case error: java.time.format.DateTimeParseException =>
        throw new IllegalArgumentException(s"invalid review date for $id: $reviewedOn", error)
    }
    require(sha256.matches("[a-f0-9]{64}"), s"source $id requires a lowercase SHA-256 content hash")

    private[config] def canonical: Seq[String] =
      Seq(id, parser, prefix, url, path, category, license, licenseUrl, attribution, reviewedOn, sha256) ++ taxa.sorted
  }

  case class Manifest(sources: Seq[Source]) {
    require(sources.nonEmpty, "at least one reviewed source is required")
    require(sources.map(_.id).distinct.size == sources.size, "duplicate source id")
    require(sources.map(_.path).distinct.size == sources.size, "duplicate source path")

    /** Check all active raw inputs and reject undeclared files before any Spark ingest. */
    def verifyFiles(rawRoot: os.Path): Unit = {
      val expected = sources.map(_.path).toSet
      val root = rawRoot / "raw"
      val present =
        if (!os.isDir(root)) Set.empty[String]
        else os.walk(root).filter(os.isFile).map(_.relativeTo(rawRoot).toString).toSet
      require(
        present == expected,
        s"raw inventory mismatch; missing=${(expected -- present).toSeq.sorted}, undeclared=${(present -- expected).toSeq.sorted}"
      )
      sources.foreach { source =>
        val digest = MessageDigest.getInstance("SHA-256")
        val stream = java.nio.file.Files.newInputStream((rawRoot / os.RelPath(source.path)).toNIO)
        val buffer = new Array[Byte](1024 * 1024)
        try {
          var count = stream.read(buffer)
          while (count >= 0) {
            if (count > 0) digest.update(buffer, 0, count)
            count = stream.read(buffer)
          }
        } finally stream.close()
        val actual = digest.digest().map(b => f"$b%02x").mkString
        require(actual == source.sha256, s"raw checksum mismatch for ${source.id}")
      }
    }

    def fingerprint: String = {
      val canonical = sources.sortBy(_.id).flatMap(_.canonical).map(s => s"${s.length}:$s").mkString
      MessageDigest
        .getInstance("SHA-256")
        .digest(canonical.getBytes(StandardCharsets.UTF_8))
        .map(b => f"$b%02x")
        .mkString
    }
  }

  def load(path: os.Path): Manifest = parse(os.read(path))

  def parse(text: String): Manifest = {
    val root = StrictYaml.map(StrictYaml.parse(text), Set("schema_version", "sources"), "sources config")
    require(StrictYaml.integer(root, "schema_version", "sources config") == 1, "unsupported sources schema_version")
    val sources = StrictYaml.list(root("sources"), "sources").map { raw =>
      val fields = StrictYaml.map(raw, Keys, "source")
      val id = StrictYaml.string(fields, "id", "source")
      val taxa = StrictYaml.list(fields("taxa"), s"$id.taxa").map {
        case value: String => value
        case _             => throw new IllegalArgumentException(s"$id.taxa entries must be strings")
      }
      Source(
        id = id,
        parser = StrictYaml.string(fields, "parser", id),
        url = StrictYaml.string(fields, "url", id),
        path = StrictYaml.string(fields, "path", id),
        category = StrictYaml.string(fields, "category", id),
        taxa = taxa,
        license = StrictYaml.string(fields, "license", id),
        licenseUrl = StrictYaml.string(fields, "license_url", id),
        attribution = StrictYaml.string(fields, "attribution", id),
        reviewedOn = StrictYaml.string(fields, "reviewed_on", id),
        sha256 = StrictYaml.string(fields, "sha256", id),
        prefix = fields("prefix") match {
          case value: String => value
          case _             => throw new IllegalArgumentException(s"$id.prefix must be a string")
        }
      )
    }
    Manifest(sources)
  }
}
