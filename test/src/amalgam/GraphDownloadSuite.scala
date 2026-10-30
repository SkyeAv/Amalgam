package amalgam

import amalgam.config.SourceManifest
import amalgam.ingest.{BulkDownloader, GraphDownload}
import utest._

import scala.util.{Failure, Success, Try}

/** Offline graph-download tests. The bulk engine is faked; no test reaches the network. */
object GraphDownloadSuite extends TestSuite {
  private def failure(body: => Any): Throwable =
    Try(body) match {
      case Failure(error) => error
      case Success(_)     => throw new java.lang.AssertionError("expected failure")
    }

  private def sha(value: String): String = {
    val digest = java.security.MessageDigest.getInstance("SHA-256")
    digest.digest(value.getBytes("UTF-8")).map(b => f"$b%02x").mkString
  }

  private def manifest(entries: Seq[(String, String, String, String)]): SourceManifest.Manifest = {
    val sources = entries
      .map { case (id, path, url, hash) =>
        s"""- id: $id
         |  parser: obo
         |  prefix: ${id.toUpperCase}
         |  url: $url
         |  path: $path
         |  category: biolink:PhenotypicFeature
         |  taxa: []
         |  license: CC-BY-4.0
         |  license_url: https://creativecommons.org/licenses/by/4.0/
         |  attribution: Test ontology project
         |  reviewed_on: '2026-10-29'
         |  sha256: $hash""".stripMargin
      }
      .mkString("\n")
    SourceManifest.parse(s"schema_version: 1\nsources:\n$sources\n")
  }

  /** Fills staged files from URL content, without overwriting an already-correct staged final. */
  private class Fake(content: Map[String, String]) extends BulkDownloader {
    var requested: Seq[(os.SubPath, String)] = Seq.empty
    override def downloadAll(files: Seq[(os.SubPath, String)], destDir: os.Path): Unit = {
      requested = files
      files.foreach { case (sub, url) =>
        val dest = destDir / sub
        if (!os.exists(dest)) {
          os.makeDir.all(dest / os.up)
          os.write(dest, content.getOrElse(url, throw new IllegalArgumentException(s"no fixture for $url")))
        }
      }
    }
  }

  val tests = Tests {
    test("downloads stage, verify, move and write manifest-bound receipts") {
      val root = os.temp.dir(prefix = "amalgam-graph-download")
      val cfg = manifest(
        Seq(
          ("b", "raw/b.obo", "https://example.test/b", sha("bravo")),
          ("a", "raw/a.obo", "https://example.test/a", sha("alpha"))
        )
      )
      val fake = new Fake(Map("https://example.test/a" -> "alpha", "https://example.test/b" -> "bravo"))
      val receipt = GraphDownload.run(cfg, root, fake)
      assert(os.read(root / "raw" / "a.obo") == "alpha")
      assert(os.read(root / "raw" / "b.obo") == "bravo")
      assert(fake.requested.map(_._1.last) == Seq("b.obo", "a.obo"))
      val lines = os.read.lines(receipt)
      assert(lines.head == "id\tpath\turl\tsha256\tmanifest_fingerprint")
      assert(lines.drop(1).map(_.split("\t")(0)) == Seq("a", "b"))
      assert(lines.drop(1).forall(_.endsWith(cfg.fingerprint)))
      assert(!os.exists(root / ".downloads"))
      cfg.verifyFiles(root)
    }

    test("an already-correct raw file is not requested again") {
      val root = os.temp.dir(prefix = "amalgam-graph-download-skip")
      val cfg = manifest(
        Seq(
          ("a", "raw/a.obo", "https://example.test/a", sha("alpha")),
          ("b", "raw/b.obo", "https://example.test/b", sha("bravo"))
        )
      )
      os.write(root / "raw" / "a.obo", "alpha", createFolders = true)
      val fake = new Fake(Map("https://example.test/b" -> "bravo"))
      GraphDownload.run(cfg, root, fake)
      assert(fake.requested.map(_._1.last) == Seq("b.obo"))
      assert(os.read(root / "raw" / "a.obo") == "alpha")
    }

    test("a corrupt existing raw file fails before any download") {
      val root = os.temp.dir(prefix = "amalgam-graph-download-bad-raw")
      val cfg = manifest(Seq(("a", "raw/a.obo", "https://example.test/a", sha("alpha"))))
      os.write(root / "raw" / "a.obo", "tampered", createFolders = true)
      val fake = new Fake(Map.empty)
      val error = failure(GraphDownload.run(cfg, root, fake))
      assert(error.getMessage.contains("existing raw checksum mismatch for a"))
      assert(fake.requested.isEmpty)
      assert(!os.exists(root / "download-receipts.tsv"))
    }

    test("verified staged files install without invoking the download engine") {
      val root = os.temp.dir(prefix = "amalgam-graph-download-staged")
      val cfg = manifest(Seq(("a", "raw/a.obo", "https://example.test/a", sha("alpha"))))
      os.write(root / ".downloads" / "a" / "a.obo", "alpha", createFolders = true)
      val offline = new BulkDownloader {
        override def downloadAll(files: Seq[(os.SubPath, String)], destDir: os.Path): Unit =
          throw new IllegalStateException("engine must not run")
      }
      GraphDownload.run(cfg, root, offline)
      assert(os.read(root / "raw" / "a.obo") == "alpha")
    }

    test("one bad download installs nothing and a corrected rerun reuses the good stage") {
      val root = os.temp.dir(prefix = "amalgam-graph-download-retry")
      val cfg = manifest(
        Seq(
          ("a", "raw/a.obo", "https://example.test/a", sha("alpha")),
          ("b", "raw/b.obo", "https://example.test/b", sha("bravo"))
        )
      )
      val bad = new Fake(Map("https://example.test/a" -> "alpha", "https://example.test/b" -> "corrupt"))
      val first = failure(GraphDownload.run(cfg, root, bad))
      assert(first.isInstanceOf[IllegalArgumentException])
      assert(first.getMessage.contains("downloaded checksum mismatch for b"))
      assert(!os.exists(root / "raw"))
      assert(!os.exists(root / "download-receipts.tsv"))
      assert(os.read(root / ".downloads" / "a" / "a.obo") == "alpha")
      assert(!os.exists(root / ".downloads" / "b" / "b.obo"))

      val good = new Fake(Map("https://example.test/b" -> "bravo"))
      GraphDownload.run(cfg, root, good)
      assert(good.requested.map(_._1.last) == Seq("b.obo"))
      assert(os.read(root / "raw" / "a.obo") == "alpha")
      assert(os.read(root / "raw" / "b.obo") == "bravo")
      cfg.verifyFiles(root)
    }
  }
}
